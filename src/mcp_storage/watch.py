"""Host-owned recurring discovery. No daemon or paths exposed by the MCP adapter."""

import fnmatch
import json
import logging
import os
import stat
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from threading import Event
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import sqlalchemy as sa

from .adaptive import Interrupted, control
from .catalog import Record
from .jobs import Direction, Job, JobState
from .model import (
    Compression,
    Conflict,
    Invalid,
    Missing,
    Permission,
    UploadPolicy,
    logical,
    page_size,
)
from .schema import folders
from .staging import identity
from .work_queue import WorkDB, WorkRow, work_clock

if TYPE_CHECKING:
    from .storage import Storage


def _matches(relative: str, patterns: list[str]) -> bool:
    for pattern in patterns:
        if fnmatch.fnmatchcase(relative, pattern) or (
            pattern.startswith("**/") and fnmatch.fnmatchcase(relative, pattern[3:])
        ):
            return True
    return False


def _folder_id(path: Path) -> str:
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or path.resolve(strict=True) != path:
        raise Conflict("Watch root changed")
    return json.dumps([info.st_dev, info.st_ino])


@dataclass(frozen=True)
class WatchStatus:
    id: str
    scanning: bool
    generation: int
    next_at: float
    error: str | None


class Backups:
    def __init__(self, store: "Storage"):
        self.s = store

    @contextmanager
    def _db(self) -> Iterator[WorkDB]:
        self.s._require(Permission.MANAGE, Permission.READ, Permission.WRITE)
        with self.s.jobs._db() as db:
            yield db

    def watch(
        self,
        source: Path,
        destination: str,
        *,
        versioning: bool = True,
        interval_seconds: int = 300,
        delete_remote: bool = False,
        release_local: bool = False,
        exclude: Sequence[str] = (),
    ) -> str:
        self.s._require(Permission.MANAGE, Permission.READ, Permission.WRITE, Permission.DELETE)
        logical(destination)
        if (
            any(type(x) is not bool for x in (versioning, delete_remote, release_local))
            or type(interval_seconds) is not int
            or interval_seconds < 1
        ):
            raise Invalid("Invalid watch policy")
        if isinstance(exclude, str) or not all(isinstance(p, str) and p for p in exclude):
            raise Invalid("Expected exclusion patterns")
        if release_local and (delete_remote or not self.s._db.recovery):
            raise Invalid("Source release needs cloud recovery and independent remote retention")
        if source.is_symlink():
            raise Invalid("Choose a real source directory")
        source = source.resolve(strict=True)
        if source.is_relative_to(self.s._root) or self.s._root.is_relative_to(source):
            raise Invalid("The watched folder and storage root must be separate")
        root_id = _folder_id(source)
        options = json.dumps(
            dict(
                versioning=versioning,
                interval=interval_seconds,
                delete_remote=delete_remote,
                release_local=release_local,
                exclude=list(exclude),
            )
        )
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            for row in db.execute("SELECT * FROM watches"):
                prior = row["destination"]
                if (prior, row["source"], row["options"], row["root_id"]) == (
                    destination,
                    str(source),
                    options,
                    root_id,
                ):
                    return str(row["id"])
                if (
                    prior == destination
                    or destination.startswith(prior + "/")
                    or prior.startswith(destination + "/")
                ):
                    raise Conflict("Overlapping backup destinations")
                if release_local or json.loads(row["options"])["release_local"]:
                    other = Path(row["source"])
                    if source.is_relative_to(other) or other.is_relative_to(source):
                        raise Conflict("Cannot release a source shared with another watch")
            key = uuid4().hex
            db.execute(
                "INSERT INTO watches(id,source,root_id,destination,options) VALUES(?,?,?,?,?)",
                (key, str(source), root_id, destination, options),
            )
            return key

    def status(self, watch: str) -> WatchStatus:
        with self._db() as db:
            row = db.execute("SELECT * FROM watches WHERE id=?", (watch,)).fetchone()
            if not row:
                raise Missing("No such watch")
            failed = db.execute(
                """SELECT j.error FROM links l JOIN jobs j ON j.id=l.job
                   WHERE l.watch=? AND j.state='failed' ORDER BY l.relative LIMIT 1""",
                (watch,),
            ).fetchone()
            return WatchStatus(
                watch,
                bool(row["scanning"]),
                row["pass"],
                row["next_at"],
                row["error"] or (failed[0] if failed else None),
            )

    def unwatch(self, watch: str) -> None:
        """Stop discovery and cleanup. Already queued uploads remain ordinary jobs."""
        self.s._require(Permission.DELETE)
        with self._db() as db:
            db.execute("DELETE FROM watches WHERE id=?", (watch,))
            db.execute("DELETE FROM scan_dirs WHERE watch=?", (watch,))
            db.execute("DELETE FROM scan_entries WHERE watch=?", (watch,))
            db.execute("DELETE FROM release_attempts WHERE watch=?", (watch,))
            db.execute("DELETE FROM links WHERE watch=?", (watch,))

    def _folder(self, path: str) -> None:
        catalog = self.s._db
        with catalog.transaction() as c:
            catalog.check_ancestors(c, path)
            if not c.scalar(
                sa.select(
                    sa.exists().where(folders.c.space == catalog.space, folders.c.path == path)
                )
            ):
                c.execute(folders.insert().values(space=catalog.space, path=path))
                catalog.changed(c, folders, path)

    def _committed(self, ident: str, state: str) -> bool:
        if state not in (JobState.WAITING, JobState.QUEUED):
            return False
        from .schema import job_commits

        with self.s._db.engine.connect() as c:
            return bool(
                c.scalar(
                    sa.select(
                        sa.exists().where(
                            job_commits.c.space == self.s._space, job_commits.c.id == ident
                        )
                    )
                )
            )

    def _discover(
        self,
        db: WorkDB,
        w: WorkRow,
        relative: str,
        info: os.stat_result,
        versioning: bool,
    ) -> None:
        path = logical(w["destination"] + "/" + relative)
        stamp = json.dumps(identity(info))
        link = db.execute(
            """SELECT l.previous,j.* FROM links l JOIN jobs j ON j.id=l.job
                           WHERE l.watch=? AND l.relative=?""",
            (w["id"], relative),
        ).fetchone()
        previous = ""
        if link:
            db.execute(
                "UPDATE links SET pass=? WHERE watch=? AND relative=?",
                (w["pass"], w["id"], relative),
            )
            if link["stamp"] == stamp:
                return
            if link["state"] == JobState.RUNNING or self._committed(link["id"], link["state"]):
                # The worker checks source identity again before committing.
                return
            if link["state"] in (JobState.QUEUED, JobState.WAITING):
                db.execute(
                    "UPDATE jobs SET state='cancelled',cancel=1,error='Superseded' WHERE id=?",
                    (link["id"],),
                )
            if link["state"] != JobState.DONE:
                self.s.jobs._discard(link["id"])
            previous = link["revision"] or link["previous"]
        policy = UploadPolicy.VERSIONED if versioning else UploadPolicy.LATEST_ONLY
        baseline = previous
        with self.s._db.engine.connect() as c:
            generation = self.s._db.generation(c, path)
            if not previous:
                # A watch only takes ownership after verifying identical bytes.
                try:
                    current = self.s._db.lookup(c, path)
                except Missing:
                    pass
                else:
                    baseline = current.revision()
                    policy = UploadPolicy.SKIP_UNCHANGED
        ident = uuid4().hex
        self.s.jobs._insert(
            db,
            ident,
            path,
            Path(w["source"]) / relative,
            Direction.UPLOAD,
            info.st_size,
            stamp,
            None,
            Compression.AUTO,
            policy,
            baseline,
            generation,
        )
        if link:
            db.execute(
                "DELETE FROM release_attempts WHERE watch=? AND job=?", (w["id"], link["id"])
            )
        db.execute(
            """INSERT INTO links(watch,relative,job,pass,previous)
                      VALUES(?,?,?,?,?)
                      ON CONFLICT(watch,relative) DO UPDATE SET
                      job=excluded.job,pass=excluded.pass,previous=excluded.previous,released=0""",
            (w["id"], relative, ident, w["pass"], previous),
        )

    def _missing(self, db: WorkDB, w: WorkRow, limit: int, trash: bool) -> bool:
        rows = db.execute(
            """SELECT l.relative,l.previous,j.* FROM links l JOIN jobs j ON j.id=l.job
                          WHERE l.watch=? AND l.pass<? LIMIT ?""",
            (w["id"], w["pass"], limit + 1),
        ).fetchall()
        for row in rows[:limit]:
            src = Path(row["local"])
            if src.parent.resolve() != src.parent:
                raise Conflict("Source directory redirected")
            try:
                src.lstat()
            except FileNotFoundError:
                pass
            else:
                # Includes new symlinks, unsupported types and newly excluded entries.
                db.execute("UPDATE links SET pass=? WHERE job=?", (w["pass"], row["id"]))
                continue
            if row["state"] == JobState.RUNNING or self._committed(row["id"], row["state"]):
                db.execute("UPDATE links SET pass=? WHERE job=?", (w["pass"], row["id"]))
                continue
            db.execute(
                "UPDATE jobs SET state='cancelled',cancel=1,error='Superseded' WHERE id=? AND state IN ('waiting','queued')",
                (row["id"],),
            )
            if row["state"] != JobState.DONE:
                self.s.jobs._discard(row["id"])
            revision = row["revision"] or row["previous"]
            if trash and revision:
                catalog = self.s._db
                with catalog.transaction() as c:
                    try:
                        rec = catalog.lookup(c, row["path"])
                    except Missing:
                        pass
                    else:
                        if rec.revision() != revision:
                            raise Conflict("Remote source link no longer matches")
                        if _folder_id(Path(w["source"])) != w["root_id"] or os.path.lexists(src):
                            raise Conflict("Source changed during trash reconciliation")
                        self.s.versions._trash(c, rec)
            if trash or not revision:
                db.execute("DELETE FROM links WHERE job=?", (row["id"],))
                db.execute(
                    "DELETE FROM release_attempts WHERE watch=? AND job=?", (w["id"], row["id"])
                )
            else:
                db.execute("UPDATE links SET pass=? WHERE job=?", (w["pass"], row["id"]))
        return len(rows) <= limit

    def scan(self, watch: str, *, limit: int = 100, force: bool = False) -> bool:
        """Advance discovery one page. True means finished or not yet due."""
        self.s._require(Permission.DELETE)
        page_size(limit)
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            w = db.execute("SELECT * FROM watches WHERE id=?", (watch,)).fetchone()
            if not w:
                raise Missing("No such watch")
            if not w["scanning"]:
                if not force and w["next_at"] > work_clock(db, time.time):
                    return True
                db.execute("UPDATE watches SET scanning=1,pass=pass+1 WHERE id=?", (watch,))
                db.execute("INSERT INTO scan_dirs(watch,relative) VALUES(?, '')", (watch,))
                w = db.execute("SELECT * FROM watches WHERE id=?", (watch,)).fetchone()
                assert w is not None
            root = Path(w["source"])
            opts = json.loads(w["options"])
            if _folder_id(root) != w["root_id"]:
                raise Conflict("Watch root replaced")
            remaining = limit
            while remaining:
                control.get().check()
                folder = db.execute(
                    "SELECT * FROM scan_dirs WHERE watch=? ORDER BY relative LIMIT 1", (watch,)
                ).fetchone()
                if not folder:
                    done = self._missing(db, w, remaining, opts["delete_remote"])
                    if done:
                        db.execute(
                            "UPDATE watches SET scanning=0,next_at=? WHERE id=?",
                            (work_clock(db, time.time) + opts["interval"], watch),
                        )
                    return done
                relative = folder["relative"]
                path = root / relative
                try:
                    info = path.lstat()
                except FileNotFoundError:
                    info = None
                if info is None or not stat.S_ISDIR(info.st_mode) or path.resolve() != path:
                    if not relative:
                        raise Conflict("Watched root unavailable")
                    db.execute(
                        "DELETE FROM scan_dirs WHERE watch=? AND relative=?", (watch, relative)
                    )
                    db.execute(
                        "DELETE FROM scan_entries WHERE watch=? AND relative=?", (watch, relative)
                    )
                    remaining -= 1
                    continue
                if folder["stamp"] != "inventory":
                    logical_folder = w["destination"] + ("/" + relative if relative else "")
                    self._folder(logical(logical_folder))
                    self._inventory(db, watch, relative, path)
                names = db.execute(
                    "SELECT name FROM scan_entries WHERE watch=? AND relative=? ORDER BY name LIMIT ?",
                    (watch, relative, remaining),
                ).fetchall()
                if not names:
                    db.execute(
                        "DELETE FROM scan_dirs WHERE watch=? AND relative=?", (watch, relative)
                    )
                    remaining -= 1
                    continue
                for (encoded,) in names:
                    control.get().check()
                    self._scan_entry(db, w, root, relative, os.fsdecode(encoded), opts)
                    db.execute(
                        "DELETE FROM scan_entries WHERE watch=? AND relative=? AND name=?",
                        (watch, relative, encoded),
                    )
                    remaining -= 1
            return False

    def _inventory(self, db: WorkDB, watch: str, relative: str, path: Path) -> None:
        # Keep a disk-backed set of names for this pass. New arrivals are read
        # on the following pass; revalidate each name before queueing work.
        db.execute("DELETE FROM scan_entries WHERE watch=? AND relative=?", (watch, relative))
        with os.scandir(path) as entries:

            def names() -> Iterator[tuple[str, str, bytes]]:
                for entry in entries:
                    control.get().check()
                    yield watch, relative, os.fsencode(entry.name)

            db.executemany("INSERT INTO scan_entries(watch,relative,name) VALUES(?,?,?)", names())
        db.execute(
            "UPDATE scan_dirs SET stamp='inventory' WHERE watch=? AND relative=?", (watch, relative)
        )

    def _scan_entry(
        self,
        db: WorkDB,
        w: WorkRow,
        root: Path,
        folder: str,
        name: str,
        options: dict[str, Any],
    ) -> None:
        relative = f"{folder}/{name}" if folder else name
        patterns = options["exclude"]
        if _matches(relative, patterns) or name.startswith(".mcs-release-"):
            return
        try:
            logical(f"{w['destination']}/{relative}")
        except (Invalid, UnicodeError):
            logging.getLogger(__name__).warning("watch=%s skipped an invalid path", w["id"])
            return
        try:
            info = (root / relative).lstat()
        except FileNotFoundError:
            return
        if stat.S_ISDIR(info.st_mode) and not _matches(relative + "/", patterns):
            db.execute(
                "INSERT INTO scan_dirs(watch,relative) VALUES(?,?) ON CONFLICT DO NOTHING",
                (w["id"], relative),
            )
        elif stat.S_ISREG(info.st_mode):
            self._discover(db, w, relative, info, bool(options["versioning"]))

    def _release(self, watch: str, limit: int) -> None:
        with self._db() as db:
            w = db.execute("SELECT * FROM watches WHERE id=?", (watch,)).fetchone()
            if not w or not json.loads(w["options"])["release_local"]:
                return
            if _folder_id(Path(w["source"])) != w["root_id"]:
                raise Conflict("Watch root replaced")
            rows = db.execute(
                """SELECT j.* FROM links l JOIN jobs j ON j.id=l.job
                 LEFT JOIN release_attempts r ON r.watch=l.watch AND r.job=l.job
                 WHERE l.watch=? AND j.state='done' AND l.released=0
                 ORDER BY COALESCE(r.attempted_at,0), l.relative LIMIT ?""",
                (watch, limit),
            ).fetchall()
        if not rows:
            return
        marker = self.s.lifecycle._batch_marker()
        failure = None
        for row in rows:
            try:
                self._release_link(watch, row, marker)
            except Interrupted:
                raise
            except Exception as exc:
                if failure is None:
                    failure = exc
                with self._db() as db:
                    db.execute(
                        """INSERT INTO release_attempts(watch,job,attempted_at) VALUES(?,?,?)
                        ON CONFLICT(watch,job) DO UPDATE SET attempted_at=excluded.attempted_at""",
                        (watch, row["id"], work_clock(db, time.time)),
                    )
        if failure is not None:
            raise failure

    def _release_link(self, watch: str, row: WorkRow, marker: str | None) -> None:
        source = Path(row["local"])
        if os.path.lexists(source):
            if source.resolve() != source or json.dumps(identity(source.lstat())) != row["stamp"]:
                raise Conflict("Source changed before release")
            rec = self.s._record(row["path"])
            if rec.revision() != row["revision"]:
                raise Conflict("Remote destination changed before release")

            def check(current: Record, info: os.stat_result) -> None:
                if (
                    current.revision() != row["revision"]
                    or json.dumps(identity(info)) != row["stamp"]
                ):
                    raise Conflict("Linked file changed before release")
                with self.s.jobs._db() as conn:
                    if not conn.execute(
                        "SELECT 1 FROM links WHERE watch=? AND job=? AND released=0",
                        (watch, row["id"]),
                    ).fetchone():
                        raise Conflict("Backup link changed during release")

            self.s.lifecycle._release(
                row["path"], source, rec.info.sha256, marker, before_release=check
            )
        with self._db() as db:
            db.execute("UPDATE links SET released=1 WHERE job=?", (row["id"],))
            db.execute("DELETE FROM release_attempts WHERE watch=? AND job=?", (watch, row["id"]))

    def run_pending(self, *, limit: int = 100, timeout: float | None = None) -> list[Job]:
        """Run one host tick, including one discovery page for each due watch."""
        self.s._require(Permission.DELETE)
        page_size(limit)
        with self._db() as db:
            watches = [
                r[0]
                for r in db.execute(
                    "SELECT id FROM watches ORDER BY checked_at, next_at LIMIT ?", (limit,)
                )
            ]
        ready = []
        for watch in watches:
            try:
                self.scan(watch, limit=limit)
                ready.append(watch)
            except Interrupted:
                raise
            except Exception as exc:
                self._record_tick(watch, exc)
        jobs = self.s.jobs.run_pending(limit=limit, timeout=timeout)
        for watch in ready:
            try:
                self._release(watch, limit)
            except Interrupted:
                raise
            except Exception as exc:
                self._record_tick(watch, exc)
            else:
                self._record_tick(watch, None)
        return jobs

    def _record_tick(self, watch: str, error: Exception | None) -> None:
        reason = type(error).__name__ if error else None
        if reason:
            logging.getLogger(__name__).warning("watch=%s error=%s", watch, reason)
        with self._db() as db:
            db.execute(
                "UPDATE watches SET checked_at=?,error=? WHERE id=?",
                (work_clock(db, time.time), reason, watch),
            )

    def run_loop(
        self,
        stop: Event,
        *,
        poll_seconds: float = 5,
        limit: int = 100,
        timeout: float | None = None,
    ) -> None:
        """Host-owned worker. Finish the current tick before stopping."""
        if poll_seconds <= 0:
            raise Invalid("Expected positive polling interval")
        while not stop.is_set():
            self.run_pending(limit=limit, timeout=timeout)
            stop.wait(poll_seconds)
