"""Host-owned recurring discovery. No daemon or paths exposed by the MCP adapter."""

import fnmatch
import hashlib
import json
import logging
import os
import re
import stat
import time
from collections.abc import Iterator, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from itertools import batched, islice
from pathlib import Path
from threading import Event, Lock
from typing import TYPE_CHECKING, Any, Protocol
from uuid import uuid4

import sqlalchemy as sa

from .adaptive import Interrupted, control
from .catalog import Record
from .cloud_tree import MAX_RECORD, checked_hex, decode, encode
from .jobs import Direction, Job, JobState, UploadOrigin
from .model import (
    Compression,
    Conflict,
    IntegrityError,
    Invalid,
    Missing,
    Permission,
    StorageError,
    UploadPolicy,
    logical,
    page_size,
)
from .range_source import RangeAccess, RangeSource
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


def _excluded(relative: str, patterns: list[str]) -> bool:
    if not patterns:
        return False
    if _matches(relative, patterns):
        return True
    parent = relative.rpartition("/")[0]
    while parent:
        if _matches(parent, patterns) or _matches(parent + "/", patterns):
            return True
        parent = parent.rpartition("/")[0]
    return False


def _folder_id(path: Path) -> str:
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or path.resolve(strict=True) != path:
        raise Conflict("Watch root changed")
    return json.dumps([info.st_dev, info.st_ino])


@dataclass(frozen=True)
class WatchEntry:
    name: str
    directory: bool
    revision: str = ""
    size: int = 0


@dataclass(frozen=True)
class WatchPage:
    entries: list[WatchEntry]
    next_position: int | None


class WatchSource(Protocol):
    """Trusted adapter for a host-selected logical tree. Never accepts host paths."""

    def identify(self, root: str) -> str: ...
    def page(
        self, root: str, identity: str, folder: str, position: int, limit: int
    ) -> WatchPage: ...
    def exists(self, root: str, identity: str, relative: str) -> bool: ...
    def access(self, source: RangeSource) -> RangeAccess: ...
    def release(self, source: RangeSource, sha256: str) -> None: ...


def _policy(opts: dict[str, Any]) -> UploadPolicy:
    return UploadPolicy(
        opts.get("policy", "versioned" if opts.get("versioning") else "latest_only")
    )


def _options(raw: str) -> dict[str, Any]:
    """Normalize 0.7 registrations before comparing or updating them."""
    opts: dict[str, Any] = json.loads(raw)
    opts["policy"] = _policy(opts)
    opts.pop("versioning", None)
    opts.setdefault("provider", None)
    opts.setdefault("paused", False)
    return opts


@dataclass(frozen=True)
class WatchStatus:
    id: str
    scanning: bool
    generation: int
    next_at: float
    error: str | None
    source: str | None
    provider: str | None
    destination: str
    policy: UploadPolicy
    interval_seconds: int
    delete_remote: bool
    release_local: bool
    exclude: list[str]
    paused: bool
    checked_at: float
    counts: dict[str, int]
    issues: int


class Backups:
    def __init__(self, store: "Storage"):
        self.s = store
        self.sources: dict[str, WatchSource] = {}
        self._directories: dict[str, Path] = {}
        self._readers: dict[Path, tuple[int, ExitStack, Iterator[os.DirEntry[str]]]] = {}
        self._lock = Lock()

    def close(self) -> None:
        with self._lock:
            for _, stack, _ in self._readers.values():
                stack.close()
            self._readers.clear()

    @property
    def providers(self) -> set[str]:
        return set(self.sources) | set(self._directories)

    def register_directory(self, provider: str, root: Path) -> None:
        """Authorize a logical MCP root without exposing its host path."""
        if not provider or provider in self.providers:
            raise Invalid("Choose a unique watch provider")
        resolved = self._local_root(root)
        self._directories[provider] = resolved
        try:
            self._restore_watches(provider)
        except Exception:
            del self._directories[provider]
            raise

    def _mounted(self, provider: str, relative: str) -> Path:
        root = self._directories.get(provider)
        if root is None:
            raise Conflict("Watch directory is not registered")
        return root / logical(relative, root=True)

    def register_source(self, provider: str, source: WatchSource) -> None:
        if not provider or provider in self.providers:
            raise Invalid("Choose a unique watch provider")
        self.s.jobs.register_range_source(provider, source.access)
        self._restore_watches(provider)
        self.sources[provider] = source

    @staticmethod
    def _prefix(provider: str) -> str:
        return "_mcs/operations/v1/watches/" + hashlib.sha256(provider.encode()).hexdigest() + "/"

    def _stage_watch(self, db: WorkDB, row: WorkRow, *, remove: bool = False) -> str | None:
        recovery = self.s._db.recovery
        opts = json.loads(row["options"])
        provider = opts.get("provider") or opts.get("mount")
        if not recovery or not provider:
            return None
        key = self._prefix(provider) + checked_hex(row["id"], 32)
        raw = encode(
            dict(
                namespace=self.s._space,
                source=opts["relative"] if opts.get("mount") else row["source"],
                destination=row["destination"],
                options=opts,
                id=row["id"],
            )
        )
        if len(raw) > MAX_RECORD:
            raise Invalid("Watch configuration exceeds recovery record size")
        db.execute(
            """INSERT INTO watch_publications(address,payload) VALUES(?,?)
                      ON CONFLICT(address) DO UPDATE SET payload=excluded.payload""",
            (key, None if remove else raw.decode()),
        )

        return key

    def _flush_watches(self, address: str | None = None) -> None:
        recovery = self.s._db.recovery
        if not recovery:
            return
        if address is None:
            with self._db() as db:
                if not db.execute("SELECT 1 FROM watch_publications LIMIT 1").fetchone():
                    return
        cursor = ""
        while True:
            control.get().check()
            # A user operation must confirm its own write. Background replay
            # visits each pending address at most once per pass.
            with self._db() as db:
                db.execute("BEGIN IMMEDIATE")
                if address:
                    row = db.execute(
                        "SELECT address,payload FROM watch_publications WHERE address=?", (address,)
                    ).fetchone()
                else:
                    row = db.execute(
                        "SELECT address,payload FROM watch_publications WHERE address>? ORDER BY address LIMIT 1",
                        (cursor,),
                    ).fetchone()
                if not row:
                    return
                cursor, payload = row
                try:
                    if payload is None:
                        recovery.tree.delete_operation(cursor)
                    else:
                        recovery.tree.publish_operation(cursor, payload.encode())
                except Interrupted:
                    raise
                except Exception:
                    if address:
                        raise StorageError(
                            "Local watch change committed. Cloud publication pending"
                        ) from None
                    continue
                db.execute("DELETE FROM watch_publications WHERE address=?", (cursor,))
                if address:
                    return

    def _require_published(self, db: WorkDB, watch: str, opts: dict[str, Any]) -> None:
        provider = opts.get("provider") or opts.get("mount")
        if (
            provider
            and self.s._db.recovery
            and db.execute(
                "SELECT 1 FROM watch_publications WHERE address=?",
                (self._prefix(provider) + watch,),
            ).fetchone()
        ):
            raise StorageError("Cloud watch publication pending")

    def _restore_watches(self, provider: str) -> None:
        recovery = self.s._db.recovery
        if not recovery:
            return
        self.s._require(Permission.DELETE)
        self._flush_watches()
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute(
                "SELECT 1 FROM recovered_sources WHERE provider=?", (provider,)
            ).fetchone():
                return
            prefix = self._prefix(provider)
            if db.execute(
                "SELECT 1 FROM watch_publications WHERE address LIKE ? LIMIT 1", (prefix + "%",)
            ).fetchone():
                raise StorageError("Cloud watch publication pending")
            for entry in recovery.tree.op.list(prefix, recursive=True):
                if entry.path.endswith("/"):
                    continue
                raw = decode(recovery.tree.read(entry.path))
                key = checked_hex(raw["id"], 32)
                source = logical(raw["source"], root=True)
                destination = logical(raw["destination"])
                opts = raw["options"]
                if (
                    prefix + key != entry.path
                    or raw["namespace"] != self.s._space
                    or (opts.get("provider") or opts.get("mount")) != provider
                    or bool(opts.get("mount")) != (provider in self._directories)
                    or (
                        opts.get("mount")
                        and (opts.get("provider") or opts.get("relative") != source)
                    )
                ):
                    raise Conflict("Mismatched recovered watch")
                if opts.get("mount"):
                    source = str(self._mounted(provider, source))
                self._validate(opts)
                _policy(opts)
                # Rebind only on explicit resume. Never trust a previous VM's inode
                # or silently replay a destructive policy after losing local state.
                opts["paused"] = True
                self._overlap(db, source, destination, opts, "", key)
                db.execute(
                    """INSERT INTO watches(id,source,root_id,destination,options)
                          VALUES(?,?,?,?,?) ON CONFLICT(id) DO NOTHING""",
                    (key, source, "", destination, json.dumps(opts)),
                )
            for ids in batched(recovery.tree.required_ids(prefix), 128):
                placeholders = ",".join("?" for _ in ids)
                count = db.execute(
                    f"SELECT COUNT(*) FROM watches WHERE id IN ({placeholders})", ids
                ).fetchone()
                if not count or count[0] != len(ids):
                    raise IntegrityError("Missing watch configuration")
            db.execute("INSERT INTO recovered_sources(provider) VALUES(?)", (provider,))

    def _provider(self, opts: dict[str, Any]) -> WatchSource | None:
        name = opts.get("provider")
        if not name:
            return None
        if name not in self.sources:
            raise Conflict("Watch provider is not registered")
        return self.sources[name]

    @contextmanager
    def _db(self) -> Iterator[WorkDB]:
        self.s._require(Permission.MANAGE, Permission.READ, Permission.WRITE)
        with self.s.jobs._db() as db:
            yield db

    def _validate(self, opts: dict[str, Any]) -> None:
        if (
            any(type(opts[k]) is not bool for k in ("delete_remote", "release_local"))
            or type(opts["interval"]) is not int
            or opts["interval"] < 1
        ):
            raise Invalid("Invalid watch policy")
        exclude = opts["exclude"]
        if isinstance(exclude, str) or not all(isinstance(p, str) and p for p in exclude):
            raise Invalid("Expected exclusion patterns")
        if opts["release_local"] and (opts["delete_remote"] or not self.s._db.recovery):
            raise Invalid("Source release needs cloud recovery and independent remote retention")

    @staticmethod
    def _overlap(
        db: WorkDB,
        source: str,
        destination: str,
        opts: dict[str, Any],
        root_id: str,
        watch: str | None = None,
    ) -> str | None:
        for row in db.execute("SELECT * FROM watches"):
            if row["id"] == watch:
                continue
            prior, old = row["destination"], _options(row["options"])
            if (prior, row["source"], old, row["root_id"]) == (destination, source, opts, root_id):
                return str(row["id"])
            if (
                prior == destination
                or destination.startswith(prior + "/")
                or prior.startswith(destination + "/")
            ):
                raise Conflict("Overlapping backup destinations")
            if opts.get("provider") == old.get("provider") and (
                opts["release_local"] or old["release_local"]
            ):
                other = Path(row["source"])
                if Path(source).is_relative_to(other) or other.is_relative_to(Path(source)):
                    raise Conflict("Cannot release a source shared with another watch")
        return None

    def _local_root(self, source: Path) -> Path:
        if source.is_symlink():
            raise Invalid("Choose a real source directory")
        source = source.resolve(strict=True)
        if source.is_relative_to(self.s._root) or self.s._root.is_relative_to(source):
            raise Invalid("The watched folder and storage root must be separate")
        _folder_id(source)
        return source

    def watch(
        self,
        source: Path,
        destination: str,
        *,
        versioning: bool | None = None,
        policy: UploadPolicy | None = None,
        interval_seconds: int = 300,
        delete_remote: bool = False,
        release_local: bool = False,
        exclude: Sequence[str] = (),
    ) -> str:
        """Register a trusted local directory. Only host code has this capability."""
        self.s._require(Permission.MANAGE, Permission.READ, Permission.WRITE, Permission.DELETE)
        if versioning is not None and (type(versioning) is not bool or policy is not None):
            raise Invalid("Choose either versioning or policy")
        source = self._local_root(source)
        selected = policy or (
            UploadPolicy.VERSIONED if versioning is not False else UploadPolicy.LATEST_ONLY
        )
        return self._register(
            str(source),
            destination,
            None,
            _folder_id(source),
            selected,
            interval_seconds,
            delete_remote,
            release_local,
            exclude,
        )

    def watch_folder(
        self,
        source: str,
        destination: str,
        *,
        provider: str | None = None,
        policy: UploadPolicy = UploadPolicy.VERSIONED,
        interval_seconds: int = 300,
        delete_remote: bool = False,
        release_local: bool = False,
        exclude: list[str] | None = None,
    ) -> WatchStatus:
        """Watch a logical folder. Empty source selects the registered root. Deletions default to off."""
        self.s._require(Permission.MANAGE, Permission.READ, Permission.WRITE, Permission.DELETE)
        logical(source, root=True)
        if provider is None and len(self.providers) == 1:
            provider = next(iter(self.providers))
        if provider is not None and provider in self._directories:
            directory = self._mounted(provider, source)
            return self.status(
                self._register(
                    str(directory),
                    destination,
                    None,
                    _folder_id(directory),
                    policy,
                    interval_seconds,
                    delete_remote,
                    release_local,
                    exclude or (),
                    mount=provider,
                    relative=source,
                )
            )
        if provider is None or provider not in self.sources:
            raise Invalid("Select a registered source provider")
        ident = self.sources[provider].identify(source)
        return self.status(
            self._register(
                source,
                destination,
                provider,
                ident,
                policy,
                interval_seconds,
                delete_remote,
                release_local,
                exclude or (),
            )
        )

    def _register(
        self,
        source: str,
        destination: str,
        provider: str | None,
        root_id: str,
        policy: UploadPolicy,
        interval: int,
        delete: bool,
        release: bool,
        exclude: Sequence[str],
        *,
        mount: str | None = None,
        relative: str = "",
    ) -> str:
        logical(destination)
        opts = dict(
            provider=provider,
            policy=UploadPolicy(policy),
            interval=interval,
            delete_remote=delete,
            release_local=release,
            exclude=exclude,
            paused=False,
        )
        if mount:
            opts.update(mount=mount, relative=relative)
        self._validate(opts)
        opts["exclude"] = list(exclude)
        self._flush_watches()
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            prior = self._overlap(db, source, destination, opts, root_id)
            if prior:
                self._require_published(db, prior, opts)
                return prior
            key = uuid4().hex
            db.execute(
                "INSERT INTO watches(id,source,root_id,destination,options) VALUES(?,?,?,?,?)",
                (key, source, root_id, destination, json.dumps(opts)),
            )
            address = self._stage_watch(db, self._get(db, key))
        if address:
            self._flush_watches(address)
        return key

    def list_watches(self, *, after: str = "", limit: int = 100) -> list[WatchStatus]:
        """Page through watches by ID. Physical host paths stay private."""
        with self._db() as db:
            return [
                self._status(db, row)
                for row in db.execute(
                    "SELECT * FROM watches WHERE id>? ORDER BY id LIMIT ?",
                    (after, page_size(limit)),
                )
            ]

    def status(self, watch: str) -> WatchStatus:
        with self._db() as db:
            return self._status(db, self._get(db, watch))

    @staticmethod
    def _get(db: WorkDB, watch: str) -> WorkRow:
        row = db.execute("SELECT * FROM watches WHERE id=?", (watch,)).fetchone()
        if not row:
            raise Missing("No such watch")
        return row

    @staticmethod
    def _status(db: WorkDB, row: WorkRow) -> WatchStatus:
        opts = json.loads(row["options"])
        counts = {}
        error = row["error"]
        for state, count, reason in db.execute(
            """SELECT j.state,count(*),min(j.error) FROM links l JOIN jobs j ON j.id=l.job
               WHERE l.watch=? GROUP BY j.state ORDER BY j.state""",
            (row["id"],),
        ):
            counts[state] = count
            if state in ("failed", "cancelled", "waiting"):
                error = error or reason or state.capitalize()
        issues = db.execute(
            "SELECT count(*) FROM scan_issues WHERE watch=?", (row["id"],)
        ).fetchone()
        assert issues
        return WatchStatus(
            row["id"],
            bool(row["scanning"]),
            row["pass"],
            row["next_at"],
            error or ("Conflict" if issues[0] else None),
            row["source"] if opts.get("provider") else opts.get("relative"),
            opts.get("provider") or opts.get("mount"),
            row["destination"],
            _policy(opts),
            opts["interval"],
            opts["delete_remote"],
            opts["release_local"],
            opts["exclude"],
            opts.get("paused", False),
            row["checked_at"],
            counts,
            issues[0],
        )

    def update(
        self,
        watch: str,
        *,
        policy: UploadPolicy | None = None,
        interval_seconds: int | None = None,
        delete_remote: bool | None = None,
        release_local: bool | None = None,
        exclude: list[str] | None = None,
    ) -> WatchStatus:
        """Change future discovery and retention. Existing queued jobs keep their policy."""
        return self._configure(
            watch,
            policy=policy,
            interval=interval_seconds,
            delete_remote=delete_remote,
            release_local=release_local,
            exclude=exclude,
        )

    def pause(self, watch: str) -> WatchStatus:
        """Suspend discovery and local cleanup. Already queued uploads remain independent."""
        return self._configure(watch, paused=True)

    def resume(self, watch: str) -> WatchStatus:
        """Resume discovery immediately, preserving previously verified links."""
        return self._configure(watch, paused=False)

    def _configure(self, watch: str, **changes: Any) -> WatchStatus:
        self.s._require(Permission.DELETE)
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = self._get(db, watch)
            opts = _options(row["options"])
            opts.update({k: v for k, v in changes.items() if v is not None})
            opts["policy"] = _policy(opts)
            self._validate(opts)
            self._overlap(db, row["source"], row["destination"], opts, row["root_id"], watch)
            if not row["root_id"] and not opts.get("paused"):
                provider = self._provider(opts)
                if provider is not None:
                    identity = provider.identify(row["source"])
                elif opts.get("mount"):
                    identity = _folder_id(self._mounted(opts["mount"], opts["relative"]))
                else:
                    raise Conflict("Missing watch provider")
                db.execute(
                    "UPDATE watches SET root_id=? WHERE id=?",
                    (identity, watch),
                )
            db.execute(
                "UPDATE watches SET options=?,next_at=0,scanning=0,error=NULL WHERE id=?",
                (json.dumps(opts), watch),
            )
            db.execute("DELETE FROM scan_dirs WHERE watch=?", (watch,))
            db.execute("DELETE FROM scan_entries WHERE watch=?", (watch,))
            db.execute("DELETE FROM scan_issues WHERE watch=?", (watch,))
            address = self._stage_watch(db, self._get(db, watch))
        if address:
            self._flush_watches(address)
        return self.status(watch)

    def unwatch(self, watch: str) -> None:
        """Stop discovery and cleanup. Already queued uploads remain ordinary jobs."""
        self.s._require(Permission.DELETE)
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            address = self._stage_watch(db, self._get(db, watch), remove=True)
            db.execute("DELETE FROM scan_issues WHERE watch=?", (watch,))
            db.execute("DELETE FROM watches WHERE id=?", (watch,))
            db.execute("DELETE FROM scan_dirs WHERE watch=?", (watch,))
            db.execute("DELETE FROM scan_entries WHERE watch=?", (watch,))
            db.execute("DELETE FROM release_attempts WHERE watch=?", (watch,))
            db.execute("DELETE FROM links WHERE watch=?", (watch,))
        if address:
            self._flush_watches(address)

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
        entry: WatchEntry,
        opts: dict[str, Any],
    ) -> None:
        path = logical(w["destination"] + "/" + relative)
        stamp = entry.revision
        link = db.execute(
            """SELECT l.previous,j.* FROM links l JOIN jobs j ON j.id=l.job
                           WHERE l.watch=? AND l.relative=?""",
            (w["id"], relative),
        ).fetchone()
        previous = ""
        if link:
            db.execute(
                "UPDATE links SET pass=?, released=CASE WHEN released=2 THEN 0 ELSE released END WHERE watch=? AND relative=?",
                (w["pass"], w["id"], relative),
            )
            changed_policy = (
                link["state"] == JobState.FAILED
                and link["policy"] != _policy(opts)
                and (link["previous"] or link["policy"] == UploadPolicy.CREATE_ONLY)
            )
            if link["stamp"] == stamp and link["state"] != JobState.DONE and not changed_policy:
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
        policy = _policy(opts)
        baseline = ""
        with self.s._db.engine.connect() as c:
            generation = self.s._db.generation(c, path)
            try:
                current = self.s._db.lookup(c, path)
            except Missing:
                previous = ""
            else:
                baseline = current.revision()
                if previous:
                    if current.info.archived or not self.s._db.watch_owner(
                        c, current, w["id"], previous
                    ):
                        self._issue(db, w["id"], relative)
                        return
                    if link and link["stamp"] == stamp and link["state"] == JobState.DONE:
                        return
                elif not current.info.archived and self.s._db.watch_owner(c, current, w["id"]):
                    previous = current.link()
                elif policy != UploadPolicy.CREATE_ONLY:
                    # An unowned destination may only be adopted with identical bytes.
                    policy = UploadPolicy.SKIP_UNCHANGED
        provider = opts.get("provider")
        local = (
            "/".join(filter(None, (w["source"], relative)))
            if provider
            else str(Path(w["source"]) / relative)
        )
        ident = uuid4().hex
        self.s.jobs._insert(
            db,
            ident,
            path,
            local,
            Direction.UPLOAD,
            entry.size,
            stamp,
            None,
            Compression.NONE if provider else Compression.AUTO,
            policy,
            baseline,
            generation,
            provider=provider,
        )
        if provider:
            self.s.jobs._add_origin(db, ident, UploadOrigin(local, stamp, time.time_ns()))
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
        patterns = json.loads(w["options"])["exclude"]
        rows = db.execute(
            """SELECT l.relative,l.previous,l.released,j.* FROM links l JOIN jobs j ON j.id=l.job
                          WHERE l.watch=? AND l.pass<? LIMIT ?""",
            (w["id"], w["pass"], limit + 1),
        ).fetchall()
        for row in rows[:limit]:
            # Released originals and exclusions are not user deletion signals.
            if (
                row["released"]
                or _excluded(row["relative"], patterns)
                or self._exists(w, row["relative"])
            ):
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
                        if not rec.matches_link(revision) or not catalog.watch_owner(
                            c, rec, w["id"], revision
                        ):
                            raise Conflict("Remote source link no longer matches")
                        self._check_root(w)
                        if self._exists(w, row["relative"]):
                            raise Conflict("Source changed during trash reconciliation")
                        self.s.versions._trash(c, rec)
            if trash or not revision:
                db.execute("DELETE FROM links WHERE job=?", (row["id"],))
                db.execute(
                    "DELETE FROM release_attempts WHERE watch=? AND job=?", (w["id"], row["id"])
                )
            else:
                # Absences observed while mirroring is off must not become
                # deletion events when a user enables the policy later.
                db.execute(
                    "UPDATE links SET pass=?, released=2 WHERE job=?", (w["pass"], row["id"])
                )
        return len(rows) <= limit

    def _check_root(self, w: WorkRow) -> None:
        opts = json.loads(w["options"])
        if opts.get("mount") and self._mounted(opts["mount"], opts["relative"]) != Path(
            w["source"]
        ):
            raise Conflict("Watch directory binding changed")
        provider = self._provider(opts)
        current = provider.identify(w["source"]) if provider else _folder_id(Path(w["source"]))
        if current != w["root_id"]:
            raise Conflict("Watch root replaced")

    def _exists(self, w: WorkRow, relative: str) -> bool:
        provider = self._provider(json.loads(w["options"]))
        if provider:
            return provider.exists(w["source"], w["root_id"], relative)
        src = Path(w["source"]) / relative
        if src.parent.resolve() != src.parent:
            raise Conflict("Source directory redirected")
        try:
            src.lstat()
        except FileNotFoundError:
            return False
        return True

    @staticmethod
    def _issue(db: WorkDB, watch: str, relative: str) -> None:
        db.execute("INSERT INTO scan_issues VALUES (?,?) ON CONFLICT DO NOTHING", (watch, relative))

    def _local_page(self, path: Path, position: int, limit: int) -> WatchPage:
        try:
            info = path.lstat()
        except FileNotFoundError:
            return WatchPage([], None)
        if not stat.S_ISDIR(info.st_mode) or path.resolve() != path:
            raise Conflict("Source directory redirected")
        # Save only a cursor, never materialize an entire directory in a write transaction.
        # On restart replay the directory stream to the last committed offset.
        with self._lock:
            reader = self._readers.pop(path, None)
            if reader is not None and reader[0] != position:
                reader[1].close()
                reader = None
            stack = ExitStack()
            try:
                entries: Iterator[os.DirEntry[str]]
                if reader is None:
                    entries = stack.enter_context(os.scandir(path))
                    for _ in islice(entries, position):
                        control.get().check()
                else:
                    _, stack, entries = reader
                names = [e.name for e in islice(entries, limit)]
                next_position = position + limit if len(names) == limit else None
                if next_position is not None:
                    if len(self._readers) >= 64:
                        self._readers.pop(next(iter(self._readers)))[1].close()
                    self._readers[path] = (next_position, stack.pop_all(), entries)
            finally:
                stack.close()
        result = []
        for name in names:
            try:
                info = (path / name).lstat()
            except FileNotFoundError:
                continue
            if stat.S_ISDIR(info.st_mode):
                result.append(WatchEntry(name, True))
            elif stat.S_ISREG(info.st_mode):
                result.append(WatchEntry(name, False, json.dumps(identity(info)), info.st_size))
        return WatchPage(result, next_position)

    def scan(self, watch: str, *, limit: int = 100, force: bool = False) -> bool:
        """Discover one page under the saved policy. True means finished, paused or not due."""
        self.s._require(Permission.DELETE)
        remaining = page_size(limit)
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            w = self._get(db, watch)
            opts = json.loads(w["options"])
            if opts.get("paused"):
                return True
            self._require_published(db, watch, opts)
            if not w["scanning"]:
                if not force and w["next_at"] > work_clock(db, time.time):
                    return True
                db.execute("UPDATE watches SET scanning=1,pass=pass+1 WHERE id=?", (watch,))
                db.execute("DELETE FROM scan_issues WHERE watch=?", (watch,))
                db.execute("INSERT INTO scan_dirs(watch,relative) VALUES(?, '')", (watch,))
                w = self._get(db, watch)
        self._check_root(w)
        provider = self._provider(opts)
        while remaining:
            control.get().check()
            with self._db() as db:
                folder = db.execute(
                    "SELECT * FROM scan_dirs WHERE watch=? ORDER BY relative LIMIT 1", (watch,)
                ).fetchone()
            page = None
            if folder:
                relative = folder["relative"]
                position = folder["position"] or 0
                page = (
                    provider.page(w["source"], w["root_id"], relative, position, remaining)
                    if provider
                    else self._local_page(Path(w["source"]) / relative, position, remaining)
                )
                if len(page.entries) > remaining or (
                    page.next_position is not None and page.next_position <= position
                ):
                    raise Invalid("Invalid discovery page")
                self._check_root(w)
            with self._db() as db:
                db.execute("BEGIN IMMEDIATE")
                current = self._get(db, watch)
                if not current["scanning"] or current["pass"] != w["pass"]:
                    return not current["scanning"]
                if not folder or page is None:
                    # Never infer deletions from an incomplete or conflicting inventory.
                    conflict = db.execute(
                        "SELECT 1 FROM scan_issues WHERE watch=? LIMIT 1", (watch,)
                    ).fetchone()
                    done = bool(conflict) or self._missing(db, w, remaining, opts["delete_remote"])
                    if done:
                        db.execute(
                            "UPDATE watches SET scanning=0,next_at=?,error=NULL WHERE id=?",
                            (work_clock(db, time.time) + opts["interval"], watch),
                        )
                    return done
                claimed = db.execute(
                    "UPDATE scan_dirs SET position=? WHERE watch=? AND relative=? AND position=?",
                    (page.next_position or 0, watch, relative, position),
                )
                if not claimed.rowcount:
                    return False
                collision = False
                if position == 0:
                    try:
                        self._folder(
                            logical(w["destination"] + ("/" + relative if relative else ""))
                        )
                    except Conflict:
                        collision = True
                        self._issue(db, watch, relative)
                if not collision:
                    for entry in page.entries:
                        control.get().check()
                        self._scan_entry(db, w, relative, entry, opts)
                if collision or page.next_position is None:
                    db.execute(
                        "DELETE FROM scan_dirs WHERE watch=? AND relative=?", (watch, relative)
                    )
                remaining -= (
                    remaining if page.next_position is not None else max(1, len(page.entries))
                )
        return False

    def _scan_entry(
        self, db: WorkDB, w: WorkRow, folder: str, entry: WatchEntry, options: dict[str, Any]
    ) -> None:
        name = entry.name
        relative = f"{folder}/{name}" if folder else name
        patterns = options["exclude"]
        if _matches(relative, patterns) or (
            entry.directory and re.fullmatch(r"\.mcs-release-[a-z0-9_]{8}", name)
        ):
            return
        try:
            if "/" in name:
                raise Invalid("Invalid entry")
            logical(f"{w['destination']}/{relative}")
        except (Invalid, UnicodeError):
            self._issue(db, w["id"], hashlib.sha256(os.fsencode(relative)).hexdigest())
            logging.getLogger(__name__).warning("watch=%s skipped an invalid path", w["id"])
            return
        if entry.directory:
            if not _matches(relative + "/", patterns):
                db.execute(
                    "INSERT INTO scan_dirs(watch,relative) VALUES(?,?) ON CONFLICT DO NOTHING",
                    (w["id"], relative),
                )
        elif entry.revision and entry.size >= 0:
            self._discover(db, w, relative, entry, options)

    def _release(self, watch: str, limit: int) -> None:
        with self._db() as db:
            w = db.execute("SELECT * FROM watches WHERE id=?", (watch,)).fetchone()
            if not w or not json.loads(w["options"])["release_local"]:
                return
            if json.loads(w["options"]).get("paused"):
                return
            self._check_root(w)
            rows = db.execute(
                """SELECT j.*,l.relative FROM links l JOIN jobs j ON j.id=l.job
                 LEFT JOIN release_attempts r ON r.watch=l.watch AND r.job=l.job
                 WHERE l.watch=? AND j.state='done' AND l.released=0
                 ORDER BY COALESCE(r.attempted_at,0), l.relative LIMIT ?""",
                (watch, limit),
            ).fetchall()
        if not rows:
            return
        patterns = json.loads(w["options"])["exclude"]
        marker = None
        failure = None
        for row in rows:
            if _excluded(row["relative"], patterns):
                self._defer_release(watch, row["id"])
                continue
            try:
                if marker is None:
                    marker = self.s.lifecycle._batch_marker()
                self._release_link(watch, row, marker)
            except Interrupted:
                raise
            except Exception as exc:
                if failure is None:
                    failure = exc
                self._defer_release(watch, row["id"])
        if failure is not None:
            raise failure

    def _defer_release(self, watch: str, job: str) -> None:
        with self._db() as db:
            db.execute(
                """INSERT INTO release_attempts(watch,job,attempted_at)
                   SELECT watch,job,? FROM links WHERE watch=? AND job=?
                   ON CONFLICT(watch,job) DO UPDATE SET attempted_at=excluded.attempted_at""",
                (work_clock(db, time.time), watch, job),
            )

    def _check_release_link(self, watch: str, job: str) -> None:
        with self._db() as db:
            opts = json.loads(self._get(db, watch)["options"])
            self._require_published(db, watch, opts)
            row = db.execute(
                "SELECT relative FROM links WHERE watch=? AND job=? AND released=0",
                (watch, job),
            ).fetchone()
            if (
                not row
                or opts.get("paused")
                or not opts["release_local"]
                or _excluded(row["relative"], opts["exclude"])
            ):
                raise Conflict("Backup link changed during release")

    def record_release(self, source: RangeSource) -> None:
        """Fence host-approved releases before removal, including other destinations watching the same revision."""
        self._mark_release(source, True)

    def withdraw_release(self, source: RangeSource) -> None:
        """Undo an intent only after the host confirms the original revision still exists."""
        self._mark_release(source, False)

    def _mark_release(self, source: RangeSource, released: bool) -> None:
        self.s._require(Permission.MANAGE, Permission.READ, Permission.DELETE)
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            if released and db.execute("SELECT 1 FROM watch_publications LIMIT 1").fetchone():
                raise Conflict("Watch publication pending")
            db.execute(
                """UPDATE links SET released=? WHERE released=? AND job IN
                         (SELECT id FROM jobs WHERE provider=? AND local=? AND direction='upload'
                          AND stamp=? AND size=?)""",
                (
                    int(released),
                    int(not released),
                    source.provider,
                    source.locator,
                    source.revision,
                    source.size,
                ),
            )

    def _release_link(self, watch: str, row: WorkRow, marker: str | None) -> None:
        source = Path(row["local"])
        if row["provider"]:
            with self._db() as db:
                w = self._get(db, watch)
                opts = json.loads(w["options"])
                provider = self._provider(opts)
                if not provider or opts.get("paused") or not opts["release_local"]:
                    return
            rec = self.s._record(row["path"])
            if not rec.matches_link(row["revision"]) or rec.info.sha256 != row["digest"]:
                raise Conflict("Remote destination changed before release")
            self._check_root(w)
            with self.s.lifecycle._release_guard(rec, marker, watch=(watch, row["revision"])):
                self._check_release_link(watch, row["id"])
                provider.release(
                    RangeSource(row["provider"], row["local"], row["stamp"], row["size"]),
                    row["digest"],
                )
        elif os.path.lexists(source):
            if source.resolve() != source or json.dumps(identity(source.lstat())) != row["stamp"]:
                raise Conflict("Source changed before release")
            rec = self.s._record(row["path"])
            if not rec.matches_link(row["revision"]):
                raise Conflict("Remote destination changed before release")

            def check(current: Record, info: os.stat_result) -> None:
                if (
                    not current.matches_link(row["revision"])
                    or json.dumps(identity(info)) != row["stamp"]
                ):
                    raise Conflict("Linked file changed before release")
                self._check_release_link(watch, row["id"])

            self.s.lifecycle._release(
                row["path"],
                source,
                rec.info.sha256,
                marker,
                before_release=check,
                watch=(watch, row["revision"]),
            )
        with self._db() as db:
            db.execute("UPDATE links SET released=1 WHERE job=?", (row["id"],))
            db.execute("DELETE FROM release_attempts WHERE watch=? AND job=?", (watch, row["id"]))

    def has_errors(self) -> bool:
        """Summarize discovery, publication and transfer failures without listing host paths."""
        with self._db() as db:
            return bool(
                db.execute("""SELECT 1 WHERE
                EXISTS(SELECT 1 FROM watch_publications) OR
                EXISTS(SELECT 1 FROM watches WHERE error IS NOT NULL) OR
                EXISTS(SELECT 1 FROM scan_issues) OR
                EXISTS(SELECT 1 FROM links l JOIN jobs j ON j.id=l.job
                  WHERE j.state IN ('failed','waiting','cancelled'))""").fetchone()
            )

    def run_pending(self, *, limit: int = 100, timeout: float | None = None) -> list[Job]:
        """Run discovery, the shared transfer queue (including standalone jobs) and release."""
        return self.tick(limit=limit, timeout=timeout, transfer=True)

    def tick(
        self, *, limit: int = 100, timeout: float | None = None, transfer: bool = False
    ) -> list[Job]:
        """Advance watches independently when a continuous transfer worker is running."""
        self.s._require(Permission.DELETE)
        page_size(limit)
        self._flush_watches()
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
        jobs = self.s.jobs.run_pending(limit=limit, timeout=timeout) if transfer else []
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
