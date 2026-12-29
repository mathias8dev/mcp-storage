"""Persistent transfer jobs for local or explicitly shared workers."""

import errno
import hashlib
import json
import logging
import os
import shutil
import sqlite3
import time
from collections import deque
from collections.abc import Callable, Iterator
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import closing, contextmanager
from dataclasses import dataclass
from enum import StrEnum
from itertools import batched
from pathlib import Path
from threading import Event, Thread
from typing import TYPE_CHECKING, Protocol
from uuid import uuid4

import opendal
import sqlalchemy as sa

from .adaptive import TRANSIENT, Deferred, Interrupted, control, controlled
from .catalog import Record
from .cloud_tree import checked_hex, decode, encode
from .model import (
    Compression,
    Conflict,
    Forbidden,
    IntegrityError,
    Invalid,
    Missing,
    Permission,
    StorageError,
    UploadPolicy,
    logical,
    page_size,
)
from .payload import BLOCK, Block
from .range_source import RangeAccess, RangeCursor, RangeSource
from .schema import job_commits
from .staging import Prepared, identity, prepare
from .work_queue import SharedWork, WorkDB, WorkRow, sqlite_schema, work_clock

if TYPE_CHECKING:
    from .storage import Storage


class Direction(StrEnum):
    UPLOAD = "upload"
    DOWNLOAD = "download"


class _RestorePhase(StrEnum):
    PUBLISHING = "publishing"
    PUBLISHED = "published"


class JobState(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    WAITING = "waiting"
    FAILED = "failed"
    CANCELLED = "cancelled"
    DONE = "done"


@dataclass(frozen=True)
class Job:
    id: str
    path: str
    direction: Direction
    state: JobState
    size: int
    confirmed: int
    attempts: int
    retry_at: float
    error: str | None
    policy: UploadPolicy = UploadPolicy.CREATE_ONLY
    failures: int = 0
    sha256: str | None = None
    destination: str | None = None


def _job(row: WorkRow) -> Job:
    return Job(
        row["id"],
        row["path"],
        Direction(row["direction"]),
        JobState(row["state"]),
        row["size"],
        row["confirmed"],
        row["attempts"],
        row["retry_at"],
        row["error"],
        UploadPolicy(row["policy"]),
        row["failures"],
        row["digest"],
        row["local"] if row["direction"] == Direction.DOWNLOAD and row["provider"] else None,
    )


@dataclass(frozen=True)
class UploadOrigin:
    """Optional logical source receipt supplied by a trusted host, never a physical path."""

    path: str
    revision: str
    submitted_ns: int
    snapshot: bool = False

    def __post_init__(self) -> None:
        logical(self.path)
        if (
            not isinstance(self.revision, str)
            or not 1 <= len(self.revision) <= 1024
            or type(self.submitted_ns) is not int
            or not 0 < self.submitted_ns < 2**63
            or type(self.snapshot) is not bool
        ):
            raise Invalid("Invalid upload origin")


class DownloadSink(Protocol):
    """Trusted host receiver. Acknowledge durable writes and verify SHA-256 before publication."""

    def resume(self) -> int: ...
    def append(self, offset: int, data: bytes) -> None: ...
    def commit(self) -> None: ...
    def discard(self) -> None: ...


class TransferJobs:
    """Explicitly pumped by the host or by a group sharing persistent source paths."""

    def __init__(self, store: "Storage", shared_group: str | None = None):
        self.s = store
        self._history = ""
        self._discard_snapshot: Callable[[UploadOrigin], None] | None = None
        self._sinks: dict[str, Callable[[str, str, int, str], DownloadSink]] = {}
        self._sources: dict[str, Callable[[RangeSource], RangeAccess]] = {}
        scope = (
            store._objects.identity,
            store._hybrid and not store._remote_writes,
            store._db.pg,
            store._db.recovery is not None,
        )
        token = hashlib.sha256(json.dumps(scope).encode()).hexdigest()
        self.file = store._root / f"jobs-{store._space}-{token}.sqlite3"
        self._shared = (
            SharedWork(store._db.engine, f"{store._space}/{token}/{shared_group}")
            if shared_group is not None
            else None
        )

    @contextmanager
    def _db(self) -> Iterator[WorkDB]:
        self.s._require(Permission.MANAGE, Permission.READ)
        if self._shared is not None:
            with self._shared.open() as shared:
                yield shared
            return
        if not self.file.exists():
            os.close(
                os.open(self.file, os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600)
            )
        if self.file.is_symlink() or not self.file.is_file():
            raise Conflict("Invalid transfer queue")
        with closing(sqlite3.connect(self.file, timeout=10)) as db, db:
            db.row_factory = sqlite3.Row
            sqlite_schema(db)
            yield db

    def enable_history(self, scope: str) -> None:
        """Mirror successful jobs under a host namespace. Never replay a recovered receipt."""
        self.s._require(Permission.MANAGE, Permission.READ, Permission.WRITE)
        recovery = self.s._db.recovery
        if not recovery or not scope:
            raise Invalid("Transfer history needs a scope and cloud recovery")
        prefix = "_mcs/operations/v1/jobs/" + hashlib.sha256(scope.encode()).hexdigest() + "/"
        if self._history and prefix != self._history:
            raise Conflict("Transfer history scope already set")
        tree = recovery.tree

        def read(key: str) -> tuple[tuple[str, bytes], int]:
            try:
                raw = tree.read(key)
            except IntegrityError:
                raw = b""
            return (key, raw), len(raw)

        with self._db() as db:
            if db.execute("SELECT 1 FROM imported_receipts WHERE scope=?", (prefix,)).fetchone():
                self._history = prefix
                return
        keys = (e.path for e in tree.op.list(prefix, recursive=True) if not e.path.endswith("/"))
        invalid = 0
        for batch in batched(tree.pool.map(keys, read, ordered=False), 128):
            with self._db() as db:
                db.execute("BEGIN IMMEDIATE")
                for key, raw in batch:
                    try:
                        self._import_receipt(db, prefix, key, raw)
                    except (
                        IntegrityError,
                        Invalid,
                        TypeError,
                        KeyError,
                        ValueError,
                        AttributeError,
                    ):
                        invalid += 1
        # Do not keep the shared work queue locked during cloud pagination.
        for ids in batched(tree.required_ids(prefix), 128):
            with self._db() as db:
                placeholders = ",".join("?" for _ in ids)
                count = db.execute(
                    f"SELECT COUNT(*) FROM jobs WHERE id IN ({placeholders})", ids
                ).fetchone()
                invalid += len(ids) - (count[0] if count else 0)
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            if invalid:
                db.execute(
                    "INSERT INTO history_issues(scope,invalid) VALUES(?,?) ON CONFLICT(scope) DO UPDATE SET invalid=excluded.invalid",
                    (prefix, invalid),
                )
            else:
                db.execute("DELETE FROM history_issues WHERE scope=?", (prefix,))
                db.execute(
                    "INSERT INTO imported_receipts(scope) VALUES(?) ON CONFLICT DO NOTHING",
                    (prefix,),
                )
        self._history = prefix

    def _history_ok(self) -> bool:
        if not self._history:
            return True
        with self._db() as db:
            return (
                db.execute(
                    "SELECT 1 FROM history_issues WHERE scope=?", (self._history,)
                ).fetchone()
                is None
            )

    def _import_receipt(self, db: WorkDB, prefix: str, key: str, raw: bytes) -> None:
        data = decode(raw)
        ident = checked_hex(data["id"], 32)
        size = data["size"]
        attempts = data["attempts"]
        if (
            key != prefix + ident
            or data["namespace"] != self.s._space
            or type(size) is not int
            or not 0 <= size < 2**63
            or type(attempts) is not int
            or not 1 <= attempts < 2**63
        ):
            raise IntegrityError("Invalid job receipt")
        origin = UploadOrigin(**data["origin"]) if data["origin"] is not None else None
        target = data.get("destination")
        if target is not None:
            logical(target)
            if data["direction"] != Direction.DOWNLOAD:
                raise IntegrityError("Invalid restore destination")
        created = db.execute(
            """INSERT INTO jobs(id,path,local,provider,direction,state,size,confirmed,
                 digest,compression,policy,attempts) VALUES(?,?,?,?,?,'done',?,?,?,?,?,?)
                 ON CONFLICT(id) DO NOTHING""",
            (
                ident,
                logical(data["path"]),
                target or "",
                "recovered" if target else None,
                Direction(data["direction"]),
                size,
                size,
                checked_hex(data["digest"]),
                Compression.NONE,
                UploadPolicy(data["policy"]),
                attempts,
            ),
        )
        if created.rowcount and origin:
            self._add_origin(db, ident, origin)

    @staticmethod
    def _add_origin(db: WorkDB, ident: str, origin: UploadOrigin) -> None:
        db.execute(
            "INSERT INTO job_origins(job,source,stamp,submitted_ns,snapshot) VALUES(?,?,?,?,?)",
            (ident, origin.path, origin.revision, origin.submitted_ns, int(origin.snapshot)),
        )

    def latest_upload(self, source: str) -> tuple[Job, UploadOrigin] | None:
        """Historical success only. Check both endpoints again before any release."""
        with self._db() as db:
            row = db.execute(
                """SELECT j.*,o.stamp AS source_revision,o.submitted_ns,o.snapshot
                     FROM job_origins o JOIN jobs j ON j.id=o.job
                     WHERE o.source=? AND j.state='done' AND j.direction='upload'
                     ORDER BY o.submitted_ns DESC LIMIT 1""",
                (logical(source),),
            ).fetchone()
            if row is None:
                return None
            return _job(row), UploadOrigin(
                source, row["source_revision"], row["submitted_ns"], bool(row["snapshot"])
            )

    def _publish_receipt(self, ident: str, owner: str) -> None:
        if not self._history:
            return
        recovery = self.s._db.recovery
        if recovery is None:
            raise Conflict("Cloud recovery unavailable")
        with self._db() as db:
            row = db.execute("SELECT * FROM jobs WHERE id=? AND owner=?", (ident, owner)).fetchone()
            if not row:
                raise Conflict("Transfer lease lost")
            ref = db.execute("SELECT * FROM job_origins WHERE job=?", (ident,)).fetchone()
            origin = (
                dict(
                    path=ref["source"],
                    revision=ref["stamp"],
                    submitted_ns=ref["submitted_ns"],
                    snapshot=bool(ref["snapshot"]),
                )
                if ref
                else None
            )
            raw = encode(
                dict(
                    namespace=self.s._space,
                    id=ident,
                    path=row["path"],
                    direction=row["direction"],
                    size=row["size"],
                    digest=checked_hex(row["digest"]),
                    policy=row["policy"],
                    attempts=row["attempts"],
                    origin=origin,
                    destination=_job(row).destination,
                )
            )
        recovery.tree.publish_operation(self._history + checked_hex(ident, 32), raw)

    def register_range_source(
        self, provider: str, resolve: Callable[[RangeSource], RangeAccess]
    ) -> None:
        """Register a trusted source resolver before starting workers."""
        if not provider:
            raise Invalid("Invalid range source provider")
        self._sources[provider] = resolve

    def destination_token(self, path: str) -> str:
        """Capture a write fence before scheduling asynchronous source preparation."""
        self.s._require(Permission.READ, Permission.MANAGE)
        with self.s._db.locked() as c:
            try:
                return self.s._db.write_token(c, self.s._db.lookup(c, logical(path)))
            except Missing:
                return "absent:" + self.s._db.generation(c, path)

    def enqueue_upload(
        self,
        path: str,
        source: Path | RangeSource,
        *,
        compression: Compression | None = None,
        policy: UploadPolicy = UploadPolicy.CREATE_ONLY,
        request_id: str | None = None,
        destination_token: str | None = None,
        origin: UploadOrigin | None = None,
    ) -> Job:
        self.s._require(Permission.MANAGE, Permission.READ, Permission.WRITE)
        policy = UploadPolicy(policy)
        path = logical(path)
        if policy in (UploadPolicy.VERSIONED, UploadPolicy.LATEST_ONLY):
            self.s._require(Permission.DELETE)
        provider = None
        if isinstance(source, RangeSource):
            if source.provider not in self._sources or not source.locator or not source.revision:
                raise Invalid("Unknown or incomplete range source")
            if not 0 <= source.size < 2**63:
                raise Invalid("Invalid range source size")
            if compression not in (None, Compression.NONE):
                raise Invalid("Range uploads use the raw codec")
            provider, locator, stamp, size = (
                source.provider,
                source.locator,
                source.revision,
                source.size,
            )
            compression = Compression.NONE
        else:
            local = source.resolve(strict=True)
            if not local.is_file():
                raise Invalid("Expected an ordinary upload file")
            info = local.stat()
            locator, stamp, size = str(local), json.dumps(identity(info)), info.st_size
            compression = Compression(compression or Compression.AUTO)
        if request_id is not None and (
            len(request_id) != 32 or any(ch not in "0123456789abcdef" for ch in request_id)
        ):
            raise Invalid("Invalid transfer request identifier")
        with self.s._db.locked() as c:
            try:
                current = self.s._db.lookup(c, path)
                baseline = current.revision()
                token = self.s._db.write_token(c, current)
            except Missing:
                baseline = ""
                token = "absent:" + self.s._db.generation(c, path)
            generation = self.s._db.generation(c, path)
        if destination_token is not None and destination_token != token:
            # A request already published before its caller persisted the ID
            # must still resolve to its original receipt, never to a new job.
            if request_id is None:
                raise Conflict("Destination changed after submission")
            with self._db() as db:
                if not db.execute("SELECT id FROM jobs WHERE id=?", (request_id,)).fetchone():
                    raise Conflict("Destination changed after submission")
        return self._add(
            path,
            locator,
            Direction.UPLOAD,
            size,
            stamp,
            None,
            compression,
            policy,
            baseline,
            generation,
            provider=provider,
            request_id=request_id,
            origin=origin,
        )

    def register_sink(
        self, name: str, resolve: Callable[[str, str, int, str], DownloadSink]
    ) -> None:
        if not name or name in self._sinks:
            raise Invalid("Choose a unique destination provider")
        self._sinks[name] = resolve

    def restore(
        self, path: str, destination: str, *, provider: str, expected_sha256: str | None = None
    ) -> Job:
        """Queue a verified restore into an authorized logical tree, without replacing files."""
        self.s._require(Permission.MANAGE, Permission.READ, Permission.WRITE)
        if provider not in self._sinks:
            raise Invalid("Unregistered restore provider")
        info = self.s.stat(path)
        if expected_sha256 is not None and info.sha256 != expected_sha256:
            raise Conflict("Restore revision changed")
        return self._add(
            path,
            logical(destination),
            Direction.DOWNLOAD,
            info.size,
            None,
            info.sha256,
            Compression.NONE,
            provider=provider,
        )

    def _restore(self, row: WorkRow) -> None:
        from .download import _remaining

        if row["revision"] == _RestorePhase.PUBLISHED:
            # Only the history publication remains. Retrying it must not
            # recreate a destination the user could have moved or deleted.
            return
        resolve = self._sinks.get(row["provider"])
        if resolve is None:
            raise Deferred(1, "Restore provider unavailable")
        rec = self.s._record(row["path"])
        if rec.info.sha256 != row["digest"] or rec.info.size != row["size"]:
            raise Conflict("Restore revision changed")
        sink = resolve(row["id"], row["local"], row["size"], row["digest"])
        offset = sink.resume()
        if not 0 <= offset <= row["size"]:
            raise IntegrityError("Invalid restore prefix")
        self.s._pool.reused(offset)
        progress = control.get().progress
        if progress:
            progress(offset)
        for part in _remaining(self.s, rec, offset):
            control.get().check()
            sink.append(offset, part)
            offset += len(part)
            if progress:
                progress(offset)
        if offset != row["size"]:
            raise IntegrityError("Incomplete restore")
        # A receiver may hash a large staged file before acquiring the writer
        # lock. commit must then compare the verified revision atomically.
        prepare_commit = getattr(sink, "prepare_commit", None)
        if prepare_commit is not None:
            prepare_commit()
        # The receiver and the queue cannot share a transaction. Persist the
        # uncertain interval before sending the commit, even for empty files.
        self._restore_phase(row, _RestorePhase.PUBLISHING)
        with self.s._db.locked() as c:
            self.s._confirm(c, rec)
            control.get().check()
            sink.commit()
        self._restore_phase(row, _RestorePhase.PUBLISHED)

    def _restore_phase(self, row: WorkRow, phase: _RestorePhase) -> None:
        with self._db() as db:
            changed = db.execute(
                "UPDATE jobs SET revision=? WHERE id=? AND owner=? AND (cancel=0 OR ?)",
                (phase, row["id"], row["owner"], phase == _RestorePhase.PUBLISHED),
            )
            if changed.rowcount != 1:
                raise Interrupted("Restore cancelled or lease lost")

    def _committed(self, db: WorkDB, ident: str) -> bool:
        row = db.execute("SELECT * FROM jobs WHERE id=?", (ident,)).fetchone()
        if not row or row["direction"] != Direction.DOWNLOAD:
            return self._receipt(ident) is not None
        if row["revision"] != _RestorePhase.PUBLISHING:
            return bool(row["revision"] == _RestorePhase.PUBLISHED)
        resolve = self._sinks.get(row["provider"])
        if resolve is None:
            raise Conflict("Restore provider unavailable for reconciliation")
        sink = resolve(ident, row["local"], row["size"], row["digest"])
        probe = getattr(sink, "published", None)
        if probe is None:
            # Older receivers can only settle an ambiguous commit by replay.
            return True
        if not probe():
            return False
        db.execute("UPDATE jobs SET revision=? WHERE id=?", (_RestorePhase.PUBLISHED, ident))
        return True

    def enqueue_download(self, path: str, destination: Path) -> Job:
        self.s._require(Permission.MANAGE, Permission.READ)
        info = self.s.stat(path)
        if os.path.lexists(destination):
            raise FileExistsError(destination)
        return self._add(
            path,
            destination.parent.resolve(strict=True) / destination.name,
            Direction.DOWNLOAD,
            info.size,
            None,
            info.sha256,
            Compression.NONE,
        )

    def _add(
        self,
        path: str,
        local: Path | str,
        direction: Direction,
        size: int,
        stamp: str | None,
        digest: str | None,
        compression: Compression,
        policy: UploadPolicy = UploadPolicy.CREATE_ONLY,
        baseline: str | None = None,
        generation: str | None = None,
        *,
        provider: str | None = None,
        request_id: str | None = None,
        origin: UploadOrigin | None = None,
    ) -> Job:
        ident = request_id or uuid4().hex
        with self._db() as db:
            if request_id is not None:
                db.execute("BEGIN IMMEDIATE")
                row = db.execute("SELECT * FROM jobs WHERE id=?", (ident,)).fetchone()
                if row is not None:
                    fields = (
                        "path",
                        "local",
                        "direction",
                        "size",
                        "stamp",
                        "compression",
                        "policy",
                        "provider",
                    )
                    values = (
                        path,
                        str(local),
                        direction,
                        size,
                        stamp,
                        compression,
                        policy,
                        provider,
                    )
                    ref = db.execute("SELECT * FROM job_origins WHERE job=?", (ident,)).fetchone()
                    if (
                        ref
                        and UploadOrigin(
                            ref["source"], ref["stamp"], ref["submitted_ns"], bool(ref["snapshot"])
                        )
                        != origin
                    ):
                        raise Conflict("Transfer request origin changed")
                    if tuple(row[key] for key in fields) != values:
                        raise Conflict("Transfer request identifier already used")
                    return _job(row)
            self._insert(
                db,
                ident,
                path,
                local,
                direction,
                size,
                stamp,
                digest,
                compression,
                policy,
                baseline,
                generation,
                provider=provider,
            )
            if origin is not None:
                self._add_origin(db, ident, origin)
        return self.status(ident)

    @staticmethod
    def _insert(
        db: WorkDB,
        ident: str,
        path: str,
        local: Path | str,
        direction: Direction,
        size: int,
        stamp: str | None,
        digest: str | None,
        compression: Compression,
        policy: UploadPolicy,
        baseline: str | None,
        generation: str | None = None,
        *,
        provider: str | None = None,
    ) -> None:
        try:
            db.execute(
                """INSERT INTO jobs(id,path,local,direction,state,size,stamp,digest,compression,policy,baseline,generation,provider)
                VALUES(?,?,?,?,'queued',?,?,?,?,?,?,?,?)""",
                (
                    ident,
                    path,
                    str(local),
                    direction,
                    size,
                    stamp,
                    digest,
                    Compression(compression),
                    policy,
                    baseline,
                    generation,
                    provider,
                ),
            )
        except (sqlite3.IntegrityError, sa.exc.IntegrityError):
            raise Conflict("Transfer is already scheduled") from None

    def status(self, ident: str) -> Job:
        with self._db() as db:
            row = db.execute("SELECT * FROM jobs WHERE id=?", (ident,)).fetchone()
            if row is None:
                raise Missing("No such transfer")
            return _job(row)

    def list_jobs(
        self, *, limit: int = 100, after: str | None = None, recent_first: bool = False
    ) -> list[Job]:
        """Order by ID or newest local submission first. Pass the last returned ID as cursor."""
        size = page_size(limit)
        with self._db() as db:
            if recent_first:
                if after:
                    rows = db.execute(
                        "SELECT * FROM jobs WHERE rowid<(SELECT rowid FROM jobs WHERE id=?) ORDER BY rowid DESC LIMIT ?",
                        (after, size),
                    )
                else:
                    rows = db.execute("SELECT * FROM jobs ORDER BY rowid DESC LIMIT ?", (size,))
            else:
                rows = db.execute(
                    "SELECT * FROM jobs WHERE id>? ORDER BY id LIMIT ?", (after or "", size)
                )
            return [_job(row) for row in rows]

    def cancel(self, ident: str) -> Job:
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            if self._committed(db, ident):
                db.execute(
                    """UPDATE jobs SET cancel=0,retry_at=0 WHERE id=?
                            AND state IN ('waiting','running')""",
                    (ident,),
                )
            else:
                db.execute(
                    """UPDATE jobs SET cancel=1,
                state=CASE WHEN state='running' AND expires>? THEN state ELSE 'cancelled' END
                WHERE id=? AND state IN ('queued','waiting','running')""",
                    (work_clock(db, time.time), ident),
                )
        result = self.status(ident)
        if result.state == JobState.CANCELLED:
            self._discard_stopped(ident, explicit=False)
            return self.status(ident)
        return result

    def register_snapshot_cleanup(self, discard: Callable[[UploadOrigin], None]) -> None:
        """Register trusted cleanup for host-owned staging, separate from cancellation."""
        self._discard_snapshot = discard

    def discard_work(self, ident: str) -> None:
        """Drop stopped job work, including any unpublished receiver prefix and host snapshot."""
        self._discard_stopped(ident, explicit=True)

    def _discard_stopped(self, ident: str, *, explicit: bool) -> None:
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            # Serialize cleanup with retry even when the work queue is shared.
            lock = "" if isinstance(db, sqlite3.Connection) else " FOR UPDATE"
            row = db.execute("SELECT * FROM jobs WHERE id=?" + lock, (ident,)).fetchone()
            if row is None:
                raise Missing("No such job")
            if row["state"] not in (JobState.DONE, JobState.CANCELLED, JobState.FAILED):
                raise Conflict("Cannot remove active transfer work")
            if (
                row["direction"] == Direction.DOWNLOAD
                and row["provider"]
                and row["state"] != JobState.DONE
            ):
                resolve = self._sinks.get(row["provider"])
                if resolve is None:
                    raise Conflict("Restore provider unavailable for cleanup")
                resolve(ident, row["local"], row["size"], row["digest"]).discard()
                db.execute("UPDATE jobs SET confirmed=0 WHERE id=?", (ident,))
            if explicit and self._discard_snapshot and row["direction"] == Direction.UPLOAD:
                origin = db.execute(
                    "SELECT * FROM job_origins WHERE job=? AND snapshot=1", (ident,)
                ).fetchone()
                if origin:
                    self._discard_snapshot(
                        UploadOrigin(
                            origin["source"], origin["stamp"], origin["submitted_ns"], True
                        )
                    )
            self._discard(ident)

    def retry(self, ident: str) -> Job:
        with self._db() as db:
            try:
                if (
                    db.execute(
                        """UPDATE jobs SET state='queued',retry_at=0,error=NULL,
                        attempts=0,failures=0,cancel=0 WHERE id=? AND state IN ('waiting','failed','cancelled')""",
                        (ident,),
                    ).rowcount
                    != 1
                ):
                    raise Conflict("Transfer cannot be retried")
            except (sqlite3.IntegrityError, sa.exc.IntegrityError):
                raise Conflict("Another transfer is already scheduled") from None
        return self.status(ident)

    def _claim(self, ident: str, owner: str) -> WorkRow | None:
        with self._db() as db:
            now = work_clock(db, time.time)
            row = db.execute(
                """UPDATE jobs SET owner=?,expires=?,attempts=attempts+1,
                state='running',error=NULL WHERE id=? AND
                ((cancel=0 AND state IN ('queued','waiting') AND retry_at<=?)
                 OR (state='running' AND expires<=?))
                RETURNING *""",
                (owner, now + 60, ident, now, now),
            ).fetchone()
            return row

    def _receipt(self, ident: str) -> str | None:
        with self.s._db.engine.connect() as c:
            value = c.scalar(
                sa.select(job_commits.c.revision).where(
                    job_commits.c.space == self.s._space,
                    job_commits.c.id == ident,
                )
            )
        return str(value) if value is not None else None

    def _execute(self, row: WorkRow) -> str | None:
        path, local = row["path"], Path(row["local"])
        expected = row["digest"]
        if row["direction"] == Direction.DOWNLOAD:
            if row["provider"]:
                self._restore(row)
                return None
            if os.path.lexists(local):
                if not local.is_symlink() and local.is_file():
                    with local.open("rb") as src:
                        if hashlib.file_digest(src, "sha256").hexdigest() == expected:
                            return None
                raise Conflict("Destination occupied")
            from .download import download

            rec = self.s._record(path)
            if rec.info.sha256 != expected:
                raise Conflict("Download revision changed")
            download(self.s, rec, local)
            return None
        policy = UploadPolicy(row["policy"])
        if policy in (UploadPolicy.LATEST_ONLY, UploadPolicy.VERSIONED):
            self.s._require(Permission.DELETE)
        db = self.s._db
        with self._db() as work:
            link = work.execute("SELECT watch FROM links WHERE job=?", (row["id"],)).fetchone()
            watch = link["watch"] if link else None
        with db.transaction() as c:
            receipt = c.scalar(
                sa.select(job_commits.c.revision).where(
                    job_commits.c.space == self.s._space, job_commits.c.id == row["id"]
                )
            )
            try:
                current: Record | None = db.lookup(c, path)
            except Missing:
                current = None
            generation = db.generation(c, path)
            token = db.write_token(c, current) if current else None
        if receipt is not None:
            compatible = (
                row["generation"] is None and current is not None and current.revision() == receipt
            )
            if (
                current is None
                or (token != receipt and not compatible)
                or current.info.sha256 != expected
            ):
                raise Conflict("Published destination changed")
            return self._finish_upload(current, policy, generation)
        if row["baseline"] is None and expected and current and current.info.sha256 == expected:
            # Legacy queue entries predate commit receipts.
            return self._finish_upload(current, policy, generation)
        if (current.revision() if current else "") != (row["baseline"] or "") or (
            row["generation"] is not None and generation != row["generation"]
        ):
            raise Conflict("Destination changed after scheduling")
        if current and (current.info.archived or policy == UploadPolicy.CREATE_ONLY):
            raise Conflict("Destination occupied")
        with self._prepare_source(row, local, expected) as (prepared, index):
            if current and current.info.sha256 == prepared.digest:
                if track := control.get().prepared:
                    track(prepared.digest)

                def adopt(rec: Record) -> None:
                    prepared.verify()
                    with db.transaction() as c:
                        if db.generation(c, path) != generation or db.lookup(c, path) != rec:
                            raise Conflict("Destination changed during adoption")
                        control.get().check()
                        self.s._commit_upload(c, rec, row["id"], watch)

                return self._finish_upload(current, policy, generation, adopt=adopt)
            if current and policy == UploadPolicy.SKIP_UNCHANGED:
                raise Conflict("Different content at destination")
            self.s._save(
                path,
                prepared,
                Compression(row["compression"]),
                current.info.sha256 if current else None,
                None,
                job_id=row["id"],
                watch=watch,
                baseline=current,
                generation=generation,
                work=self._work(row["id"]),
                source_index=index,
            )
        with db.locked() as c:
            saved = db.lookup(c, path)
            generation = db.generation(c, path)
            if db.write_token(c, saved) != c.scalar(
                sa.select(job_commits.c.revision).where(
                    job_commits.c.space == self.s._space, job_commits.c.id == row["id"]
                )
            ):
                raise Conflict("Published destination changed")
        # _save just read back the immutable object (including a deduplicated
        # object in recovery mode). The commit token binds that verified key.
        return self._finish_upload(
            saved,
            policy,
            generation,
            payload_verified=index is not None and db.recovery is not None,
        )

    @contextmanager
    def _prepare_source(
        self, row: WorkRow, local: Path, expected: str | None
    ) -> Iterator[tuple[Prepared, list[Block] | None]]:
        if row["provider"] is not None:
            source = RangeSource(row["provider"], row["local"], row["stamp"], row["size"])
            resolve = self._sources.get(source.provider)
            if resolve is None:
                raise Deferred(1, "Range source provider is not registered")
            access = resolve(source)
            fingerprint = access.fingerprint(BLOCK)
            if expected is not None and fingerprint.sha256 != expected:
                raise Conflict("Source contents changed")
            count = (source.size + BLOCK - 1) // BLOCK
            digests = (fingerprint.sha256, *fingerprint.blocks)
            if len(fingerprint.blocks) != count or any(
                len(digest) != 64 or any(ch not in "0123456789abcdef" for ch in digest)
                for digest in digests
            ):
                raise IntegrityError("Invalid range source fingerprint")
            index = [
                Block(i * BLOCK, min(BLOCK, source.size - i * BLOCK), digest)
                for i, digest in enumerate(fingerprint.blocks)
            ]
            access.verify()
            with RangeCursor(access, source.size, report=self.s._pool.source_read) as reader:
                yield Prepared(reader, fingerprint.sha256, source.size, access.verify), index
            return
        if (
            local.resolve(strict=True) != local
            or local.is_symlink()
            or json.dumps(identity(local.stat())) != row["stamp"]
        ):
            raise Conflict("Source revision changed")
        with local.open("rb") as src:
            if json.dumps(identity(os.fstat(src.fileno()))) != row["stamp"]:
                raise Conflict("Source revision changed")
            with prepare(src, self.s._root, self.s._pool, known_digest=expected) as prepared:
                if json.dumps(identity(os.fstat(src.fileno()))) != row["stamp"]:
                    raise Conflict("Changed source after preparation")
                yield prepared, None

    def _finish_upload(
        self,
        rec: Record,
        policy: UploadPolicy,
        generation: str,
        *,
        adopt: Callable[[Record], None] | None = None,
        payload_verified: bool = False,
    ) -> str:
        self.s._verify_record(
            rec, reconcile=True, generation=generation, payload_verified=payload_verified
        )
        if adopt is not None:
            adopt(rec)
        if policy == UploadPolicy.LATEST_ONLY:
            self.s._prune_verified(rec, generation)
        return rec.link()

    def _run(self, ident: str, deadline: float | None) -> Job:
        owner = uuid4().hex
        row = self._claim(ident, owner)
        if row is None:
            return self.status(ident)
        cancelled_before_resume = bool(row["cancel"])
        if cancelled_before_resume:
            with self._db() as db:
                if self._committed(db, ident):
                    db.execute("UPDATE jobs SET cancel=0 WHERE id=? AND owner=?", (ident, owner))
                    cancelled_before_resume = False
        stop, cancel = Event(), Event()

        def heartbeat() -> None:
            try:
                while not stop.wait(0.5):
                    with self._db() as db:
                        if (
                            db.execute(
                                """UPDATE jobs SET expires=? WHERE id=? AND owner=? AND cancel=0""",
                                (work_clock(db, time.time) + 60, ident, owner),
                            ).rowcount
                            != 1
                        ):
                            cancel.set()
                            return
            except (sqlite3.Error, sa.exc.SQLAlchemyError):
                cancel.set()

        def progress(size: int) -> None:
            with self._db() as db:
                if (
                    db.execute(
                        "UPDATE jobs SET confirmed=? WHERE id=? AND owner=? AND cancel=0",
                        (size, ident, owner),
                    ).rowcount
                    != 1
                ):
                    raise Interrupted("Transfer cancelled")

        def prepared(digest: str) -> None:
            if row["digest"] and row["digest"] != digest:
                raise Conflict("Source contents changed")
            with self._db() as db:
                if (
                    db.execute(
                        "UPDATE jobs SET digest=? WHERE id=? AND owner=? AND cancel=0",
                        (digest, ident, owner),
                    ).rowcount
                    != 1
                ):
                    raise Interrupted("Transfer cancelled")

        worker = Thread(target=heartbeat, daemon=True)
        worker.start()
        revision = None
        failures = row["failures"]
        state = JobState.DONE
        error = None
        retry_delay = 0.0
        try:
            timeout = None if deadline is None else deadline - time.monotonic()
            with controlled(cancel, timeout, progress, prepared):
                logging.getLogger(__name__).debug(
                    "op=%s job=%s direction=%s attempt=%d",
                    control.get().operation,
                    ident,
                    row["direction"],
                    row["attempts"],
                )
                if cancelled_before_resume:
                    raise Interrupted("Transfer cancelled")
                revision = self._execute(row)
                self._publish_receipt(ident, owner)
        except Exception as exc:
            error = type(exc).__name__
            # A transport can fail after admission even when the OS still
            # reports an active route. Keep the queue alive across that outage.
            paused = isinstance(exc, (Deferred, Interrupted, *TRANSIENT)) or (
                isinstance(exc, OSError)
                and exc.errno in (errno.ENOSPC, errno.ENETUNREACH, errno.EHOSTUNREACH)
            )
            if not paused:
                failures += 1
            irrecoverable = isinstance(
                exc,
                (
                    Conflict,
                    Invalid,
                    IntegrityError,
                    Missing,
                    Forbidden,
                    FileNotFoundError,
                    PermissionError,
                    opendal.exceptions.PermissionDenied,
                ),
            )
            if irrecoverable or (not paused and not isinstance(exc, (StorageError, OSError))):
                state = JobState.FAILED
            else:
                state = JobState.WAITING
                retry_delay = max(
                    2 ** min(8, row["attempts"]),
                    exc.retry_after if isinstance(exc, Deferred) else 0,
                )
        finally:
            stop.set()
            worker.join()
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            if (
                state != JobState.DONE
                and db.execute("SELECT 1 FROM jobs WHERE id=? AND cancel<>0", (ident,)).fetchone()
                and self._committed(db, ident)
            ):
                db.execute("UPDATE jobs SET cancel=0 WHERE id=? AND owner=?", (ident, owner))
                if state == JobState.CANCELLED:
                    state = JobState.WAITING
            retry = work_clock(db, time.time) + retry_delay if retry_delay else 0
            if (
                db.execute(
                    """UPDATE jobs SET owner=NULL,expires=0,
                 state=CASE WHEN cancel<>0 AND ?!='done' THEN 'cancelled' ELSE ? END,
                 confirmed=CASE WHEN ?='done' THEN size ELSE confirmed END,
                 error=?,retry_at=?,failures=?,revision=COALESCE(?, revision) WHERE id=? AND owner=?""",
                    (state, state, state, error, retry, failures, revision, ident, owner),
                ).rowcount
                != 1
            ):
                raise Conflict("Transfer lease lost")
        if state == JobState.DONE and row["direction"] == Direction.UPLOAD:
            with self.s._db.locked() as c:
                c.execute(
                    job_commits.delete().where(
                        job_commits.c.space == self.s._space, job_commits.c.id == ident
                    )
                )
            if self._discard_snapshot:
                self._discard_stopped(ident, explicit=True)
            else:
                self._discard(ident)
        result = self.status(ident)
        if result.state == JobState.CANCELLED:
            self._discard_stopped(ident, explicit=False)
            return self.status(ident)
        return result

    def _work(self, ident: str) -> Path:
        return self.s._root / "work" / self.s._space / ident

    def _discard(self, ident: str) -> None:
        folder = self._work(ident)
        if len(ident) != 32 or not all(ch in "0123456789abcdef" for ch in ident):
            raise Invalid("Invalid work identifier")
        if folder.is_dir():
            shutil.rmtree(folder)

    def run_pending(self, *, limit: int = 100, timeout: float | None = None) -> list[Job]:
        self.s._require(Permission.MANAGE, Permission.READ, Permission.WRITE)
        deadline = None if timeout is None else time.monotonic() + timeout
        pending = iter(self._eligible(limit))
        results: list[Job] = []
        with ThreadPoolExecutor(max_workers=self.s._pool.worker_capacity) as workers:
            active: set[Future[Job]] = set()
            while True:
                width = self.s._pool.file_slots()
                while len(active) < width and (deadline is None or time.monotonic() < deadline):
                    row = next(pending, None)
                    if row is None:
                        break
                    active.add(workers.submit(self._run, row["id"], deadline))
                if not active:
                    break
                done, active = wait(active, return_when=FIRST_COMPLETED, timeout=0.25)
                results.extend(task.result() for task in done)
        return results

    def run_worker(
        self,
        stop: Event,
        *,
        poll_seconds: float = 0.5,
        heartbeat: Callable[[], None] | None = None,
        finished: Callable[[Job], None] | None = None,
    ) -> None:
        """Continuously admit eligible jobs as slots open, including newly submitted work."""
        self.s._require(Permission.MANAGE, Permission.READ, Permission.WRITE)
        if poll_seconds <= 0:
            raise Invalid("Invalid polling interval")
        with ThreadPoolExecutor(max_workers=self.s._pool.worker_capacity) as workers:
            active: dict[str, Future[Job]] = {}
            while not stop.is_set():
                for ident, task in list(active.items()):
                    if task.done():
                        del active[ident]
                        result = task.result()
                        if finished:
                            finished(result)
                slots = self.s._pool.file_slots() - len(active)
                if slots > 0:
                    for row in self._eligible(min(slots, 500)):
                        key = row["id"]
                        if key not in active:
                            active[key] = workers.submit(self._run, key, None)
                if heartbeat:
                    heartbeat()
                stop.wait(poll_seconds)

    def _eligible(self, limit: int) -> list[WorkRow]:
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            now = work_clock(db, time.time)
            # Alternate interrupted transfers and fresh work across short passes. Interleave retries and fresh jobs
            # within the remainder, including across single-item worker passes.
            db.execute("CREATE TABLE IF NOT EXISTS schedule(turn INTEGER)")
            db.execute("INSERT INTO schedule SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM schedule)")
            schedule = db.execute("SELECT turn FROM schedule").fetchone()
            assert schedule is not None
            turn = schedule[0]
            count = page_size(limit)

            def due(predicate: str) -> list[WorkRow]:
                return list(
                    db.execute(
                        f"""SELECT id FROM jobs WHERE
                   ((state IN ('queued','waiting') AND retry_at<=?)
                     OR (state='running' AND expires<=?)) AND ({predicate})
                     ORDER BY retry_at,rowid LIMIT ?""",
                        (now, now, count),
                    )
                )

            categories = [
                deque(due("confirmed>0 OR state='running'")),
                deque(due("confirmed=0 AND state='queued'")),
                deque(due("confirmed=0 AND state='waiting'")),
            ]
            rows: list[WorkRow] = []
            while len(rows) < count and any(categories):
                batch = categories[turn % len(categories)]
                turn = (turn + 1) % len(categories)
                if batch:
                    rows.append(batch.popleft())
            db.execute("UPDATE schedule SET turn=?", (turn,))
        return rows
