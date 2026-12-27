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
from pathlib import Path
from threading import Event, Thread
from typing import TYPE_CHECKING
from uuid import uuid4

import opendal
import sqlalchemy as sa

from .adaptive import TRANSIENT, Deferred, Interrupted, control, controlled
from .catalog import Record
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
    )


class TransferJobs:
    """Explicitly pumped by the host or by a group sharing persistent source paths."""

    def __init__(self, store: "Storage", shared_group: str | None = None):
        self.s = store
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

    def register_range_source(
        self, provider: str, resolve: Callable[[RangeSource], RangeAccess]
    ) -> None:
        """Register a trusted source resolver before starting workers."""
        if not provider:
            raise Invalid("Invalid range source provider")
        self._sources[provider] = resolve

    def enqueue_upload(
        self,
        path: str,
        source: Path | RangeSource,
        *,
        compression: Compression | None = None,
        policy: UploadPolicy = UploadPolicy.CREATE_ONLY,
        request_id: str | None = None,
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
                baseline = self.s._db.lookup(c, path).revision()
            except Missing:
                baseline = ""
            generation = self.s._db.generation(c, path)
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
        )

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

    def list_jobs(self, *, limit: int = 100, after: str | None = None) -> list[Job]:
        with self._db() as db:
            return [
                _job(row)
                for row in db.execute(
                    "SELECT * FROM jobs WHERE id>? ORDER BY id LIMIT ?",
                    (after or "", page_size(limit)),
                )
            ]

    def cancel(self, ident: str) -> Job:
        with self._db() as db:
            db.execute(
                """UPDATE jobs SET cancel=1,
                state=CASE WHEN state='running' AND expires>? THEN state ELSE 'cancelled' END
                WHERE id=? AND state IN ('queued','waiting','running')""",
                (work_clock(db, time.time), ident),
            )
        result = self.status(ident)
        if result.state == JobState.CANCELLED:
            self.discard_work(ident)
        return result

    def discard_work(self, ident: str) -> None:
        """Drop a stopped job's expendable encoding without touching the original."""
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT state FROM jobs WHERE id=?", (ident,)).fetchone()
            if row is None:
                raise Missing("No such job")
            if row["state"] not in (JobState.DONE, JobState.CANCELLED, JobState.FAILED):
                raise Conflict("Cannot remove active transfer work")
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
                return self._finish_upload(current, policy, generation, verify=prepared.verify)
            if current and policy == UploadPolicy.SKIP_UNCHANGED:
                raise Conflict("Different content at destination")
            self.s._save(
                path,
                prepared,
                Compression(row["compression"]),
                current.info.sha256 if current else None,
                None,
                job_id=row["id"],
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
        return self._finish_upload(saved, policy, generation)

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
            with RangeCursor(access, source.size) as reader:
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
        verify: Callable[[], None] | None = None,
    ) -> str:
        self.s._verify_record(rec, reconcile=True, generation=generation)
        if verify is not None:
            verify()
        if policy == UploadPolicy.LATEST_ONLY:
            with self.s._db.transaction() as c:
                self.s._confirm(c, rec)
                if self.s._db.generation(c, rec.info.path) != generation:
                    raise Conflict("Destination changed before version retention")
                control.get().check()
                self.s._db.prune_versions(c, rec.lineage, rec.info.sha256)
        return rec.revision()

    def _run(self, ident: str, deadline: float | None) -> Job:
        owner = uuid4().hex
        row = self._claim(ident, owner)
        if row is None:
            return self.status(ident)
        cancelled_before_resume = bool(row["cancel"])
        if cancelled_before_resume and self._receipt(ident) is not None:
            # Publication is already committed. Cancellation cannot undo the receipt.
            with self._db() as db:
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
            retry = work_clock(db, time.time) + retry_delay if retry_delay else 0
            if (
                db.execute(
                    """UPDATE jobs SET owner=NULL,expires=0,
                 state=CASE WHEN cancel<>0 AND ?!='done' THEN 'cancelled' ELSE ? END,
                 confirmed=CASE WHEN ?='done' THEN size ELSE confirmed END,
                 error=?,retry_at=?,failures=?,revision=? WHERE id=? AND owner=?""",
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
            self._discard(ident)
        result = self.status(ident)
        if result.state == JobState.CANCELLED:
            self.discard_work(ident)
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
        pending = iter(rows)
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
