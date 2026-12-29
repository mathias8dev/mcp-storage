"""Namespace accounting and bounded, operator-controlled maintenance."""

import logging
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import opendal
import sqlalchemy as sa

from .adaptive import Diagnostics
from .audit import AuditItem, Auditor, AuditPage
from .catalog import blobs, files, garbage
from .model import Conflict, Invalid, Permission, logical, page_size, validate_quota
from .schema import history, policy, reservation_bytes, shares, transfers

if TYPE_CHECKING:
    from .storage import Storage


@dataclass(frozen=True)
class Quota:
    limit_bytes: int | None
    used_bytes: int
    reserved_bytes: int
    available_bytes: int | None


@dataclass(frozen=True)
class Usage:
    path: str
    files: int
    logical_bytes: int


@dataclass(frozen=True)
class UsagePage:
    groups: list[Usage]
    next_cursor: str | None


@dataclass(frozen=True)
class Stats:
    files: int
    archived: int
    trashed: int
    versions: int
    logical_bytes: int
    distinct_live_bytes: int
    saved_by_deduplication: int
    retained_unique_bytes: int
    encoded_local_bytes: int
    encoded_cloud_bytes: int
    shared_export_bytes: int
    cache_bytes: int
    hydrated_bytes: int
    pending_cleanup: int


class Administration:
    def __init__(self, storage: "Storage"):
        self.s = storage
        self._auditor = Auditor(storage)
        self.db = storage._db
        self.space = storage._space

    def _quota(self, c: sa.Connection) -> Quota:
        current = c.execute(sa.select(policy).where(policy.c.space == self.space)).one()
        reserved = (
            c.scalar(
                sa.select(sa.func.sum(reservation_bytes)).where(
                    transfers.c.space == self.space, transfers.c.state == "open"
                )
            )
            or 0
        )
        available = (
            None if current.quota is None else max(0, current.quota - current.used - reserved)
        )
        return Quota(current.quota, current.used, reserved, available)

    def quota(self) -> Quota:
        """Report retained unique original bytes and reserved uploads in this namespace."""
        self.s._require(Permission.MANAGE)
        with self.db.engine.connect() as c:
            return self._quota(c)

    def set_quota(self, limit_bytes: int | None) -> Quota:
        """Configure the namespace quota atomically. None removes the ceiling."""
        self.s._require(Permission.MANAGE)
        validate_quota(limit_bytes)
        with self.db.transaction() as c:
            current = self._quota(c)
            if (
                limit_bytes is not None
                and current.used_bytes + current.reserved_bytes > limit_bytes
            ):
                raise Conflict("Quota would exclude already retained or reserved data")
            if self.db.recovery and not self.db.recovery.quota_matches(c):
                raise Conflict("Cloud and catalog quotas differ")
            c.execute(policy.update().where(policy.c.space == self.space).values(quota=limit_bytes))
            if self.db.recovery:
                self.db.recovery.stage_quota(c)
            return self._quota(c)

    def stats(self) -> Stats:
        """Account for unique payloads, active and retained names, replicas and pending collection."""
        self.s._require(Permission.MANAGE, Permission.READ)
        live = self.s.directories.size()
        data = (
            sa.select(blobs.c.remote, sa.func.sum(blobs.c.stored_size))
            .where(blobs.c.space == self.space)
            .group_by(blobs.c.remote)
        )
        with self.db.engine.connect() as c:
            encoded = {k: int(v) for k, v in c.execute(data)}
            previous = {
                k: int(v)
                for k, v in c.execute(
                    sa.select(history.c.removed, sa.func.count())
                    .where(history.c.space == self.space)
                    .group_by(history.c.removed)
                )
            }
            pending = c.scalar(
                sa.select(sa.func.count()).select_from(garbage).where(garbage.c.space == self.space)
            )
            archived = c.scalar(
                sa.select(sa.func.count())
                .select_from(files)
                .where(self.db.scoped, files.c.archived)
            )
            shared = c.scalar(
                sa.select(sa.func.sum(shares.c.size)).where(shares.c.space == self.space)
            )
            used = self._quota(c).used_bytes
        hydrated = sum(p.stat().st_size for p in self.s._replicas.glob("?" * 32) if p.is_file())
        return Stats(
            live.files,
            int(archived or 0),
            previous.get(True, 0),
            previous.get(False, 0),
            live.logical_bytes,
            live.unique_bytes,
            live.logical_bytes - live.unique_bytes,
            used,
            encoded.get(False, 0),
            encoded.get(True, 0),
            int(shared or 0),
            self.s._cache.used() if self.s._cache else 0,
            hydrated,
            int(pending or 0),
        )

    def _groups(
        self,
        column: sa.ColumnElement[str],
        directory: str,
        cursor: str | None,
        limit: int,
        duplicates: bool,
    ) -> UsagePage:
        self.s._require(Permission.MANAGE, Permission.READ)
        page_size(limit)
        logical(directory, root=True)
        amount = sa.func.count()
        q = (
            sa.select(column, amount, sa.func.sum(blobs.c.size))
            .select_from(files.join(blobs))
            .where(self.db.scoped)
        )
        if directory:
            q = q.where(self.db.below(files.c.path, directory))
        if cursor:
            q = q.where(column > cursor)
        q = q.group_by(column).order_by(column)
        if duplicates:
            q = q.having(amount > 1)
        with self.db.engine.connect() as c:
            rows = c.execute(q.limit(limit + 1)).all()
        return UsagePage(
            [Usage(k, n, int(v)) for k, n, v in rows[:limit]],
            rows[limit - 1][0] if len(rows) > limit else None,
        )

    def analyze(
        self, directory: str = "", cursor: str | None = None, limit: int = 100
    ) -> UsagePage:
        """Group logical bytes and file counts by immediate child, including archived files."""
        p = files.c.path
        start = len(directory) + 1 if directory else 0
        suffix = sa.func.substr(p, start + 1)
        slash = (sa.func.strpos if self.db.pg else sa.func.instr)(suffix, "/")
        name = sa.case((slash > 0, sa.func.substr(p, 1, start + slash)), else_=p)
        return self._groups(name, directory, cursor, limit, False)

    def duplicates(self, cursor: str | None = None, limit: int = 100) -> UsagePage:
        """Group duplicate live names by SHA-256. The group key is the digest."""
        return self._groups(files.c.digest, "", cursor, limit, True)

    def payload_present(self, path: str, expected_sha256: str) -> bool:
        """Check provider presence and stored length. Use verify before removal."""
        self.s._require(Permission.READ, Permission.MANAGE)
        rec = self.s._record(path)
        if rec.info.sha256 != expected_sha256:
            return False
        try:
            return bool(
                self.s._provider(rec).op.stat(rec.key).content_length == rec.info.stored_size
            )
        except opendal.exceptions.NotFound:
            return False

    def verify(self, path: str) -> dict[str, str]:
        """Read the entire authoritative object and verify its original SHA-256."""
        self.s._require(Permission.MANAGE, Permission.READ)
        rec = self.s._record(path)
        self.s._verify_record(rec)
        return {"sha256": rec.info.sha256, "status": "verified"}

    def audit_recovery(
        self, *, limit: int = 100, cursor: str | None = None, repair: bool = False
    ) -> AuditPage:
        """Verify one page of published references, payloads and local frame indexes."""
        return self._auditor.page(limit, cursor, repair)

    def repair_file(self, path: str, *, source: Path | None = None) -> AuditItem:
        """Repair a recoverable mapping, optionally supplying a matching local original."""
        return self._auditor.repair_file(path, source)

    def transfer_diagnostics(self) -> Diagnostics:
        """Return aggregate transfer counters without paths, provider IDs or payloads."""
        self.s._require(Permission.MANAGE)
        return self.s._pool.diagnostics()

    def health(self) -> dict[str, bool]:
        """Check the catalog and provider access without publishing a probe object."""
        self.s._require(Permission.MANAGE)
        self.quota()
        self.s._objects.op.exists("health-probe")
        health = {"catalog": True, "provider": True, "cloud": self.s.cloud}
        if self.s.allows(Permission.READ, Permission.WRITE) and self.s.backups.has_errors():
            health["watches"] = False
        if not self.s.jobs._history_ok():
            health["history"] = False
        return health

    @contextmanager
    def periodic_cleanup(self, interval_seconds: int = 300, limit: int = 100) -> Iterator[None]:
        """Run one bounded pass at startup and after each interval until the host exits."""
        self.s._require(Permission.MANAGE)
        if self.s._retention is not None:
            self.s._require(Permission.DELETE)
        page_size(limit)
        if not 1 <= interval_seconds <= 86400:
            raise Invalid("Cleanup interval must be 1–86400 seconds")
        stop = threading.Event()

        def run() -> None:
            logger = logging.getLogger(__name__)
            while not stop.is_set():
                try:
                    result = self.cleanup(limit)
                    if any(result.values()):
                        logger.info("Storage cleanup completed %s", result)
                except Exception as exc:
                    # A provider exception may include a URL or credentials.
                    logger.error("Storage cleanup failed (%s), will retry", type(exc).__name__)
                stop.wait(interval_seconds)

        worker = threading.Thread(name="mcp-storage-cleanup", target=run, daemon=True)
        worker.start()
        try:
            yield
        finally:
            stop.set()
            worker.join()

    def cleanup(self, limit: int = 100) -> dict[str, int]:
        """Collect expired resources. Age-based trash and history pruning must be configured."""
        self.s._require(Permission.MANAGE)
        page_size(limit)
        release_error = None
        try:
            self.s.lifecycle._reconcile_releases(limit)
        except Exception as exc:
            release_error = exc
        removed = old = 0
        if self.s._retention is not None:
            self.s._require(Permission.DELETE)
            cutoff = time.time_ns() - self.s._retention * 86400 * 10**9
            removed = self.s.versions._expire(cutoff, True, limit)
            old = self.s.versions._expire(cutoff, False, limit)
        expired = self.s.transfers._expire(limit)
        collected = self.s.collect(limit)
        if release_error is not None:
            raise release_error
        return {
            "trash": removed,
            "versions": old,
            "transfers": expired,
            "objects": collected,
        }
