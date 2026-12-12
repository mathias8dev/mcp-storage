"""Operator scheduling policies and durable backup results for one namespace."""

import json
import logging
import time
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime
from enum import StrEnum

import sqlalchemy as sa

from .backup import (
    BackupOptions,
    _BackupLease,
    _inventory,
    _restic,
    _snapshot,
    _tag,
    _verify_recovery,
)
from .model import Conflict, Invalid, Permission, StorageError
from .schema import backup_status as status_table
from .storage import Storage

LOGGER = logging.getLogger(__name__)


class BackupPhase(StrEnum):
    SNAPSHOT = "snapshot"
    RESTORE_TEST = "restore_test"
    RETENTION = "retention"
    PRUNE = "prune"


class BackupState(StrEnum):
    IDLE = "idle"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


@dataclass(frozen=True)
class BackupPolicy:
    interval_seconds: int
    keep_last: int | None = None
    verify_interval_seconds: int | None = None
    prune_interval_seconds: int | None = None
    retry_seconds: int = 300
    options: BackupOptions = field(default_factory=BackupOptions)

    def __post_init__(self) -> None:
        settings = (
            self.interval_seconds,
            self.keep_last,
            self.verify_interval_seconds,
            self.prune_interval_seconds,
            self.retry_seconds,
        )
        if any(value is not None and value < 1 for value in settings):
            raise Invalid("Backup intervals and snapshot counts must be positive")


@dataclass(frozen=True)
class BackupStatus:
    state: BackupState = BackupState.IDLE
    phase: BackupPhase | None = None
    last_attempt_at: int | None = None
    last_success_at: int | None = None
    last_snapshot_id: str | None = None
    last_verified_at: int | None = None
    last_verified_snapshot_id: str | None = None
    last_pruned_at: int | None = None
    pending_snapshot_id: str | None = None
    error: str | None = None
    retry_at: int | None = None


def backup_status(storage: Storage) -> BackupStatus:
    """Read the operator's backup result, without repository or credential details."""
    storage._require(Permission.MANAGE, Permission.READ)
    with storage._db.engine.connect() as c:
        row = c.scalar(
            sa.select(status_table.c.payload).where(
                status_table.c.space == storage._space,
            )
        )
    if row is None:
        return BackupStatus()
    value = json.loads(row)
    value["state"] = BackupState(value["state"])
    if value["phase"] is not None:
        value["phase"] = BackupPhase(value["phase"])
    return BackupStatus(**value)


def _save_status(storage: Storage, lease: _BackupLease, status: BackupStatus) -> BackupStatus:
    with storage._db.transaction() as c:
        lease.require_current(c)
        key = status_table.c.space == storage._space
        data = json.dumps(asdict(status))
        if not c.execute(status_table.update().where(key).values(payload=data)).rowcount:
            c.execute(status_table.insert().values(space=storage._space, payload=data))
    return status


def _due(last: int | None, interval: int, now: int) -> bool:
    return last is None or now >= last + interval


def _backup_due(status: BackupStatus, policy: BackupPolicy, now: int) -> bool:
    if status.state == BackupState.FAILED:
        return status.retry_at is not None and now >= status.retry_at
    return status.pending_snapshot_id is not None or _due(
        status.last_success_at,
        policy.interval_seconds,
        now,
    )


def _maintain(
    storage: Storage, policy: BackupPolicy, lease: _BackupLease, status: BackupStatus
) -> BackupStatus:
    snapshot_id = status.pending_snapshot_id
    timeout = policy.options.restic_timeout_seconds
    if snapshot_id is not None and not any(
        snap.id.startswith(snapshot_id) for snap in _inventory(storage, timeout)
    ):
        status = _save_status(storage, lease, replace(status, pending_snapshot_id=None))
        snapshot_id = None
    if snapshot_id is None:
        status = _save_status(storage, lease, replace(status, phase=BackupPhase.SNAPSHOT))
        snapshot_id = _snapshot(storage, policy.options, lease)
        status = _save_status(storage, lease, replace(status, pending_snapshot_id=snapshot_id))

    retained = []
    if policy.keep_last is not None:
        retained = sorted(
            _inventory(storage, timeout),
            key=lambda snap: datetime.fromisoformat(snap.time),
            reverse=True,
        )[: policy.keep_last]
        if not retained or not retained[0].id.startswith(snapshot_id):
            _save_status(storage, lease, replace(status, pending_snapshot_id=None))
            raise Conflict("The snapshot selected for retention is no longer the latest")

    interval = policy.verify_interval_seconds
    verified_id = status.last_verified_snapshot_id
    removes_verified = retained and not any(
        verified_id is not None and snap.id.startswith(verified_id) for snap in retained
    )
    if interval is not None and (
        removes_verified or _due(status.last_verified_at, interval, int(time.time()))
    ):
        status = _save_status(storage, lease, replace(status, phase=BackupPhase.RESTORE_TEST))
        _verify_recovery(storage, snapshot_id, policy.options, lease)
        status = _save_status(
            storage,
            lease,
            replace(
                status,
                last_verified_at=int(time.time()),
                last_verified_snapshot_id=snapshot_id,
            ),
        )

    if policy.keep_last is not None:
        status = _save_status(storage, lease, replace(status, phase=BackupPhase.RETENTION))
        _restic(
            storage._root,
            "forget",
            "--tag",
            _tag(storage),
            "--group-by",
            "tags",
            "--keep-last",
            str(policy.keep_last),
            timeout=timeout,
        )

    interval = policy.prune_interval_seconds
    if interval is not None and _due(status.last_pruned_at, interval, int(time.time())):
        status = _save_status(storage, lease, replace(status, phase=BackupPhase.PRUNE))
        _restic(storage._root, "prune", timeout=timeout)
        status = _save_status(storage, lease, replace(status, last_pruned_at=int(time.time())))

    return _save_status(
        storage,
        lease,
        replace(
            status,
            state=BackupState.SUCCEEDED,
            phase=None,
            last_success_at=int(time.time()),
            last_snapshot_id=snapshot_id,
            pending_snapshot_id=None,
        ),
    )


def run_backup_if_due(storage: Storage, policy: BackupPolicy) -> BackupStatus:
    """One scheduler tick. Persist failures and resume maintenance of completed snapshots."""
    status = backup_status(storage)
    if policy.keep_last is not None or policy.prune_interval_seconds is not None:
        storage._require(Permission.DELETE)
    if not _backup_due(status, policy, int(time.time())):
        return status
    with _BackupLease(storage).hold() as lease:
        status = backup_status(storage)
        now = int(time.time())
        if not _backup_due(status, policy, now):
            return status
        status = _save_status(
            storage,
            lease,
            replace(
                status,
                state=BackupState.RUNNING,
                last_attempt_at=now,
                error=None,
                retry_at=None,
            ),
        )
        try:
            return _maintain(storage, policy, lease, status)
        except Exception as exc:
            failed = backup_status(storage)
            _save_status(
                storage,
                lease,
                replace(
                    failed,
                    state=BackupState.FAILED,
                    error=type(exc).__name__,
                    retry_at=int(time.time()) + policy.retry_seconds,
                ),
            )
            phase = failed.phase or BackupPhase.SNAPSHOT
            raise StorageError(f"Scheduled backup failed during {phase.value}") from None


def run_backup_loop(storage: Storage, policy: BackupPolicy) -> None:
    """Run the operator schedule in a supervised process."""
    poll = min(60, policy.interval_seconds, policy.retry_seconds)
    last_reported = backup_status(storage).last_success_at
    while True:
        try:
            status = run_backup_if_due(storage, policy)
            if status.last_success_at != last_reported:
                LOGGER.info("Backup completed for %s (%s)", storage._space, status.last_snapshot_id)
                last_reported = status.last_success_at
        except Conflict:
            # A different process owns the namespace's current operation.
            pass
        except Exception as exc:
            LOGGER.error("Backup attempt failed for %s (%s)", storage._space, type(exc).__name__)
        time.sleep(poll)
