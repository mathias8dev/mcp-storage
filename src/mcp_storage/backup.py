"""Operator-only recovery using an independently configured Restic repository."""

import hashlib
import json
import logging
import re
import shutil
import subprocess
import tempfile
import time
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass, replace
from functools import partial
from pathlib import Path
from threading import Event, Thread
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.engine import Connection

from .backup_work import BackupOptions as BackupOptions
from .backup_work import SnapshotFiles
from .catalog import Record, blobs, files, record
from .encryption import WrappedKey
from .model import (
    Codec,
    Compression,
    Conflict,
    FileInfo,
    IntegrityError,
    Invalid,
    Permission,
    StorageError,
    logical,
    metadata_json,
    page_size,
)
from .payload import Block
from .schema import backup_leases, crypto_objects, folders, history
from .storage import Storage

LOGGER = logging.getLogger(__name__)


def _restic(work: Path, *args: str, timeout: int | None = None) -> bytes:
    try:
        # The operator supplies RESTIC_REPOSITORY and credentials through the process environment.
        result = subprocess.run(
            ["restic", *args],
            cwd=work,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            check=True,
            timeout=timeout,
        )
    except FileNotFoundError:
        raise StorageError("Install Restic to use snapshots") from None
    except subprocess.TimeoutExpired:
        raise StorageError(f"Restic {args[0]} exceeded its configured time limit") from None
    except subprocess.CalledProcessError as e:
        raise StorageError(f"Restic {args[0]} failed with status {e.returncode}") from None
    return result.stdout


_LEASE_SECONDS = 180


class _BackupLease:
    def __init__(self, storage: Storage):
        self.db = storage._db
        self.token = uuid4().hex
        self.scope = backup_leases.c.space == storage._space
        self.owned = sa.and_(self.scope, backup_leases.c.token == self.token)
        self.stop = Event()
        self.lost = Event()

    def check(self) -> None:
        if self.lost.is_set():
            raise Conflict("The backup lease was lost. Retry the snapshot.")

    def require_current(self, c: Connection) -> None:
        self.check()
        if (
            c.scalar(
                sa.select(backup_leases.c.expires).where(
                    self.owned,
                    backup_leases.c.expires > int(time.time()),
                )
            )
            is None
        ):
            self.lost.set()
            self.check()

    def extend_locked(self, c: Connection) -> None:
        # A caller holding the namespace lock since require_current may finish a long inventory.
        c.execute(
            backup_leases.update()
            .where(self.owned)
            .values(
                expires=int(time.time()) + _LEASE_SECONDS,
            )
        )

    def _renew(self, *, reading: bool | None = None) -> None:
        with self.db.transaction() as c:
            now = int(time.time())
            update = backup_leases.update().where(self.owned, backup_leases.c.expires > now)
            if reading is not None:
                update = update.values(reading=reading)
            if c.execute(update.values(expires=now + _LEASE_SECONDS)).rowcount != 1:
                self.lost.set()
                self.check()

    def finish_reading(self) -> None:
        self.check()
        self._renew(reading=False)

    def start_reading(self) -> None:
        self.check()
        self._renew(reading=True)

    def _heartbeat(self) -> None:
        while not self.stop.wait(_LEASE_SECONDS / 6):
            try:
                self._renew()
            except Conflict:
                return
            except Exception as exc:
                # The database may be briefly unavailable. Renewal still checks expiry.
                LOGGER.warning("Backup lease renewal failed (%s), will retry", type(exc).__name__)

    @contextmanager
    def hold(self) -> Iterator["_BackupLease"]:
        with self.db.transaction() as c:
            now = int(time.time())
            existing = c.scalar(sa.select(backup_leases.c.expires).where(self.scope))
            if existing is not None and existing > now:
                raise Conflict("A backup operation is already running for this namespace")
            c.execute(backup_leases.delete().where(self.scope))
            c.execute(
                backup_leases.insert().values(
                    space=self.db.space,
                    token=self.token,
                    expires=now + _LEASE_SECONDS,
                    reading=False,
                )
            )
        worker = Thread(target=self._heartbeat, name="mcp-storage-backup-lease", daemon=True)
        try:
            worker.start()
            yield self
        finally:
            self.stop.set()
            if worker.ident is not None:
                worker.join()
            with self.db.transaction() as c:
                c.execute(backup_leases.delete().where(self.owned))


@dataclass(frozen=True)
class Snapshot:
    id: str
    time: str


@dataclass(frozen=True)
class Snapshots:
    entries: list[Snapshot]
    next_cursor: str | None


def _tag(storage: Storage) -> str:
    return "mcp-storage-" + storage._space


def _inventory(storage: Storage, timeout: int | None = None) -> Iterator[Snapshot]:
    tag = _tag(storage)
    args = ("snapshots", "--json", "--tag", tag)
    raw = (
        _restic(storage._root, *args)
        if timeout is None
        else _restic(storage._root, *args, timeout=timeout)
    )
    for row in json.loads(raw) or []:
        if tag in row.get("tags", []) and re.fullmatch("[a-f0-9]{64}", row["id"]):
            yield Snapshot(row["id"], row["time"])


def list_snapshots(storage: Storage, cursor: str | None = None, limit: int = 50) -> Snapshots:
    """List only this namespace's snapshots, excluding host and repository details."""
    storage._require(Permission.MANAGE, Permission.READ)
    page_size(limit)
    entries = sorted(
        (s for s in _inventory(storage) if not cursor or s.id > cursor), key=lambda s: s.id
    )
    return Snapshots(entries[:limit], entries[limit - 1].id if len(entries) > limit else None)


@dataclass(frozen=True)
class Entry:
    path: str
    digest: str
    codec: Codec
    archived: bool
    meta: str = "{}"
    lineage: str | None = None
    id: str | None = None
    removed: bool = False
    created: int = 0


def _write_inventory(storage: Storage, folder: Path, plan: Path, lease: _BackupLease) -> int:
    (folder / "format.json").write_text(json.dumps({"format": 2, "namespace": storage._space}))
    join = sa.and_(blobs.c.space == history.c.space, blobs.c.digest == history.c.digest)
    previous = (
        sa.select(
            history, blobs.c.key, blobs.c.remote, blobs.c.codec, blobs.c.size, blobs.c.stored_size
        )
        .select_from(history.join(blobs, join))
        .where(history.c.space == storage._space)
        .order_by(history.c.id)
    )
    with (
        (folder / "files.jsonl").open("w", encoding="utf-8") as manifest,
        (folder / "folders.jsonl").open("w", encoding="utf-8") as dirs,
        plan.open("w", encoding="utf-8") as objects,
        storage._db.transaction() as c,
    ):
        lease.require_current(c)
        children = (
            sa.select(folders.c.path)
            .where(folders.c.space == storage._space)
            .order_by(folders.c.path)
        )
        for directory in c.scalars(children.execution_options(yield_per=128)):
            dirs.write(json.dumps(directory) + "\n")
        for stmt in (storage._db.joined.order_by(files.c.path), previous):
            for row in c.execute(stmt.execution_options(yield_per=128)).mappings():
                rec = record(row)
                f = rec.info
                item = Entry(
                    f.path,
                    f.sha256,
                    f.codec,
                    f.archived,
                    row["meta"],
                    rec.lineage,
                    row.get("id"),
                    row.get("removed", False),
                    row.get("created", 0),
                )
                manifest.write(json.dumps(asdict(item)) + "\n")
        total = 0
        selected = (
            sa.select(blobs, crypto_objects.c.envelope.label("encryption"))
            .select_from(blobs.outerjoin(crypto_objects, storage._db.crypto_join))
            .where(blobs.c.space == storage._space)
        )
        for row in c.execute(selected.execution_options(yield_per=128)).mappings():
            total += row["size"]
            objects.write(json.dumps(dict(row)) + "\n")
        lease.extend_locked(c)
    return total


def _read_original(storage: Storage, rec: Record) -> Iterator[bytes]:
    return storage._provider(rec).stream(rec)


@contextmanager
def _working_directory(
    storage: Storage, options: BackupOptions, lease: _BackupLease
) -> Iterator[Path]:
    work = options.root(storage._root)
    prefix = ".mcs-backup-stage-" + storage._space + "-"
    with storage._db.transaction() as c:
        lease.require_current(c)
        candidates = tuple(work.iterdir())
    # A previous process can be killed before its TemporaryDirectory is removed.
    # Only the current namespace lease can create or clean these working directories.
    for path in candidates:
        if (
            path.name.startswith(prefix)
            and re.fullmatch(r"[a-f0-9]{32}-[a-z0-9_]+", path.name[len(prefix) :])
            and not path.is_symlink()
            and path.is_dir()
        ):
            shutil.rmtree(path)
    lease.check()
    with tempfile.TemporaryDirectory(prefix=prefix + lease.token + "-", dir=work) as tmp:
        yield Path(tmp)


def _snapshot(storage: Storage, options: BackupOptions, lease: _BackupLease) -> str:
    with _working_directory(storage, options, lease) as tmp:
        folder = tmp / "snapshot"
        payload = folder / "objects"
        payload.mkdir(parents=True)
        plan = tmp / "inventory.jsonl"
        lease.start_reading()
        total = _write_inventory(storage, folder, plan, lease)
        options.check_stage_size(total)
        cached = SnapshotFiles(tmp.parent, storage._space, options.cache_bytes)
        with plan.open(encoding="utf-8") as objects:
            for line in objects:
                lease.check()
                item = json.loads(line)
                rec = Record(
                    FileInfo(
                        "",
                        item["digest"],
                        item["size"],
                        item["stored_size"],
                        Codec(item["codec"]),
                        False,
                        remote=item["remote"],
                    ),
                    item["key"],
                    encryption=WrappedKey.parse(json.loads(item["encryption"]))
                    if item["encryption"]
                    else None,
                )
                target = payload / rec.info.sha256
                cached.stage(
                    target,
                    rec.info.size,
                    partial(_read_original, storage, rec),
                    partial(storage._provider(rec).link_raw, rec, target),
                )
        lease.finish_reading()
        result = _restic(
            folder,
            "backup",
            "--json",
            "--quiet",
            "--tag",
            _tag(storage),
            ".",
            timeout=options.restic_timeout_seconds,
        )
        for response_line in result.splitlines():
            entry = json.loads(response_line)
            if entry.get("message_type") == "summary":
                ident = entry.get("snapshot_id")
                if isinstance(ident, str) and re.fullmatch("[a-f0-9]{8,64}", ident):
                    return ident
        raise StorageError("Restic did not confirm a snapshot identifier")


def snapshot(storage: Storage, *, options: BackupOptions | None = None) -> str:
    """Save a consistent namespace listing plus one verified original per digest."""
    storage._require(Permission.MANAGE, Permission.READ)
    with _BackupLease(storage).hold() as lease:
        return _snapshot(storage, options or BackupOptions(), lease)


def _entries(folder: Path, version: int) -> Iterator[Entry]:
    with (folder / "files.jsonl").open(encoding="utf-8") as manifest:
        for line in manifest:
            row = json.loads(line)
            if version == 1:
                path, digest, codec, archived = row
                item = Entry(path, digest, Codec(codec), archived)
            else:
                item = Entry(**row)
                if (
                    not item.lineage
                    or not re.fullmatch("[a-f0-9]{32}", item.lineage)
                    or (item.id is not None and not re.fullmatch("[a-f0-9]{32}", item.id))
                ):
                    raise IntegrityError("Malformed snapshot identity")
            logical(item.path)
            Codec(item.codec)
            meta = json.loads(item.meta)
            if (
                not isinstance(meta, dict)
                or metadata_json(meta) != item.meta
                or not re.fullmatch("[a-f0-9]{64}", item.digest)
                or not isinstance(item.archived, bool)
                or not isinstance(item.removed, bool)
            ):
                raise IntegrityError("Malformed snapshot record")
            yield item


def _prepare(storage: Storage, folder: Path, pending: Path, version: int) -> None:
    modes = {
        Codec.RAW: Compression.NONE,
        Codec.ZSTD: Compression.FAST,
        Codec.XZ: Compression.ARCHIVE,
    }
    remote = storage._remote_writes
    for item in _entries(folder, version):
        ticket = pending / item.digest
        if ticket.exists():
            continue
        target = folder / "objects" / item.digest
        if target.is_symlink() or not target.is_file():
            raise IntegrityError("Invalid snapshot payload")
        with target.open("rb") as src:
            if hashlib.file_digest(src, "sha256").hexdigest() != item.digest:
                raise IntegrityError("Snapshot content hash mismatch")
            src.seek(0)
            key = uuid4().hex
            with storage._db.transaction() as c:
                existing = storage._db.find_blob(c, item.digest)
                if existing is None:
                    storage._db.queue(c, key, 86400, remote)
                envelope = (
                    storage._db.envelope(c, existing.key)
                    if existing is not None and storage._db.encrypted
                    else None
                )
            if existing is not None:
                current = Record(
                    FileInfo(
                        item.path,
                        item.digest,
                        existing["size"],
                        existing["stored_size"],
                        Codec(existing["codec"]),
                        item.archived,
                        remote=existing["remote"],
                    ),
                    existing["key"],
                    encryption=envelope,
                )
                for _ in storage._provider(current).stream(current):
                    pass
                ticket.touch()
                continue
            rec, index = storage._upload(
                item.path, src, item.digest, target.stat().st_size, modes[item.codec], remote, key
            )
            ticket.write_text(json.dumps([rec.key, asdict(rec.info), [asdict(b) for b in index]]))


def _publish(storage: Storage, folder: Path, pending: Path, version: int) -> int:
    db = storage._db
    space = storage._space
    count = 0
    with db.transaction() as c:
        # A restore never merges lineages with an unrelated or independently edited tree.
        existing_counts = tuple(
            c.scalar(sa.select(sa.func.count()).select_from(table).where(table.c.space == space))
            for table in (files, history, folders)
        )
        retry = any(existing_counts)
        retained = explicit = 0
        for ticket in pending.iterdir():
            if ticket.stat().st_size:
                key, info, index = json.loads(ticket.read_text())
                info["codec"] = Codec(info["codec"])
                storage._publish_blob(c, Record(FileInfo(**info), key), [Block(**b) for b in index])
            elif db.find_blob(c, ticket.name) is None:
                raise Conflict("Destination changed during recovery")
        if version == 2:
            with (folder / "folders.jsonl").open(encoding="utf-8") as dirs:
                for line in dirs:
                    explicit += 1
                    path = logical(json.loads(line))
                    if not c.scalar(
                        sa.select(folders.c.path).where(
                            folders.c.space == space, folders.c.path == path
                        )
                    ):
                        if retry:
                            raise Conflict("Restore requires an empty or matching destination")
                        db.check_slot(c, path)
                        c.execute(folders.insert().values(space=space, path=path))
                        db.changed(c, folders, path)
        for item in _entries(folder, version):
            if item.id is not None:
                retained += 1
                values = dict(
                    space=space,
                    id=item.id,
                    lineage=item.lineage,
                    path=item.path,
                    archived=item.archived,
                    digest=item.digest,
                    meta=item.meta,
                    removed=item.removed,
                    created=item.created,
                )
                old = (
                    c.execute(
                        sa.select(history).where(history.c.space == space, history.c.id == item.id)
                    )
                    .mappings()
                    .one_or_none()
                )
                if old is None:
                    if retry:
                        raise Conflict("Snapshot history conflict")
                    c.execute(history.insert().values(**values))
                    db.changed(c, history, item.id)
                elif dict(old) != values:
                    raise Conflict("Snapshot history conflict")
                continue
            if c.scalar(sa.select(files.c.path).where(db.scoped, files.c.path == item.path)):
                current = db.lookup(c, item.path)
                if (
                    (item.lineage and current.lineage != item.lineage)
                    or current.info.sha256 != item.digest
                    or item.archived != current.info.archived
                    or metadata_json(current.info.metadata) != item.meta
                ):
                    raise Conflict("Snapshot would replace a different file")
            else:
                if retry:
                    raise Conflict("Restore requires an empty or matching destination")
                db.check_slot(c, item.path)
                db.attach(
                    c, item.path, item.digest, item.archived, lineage=item.lineage, meta=item.meta
                )
            count += 1
        if retry and existing_counts != (count, retained, explicit):
            raise Conflict("Restore requires an empty or matching destination")
    return count


def restore_snapshot(
    storage: Storage, snapshot_id: str, *, options: BackupOptions | None = None
) -> int:
    """Restore a consistent snapshot into a matching namespace without overwriting files."""
    storage._require(Permission.MANAGE, Permission.READ, Permission.WRITE)
    if not re.fullmatch("[a-f0-9]{8,64}", snapshot_id):
        raise Invalid("Expected an explicit Restic snapshot identifier")
    timeout = options.restic_timeout_seconds if options else None
    work = options.root(storage._root) if options else storage._root
    matches = [s.id for s in _inventory(storage, timeout) if s.id.startswith(snapshot_id)]
    if len(matches) != 1:
        raise Conflict("Snapshot unavailable or ambiguous for this namespace")
    with (
        tempfile.TemporaryDirectory(dir=work) as tmp,
        tempfile.TemporaryDirectory(dir=work) as staging,
    ):
        folder = Path(tmp)
        if options is not None:
            stats = _restic(
                folder, "stats", "--json", "--mode", "restore-size", matches[0], timeout=timeout
            )
            size = int(json.loads(stats)["total_size"])
            options.check_stage_size(size)
            if shutil.disk_usage(folder).free < size:
                raise StorageError("Insufficient free space on the restore working volume")
        args = ("restore", matches[0], "--quiet", "--target", str(folder))
        if timeout is None:
            _restic(folder, *args)
        else:
            _restic(folder, *args, timeout=timeout)
        for name in ("format.json", "files.jsonl"):
            if (folder / name).is_symlink() or not (folder / name).is_file():
                raise IntegrityError("Invalid snapshot manifest")
        header = json.loads((folder / "format.json").read_text())
        version = header.get("format")
        if header.get("namespace") != storage._space or version not in (1, 2):
            raise Conflict("Snapshot namespace or version mismatch")
        if (folder / "objects").is_symlink() or (
            version == 2
            and (
                (folder / "folders.jsonl").is_symlink() or not (folder / "folders.jsonl").is_file()
            )
        ):
            raise IntegrityError("Invalid snapshot directory")
        _prepare(storage, folder, Path(staging), version)
        return _publish(storage, folder, Path(staging), version)


def _verify_recovery(
    storage: Storage, snapshot_id: str, options: BackupOptions, lease: _BackupLease
) -> int:
    with (
        _working_directory(storage, options, lease) as tmp,
        closing(Storage(tmp / "catalog", namespace=storage._space)) as target,
    ):
        return restore_snapshot(
            target, snapshot_id, options=replace(options, work_dir=tmp / "restore")
        )


def verify_recovery(
    storage: Storage, snapshot_id: str, *, options: BackupOptions | None = None
) -> int:
    """Restore one snapshot to an empty disposable catalog and verify every original."""
    storage._require(Permission.MANAGE, Permission.READ)
    with _BackupLease(storage).hold() as lease:
        return _verify_recovery(storage, snapshot_id, options or BackupOptions(), lease)
