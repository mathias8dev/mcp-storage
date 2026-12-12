"""Operator-only recovery using an independently configured Restic repository."""

import hashlib
import json
import re
import subprocess
import tempfile
from collections.abc import Iterator
from dataclasses import asdict, dataclass
from pathlib import Path
from uuid import uuid4

import sqlalchemy as sa

from .catalog import Record, blobs, files, record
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
from .schema import folders, history
from .storage import Storage


def _restic(work: Path, *args: str) -> bytes:
    try:
        # The operator supplies RESTIC_REPOSITORY and credentials through the process environment.
        result = subprocess.run(
            ["restic", *args], cwd=work, stdin=subprocess.DEVNULL, capture_output=True, check=True
        )
    except FileNotFoundError:
        raise StorageError("Install Restic to use snapshots") from None
    except subprocess.CalledProcessError as e:
        raise StorageError(f"Restic {args[0]} failed with status {e.returncode}") from None
    return result.stdout


@dataclass(frozen=True)
class Snapshot:
    id: str
    time: str


@dataclass(frozen=True)
class Snapshots:
    entries: list[Snapshot]
    next_cursor: str | None


def _inventory(storage: Storage) -> Iterator[Snapshot]:
    tag = "mcp-storage-" + storage._space
    raw = _restic(storage._root, "snapshots", "--json", "--tag", tag)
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


def _write_snapshot(storage: Storage, folder: Path) -> None:
    payload = folder / "objects"
    payload.mkdir()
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
        storage._db.engine.connect() as c,
    ):
        c.exec_driver_sql(
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ" if storage._db.pg else "BEGIN"
        )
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
                target = payload / f.sha256
                if not target.exists():
                    with target.open("xb") as out:
                        for chunk in storage._provider(rec).stream(rec):
                            out.write(chunk)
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


def snapshot(storage: Storage) -> str:
    """Save a consistent namespace listing plus one verified original per digest."""
    storage._require(Permission.MANAGE, Permission.READ)
    with tempfile.TemporaryDirectory(dir=storage._root) as tmp:
        folder = Path(tmp)
        _write_snapshot(storage, folder)
        result = _restic(
            folder, "backup", "--json", "--quiet", "--tag", "mcp-storage-" + storage._space, "."
        )
        for line in result.splitlines():
            entry = json.loads(line)
            if entry.get("message_type") == "summary":
                ident = entry.get("snapshot_id")
                if isinstance(ident, str) and re.fullmatch("[a-f0-9]{8,64}", ident):
                    return ident
        raise StorageError("Restic did not confirm a snapshot identifier")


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
    remote = storage.cloud and not storage._hybrid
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
                )
                for _ in storage._provider(current).stream(current):
                    pass
                ticket.touch()
                continue
            rec, index = storage._upload(
                item.path, src, item.digest, target.stat().st_size, modes[item.codec], remote, key
            )
            ticket.write_text(json.dumps([key, asdict(rec.info), [asdict(b) for b in index]]))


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


def restore_snapshot(storage: Storage, snapshot_id: str) -> int:
    """Restore a consistent snapshot into a matching namespace without overwriting files."""
    storage._require(Permission.MANAGE, Permission.READ, Permission.WRITE)
    if not re.fullmatch("[a-f0-9]{8,64}", snapshot_id):
        raise Invalid("Expected an explicit Restic snapshot identifier")
    matches = [s.id for s in _inventory(storage) if s.id.startswith(snapshot_id)]
    if len(matches) != 1:
        raise Conflict("Snapshot unavailable or ambiguous for this namespace")
    with (
        tempfile.TemporaryDirectory(dir=storage._root) as tmp,
        tempfile.TemporaryDirectory(dir=storage._root) as staging,
    ):
        folder = Path(tmp)
        _restic(folder, "restore", matches[0], "--quiet", "--target", str(folder))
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
