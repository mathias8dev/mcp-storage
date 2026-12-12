"""Operator-only recovery using an independently configured Restic repository."""

import hashlib
import json
import re
import subprocess
import tempfile
from collections.abc import Iterator
from pathlib import Path

from .catalog import record
from .model import (
    Codec,
    Compression,
    Conflict,
    IntegrityError,
    Invalid,
    Missing,
    Permission,
    StorageError,
    logical,
)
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


def snapshot(storage: Storage) -> str:
    """Save a consistent namespace listing plus one verified original per digest."""
    storage._require(Permission.MANAGE, Permission.READ)
    with tempfile.TemporaryDirectory(dir=storage._root) as tmp:
        folder = Path(tmp)
        payload = folder / "objects"
        payload.mkdir()
        (folder / "format.json").write_text(json.dumps({"format": 1, "namespace": storage._space}))
        with (
            (folder / "files.jsonl").open("w", encoding="utf-8") as manifest,
            storage._db.engine.connect() as c,
        ):
            stmt = storage._db.joined.order_by("path").execution_options(yield_per=128)
            for row in c.execute(stmt).mappings():
                rec = record(row)
                f = rec.info
                target = payload / f.sha256
                if not target.exists():
                    with target.open("xb") as out:
                        for chunk in storage._provider(rec).stream(rec):
                            out.write(chunk)
                manifest.write(json.dumps([f.path, f.sha256, f.codec, f.archived]) + "\n")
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


def _entries(folder: Path) -> Iterator[tuple[str, str, Codec, bool]]:
    with (folder / "files.jsonl").open(encoding="utf-8") as manifest:
        for line in manifest:
            path, digest, codec, archived = json.loads(line)
            if not re.fullmatch("[a-f0-9]{64}", digest) or not isinstance(archived, bool):
                raise IntegrityError("Malformed snapshot record")
            yield logical(path), digest, Codec(codec), archived


def restore_snapshot(storage: Storage, snapshot_id: str) -> int:
    """Restore into a matching namespace. Retry safely after interruption, never overwrite."""
    storage._require(Permission.MANAGE, Permission.READ, Permission.WRITE)
    if not re.fullmatch("[a-f0-9]{8,64}", snapshot_id):
        raise Invalid("Expected an explicit Restic snapshot identifier")
    modes = {
        Codec.RAW: Compression.NONE,
        Codec.ZSTD: Compression.FAST,
        Codec.XZ: Compression.ARCHIVE,
    }
    with tempfile.TemporaryDirectory(dir=storage._root) as tmp:
        folder = Path(tmp)
        _restic(folder, "restore", snapshot_id, "--quiet", "--target", str(folder))
        for name in ("format.json", "files.jsonl"):
            if (folder / name).is_symlink() or not (folder / name).is_file():
                raise IntegrityError("Invalid snapshot manifest")
        if json.loads((folder / "format.json").read_text()) != {
            "format": 1,
            "namespace": storage._space,
        }:
            raise Conflict("Snapshot namespace or version mismatch")
        if (folder / "objects").is_symlink():
            raise IntegrityError("Invalid snapshot objects directory")
        # Validate all bytes and check for conflicting names before the first write.
        for path, digest, _, _ in _entries(folder):
            target = folder / "objects" / digest
            if target.is_symlink() or not target.is_file():
                raise IntegrityError("Invalid snapshot payload")
            with target.open("rb") as src:
                if hashlib.file_digest(src, "sha256").hexdigest() != digest:
                    raise IntegrityError("Snapshot content hash mismatch")
            try:
                current = storage.stat(path)
            except Missing:
                continue
            if current.sha256 != digest:
                raise Conflict("Snapshot would replace a different file")
            for _ in storage._provider(storage._record(path)).stream(storage._record(path)):
                pass
        count = 0
        for path, digest, codec, archived in _entries(folder):
            try:
                info = storage.stat(path)
            except Missing:
                with (folder / "objects" / digest).open("rb") as src:
                    info = storage.save(path, src, compression=modes[codec])
            if info.sha256 != digest:
                raise Conflict("Destination changed during recovery")
            if info.archived != archived:
                if archived:
                    storage.archive(path)
                else:
                    storage.restore(path)
            count += 1
        return count
