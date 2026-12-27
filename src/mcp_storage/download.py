"""Resume a host download from the last contiguous, verified receipt."""

import hashlib
import os
import stat
import struct
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import IO, TYPE_CHECKING

import sqlalchemy as sa

from .adaptive import control, ranges
from .catalog import Record
from .model import Codec, Conflict, IntegrityError
from .payload import BLOCK, MAX_RANGE
from .schema import blocks
from .staging import LocalCopy, write

if TYPE_CHECKING:
    from .storage import Storage


_RECEIPT = struct.Struct(">Q32s")


@contextmanager
def _private_file(file: Path) -> Iterator[IO[bytes]]:
    flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
    with os.fdopen(os.open(file, flags, 0o600), "r+b", buffering=0) as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or (os.name == "posix" and info.st_mode & 0o077)
        ):
            raise Conflict("Unsafe download staging file")
        if sys.platform != "win32":
            import fcntl

            try:
                fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise Conflict("Download is already active") from None
        else:
            import msvcrt

            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        yield stream


def _prefix(data: IO[bytes], journal: IO[bytes], size: int) -> Iterator[bytes]:
    offset = 0
    count = 0
    while offset < size:
        control.get().check()
        row = journal.read(_RECEIPT.size)
        if len(row) != _RECEIPT.size:
            break
        end, expected = _RECEIPT.unpack(row)
        if not offset < end <= min(size, offset + MAX_RANGE):
            break
        chunk = data.read(end - offset)
        if len(chunk) != end - offset or hashlib.sha256(chunk).digest() != expected:
            break
        yield chunk
        offset = end
        count += 1
    data.seek(offset)
    data.truncate()
    journal.seek(count * _RECEIPT.size)
    journal.truncate()


def _remaining(storage: "Storage", rec: Record, start: int) -> Iterator[bytes]:
    provider = storage._provider(rec)
    if (
        rec.encryption is not None
        and provider.op.stat(rec.key).content_length != rec.info.stored_size
    ):
        raise IntegrityError("Stored size differs from catalog")
    if start == rec.info.size:
        return
    if storage._db.recovery and rec.info.remote:
        storage._db.recovery.ensure_index(rec, portable_only=True)
    with storage._db.engine.connect() as c:
        indexed = c.scalar(
            sa.select(sa.exists().where(blocks.c.space == storage._space, blocks.c.key == rec.key))
        )
    if not indexed and rec.info.remote and rec.info.codec == Codec.RAW and rec.encryption is None:
        if provider.op.stat(rec.key).content_length != rec.info.stored_size:
            raise IntegrityError("Stored size differs from catalog")
        # This destination stays private until the full digest, including the
        # retained prefix, has been checked. No trusted block index is needed.
        yield from ranges(provider.op, rec.key, rec.info.size, storage._pool, start=start)
        return
    if not indexed or not rec.info.remote:
        offset = 0
        for chunk in provider.stream(rec):
            if offset + len(chunk) > start:
                yield chunk[max(0, start - offset) :]
            offset += len(chunk)
        return
    pool = storage._pool
    cipher = provider.payload_cipher(rec) if rec.encryption is not None else None

    def plan() -> Iterator[tuple[int, int]]:
        offset = start
        while offset < rec.info.size:
            unit = pool.window.range_size() // BLOCK * BLOCK
            size = min(unit, rec.info.size - offset)
            yield offset, size
            offset += size

    def fetch(part: tuple[int, int]) -> tuple[bytes, int]:
        offset, size = part
        data = provider.part(
            rec, offset, size, storage._db.engine, storage._space, admitted=True, cipher=cipher
        )
        return data, size

    yield from pool.map(plan(), fetch, weight=lambda item: item[1])


def download(storage: "Storage", rec: Record, destination: Path, *, replica: bool = False) -> None:
    if not replica and os.path.lexists(destination):
        raise FileExistsError(destination)
    parent = destination.parent
    token = hashlib.sha256(
        os.fsencode(destination.name) + b"\0" + rec.key.encode() + rec.info.sha256.encode()
    ).hexdigest()
    directory = parent / (".mcs-download-" + token)
    directory.mkdir(mode=0o700, exist_ok=True)
    metadata = directory.lstat()
    if not stat.S_ISDIR(metadata.st_mode) or (
        os.name == "posix" and (metadata.st_uid != os.geteuid() or metadata.st_mode & 0o077)
    ):
        raise Conflict("Unsafe download directory")
    path = directory / "payload"
    receipts = directory / "receipts"
    digest = hashlib.sha256()
    local = LocalCopy()
    with _private_file(receipts) as journal, _private_file(path) as data:
        for chunk in _prefix(data, journal, rec.info.size):
            digest.update(chunk)
        offset = data.tell()
        storage._pool.reused(offset)
        progress = control.get().progress
        if progress:
            progress(offset)
        for chunk in _remaining(storage, rec, offset):
            view = memoryview(chunk)
            while view:
                control.get().check()
                start = time.monotonic()
                piece = bytes(view[: local.size])
                write(data, piece, parent)
                local.observe(len(piece), time.monotonic() - start)
                view = view[len(piece) :]
            digest.update(chunk)
            offset += len(chunk)
            os.fsync(data.fileno())
            write(journal, _RECEIPT.pack(offset, hashlib.sha256(chunk).digest()), parent)
            os.fsync(journal.fileno())
            if progress:
                progress(offset)
        if offset != rec.info.size or digest.hexdigest() != rec.info.sha256:
            journal.truncate(0)
            raise IntegrityError("Downloaded bytes differ from original")
        control.get().check()
        with storage._db.locked() as c:
            if storage._db.lookup(c, rec.info.path).key != rec.key:
                raise Conflict("File changed before download publication")
            if replica:
                os.replace(path, destination)
            else:
                os.link(path, destination)
                path.unlink()
        receipts.unlink()
    directory.rmdir()
