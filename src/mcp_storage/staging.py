"""Private working files, host-selected regular sources and shared volume headroom."""

import errno
import hashlib
import io
import os
import shutil
import stat
import tempfile
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from typing import IO, Protocol

from .adaptive import MIB, Deferred, TransferPool, control
from .model import Conflict, StorageError


class Reader(Protocol):
    def read(self, size: int, /) -> bytes: ...


@dataclass(frozen=True)
class Reserved:
    """A durable upload can replay its own verified bytes without a second spool."""

    digest: str
    size: int
    stream: Callable[[], Iterator[bytes]]

    def verify(self) -> None:
        for _ in self.stream():
            control.get().check()


class LocalCopy:
    """Aim for eight-millisecond calls, shrinking faster than we grow."""

    def __init__(self) -> None:
        self.size = 512 * 1024

    def observe(self, size: int, duration: float) -> None:
        if size < self.size // 2 or duration <= 0:
            return
        target = min(2 * MIB, max(32768, int(size * 0.008 / duration)))
        self.size = (
            (self.size + target) // 2 if target < self.size else (3 * self.size + target) // 4
        )


_lock = Lock()
_reserved: dict[int, int] = {}


@contextmanager
def reserve(root: Path, size: int) -> Iterator[None]:
    """Reserve pending writes, relying on the filesystem for already allocated bytes."""
    device = root.stat().st_dev
    with _lock:
        if hasattr(os, "statvfs"):
            stats = os.statvfs(root)
            allocation = max(1, stats.f_frsize)
            free = stats.f_bavail * allocation
        else:
            allocation = 1
            free = shutil.disk_usage(root).free
        reserved = (size + allocation - 1) // allocation * allocation
        if reserved > free - _reserved.get(device, 0):
            raise Deferred(1, "Insufficient transfer scratch space")
        _reserved[device] = _reserved.get(device, 0) + reserved
    try:
        yield
    finally:
        with _lock:
            _reserved[device] -= reserved
            if not _reserved[device]:
                del _reserved[device]


def write(out: IO[bytes], data: bytes, root: Path) -> None:
    try:
        with reserve(root, len(data)):
            if out.write(data) != len(data):
                raise StorageError("Short staging write")
    except OSError as exc:
        if exc.errno not in (errno.ENOSPC, errno.EDQUOT):
            raise
        raise Deferred(1, "Insufficient transfer scratch space") from exc


@dataclass(frozen=True)
class Prepared:
    file: IO[bytes]
    digest: str
    size: int
    verify: Callable[[], None]


def identity(info: os.stat_result) -> tuple[int, ...]:
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _unchanged() -> None:
    pass


@contextmanager
def prepare(
    source: bytes | Reader,
    root: Path,
    pool: TransferPool,
    *,
    snapshot: bool = False,
    known_digest: str | None = None,
) -> Iterator[Prepared]:
    direct: IO[bytes] | None = None
    check: Callable[[], None] = _unchanged
    if isinstance(source, bytes):
        direct = io.BytesIO(source)
    elif (
        not snapshot
        and isinstance(source, (io.BufferedReader, io.BufferedRandom, io.FileIO))
        and source.seekable()
        and source.tell() == 0
    ):
        info = os.fstat(source.fileno())
        if stat.S_ISREG(info.st_mode):
            direct = source

            def unchanged() -> None:
                if identity(os.fstat(source.fileno())) != identity(info) or (
                    isinstance(source.name, (str, bytes))
                    and identity(os.stat(source.name)) != identity(info)
                ):
                    raise Conflict("Source file changed during transfer")

            check = unchanged
    with nullcontext(direct) if direct is not None else tempfile.TemporaryFile(dir=root) as raw:
        reader: Reader = direct if direct is not None else source  # type: ignore[assignment]
        if known_digest is not None and direct is not None and not isinstance(source, bytes):
            check()
            yield Prepared(raw, known_digest, os.fstat(raw.fileno()).st_size, check)
            return
        h = hashlib.sha256()
        size = 0
        local = LocalCopy()
        with pool.preparing():
            while True:
                control.get().check()
                start = time.monotonic()
                chunk = reader.read(local.size)
                if not chunk:
                    break
                if direct is None:
                    write(raw, chunk, root)
                h.update(chunk)
                size += len(chunk)
                local.observe(len(chunk), time.monotonic() - start)
        check()
        raw.seek(0)
        try:
            yield Prepared(raw, h.hexdigest(), size, check)
        finally:
            if direct is not None:
                direct.seek(size)
