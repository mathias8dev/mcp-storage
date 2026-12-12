"""Local working files for Restic. Cached originals are expendable."""

import hashlib
import os
import re
import shutil
import stat
from collections import OrderedDict
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path

from .model import Invalid, StorageError


@dataclass(frozen=True)
class BackupOptions:
    work_dir: Path | None = None
    cache_bytes: int = 0
    max_stage_bytes: int | None = None
    restic_timeout_seconds: int | None = None

    def __post_init__(self) -> None:
        if self.cache_bytes < 0 or (self.max_stage_bytes is not None and self.max_stage_bytes < 0):
            raise Invalid("Backup storage limits must be non-negative")
        if self.restic_timeout_seconds is not None and self.restic_timeout_seconds < 1:
            raise Invalid("Restic time limit must be positive")

    def root(self, fallback: Path) -> Path:
        root = (self.work_dir if self.work_dir is not None else fallback).resolve()
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        return root

    def check_stage_size(self, size: int) -> None:
        if self.max_stage_bytes is not None and size > self.max_stage_bytes:
            raise StorageError("The snapshot exceeds the configured backup staging limit")


class SnapshotFiles:
    """Stage verified originals and optionally keep a byte-bounded cache across runs."""

    def __init__(self, work: Path, namespace: str, cache_bytes: int):
        self.limit = cache_bytes
        self.cache = work / (".mcs-backup-cache-" + namespace)
        self.entries: OrderedDict[str, int] = OrderedDict()
        self.used = 0
        if cache_bytes or self.cache.exists():
            self.cache.mkdir(mode=0o700, exist_ok=True)
            if self.cache.is_symlink():
                raise Invalid("Backup cache must be a private directory")
            entries = []
            for path in self.cache.iterdir():
                if not re.fullmatch(r"[a-f0-9]{64}", path.name):
                    continue
                info = path.lstat()
                if stat.S_ISREG(info.st_mode):
                    entries.append((info.st_mtime_ns, path.name, info.st_size))
            self.entries.update((key, size) for _, key, size in sorted(entries))
            self.used = sum(self.entries.values())
            self._trim(0)

    def _remove(self, key: str) -> None:
        (self.cache / key).unlink(missing_ok=True)
        self.used -= self.entries.pop(key)

    def _trim(self, reserve: int) -> None:
        while self.used + reserve > self.limit:
            self._remove(next(iter(self.entries)))

    def _link_cached(self, target: Path, size: int) -> bool:
        if target.name not in self.entries:
            return False
        cached = self.cache / target.name
        try:
            with cached.open("rb") as stream:
                valid = (
                    os.fstat(stream.fileno()).st_size == size
                    and hashlib.file_digest(stream, "sha256").hexdigest() == target.name
                )
            if valid:
                os.link(cached, target)
                os.utime(cached)
        except FileNotFoundError:
            self._remove(target.name)
            return target.exists()
        if not valid:
            self._remove(target.name)
            return False
        self.entries.move_to_end(target.name)
        return True

    def stage(
        self, target: Path, size: int, read: Callable[[], Iterator[bytes]], link: Callable[[], bool]
    ) -> None:
        if self._link_cached(target, size) or link():
            return
        if 0 < size <= self.limit:
            self._trim(size)
        if shutil.disk_usage(target.parent).free < size:
            raise StorageError("Insufficient free space on the backup working volume")
        with target.open("xb") as stream:
            for chunk in read():
                stream.write(chunk)
        if 0 < size <= self.limit:
            os.link(target, self.cache / target.name)
            self.entries[target.name] = size
            self.used += size
