"""Host-resolved, versioned upload sources that never require a local spool."""

import io
from collections.abc import Buffer, Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import Protocol

from .adaptive import control
from .model import IntegrityError
from .staging import Reader


@dataclass(frozen=True)
class RangeSource:
    provider: str
    locator: str
    revision: str
    size: int


@dataclass(frozen=True)
class RangeFingerprint:
    sha256: str
    blocks: tuple[str, ...]


class RangeAccess(Protocol):
    def fingerprint(self, block_size: int) -> RangeFingerprint: ...

    def open(self, offset: int, length: int) -> AbstractContextManager[Reader]: ...

    def verify(self) -> None: ...


class _RangeStream(io.RawIOBase):
    def __init__(
        self, access: RangeAccess, size: int, end: int, report: Callable[[int], None] | None
    ):
        super().__init__()
        self.access, self.size, self.end = access, size, end
        self.position = 0
        self.report = report
        self.context: AbstractContextManager[Reader] | None = None
        self.reader: Reader | None = None

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self.position

    def _disconnect(self) -> None:
        context, self.context = self.context, None
        self.reader = None
        if context is not None:
            context.__exit__(None, None, None)

    def close(self) -> None:
        try:
            self._disconnect()
        finally:
            super().close()

    def seek(self, offset: int, whence: int = 0, /) -> int:
        if whence not in (0, 1, 2):
            raise ValueError("Invalid range seek")
        target = (0, self.position, self.size)[whence] + offset
        if not 0 <= target <= self.end:
            raise ValueError("Invalid range offset")
        if target != self.position:
            self._disconnect()
            self.position = target
        return target

    def readinto(self, buffer: Buffer, /) -> int:
        view = memoryview(buffer)
        length = min(len(view), self.end - self.position)
        if not length:
            return 0
        control.get().check()
        if self.reader is None:
            context = self.access.open(self.position, self.end - self.position)
            self.reader = context.__enter__()
            self.context = context
        data = self.reader.read(length)
        if not data or len(data) > length:
            raise IntegrityError("Invalid upload source range")
        view[: len(data)] = data
        if self.report:
            self.report(len(data))
        self.position += len(data)
        return len(data)


class RangeCursor(io.BufferedReader):
    def __init__(
        self,
        access: RangeAccess,
        size: int,
        end: int | None = None,
        report: Callable[[int], None] | None = None,
    ):
        self.report = report
        self.access, self.size = access, size
        super().__init__(
            _RangeStream(access, size, size if end is None else end, report), 64 * 1024
        )

    def fork(self, offset: int, length: int) -> "RangeCursor":
        return RangeCursor(self.access, self.size, offset + length, self.report)
