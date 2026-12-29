"""Versioned S3 layout. A pending state carries only the current transaction's redo log."""

import hashlib
import io
import json
import re
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, BinaryIO

import opendal

from .adaptive import TransferPool, control
from .encryption import NONCE, PROTECTED_STATE, TAG, ArchiveCipher, Reader, read_up_to
from .model import IntegrityError, logical

ROOT = "_mcs/v1/"
STATE = ROOT + "state.jsonl"
INDEXES = ROOT + "indexes/"
MAX_RECORD = 65536


class _Journal:
    def __init__(self, header: bytes, batch: BinaryIO):
        self.header = io.BytesIO(header)
        self.batch = batch

    def read(self, size: int = -1) -> bytes:
        first = self.header.read(size)
        return first + self.batch.read(size - len(first) if size >= 0 else size)


def encode(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


def decode(raw: bytes) -> dict[str, Any]:
    try:
        value = json.loads(raw)
    except (ValueError, RecursionError):
        raise IntegrityError("Malformed cloud recovery data") from None
    if not isinstance(value, dict):
        raise IntegrityError("Expected a recovery record")
    return value


def checked_hex(value: object, size: int = 64) -> str:
    if not isinstance(value, str) or not re.fullmatch(f"[0-9a-f]{{{size}}}", value):
        raise IntegrityError("Invalid cloud recovery identifier")
    return value


class CloudTree:
    def __init__(self, op: opendal.Operator, root: str, space: str, pool: TransferPool):
        self.pool = pool
        self.op = op
        self.root = root
        self.space = space
        self.cipher: ArchiveCipher | None = None
        self.work_dir: Path | None = None

    def key(self, kind: str, name: str) -> str:
        if kind == "history":
            checked_hex(name, 32)
        elif kind in ("files", "folders"):
            logical(name)
        else:
            raise IntegrityError("Unknown recovery entry kind")
        if self.cipher is not None:
            return ROOT + "sealed/" + self.cipher.name(kind, name)
        key = f"{ROOT}{kind}/{name}.json"
        if len(f"{self.root}/{key}".encode()) > 1024:
            key = f"{ROOT}long/{kind}/{hashlib.sha256(name.encode()).hexdigest()}.json"
        return key

    @staticmethod
    def index_key(key: str) -> str:
        return INDEXES + checked_hex(key, 32)

    @property
    def state(self) -> str:
        return PROTECTED_STATE if self.cipher else STATE

    @property
    def max_stored_record(self) -> int:
        return MAX_RECORD + (NONCE + TAG if self.cipher else 0)

    def read(self, key: str) -> bytes:
        try:
            size = self.op.stat(key).content_length
            overhead = NONCE + TAG if self.cipher else 0
            if not overhead < size <= self.max_stored_record:
                raise IntegrityError("Invalid recovery record length")
            raw = self.op.read(key, size=size)
            return self.cipher.open(key, raw) if self.cipher else raw
        except opendal.exceptions.NotFound:
            raise IntegrityError("Missing recovery reference") from None

    def write_record(self, key: str, raw: bytes, **conditions: Any) -> None:
        if self.cipher:
            self.op.write(key, self.cipher.seal(key, raw), **conditions)
        else:
            self.op.write(key, raw, content_type="application/json", **conditions)

    @staticmethod
    def _required_prefix(prefix: str) -> str:
        return "_mcs/required/v1/" + hashlib.sha256(prefix.encode()).hexdigest() + "/"

    def _marker(self, key: str) -> str:
        folder, _, name = key.rpartition("/")
        return self._required_prefix(folder + "/") + name + ".ref"

    def operation_required(self, key: str) -> bool:
        return self.op.exists(self._marker(key))

    def publish_operation(self, key: str, raw: bytes, **conditions: Any) -> None:
        # Legacy scopes have no inventory. Record presence separately so a
        # lost object is distinguishable from a scope that was never enabled.
        self.write_record(key, raw, **conditions)
        self.write_record(self._marker(key), b"1")

    def delete_operation(self, key: str) -> None:
        self.op.delete(key)
        self.op.delete(self._marker(key))

    def required_ids(self, prefix: str) -> Iterator[str]:
        root = self._required_prefix(prefix)
        for entry in self.op.list(root, recursive=True):
            if not entry.path.endswith("/"):
                if not entry.path.endswith(".ref"):
                    raise IntegrityError("Invalid operation inventory")
                yield checked_hex(entry.path.removeprefix(root)[:-4], 32)

    def stored_stream_size(self, size: int) -> int:
        return self.cipher.stream_size(size) if self.cipher else size

    @contextmanager
    def open_stream(self, key: str, *, size: int | None = None) -> Iterator[Reader]:
        if not self.cipher:
            with self.op.open(key, "rb") as source:
                yield source
            return
        stored_size = self.op.stat(key).content_length
        if size is not None and stored_size != self.stored_stream_size(size):
            raise IntegrityError("Unexpected encrypted metadata length")
        with (
            self.op.open(key, "rb") as source,
            tempfile.SpooledTemporaryFile(
                max_size=1024**2, dir=str(self.work_dir) if self.work_dir else None
            ) as spool,
        ):
            for chunk in self.cipher.open_stream(key, source, stored_size):
                control.get().check()
                spool.write(chunk)
            spool.seek(0)
            yield spool

    def write_stream(self, key: str, source: Reader, size: int) -> None:
        if self.cipher:
            chunks = self.cipher.seal_stream(key, source, size)
        else:
            chunks = iter(lambda: source.read(1024**2), b"")
        # OpenDAL's context manager closes and publishes the file even when
        # the body raises. Only close after producing the complete journal.
        target = self.op.open(key, "wb", chunk=8 * 1024**2)
        for chunk in chunks:
            control.get().check()
            if target.write(chunk) != len(chunk):
                raise IntegrityError("Short cloud metadata write")
        control.get().check()
        target.close()

    def iter_keys(self) -> Iterator[str]:
        return (
            entry.path
            for entry in self.op.list(ROOT, recursive=True)
            if entry.path != self.state
            and not entry.path.startswith(INDEXES)
            and not entry.path.endswith("/")
        )

    def records(self) -> Iterator[tuple[str, bytes]]:
        def read(key: str) -> tuple[tuple[str, bytes], int]:
            raw = self.read(key)
            return (key, raw), len(raw)

        yield from self.pool.map(self.iter_keys(), read, ordered=False)

    def _header(self, checksum: str, journal: str | None = None) -> bytes:
        return encode(dict(format=1, space=self.space, checksum=checksum, journal=journal)) + b"\n"

    def current(self, *, repair: bool = True) -> str | None:
        try:
            self.op.stat(self.state)
        except opendal.exceptions.NotFound:
            return None
        with self.open_stream(self.state) as src:
            line, separator, remainder = read_up_to(src, 1024).partition(b"\n")
            header = line + separator
            data = decode(header)
            checksum = checked_hex(data.get("checksum"))
            journal = data.get("journal")
            if header != self._header(checksum, journal):
                raise IntegrityError("Unexpected cloud recovery format or namespace")
            if journal is None:
                return checksum
            if not repair:
                raise IntegrityError("A pending cloud update requires recovery")
            checked_hex(journal)
            with tempfile.TemporaryFile(dir=self.work_dir) as batch:
                batch.write(remainder)
                while chunk := src.read(1024 * 1024):
                    batch.write(chunk)
                if self._digest(batch) != journal:
                    raise IntegrityError("Corrupt cloud recovery journal")
                self._apply(batch, checksum)
        return checksum

    @staticmethod
    def _digest(batch: BinaryIO) -> str:
        batch.seek(0)
        digest = hashlib.sha256()
        while chunk := batch.read(1024 * 1024):
            digest.update(chunk)
        return digest.hexdigest()

    def publish(self, batch: BinaryIO, checksum: str) -> None:
        # Publish one atomic, replayable object before replacing any individual
        # records. Keep RAM bounded even on initial import or a large tree move.
        size = batch.tell()
        if size:
            header = self._header(checksum, self._digest(batch))
            batch.seek(0)
            if not self.cipher and size < 4 * 1024 * 1024:
                self.op.write(self.state, header + batch.read())
            else:
                self.write_stream(self.state, _Journal(header, batch), len(header) + size)
        self._apply(batch, checksum)

    def _apply(self, batch: BinaryIO, checksum: str) -> None:
        batch.seek(0)

        def apply(line: bytes) -> tuple[None, int]:
            if len(line) > MAX_RECORD:
                raise IntegrityError("Oversized recovery journal entry")
            change = decode(line)
            key = self.key(change["kind"], change["name"])
            if change["record"] is None:
                self.op.delete(key)
                if self.op.exists(key):
                    raise IntegrityError("Recovery reference deletion was not confirmed")
            else:
                raw = encode(change["record"])
                self.write_record(key, raw)
                if self.read(key) != raw:
                    raise IntegrityError("Recovery reference publication was not confirmed")
            return None, len(line)

        for _ in self.pool.map(
            iter(lambda: batch.readline(MAX_RECORD + 1), b""), apply, ordered=False
        ):
            pass
        header = self._header(checksum)
        if self.cipher:
            self.write_stream(self.state, io.BytesIO(header), len(header))
        else:
            self.op.write(STATE, header)
        if self.current(repair=False) != checksum:
            raise IntegrityError("Recovery state publication was not confirmed")
