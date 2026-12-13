"""Stage bounded streams, then encode and verify immutable objects."""

import errno
import hashlib
import lzma
import os
import tempfile
from collections.abc import Generator, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Protocol, cast

import opendal
import sqlalchemy as sa
import zstandard as zstd

from .catalog import Record
from .model import S3, Codec, Compression, IntegrityError, Invalid, StorageError
from .schema import blocks

BLOCK = 1024 * 1024
MAX_RANGE = 8 * BLOCK


class Reader(Protocol):
    def read(self, size: int, /) -> bytes: ...


def consume(source: Reader) -> Iterator[bytes]:
    while chunk := source.read(BLOCK):
        yield chunk


def stage(source: Reader, target: IO[bytes]) -> tuple[str, int]:
    sha = hashlib.sha256()
    for chunk in consume(source):
        sha.update(chunk)
        target.write(chunk)
    target.seek(0, os.SEEK_END)
    size = target.tell()
    target.seek(0)
    return sha.hexdigest(), size


@dataclass(frozen=True)
class Block:
    offset: int
    length: int
    digest: str


@contextmanager
def encode(
    raw: IO[bytes], size: int, policy: Compression, root: Path
) -> Iterator[tuple[IO[bytes], Codec, int, list[Block]]]:
    """Independently decodable frames. The catalog authenticates the exact stored frame."""
    if policy == Compression.AUTO:
        sample = raw.read(65536)
        raw.seek(0)
        policy = (
            Compression.FAST
            if len(zstd.ZstdCompressor(level=1).compress(sample)) < len(sample) * 0.95
            else Compression.NONE
        )
    if policy != Compression.NONE and size:
        codec = Codec.XZ if policy == Compression.ARCHIVE else Codec.ZSTD
        z = zstd.ZstdCompressor(level=3, write_checksum=True)
        with tempfile.TemporaryFile(dir=root) as encoded:
            index = []
            for chunk in consume(raw):
                frame = lzma.compress(chunk, preset=6) if codec == Codec.XZ else z.compress(chunk)
                index.append(Block(encoded.tell(), len(frame), hashlib.sha256(frame).hexdigest()))
                encoded.write(frame)
            length = encoded.tell()
            if length < size:
                encoded.seek(0)
                yield encoded, codec, length, index
                return
            raw.seek(0)
    index = [
        Block(i * BLOCK, len(chunk), hashlib.sha256(chunk).hexdigest())
        for i, chunk in enumerate(consume(raw))
    ]
    raw.seek(0)
    yield raw, Codec.RAW, size, index


def store_index(c: sa.Connection, space: str, key: str, index: list[Block]) -> None:
    for start in range(0, len(index), 256):
        c.execute(
            blocks.insert(),
            [
                dict(
                    space=space,
                    key=key,
                    position=i,
                    offset=entry.offset,
                    length=entry.length,
                    hash=entry.digest,
                )
                for i, entry in enumerate(index[start : start + 256], start)
            ],
        )


@contextmanager
def _decoded(source: opendal.file.File, codec: Codec) -> Iterator[Reader]:
    if codec == Codec.XZ:
        with lzma.LZMAFile(cast(IO[bytes], source), "rb") as xz:
            yield xz
    elif codec == Codec.ZSTD:
        with zstd.ZstdDecompressor(max_window_size=8 * BLOCK).stream_reader(
            source, closefd=False, read_across_frames=True
        ) as z:
            yield z
    else:
        yield source


class Objects:
    def __init__(self, root: Path, space: str, s3: S3 | None):
        self.cloud = s3 is not None
        self._directory: Path | None = None
        if s3 is None:
            base = root / "objects" / space
            base.mkdir(parents=True, exist_ok=True, mode=0o700)
            self._directory = base
            self.identity = "fs:" + str(base.resolve())
            self.op = opendal.Operator("fs", root=str(base))
        else:
            base_key = s3._object_root(space)
            self.identity = f"s3:{s3.endpoint.rstrip('/')}/{s3.bucket}/{base_key}"
            self.op = opendal.Operator(
                "s3",
                root=base_key,
                bucket=s3.bucket,
                region=s3.region,
                endpoint=s3.endpoint,
                access_key_id=s3.key_id,
                secret_access_key=s3.application_key,
                disable_config_load="true",
                disable_ec2_metadata="true",
            )

    def upload(self, rec: Record, source: IO[bytes]) -> None:
        with self.op.open(rec.key, "wb", chunk=8 * BLOCK) as dest:
            for chunk in consume(source):
                if dest.write(chunk) != len(chunk):
                    raise IntegrityError("Short object write")
        # Verify the durable representation, including decompression, before making it visible.
        for _ in self.stream(rec):
            pass

    def link_raw(self, rec: Record, target: Path) -> bool:
        """Link an immutable local original on the same filesystem and verify its bytes."""
        if self._directory is None or rec.info.codec != Codec.RAW:
            return False
        try:
            os.link(self._directory / rec.key, target, follow_symlinks=False)
        except OSError as exc:
            if exc.errno not in (errno.EXDEV, errno.EPERM, errno.EOPNOTSUPP):
                raise
            return False
        if target.is_symlink():
            raise IntegrityError("Invalid local backup object")
        with target.open("rb") as stream:
            if (
                target.stat().st_size != rec.info.size
                or hashlib.file_digest(stream, "sha256").hexdigest() != rec.info.sha256
            ):
                raise IntegrityError("Local backup object hash mismatch")
        return True

    def stream(self, rec: Record) -> Generator[bytes]:
        if self.op.stat(rec.key).content_length != rec.info.stored_size:
            raise IntegrityError("Stored size differs from catalog")
        digest = hashlib.sha256()
        length = 0
        try:
            with self.op.open(rec.key, "rb") as src, _decoded(src, rec.info.codec) as decoded:
                for chunk in consume(decoded):
                    length += len(chunk)
                    if length > rec.info.size:
                        raise IntegrityError("Object exceeds the recorded size")
                    digest.update(chunk)
                    yield chunk
        except (zstd.ZstdError, lzma.LZMAError, EOFError):
            raise IntegrityError("Invalid compressed object") from None
        if length != rec.info.size or digest.hexdigest() != rec.info.sha256:
            raise IntegrityError("Content hash mismatch")

    def part(self, rec: Record, offset: int, length: int, engine: sa.Engine, space: str) -> bytes:
        first, last = offset // BLOCK, (offset + length - 1) // BLOCK
        with engine.connect() as c:
            rows = c.execute(
                sa.select(blocks)
                .where(
                    blocks.c.key == rec.key,
                    blocks.c.space == space,
                    blocks.c.position.between(first, last),
                )
                .order_by(blocks.c.position)
            ).all()
        out = bytearray()
        if not rows:
            # v1 objects have no trusted block index. Consume the full verified stream.
            start = first * BLOCK
            pos = 0
            for chunk in self.stream(rec):
                if pos < offset + length and pos + len(chunk) > start:
                    out.extend(chunk[max(0, start - pos) : offset + length - pos])
                pos += len(chunk)
        else:
            if len(rows) != last - first + 1:
                raise IntegrityError("Incomplete block index")
            start = rows[0].offset
            stop = rows[-1].offset + rows[-1].length
            if stop - start > 2 * BLOCK * len(rows) or start < 0 or stop > rec.info.stored_size:
                raise IntegrityError("Invalid block bounds")
            data = self.op.read(rec.key, offset=start, size=stop - start)
            for row in rows:
                frame = data[row.offset - start : row.offset - start + row.length]
                if hashlib.sha256(frame).hexdigest() != row.hash:
                    raise IntegrityError("Corrupt object range")
                if rec.info.codec == Codec.XZ:
                    frame = lzma.decompress(frame, memlimit=128 * BLOCK)
                elif rec.info.codec == Codec.ZSTD:
                    frame = zstd.ZstdDecompressor().decompress(frame, max_output_size=BLOCK)
                if len(frame) != min(BLOCK, rec.info.size - row.position * BLOCK):
                    raise IntegrityError("Invalid decoded block")
                out.extend(frame)
        part = bytes(out[offset % BLOCK : offset % BLOCK + length])
        if len(part) != length:
            raise IntegrityError("Short verified range")
        return part

    def signed_url(self, rec: Record, seconds: int) -> str:
        if not self.cloud or rec.info.codec != Codec.RAW:
            raise Invalid("Only original, uncompressed cloud objects support direct URLs")
        if not 1 <= seconds <= 3600:
            raise Invalid("Signed URLs expire in 1–3600 seconds")
        req = self.op.presign_read(rec.key, seconds)
        if req.headers:
            raise StorageError("Provider requires extra signed headers")
        return req.url

    def remove(self, key: str) -> None:
        if not self.cloud:
            self.op.delete(key)
            return
        # Only random, immutable SDK keys reach this path. Remove explicit versions,
        # including retries of staged uploads, without creating a B2 delete marker.
        for _ in range(64):
            try:
                version = self.op.stat(key).version
            except opendal.exceptions.NotFound:
                return
            self.op.delete(key, version=version)
            if version is None:
                return
        raise StorageError("More object versions remain, retry cleanup")
