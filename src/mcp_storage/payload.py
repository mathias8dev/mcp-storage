"""Stage bounded streams, then encode and verify immutable objects."""

import hashlib
import lzma
import os
import tempfile
from collections.abc import Generator, Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from typing import IO, Protocol, cast

import opendal
import zstandard as zstd

from .catalog import Record
from .model import S3, Codec, Compression, IntegrityError, Invalid, StorageError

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


@contextmanager
def encode(
    raw: IO[bytes], size: int, policy: Compression, root: Path
) -> Iterator[tuple[IO[bytes], Codec, int]]:
    if policy == Compression.AUTO:
        sample = raw.read(65536)
        raw.seek(0)
        policy = (
            Compression.FAST
            if len(zstd.ZstdCompressor(level=1).compress(sample)) < len(sample) * 0.95
            else Compression.NONE
        )
    if policy == Compression.NONE or not size:
        yield raw, Codec.RAW, size
        return
    with tempfile.TemporaryFile(dir=root) as encoded:
        if policy == Compression.ARCHIVE:
            codec = Codec.XZ
            with lzma.LZMAFile(encoded, mode="wb", format=lzma.FORMAT_XZ, preset=6) as xz:
                for chunk in consume(raw):
                    xz.write(chunk)
        else:
            codec = Codec.ZSTD
            zstd.ZstdCompressor(level=3, write_checksum=True).copy_stream(raw, encoded)
        length = encoded.tell()
        if length >= size:
            raw.seek(0)
            yield raw, Codec.RAW, size
        else:
            encoded.seek(0)
            yield encoded, codec, length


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
        if s3 is None:
            base = root / "objects" / space
            base.mkdir(parents=True, exist_ok=True, mode=0o700)
            self.identity = "fs:" + str(base.resolve())
            self.op = opendal.Operator("fs", root=str(base))
        else:
            self.identity = f"s3:{s3.endpoint.rstrip('/')}/{s3.bucket}/{space}"
            self.op = opendal.Operator(
                "s3",
                root=space,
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

    def part(self, rec: Record, offset: int, length: int) -> bytes:
        if rec.info.codec == Codec.RAW:
            data = self.op.read(rec.key, offset=offset, size=length)
            if len(data) != length:
                raise IntegrityError("Short range read")
            return data
        out = bytearray()
        with closing(self.stream(rec)) as stream:
            for chunk in stream:
                if offset < len(chunk):
                    out.extend(chunk[offset : offset + length - len(out)])
                    if len(out) == length:
                        break
                offset = max(0, offset - len(chunk))
        if len(out) != length:
            raise IntegrityError("Short decoded range")
        return bytes(out)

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
        self.op.delete(key)
