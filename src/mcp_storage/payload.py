"""Stage bounded streams, then encode and verify immutable objects."""

import errno
import hashlib
import io
import lzma
import os
import tempfile
from bisect import bisect_right
from collections.abc import Callable, Generator, Iterator
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from typing import IO, cast

import opendal
import sqlalchemy as sa
import zstandard as zstd

from .adaptive import Deferred, InFlight, TransferPool, control, ranges, sent
from .adaptive import read_range as fetch_range
from .catalog import Record
from .encryption import (
    FRAME_LENGTH,
    FRAME_OVERHEAD,
    TAG,
    EncryptionPolicy,
    KeyUnavailable,
    PayloadCipher,
    SeekReader,
    context,
    open_key,
    read_up_to,
)
from .model import S3, Codec, Compression, IntegrityError, Invalid, StorageError
from .schema import blocks
from .staging import Reader as Reader
from .staging import write

BLOCK = 1024 * 1024
MAX_RANGE = 8 * BLOCK
INLINE_LIMIT = BLOCK // 4


def consume(source: Reader) -> Iterator[bytes]:
    while chunk := source.read(BLOCK):
        control.get().check()
        yield chunk


@dataclass(frozen=True)
class Block:
    offset: int
    length: int
    digest: str


@contextmanager
def encode(
    raw: IO[bytes], size: int, policy: Compression, root: Path, *, output: Path | None = None
) -> Iterator[tuple[IO[bytes], Codec, int, list[Block]]]:
    """Independently decodable frames. The catalog authenticates the exact stored frame."""
    automatic = policy == Compression.AUTO
    if automatic:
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
        with ExitStack() as scratch:
            index = []
            try:
                encoded = (
                    scratch.enter_context(output.open("x+b"))
                    if output
                    else scratch.enter_context(tempfile.TemporaryFile(dir=root))
                )
                for chunk in consume(raw):
                    frame = (
                        lzma.compress(chunk, preset=6) if codec == Codec.XZ else z.compress(chunk)
                    )
                    index.append(
                        Block(encoded.tell(), len(frame), hashlib.sha256(frame).hexdigest())
                    )
                    write(encoded, frame, root)
            except Deferred:
                if not automatic:
                    raise
            except OSError as exc:
                if exc.errno not in (errno.ENOSPC, errno.EDQUOT):
                    raise
                if not automatic:
                    raise Deferred(1, "Insufficient transfer scratch space") from exc
            else:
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


def encrypted_index(index: list[Block]) -> list[Block]:
    return [
        Block(b.offset + position * FRAME_OVERHEAD, b.length + FRAME_OVERHEAD, b.digest)
        for position, b in enumerate(index)
    ]


class EncryptedReader(io.RawIOBase):
    # A seekable view over the immutable encoding. Multipart retries regenerate
    # identical ciphertext and keep at most one frame alongside the read buffer.
    def __init__(
        self,
        source: IO[bytes],
        index: list[Block],
        cipher: PayloadCipher,
        size: int,
        source_lock: "Lock | None" = None,
    ):
        super().__init__()
        self.source = source
        self.source_lock = source_lock if source_lock is not None else Lock()
        self.index = index
        self.cipher = cipher
        self.size = size
        self.position = 0
        self.last = -1
        self.cached = b""

    def fork(self) -> "EncryptedReader":
        return EncryptedReader(self.source, self.index, self.cipher, self.size, self.source_lock)

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self.position

    def seek(self, offset: int, whence: int = 0) -> int:
        pos = (0, self.position, self.size)[whence] + offset
        if not 0 <= pos <= self.size:
            raise ValueError("Invalid encrypted offset")
        self.position = pos
        return pos

    def read(self, size: int = -1) -> bytes:
        end = self.size if size < 0 else min(self.position + size, self.size)
        if self.position >= end:
            return b""
        starts = _EncryptedOffsets(self.index)
        position = bisect_right(starts, self.position) - 1
        result = bytearray()
        while self.position < end:
            control.get().check()
            start = starts[position]
            block = self.index[position]
            if self.last != position:
                with self.source_lock:
                    self.source.seek(block.offset)
                    raw = self.source.read(block.length)
                if len(raw) != block.length or hashlib.sha256(raw).hexdigest() != block.digest:
                    raise IntegrityError("Prepared frame changed before encryption")
                self.cached = self.cipher.seal(position, raw)
                self.last = position
            offset = self.position - start
            take = min(end - self.position, len(self.cached) - offset)
            result.extend(self.cached[offset : offset + take])
            self.position += take
            position += 1
        return bytes(result)


class _RangeReader:
    def __init__(self, chunks: Iterator[bytes]):
        self.chunks = chunks
        self.pending = memoryview(b"")

    def read(self, size: int) -> bytes:
        if not self.pending:
            self.pending = memoryview(next(self.chunks, b""))
        part = self.pending[:size].tobytes()
        self.pending = self.pending[size:]
        return part


class _EncryptedOffsets:
    def __init__(self, blocks: list[Block]):
        self.blocks = blocks

    def __len__(self) -> int:
        return len(self.blocks)

    def __getitem__(self, position: int) -> int:
        return self.blocks[position].offset + position * FRAME_OVERHEAD


def store_index(
    c: sa.Connection, space: str, key: str, index: list[Block], *, position: int = 0
) -> None:
    for start in range(0, len(index), 256):
        c.execute(
            blocks.insert(),
            [
                dict(
                    space=space,
                    key=key,
                    position=position + i,
                    offset=entry.offset,
                    length=entry.length,
                    hash=entry.digest,
                )
                for i, entry in enumerate(index[start : start + 256], start)
            ],
        )


@contextmanager
def _decoded(source: opendal.file.File | IO[bytes], codec: Codec) -> Iterator[Reader]:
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
    def __init__(self, root: Path, space: str, s3: S3 | None, pool: TransferPool | None = None):
        self.pool = pool or TransferPool()
        self._checking: InFlight[None] = InFlight()
        self._reads: InFlight[bytes] = InFlight()
        self.cloud = s3 is not None
        self.space = space
        self.encryption: EncryptionPolicy | None = None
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

    def payload_cipher(self, rec: Record) -> PayloadCipher:
        if self.encryption is None or rec.encryption is None:
            raise KeyUnavailable("Encrypted object requires its key envelope")
        key = open_key(
            self.encryption, rec.encryption, context("payload envelope", self.space, rec.key)
        )
        return PayloadCipher(key, self.space, rec.key, rec.info.codec, rec.info.size)

    def encrypted_reader(
        self, rec: Record, source: IO[bytes], index: list[Block]
    ) -> EncryptedReader:
        return EncryptedReader(source, index, self.payload_cipher(rec), rec.info.stored_size)

    def _put(self, rec: Record, source: Callable[[], Iterator[bytes]]) -> None:
        if self.encryption is not None and rec.encryption is None:
            raise IntegrityError("Unprotected data cannot enter an encrypted namespace")

        def put() -> tuple[None, int]:
            written = 0
            with self.op.open(rec.key, "wb", chunk=8 * BLOCK) as dest:
                for chunk in source():
                    control.get().check()
                    if dest.write(chunk) != len(chunk):
                        raise IntegrityError("Short object write")
                    written += len(chunk)
                    sent(len(chunk), partial=written < rec.info.stored_size)
            return None, rec.info.stored_size

        if self.cloud:
            self.pool.request(put, size=min(8 * BLOCK, rec.info.stored_size))
        else:
            put()

    def upload(self, rec: Record, source: SeekReader) -> None:
        def chunks() -> Iterator[bytes]:
            source.seek(0)
            yield from consume(source)

        self._put(rec, chunks)
        for _ in self.stream(rec):
            pass

    def assemble(self, rec: Record, source: Callable[[], Iterator[bytes]]) -> list[Block]:
        if rec.encryption is not None:
            cipher = self.payload_cipher(rec)

            def seal() -> Iterator[bytes]:
                pending = bytearray()
                position = 0
                for chunk in source():
                    pending.extend(chunk)
                    while len(pending) >= BLOCK:
                        yield cipher.seal(position, bytes(pending[:BLOCK]))
                        del pending[:BLOCK]
                        position += 1
                if pending:
                    yield cipher.seal(position, bytes(pending))

            self._put(rec, seal)
        else:
            self._put(rec, source)
        return list(self.verified_blocks(rec))

    def import_encoded(self, rec: Record, source: Reader, root: Path) -> None:
        if self._directory is None:
            raise Invalid("Recovery destination must be offline")
        path = self._directory / rec.key
        with path.open("xb") as out:
            try:
                total = 0
                for chunk in consume(source):
                    total += len(chunk)
                    if total > rec.info.stored_size:
                        raise IntegrityError("Oversized recovery payload")
                    write(out, chunk, root)
                out.flush()
                os.fsync(out.fileno())
            except BaseException:
                path.unlink(missing_ok=True)
                raise

    def open_local(self, rec: Record) -> IO[bytes]:
        if self._directory is None:
            raise Invalid("Expected an immutable local object")
        return (self._directory / rec.key).open("rb")

    def link_raw(self, rec: Record, target: Path) -> bool:
        """Link an immutable local original on the same filesystem and verify its bytes."""
        if self._directory is None or rec.info.codec != Codec.RAW or rec.encryption is not None:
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

    @staticmethod
    def _decode_frame(frame: bytes, codec: Codec, size: int) -> bytes:
        try:
            if codec == Codec.XZ:
                frame = lzma.decompress(frame, memlimit=128 * BLOCK)
            elif codec == Codec.ZSTD:
                frame = zstd.ZstdDecompressor().decompress(frame, max_output_size=BLOCK)
        except (zstd.ZstdError, lzma.LZMAError, EOFError):
            raise IntegrityError("Invalid compressed frame") from None
        if len(frame) != size:
            raise IntegrityError("Invalid decoded block")
        return frame

    def _encrypted_frames(self, rec: Record) -> Iterator[tuple[Block, bytes]]:
        cipher = self.payload_cipher(rec)
        offset = 0
        with ExitStack() as cleanup:
            src: Reader
            if self.cloud and self.pool.use_ranges(rec.info.stored_size):
                chunks = cleanup.enter_context(
                    closing(
                        ranges(self.op, rec.key, rec.info.stored_size, self.pool, reads=self._reads)
                    )
                )
                src = _RangeReader(chunks)
            else:
                src = cleanup.enter_context(self.op.open(rec.key, "rb"))
            for position, start in enumerate(range(0, rec.info.size, BLOCK)):
                control.get().check()
                prefix = read_up_to(src, FRAME_LENGTH.size)
                if len(prefix) != FRAME_LENGTH.size:
                    raise IntegrityError("Truncated encrypted frame")
                length = FRAME_LENGTH.unpack(prefix)[0]
                if (
                    not TAG < length <= 2 * BLOCK + TAG
                    or offset + len(prefix) + length > rec.info.stored_size
                ):
                    raise IntegrityError("Invalid encrypted frame bounds")
                body = read_up_to(src, length)
                if len(body) != length:
                    raise IntegrityError("Truncated encrypted frame")
                decrypted = cipher.open(position, prefix + body)
                total = len(prefix) + length
                yield (
                    Block(offset, total, hashlib.sha256(decrypted).hexdigest()),
                    self._decode_frame(
                        decrypted, rec.info.codec, min(BLOCK, rec.info.size - start)
                    ),
                )
                offset += total
            if offset != rec.info.stored_size or src.read(1):
                raise IntegrityError("Unexpected encrypted payload length")

    def _chunks(self, rec: Record) -> Iterator[bytes]:
        if self.encryption is not None and rec.encryption is None:
            raise IntegrityError("Missing encryption envelope for protected payload")
        if rec.encryption is not None:
            for _, chunk in self._encrypted_frames(rec):
                yield chunk
            return
        if (
            self.cloud
            and rec.info.codec == Codec.RAW
            and self.pool.use_ranges(rec.info.stored_size)
        ):
            for data in ranges(
                self.op, rec.key, rec.info.stored_size, self.pool, reads=self._reads
            ):
                for start in range(0, len(data), BLOCK):
                    yield data[start : start + BLOCK]
            return
        if self.cloud and rec.info.stored_size <= 10 * BLOCK:
            import io

            def fetch() -> tuple[bytes, int]:
                data = (
                    fetch_range(self.op, rec.key, 0, rec.info.stored_size)
                    if rec.info.stored_size
                    else b""
                )
                if len(data) != rec.info.stored_size:
                    raise IntegrityError("Truncated object")
                return data, len(data)

            data = self._reads.run(
                ("full", rec.key, rec.info.stored_size),
                lambda: self.pool.request(fetch, size=rec.info.stored_size),
            )
            with _decoded(io.BytesIO(data), rec.info.codec) as decoded:
                yield from consume(decoded)
            return
        with self.op.open(rec.key, "rb") as src, _decoded(src, rec.info.codec) as decoded:
            yield from consume(decoded)

    def stream(self, rec: Record) -> Generator[bytes]:
        if self.op.stat(rec.key).content_length != rec.info.stored_size:
            raise IntegrityError("Stored size differs from catalog")
        digest = hashlib.sha256()
        length = 0
        try:
            for chunk in self._chunks(rec):
                length += len(chunk)
                if length > rec.info.size:
                    raise IntegrityError("Object exceeds the recorded size")
                digest.update(chunk)
                yield chunk
        except (zstd.ZstdError, lzma.LZMAError, EOFError):
            raise IntegrityError("Invalid compressed object") from None
        if length != rec.info.size or digest.hexdigest() != rec.info.sha256:
            raise IntegrityError("Content hash mismatch")
        self.pool.verified(length)

    def verify(self, rec: Record) -> None:
        def check() -> None:
            try:
                for _ in self.stream(rec):
                    pass
            except opendal.exceptions.NotFound:
                raise IntegrityError("Missing recovery payload") from None

        f = rec.info
        self._checking.run((rec.key, f.sha256, f.size, f.stored_size, f.codec), check)

    def verified_blocks(self, rec: Record) -> Iterator[Block]:
        """Rebuild indexes transactionally from the actual stored frames."""
        f = rec.info
        if rec.encryption is not None:
            if self.op.stat(rec.key).content_length != f.stored_size:
                raise IntegrityError("Stored size differs from catalog")
            digest = hashlib.sha256()
            for block, plaintext in self._encrypted_frames(rec):
                digest.update(plaintext)
                yield block
            if digest.hexdigest() != f.sha256:
                raise IntegrityError("Content hash mismatch")
            return
        if f.codec == Codec.RAW:
            buffer = bytearray()
            offset = 0
            for chunk in self.stream(rec):
                buffer.extend(chunk)
                while len(buffer) >= BLOCK:
                    yield Block(offset, BLOCK, hashlib.sha256(buffer[:BLOCK]).hexdigest())
                    del buffer[:BLOCK]
                    offset += BLOCK
            if buffer:
                yield Block(offset, len(buffer), hashlib.sha256(buffer).hexdigest())
            return

        if self.op.stat(rec.key).content_length != f.stored_size:
            raise IntegrityError("Stored size differs from catalog")
        digest = hashlib.sha256()
        offset = 0
        decoded = 0
        indexed = True
        try:
            with self.op.open(rec.key, "rb") as src:
                pending = b""
                while offset < f.stored_size:
                    expected = min(BLOCK, f.size - decoded)
                    # A v1 object may be a single stream without restart points.
                    # Never synthesize offsets for a non-indexable representation.
                    if expected <= 0:
                        raise IntegrityError("Unexpected trailing frame")
                    while len(pending) < 18 and offset + len(pending) < f.stored_size:
                        data = src.read(65536)
                        if not data:
                            raise IntegrityError("Truncated frame header")
                        pending += data
                    if f.codec == Codec.ZSTD and zstd.frame_content_size(pending) != expected:
                        indexed = False
                        break
                    decoder = (
                        lzma.LZMADecompressor(memlimit=128 * BLOCK)
                        if f.codec == Codec.XZ
                        else zstd.ZstdDecompressor(max_window_size=8 * BLOCK).decompressobj()
                    )
                    frame = hashlib.sha256()
                    start = offset
                    produced = 0
                    while not decoder.eof:
                        if not pending:
                            pending = src.read(65536)
                            if not pending:
                                raise IntegrityError("Truncated compressed frame")
                        chunk = (
                            decoder.decompress(pending, max_length=expected - produced + 1)
                            if isinstance(decoder, lzma.LZMADecompressor)
                            else decoder.decompress(pending)
                        )
                        produced += len(chunk)
                        digest.update(chunk)
                        consumed = len(pending) - len(decoder.unused_data)
                        frame.update(pending[:consumed])
                        offset += consumed
                        pending = decoder.unused_data
                        if produced > expected or offset - start > 2 * BLOCK:
                            indexed = False
                            break
                    if not indexed or produced != expected:
                        indexed = False
                        break
                    decoded += produced
                    yield Block(start, offset - start, frame.hexdigest())
        except (zstd.ZstdError, lzma.LZMAError, EOFError):
            raise IntegrityError("Invalid compressed frame") from None
        if not indexed:
            if decoded:
                raise IntegrityError("Inconsistent compressed frame boundaries")
            for _ in self.stream(rec):
                pass
            return
        if decoded != f.size or digest.hexdigest() != f.sha256:
            raise IntegrityError("Content hash mismatch")

    def part(
        self,
        rec: Record,
        offset: int,
        length: int,
        engine: sa.Engine,
        space: str,
        *,
        admitted: bool = False,
        cipher: PayloadCipher | None = None,
    ) -> bytes:
        if self.encryption is not None and rec.encryption is None:
            raise IntegrityError("Missing encryption envelope for protected payload")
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
            if admitted:
                raise IntegrityError("Lost block index during download")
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
            overhead = FRAME_OVERHEAD if rec.encryption is not None else 0
            if (
                stop - start > (2 * BLOCK + overhead) * len(rows)
                or start < 0
                or stop > rec.info.stored_size
            ):
                raise IntegrityError("Invalid block bounds")

            def read_range() -> tuple[bytes, int]:
                raw = fetch_range(self.op, rec.key, start, stop - start)
                if len(raw) != stop - start:
                    raise IntegrityError("Incomplete object range")
                return raw, len(raw)

            # Join after admission for worker reads to avoid waiting on a
            # leader that still needs a permit occupied by its followers.
            def shared() -> tuple[bytes, int]:
                return self._reads.run(
                    (rec.key, start, stop - start), lambda: read_range()[0]
                ), stop - start

            data = (
                self._reads.run(
                    ("range", rec.key, start, stop),
                    lambda: self.pool.request(shared, size=stop - start),
                )
                if self.cloud and not admitted
                else shared()[0]
            )
            if rec.encryption is not None and cipher is None:
                cipher = self.payload_cipher(rec)
            for row in rows:
                frame = data[row.offset - start : row.offset - start + row.length]
                if cipher is not None:
                    frame = cipher.open(row.position, frame)
                if hashlib.sha256(frame).hexdigest() != row.hash:
                    raise IntegrityError("Corrupt object range")
                out.extend(
                    self._decode_frame(
                        frame, rec.info.codec, min(BLOCK, rec.info.size - row.position * BLOCK)
                    )
                )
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
