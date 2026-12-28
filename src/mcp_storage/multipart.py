"""Native S3 multipart sessions. Persist the layout and reuse acknowledged parts."""

import hashlib
import time
from collections.abc import Iterator
from contextlib import AbstractContextManager, closing, contextmanager, nullcontext, suppress
from dataclasses import replace
from threading import Lock
from typing import IO, TYPE_CHECKING, Any
from uuid import uuid4

import sqlalchemy as sa

from .adaptive import Deferred, control, retry_after, sent
from .catalog import Record, garbage
from .encryption import SeekReader
from .model import S3, Codec, Conflict, IntegrityError, Missing, StorageError
from .payload import BLOCK, Block, EncryptedReader
from .range_source import RangeCursor
from .schema import blocks, multipart

if TYPE_CHECKING:
    from .storage import Storage


@contextmanager
def client_for(config: S3) -> Iterator[Any]:
    from botocore.config import Config  # type: ignore[import-untyped]
    from botocore.exceptions import ConnectionError as NetworkError  # type: ignore[import-untyped]
    from botocore.exceptions import HTTPClientError
    from botocore.session import get_session  # type: ignore[import-untyped]

    with closing(
        get_session().create_client(
            "s3",
            region_name=config.region,
            endpoint_url=config.endpoint,
            aws_access_key_id=config.key_id,
            aws_secret_access_key=config.application_key,
            config=Config(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                connect_timeout=15,
                read_timeout=60,
                retries={"total_max_attempts": 1},
                request_checksum_calculation="when_required",
                response_checksum_validation="when_required",
            ),
        )
    ) as client:
        try:
            yield client
        except (NetworkError, HTTPClientError):
            raise ConnectionError("Interrupted multipart session") from None


class _Slice:
    """Independent rewindable view for botocore, even for parts larger than RAM."""

    def __init__(self, src: SeekReader, lock: "Lock | None", offset: int, size: int):
        self.src, self.lock, self.offset, self.size = src, lock, offset, size
        self.position = 0
        self.high_water = 0
        # Botocore may hash then rewind the body. Keep bounded range parts in
        # the already reserved request budget and never double-count a rewind.
        self.cache = bytearray() if isinstance(src, RangeCursor) and size <= 8 * BLOCK else None

    def tell(self) -> int:
        return self.position

    def seek(self, offset: int, whence: int = 0) -> int:
        pos = (0, self.position, self.size)[whence] + offset
        if not 0 <= pos <= self.size:
            raise ValueError("Invalid multipart offset")
        self.position = pos
        return pos

    def read(self, size: int = -1) -> bytes:
        control.get().check()
        length = min(size if size >= 0 else self.size, self.size - self.position)
        if length == 0:
            return b""
        if self.cache is not None and self.position + length <= len(self.cache):
            self.position += length
            return bytes(self.cache[self.position - length : self.position])
        with self.lock if self.lock is not None else nullcontext():
            self.src.seek(self.offset + self.position)
            data = self.src.read(length)
        if len(data) != length:
            raise IntegrityError("Source changed during multipart upload")
        if self.cache is not None and len(self.cache) == self.position:
            self.cache.extend(data)
        self.position += length
        if self.position > self.high_water:
            sent(self.position - self.high_water, partial=self.position < self.size)
            self.high_water = self.position
        return data


def _send(client: Any, **kw: Any) -> str:
    from botocore.exceptions import ClientError, HTTPClientError
    from botocore.exceptions import ConnectionError as NetworkError

    try:
        return str(client.upload_part(**kw)["ETag"])
    except ClientError as error:
        meta = error.response["ResponseMetadata"]
        if meta["HTTPStatusCode"] in (408, 429, 500, 502, 503, 504):
            if (
                delay := retry_after(meta.get("HTTPHeaders", {}).get("retry-after", ""))
            ) is not None:
                raise Deferred(delay) from None
            raise TimeoutError("Temporary upload failure") from None
        raise StorageError("Part upload rejected") from None
    except (NetworkError, HTTPClientError):
        raise ConnectionError("Interrupted upload") from None


def abort(c: sa.Connection, store: "Storage", key: str) -> None:
    config = store._s3
    if config is None:
        return
    row = c.execute(
        sa.select(multipart).where(multipart.c.space == store._space, multipart.c.key == key)
    ).first()
    if not row:
        return
    if row.expires > time.time():
        raise Conflict("Multipart reservation is active")
    if row.upload_id:
        with client_for(config) as client, suppress(client.exceptions.NoSuchUpload):
            client.abort_multipart_upload(
                Bucket=config.bucket,
                Key=config._object_root(store._space) + "/" + key,
                UploadId=row.upload_id,
            )


class Multipart:
    def __init__(self, store: "Storage", rec: Record, index: list[Block]):
        self.s = store
        self.rec = rec
        self.index = index
        self.owner = uuid4().hex
        self.unit = store._pool.part_size(rec.info.stored_size)
        self.base = self._base()
        if self.base:
            # S3 requires at least 5 MiB per non-final part and at most
            # 10,000 parts. Use block-aligned units for differential uploads.
            self.unit = max(5, (rec.info.size + 10000 * BLOCK - 1) // (10000 * BLOCK)) * BLOCK
        self.upload_id: str | None = None
        h = hashlib.sha256((rec.info.path + "\0" + rec.info.sha256 + rec.info.codec.value).encode())
        if store._db.encrypted:
            h.update(b"encrypted-payload-v1")
        for block in index:
            h.update(bytes.fromhex(block.digest))
        self.identity = h.hexdigest()
        self.scope = (multipart.c.space == store._space) & (multipart.c.identity == self.identity)
        self.lock = Lock()

    def _base(self) -> Record | None:
        if (
            self.s._db.encrypted
            or self.rec.info.codec != Codec.RAW
            or self.rec.info.size <= 5 * BLOCK
        ):
            return None
        try:
            with self.s._db.engine.connect() as c:
                prior = self.s._db.lookup(c, self.rec.info.path)
        except Missing:
            return None
        if (
            not prior.info.remote
            or prior.info.codec != Codec.RAW
            or prior.info.sha256 == self.rec.info.sha256
        ):
            return None
        if self.s._db.recovery is not None:
            self.s._db.recovery.ensure_index(prior, portable_only=True)
        return prior

    def _copy(
        self, client: Any, config: S3, params: dict[str, str], number: int, start: int, length: int
    ) -> str | None:
        if not self.base or start % BLOCK or self.base.info.size < start + length:
            return None
        from botocore.exceptions import ClientError

        first = start // BLOCK
        end = first + (length + BLOCK - 1) // BLOCK
        with self.s._db.engine.connect() as c:
            previous = c.execute(
                sa.select(blocks.c.offset, blocks.c.length, blocks.c.hash)
                .where(
                    blocks.c.space == self.s._space,
                    blocks.c.key == self.base.key,
                    blocks.c.position >= first,
                    blocks.c.position < end,
                )
                .order_by(blocks.c.position)
            ).all()
        if len(previous) != end - first or any(
            row != (block.offset, block.length, block.digest)
            for row, block in zip(previous, self.index[first:end], strict=True)
        ):
            return None
        try:
            reply = client.upload_part_copy(
                **params,
                UploadId=self.upload_id,
                PartNumber=number,
                CopySource={
                    "Bucket": config.bucket,
                    "Key": config._object_root(self.s._space) + "/" + self.base.key,
                },
                CopySourceRange=f"bytes={start}-{start + length - 1}",
            )
        except ClientError as error:
            status = error.response["ResponseMetadata"]["HTTPStatusCode"]
            if status in {400, 403, 404, 405, 416, 501}:
                return None
            if status in {408, 429, 500, 502, 503, 504}:
                raise Deferred(
                    retry_after(
                        error.response["ResponseMetadata"]
                        .get("HTTPHeaders", {})
                        .get("retry-after", "")
                    )
                    or 1
                ) from None
            raise StorageError("Part copy rejected") from None
        self.s._pool.reused(length)
        return str(reply["CopyPartResult"]["ETag"])

    def needed(self) -> bool:
        if self.rec.info.stored_size > self.unit:
            return True
        # A later measurement may recommend larger parts. Continue a session
        # that already exists using the layout its provider acknowledged.
        with self.s._db.engine.connect() as c:
            return bool(c.scalar(sa.select(sa.exists().where(self.scope))))

    def _claim(self) -> None:
        db = self.s._db
        now = int(time.time())
        with db.transaction() as c:
            prior = c.execute(sa.select(multipart).where(self.scope)).first()
            if prior is None:
                c.execute(
                    multipart.insert().values(
                        space=db.space,
                        identity=self.identity,
                        key=self.rec.key,
                        unit=self.unit,
                        owner=self.owner,
                        expires=now + 600,
                    )
                )
            else:
                if prior.expires > now:
                    raise Deferred(prior.expires - now)
                db.dequeue(c, self.rec.key)
                self.rec = replace(self.rec, key=prior.key)
                self.unit = prior.unit
                self.upload_id = prior.upload_id
                c.execute(
                    multipart.update().where(self.scope).values(owner=self.owner, expires=now + 600)
                )
            self._extend(c)

    def _extend(self, c: sa.Connection) -> None:
        update = garbage.update().where(
            garbage.c.space == self.s._space, garbage.c.key == self.rec.key
        )
        if c.execute(update.values(after=int(time.time()) + 86400)).rowcount != 1:
            raise Conflict("Upload expired")

    def _renew(self, seconds: int = 600) -> None:
        with self.s._db.locked() as c:
            result = c.execute(
                multipart.update()
                .where(self.scope, multipart.c.owner == self.owner)
                .values(expires=int(time.time()) + seconds, upload_id=self.upload_id)
            )
            if result.rowcount != 1:
                raise Conflict("Upload reservation lost")
            self._extend(c)

    def _transfer(self, client: Any, config: S3, source: SeekReader) -> None:
        size = self.rec.info.stored_size
        params = {
            "Bucket": config.bucket,
            "Key": config._object_root(self.s._space) + "/" + self.rec.key,
        }
        parts: dict[int, str] = {}
        if self.upload_id:
            try:
                pages = client.get_paginator("list_parts").paginate(
                    **params, UploadId=self.upload_id
                )
                for page in pages:
                    for part in page.get("Parts", []):
                        number = int(part["PartNumber"])
                        expected = min(self.unit, size - (number - 1) * self.unit)
                        if number >= 1 and expected == part["Size"]:
                            parts[number] = part["ETag"]
                            self.s._pool.reused(expected)
            except client.exceptions.NoSuchUpload:
                if self.s._objects.op.exists(self.rec.key):
                    return
                self.upload_id = None
                parts.clear()
        if not self.upload_id:
            self.upload_id = client.create_multipart_upload(**params)["UploadId"]
            self._renew()
        count = (size + self.unit - 1) // self.unit

        def upload(number: int) -> tuple[tuple[int, str], int]:
            start = (number - 1) * self.unit
            length = min(self.unit, size - start)
            copied = self._copy(client, config, params, number, start, length)
            if copied:
                return (number, copied), 0
            # Each encrypted part retains its own frame between small HTTP reads.
            # Only the seek and read on the underlying file are serialized.
            view: AbstractContextManager[SeekReader]
            if isinstance(source, RangeCursor):
                view = source.fork(start, length)
            elif isinstance(source, EncryptedReader):
                view = source.fork()
            else:
                view = nullcontext(source)
            with view as part:
                lock = self.lock if part is source else None
                tag = _send(
                    client,
                    **params,
                    UploadId=self.upload_id,
                    PartNumber=number,
                    Body=_Slice(part, lock, start, length),
                    ContentLength=length,
                )
            return (number, tag), length

        remaining = (i for i in range(1, count + 1) if i not in parts)
        completed = sum(min(self.unit, size - (n - 1) * self.unit) for n in parts)
        progress = control.get().progress
        if progress:
            progress(min(completed, self.rec.info.size) if self.rec.encryption else completed)
        for number, etag in self.s._pool.map(
            remaining,
            upload,
            weight=lambda n: min(self.unit, size - (n - 1) * self.unit),
            ordered=False,
        ):
            parts[number] = etag
            completed += min(self.unit, size - (number - 1) * self.unit)
            self._renew()
            if progress:
                progress(min(completed, self.rec.info.size) if self.rec.encryption else completed)
        control.get().check()
        self._renew()
        client.complete_multipart_upload(
            **params,
            UploadId=self.upload_id,
            MultipartUpload={
                "Parts": [{"PartNumber": n, "ETag": parts[n]} for n in range(1, count + 1)]
            },
        )

    def run(self, source: IO[bytes], config: S3) -> Record:
        self._claim()
        try:
            self.rec = self.s._protect_record(self.rec)
            reader = (
                self.s._objects.encrypted_reader(self.rec, source, self.index)
                if self.rec.encryption is not None
                else nullcontext(source)
            )
            with reader as wire, client_for(config) as client:
                self._transfer(client, config, wire)
            for _ in self.s._objects.stream(self.rec):
                pass
            # Recheck ownership after slow verification, before the catalog commit.
            self._renew()
            return self.rec
        except IntegrityError:
            # Never keep reusing a completed object that failed verification.
            # A still-open multipart transfer remains tracked for cleanup.
            self._renew(0)
            if self.s._objects.op.exists(self.rec.key):
                with self.s._db.locked() as c:
                    c.execute(multipart.delete().where(self.scope, multipart.c.owner == self.owner))
            raise
        except BaseException:
            self._renew(0)
            raise
