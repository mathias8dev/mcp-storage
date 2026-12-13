"""Durable uploads, with verified publication common to MCP chunks and direct S3 parts."""

import hashlib
import http.client
import ipaddress
import re
import socket
import ssl
import time
from collections.abc import Iterator
from contextlib import closing
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING
from urllib.parse import urlsplit
from uuid import uuid4

import sqlalchemy as sa

from .catalog import garbage
from .model import (
    Compression,
    Conflict,
    FileInfo,
    IntegrityError,
    Invalid,
    Missing,
    Permission,
    QuotaExceeded,
    logical,
)
from .payload import BLOCK, consume
from .schema import parts, transfers

if TYPE_CHECKING:
    from .storage import Storage


class State(StrEnum):
    OPEN = "open"
    COMPLETED = "completed"
    ABORTED = "aborted"


@dataclass(frozen=True)
class Upload:
    id: str
    path: str
    size: int
    digest: str
    part_size: int
    direct: bool
    state: State
    expires: int
    compression: Compression

    @property
    def count(self) -> int:
        return (self.size + self.part_size - 1) // self.part_size

    def length(self, position: int) -> int:
        if not 0 <= position < self.count:
            raise Invalid("Part index out of bounds")
        return min(self.part_size, self.size - position * self.part_size)

    def key(self, position: int) -> str:
        return hashlib.sha256(f"{self.id}/{position}".encode()).hexdigest()[:32]


@dataclass(frozen=True)
class Progress:
    upload: Upload
    part_count: int
    received: list[int]
    next_position: int | None


@dataclass(frozen=True)
class Put:
    url: str
    length: int
    expires: int


class _Reader:
    def __init__(self, source: Iterator[bytes]):
        self.source = source

    def read(self, size: int) -> bytes:
        return next(self.source, b"")


def _identity(digest: str, size: int) -> None:
    if not re.fullmatch("[a-f0-9]{64}", digest) or not 0 <= size <= 5 * 1024**4:
        raise Invalid("Expected lowercase SHA-256 and size up to 5 TiB")


def _connect(url: str, hosts: frozenset[str]) -> tuple[http.client.HTTPSConnection, str]:
    try:
        parts = urlsplit(url)
        host = parts.hostname
        if (
            not host
            or parts.scheme != "https"
            or host not in hosts
            or parts.port not in (443, None)
            or parts.username is not None
            or parts.fragment
        ):
            raise Invalid("Only configured HTTPS origins are allowed")
        addresses = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
        ips = [ipaddress.ip_address(str(a[4][0])) for a in addresses]
        if not ips or any(not ip.is_global or ip.is_multicast for ip in ips):
            raise Invalid("Only public HTTPS origins are allowed")
        target = parts.path or "/"
        if parts.query:
            target += "?" + parts.query
        # Pin the validated address but verify the certificate and Host against the origin.
        context = ssl.create_default_context()
        conn = http.client.HTTPSConnection(host, timeout=30, context=context)
        sock = socket.create_connection((str(ips[0]), 443), timeout=30)
        try:
            conn.sock = context.wrap_socket(sock, server_hostname=host)
        except BaseException:
            sock.close()
            raise
        return conn, target
    except (ValueError, OSError):
        raise Invalid("Invalid or unreachable import origin") from None


class Transfers:
    def __init__(self, storage: "Storage"):
        self.s = storage
        self.db = storage._db
        self.space = storage._space

    def _get(self, c: sa.Connection, ident: str, *, require_open: bool = True) -> Upload:
        data = (
            c.execute(
                sa.select(transfers).where(transfers.c.space == self.space, transfers.c.id == ident)
            )
            .mappings()
            .one_or_none()
        )
        if data is None or data["expires"] <= time.time():
            raise Missing("No such unexpired upload")
        upload = Upload(
            **{k: v for k, v in data.items() if k not in ("space", "state", "compression")},
            state=State(data["state"]),
            compression=Compression(data["compression"]),
        )
        if require_open and upload.state != State.OPEN:
            raise Conflict("Upload is closed")
        return upload

    def prepare(
        self,
        path: str,
        size: int,
        sha256: str,
        direct: bool = False,
        compression: Compression = Compression.NONE,
    ) -> Upload:
        """Reserve bytes for 24 hours. Choose direct for signed S3 PUT parts."""
        self.s._require(Permission.WRITE)
        _identity(sha256, size)
        logical(path)
        if direct:
            self.s._require(Permission.SHARE)
            if not self.s.cloud:
                raise Invalid("Direct PUT requires cloud storage")
            self._signer_available()
        unit = max(8 * BLOCK, (size + 9999) // 10000) if direct else BLOCK // 4
        ident = uuid4().hex
        with self.db.transaction() as c:
            self.db.check_slot(c, path)
            available = self.s.admin._quota(c).available_bytes
            if available is not None and size > available:
                raise QuotaExceeded("Upload exceeds available quota")
            c.execute(
                transfers.insert().values(
                    space=self.space,
                    id=ident,
                    path=path,
                    size=size,
                    digest=sha256,
                    part_size=unit,
                    direct=direct,
                    state=State.OPEN.value,
                    expires=int(time.time()) + 86400,
                    compression=Compression(compression).value,
                )
            )
            return self._get(c, ident)

    def put(self, upload_id: str, position: int, data: bytes) -> dict[str, int]:
        """Upload one zero-based inline part. Replaying identical bytes is safe."""
        self.s._require(Permission.WRITE)
        with self.db.transaction() as c:
            t = self._get(c, upload_id)
            if t.direct or len(data) != t.length(position):
                raise Invalid("Wrong part length or upload method")
            current = c.scalar(
                sa.select(parts.c.body).where(
                    parts.c.space == self.space, parts.c.id == t.id, parts.c.position == position
                )
            )
            if current is None:
                c.execute(
                    parts.insert().values(space=self.space, id=t.id, position=position, body=data)
                )
            elif data != current:
                raise Conflict("Part already contains different bytes")
        return {"position": position, "bytes": len(data)}

    @staticmethod
    def _signer_available() -> None:
        from importlib.util import find_spec

        if not find_spec("botocore"):
            raise Invalid("Install the direct extra for signed PUT parts")

    def sign_part(self, upload_id: str, position: int) -> Put:
        """Obtain a short-lived URL for one PUT with the exact returned Content-Length."""
        self.s._require(Permission.WRITE, Permission.SHARE)
        config = self.s._s3
        if not config:
            raise Invalid("No cloud destination configured")
        with self.db.transaction() as c:
            t = self._get(c, upload_id)
            if not t.direct:
                raise Invalid("This upload uses inline parts")
            length = t.length(position)
            key = t.key(position)
            if not c.scalar(
                sa.select(garbage.c.key).where(garbage.c.space == self.space, garbage.c.key == key)
            ):
                self.db.queue(c, key, t.expires - int(time.time()) + 60, True)
        from botocore.config import Config  # type: ignore[import-untyped]
        from botocore.session import get_session  # type: ignore[import-untyped]

        with closing(
            get_session().create_client(
                "s3",
                region_name=config.region,
                endpoint_url=config.endpoint,
                aws_access_key_id=config.key_id,
                aws_secret_access_key=config.application_key,
                config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
            )
        ) as client:
            now = int(time.time())
            ttl = min(900, t.expires - now)
            if ttl <= 0:
                raise Missing("Expired upload")
            url = client.generate_presigned_url(
                "put_object",
                Params={
                    "Bucket": config.bucket,
                    "Key": f"{config._object_root(self.space)}/{key}",
                    "ContentLength": length,
                },
                ExpiresIn=ttl,
            )
        return Put(url, length, now + ttl)

    def status(self, upload_id: str, position: int = 0, limit: int = 20) -> Progress:
        """Check received indices in a window of up to 100 parts, or the final state."""
        self.s._require(Permission.WRITE)
        if not 1 <= limit <= 100 or position < 0:
            raise Invalid("Invalid transfer page")
        with self.db.engine.connect() as c:
            t = self._get(c, upload_id, require_open=False)
            end = min(t.count, position + limit)
            if t.state != State.OPEN:
                return Progress(t, t.count, [], None)
            if not t.direct:
                received = list(
                    c.scalars(
                        sa.select(parts.c.position)
                        .where(
                            parts.c.space == self.space,
                            parts.c.id == t.id,
                            parts.c.position >= position,
                            parts.c.position < end,
                        )
                        .order_by(parts.c.position)
                    )
                )
        if t.direct:
            op = self.s._objects.op
            received = [
                i
                for i in range(position, end)
                if op.exists(t.key(i)) and op.stat(t.key(i)).content_length == t.length(i)
            ]
        return Progress(t, t.count, received, end if end < t.count else None)

    def _finish(self, c: sa.Connection, t: Upload, state: State) -> None:
        c.execute(
            transfers.update()
            .where(transfers.c.space == self.space, transfers.c.id == t.id)
            .values(state=state.value)
        )
        c.execute(parts.delete().where(parts.c.space == self.space, parts.c.id == t.id))
        # Keep cleanup reservations until outstanding PUT capabilities expire.
        if t.direct:
            deadline = int(time.time()) + 960
            for start in range(0, t.count, 250):
                keys = [t.key(n) for n in range(start, min(t.count, start + 250))]
                c.execute(
                    garbage.update()
                    .where(
                        garbage.c.space == self.space,
                        garbage.c.key.in_(keys),
                        garbage.c.after > deadline,
                    )
                    .values(after=deadline)
                )

    def abort(self, upload_id: str) -> dict[str, bool]:
        """Cancel an unfinished upload and release its reservation."""
        self.s._require(Permission.WRITE)
        with self.db.transaction() as c:
            self._finish(c, self._get(c, upload_id), State.ABORTED)
        return {"aborted": True}

    def _commit(self, c: sa.Connection, ident: str, path: str, digest: str, size: int) -> None:
        t = self._get(c, ident)
        if (path, digest, size) != (t.path, t.digest, t.size):
            raise IntegrityError("Final upload mismatch")
        self._finish(c, t, State.COMPLETED)

    def _chunks(self, t: Upload) -> Iterator[bytes]:
        if t.direct:
            op = self.s._objects.op
            for pos in range(t.count):
                key = t.key(pos)
                if not op.exists(key) or op.stat(key).content_length != t.length(pos):
                    raise Conflict("Missing or incomplete direct part")
                with op.open(key, "rb") as src:
                    yield from consume(src)
            return
        for start in range(0, t.count, 16):
            end = min(t.count, start + 16)
            with self.db.engine.connect() as c:
                rows = c.execute(
                    sa.select(parts.c.body)
                    .where(
                        parts.c.space == self.space,
                        parts.c.id == t.id,
                        parts.c.position >= start,
                        parts.c.position < end,
                    )
                    .order_by(parts.c.position)
                ).all()
            if len(rows) != end - start:
                raise Conflict("Missing upload part")
            for row in rows:
                yield bytes(row.body)

    def complete(self, upload_id: str) -> FileInfo:
        """Verify all bytes and atomically publish this upload at its reserved name."""
        self.s._require(Permission.WRITE)
        with self.db.engine.connect() as c:
            t = self._get(c, upload_id, require_open=False)
            if t.state == State.COMPLETED:
                current = self.db.lookup(c, t.path).info
                if current.sha256 == t.digest:
                    return current
                raise Conflict("Completed file has changed")
            if t.state != State.OPEN:
                raise Conflict("Upload was cancelled")

        def verified() -> Iterator[bytes]:
            sha = hashlib.sha256()
            count = 0
            for chunk in self._chunks(t):
                count += len(chunk)
                if count > t.size:
                    raise IntegrityError("Upload exceeds declared size")
                sha.update(chunk)
                yield chunk
            if count != t.size or sha.hexdigest() != t.digest:
                raise IntegrityError("Upload size or SHA-256 mismatch")

        return self.s._save(t.path, _Reader(verified()), t.compression, None, t.id)

    def import_url(
        self,
        path: str,
        url: str,
        size: int,
        sha256: str,
        compression: Compression = Compression.AUTO,
    ) -> FileInfo:
        """Fetch verified bytes from a host-approved HTTPS origin without following redirects."""
        self.s._require(Permission.WRITE)
        logical(path)
        _identity(sha256, size)
        with self.db.engine.connect() as c:
            self.db.check_slot(c, path)
            available = self.s.admin._quota(c).available_bytes
            if available is not None and size > available:
                raise QuotaExceeded("Import exceeds available quota")
        conn, target = _connect(url, self.s._import_hosts)

        def verified() -> Iterator[bytes]:
            try:
                conn.request("GET", target)
                with conn.getresponse() as response:
                    if response.status != 200 or response.length not in (size, None):
                        raise Invalid("Unexpected import response")
                    sha = hashlib.sha256()
                    remaining = size
                    while remaining:
                        chunk = response.read(min(remaining, BLOCK))
                        if not chunk:
                            break
                        remaining -= len(chunk)
                        sha.update(chunk)
                        yield chunk
                    if remaining or response.read(1) or sha.hexdigest() != sha256:
                        raise IntegrityError("Import size or SHA-256 mismatch")
            except (OSError, ValueError, http.client.HTTPException):
                raise Invalid("Import failed") from None

        try:
            return self.s.save(path, _Reader(verified()), compression=compression)
        finally:
            conn.close()

    def _expire(self, limit: int) -> int:
        with self.db.transaction() as c:
            ids = list(
                c.scalars(
                    sa.select(transfers.c.id)
                    .where(transfers.c.space == self.space, transfers.c.expires <= int(time.time()))
                    .limit(limit)
                )
            )
            if ids:
                c.execute(parts.delete().where(parts.c.space == self.space, parts.c.id.in_(ids)))
                c.execute(
                    transfers.delete().where(
                        transfers.c.space == self.space, transfers.c.id.in_(ids)
                    )
                )
            return len(ids)
