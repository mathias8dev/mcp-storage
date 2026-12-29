"""Durable uploads, with verified publication common to MCP chunks and direct S3 parts."""

import hashlib
import http.client
import ipaddress
import re
import socket
import ssl
import time
from collections.abc import Iterator
from dataclasses import dataclass, replace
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
    Forbidden,
    IntegrityError,
    Invalid,
    Missing,
    Permission,
    QuotaExceeded,
    UploadPolicy,
    logical,
)
from .payload import BLOCK, consume
from .schema import parts, transfers
from .staging import Reserved

if TYPE_CHECKING:
    from .storage import Storage


_SIGNED_SECONDS = 900
_STAGE_GRACE = 60


class State(StrEnum):
    OPEN = "open"
    FINALIZING = "finalizing"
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
    policy: UploadPolicy
    expected_sha256: str | None
    generation: str | None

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
            **{
                k: v
                for k, v in data.items()
                if k not in ("space", "state", "compression", "policy", "deduplicated")
            },
            state=State(data["state"]),
            compression=Compression(data["compression"]),
            policy=UploadPolicy(data["policy"]),
        )
        if require_open and upload.state != State.OPEN:
            raise Conflict("Upload is closed")
        return upload

    def _stage_deadlines(self, c: sa.Connection, t: Upload, *, after: int, extend: bool) -> None:
        for start in range(0, t.count, 250):
            keys = [t.key(pos) for pos in range(start, min(t.count, start + 250))]
            adjust = garbage.c.after < after if extend else garbage.c.after > after
            c.execute(
                garbage.update()
                .where(garbage.c.space == self.space, garbage.c.key.in_(keys), adjust)
                .values(after=after)
            )

    def _touch(self, c: sa.Connection, t: Upload) -> Upload:
        idle = self.s._upload_idle_seconds
        expires = int(time.time()) + idle
        if t.state != State.OPEN or expires <= t.expires:
            return t
        if t.direct:
            # Add renewal headroom so thousands of signed parts only need a
            # deadline update once per window, even while the upload is active.
            expires += idle // 2
            self._stage_deadlines(c, t, after=expires + _STAGE_GRACE, extend=True)
        c.execute(
            transfers.update()
            .where(transfers.c.space == self.space, transfers.c.id == t.id)
            .values(expires=expires)
        )
        return replace(t, expires=expires)

    def prepare(
        self,
        path: str,
        size: int,
        sha256: str,
        direct: bool = False,
        compression: Compression = Compression.NONE,
        policy: UploadPolicy = UploadPolicy.CREATE_ONLY,
        expected_sha256: str | None = None,
    ) -> Upload:
        """Reserve bytes for a resumable upload until its inactivity deadline."""
        self.s._require(Permission.WRITE)
        policy = UploadPolicy(policy)
        if policy != UploadPolicy.CREATE_ONLY or expected_sha256 is not None:
            self.s._require(Permission.READ)
        if policy in (UploadPolicy.LATEST_ONLY, UploadPolicy.VERSIONED):
            self.s._require(Permission.DELETE)
        _identity(sha256, size)
        logical(path)
        if direct:
            if self.db.encrypted:
                raise Forbidden("Use a verified SDK or MCP upload for an encrypted namespace")
            self.s._require(Permission.SHARE)
            if not self.s.cloud:
                raise Invalid("Direct PUT requires cloud storage")
            self._signer_available()
        unit = self.s._pool.part_size(size) if direct else self.s._inline_transfer_bytes
        ident = uuid4().hex
        with self.db.transaction() as c:
            try:
                current = self.db.lookup(c, path)
            except Missing:
                if expected_sha256 is not None:
                    raise Conflict("Expected destination missing") from None
                self.db.check_slot(c, path)
            else:
                if current.info.archived or policy == UploadPolicy.CREATE_ONLY:
                    raise Conflict("Destination occupied")
                if expected_sha256 is not None and current.info.sha256 != expected_sha256:
                    raise Conflict("Destination changed")
                if policy == UploadPolicy.SKIP_UNCHANGED and current.info.sha256 != sha256:
                    raise Conflict("Different content at destination")
                expected_sha256 = current.info.sha256
            available = self.s.admin._quota(c).available_bytes
            existing = self.db.find_blob(c, sha256)
            duplicate = existing is not None and existing.size == size
            if not duplicate and available is not None and size > available:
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
                    expires=int(time.time()) + self.s._upload_idle_seconds,
                    compression=Compression(compression).value,
                    policy=policy.value,
                    deduplicated=duplicate,
                    expected_sha256=expected_sha256,
                    generation=self.db.generation(c, path),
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
            self._touch(c, t)
        return {"position": position, "bytes": len(data)}

    @staticmethod
    def _signer_available() -> None:
        from importlib.util import find_spec

        if not find_spec("botocore"):
            raise Invalid("Install the direct extra for signed PUT parts")

    def sign_part(self, upload_id: str, position: int) -> Put:
        """Obtain a short-lived URL for one PUT with the exact returned Content-Length."""
        self.s._require(Permission.WRITE, Permission.SHARE)
        if self.db.encrypted:
            raise Forbidden("Direct staging is unavailable for an encrypted namespace")
        config = self.s._s3
        if not config:
            raise Invalid("No cloud destination configured")
        from .multipart import client_for

        with client_for(config) as client, self.db.transaction() as c:
            t = self._get(c, upload_id)
            if not t.direct:
                raise Invalid("This upload uses inline parts")
            length = t.length(position)
            t = self._touch(c, t)
            key = t.key(position)
            now = int(time.time())
            ttl = min(_SIGNED_SECONDS, t.expires - now)
            if ttl <= 0:
                raise Missing("Expired upload")
            if not c.scalar(
                sa.select(garbage.c.key).where(garbage.c.space == self.space, garbage.c.key == key)
            ):
                self.db.queue(c, key, t.expires - now + _STAGE_GRACE, True)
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
        """List received indices (up to 100). Retry complete_upload if finalizing."""
        self.s._require(Permission.WRITE)
        if not 1 <= limit <= 100 or position < 0:
            raise Invalid("Invalid transfer page")
        with self.db.locked() as c:
            t = self._get(c, upload_id, require_open=False)
            end = min(t.count, position + limit)
            if t.state == State.OPEN and not t.direct:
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
        if t.state != State.OPEN:
            if t.state == State.COMPLETED and self.db.recovery:
                self._confirmed(t)
            return Progress(t, t.count, [], None)
        if t.direct:
            op = self.s._objects.op

            def inspect(i: int) -> tuple[int | None, int]:
                found = op.exists(t.key(i)) and op.stat(t.key(i)).content_length == t.length(i)
                return (i if found else None), 1

            received = [i for i in self.s._pool.map(range(position, end), inspect) if i is not None]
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
            deadline = int(time.time()) + _SIGNED_SECONDS + _STAGE_GRACE
            self._stage_deadlines(c, t, after=deadline, extend=False)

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
        # Close part admission without announcing that retention succeeded.
        state = State.FINALIZING if t.policy == UploadPolicy.LATEST_ONLY else State.COMPLETED
        self._finish(c, t, state)

    def _published(self, c: sa.Connection, ident: str, path: str) -> None:
        c.execute(
            transfers.update()
            .where(transfers.c.space == self.space, transfers.c.id == ident)
            .values(generation=self.db.generation(c, path))
        )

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
        batch = max(1, min(16, 8 * 1024**2 // t.part_size))
        for start in range(0, t.count, batch):
            end = min(t.count, start + batch)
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

    def _confirmed(self, t: Upload) -> FileInfo:
        with self.db.engine.connect() as c:
            current = self.db.lookup(c, t.path)
        if current.info.sha256 != t.digest or current.info.size != t.size:
            raise Conflict("Completed file has changed")
        self.s._verify_record(current, generation=t.generation)
        if t.state == State.FINALIZING:
            self.s._prune_verified(current, t.generation)
            # Record success only after the remote recovery update also returned.
            # A crash here can repeat the generation-guarded prune safely.
            with self.db.locked() as c:
                c.execute(
                    transfers.update()
                    .where(
                        transfers.c.space == self.space,
                        transfers.c.id == t.id,
                        transfers.c.state == State.FINALIZING.value,
                    )
                    .values(state=State.COMPLETED.value)
                )
        return current.info

    def complete(self, upload_id: str) -> FileInfo:
        """Verify all bytes and atomically publish this upload at its reserved name."""
        self.s._require(Permission.WRITE)
        # A previous attempt can commit SQL and fail before publishing the
        # cloud tree. Enter through the writer path so the outbox is retried.
        with self.db.transaction() as c:
            t = self._touch(c, self._get(c, upload_id, require_open=False))
        if t.policy in (UploadPolicy.LATEST_ONLY, UploadPolicy.VERSIONED):
            self.s._require(Permission.READ, Permission.DELETE)
        if t.policy == UploadPolicy.SKIP_UNCHANGED:
            self.s._require(Permission.READ)
        if t.state in (State.COMPLETED, State.FINALIZING):
            return self._confirmed(t)
        if t.state != State.OPEN:
            raise Conflict("Upload was cancelled")

        def verified() -> Iterator[bytes]:
            sha = hashlib.sha256()
            count = 0
            interval = min(self.s._upload_idle_seconds / 4, _SIGNED_SECONDS)
            next_touch = time.monotonic() + interval
            for chunk in self._chunks(t):
                clock = time.monotonic()
                if clock >= next_touch:
                    with self.db.locked() as c:
                        self._touch(c, self._get(c, t.id))
                    next_touch = clock + interval
                count += len(chunk)
                if count > t.size:
                    raise IntegrityError("Upload exceeds declared size")
                sha.update(chunk)
                yield chunk
            if count != t.size or sha.hexdigest() != t.digest:
                raise IntegrityError("Upload size or SHA-256 mismatch")

        source = (
            Reserved(t.digest, t.size, verified)
            if t.compression == Compression.NONE
            else _Reader(verified())
        )
        saved = self.s._save(
            t.path,
            source,
            t.compression,
            t.expected_sha256,
            t.id,
            generation=t.generation,
            skip_unchanged=t.policy == UploadPolicy.SKIP_UNCHANGED,
        )
        if t.policy == UploadPolicy.LATEST_ONLY:
            with self.db.locked() as c:
                published = self._get(c, t.id, require_open=False)
            return self._confirmed(published)
        return saved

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
            existing = self.db.find_blob(c, sha256)
            if (
                available is not None
                and size > available
                and (existing is None or existing.size != size)
            ):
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
