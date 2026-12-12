"""Application operations shared by Python callers and the optional MCP adapter."""

import io
import os
import tempfile
import time
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import IO
from uuid import uuid4

import sqlalchemy as sa

from .cache import Cache
from .catalog import Catalog, Record, blobs, files, garbage
from .model import (
    S3,
    Compression,
    Conflict,
    FileInfo,
    Forbidden,
    Invalid,
    Page,
    Permission,
    QuotaExceeded,
    logical,
    metadata_json,
    namespace_name,
)
from .payload import MAX_RANGE, Block, Objects, Reader, encode, stage, store_index
from .schema import blocks, shares


class Storage:
    """One trusted host-selected namespace, provider, catalog and permission set."""

    def __init__(
        self,
        root: str | Path,
        *,
        namespace: str,
        s3: S3 | None = None,
        database_url: str | None = None,
        cache_bytes: int = 0,
        quota_bytes: int | None = None,
        hybrid: bool = False,
        import_hosts: Iterable[str] = (),
        retention_days: int | None = None,
        permissions: Iterable[Permission] = tuple(Permission),
    ):
        if cache_bytes < 0:
            raise Invalid("Cache quota must be non-negative")
        self._permissions = frozenset(Permission(p) for p in permissions)
        self._space = namespace_name(namespace)
        self._root = Path(root).resolve()
        self._root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if (quota_bytes is not None and quota_bytes < 0) or (
            retention_days is not None and retention_days < 1
        ):
            raise Invalid("Invalid quota or retention")
        if hybrid and s3 is None:
            raise Invalid("Hybrid storage requires a cloud destination")
        self._hybrid = hybrid
        self._s3 = s3
        self._import_hosts = frozenset(host.lower() for host in import_hosts)
        self._retention = retention_days
        self._local = Objects(self._root, self._space, None)
        self._objects = Objects(self._root, self._space, s3) if s3 else self._local
        identity = self._objects.identity
        if hybrid:
            identity = self._local.identity + "+" + identity
        self._db = Catalog(
            self._root,
            self._space,
            identity,
            database_url,
            local_origin=self._local.identity if hybrid else None,
            quota=quota_bytes,
        )
        self._cache = Cache(self._root, self._space, cache_bytes) if s3 and cache_bytes else None
        self._replicas = self._root / "replicas" / self._space
        from .admin import Administration
        from .directories import Directories
        from .lifecycle import Lifecycle
        from .transfers import Transfers
        from .versions import Versions

        self.lifecycle = Lifecycle(self)
        self.versions = Versions(self)
        self.directories = Directories(self)
        self.admin = Administration(self)
        self.transfers = Transfers(self)

    def _provider(self, rec: Record) -> Objects:
        return self._objects if rec.info.remote else self._local

    def close(self) -> None:
        self._db.engine.dispose()

    @property
    def cloud(self) -> bool:
        return self._objects.cloud

    def allows(self, *needed: Permission) -> bool:
        return self._permissions.issuperset(needed)

    def _require(self, *needed: Permission) -> None:
        if not self.allows(*needed):
            raise Forbidden("Operation is not permitted")

    def _record(self, path: str) -> Record:
        self._require(Permission.READ)
        with self._db.engine.connect() as c:
            return self._db.lookup(c, path)

    def stat(self, path: str) -> FileInfo:
        return self._record(path).info

    def exists(self, path: str) -> bool:
        """Check whether a logical file is registered, including archived names."""
        from .model import Missing

        try:
            self.stat(path)
        except Missing:
            return False
        return True

    def set_metadata(self, path: str, metadata: dict[str, str], expected_sha256: str) -> FileInfo:
        """Replace application-defined string attributes on the specified file."""
        self._require(Permission.READ, Permission.WRITE)
        with self._db.transaction() as c:
            rec = self._db.lookup(c, path)
            if rec.info.sha256 != expected_sha256:
                raise Conflict("Content changed before metadata update")
            c.execute(
                files.update()
                .where(self._db.scoped, files.c.path == path)
                .values(meta=metadata_json(metadata))
            )
            return self._db.lookup(c, path).info

    def append(self, path: str, data: bytes, expected_sha256: str) -> FileInfo:
        """Append bytes, retaining the previous revision and detecting concurrent edits."""
        self._require(Permission.READ, Permission.WRITE, Permission.DELETE)
        rec = self._record(path)
        if rec.info.sha256 != expected_sha256:
            raise Conflict("File changed before append")
        with tempfile.TemporaryFile(dir=self._root) as source:
            for chunk in self._stream(rec):
                source.write(chunk)
            source.write(data)
            source.seek(0)
            return self.save(path, source, replace_sha256=expected_sha256)

    def read_text(self, path: str) -> str:
        """Read a complete UTF-8 document up to 256 KiB."""
        info, raw = self.read_chunk(path, offset=0, length=262144)
        if info.size > len(raw):
            raise Invalid("Text too large, use chunked download")
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError:
            raise Invalid("Not a UTF-8 file") from None

    def write_text(self, path: str, text: str, expected_sha256: str | None = None) -> FileInfo:
        """Create UTF-8 text or replace the matching prior revision."""
        data = text.encode()
        if len(data) > 262144:
            raise Invalid("Use the transfer API for text above 256 KiB")
        return self.save(path, data, replace_sha256=expected_sha256)

    def list_files(
        self,
        directory: str = "",
        *,
        search: str | None = None,
        archived: bool = False,
        cursor: str | None = None,
        limit: int = 100,
    ) -> Page:
        """Browse immediate children or recursively search for a literal substring."""
        self._require(Permission.READ)
        return self._db.page(directory, search, archived, cursor, limit)

    def save(
        self,
        path: str,
        source: bytes | Reader,
        *,
        compression: Compression = Compression.AUTO,
        replace_sha256: str | None = None,
    ) -> FileInfo:
        """Create a file, or replace it atomically if its previous digest still matches."""
        return self._save(path, source, compression, replace_sha256, None)

    def _save(
        self,
        path: str,
        source: bytes | Reader,
        compression: Compression,
        replace_sha256: str | None,
        transfer_id: str | None,
    ) -> FileInfo:
        self._require(Permission.WRITE)
        if replace_sha256 is not None:
            self._require(Permission.DELETE, Permission.READ)
        logical(path)
        policy = Compression(compression)
        remote = self.cloud and not self._hybrid
        with tempfile.TemporaryFile(dir=self._root) as raw:
            digest, size = stage(io.BytesIO(source) if isinstance(source, bytes) else source, raw)
            key = uuid4().hex
            with self._db.transaction() as c:
                self._destination(c, path, replace_sha256)
                if self._db.find_blob(c, digest) is not None:
                    if transfer_id:
                        self.transfers._commit(c, transfer_id, path, digest, size)
                    return self._link(c, path, digest, replace_sha256)
                if transfer_id is None:
                    available = self.admin._quota(c).available_bytes
                    if available is not None and size > available:
                        raise QuotaExceeded("File exceeds available quota")
                self._db.queue(c, key, 86400, remote)
            # Transfer outside the writer lock. A lost race leaves only a reclaimable object.
            rec, index = self._upload(path, raw, digest, size, policy, remote, key)
            with self._db.transaction() as c:
                self._destination(c, path, replace_sha256)
                if transfer_id:
                    self.transfers._commit(c, transfer_id, path, digest, size)
                self._publish_blob(c, rec, index)
                return self._link(c, path, digest, replace_sha256)

    def _upload(
        self,
        path: str,
        raw: IO[bytes],
        digest: str,
        size: int,
        policy: Compression,
        remote: bool,
        key: str,
    ) -> tuple[Record, list[Block]]:
        with encode(raw, size, policy, self._root) as (encoded, codec, length, index):
            rec = Record(FileInfo(path, digest, size, length, codec, False, remote=remote), key)
            self._provider(rec).upload(rec, encoded)
        return rec, index

    def _publish_blob(self, c: sa.Connection, rec: Record, index: list[Block]) -> None:
        f = rec.info
        if self._db.find_blob(c, f.sha256) is not None:
            return
        self._db.dequeue(c, rec.key)
        self._db.usage(c, f.size)
        store_index(c, self._space, rec.key, index)
        c.execute(
            blobs.insert().values(
                space=self._space,
                digest=f.sha256,
                key=rec.key,
                size=f.size,
                stored_size=f.stored_size,
                codec=f.codec.value,
                remote=f.remote,
            )
        )

    def _destination(self, c: sa.Connection, path: str, previous: str | None) -> None:
        if previous is None:
            self._db.check_slot(c, path)
        else:
            current = self._db.lookup(c, path).info
            if current.sha256 != previous or current.archived:
                raise Conflict("Replacement requires the current active digest")

    def _link(self, c: sa.Connection, path: str, digest: str, previous: str | None) -> FileInfo:
        if previous is not None:
            current = self._db.lookup(c, path)
            if previous == digest:
                return current.info
            self._db.retain(c, current, False)
            c.execute(
                files.update().where(self._db.scoped, files.c.path == path).values(digest=digest)
            )
            return self._db.lookup(c, path).info
        return self._db.attach(c, path, digest).info

    def _stream(self, rec: Record) -> Iterator[bytes]:
        if rec.info.remote:
            if (self._replicas / rec.key).is_file():
                return self.lifecycle.local_stream(rec)
            if self._cache:
                return self._cache.stream(rec, self._objects.stream)
        return self._provider(rec).stream(rec)

    def clear_cache(self) -> int:
        self._require(Permission.MANAGE)
        return self._cache.evict() if self._cache else 0

    def iter_bytes(self, path: str) -> Iterator[bytes]:
        """Stream bytes. The final hash check runs when the iterator is exhausted."""
        return self._stream(self._record(path))

    def read(self, path: str, *, offset: int = 0, length: int = MAX_RANGE) -> bytes:
        """Read a bounded slice. Verify touched frames or stream the legacy object."""
        return self.read_chunk(path, offset=offset, length=length)[1]

    def read_chunk(
        self, path: str, *, offset: int, length: int, expected_sha256: str | None = None
    ) -> tuple[FileInfo, bytes]:
        """Resolve metadata and data from one immutable object, even across a rename."""
        if offset < 0 or not 1 <= length <= MAX_RANGE:
            raise Invalid("Expected a non-negative offset and length in 1–8388608")
        rec = self._record(path)
        if expected_sha256 is not None and expected_sha256 != rec.info.sha256:
            raise Conflict("File changed during download")
        if offset == 0 and length >= rec.info.size:
            return rec.info, b"".join(self._stream(rec))
        if offset >= rec.info.size:
            return rec.info, b""
        if rec.info.remote and (self._replicas / rec.key).is_file():
            with self.lifecycle.verified_replica(rec) as replica:
                replica.seek(offset)
                return rec.info, replica.read(length)
        return rec.info, self._provider(rec).part(
            rec, offset, min(length, rec.info.size - offset), self._db.engine, self._space
        )

    def download(self, path: str, destination: Path) -> FileInfo:
        """Atomically publish a verified download at a host-selected, unused path."""
        rec = self._record(path)
        with tempfile.NamedTemporaryFile(dir=destination.parent) as temp:
            for chunk in self._stream(rec):
                temp.write(chunk)
            temp.flush()
            os.fsync(temp.fileno())
            os.link(temp.name, destination)
        return rec.info

    def signed_url(self, path: str, seconds: int = 300) -> str:
        return self.lifecycle.share(path, seconds).url

    def copy(self, path: str, destination: str) -> FileInfo:
        """Copy to an unused name without duplicating payload bytes."""
        self._require(Permission.READ, Permission.WRITE)
        with self._db.transaction() as c:
            src = self._db.lookup(c, path).info
            self._db.check_slot(c, destination)
            return self._db.attach(
                c, destination, src.sha256, src.archived, meta=metadata_json(src.metadata)
            ).info

    def rename(self, path: str, destination: str) -> FileInfo:
        """Move a name with its history to an unused path."""
        self._require(Permission.READ, Permission.WRITE, Permission.DELETE)
        with self._db.transaction() as c:
            self._db.lookup(c, path)
            self._db.check_slot(c, destination)
            c.execute(
                files.update().where(self._db.scoped, files.c.path == path).values(path=destination)
            )
            return self._db.lookup(c, destination).info

    def archive(self, path: str) -> FileInfo:
        """Hide this name from the active listing. Its physical location stays unchanged."""
        return self._set_archived(path, True)

    def restore(self, path: str) -> FileInfo:
        """Return an archived file to the active listing."""
        return self._set_archived(path, False)

    def _set_archived(self, path: str, value: bool) -> FileInfo:
        self._require(Permission.READ, Permission.WRITE)
        with self._db.transaction() as c:
            self._db.lookup(c, path)
            c.execute(
                files.update().where(self._db.scoped, files.c.path == path).values(archived=value)
            )
            return self._db.lookup(c, path).info

    def delete(self, path: str, *, expected_sha256: str) -> None:
        self._require(Permission.DELETE)
        with self._db.transaction() as c:
            src = self._db.lookup(c, path)
            if src.info.sha256 != expected_sha256:
                raise Conflict("File changed before deletion")
            self._db.unlink(c, src)

    def collect(self, limit: int = 100) -> int:
        """Reap expired uploads and unreferenced objects. Failed deletes remain retryable."""
        self._require(Permission.MANAGE)
        if not 1 <= limit <= 500:
            raise Invalid("Batch size must be 1–500")
        due = sa.and_(garbage.c.space == self._space, garbage.c.after <= int(time.time()))
        with self._db.engine.connect() as c:
            keys = list(
                c.scalars(
                    sa.select(garbage.c.key).where(due).order_by(garbage.c.after).limit(limit)
                )
            )
        count = 0
        failure = None
        for key in keys:
            try:
                with self._db.transaction() as c:
                    if self._db.backup_reading(c):
                        break
                    row = c.execute(sa.select(garbage).where(due, garbage.c.key == key)).first()
                    if row is None:
                        continue
                    (self._objects if row.remote else self._local).remove(key)
                    (self._replicas / key).unlink(missing_ok=True)
                    if self._cache:
                        self._cache.evict(key)
                    c.execute(
                        blocks.delete().where(blocks.c.space == self._space, blocks.c.key == key)
                    )
                    c.execute(
                        shares.delete().where(shares.c.space == self._space, shares.c.id == key)
                    )
                    self._db.dequeue(c, key)
                count += 1
            except Exception as exc:
                # A locked object should not block other due keys in this pass.
                if failure is None:
                    failure = exc
        if failure is not None:
            raise failure
        return count
