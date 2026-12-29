"""Application operations shared by Python callers and the optional MCP adapter."""

import tempfile
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import ExitStack, nullcontext
from dataclasses import replace
from pathlib import Path
from typing import IO
from uuid import uuid4

import sqlalchemy as sa

from .adaptive import TransferEnvironment, TransferPool, control, environment
from .cache import Cache
from .catalog import Catalog, Record, blobs, files, garbage
from .encryption import FRAME_OVERHEAD, EncryptionPolicy, context, new_key, require_unprotected
from .model import (
    S3,
    Codec,
    Compression,
    Conflict,
    FileInfo,
    Forbidden,
    IntegrityError,
    Invalid,
    Page,
    Permission,
    QuotaExceeded,
    UploadPolicy,
    logical,
    metadata_json,
    namespace_name,
    validate_quota,
)
from .payload import (
    BLOCK,
    INLINE_LIMIT,
    MAX_RANGE,
    Block,
    Objects,
    Reader,
    encode,
    encrypted_index,
    store_index,
)
from .schema import blocks, crypto_objects, job_commits, shares
from .staging import Prepared, Reserved, prepare, write
from .working import working_copy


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
        cloud_recovery: bool = False,
        transfer_environment: Callable[[], TransferEnvironment] = environment,
        shared_job_group: str | None = None,
        import_hosts: Iterable[str] = (),
        retention_days: int | None = None,
        upload_idle_seconds: int = 86400,
        inline_transfer_bytes: int = INLINE_LIMIT,
        encryption: EncryptionPolicy | None = None,
        permissions: Iterable[Permission] = tuple(Permission),
    ):
        if cache_bytes < 0:
            raise Invalid("Cache quota must be non-negative")
        if type(upload_idle_seconds) is not int or upload_idle_seconds <= 0:
            raise Invalid("Upload inactivity period must be positive")
        if (
            type(inline_transfer_bytes) is not int
            or not INLINE_LIMIT <= inline_transfer_bytes <= MAX_RANGE
        ):
            raise Invalid("Inline transfer budget must be between 256 KiB and 8 MiB")
        self._upload_idle_seconds = upload_idle_seconds
        self._inline_transfer_bytes = inline_transfer_bytes
        self._permissions = frozenset(Permission(p) for p in permissions)
        self._space = namespace_name(namespace)
        self._root = Path(root).resolve()
        self._root.mkdir(mode=0o700, parents=True, exist_ok=True)
        validate_quota(quota_bytes)
        if retention_days is not None and retention_days < 1:
            raise Invalid("Invalid retention")
        if shared_job_group is not None:
            namespace_name(shared_job_group)
            if not database_url:
                raise Invalid("Shared jobs require a PostgreSQL catalog")
        if hybrid and s3 is None:
            raise Invalid("Hybrid storage requires a cloud destination")
        if encryption is not None:
            if s3 is None:
                raise Invalid("The encryption policy requires cloud storage")
            cloud_recovery = True
        if cloud_recovery and s3 is None:
            raise Invalid("Cloud recovery requires an S3 destination")
        self._hybrid = hybrid
        self._remote_writes = s3 is not None and (cloud_recovery or not hybrid)
        self._s3 = s3
        self._import_hosts = frozenset(host.lower() for host in import_hosts)
        self._retention = retention_days
        self._pool = TransferPool(transfer_environment)
        self._local = Objects(self._root, self._space, None, self._pool)
        self._objects = Objects(self._root, self._space, s3, self._pool) if s3 else self._local
        self._objects.encryption = encryption
        identity = self._objects.identity
        local_origin = None
        if hybrid:
            hybrid_identity = self._local.identity + "+" + identity
            if cloud_recovery:
                local_origin = hybrid_identity
            else:
                local_origin = self._local.identity
                identity = hybrid_identity
        self._db = Catalog(
            self._root,
            self._space,
            identity,
            database_url,
            local_origin=local_origin,
            quota=quota_bytes,
            cloud_recovery=cloud_recovery,
            encrypted=encryption is not None,
            on_create=(
                (lambda: require_unprotected(self._objects.op))
                if s3 is not None and encryption is None
                else None
            ),
        )
        if cloud_recovery and s3 is not None:
            from .recovery import Recovery

            try:
                Recovery(self._db, self._objects, s3._object_root(self._space), self._root).open(
                    manage=self.allows(Permission.MANAGE, Permission.READ, Permission.WRITE)
                )
            except Exception:
                self.close()
                raise
        self._cache = Cache(self._root, self._space, cache_bytes) if s3 and cache_bytes else None
        self._replicas = self._root / "replicas" / self._space
        from .admin import Administration
        from .directories import Directories
        from .jobs import TransferJobs
        from .lifecycle import Lifecycle
        from .transfers import Transfers
        from .versions import Versions
        from .watch import Backups

        self.lifecycle = Lifecycle(self)
        self.versions = Versions(self)
        self.directories = Directories(self)
        self.admin = Administration(self)
        self.transfers = Transfers(self)
        self.jobs = TransferJobs(self, shared_job_group)
        self.backups = Backups(self)

    def _provider(self, rec: Record) -> Objects:
        return self._objects if rec.info.remote else self._local

    def close(self) -> None:
        if hasattr(self, "backups"):
            self.backups.close()
        self._pool.close()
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

    def _verify_record(
        self,
        rec: Record,
        *,
        reconcile: bool = False,
        generation: str | None = None,
        payload_verified: bool = False,
    ) -> None:
        # Never hold a SQL writer lock while streaming a large original.
        if not payload_verified:
            self._provider(rec).verify(rec)
        # Another writer may have committed between payload verification and
        # publication. Only an authorized worker can help drain its outbox.
        if reconcile:
            self._require(Permission.MANAGE, Permission.READ, Permission.WRITE)
        with self._db.transaction() if reconcile else self._db.locked() as c:
            self._confirm(c, rec)
            if generation is not None and self._db.generation(c, rec.info.path) != generation:
                raise Conflict("Destination changed during verification")

    def _confirm(self, c: sa.Connection, rec: Record) -> None:
        if self._db.lookup(c, rec.info.path) != rec:
            raise Conflict("File changed during verification")
        if self._db.recovery:
            self._db.recovery.confirm(c, rec)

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

    def set_metadata(
        self,
        path: str,
        metadata: dict[str, str],
        expected_sha256: str,
        *,
        expected_metadata: dict[str, str] | None = None,
    ) -> FileInfo:
        """Replace application-defined string attributes on the specified file."""
        self._require(Permission.READ, Permission.WRITE)
        with self._db.transaction() as c:
            rec = self._db.lookup(c, path)
            if rec.info.sha256 != expected_sha256:
                raise Conflict("Content changed before metadata update")
            if expected_metadata is not None and expected_metadata != rec.info.metadata:
                raise Conflict("Metadata changed before update")
            c.execute(
                files.update()
                .where(self._db.scoped, files.c.path == path)
                .values(meta=metadata_json(metadata))
            )
            self._db.changed(c, files, path)
            return self._db.lookup(c, path).info

    def append(
        self,
        path: str,
        data: bytes,
        expected_sha256: str,
        policy: UploadPolicy = UploadPolicy.VERSIONED,
    ) -> FileInfo:
        """Append under the chosen retention policy and detect concurrent edits."""
        self._require(Permission.READ, Permission.WRITE, Permission.DELETE)
        policy = UploadPolicy(policy)
        if policy == UploadPolicy.CREATE_ONLY:
            raise Conflict("Create-only cannot append to an existing file")
        with self._db.locked() as c:
            rec = self._db.lookup(c, logical(path))
            generation = self._db.generation(c, path)
        if rec.info.sha256 != expected_sha256:
            raise Conflict("File changed before append")
        with tempfile.TemporaryFile(dir=self._root) as source:
            for chunk in self._stream(rec):
                write(source, chunk, self._root)
            write(source, data, self._root)
            source.seek(0)
            return self._save(
                path,
                source,
                Compression.AUTO,
                expected_sha256,
                None,
                generation=generation,
                skip_unchanged=policy == UploadPolicy.SKIP_UNCHANGED,
                latest_only=policy == UploadPolicy.LATEST_ONLY,
            )

    def read_text(self, path: str) -> str:
        """Read a complete UTF-8 document within the configured inline budget."""
        info, raw = self.read_chunk(path, offset=0, length=self._inline_transfer_bytes)
        if info.size > len(raw):
            raise Invalid("Text too large, use chunked download")
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError:
            raise Invalid("Not a UTF-8 file") from None

    def write_text(
        self,
        path: str,
        text: str,
        expected_sha256: str | None = None,
        policy: UploadPolicy = UploadPolicy.VERSIONED,
    ) -> FileInfo:
        """Create UTF-8 text or replace the matching prior revision."""
        data = text.encode()
        policy = UploadPolicy(policy)
        if len(data) > self._inline_transfer_bytes:
            raise Invalid("Use the transfer API for text above the inline budget")
        if expected_sha256 is not None:
            return self.update(path, data, expected_sha256, policy=policy)
        return self.save(path, data)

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

    def _prune_verified(self, rec: Record, generation: str | None) -> None:
        self._require(Permission.READ, Permission.WRITE, Permission.DELETE)
        with self._db.transaction() as c:
            self._confirm(c, rec)
            if generation is None or self._db.generation(c, rec.info.path) != generation:
                raise Conflict("Destination changed before version retention")
            control.get().check()
            self._db.prune_versions(c, rec.lineage, rec.info.sha256)

    def update(
        self,
        path: str,
        data: bytes,
        expected_sha256: str,
        compression: Compression = Compression.AUTO,
        policy: UploadPolicy = UploadPolicy.VERSIONED,
    ) -> FileInfo:
        """Replace an existing revision subject to its digest and a destination fence."""
        policy = UploadPolicy(policy)
        if policy == UploadPolicy.CREATE_ONLY:
            raise Conflict("Create-only cannot update an existing file")
        self._require(Permission.READ, Permission.WRITE)
        with self._db.locked() as c:
            self._destination(c, path, expected_sha256)
            generation = self._db.generation(c, path)
        return self._save(
            path,
            data,
            compression,
            expected_sha256,
            None,
            generation=generation,
            skip_unchanged=policy == UploadPolicy.SKIP_UNCHANGED,
            latest_only=policy == UploadPolicy.LATEST_ONLY,
        )

    def _commit_upload(self, c: sa.Connection, rec: Record, job_id: str, watch: str | None) -> None:
        """Bind the owner and retain a fence until publication and retention finish."""
        if watch:
            self._db.bind_watch(c, rec, watch)
        c.execute(
            job_commits.insert().values(
                space=self._space, id=job_id, revision=self._db.write_token(c, rec)
            )
        )

    def _save(
        self,
        path: str,
        source: bytes | Reader | Reserved | Prepared,
        compression: Compression,
        replace_sha256: str | None,
        transfer_id: str | None,
        *,
        job_id: str | None = None,
        watch: str | None = None,
        baseline: Record | None = None,
        generation: str | None = None,
        work: Path | None = None,
        source_index: list[Block] | None = None,
        skip_unchanged: bool = False,
        latest_only: bool = False,
    ) -> FileInfo:
        self._require(Permission.WRITE)
        if replace_sha256 is not None:
            self._require(Permission.READ)
            if not skip_unchanged:
                self._require(Permission.DELETE)
        logical(path)
        policy = Compression(compression)
        remote = self._remote_writes
        with (
            nullcontext(source)
            if isinstance(source, (Reserved, Prepared))
            else prepare(source, self._root, self._pool) as prepared
        ):
            digest, size = prepared.digest, prepared.size
            if skip_unchanged and replace_sha256 is not None and digest != replace_sha256:
                raise Conflict("Different content at destination")
            ctx = control.get()
            ctx.check()
            if ctx.prepared:
                ctx.prepared(digest)
            key = uuid4().hex
            with self._db.transaction() as c:
                self._destination(c, path, replace_sha256)
                if (baseline and self._db.lookup(c, path) != baseline) or (
                    generation is not None and self._db.generation(c, path) != generation
                ):
                    raise Conflict("Queued destination changed")
                existing = self._db.find_blob(c, digest)
                if existing is None:
                    if transfer_id is None:
                        available = self.admin._quota(c).available_bytes
                        if available is not None and size > available:
                            raise QuotaExceeded("File exceeds available quota")
                    self._db.queue(c, key, 86400, remote)
                envelope = (
                    self._db.envelope(c, existing.key)
                    if existing is not None and self._db.encrypted
                    else None
                )
            # Never keep the writer lock while reading parts or verifying remote content.
            if existing is not None:
                prepared.verify()
                if self._db.recovery or skip_unchanged:
                    info = FileInfo(
                        path,
                        digest,
                        size,
                        existing.stored_size,
                        Codec(existing.codec),
                        False,
                        remote=existing.remote,
                    )
                    rec = Record(info, existing.key, encryption=envelope)
                    self._provider(rec).verify(rec)
                self._pool.reused(size)
            elif isinstance(prepared, Reserved):
                rec = Record(
                    FileInfo(path, digest, size, size, Codec.RAW, False, remote=remote), key
                )
                if self._db.encrypted:
                    stored = size + ((size + BLOCK - 1) // BLOCK) * FRAME_OVERHEAD
                    rec = self._protect_record(
                        replace(rec, info=replace(rec.info, stored_size=stored))
                    )
                index = self._provider(rec).assemble(rec, prepared.stream)
            else:
                rec, index = self._upload(
                    path,
                    prepared.file,
                    digest,
                    size,
                    policy,
                    remote,
                    key,
                    work=work,
                    source_index=source_index,
                )
                prepared.verify()
            if source_index is not None and existing is not None:
                prepared.verify()
            with self._db.transaction() as c:
                ctx.check()
                self._destination(c, path, replace_sha256)
                if (baseline and self._db.lookup(c, path) != baseline) or (
                    generation is not None and self._db.generation(c, path) != generation
                ):
                    raise Conflict("Queued destination changed")
                # Range verification can contact another service. The bytes
                # were checked before taking the catalog writer lock.
                if isinstance(prepared, Prepared) and source_index is None:
                    prepared.verify()
                if transfer_id:
                    self.transfers._commit(c, transfer_id, path, digest, size)
                if existing is None:
                    self._publish_blob(c, rec, index)
                else:
                    current = self._db.find_blob(c, digest)
                    if current is None or current.key != existing.key:
                        raise Conflict("Shared object changed during verification")
                result = self._link(c, path, digest, replace_sha256)
                if transfer_id:
                    self.transfers._published(c, transfer_id, path)
                if job_id:
                    self._commit_upload(c, self._db.lookup(c, path), job_id, watch)
                if latest_only:
                    published = self._db.lookup(c, path)
                    published_generation = self._db.generation(c, path)
        if latest_only:
            self._verify_record(published, generation=published_generation)
            self._prune_verified(published, published_generation)
        return result

    def _upload(
        self,
        path: str,
        raw: IO[bytes],
        digest: str,
        size: int,
        policy: Compression,
        remote: bool,
        key: str,
        *,
        work: Path | None = None,
        source_index: list[Block] | None = None,
    ) -> tuple[Record, list[Block]]:
        if source_index is not None:
            rec = Record(FileInfo(path, digest, size, size, Codec.RAW, False, remote=remote), key)
            return self._send_object(rec, raw, source_index)
        with ExitStack() as stack:
            with self._pool.preparing():
                encoded, codec, length, index = stack.enter_context(
                    encode(raw, size, policy, self._root)
                    if work is None
                    else working_copy(raw, size, policy, self._root, work, digest)
                )
            rec = Record(FileInfo(path, digest, size, length, codec, False, remote=remote), key)
            return self._send_object(rec, encoded, index)

    def _protect_record(self, rec: Record) -> Record:
        policy = self._objects.encryption
        if policy is None:
            return rec
        with self._db.locked() as c:
            key = self._db.envelope(c, rec.key)
            if key is None:
                key, _ = new_key(policy, context("payload envelope", self._space, rec.key))
                self._db.remember_envelope(c, rec.key, key)
        return replace(rec, encryption=key)

    def _send_object(
        self, rec: Record, encoded: IO[bytes], index: list[Block]
    ) -> tuple[Record, list[Block]]:
        protected = self._db.encrypted and rec.info.remote
        stored_index = index
        if protected:
            rec = replace(
                rec,
                info=replace(
                    rec.info, stored_size=rec.info.stored_size + len(index) * FRAME_OVERHEAD
                ),
            )
            stored_index = encrypted_index(index)
        if rec.info.remote and self._s3 and rec.info.stored_size:
            from .multipart import Multipart

            session = Multipart(self, rec, index)
            if session.needed():
                return session.run(encoded, self._s3), stored_index
        if protected:
            rec = self._protect_record(rec)
            with self._objects.encrypted_reader(rec, encoded, index) as reader:
                self._objects.upload(rec, reader)
        else:
            self._provider(rec).upload(rec, encoded)
        return rec, stored_index

    def _publish_blob(self, c: sa.Connection, rec: Record, index: list[Block]) -> None:
        f = rec.info
        if self._db.encrypted and not (f.remote and self._db.envelope(c, rec.key)):
            raise IntegrityError("Cannot publish an unprotected payload in an encrypted namespace")
        if self._db.find_blob(c, f.sha256) is not None:
            return
        self._db.dequeue(c, rec.key)
        self._db.usage(c, f.size)
        self._store_index(c, rec, index)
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

    def _store_index(self, c: sa.Connection, rec: Record, index: list[Block]) -> None:
        store_index(c, self._space, rec.key, index)
        if rec.info.remote and self._db.recovery is not None:
            self._db.recovery.register_index(c, rec.key, index)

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
            self._db.changed(c, files, path)
            c.execute(
                files.update()
                .where(self._db.scoped, files.c.path == path)
                .values(digest=digest, watch_token=None)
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
        if self._db.recovery and rec.info.remote:
            self._db.recovery.ensure_index(rec)
        return rec.info, self._provider(rec).part(
            rec, offset, min(length, rec.info.size - offset), self._db.engine, self._space
        )

    def download(self, path: str, destination: Path) -> FileInfo:
        """Atomically publish a verified download at a host-selected, unused path."""
        rec = self._record(path)
        from .download import download

        download(self, rec, destination)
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
                files.update()
                .where(self._db.scoped, files.c.path == path)
                .values(path=destination, watch_token=None)
            )
            self._db.changed(c, files, path, destination)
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
            self._db.changed(c, files, path)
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
                    if row.remote:
                        from .multipart import abort

                        abort(c, self, key)
                        if self._db.recovery:
                            self._db.recovery.remove_index(c, key)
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
                    c.execute(
                        crypto_objects.delete().where(
                            crypto_objects.c.space == self._space,
                            crypto_objects.c.key == key,
                        )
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
