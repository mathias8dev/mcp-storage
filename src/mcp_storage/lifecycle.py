"""Verified tier transitions and individually revocable materialized downloads."""

import hashlib
import os
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO
from uuid import uuid4

import sqlalchemy as sa

from .catalog import Record, blobs, garbage
from .model import (
    Codec,
    Compression,
    Conflict,
    FileInfo,
    IntegrityError,
    Invalid,
    Missing,
    Permission,
)
from .payload import consume, encode, store_index
from .schema import blocks, shares

if TYPE_CHECKING:
    from .storage import Storage


@dataclass(frozen=True)
class Share:
    share_id: str
    url: str
    expires_at: int


@dataclass(frozen=True)
class Export:
    file: FileInfo
    download: Share


class Lifecycle:
    def __init__(self, storage: "Storage"):
        self.s = storage

    def _local_path(self, rec: Record) -> Path:
        return self.s._replicas / rec.key

    @contextmanager
    def verified_replica(self, rec: Record) -> Iterator[BinaryIO]:
        with self._local_path(rec).open("rb") as src:
            if hashlib.file_digest(src, "sha256").hexdigest() != rec.info.sha256:
                raise IntegrityError("Corrupt hydrated copy, evict it and retry")
            src.seek(0)
            yield src

    def local_stream(self, rec: Record) -> Iterator[bytes]:
        with self.verified_replica(rec) as src:
            yield from consume(src)

    def hydrate(self, path: str) -> FileInfo:
        """Pin a verified original locally. The cloud object remains authoritative."""
        s = self.s
        s._require(Permission.READ, Permission.WRITE)
        rec = s._record(path)
        if not rec.info.remote:
            raise Invalid("The original is already local")
        s._replicas.mkdir(mode=0o700, parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=s._replicas, delete_on_close=False) as out:
            for chunk in s._objects.stream(rec):
                out.write(chunk)
            out.flush()
            os.fsync(out.fileno())
            out.close()
            with s._db.transaction() as c:
                if s._db.lookup(c, path).key != rec.key:
                    raise Conflict("File changed during hydration")
                os.replace(out.name, self._local_path(rec))
        return rec.info

    def evict(self, path: str) -> FileInfo:
        """Verify remote content before releasing the replica and its cache entry."""
        s = self.s
        s._require(Permission.READ, Permission.WRITE)
        rec = s._record(path)
        if not rec.info.remote:
            raise Invalid("Cannot evict the only copy")
        for _ in s._objects.stream(rec):
            pass
        self._local_path(rec).unlink(missing_ok=True)
        if s._cache:
            s._cache.evict(rec.key)
        return rec.info

    def offload(self, path: str) -> FileInfo:
        """Publish a verified cloud copy before releasing local content shared by this digest."""
        s = self.s
        s._require(Permission.READ, Permission.WRITE)
        if not s.cloud:
            raise Invalid("No cloud destination configured")
        rec = s._record(path)
        if rec.info.remote:
            return self.evict(path)
        mode = {
            Codec.RAW: Compression.NONE,
            Codec.XZ: Compression.ARCHIVE,
            Codec.ZSTD: Compression.FAST,
        }[rec.info.codec]
        return self._rewrite(rec, mode, True)

    def compress(self, path: str, compression: Compression = Compression.ARCHIVE) -> FileInfo:
        """Re-encode the shared representation. Every reference retains its digest."""
        self.s._require(Permission.READ, Permission.MANAGE)
        rec = self.s._record(path)
        return self._rewrite(rec, Compression(compression), rec.info.remote)

    def _rewrite(self, rec: Record, mode: Compression, remote: bool) -> FileInfo:
        s = self.s
        db = s._db
        f = rec.info
        key = uuid4().hex
        with tempfile.TemporaryFile(dir=s._root) as raw:
            for chunk in s._provider(rec).stream(rec):
                raw.write(chunk)
            raw.seek(0)
            with db.transaction() as c:
                db.queue(c, key, 86400, remote)
            with encode(raw, f.size, mode, s._root) as (encoded, codec, length, index):
                new = Record(
                    FileInfo(
                        f.path, f.sha256, f.size, length, codec, f.archived, f.metadata, remote
                    ),
                    key,
                    rec.lineage,
                )
                s._provider(new).upload(new, encoded)
        with db.transaction() as c:
            if db.lookup(c, f.path).key != rec.key:
                raise Conflict("File changed during transfer")
            db.dequeue(c, key)
            store_index(c, s._space, key, index)
            c.execute(
                blobs.update()
                .where(blobs.c.space == s._space, blobs.c.key == rec.key)
                .values(key=key, codec=codec.value, stored_size=length, remote=remote)
            )
            db.queue(c, rec.key, 3600 if f.remote else 0, f.remote)
            result = db.lookup(c, f.path).info
        if not f.remote:
            # Release only after the new catalog pointer has committed. GC can retry a crash.
            with db.transaction() as c:
                if not db.backup_reading(c) and c.scalar(
                    sa.select(garbage.c.key).where(
                        garbage.c.space == s._space, garbage.c.key == rec.key
                    )
                ):
                    s._local.remove(rec.key)
                    c.execute(
                        blocks.delete().where(blocks.c.key == rec.key, blocks.c.space == s._space)
                    )
                    db.dequeue(c, rec.key)
        self._local_path(rec).unlink(missing_ok=True)
        return result

    def share(self, path: str, seconds: int = 300) -> Share:
        """Create an independent temporary original for sharing, including XZ and Zstd files."""
        self.s._require(Permission.READ, Permission.SHARE)
        return self._share(self.s._record(path), seconds)

    def export(self, path: str, expected_sha256: str, seconds: int = 300) -> Export:
        """Export a specific revision with metadata and a revocable URL to its original bytes."""
        self.s._require(Permission.READ, Permission.SHARE)
        rec = self.s._record(path)
        if rec.info.sha256 != expected_sha256:
            raise Conflict("File changed before export")
        return Export(rec.info, self._share(rec, seconds))

    def _share(self, rec: Record, seconds: int) -> Share:
        s = self.s
        path = rec.info.path
        if not s.cloud or not 1 <= seconds <= 3600:
            raise Invalid("Sharing requires cloud storage and a lifetime of 1–3600 seconds")
        key = uuid4().hex
        with s._db.transaction() as c:
            s._db.queue(c, key, 86400, True)
        f = rec.info
        raw = Record(FileInfo(path, f.sha256, f.size, f.size, Codec.RAW, False, remote=True), key)
        with tempfile.TemporaryFile(dir=s._root) as src:
            for chunk in s._provider(rec).stream(rec):
                src.write(chunk)
            src.seek(0)
            s._objects.upload(raw, src)
        url = s._objects.signed_url(raw, seconds)
        expires = int(time.time()) + seconds
        with s._db.transaction() as c:
            if s._db.lookup(c, path) != rec:
                raise Conflict("File changed during sharing")
            s._db.dequeue(c, key)
            s._db.queue(c, key, seconds, True)
            c.execute(
                shares.insert().values(
                    space=s._space, id=key, lineage=rec.lineage, expires=expires, size=f.size
                )
            )
        return Share(key, url, expires)

    def revoke(self, share_id: str) -> dict[str, bool]:
        """Remove only this temporary download. Previously downloaded bytes cannot be recalled."""
        s = self.s
        s._require(Permission.SHARE)
        with s._db.transaction() as c:
            match = sa.and_(shares.c.space == s._space, shares.c.id == share_id)
            if not c.scalar(sa.select(shares.c.id).where(match)):
                raise Missing("No such share")
            s._objects.remove(share_id)
            c.execute(shares.delete().where(match))
            s._db.dequeue(c, share_id)
        return {"revoked": True}
