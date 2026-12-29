"""Verified tier transitions and individually revocable materialized downloads."""

import hashlib
import json
import os
import stat
import tempfile
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO
from uuid import uuid4

import sqlalchemy as sa

from .adaptive import control
from .catalog import Record, blobs, garbage
from .model import (
    Codec,
    Compression,
    Conflict,
    FileInfo,
    Forbidden,
    IntegrityError,
    Invalid,
    Missing,
    Permission,
)
from .payload import consume
from .schema import blocks, shares
from .staging import identity, write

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
        from .download import download

        download(s, rec, self._local_path(rec), replica=True)
        return rec.info

    @contextmanager
    def _release_guard(
        self, rec: Record, checked: str | None = None, *, watch: tuple[str, str] | None = None
    ) -> Iterator[None]:
        s = self.s
        recovery = s._db.recovery
        if recovery:
            with s._db.locked() as c:
                s._confirm(c, rec)
                marker = recovery.checkpoint(c)
            if checked is None:
                recovery.check_tree(marker)
            elif checked != marker:
                raise Conflict("Cloud tree changed during batch release")
        s._objects.verify(rec)
        with s._db.locked() as c:
            s._confirm(c, rec)
            if recovery and recovery.checkpoint(c) != marker:
                raise Conflict("Cloud tree changed during verification")
            if recovery and not recovery.quota_matches(c):
                raise IntegrityError("Unconfirmed recovery quota")
            if watch is not None and not s._db.watch_owner(c, rec, *watch):
                raise Conflict("Watch no longer owns the destination")
            control.get().check()
            yield

    def _batch_marker(self) -> str | None:
        self.s._require(Permission.READ)
        recovery = self.s._db.recovery
        if not recovery:
            return None
        with self.s._db.locked() as c:
            marker = recovery.checkpoint(c)
        recovery.check_tree(marker)
        return marker

    def evict_many(self, paths: list[str]) -> list[FileInfo]:
        self.s._require(Permission.READ, Permission.WRITE)
        if not paths:
            return []
        marker = self._batch_marker()
        return [self._evict(path, marker) for path in paths]

    def release_sources(self, items: list[tuple[str, Path, str]]) -> list[FileInfo]:
        """Process path, original and expected digest triples under a common checkpoint."""
        self.s._require(Permission.MANAGE, Permission.READ, Permission.DELETE)
        if not items:
            return []
        marker = self._batch_marker()
        return [self._release(path, source, digest, marker) for path, source, digest in items]

    def release_verified(
        self, path: str, expected_sha256: str, release: Callable[[], None]
    ) -> FileInfo:
        """Run a host-owned conditional removal under a verified recovery checkpoint."""
        self.s._require(Permission.READ, Permission.MANAGE, Permission.DELETE)
        rec = self.s._record(path)
        if not self.s._db.recovery or not rec.info.remote or rec.info.archived:
            raise Invalid("Release requires an active recoverable remote file")
        if rec.info.sha256 != expected_sha256:
            raise Conflict("Cloud revision changed")
        with self._release_guard(rec):
            release()
        return rec.info

    def release_source(self, path: str, source: Path, *, expected_sha256: str) -> FileInfo:
        return self._release(path, source, expected_sha256, None)

    @property
    def _release_log(self) -> Path:
        return self.s._root / "releases" / self.s._space

    def _register_release(self, rec: Record, marked: Path, info: os.stat_result) -> Path:
        ledger = self._release_log
        ledger.mkdir(mode=0o700, exist_ok=True, parents=True)
        record = ledger / (uuid4().hex + ".json")
        payload = {
            "path": rec.info.path,
            "digest": rec.info.sha256,
            "revision": rec.revision(),
            "marked": os.fspath(marked),
            "identity": identity(info)[:-1],
        }
        try:
            with record.open("x", encoding="utf-8") as file:
                json.dump(payload, file, ensure_ascii=True)
                file.flush()
                os.fsync(file.fileno())
            if os.name == "posix":
                fd = os.open(ledger, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
        except BaseException:
            record.unlink(missing_ok=True)
            raise
        return record

    def _resume_release(self, journal: Path) -> None:
        # A live release holds this lock from the journal write through unlink.
        with self.s._db.locked():
            try:
                entry = json.loads(journal.read_text(encoding="utf-8"))
            except FileNotFoundError:
                return
            claimed = Path(entry["marked"])
            if (
                not claimed.is_absolute()
                or claimed.name != "original"
                or not (claimed.parent.name.startswith(".mcs-release-"))
            ):
                raise IntegrityError("Invalid source release record")
            if not os.path.lexists(claimed):
                if claimed.parent.is_dir() and not claimed.parent.is_symlink():
                    claimed.parent.rmdir()
                journal.unlink()
                return
        rec = self.s._record(entry["path"])
        if rec.revision() != entry["revision"] or rec.info.sha256 != entry["digest"]:
            raise Conflict("Cloud revision changed after an interrupted release")
        info = claimed.lstat()
        if (
            claimed.resolve() != claimed
            or not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or identity(info)[:-1] != tuple(entry["identity"])
        ):
            raise Conflict("Interrupted release contains a different original")
        with claimed.open("rb") as file:
            if identity(os.fstat(file.fileno())) != identity(info) or (
                hashlib.file_digest(file, "sha256").hexdigest() != rec.info.sha256
            ):
                raise Conflict("Interrupted release no longer matches the backup")
            with self._release_guard(rec):
                if not journal.exists():
                    return
                if identity(claimed.lstat()) != identity(info):
                    raise Conflict("Interrupted release was changed concurrently")
                claimed.unlink()
                claimed.parent.rmdir()
                journal.unlink()

    def _reconcile_releases(self, limit: int) -> None:
        if not self.s._db.recovery or not self.s.allows(
            Permission.MANAGE, Permission.READ, Permission.DELETE
        ):
            return
        failure = None
        journals = []
        for journal in self._release_log.glob("*.json"):
            with suppress(FileNotFoundError):
                journals.append((journal.stat().st_mtime_ns, journal))
        for _, journal in sorted(journals)[:limit]:
            try:
                self._resume_release(journal)
            except Exception as exc:
                if isinstance(exc, FileNotFoundError) and not journal.exists():
                    continue
                # Let independent pending releases advance on the next pass.
                with suppress(FileNotFoundError):
                    os.utime(journal)
                if failure is None:
                    failure = exc
        if failure is not None:
            raise failure

    def _release(
        self,
        path: str,
        source: Path,
        expected_sha256: str,
        checked: str | None,
        *,
        before_release: Callable[[Record, os.stat_result], None] | None = None,
        watch: tuple[str, str] | None = None,
    ) -> FileInfo:
        """Release one explicitly selected host file after checking both copies."""
        s = self.s
        s._require(Permission.MANAGE, Permission.READ, Permission.DELETE)
        rec = s._record(path)
        if not s._db.recovery or not rec.info.remote:
            raise Invalid("Releasing an original requires cloud recovery")
        if rec.info.sha256 != expected_sha256 or rec.info.archived:
            raise Conflict("Expected the current active revision")
        source = source.parent.resolve(strict=True) / source.name
        if source.is_relative_to(s._root):
            raise Invalid("Expected an external source outside the private storage root")
        info = source.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise Invalid("Expected an unlinked regular source file")
        with source.open("rb") as src:
            if identity(os.fstat(src.fileno())) != identity(info):
                raise Conflict("Source replaced before verification")
            if (
                info.st_size != rec.info.size
                or hashlib.file_digest(src, "sha256").hexdigest() != expected_sha256
            ):
                raise Conflict("Source contents differ from backup")
            with self._release_guard(rec, checked, watch=watch):
                if before_release:
                    before_release(rec, info)
                if identity(source.lstat()) != identity(info) or identity(
                    os.fstat(src.fileno())
                ) != identity(info):
                    raise Conflict("Source changed during verification")
                # Claim the name before unlinking, then compare the claimed inode to
                # the still-open original. Never unlink a concurrent replacement.
                folder = Path(tempfile.mkdtemp(prefix=".mcs-release-", dir=source.parent))
                claimed = folder / "original"
                journal = None
                try:
                    journal = self._register_release(rec, claimed, info)
                    source.rename(claimed)
                    try:
                        moved = claimed.lstat()
                        if (
                            identity(moved)[:-1] != identity(info)[:-1]
                            or moved.st_nlink != 1
                            or identity(moved) != identity(os.fstat(src.fileno()))
                        ):
                            raise Conflict("Source replaced at release")
                        claimed.unlink()
                    except BaseException:
                        try:
                            os.link(claimed, source, follow_symlinks=False)
                            claimed.unlink()
                        except OSError:
                            raise Conflict(f"Source retained at {claimed}") from None
                        raise
                finally:
                    if not os.path.lexists(claimed):
                        folder.rmdir()
                        if journal is not None:
                            journal.unlink(missing_ok=True)
        return rec.info

    def evict(self, path: str) -> FileInfo:
        """Verify remote content before releasing the replica and its cache entry."""
        return self._evict(path, None)

    def _evict(self, path: str, checked: str | None) -> FileInfo:
        s = self.s
        s._require(Permission.READ, Permission.WRITE)
        rec = s._record(path)
        if not rec.info.remote:
            raise Invalid("Cannot evict the only copy")
        with self._release_guard(rec, checked):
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
        return self._rewrite(rec, None, True)

    def compress(self, path: str, compression: Compression = Compression.ARCHIVE) -> FileInfo:
        """Re-encode the shared representation. Every reference retains its digest."""
        self.s._require(Permission.READ, Permission.MANAGE)
        rec = self.s._record(path)
        return self._rewrite(rec, Compression(compression), rec.info.remote)

    def _rewrite(self, rec: Record, mode: Compression | None, remote: bool) -> FileInfo:
        s = self.s
        db = s._db
        f = rec.info
        key = uuid4().hex
        with db.transaction() as c:
            db.queue(c, key, 86400, remote)
        if mode is None:
            # Offload the immutable representation without an extra raw or encoded copy.
            index = list(s._local.verified_blocks(rec))
            with s._local.open_local(rec) as encoded:
                new, index = s._send_object(
                    Record(replace(f, remote=True), key, rec.lineage), encoded, index
                )
        elif not f.remote and f.codec == Codec.RAW:
            with s._local.open_local(rec) as raw:
                new, index = s._upload(f.path, raw, f.sha256, f.size, mode, remote, key)
        else:
            with tempfile.TemporaryFile(dir=s._root) as raw:
                for chunk in s._provider(rec).stream(rec):
                    write(raw, chunk, s._root)
                raw.seek(0)
                new, index = s._upload(f.path, raw, f.sha256, f.size, mode, remote, key)
        key, codec, length = new.key, new.info.codec, new.info.stored_size
        with db.transaction() as c:
            control.get().check()
            if db.lookup(c, f.path).key != rec.key:
                raise Conflict("File changed during transfer")
            db.dequeue(c, key)
            s._store_index(c, new, index)
            c.execute(
                blobs.update()
                .where(blobs.c.space == s._space, blobs.c.key == rec.key)
                .values(key=key, codec=codec.value, stored_size=length, remote=remote)
            )
            if db.recovery:
                db.recovery.reencoded(c, f.sha256)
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
        if s._db.encrypted:
            raise Forbidden("Use an authenticated download for an encrypted namespace")
        if not s.cloud or not 1 <= seconds <= 3600:
            raise Invalid("Sharing requires cloud storage and a lifetime of 1–3600 seconds")
        key = uuid4().hex
        with s._db.transaction() as c:
            s._db.queue(c, key, 86400, True)
        f = rec.info
        raw = Record(FileInfo(path, f.sha256, f.size, f.size, Codec.RAW, False, remote=True), key)
        if not f.remote and f.codec == Codec.RAW:
            with s._local.open_local(rec) as src:
                s._objects.upload(raw, src)
        else:
            with tempfile.TemporaryFile(dir=s._root) as src:
                for chunk in s._provider(rec).stream(rec):
                    write(src, chunk, s._root)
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
