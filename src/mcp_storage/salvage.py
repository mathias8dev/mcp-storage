"""Read-only disaster recovery. No source SQL database or writable bucket required."""

import hashlib
import os
import tempfile
from dataclasses import dataclass, replace
from functools import partial
from pathlib import Path

import opendal
import sqlalchemy as sa

from .adaptive import control
from .cloud_tree import CloudTree, encode
from .encryption import EncryptionPolicy, KeyUnavailable, open_archive, require_unprotected
from .model import S3, Codec, Conflict, FileInfo, IntegrityError, logical, namespace_name
from .payload import Objects, store_index
from .recovery import Kind, Recovery, Reference
from .staging import write
from .storage import Storage


@dataclass(frozen=True)
class SalvageReport:
    recovered: int
    distinct_blobs: int
    rejected: int
    checksum_matches: bool
    report: Path


class CloudRecovery:
    """Trusted host access to one namespace, independent of the primary catalog."""

    def __init__(self, *, namespace: str, s3: S3, encryption: EncryptionPolicy | None = None):
        self.space = namespace_name(namespace)
        self.objects = Objects(Path("."), self.space, s3)
        self.objects.encryption = encryption
        self.tree = CloudTree(
            self.objects.op, s3._object_root(self.space), self.space, self.objects.pool
        )
        try:
            if encryption is None:
                require_unprotected(self.objects.op)
            else:
                self.tree.cipher = open_archive(
                    self.objects.op, self.space, encryption, create=False
                )
        except BaseException:
            self.close()
            raise

    def __enter__(self) -> "CloudRecovery":
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def close(self) -> None:
        self.objects.pool.close()

    def restore_file(
        self,
        path: str,
        destination: Path,
        *,
        expected_sha256: str | None = None,
        version_id: str | None = None,
    ) -> FileInfo:
        """Restore one verified original to an unused path without enumerating the tree."""
        logical(path)
        key = (
            self.tree.key(Kind.HISTORY, version_id)
            if version_id is not None
            else self.tree.key(Kind.FILE, path)
        )
        marker = self.tree.current(repair=False)
        if marker is None and expected_sha256 is None:
            raise IntegrityError("Missing recovery state requires an independent digest")
        raw = self.tree.read(key)
        ref = Reference.parse(self.tree, key, raw)
        rec = ref.record
        if (
            rec is None
            or ref.path != path
            or (expected_sha256 is not None and rec.info.sha256 != expected_sha256)
        ):
            raise Conflict("Unexpected recovery revision")
        if os.path.lexists(destination):
            raise FileExistsError(destination)
        with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
            partial = Path(tmp) / "original"
            try:
                with partial.open("xb") as out:
                    for chunk in self.objects.stream(rec):
                        write(out, chunk, partial.parent)
                    out.flush()
                    os.fsync(out.fileno())
            except opendal.exceptions.NotFound:
                raise IntegrityError("Missing recovery payload") from None
            if self.tree.read(key) != raw or self.tree.current(repair=False) != marker:
                raise Conflict("Cloud reference changed during recovery")
            control.get().check()
            os.link(partial, destination)
        return rec.info

    def salvage(self, root: Path) -> SalvageReport:
        """Extract intact entries into a new, offline SDK root and record every rejection."""
        marker = self.tree.current(repair=False)
        root.mkdir(mode=0o700, exist_ok=False)
        report = root / "salvage.jsonl"
        recovered = distinct = rejected = checksum = 0
        local = Storage(root, namespace=self.space)
        try:
            target = Recovery(local._db, local._local, self.tree.root, root)
            with report.open("xb") as log:
                for key in self.tree.iter_keys():
                    control.get().check()
                    try:
                        raw = self.tree.read(key)
                        checksum ^= int(hashlib.sha256(raw).hexdigest(), 16)
                        ref = Reference.parse(self.tree, key, raw)
                        original = ref.record
                        if original is not None and original.encryption is not None:
                            info = replace(
                                original.info,
                                stored_size=original.info.size,
                                codec=Codec.RAW,
                                remote=False,
                            )
                            ref = replace(ref, record=replace(original, info=info, encryption=None))
                        with local._db.locked() as c:
                            added = target.insert(c, ref, local=True)
                            if added:
                                assert ref.record is not None and original is not None
                                rec = ref.record
                                try:
                                    if original.encryption is not None:
                                        index = local._local.assemble(
                                            rec, partial(self.objects.stream, original)
                                        )
                                        store_index(c, self.space, rec.key, index)
                                    else:
                                        meta = self.objects.op.stat(rec.key)
                                        if meta.content_length != rec.info.stored_size:
                                            raise IntegrityError("Stored size differs from catalog")
                                        with self.objects.op.open(rec.key, "rb") as src:
                                            local._local.import_encoded(rec, src, root)
                                        target.reindex(c, rec)
                                except BaseException:
                                    local._local.remove(rec.key)
                                    raise
                        recovered += 1
                        distinct += int(added)
                    except (
                        IntegrityError,
                        KeyUnavailable,
                        Conflict,
                        sa.exc.IntegrityError,
                        opendal.exceptions.NotFound,
                    ) as exc:
                        rejected += 1
                        log.write(encode(dict(key=key, error=type(exc).__name__)) + b"\n")
                if self.tree.current(repair=False) != marker:
                    raise Conflict("Cloud tree changed during salvage. Discard this output")
                matches = marker == f"{checksum:064x}"
                log.write(
                    encode(
                        dict(
                            recovered=recovered,
                            distinct_blobs=distinct,
                            rejected=rejected,
                            checksum_matches=matches,
                        )
                    )
                    + b"\n"
                )
                return SalvageReport(recovered, distinct, rejected, matches, report)
        finally:
            local.close()
