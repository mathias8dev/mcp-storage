"""Incremental publication and cold rebuild for cloud-only namespaces."""

import hashlib
import json
import struct
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass
from enum import StrEnum
from itertools import batched
from pathlib import Path
from typing import IO, Any, BinaryIO

import opendal
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql, sqlite

from .adaptive import TRANSIENT, Deferred, InFlight, control
from .catalog import Catalog, Record, blobs, files, spaces
from .cloud_tree import CloudTree, checked_hex, decode, encode
from .encryption import BOOTSTRAP, FRAME_OVERHEAD, WrappedKey, open_archive
from .model import (
    Codec,
    Conflict,
    FileInfo,
    Forbidden,
    IntegrityError,
    Invalid,
    StorageError,
    logical,
    metadata_json,
)
from .payload import BLOCK, Block, Objects, consume, store_index
from .schema import (
    blocks,
    cloud_indexes,
    crypto_objects,
    folders,
    history,
    policy,
    quota_pending,
    recovery_state,
    references,
)

_QUOTA = "_mcs/operations/v1/quota"
_RANGE_RECORD = struct.Struct(">QI32s")


class Kind(StrEnum):
    FILE = "files"
    FOLDER = "folders"
    HISTORY = "history"


@dataclass(frozen=True)
class Reference:
    kind: Kind
    name: str
    path: str
    record: Record | None
    created: int = 0
    removed: bool = False
    index: str | None = None
    watch_token: str | None = None

    @classmethod
    def parse(cls, tree: CloudTree, key: str, raw: bytes) -> "Reference":
        try:
            row = decode(raw)
            kind = Kind(row["kind"])
            path = logical(row["path"])
            name = checked_hex(row["id"], 32) if kind == Kind.HISTORY else path
            if row["space"] != tree.space or tree.key(kind, name) != key:
                raise IntegrityError("Cloud reference outside its expected location")
            if kind == Kind.FOLDER:
                return cls(kind, name, path, None)
            digest = checked_hex(row["digest"])
            blob = checked_hex(row["key"], 32)
            lineage = checked_hex(row["lineage"], 32)
            codec = Codec(row["codec"])
            if (
                any(
                    type(row[k]) is not int or not 0 <= row[k] < 2**63
                    for k in ("size", "stored_size")
                )
                or not isinstance(row["archived"], bool)
                or not isinstance(row["metadata"], dict)
            ):
                raise IntegrityError("Invalid cloud file attributes")
            metadata_json(row["metadata"])
            info = FileInfo(
                path,
                digest,
                row["size"],
                row["stored_size"],
                codec,
                row["archived"],
                row["metadata"],
                True,
            )
            envelope = WrappedKey.parse(row["encryption"]) if "encryption" in row else None
            if (tree.cipher is not None) != (envelope is not None):
                raise IntegrityError("Cloud payload differs from the namespace encryption policy")
            rec = Record(info, blob, lineage, envelope)
            index = checked_hex(row["index"]) if "index" in row else None
            if kind != Kind.HISTORY:
                return cls(
                    kind,
                    name,
                    path,
                    rec,
                    index=index,
                    watch_token=checked_hex(row["watch_token"]) if "watch_token" in row else None,
                )
            if (
                type(row["created"]) is not int
                or not 0 <= row["created"] < 2**63
                or not isinstance(row["removed"], bool)
            ):
                raise IntegrityError("Invalid cloud revision")
            return cls(kind, name, path, rec, row["created"], row["removed"], index)
        except (TypeError, KeyError, ValueError, AttributeError, Invalid):
            raise IntegrityError("Invalid cloud reference") from None


KINDS = {files: Kind.FILE, folders: Kind.FOLDER, history: Kind.HISTORY}


class Recovery:
    def __init__(self, db: Catalog, objects: Objects, root: str, work_dir: Path):
        self._checks: InFlight[None] = InFlight()
        self._indexes: InFlight[None] = InFlight()
        self.db = db
        self.space = db.space
        self.objects = objects
        self.tree = CloudTree(objects.op, root, self.space, objects.pool)
        self.work_dir = work_dir
        self.tree.work_dir = work_dir
        self.scope = references.c.space == self.space
        self.state = recovery_state.c.space == self.space

    def open(self, *, manage: bool) -> None:
        with self.db.locked() as c:
            local = c.execute(sa.select(recovery_state).where(self.state)).first()
            if local is None and not manage:
                raise Forbidden("Enabling or rebuilding cloud recovery requires management access")
            if local and not manage and (self.pending(c) or local.checksum is None):
                raise Forbidden("Pending cloud publication requires management access on startup")
            if self.objects.encryption is not None:
                self.tree.cipher = open_archive(
                    self.objects.op,
                    self.space,
                    self.objects.encryption,
                    create=manage and local is None,
                )
            remote = self.tree.current(repair=manage)
            if local is None:
                self._initialize(c, remote)
            elif local.checksum is not None and not self.pending(c) and local.checksum != remote:
                raise Conflict("Cloud and catalog differ. Rebuild into an empty catalog")
            if local and local.checksum != local.ownership_checksum:
                self._reconcile_ownership(c)
                c.execute(
                    recovery_state.update()
                    .where(self.state)
                    .values(ownership_checksum=local.checksum)
                )
            if not self._quota_pending(c) and not self.quota_matches(c):
                if self.objects.op.exists(_QUOTA):
                    raise Conflict("Cloud and catalog quotas differ. Rebuild into an empty catalog")
                if not manage:
                    raise Forbidden("Quota migration requires management access")
                self.stage_quota(c)
            self.db.recovery = self
        with self.db.locked() as c:
            self.flush(c)

    def _reconcile_ownership(self, c: sa.Connection) -> None:
        # A writer predating watch ownership can update the cloud fingerprint
        # while leaving an unknown column untouched in the warm SQL catalog.
        # Remove only tokens proven absent in that exact committed projection.
        query = self.query(files).where(files.c.watch_token != "", ~references.c.dirty)
        for rows in c.execute(query.execution_options(yield_per=200)).mappings().partitions(200):
            stale = []
            for row in rows:
                item = self.describe(files, row)
                del item["watch_token"]
                if hashlib.sha256(encode(item)).hexdigest() == row["fingerprint"]:
                    stale.append(row["name"])
            if stale:
                c.execute(
                    files.update()
                    .where(files.c.space == self.space, files.c.path.in_(stale))
                    .values(watch_token=None)
                )

    def _initialize(self, c: sa.Connection, remote: str | None) -> None:
        occupied = any(
            c.scalar(sa.select(sa.exists().where(t.c.space == self.space)))
            for t in (files, folders, history, blobs)
        )
        if remote is not None:
            if occupied:
                raise Conflict("Refusing to merge independent catalogs")
            self._rebuild(c, remote)
            key = _QUOTA
            if self.objects.op.exists(key):
                saved = decode(self.tree.read(key))
                quota = saved.get("limit_bytes")
                if (
                    saved.get("namespace") != self.space
                    or "limit_bytes" not in saved
                    or (quota is not None and (type(quota) is not int or not 0 <= quota < 2**63))
                ):
                    raise IntegrityError("Invalid recovered quota")
                state = c.execute(sa.select(policy).where(policy.c.space == self.space)).one()
                if state.quota is not None and state.quota != quota:
                    raise Conflict("Configured quota differs from recovery policy")
                if quota is not None and state.used > quota:
                    raise Conflict("Recovered quota excludes retained data")
                c.execute(policy.update().where(policy.c.space == self.space).values(quota=quota))
            elif self.tree.operation_required(key):
                raise IntegrityError("Missing recovery quota")
        else:
            # A bare UUID cannot identify the original filename. Do not silently
            # replace an existing namespace with an empty index after volume loss.
            prefix = "_mcs/" if occupied else "/"
            if any(
                not entry.path.endswith("/") and (entry.path != BOOTSTRAP or not self.db.encrypted)
                for entry in self.objects.op.list(prefix, recursive=True)
            ):
                raise Conflict("Missing recovery state. Open the original catalog first")
            self._verify(c)
            for table in KINDS:
                name = table.c.id if table is history else table.c.path
                self.mark(c, table, sa.select(name).where(table.c.space == self.space))
        c.execute(
            recovery_state.insert().values(
                space=self.space, checksum=remote, ownership_checksum=remote
            )
        )
        c.execute(
            spaces.update()
            .where(spaces.c.space == self.space)
            .values(version=4 if self.db.encrypted else 3, backend=self.db.backend)
        )

    def stage_quota(self, c: sa.Connection) -> None:
        insert = postgresql.insert if self.db.pg else sqlite.insert
        c.execute(insert(quota_pending).values(space=self.space).on_conflict_do_nothing())

    def _quota_pending(self, c: sa.Connection) -> bool:
        return bool(c.scalar(sa.select(sa.exists().where(quota_pending.c.space == self.space))))

    def _quota_record(self, c: sa.Connection) -> bytes:
        limit = c.scalar(sa.select(policy.c.quota).where(policy.c.space == self.space))
        return encode({"namespace": self.space, "limit_bytes": limit})

    def quota_matches(self, c: sa.Connection) -> bool:
        expected = self._quota_record(c)
        if not self.objects.op.exists(_QUOTA):
            return expected == encode(
                {"namespace": self.space, "limit_bytes": None}
            ) and not self.tree.operation_required(_QUOTA)
        try:
            return self.tree.read(_QUOTA) == expected
        except (IntegrityError, opendal.exceptions.NotFound):
            return False

    def repair_missing_quota(self, c: sa.Connection) -> bool:
        if self.objects.op.exists(_QUOTA):
            return False
        control.get().check()
        self.tree.publish_operation(_QUOTA, self._quota_record(c), if_not_exists=True)
        return self.quota_matches(c)

    def publish_quota(self, c: sa.Connection) -> None:
        self.tree.publish_operation(_QUOTA, self._quota_record(c))
        if not self.quota_matches(c):
            raise IntegrityError("Quota publication pending")
        c.execute(quota_pending.delete().where(quota_pending.c.space == self.space))

    def mark(
        self, c: sa.Connection, table: sa.Table, names: tuple[str, ...] | sa.Select[Any]
    ) -> None:
        """Coalesce changes in the committing transaction, including old and new names."""
        insert = postgresql.insert if self.db.pg else sqlite.insert
        stmt = insert(references)
        if isinstance(names, tuple):
            if not names:
                return
            rows = [dict(space=self.space, kind=KINDS[table], name=n, dirty=True) for n in names]
            c.execute(
                stmt.on_conflict_do_update(
                    index_elements=["space", "kind", "name"], set_={"dirty": True}
                ),
                rows,
            )
        else:
            source = names.with_only_columns(
                sa.literal(self.space),
                sa.literal(KINDS[table]),
                *names.selected_columns,
                sa.true(),
                maintain_column_froms=True,
            )
            c.execute(
                stmt.from_select(["space", "kind", "name", "dirty"], source).on_conflict_do_update(
                    index_elements=["space", "kind", "name"], set_={"dirty": True}
                )
            )

    def reencoded(self, c: sa.Connection, digest: str) -> None:
        for table, name in ((files, files.c.path), (history, history.c.id)):
            self.mark(
                c,
                table,
                sa.select(name).where(table.c.space == self.space, table.c.digest == digest),
            )

    def pending(self, c: sa.Connection) -> bool:
        return bool(
            c.scalar(
                sa.select(
                    sa.exists().where(self.scope, references.c.dirty)
                    | sa.exists().where(quota_pending.c.space == self.space)
                )
            )
        )

    def query(self, table: sa.Table) -> sa.Select[Any]:
        name = table.c.id if table is history else table.c.path
        link = (table.c.space == references.c.space) & (name == references.c.name)
        query = (
            sa.select(references.c.name, references.c.fingerprint, table)
            .select_from(references.outerjoin(table, link))
            .where(self.scope, references.c.kind == KINDS[table])
        )
        if table is not folders:
            query = (
                query.outerjoin(
                    blobs, (blobs.c.space == table.c.space) & (blobs.c.digest == table.c.digest)
                )
                .outerjoin(
                    cloud_indexes,
                    (cloud_indexes.c.space == blobs.c.space) & (cloud_indexes.c.key == blobs.c.key),
                )
                .outerjoin(crypto_objects, self.db.crypto_join)
                .add_columns(
                    blobs.c.key,
                    blobs.c.size,
                    blobs.c.stored_size,
                    blobs.c.codec,
                    blobs.c.remote,
                    cloud_indexes.c.checksum.label("index"),
                    cloud_indexes.c.published,
                    crypto_objects.c.envelope.label("encryption"),
                )
            )
        return query

    def _changes(self, c: sa.Connection, table: sa.Table) -> Iterator[sa.RowMapping]:
        query = self.query(table).where(references.c.dirty)
        # Keyset pagination stays stable as we acknowledge the rows.
        cursor = ""
        while (
            rows := c.execute(
                query.where(references.c.name > cursor).order_by(references.c.name).limit(200)
            )
            .mappings()
            .all()
        ):
            yield from rows
            cursor = rows[-1]["name"]

    @staticmethod
    def describe(table: sa.Table, row: sa.RowMapping) -> dict[str, Any]:
        kind = KINDS[table]
        item = {col.name: row[col.name] for col in table.c if col.name != "generation"}
        if table is files and item["watch_token"] in (None, ""):
            del item["watch_token"]
        item["kind"] = kind
        if table is not folders:
            if not row["remote"]:
                raise IntegrityError("Cloud reference has no remote payload")
            item["metadata"] = json.loads(item.pop("meta"))
            for field in ("key", "size", "stored_size", "codec"):
                item[field] = row[field]
            if row["encryption"] is not None:
                item["encryption"] = json.loads(row["encryption"])
            if row["index"] is not None:
                item["index"] = row["index"]
        return item

    def _prepare(self, c: sa.Connection, batch: BinaryIO, old: str | None) -> str:
        # Order-independent fingerprint of the complete set. Removing a reference
        # cancels its old contribution without re-reading unrelated records.
        checksum = int(old or "0", 16)
        for table, kind in KINDS.items():
            for row in self._changes(c, table):
                name = row["name"]
                before = row["fingerprint"]
                item = None
                match = self.scope & (references.c.kind == kind) & (references.c.name == name)
                if row["space"] is None:
                    c.execute(references.delete().where(match))
                else:
                    item = self.describe(table, row)
                    if "index" in item and not row["published"]:
                        self._publish_index(c, item["key"], item["index"])
                    fingerprint = hashlib.sha256(encode(item)).hexdigest()
                    checksum ^= int(fingerprint, 16)
                    c.execute(
                        references.update()
                        .where(match)
                        .values(dirty=False, fingerprint=fingerprint)
                    )
                if before:
                    checksum ^= int(before, 16)
                if item is not None or before:
                    batch.write(encode(dict(kind=kind, name=name, record=item)) + b"\n")
        return f"{checksum:064x}"

    def flush(self, c: sa.Connection) -> None:
        old = c.scalar(sa.select(recovery_state.c.checksum).where(self.state))
        try:
            if old is not None and not c.scalar(
                sa.select(sa.exists().where(self.scope, references.c.dirty))
            ):
                if self._quota_pending(c):
                    self.publish_quota(c)
                return
            with tempfile.TemporaryFile(dir=self.work_dir) as batch:
                new = self._prepare(c, batch, old)
                actual = self.tree.current()
                if actual == old:
                    self.tree.publish(batch, new)
                elif actual != new:
                    raise Conflict("Remote recovery tree diverged from the local catalog")
                c.execute(
                    recovery_state.update()
                    .where(self.state)
                    .values(checksum=new, ownership_checksum=new)
                )
                if self._quota_pending(c):
                    self.publish_quota(c)
        except StorageError:
            raise
        except TRANSIENT:
            raise Deferred(1, "Local change committed. Cloud publication pending") from None
        except Exception:
            raise StorageError(
                "Local change committed. Cloud publication pending, reopen to retry"
            ) from None

    def checkpoint(self, c: sa.Connection) -> str:
        if self.pending(c):
            raise Conflict("Cloud publication pending")
        checksum = c.scalar(sa.select(recovery_state.c.checksum).where(self.state))
        if checksum is None or self.tree.current(repair=False) != checksum:
            raise IntegrityError("Unconfirmed recovery state")
        return str(checksum)

    def confirm(self, c: sa.Connection, rec: Record) -> None:
        self.checkpoint(c)
        fingerprint = c.scalar(
            sa.select(references.c.fingerprint).where(
                self.scope, references.c.kind == "files", references.c.name == rec.info.path
            )
        )
        raw = self.tree.read(self.tree.key("files", rec.info.path))
        if (
            hashlib.sha256(raw).hexdigest() != fingerprint
            or Reference.parse(self.tree, self.tree.key(Kind.FILE, rec.info.path), raw).record
            != rec
        ):
            raise IntegrityError("Unconfirmed recovery reference")

    def check_tree(self, expected: str) -> None:
        """Validate all remote mappings before an irreversible release, outside SQL locks."""

        def check() -> None:
            checksum = 0
            for key, raw in self.tree.records():
                Reference.parse(self.tree, key, raw)
                checksum ^= int(hashlib.sha256(raw).hexdigest(), 16)
            with self.db.engine.connect() as c:
                self._inventory(c)
            if f"{checksum:064x}" != expected or self.tree.current(repair=False) != expected:
                raise IntegrityError("Incomplete or corrupt cloud recovery tree")

        self._checks.run(expected, check)

    def _rebuild(self, c: sa.Connection, expected: str) -> None:
        checksum = 0
        for key, raw in self.tree.records():
            ref = Reference.parse(self.tree, key, raw)
            self.insert(c, ref)
            fingerprint = hashlib.sha256(raw).hexdigest()
            checksum ^= int(fingerprint, 16)
            c.execute(
                references.insert().values(
                    space=self.space,
                    kind=ref.kind.value,
                    name=ref.name,
                    fingerprint=fingerprint,
                    dirty=False,
                )
            )
        if f"{checksum:064x}" != expected:
            raise IntegrityError("Incomplete or corrupt cloud recovery tree")

        self._inventory(c)
        if self.tree.current(repair=False) != expected:
            raise Conflict("Cloud tree changed during recovery")

    def _inventory(self, c: sa.Connection) -> None:
        """Strict rebuild needs every retained object, including history and trash."""

        def check(row: sa.RowMapping) -> tuple[None, int]:
            try:
                if self.objects.op.stat(row["key"]).content_length != row["stored_size"]:
                    raise IntegrityError("Stored size differs from catalog")
            except opendal.exceptions.NotFound:
                raise IntegrityError("Missing recovery payload") from None
            return None, 0

        inventory = (
            sa.select(blobs.c.key, blobs.c.stored_size)
            .where(blobs.c.space == self.space)
            .execution_options(yield_per=100)
        )
        with c.execute(inventory) as rows:
            for _ in self.objects.pool.map(rows.mappings(), check, ordered=False):
                pass

    def insert(self, c: sa.Connection, ref: Reference, *, local: bool = False) -> bool:
        """Insert a validated mapping and report whether it introduced a distinct blob."""
        if ref.record is None:
            self.db.check_ancestors(c, ref.path)
            c.execute(folders.insert().values(space=self.space, path=ref.path))
            return False
        rec = ref.record
        f = rec.info
        blob = dict(
            space=self.space,
            digest=f.sha256,
            key=rec.key,
            remote=not local,
            size=f.size,
            stored_size=f.stored_size,
            codec=f.codec.value,
        )
        existing = self.db.find_blob(c, f.sha256)
        if existing is None:
            self.db.usage(c, f.size)
            c.execute(blobs.insert().values(**blob))
        elif dict(existing) != blob:
            raise IntegrityError("Inconsistent shared payload")
        if rec.encryption is not None and not local:
            envelope = self.db.envelope(c, rec.key)
            if envelope is None:
                self.db.remember_envelope(c, rec.key, rec.encryption)
            elif envelope != rec.encryption:
                raise IntegrityError("Inconsistent shared payload key")
        if ref.index is not None and not local:
            scope = self._index_scope(rec.key)
            previous = c.scalar(sa.select(cloud_indexes.c.checksum).where(scope))
            if previous is None:
                c.execute(
                    cloud_indexes.insert().values(
                        space=self.space,
                        key=rec.key,
                        checksum=ref.index,
                        published=True,
                        lazy=True,
                    )
                )
            elif previous != ref.index:
                raise IntegrityError("Inconsistent shared range index")
        values = dict(
            space=self.space,
            path=ref.path,
            digest=f.sha256,
            lineage=rec.lineage,
            archived=f.archived,
            meta=metadata_json(f.metadata),
        )
        if ref.kind == Kind.HISTORY:
            c.execute(
                history.insert().values(
                    **values, id=ref.name, created=ref.created, removed=ref.removed
                )
            )
        else:
            self.db.check_slot(c, ref.path)
            c.execute(
                files.insert().values(**values, watch_token=None if local else ref.watch_token)
            )
        return existing is None

    def reindex(self, c: sa.Connection, rec: Record) -> None:
        for i, batch in enumerate(batched(self.objects.verified_blocks(rec), 256)):
            store_index(c, self.space, rec.key, list(batch), position=i * 256)

    def _index_scope(self, key: str) -> sa.ColumnElement[bool]:
        return (cloud_indexes.c.space == self.space) & (cloud_indexes.c.key == key)

    @staticmethod
    def _index_checksum(index: list[Block]) -> str:
        digest = hashlib.sha256()
        for block in index:
            digest.update(
                _RANGE_RECORD.pack(block.offset, block.length, bytes.fromhex(block.digest))
            )
        return digest.hexdigest()

    def register_index(self, c: sa.Connection, key: str, index: list[Block]) -> None:
        if index:
            c.execute(
                cloud_indexes.insert().values(
                    space=self.space,
                    key=key,
                    checksum=self._index_checksum(index),
                    published=False,
                )
            )

    def verify_prepared_index(self, c: sa.Connection, key: str, index: list[Block]) -> None:
        expected = c.scalar(sa.select(cloud_indexes.c.checksum).where(self._index_scope(key)))
        if expected != (self._index_checksum(index) if index else None):
            raise Conflict("Repair encoding differs from the original authenticated frames")

    def _publish_index(
        self, c: sa.Connection, key: str, expected: str, *, repair: bool = False
    ) -> None:
        scope = self._index_scope(key)
        if not repair and c.scalar(sa.select(cloud_indexes.c.published).where(scope)):
            return
        query = (
            sa.select(blocks)
            .where(
                blocks.c.space == self.space,
                blocks.c.key == key,
            )
            .order_by(blocks.c.position)
            .execution_options(yield_per=256)
        )
        with tempfile.SpooledTemporaryFile(max_size=1024**2, dir=str(self.work_dir)) as spool:
            with c.execute(query) as rows:
                for block in rows:
                    spool.write(
                        _RANGE_RECORD.pack(block.offset, block.length, bytes.fromhex(block.hash))
                    )
            spool.seek(0)
            if hashlib.file_digest(spool, "sha256").hexdigest() != expected:
                raise IntegrityError("Range index changed before publication")
            spool.seek(0)
            address = self.tree.index_key(key)
            size = spool.seek(0, 2)
            spool.seek(0)
            self.tree.write_stream(address, spool, size)
            digest = hashlib.sha256()
            with self.tree.open_stream(address, size=size) as source:
                for chunk in consume(source):
                    digest.update(chunk)
            if digest.hexdigest() != expected:
                raise IntegrityError("Cloud range index publication was not confirmed")
        c.execute(cloud_indexes.update().where(scope).values(published=True))

    def _read_index(self, rec: Record, expected: str, spool: IO[bytes]) -> None:
        key = self.tree.index_key(rec.key)
        count = (rec.info.size + BLOCK - 1) // BLOCK
        size = count * _RANGE_RECORD.size
        if self.tree.op.stat(key).content_length != self.tree.stored_stream_size(size):
            raise IntegrityError("Unexpected cloud range index size")
        digest = hashlib.sha256()
        with self.tree.open_stream(key, size=size) as source:
            for chunk in consume(source):
                if spool.tell() + len(chunk) > size:
                    raise IntegrityError("Oversized cloud range index")
                spool.write(chunk)
                digest.update(chunk)
        if spool.tell() != size or digest.hexdigest() != expected:
            raise IntegrityError("Cloud range index checksum mismatch")
        spool.seek(0)
        end = 0
        for line in iter(lambda: spool.read(_RANGE_RECORD.size), b""):
            offset, length, _ = _RANGE_RECORD.unpack(line)
            if offset != end or not 1 <= length <= 2 * BLOCK + (
                FRAME_OVERHEAD if rec.encryption else 0
            ):
                raise IntegrityError("Invalid cloud range index bounds")
            end += length
        if end != rec.info.stored_size:
            raise IntegrityError("Cloud range index does not describe the stored object")

    def index_is_intact(self, rec: Record, expected: str) -> bool:
        with tempfile.SpooledTemporaryFile(max_size=1024**2, dir=str(self.work_dir)) as spool:
            try:
                self._read_index(rec, expected, spool)
            except (IntegrityError, opendal.exceptions.NotFound):
                return False
        return True

    def repair_index(self, c: sa.Connection, rec: Record, expected: str) -> None:
        self._publish_index(c, rec.key, expected, repair=True)

    def remove_index(self, c: sa.Connection, key: str) -> None:
        scope = self._index_scope(key)
        if c.scalar(sa.select(cloud_indexes.c.checksum).where(scope)) is not None:
            self.objects.remove(self.tree.index_key(key))
            c.execute(cloud_indexes.delete().where(scope))

    def ensure_index(self, rec: Record, *, portable_only: bool = False) -> None:
        # Build verified range indexes only when a caller first asks for one.
        exists = sa.select(sa.exists().where(blocks.c.space == self.space, blocks.c.key == rec.key))
        with self.db.engine.connect() as c:
            if c.scalar(exists):
                return

        def build() -> None:
            with self.db.engine.connect() as c:
                if c.scalar(exists):
                    return
                checksum = c.scalar(
                    sa.select(cloud_indexes.c.checksum).where(self._index_scope(rec.key))
                )
            # Verify without holding a catalogue lock. A large index can spill to disk.
            with tempfile.SpooledTemporaryFile(max_size=1024**2, dir=str(self.work_dir)) as spool:
                if checksum is not None:
                    try:
                        self._read_index(rec, checksum, spool)
                    except (IntegrityError, opendal.exceptions.NotFound):
                        spool.seek(0)
                        spool.truncate()
                if not spool.tell():
                    if portable_only:
                        return
                    try:
                        for block in self.objects.verified_blocks(rec):
                            spool.write(
                                _RANGE_RECORD.pack(
                                    block.offset, block.length, bytes.fromhex(block.digest)
                                )
                            )
                    except opendal.exceptions.NotFound:
                        raise IntegrityError("Missing recovery payload") from None
                if not spool.tell():
                    return  # A legacy, single-frame object uses whole-file verification.
                with self.db.locked() as c:
                    current = self.db.find_blob(c, rec.info.sha256)
                    if current is None or current.key != rec.key:
                        raise Conflict("Object changed during range index verification")
                    if c.scalar(exists):
                        return
                    spool.seek(0)
                    c.execute(
                        cloud_indexes.update().where(self._index_scope(rec.key)).values(lazy=False)
                    )
                    records = iter(lambda: spool.read(_RANGE_RECORD.size), b"")
                    index = (
                        Block(offset, length, digest.hex())
                        for offset, length, digest in map(_RANGE_RECORD.unpack, records)
                    )
                    for i, batch in enumerate(batched(index, 256)):
                        control.get().check()
                        store_index(c, self.space, rec.key, list(batch), position=i * 256)

        self._indexes.run((rec.key, portable_only), build)

    def _verify(self, c: sa.Connection) -> None:
        query = sa.select(blobs).where(blobs.c.space == self.space)
        for row in c.execute(query.execution_options(yield_per=100)):
            if not row.remote:
                raise IntegrityError("Local payload cannot be recovered from cloud")
            info = FileInfo(
                "", row.digest, row.size, row.stored_size, Codec(row.codec), False, remote=True
            )
            try:
                rec = Record(
                    info,
                    checked_hex(row.key, 32),
                    encryption=self.db.envelope(c, row.key) if self.db.encrypted else None,
                )
                self.objects.verify(rec)
            except (opendal.exceptions.NotFound, IntegrityError):
                raise IntegrityError("Cannot verify recovery payload") from None
