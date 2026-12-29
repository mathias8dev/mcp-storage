"""Bounded recovery checks and conditional repairs against the original SQL ledger."""

import hashlib
import json
import tempfile
from dataclasses import dataclass
from enum import StrEnum
from itertools import batched, zip_longest
from pathlib import Path
from typing import IO, TYPE_CHECKING

import opendal
import sqlalchemy as sa

from .adaptive import InFlight, control
from .catalog import Record
from .cloud_tree import decode, encode
from .encryption import FRAME_OVERHEAD
from .model import Codec, Compression, Conflict, IntegrityError, Invalid, Permission, page_size
from .payload import Block, consume, encrypted_index, store_index
from .payload import encode as encode_payload
from .recovery import KINDS, Kind, Recovery, Reference
from .schema import blocks, cloud_indexes, references
from .staging import prepare

if TYPE_CHECKING:
    from .storage import Storage


class Finding(StrEnum):
    MISSING_REFERENCE = "missing_reference"
    CORRUPT_REFERENCE = "corrupt_reference"
    DIVERGENT = "divergent"
    MISSING_PAYLOAD = "missing_payload"
    CORRUPT_PAYLOAD = "corrupt_payload"
    INDEX = "index"


@dataclass(frozen=True)
class AuditItem:
    kind: Kind
    name: str
    issues: tuple[Finding, ...]
    repaired: tuple[Finding, ...]


@dataclass(frozen=True)
class AuditPage:
    items: list[AuditItem]
    next_cursor: str | None
    tree_matches: bool | None


type Outcome = tuple[tuple[Finding, ...], tuple[Finding, ...]]


class Auditor:
    def __init__(self, store: "Storage"):
        self.s = store
        self._checks: InFlight[AuditItem] = InFlight()
        self._payloads: InFlight[Outcome] = InFlight()

    def _start(self, repair: bool) -> tuple[Recovery, str]:
        self.s._require(Permission.MANAGE, Permission.READ)
        if repair:
            self.s._require(Permission.WRITE)
        r = self.s._db.recovery
        if not r:
            raise Invalid("Enable cloud recovery before auditing")
        with r.db.locked() as c:
            return r, r.checkpoint(c)

    def page(self, limit: int, cursor: str | None, repair: bool) -> AuditPage:
        page_size(limit)
        r, marker = self._start(repair)
        query = sa.select(references.c.kind, references.c.name).where(r.scope)
        if cursor is not None:
            try:
                token = json.loads(cursor)
                if (
                    not isinstance(token, list)
                    or len(token) != 3
                    or not all(isinstance(s, str) for s in token)
                ):
                    raise ValueError
                checkpoint, kind, name = token
                Kind(kind)
            except (ValueError, RecursionError):
                raise Invalid("Invalid audit cursor") from None
            if checkpoint != marker:
                raise Conflict("Cloud tree changed. Restart the audit")
            query = query.where(sa.tuple_(references.c.kind, references.c.name) > (kind, name))
        with r.db.engine.connect() as c:
            rows = c.execute(
                query.order_by(references.c.kind, references.c.name).limit(limit + 1)
            ).all()
        results = []
        checked: dict[str, Outcome] = {}
        for row in rows[:limit]:
            control.get().check()
            results.append(self._one(r, marker, Kind(row.kind), row.name, repair, None, checked))
        next_cursor = None
        matches = None
        if len(rows) > limit:
            last = rows[limit - 1]
            next_cursor = json.dumps([marker, last.kind, last.name])
        else:
            try:
                r.check_tree(marker)
                matches = True
            except IntegrityError:
                matches = False
        with r.db.locked() as c:
            self._stable(r, c, marker)
            if matches and not r.quota_matches(c):
                matches = repair and r.repair_missing_quota(c)
        return AuditPage(results, next_cursor, matches)

    def repair_file(self, path: str, source: Path | None) -> AuditItem:
        r, marker = self._start(True)
        self.s.stat(path)
        item = self._one(r, marker, Kind.FILE, path, True, source, {})
        with r.db.locked() as c:
            self._stable(r, c, marker)
        return item

    @staticmethod
    def _stable(r: Recovery, c: sa.Connection, marker: str) -> None:
        if r.checkpoint(c) != marker:
            raise Conflict("Cloud tree changed during audit")

    def _one(
        self,
        r: Recovery,
        marker: str,
        kind: Kind,
        name: str,
        repair: bool,
        source: Path | None,
        checked: dict[str, Outcome],
    ) -> AuditItem:
        def inspect() -> AuditItem:
            table = next(table for table, k in KINDS.items() if k == kind)
            with r.db.engine.connect() as c:
                row = (
                    c.execute(r.query(table).where(references.c.name == name))
                    .mappings()
                    .one_or_none()
                )
            if row is None or row["space"] is None:
                raise Conflict("Missing local recovery mapping")
            raw = encode(r.describe(table, row))
            if hashlib.sha256(raw).hexdigest() != row["fingerprint"]:
                raise IntegrityError("SQL data differs from its published fingerprint")
            key = r.tree.key(kind, name)
            ref = Reference.parse(r.tree, key, raw)
            issues: list[Finding] = []
            fixed: list[Finding] = []
            anomaly, etag = self._compare(r, key, raw)
            if anomaly == Finding.DIVERGENT:
                return AuditItem(kind, name, (anomaly,), ())
            if ref.record is not None:
                rec = ref.record
                if rec.key not in checked:
                    checked[rec.key] = self._payloads.run(
                        (marker, rec.key, repair, source),
                        lambda: self._payload(r, marker, rec, repair, source, ref.index),
                    )
                errors, changes = checked[rec.key]
                issues.extend(errors)
                fixed.extend(changes)
            if anomaly:
                if repair and not issues:
                    with r.db.locked() as c:
                        self._stable(r, c, marker)
                        if self._compare(r, key, raw) != (anomaly, etag):
                            raise Conflict("Reference changed during repair")
                        control.get().check()
                        if anomaly == Finding.MISSING_REFERENCE:
                            r.tree.write_record(key, raw, if_not_exists=True)
                        elif etag:
                            r.tree.write_record(key, raw, if_match=etag)
                        else:
                            raise Conflict("Missing conditional write token")
                        if r.tree.read(key) != raw:
                            raise IntegrityError("Reference repair failed")
                    fixed.append(anomaly)
                else:
                    issues.append(anomaly)
            return AuditItem(kind, name, tuple(issues), tuple(fixed))

        return self._checks.run((marker, kind, name, repair, source), inspect)

    @staticmethod
    def _compare(r: Recovery, key: str, raw: bytes) -> tuple[Finding | None, str | None]:
        try:
            meta = r.tree.op.stat(key)
        except opendal.exceptions.NotFound:
            return Finding.MISSING_REFERENCE, None
        if meta.content_length > r.tree.max_stored_record:
            return Finding.DIVERGENT, None
        try:
            actual = r.tree.read(key)
            if actual == raw:
                return None, None
            decode(actual)
        except IntegrityError:
            return Finding.CORRUPT_REFERENCE, meta.etag
        # A valid different version may belong to a newer writer.
        return Finding.DIVERGENT, None

    def _payload(
        self,
        r: Recovery,
        marker: str,
        rec: Record,
        repair: bool,
        source: Path | None,
        expected_index: str | None,
    ) -> Outcome:
        fixed: list[Finding] = []
        # Do not keep a writer lock, a SQL cursor or an unbounded index in RAM
        # while validating an arbitrarily large remote object.
        with tempfile.SpooledTemporaryFile(max_size=1024**2, dir=str(self.s._root)) as spool:

            def collect() -> None:
                for block in r.objects.verified_blocks(rec):
                    spool.write(encode([block.offset, block.length, block.digest]) + b"\n")

            try:
                collect()
            except opendal.exceptions.NotFound:
                local = source if source is not None else self.s._replicas / rec.key
                if not repair or not local.is_file() or local.is_symlink():
                    return (Finding.MISSING_PAYLOAD,), ()
                self._replace_missing(r, marker, rec, local)
                spool.seek(0)
                spool.truncate()
                collect()
                fixed.append(Finding.MISSING_PAYLOAD)
            except IntegrityError:
                return (Finding.CORRUPT_PAYLOAD,), ()
            if self._check_index(r, marker, rec, repair, spool, expected_index):
                if not repair:
                    return (Finding.INDEX,), ()
                fixed.append(Finding.INDEX)
        return (), tuple(fixed)

    def _check_index(
        self,
        r: Recovery,
        marker: str,
        rec: Record,
        repair: bool,
        spool: IO[bytes],
        expected: str | None,
    ) -> bool:
        scope = (blocks.c.space == r.space) & (blocks.c.key == rec.key)
        spool.seek(0)
        with r.db.engine.connect() as c:
            rows = c.execute(
                sa.select(blocks)
                .where(scope)
                .order_by(blocks.c.position)
                .execution_options(yield_per=256)
            )
            try:
                mismatch = any(
                    row is None
                    or line is None
                    or row.position != i
                    or [row.offset, row.length, row.hash] != json.loads(line)
                    for i, (row, line) in enumerate(zip_longest(rows, spool))
                )
            finally:
                rows.close()
            if (
                mismatch
                and expected is not None
                and c.scalar(sa.select(cloud_indexes.c.lazy).where(r._index_scope(rec.key)))
            ):
                # Cold catalogues deliberately defer the local index until the first range read.
                mismatch = bool(c.scalar(sa.select(sa.exists().where(scope))))
        damaged = expected is not None and not r.index_is_intact(rec, expected)
        if (mismatch or damaged) and repair:
            with r.db.locked() as c:
                self._stable(r, c, marker)
                if mismatch:
                    c.execute(
                        cloud_indexes.update().where(r._index_scope(rec.key)).values(lazy=False)
                    )
                    c.execute(blocks.delete().where(scope))
                    spool.seek(0)
                    index = (Block(*json.loads(line)) for line in spool)
                    for i, batch in enumerate(batched(index, 256)):
                        control.get().check()
                        store_index(c, r.space, rec.key, list(batch), position=i * 256)
                if damaged and expected is not None:
                    r.repair_index(c, rec, expected)
        return mismatch or damaged

    def _replace_missing(self, r: Recovery, marker: str, rec: Record, source: Path) -> None:
        f = rec.info
        mode = {
            Codec.RAW: Compression.NONE,
            Codec.XZ: Compression.ARCHIVE,
            Codec.ZSTD: Compression.FAST,
        }[f.codec]
        with (
            source.open("rb") as src,
            prepare(src, self.s._root, self.s._pool, snapshot=True) as original,
        ):
            if (original.size, original.digest) != (f.size, f.sha256):
                raise Conflict("Repair source differs from the original")
            with encode_payload(original.file, f.size, mode, self.s._root) as (
                data,
                codec,
                length,
                index,
            ):
                overhead = len(index) * FRAME_OVERHEAD if rec.encryption is not None else 0
                if (codec, length + overhead) != (f.codec, f.stored_size):
                    raise Conflict("Cannot reproduce the stored encoding")
                with r.db.locked() as c:
                    self._stable(r, c, marker)
                    if rec.encryption is not None:
                        r.verify_prepared_index(c, rec.key, encrypted_index(index))
                    if r.objects.op.exists(rec.key):
                        raise Conflict("Payload reappeared during repair")

                def upload() -> tuple[None, int]:
                    original.verify()
                    data.seek(0)
                    reader = (
                        r.objects.encrypted_reader(rec, data, index) if rec.encryption else data
                    )
                    out = r.objects.op.open(rec.key, "wb", if_not_exists=True, chunk=8 * 1024**2)
                    for chunk in consume(reader):
                        if out.write(chunk) != len(chunk):
                            raise IntegrityError("Short repair write")
                    original.verify()
                    out.close()
                    return None, f.stored_size

                r.objects.pool.request(upload, size=min(f.stored_size, 8 * 1024**2))
                with r.db.locked() as c:
                    self._stable(r, c, marker)
