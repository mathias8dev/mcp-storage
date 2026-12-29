"""Logical catalog. Every change of a logical name holds the namespace lock."""

import hashlib
import json
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.engine import Connection, RowMapping

from . import schema as v2
from .encryption import KeyUnavailable, WrappedKey
from .model import (
    Codec,
    Conflict,
    FileInfo,
    Invalid,
    Missing,
    Page,
    QuotaExceeded,
    logical,
    metadata_json,
)
from .schema import backup_leases, folders, history, policy, shares

if TYPE_CHECKING:
    from .recovery import Recovery

schema = sa.MetaData()
spaces = sa.Table(
    "mcs_spaces",
    schema,
    sa.Column("space", sa.String(63), primary_key=True),
    sa.Column("backend", sa.Text, nullable=False),
    sa.Column("version", sa.Integer, nullable=False),
)
# Keep a fence for vacant names as well. A create/delete pair must invalidate
# an earlier create request, even though both observations see an empty slot.
vacancies = sa.Table(
    "mcs_vacancies",
    schema,
    sa.Column("space", sa.ForeignKey(spaces.c.space), primary_key=True),
    sa.Column("path", sa.String(1024), primary_key=True),
    sa.Column("generation", sa.String(32), nullable=False),
)
blobs = sa.Table(
    "mcs_blobs",
    schema,
    sa.Column("space", sa.ForeignKey(spaces.c.space), primary_key=True),
    sa.Column("digest", sa.String(64), primary_key=True),
    sa.Column("key", sa.String(32), unique=True, nullable=False),
    sa.Column("remote", sa.Boolean, nullable=False),
    sa.Column("size", sa.BigInteger, nullable=False),
    sa.Column("stored_size", sa.BigInteger, nullable=False),
    sa.Column("codec", sa.String(8), nullable=False),
    sa.CheckConstraint("size >= 0 AND stored_size >= 0 AND codec IN ('raw','xz','zstd')"),
)
files = sa.Table(
    "mcs_files",
    schema,
    sa.Column("space", sa.String(63), primary_key=True),
    sa.Column("path", sa.String(1024), primary_key=True),
    sa.Column("digest", sa.String(64), nullable=False),
    sa.Column("lineage", sa.String(32), nullable=False),
    sa.Column("generation", sa.String(32), nullable=True),
    sa.Column("watch_token", sa.String(64)),
    sa.Column("meta", sa.Text, nullable=False),
    sa.Column("archived", sa.Boolean, nullable=False),
    sa.ForeignKeyConstraint(["space", "digest"], ["mcs_blobs.space", "mcs_blobs.digest"]),
)
sa.Index("mcs_refs", files.c.space, files.c.digest)
# A staging row precedes each upload. Last-reference deletion queues the same key here.
garbage = sa.Table(
    "mcs_gc",
    schema,
    sa.Column("space", sa.ForeignKey(spaces.c.space), primary_key=True),
    sa.Column("key", sa.String(32), primary_key=True),
    sa.Column("remote", sa.Boolean, nullable=False),
    sa.Column("after", sa.BigInteger, nullable=False),
)
sa.Index("mcs_collect", garbage.c.space, garbage.c.after)


@dataclass(frozen=True)
class Record:
    info: FileInfo
    key: str
    lineage: str = ""
    encryption: WrappedKey | None = None

    def watch_token(self, watch: str) -> str:
        data = (watch, self.info.path, self.lineage, self.info.sha256)
        return hashlib.sha256(json.dumps(data).encode()).hexdigest()

    def link(self) -> str:
        # A logical association survives recompression, key rotation and hydration.
        info = self.info
        data = (info.path, self.lineage, info.sha256, info.metadata, info.archived)
        return "link:" + hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()

    def matches_link(self, value: str) -> bool:
        return value == self.link() or value == self.revision()

    def revision(self) -> str:
        # Bind a queued write to the exact catalog entry, including lineage and metadata.
        item = asdict(self)
        del item["encryption"]
        if self.encryption is not None:
            item["encryption"] = self.encryption.json()
        return hashlib.sha256(json.dumps(item, sort_keys=True).encode()).hexdigest()


def record(row: RowMapping) -> Record:
    return Record(
        FileInfo(
            row["path"],
            row["digest"],
            row["size"],
            row["stored_size"],
            Codec(row["codec"]),
            row["archived"],
            json.loads(row["meta"]),
            row["remote"],
        ),
        row["key"],
        row["lineage"],
        WrappedKey.parse(json.loads(row["encryption"])) if row.get("encryption") else None,
    )


def upgrade(c: Connection, pg: bool) -> None:
    """Upgrade all v1 namespaces atomically under the schema creation lock."""
    v2.schema.create_all(c)
    if "lazy" not in {col["name"] for col in sa.inspect(c).get_columns(v2.cloud_indexes.name)}:
        c.exec_driver_sql(
            "ALTER TABLE mcs_cloud_indexes ADD COLUMN lazy BOOLEAN NOT NULL DEFAULT FALSE"
        )
    if "ownership_checksum" not in {
        col["name"] for col in sa.inspect(c).get_columns(v2.recovery_state.name)
    }:
        c.exec_driver_sql(
            "ALTER TABLE mcs_recovery_state ADD COLUMN ownership_checksum VARCHAR(64)"
        )
    upload_cols = {col["name"] for col in sa.inspect(c).get_columns(v2.transfers.name)}
    for colname, definition in (
        ("deduplicated", "BOOLEAN NOT NULL DEFAULT FALSE"),
        ("policy", "VARCHAR(16) NOT NULL DEFAULT 'create_only'"),
        ("expected_sha256", "VARCHAR(64)"),
        ("generation", "VARCHAR(32)"),
    ):
        if colname not in upload_cols:
            c.exec_driver_sql(f"ALTER TABLE mcs_transfers ADD COLUMN {colname} {definition}")
    present = {col["name"] for col in sa.inspect(c).get_columns(files.name)}
    if "watch_token" not in present:
        # Empty string marks pre-ownership rows without rewriting the table.
        # Subsequent content changes explicitly clear ownership to NULL.
        c.exec_driver_sql("ALTER TABLE mcs_files ADD COLUMN watch_token VARCHAR(64) DEFAULT ''")
    if "generation" not in present:
        c.exec_driver_sql("ALTER TABLE mcs_files ADD COLUMN generation VARCHAR(32)")
    if "lineage" in present:
        return
    c.exec_driver_sql("ALTER TABLE mcs_files ADD COLUMN lineage VARCHAR(32)")
    c.exec_driver_sql("ALTER TABLE mcs_files ADD COLUMN meta TEXT NOT NULL DEFAULT '{}'")
    uid = "replace(gen_random_uuid()::text,'-','')" if pg else "lower(hex(randomblob(16)))"
    c.exec_driver_sql("UPDATE mcs_files SET lineage=" + uid)
    for table in ("mcs_blobs", "mcs_gc"):
        c.exec_driver_sql(f"ALTER TABLE {table} ADD COLUMN remote BOOLEAN NOT NULL DEFAULT FALSE")
        c.execute(
            sa.text(
                f"UPDATE {table} SET remote=TRUE WHERE space IN (SELECT space FROM mcs_spaces WHERE backend LIKE 's3:%')"
            )
        )
    c.execute(spaces.update().where(spaces.c.version == 1).values(version=2))


class Catalog:
    def __init__(
        self,
        root: Path,
        space: str,
        backend: str,
        database_url: str | None,
        *,
        local_origin: str | None = None,
        quota: int | None = None,
        cloud_recovery: bool = False,
        encrypted: bool = False,
        on_create: Callable[[], None] | None = None,
    ):
        self.space = space
        self.backend = backend
        self.recovery: Recovery | None = None
        self._cloud = backend.startswith("s3:")
        self._cloud_recovery = cloud_recovery
        self.encrypted = encrypted
        if database_url:
            url = sa.make_url(database_url)
            if url.get_backend_name() != "postgresql":
                raise Invalid("Expected a PostgreSQL catalog URL")
            self.engine = sa.create_engine(
                url.set(drivername="postgresql+psycopg"), pool_pre_ping=True, hide_parameters=True
            )
        else:
            self.engine = sa.create_engine(
                sa.URL.create("sqlite", database=str(root / "catalog.sqlite3")),
                connect_args={"timeout": 30},
                hide_parameters=True,
            )
        self.pg = self.engine.dialect.name == "postgresql"
        with self.engine.begin() as c:
            if self.pg:
                c.execute(sa.text("SELECT pg_advisory_xact_lock(318705020)"))
            else:
                # FULL returns freed inline transfer pages on commit. Do not
                # rebuild an existing multi-GiB catalog just to change this mode.
                if not c.exec_driver_sql("PRAGMA page_count").scalar_one():
                    c.exec_driver_sql("PRAGMA auto_vacuum=FULL")
                c.exec_driver_sql("PRAGMA foreign_keys=ON")
                c.exec_driver_sql("BEGIN IMMEDIATE")
            schema.create_all(c)
            upgrade(c, self.pg)
            if self.pg:
                # The database may use a language-aware default collation. Directory
                # boundaries always use byte order, including for existing v1 catalogs.
                c.exec_driver_sql(
                    'CREATE INDEX IF NOT EXISTS mcs_path_bytes ON mcs_files (space, path COLLATE "C")'
                )
            row = c.execute(sa.select(spaces).where(spaces.c.space == space)).first()
            if row is None:
                if on_create is not None:
                    on_create()
                c.execute(
                    spaces.insert().values(
                        space=space, backend=backend, version=4 if encrypted else 2
                    )
                )
            elif row.version == 4 and not encrypted:
                raise KeyUnavailable("Reopen the namespace with its encryption policy")
            elif encrypted and row.version != 4:
                raise Conflict("Migrate the existing namespace before enabling encryption")
            elif row.version not in ((2, 3, 4) if cloud_recovery else (2,)) or row.backend not in (
                backend,
                local_origin,
            ):
                raise Conflict("Catalog provider or schema version mismatch")
            elif row.backend != backend and not self._cloud_recovery:
                c.execute(spaces.update().where(spaces.c.space == space).values(backend=backend))
            current = c.execute(sa.select(policy).where(policy.c.space == space)).first()
            if current is None:
                used = (
                    c.scalar(sa.select(sa.func.sum(blobs.c.size)).where(blobs.c.space == space))
                    or 0
                )
                c.execute(policy.insert().values(space=space, quota=quota, used=used))
            elif quota is not None and current.quota != quota:
                raise Conflict("Configured quota differs from persisted quota")
        self.scoped = files.c.space == space
        self._payload_columns = (
            blobs.c.key,
            blobs.c.remote,
            blobs.c.codec,
            blobs.c.size,
            blobs.c.stored_size,
            v2.crypto_objects.c.envelope.label("encryption"),
        )
        self.joined = (
            sa.select(files, *self._payload_columns)
            .select_from(files.join(blobs).outerjoin(v2.crypto_objects, self.crypto_join))
            .where(self.scoped)
        )

    @contextmanager
    def locked(self) -> Iterator[Connection]:
        with self.engine.begin() as c:
            if not self.pg:
                c.exec_driver_sql("PRAGMA foreign_keys=ON")
                c.exec_driver_sql("BEGIN IMMEDIATE")
            if self.pg or self._cloud:
                version = c.execute(
                    sa.select(spaces.c.version)
                    .where(spaces.c.space == self.space)
                    .with_for_update()
                ).scalar_one()
                if version == 4 and not self.encrypted:
                    raise KeyUnavailable("Reopen the namespace with its encryption policy")
                if version == 3 and not self._cloud_recovery:
                    raise Conflict("Reopen the namespace with cloud recovery enabled")
            yield c

    @contextmanager
    def transaction(self) -> Iterator[Connection]:
        with self.locked() as c:
            if self.recovery:
                self.recovery.flush(c)
            yield c
            publish = self.recovery is not None and self.recovery.pending(c)
        # Dirty identifiers commit with the mutation. The next writer can also
        # complete publication if this process stops between the transactions.
        if publish and self.recovery:
            with self.locked() as c:
                self.recovery.flush(c)

    def vacate(self, c: Connection, paths: sa.Select[tuple[str]]) -> None:
        c.execute(
            vacancies.delete().where(vacancies.c.space == self.space, vacancies.c.path.in_(paths))
        )
        c.execute(
            vacancies.insert().from_select(
                ["space", "path", "generation"],
                sa.select(sa.literal(self.space), paths.subquery().c.path, sa.literal(uuid4().hex)),
            )
        )

    def changed(self, c: Connection, table: sa.Table, *names: str) -> None:
        if table is files and names:
            token = uuid4().hex
            present = set(
                c.scalars(
                    files.update()
                    .where(self.scoped, files.c.path.in_(names))
                    .values(generation=token)
                    .returning(files.c.path)
                )
            )
            c.execute(
                vacancies.delete().where(
                    vacancies.c.space == self.space, vacancies.c.path.in_(names)
                )
            )
            missing = set(names) - present
            if missing:
                c.execute(
                    vacancies.insert(),
                    [dict(space=self.space, path=name, generation=token) for name in missing],
                )
        if self.recovery:
            self.recovery.mark(c, table, names)

    def generation(self, c: Connection, path: str) -> str:
        row = c.execute(
            sa.select(files.c.generation).where(self.scoped, files.c.path == path)
        ).first()
        if row is not None:
            return row[0] or ""
        return (
            c.scalar(
                sa.select(vacancies.c.generation).where(
                    vacancies.c.space == self.space, vacancies.c.path == path
                )
            )
            or ""
        )

    def write_token(self, c: Connection, rec: Record) -> str:
        revision = rec.revision()
        generation = self.generation(c, rec.info.path)
        if not generation:
            return revision
        return hashlib.sha256(f"{revision}:{generation}".encode()).hexdigest()

    @property
    def crypto_join(self) -> sa.ColumnElement[bool]:
        return (v2.crypto_objects.c.space == blobs.c.space) & (
            v2.crypto_objects.c.key == blobs.c.key
        )

    def envelope(self, c: Connection, key: str) -> WrappedKey | None:
        raw = c.scalar(
            sa.select(v2.crypto_objects.c.envelope).where(
                v2.crypto_objects.c.space == self.space,
                v2.crypto_objects.c.key == key,
            )
        )
        return WrappedKey.parse(json.loads(raw)) if raw is not None else None

    def remember_envelope(self, c: Connection, key: str, envelope: WrappedKey) -> None:
        c.execute(
            v2.crypto_objects.insert().values(
                space=self.space,
                key=key,
                envelope=json.dumps(envelope.json(), sort_keys=True),
            )
        )

    def lookup(self, c: Connection, path: str) -> Record:
        row = c.execute(self.joined.where(files.c.path == logical(path))).mappings().one_or_none()
        if row is None:
            raise Missing("No such file")
        return record(row)

    def below(self, column: sa.ColumnElement[str], directory: str) -> sa.ColumnElement[bool]:
        # In binary order the byte after '/' is '0'. This half-open range
        # also matches names containing literal SQL wildcards.
        name = column.collate("C") if self.pg else column
        return sa.and_(name >= directory + "/", name < directory + "0")

    def _occupied(self, path: str) -> sa.sql.expression.Exists:
        parts = logical(path).split("/")
        ancestors = ["/".join(parts[:i]) for i in range(1, len(parts) + 1)]
        return sa.exists().where(self.scoped, files.c.path.in_(ancestors))

    def check_ancestors(self, c: Connection, path: str) -> None:
        if c.scalar(sa.select(self._occupied(path))):
            raise Conflict("Path or parent is occupied")

    def check_slot(self, c: Connection, path: str) -> None:
        # Independent EXISTS predicates let SQLite seek both keys instead of scanning a space.
        ancestor = self._occupied(path)
        descendant = sa.exists().where(self.scoped, self.below(files.c.path, path))
        explicit = sa.exists().where(
            folders.c.space == self.space,
            sa.or_(folders.c.path == path, self.below(folders.c.path, path)),
        )
        if c.scalar(sa.select(sa.or_(ancestor, descendant, explicit))):
            raise Conflict("Path or parent is occupied")

    def find_blob(self, c: Connection, digest: str) -> RowMapping | None:
        return (
            c.execute(sa.select(blobs).where(blobs.c.space == self.space, blobs.c.digest == digest))
            .mappings()
            .one_or_none()
        )

    def queue(self, c: Connection, key: str, delay: int, remote: bool) -> None:
        c.execute(
            garbage.insert().values(
                space=self.space, key=key, remote=remote, after=int(time.time()) + delay
            )
        )

    def dequeue(self, c: Connection, key: str) -> None:
        c.execute(
            v2.multipart.delete().where(
                v2.multipart.c.space == self.space, v2.multipart.c.key == key
            )
        )
        stmt = garbage.delete().where(garbage.c.space == self.space, garbage.c.key == key)
        if c.execute(stmt).rowcount != 1:
            raise Conflict("Upload expired, retry the operation")

    def backup_reading(self, c: Connection) -> bool:
        return (
            c.scalar(
                sa.select(backup_leases.c.reading).where(
                    backup_leases.c.space == self.space,
                    backup_leases.c.expires > int(time.time()),
                )
            )
            is True
        )

    def attach(
        self,
        c: Connection,
        path: str,
        digest: str,
        archived: bool = False,
        *,
        lineage: str | None = None,
        meta: str = "{}",
    ) -> Record:
        c.execute(
            files.insert().values(
                space=self.space,
                path=path,
                digest=digest,
                archived=archived,
                lineage=lineage or uuid4().hex,
                meta=meta,
            )
        )
        self.changed(c, files, path)
        return self.lookup(c, path)

    def usage(self, c: Connection, delta: int) -> None:
        reserved = (
            sa.select(sa.func.coalesce(sa.func.sum(v2.reservation_bytes), 0))
            .where(v2.transfers.c.space == self.space, v2.transfers.c.state == "open")
            .scalar_subquery()
        )
        result = c.execute(
            policy.update()
            .where(
                policy.c.space == self.space,
                sa.or_(
                    policy.c.quota.is_(None),
                    policy.c.used + delta + reserved <= policy.c.quota,
                    sa.literal(delta) <= 0,
                ),
            )
            .values(used=policy.c.used + delta)
        )
        if result.rowcount != 1:
            raise QuotaExceeded("Namespace quota exceeded")

    def retain(self, c: Connection, rec: Record, removed: bool) -> str:
        ident = uuid4().hex
        f = rec.info
        c.execute(
            history.insert().values(
                space=self.space,
                id=ident,
                lineage=rec.lineage,
                removed=removed,
                created=time.time_ns(),
                path=f.path,
                archived=f.archived,
                digest=f.sha256,
                meta=metadata_json(f.metadata),
            )
        )
        self.changed(c, history, ident)
        return ident

    def release(self, c: Connection, digest: str) -> None:
        refs = sa.or_(
            sa.exists().where(self.scoped, files.c.digest == digest),
            sa.exists().where(history.c.space == self.space, history.c.digest == digest),
        )
        if not c.scalar(sa.select(refs)):
            stmt = blobs.delete().where(blobs.c.space == self.space, blobs.c.digest == digest)
            row = c.execute(stmt.returning(blobs)).one_or_none()
            if row:
                self.usage(c, -row.size)
                self.queue(c, row.key, 3600, row.remote)

    def prune_versions(self, c: Connection, lineage: str, digest: str) -> None:
        old = c.execute(
            history.delete()
            .where(history.c.space == self.space, history.c.lineage == lineage)
            .returning(history.c.id, history.c.digest)
        ).all()
        self.changed(c, history, *(r.id for r in old))
        for d in {digest, *(r.digest for r in old)}:
            self.release(c, d)

    def erase_lineage(self, c: Connection, lineage: str, digest: str) -> None:
        self.prune_versions(c, lineage, digest)
        c.execute(
            garbage.update()
            .where(
                garbage.c.space == self.space,
                garbage.c.key.in_(
                    sa.select(shares.c.id).where(
                        shares.c.space == self.space, shares.c.lineage == lineage
                    )
                ),
            )
            .values(after=0)
        )

    def unlink(self, c: Connection, rec: Record) -> None:
        c.execute(files.delete().where(self.scoped, files.c.path == rec.info.path))
        self.changed(c, files, rec.info.path)
        self.erase_lineage(c, rec.lineage, rec.info.sha256)

    def watch_owner(self, c: Connection, rec: Record, watch: str, prior: str | None = None) -> bool:
        token = c.scalar(
            sa.select(files.c.watch_token).where(self.scoped, files.c.path == rec.info.path)
        )
        if token == "" and prior:
            # 0.8.0 retained a signed-off link only in its local job queue.
            return rec.matches_link(prior)
        return bool(token == rec.watch_token(watch))

    def bind_watch(self, c: Connection, rec: Record, watch: str) -> None:
        path = rec.info.path
        if not self.watch_owner(c, rec, watch):
            c.execute(
                files.update()
                .where(self.scoped, files.c.path == path)
                .values(watch_token=rec.watch_token(watch))
            )
            if self.recovery:
                self.recovery.mark(c, files, (path,))

    def page(
        self, directory: str, query: str | None, archived: bool, cursor: str | None, limit: int
    ) -> Page:
        if not 1 <= limit <= 500:
            raise Invalid("Page size must be 1–500")
        prefix = logical(directory, root=True) + "/" if directory else ""
        p: sa.ColumnElement[str] = files.c.path
        filters = [self.scoped, files.c.archived == archived]
        if query is None and not archived:
            # Suffix '/' makes empty explicit folders indistinguishable from implicit ones.
            source = sa.union_all(
                sa.select(p.label("path")).where(*filters),
                sa.select((folders.c.path + "/").label("path")).where(
                    folders.c.space == self.space
                ),
            ).subquery()
            p = source.c.path
            filters = []
        if prefix:
            filters.extend([self.below(p, directory), p != prefix])
        if query is not None:
            if not query or len(query) > 256 or "\0" in query:
                raise Invalid("Expected a non-empty search up to 256 characters")
            # Literal substring including % and _.
            filters.append((sa.func.strpos if self.pg else sa.func.instr)(p, query) > 0)
            item: sa.ColumnElement[str] = p
        else:
            suffix = sa.func.substr(p, len(prefix) + 1)
            slash = (sa.func.strpos if self.pg else sa.func.instr)(suffix, "/")
            item = sa.case((slash > 0, sa.func.substr(p, 1, len(prefix) + slash)), else_=p)
        if cursor is not None:
            if len(cursor) > 1025 or "\0" in cursor:
                raise Invalid("Invalid cursor")
            filters.append(item > cursor)
        names = (
            sa.select(item.label("item"))
            .where(*filters)
            .distinct()
            .order_by("item")
            .limit(limit + 1)
        )
        # One statement keeps page membership and metadata in the same snapshot.
        sub = names.subquery()
        # A stale estimate after bulk ingestion can make PostgreSQL repeat
        # the full metadata join for each page entry. Correlate a bounded
        # primary-key lookup with each name in the page instead.
        if self.pg:
            entry = (
                sa.select(files)
                .where(self.scoped, files.c.path == sub.c.item, ~sub.c.item.endswith("/"))
                .correlate(sub)
                .limit(1)
                .lateral()
            )
            stmt = sa.select(sub.c.item, entry, *self._payload_columns).select_from(
                sub.outerjoin(entry, sa.true())
                .outerjoin(
                    blobs, (entry.c.space == blobs.c.space) & (entry.c.digest == blobs.c.digest)
                )
                .outerjoin(v2.crypto_objects, self.crypto_join)
            )
        else:
            entries = self.joined.subquery()
            stmt = sa.select(sub.c.item, entries).select_from(
                sub.outerjoin(entries, sub.c.item == entries.c.path)
            )
        stmt = stmt.order_by(sub.c.item)
        with self.engine.connect() as c:
            rows = c.execute(stmt).mappings().all()
        group = rows[:limit]
        return Page(
            [record(r).info for r in group if r["path"] is not None],
            [r["item"][:-1] for r in group if r["path"] is None],
            group[-1]["item"] if len(rows) > limit else None,
        )
