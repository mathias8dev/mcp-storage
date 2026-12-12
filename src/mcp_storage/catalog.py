"""Version 2 catalog. Every change of a logical name holds the namespace lock."""

import json
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.engine import Connection, RowMapping

from . import schema as v2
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

schema = sa.MetaData()
spaces = sa.Table(
    "mcs_spaces",
    schema,
    sa.Column("space", sa.String(63), primary_key=True),
    sa.Column("backend", sa.Text, nullable=False),
    sa.Column("version", sa.Integer, nullable=False),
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
    )


def upgrade(c: Connection, pg: bool) -> None:
    """Upgrade all v1 namespaces atomically under the schema creation lock."""
    v2.schema.create_all(c)
    if "lineage" in {col["name"] for col in sa.inspect(c).get_columns(files.name)}:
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
    ):
        self.space = space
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
                c.execute(spaces.insert().values(space=space, backend=backend, version=2))
            elif row.version != 2 or row.backend not in (backend, local_origin):
                raise Conflict("Catalog provider or schema version mismatch")
            elif row.backend != backend:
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
        self.joined = (
            sa.select(
                files, blobs.c.key, blobs.c.remote, blobs.c.codec, blobs.c.size, blobs.c.stored_size
            )
            .select_from(files.join(blobs))
            .where(self.scoped)
        )

    @contextmanager
    def transaction(self) -> Iterator[Connection]:
        with self.engine.begin() as c:
            if self.pg:
                c.execute(
                    sa.select(spaces.c.space).where(spaces.c.space == self.space).with_for_update()
                ).scalar_one()
            else:
                c.exec_driver_sql("PRAGMA foreign_keys=ON")
                c.exec_driver_sql("BEGIN IMMEDIATE")
            yield c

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

    def check_slot(self, c: Connection, path: str) -> None:
        logical(path)
        parts = path.split("/")
        ancestors = ["/".join(parts[:i]) for i in range(1, len(parts) + 1)]
        # Independent EXISTS predicates let SQLite seek both keys instead of scanning a space.
        ancestor = sa.exists().where(self.scoped, files.c.path.in_(ancestors))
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
        return self.lookup(c, path)

    def usage(self, c: Connection, delta: int) -> None:
        reserved = (
            sa.select(sa.func.coalesce(sa.func.sum(v2.transfers.c.size), 0))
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

    def erase_lineage(self, c: Connection, lineage: str, digest: str) -> None:
        old = c.execute(
            history.delete()
            .where(history.c.space == self.space, history.c.lineage == lineage)
            .returning(history.c.digest)
        ).scalars()
        for d in {digest, *old}:
            self.release(c, d)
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
        self.erase_lineage(c, rec.lineage, rec.info.sha256)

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
        entries = self.joined.subquery()
        stmt = (
            sa.select(sub.c.item, entries)
            .select_from(sub.outerjoin(entries, sub.c.item == entries.c.path))
            .order_by(sub.c.item)
        )
        with self.engine.connect() as c:
            rows = c.execute(stmt).mappings().all()
        group = rows[:limit]
        return Page(
            [record(r).info for r in group if r["path"] is not None],
            [r["item"][:-1] for r in group if r["path"] is None],
            group[-1]["item"] if len(rows) > limit else None,
        )
