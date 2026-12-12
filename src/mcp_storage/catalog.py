"""Version 1 catalog. Every change of a logical name holds the namespace lock."""

import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import sqlalchemy as sa
from sqlalchemy.engine import Connection, RowMapping

from .model import Codec, Conflict, FileInfo, Invalid, Missing, Page, logical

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
    sa.Column("after", sa.BigInteger, nullable=False),
)
sa.Index("mcs_collect", garbage.c.space, garbage.c.after)


@dataclass(frozen=True)
class Record:
    info: FileInfo
    key: str


def record(row: RowMapping) -> Record:
    return Record(
        FileInfo(
            row["path"],
            row["digest"],
            row["size"],
            row["stored_size"],
            Codec(row["codec"]),
            row["archived"],
        ),
        row["key"],
    )


class Catalog:
    def __init__(self, root: Path, space: str, backend: str, database_url: str | None):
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
            if self.pg:
                # The database may use a language-aware default collation. Directory
                # boundaries always use byte order, including for existing v1 catalogs.
                c.exec_driver_sql(
                    'CREATE INDEX IF NOT EXISTS mcs_path_bytes ON mcs_files (space, path COLLATE "C")'
                )
            row = c.execute(sa.select(spaces).where(spaces.c.space == space)).first()
            if row is None:
                c.execute(spaces.insert().values(space=space, backend=backend, version=1))
            elif row.backend != backend or row.version != 1:
                raise Conflict("Catalog provider or schema version mismatch")
        self.scoped = files.c.space == space
        self.joined = (
            sa.select(files, blobs.c.key, blobs.c.codec, blobs.c.size, blobs.c.stored_size)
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

    def _below(self, directory: str) -> sa.ColumnElement[bool]:
        # In binary order the byte after '/' is '0'. This half-open range
        # also matches names containing literal SQL wildcards.
        name = files.c.path.collate("C") if self.pg else files.c.path
        return sa.and_(name >= directory + "/", name < directory + "0")

    def check_slot(self, c: Connection, path: str) -> None:
        logical(path)
        parts = path.split("/")
        ancestors = ["/".join(parts[:i]) for i in range(1, len(parts) + 1)]
        # Independent EXISTS predicates let SQLite seek both keys instead of scanning a space.
        ancestor = sa.exists().where(self.scoped, files.c.path.in_(ancestors))
        descendant = sa.exists().where(self.scoped, self._below(path))
        if c.scalar(sa.select(sa.or_(ancestor, descendant))):
            raise Conflict("Path or parent is occupied")

    def find_blob(self, c: Connection, digest: str) -> RowMapping | None:
        return (
            c.execute(sa.select(blobs).where(blobs.c.space == self.space, blobs.c.digest == digest))
            .mappings()
            .one_or_none()
        )

    def queue(self, c: Connection, key: str, delay: int) -> None:
        c.execute(
            garbage.insert().values(space=self.space, key=key, after=int(time.time()) + delay)
        )

    def dequeue(self, c: Connection, key: str) -> None:
        stmt = garbage.delete().where(garbage.c.space == self.space, garbage.c.key == key)
        if c.execute(stmt).rowcount != 1:
            raise Conflict("Upload expired, retry the operation")

    def attach(self, c: Connection, path: str, digest: str, archived: bool = False) -> Record:
        c.execute(
            files.insert().values(space=self.space, path=path, digest=digest, archived=archived)
        )
        return self.lookup(c, path)

    def unlink(self, c: Connection, info: FileInfo) -> None:
        c.execute(files.delete().where(self.scoped, files.c.path == info.path))
        refs = sa.select(files.c.path).where(self.scoped, files.c.digest == info.sha256).limit(1)
        if c.scalar(refs) is None:
            stmt = blobs.delete().where(blobs.c.space == self.space, blobs.c.digest == info.sha256)
            key = c.execute(stmt.returning(blobs.c.key)).scalar_one()
            self.queue(c, key, 3600)

    def page(
        self, directory: str, query: str | None, archived: bool, cursor: str | None, limit: int
    ) -> Page:
        if not 1 <= limit <= 500:
            raise Invalid("Page size must be 1–500")
        prefix = logical(directory, root=True) + "/" if directory else ""
        p = files.c.path
        filters = [self.scoped, files.c.archived == archived]
        if prefix:
            filters.append(self._below(directory))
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
