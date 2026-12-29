"""Namespace tree operations. Bulk moves are catalog transactions, independent of byte size."""

from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING
from uuid import uuid4

import sqlalchemy as sa

from .catalog import blobs, files, record
from .model import Conflict, Invalid, Missing, Permission, logical, metadata_json, page_size
from .schema import folders

if TYPE_CHECKING:
    from .storage import Storage


class Operation(StrEnum):
    RENAME = "rename"
    COPY = "copy"
    TRASH = "trash"
    ARCHIVE = "archive"
    RESTORE = "restore"


@dataclass(frozen=True)
class Change:
    __pydantic_config__ = {"extra": "forbid"}
    operation: Operation
    path: str
    expected_sha256: str
    destination: str | None = None


@dataclass(frozen=True)
class Tree:
    paths: list[str]
    next_cursor: str | None


@dataclass(frozen=True)
class DirectorySize:
    files: int
    logical_bytes: int
    unique_bytes: int
    encoded_bytes: int


class Directories:
    def __init__(self, storage: "Storage"):
        self.s = storage
        self.db = storage._db
        self.scope = folders.c.space == storage._space

    def create(self, path: str) -> dict[str, str]:
        """Create an explicit empty folder. Missing ancestors are implicit."""
        self.s._require(Permission.WRITE)
        with self.db.transaction() as c:
            self.db.check_slot(c, path)
            c.execute(folders.insert().values(space=self.s._space, path=path))
            self.db.changed(c, folders, path)
        return {"path": path}

    def _move(self, path: str, destination: str, copy: bool) -> dict[str, int]:
        logical(path)
        logical(destination)
        if destination == path or destination.startswith(path + "/"):
            raise Invalid("Cannot nest a directory within itself")
        scope = self.db.scoped & self.db.below(files.c.path, path)
        dirs = self.scope & ((folders.c.path == path) | self.db.below(folders.c.path, path))
        with self.db.transaction() as c:
            self.db.check_slot(c, destination)
            # Check expansion before any row changes, also on SQLite where VARCHAR is unbounded.
            for table, where in ((files, scope), (folders, dirs)):
                p = table.c.path
                length = (
                    sa.func.octet_length(p)
                    if self.db.pg
                    else sa.func.length(sa.cast(p, sa.LargeBinary))
                )
                depth = sa.func.length(p) - sa.func.length(sa.func.replace(p, "/", ""))
                bad = sa.or_(
                    length - len(path.encode()) + len(destination.encode()) > 1024,
                    depth - path.count("/") + destination.count("/") >= 64,
                )
                if c.scalar(sa.select(p).where(where, bad).limit(1)):
                    raise Invalid("A destination path would exceed storage limits")
            moved = sa.literal(destination) + sa.func.substr(files.c.path, len(path) + 1)
            subdir = sa.literal(destination) + sa.func.substr(folders.c.path, len(path) + 1)
            if self.db.recovery:
                for table, where, new_path in ((files, scope, moved), (folders, dirs, subdir)):
                    if not copy:
                        self.db.recovery.mark(c, table, sa.select(table.c.path).where(where))
                    self.db.recovery.mark(c, table, sa.select(new_path).where(where))
            if copy:
                uid = (
                    sa.func.replace(sa.cast(sa.func.gen_random_uuid(), sa.Text), "-", "")
                    if self.db.pg
                    else sa.func.lower(sa.func.hex(sa.func.randomblob(16)))
                )
                names = sa.select(
                    files.c.space, moved, files.c.digest, files.c.archived, files.c.meta, uid
                ).where(scope)
                copies = sa.select(folders.c.space, subdir).where(dirs)
                a = int(c.scalar(sa.select(sa.func.count()).select_from(files).where(scope)) or 0)
                b = int(c.scalar(sa.select(sa.func.count()).select_from(folders).where(dirs)) or 0)
                c.execute(
                    files.insert().from_select(
                        ["space", "path", "digest", "archived", "meta", "lineage"], names
                    )
                )
                c.execute(folders.insert().from_select(["space", "path"], copies))
            else:
                self.db.vacate(c, sa.select(files.c.path).where(scope))
                a = c.execute(
                    files.update()
                    .where(scope)
                    .values(path=moved, watch_token=None, generation=uuid4().hex)
                ).rowcount
                b = c.execute(folders.update().where(dirs).values(path=subdir)).rowcount
            if a + b == 0:
                raise Missing("No such directory")
            return {"files": a, "explicit_directories": b}

    def move(self, path: str, destination: str) -> dict[str, int]:
        """Move a tree and its history, without replacing existing names."""
        self.s._require(Permission.READ, Permission.WRITE, Permission.DELETE)
        return self._move(path, destination, False)

    def copy(self, path: str, destination: str) -> dict[str, int]:
        """Copy current entries in one transaction. File bytes stay shared."""
        self.s._require(Permission.READ, Permission.WRITE)
        return self._move(path, destination, True)

    def delete(self, path: str, expected_files: int = 0) -> dict[str, int]:
        """Remove folders and trash all contained files if their count matches."""
        self.s._require(Permission.READ, Permission.DELETE)
        logical(path)
        scope = self.db.below(files.c.path, path)
        with self.db.transaction() as c:
            total = c.scalar(
                sa.select(sa.func.count()).select_from(files).where(self.db.scoped, scope)
            )
            if total != expected_files:
                raise Conflict("Pass the current directory file count to confirm recursive removal")
            while True:
                batch = c.execute(self.db.joined.where(scope).limit(100)).mappings().all()
                if not batch:
                    break
                for row in batch:
                    self.s.versions._trash(c, record(row))
            dirs = self.scope & ((folders.c.path == path) | self.db.below(folders.c.path, path))
            if self.db.recovery:
                self.db.recovery.mark(c, folders, sa.select(folders.c.path).where(dirs))
            count = c.execute(folders.delete().where(dirs)).rowcount
            if not total and not count:
                raise Missing("No such directory")
            return {"trashed": expected_files, "explicit_directories": count}

    def tree(self, directory: str = "", cursor: str | None = None, limit: int = 100) -> Tree:
        """List recursive paths, including archived names. Explicit folders end in a slash."""
        self.s._require(Permission.READ)
        page_size(limit)
        logical(directory, root=True)
        a = sa.select(files.c.path.label("name")).where(self.db.scoped)
        b = sa.select((folders.c.path + "/").label("name")).where(self.scope)
        if directory:
            a = a.where(self.db.below(files.c.path, directory))
            b = b.where(self.db.below(folders.c.path, directory))
        nodes = sa.union_all(a, b).subquery()
        q = sa.select(nodes.c.name)
        if cursor:
            q = q.where(nodes.c.name > cursor)
        with self.db.engine.connect() as c:
            results = list(c.scalars(q.order_by(nodes.c.name).limit(limit + 1)))
        return Tree(results[:limit], results[limit - 1] if len(results) > limit else None)

    def size(self, directory: str = "") -> DirectorySize:
        """Logical and distinct original and encoded sizes, including archived names."""
        self.s._require(Permission.READ)
        logical(directory, root=True)
        refs = sa.select(files.c.digest, sa.func.count().label("n")).where(self.db.scoped)
        if directory:
            refs = refs.where(self.db.below(files.c.path, directory))
        counts = refs.group_by(files.c.digest).subquery()
        stmt = (
            sa.select(
                sa.func.sum(counts.c.n),
                sa.func.sum(counts.c.n * blobs.c.size),
                sa.func.sum(blobs.c.size),
                sa.func.sum(blobs.c.stored_size),
            )
            .select_from(counts.join(blobs, counts.c.digest == blobs.c.digest))
            .where(blobs.c.space == self.s._space)
        )
        with self.db.engine.connect() as c:
            row = c.execute(stmt).one()
        return DirectorySize(*(int(n or 0) for n in row))

    def batch(self, changes: list[Change]) -> dict[str, int]:
        """Apply up to 100 digest-checked rename, copy, trash, archive or restore operations atomically."""
        self.s._require(Permission.READ, Permission.WRITE, Permission.DELETE)
        if not 1 <= len(changes) <= 100:
            raise Invalid("Batch size must be 1–100")
        with self.db.transaction() as c:
            for change in changes:
                current = self.db.lookup(c, change.path)
                item = current.info
                if item.sha256 != change.expected_sha256:
                    raise Conflict("Batch file changed")
                op = Operation(change.operation)
                target = files.update().where(self.db.scoped, files.c.path == change.path)
                if op in (Operation.COPY, Operation.RENAME):
                    dest = change.destination or ""
                    self.db.check_slot(c, dest)
                    if op == Operation.COPY:
                        self.db.attach(
                            c, dest, item.sha256, item.archived, meta=metadata_json(item.metadata)
                        )
                    else:
                        c.execute(target.values(path=dest, watch_token=None))
                        self.db.changed(c, files, change.path, dest)
                elif op == Operation.TRASH:
                    self.s.versions._trash(c, current)
                else:
                    c.execute(target.values(archived=op == Operation.ARCHIVE))
                    self.db.changed(c, files, change.path)
        return {"applied": len(changes)}
