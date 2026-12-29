"""Per-name history survives moves. Trash retains the entire lineage until purged."""

import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

import sqlalchemy as sa

from .catalog import Record, blobs, files, garbage, record
from .model import Conflict, FileInfo, Missing, Permission, page_size
from .schema import history, shares

if TYPE_CHECKING:
    from .storage import Storage


@dataclass(frozen=True)
class Revision:
    id: str
    created_ns: int
    file: FileInfo


@dataclass(frozen=True)
class Revisions:
    entries: list[Revision]
    next_cursor: str | None


class Versions:
    def __init__(self, storage: "Storage"):
        self.s = storage
        self.scope = history.c.space == storage._space

    def _page(
        self, removed: bool, cursor: str | None, limit: int, lineage: str | None = None
    ) -> Revisions:
        page_size(limit)
        join = sa.and_(blobs.c.space == history.c.space, blobs.c.digest == history.c.digest)
        stmt = (
            sa.select(
                history,
                blobs.c.key,
                blobs.c.codec,
                blobs.c.size,
                blobs.c.stored_size,
                blobs.c.remote,
            )
            .select_from(history.join(blobs, join))
            .where(self.scope, history.c.removed == removed)
        )
        if lineage is not None:
            stmt = stmt.where(history.c.lineage == lineage)
        with self.s._db.engine.connect() as c:
            if cursor:
                try:
                    value, key = cursor.split("/", 1)
                    ts = int(value)
                    if not 0 <= ts < 2**63 or len(key) != 32:
                        raise ValueError
                except ValueError:
                    from .model import Invalid

                    raise Invalid("Invalid version cursor") from None
                stmt = stmt.where(sa.tuple_(history.c.created, history.c.id) < (ts, key))
            rows = (
                c.execute(
                    stmt.order_by(history.c.created.desc(), history.c.id.desc()).limit(limit + 1)
                )
                .mappings()
                .all()
            )
        entries = [Revision(r["id"], r["created"], record(r).info) for r in rows[:limit]]
        return Revisions(
            entries, f"{entries[-1].created_ns}/{entries[-1].id}" if len(rows) > limit else None
        )

    def list_versions(self, path: str, cursor: str | None = None, limit: int = 50) -> Revisions:
        """List earlier content revisions of this name, newest first."""
        return self._page(False, cursor, limit, self.s._record(path).lineage)

    def restore_version(self, path: str, version_id: str, expected_sha256: str) -> FileInfo:
        """Restore a prior revision and keep the displaced version."""
        self.s._require(Permission.READ, Permission.WRITE, Permission.DELETE)
        db = self.s._db
        with db.transaction() as c:
            current = db.lookup(c, path)
            if current.info.sha256 != expected_sha256:
                raise Conflict("Current file changed")
            row = c.execute(
                sa.select(history).where(
                    self.scope,
                    history.c.lineage == current.lineage,
                    history.c.id == version_id,
                    history.c.removed.is_(False),
                )
            ).first()
            if not row:
                raise Missing("No such version for this file")
            db.retain(c, current, False)
            db.changed(c, files, path)
            c.execute(
                files.update()
                .where(db.scoped, files.c.path == path)
                .values(watch_token=None, digest=row.digest, archived=row.archived, meta=row.meta)
            )
            return db.lookup(c, path).info

    def _trash(self, c: sa.Connection, rec: Record) -> str:
        db = self.s._db
        ident = db.retain(c, rec, True)
        db.changed(c, files, rec.info.path)
        c.execute(files.delete().where(db.scoped, files.c.path == rec.info.path))
        c.execute(
            garbage.update()
            .where(
                garbage.c.space == self.s._space,
                garbage.c.key.in_(
                    sa.select(shares.c.id).where(
                        shares.c.space == self.s._space, shares.c.lineage == rec.lineage
                    )
                ),
            )
            .values(after=0)
        )
        return ident

    def trash(self, path: str, expected_sha256: str) -> dict[str, str]:
        """Retain a recoverable file and its history, freeing the logical name."""
        self.s._require(Permission.DELETE)
        db = self.s._db
        with db.transaction() as c:
            rec = db.lookup(c, path)
            if rec.info.sha256 != expected_sha256:
                raise Conflict("File changed before trashing")
            return {"trash_id": self._trash(c, rec)}

    def list_trash(self, cursor: str | None = None, limit: int = 50) -> Revisions:
        """Browse recoverable deletions."""
        self.s._require(Permission.READ)
        return self._page(True, cursor, limit)

    def restore_trash(self, trash_id: str, destination: str | None = None) -> FileInfo:
        """Restore a trashed file at a free path, keeping earlier revisions."""
        self.s._require(Permission.READ, Permission.WRITE)
        db = self.s._db
        with db.transaction() as c:
            match = sa.and_(self.scope, history.c.id == trash_id, history.c.removed.is_(True))
            row = c.execute(sa.select(history).where(match)).first()
            if not row:
                raise Missing("No such trashed file")
            path = row.path if destination is None else destination
            db.check_slot(c, path)
            rec = db.attach(c, path, row.digest, row.archived, lineage=row.lineage, meta=row.meta)
            c.execute(history.delete().where(match))
            db.changed(c, history, trash_id)
            return rec.info

    def empty_trash(self, limit: int = 100) -> int:
        """Permanently remove up to limit trashed lineages and their prior versions."""
        self.s._require(Permission.DELETE, Permission.MANAGE)
        return self._expire(time.time_ns(), True, limit)

    def _expire(self, before: int, removed: bool, limit: int) -> int:
        db = self.s._db
        with db.transaction() as c:
            rows = c.execute(
                sa.select(history)
                .where(self.scope, history.c.removed == removed, history.c.created <= before)
                .order_by(history.c.created)
                .limit(page_size(limit))
            ).all()
            for row in rows:
                if removed:
                    db.erase_lineage(c, row.lineage, row.digest)
                else:
                    c.execute(history.delete().where(self.scope, history.c.id == row.id))
                    db.changed(c, history, row.id)
                    db.release(c, row.digest)
            return len(rows)
