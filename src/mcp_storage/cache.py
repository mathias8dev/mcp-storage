"""Local, disposable, byte-limited LRU for verified cloud downloads."""

import hashlib
import sqlite3
import tempfile
import time
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from typing import IO

from .catalog import Record
from .payload import BLOCK, consume


class Cache:
    def __init__(self, root: Path, space: str, quota: int):
        self.path = root / f"cache-{space}.sqlite3"
        self.quota = quota
        with self._connection() as db:
            db.execute("PRAGMA auto_vacuum=FULL")
            db.execute("""CREATE TABLE IF NOT EXISTS cache(
                id INTEGER PRIMARY KEY, key TEXT UNIQUE, touched INTEGER, data BLOB)""")
            db.execute("CREATE INDEX IF NOT EXISTS lru ON cache(touched)")
            db.execute("BEGIN IMMEDIATE")
            self._trim(db, 0)

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        with closing(sqlite3.connect(self.path, timeout=30)) as db, db:
            yield db

    def _trim(self, db: sqlite3.Connection, reserve: int) -> None:
        used = db.execute("SELECT coalesce(sum(length(data)),0) FROM cache").fetchone()[0]
        while used + reserve > self.quota:
            row = db.execute(
                "DELETE FROM cache WHERE id=(SELECT id FROM cache ORDER BY touched LIMIT 1) RETURNING length(data)"
            ).fetchone()
            used -= row[0]

    def _store(self, rec: Record, source: IO[bytes]) -> None:
        with self._connection() as db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM cache WHERE key=?", (rec.key,)).fetchone():
                return
            self._trim(db, rec.info.size)
            row = db.execute(
                "INSERT INTO cache(key,touched,data) VALUES(?,?,zeroblob(?)) RETURNING id",
                (rec.key, time.time_ns(), rec.info.size),
            ).fetchone()
            source.seek(0)
            with db.blobopen("cache", "data", row[0]) as blob:
                for chunk in consume(source):
                    blob.write(chunk)

    def _load(self, rec: Record, target: IO[bytes]) -> bool:
        with self._connection() as db:
            row = db.execute(
                "UPDATE cache SET touched=? WHERE key=? RETURNING id", (time.time_ns(), rec.key)
            ).fetchone()
            if not row:
                return False
            sha = hashlib.sha256()
            with db.blobopen("cache", "data", row[0], readonly=True) as blob:
                for chunk in consume(blob):
                    sha.update(chunk)
                    target.write(chunk)
            if sha.hexdigest() == rec.info.sha256 and target.tell() == rec.info.size:
                return True
            db.execute("DELETE FROM cache WHERE key=?", (rec.key,))
            target.seek(0)
            target.truncate()
            return False

    def stream(self, rec: Record, fetch: Callable[[Record], Iterator[bytes]]) -> Iterator[bytes]:
        # Keep each SQLite blob below the SQLite row size limit. Large streams bypass caching.
        if not 0 < rec.info.size <= min(self.quota, 512 * BLOCK):
            yield from fetch(rec)
            return
        with tempfile.TemporaryFile(dir=self.path.parent) as temp:
            if self._load(rec, temp):
                temp.seek(0)
                yield from consume(temp)
            else:
                for chunk in fetch(rec):
                    temp.write(chunk)
                    yield chunk
                self._store(rec, temp)

    def used(self) -> int:
        with self._connection() as db:
            return int(db.execute("SELECT coalesce(sum(length(data)),0) FROM cache").fetchone()[0])

    def evict(self, key: str | None = None) -> int:
        with self._connection() as db:
            if key is None:
                return db.execute("DELETE FROM cache").rowcount
            return db.execute("DELETE FROM cache WHERE key=?", (key,)).rowcount
