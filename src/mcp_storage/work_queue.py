"""Durable job and discovery state, local by default or shared by an explicit worker group."""

import hashlib
import sqlite3
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from itertools import batched
from threading import Lock
from typing import Any

import sqlalchemy as sa

JOBS = """CREATE TABLE IF NOT EXISTS jobs(
    id TEXT PRIMARY KEY, path TEXT NOT NULL, local TEXT NOT NULL,
    direction TEXT NOT NULL, state TEXT NOT NULL, size BIGINT NOT NULL,
    stamp TEXT, digest TEXT, compression TEXT NOT NULL,
    confirmed BIGINT NOT NULL DEFAULT 0, attempts BIGINT NOT NULL DEFAULT 0,
    retry_at DOUBLE PRECISION NOT NULL DEFAULT 0, error TEXT,
    owner TEXT, expires DOUBLE PRECISION NOT NULL DEFAULT 0, cancel INTEGER NOT NULL DEFAULT 0,
    policy TEXT NOT NULL DEFAULT 'create_only', baseline TEXT, generation TEXT,
    failures BIGINT NOT NULL DEFAULT 0, revision TEXT, provider TEXT{order}
)"""

JOB_INDEXES = (
    "CREATE INDEX IF NOT EXISTS due ON jobs(state,retry_at,expires)",
    """CREATE UNIQUE INDEX IF NOT EXISTS active ON jobs(direction,path,local)
       WHERE state IN ('queued','running','waiting')""",
)

WATCHES = (
    "CREATE TABLE IF NOT EXISTS watch_publications(address TEXT PRIMARY KEY, payload TEXT)",
    "CREATE TABLE IF NOT EXISTS history_issues(scope TEXT PRIMARY KEY, invalid BIGINT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS imported_receipts(scope TEXT PRIMARY KEY)",
    """CREATE TABLE IF NOT EXISTS job_origins(
        job TEXT PRIMARY KEY, source TEXT NOT NULL, stamp TEXT NOT NULL,
        submitted_ns BIGINT NOT NULL, snapshot INTEGER NOT NULL)""",
    "CREATE INDEX IF NOT EXISTS latest_origin ON job_origins(source,submitted_ns)",
    "CREATE TABLE IF NOT EXISTS recovered_sources(provider TEXT PRIMARY KEY)",
    """CREATE TABLE IF NOT EXISTS scan_issues(
        watch TEXT NOT NULL, relative TEXT NOT NULL, PRIMARY KEY(watch,relative))""",
    """CREATE TABLE IF NOT EXISTS watches(
        id TEXT PRIMARY KEY, source TEXT NOT NULL, root_id TEXT NOT NULL,
        destination TEXT UNIQUE NOT NULL, options TEXT NOT NULL,
        next_at DOUBLE PRECISION NOT NULL DEFAULT 0, pass BIGINT NOT NULL DEFAULT 0,
        scanning INTEGER NOT NULL DEFAULT 0, error TEXT, checked_at DOUBLE PRECISION NOT NULL DEFAULT 0)""",
    """CREATE TABLE IF NOT EXISTS scan_dirs(
        watch TEXT NOT NULL, relative TEXT NOT NULL, position BIGINT DEFAULT 0,
        stamp TEXT, PRIMARY KEY(watch,relative))""",
    """CREATE TABLE IF NOT EXISTS scan_entries(
        watch TEXT NOT NULL, relative TEXT NOT NULL, name {binary} NOT NULL,
        PRIMARY KEY(watch,relative,name))""",
    """CREATE TABLE IF NOT EXISTS release_attempts(
        watch TEXT NOT NULL, job TEXT NOT NULL, attempted_at DOUBLE PRECISION NOT NULL,
        PRIMARY KEY(watch,job))""",
    """CREATE TABLE IF NOT EXISTS links(
        watch TEXT NOT NULL, relative TEXT NOT NULL, job TEXT NOT NULL,
        pass BIGINT NOT NULL, previous TEXT NOT NULL, released INTEGER DEFAULT 0,
        PRIMARY KEY(watch,relative))""",
    "CREATE INDEX IF NOT EXISTS link_job ON links(job)",
    "CREATE INDEX IF NOT EXISTS pending_release ON links(watch,released,job)",
    "CREATE INDEX IF NOT EXISTS unseen ON links(watch,pass)",
)


def sqlite_schema(db: sqlite3.Connection) -> None:
    db.execute(JOBS.format(order=""))
    for query in JOB_INDEXES:
        db.execute(query)
    additions = {
        "policy": "TEXT NOT NULL DEFAULT 'create_only'",
        "baseline": "TEXT",
        "generation": "TEXT",
        "failures": "BIGINT NOT NULL DEFAULT 0",
        "revision": "TEXT",
        "provider": "TEXT",
    }
    columns = {row[1] for row in db.execute("PRAGMA table_info(jobs)")}
    if additions.keys() - columns:
        db.execute("BEGIN IMMEDIATE")
        columns = {row[1] for row in db.execute("PRAGMA table_info(jobs)")}
        for name, kind in additions.items():
            if name not in columns:
                db.execute(f"ALTER TABLE jobs ADD COLUMN {name} {kind}")
        db.commit()
    for query in WATCHES:
        db.execute(query.format(binary="BLOB"))


class _Row:
    def __init__(self, value: sa.Row[Any]):
        self.value = value

    def __getitem__(self, key: int | str) -> Any:
        return self.value._mapping[key] if isinstance(key, str) else self.value[key]

    def __iter__(self) -> Iterator[Any]:
        return iter(self.value)


class _Result:
    def __init__(self, result: sa.CursorResult[Any]):
        self._result = result

    @property
    def rowcount(self) -> int:
        return self._result.rowcount

    def fetchone(self) -> _Row | None:
        row = self._result.fetchone()
        return _Row(row) if row is not None else None

    def fetchall(self) -> list[_Row]:
        return [_Row(row) for row in self._result.fetchall()]

    def __iter__(self) -> Iterator[_Row]:
        return (_Row(row) for row in self._result)


class _SharedConnection:
    def __init__(self, connection: sa.Connection, lock_id: int):
        self._connection = connection
        self._lock_id = lock_id

    @staticmethod
    def _query(query: str) -> str:
        # All SQL here is SDK-owned, and user values are always bound separately.
        return query.replace("?", "%s").replace("rowid", "enqueue_order")

    def execute(self, query: str, values: Iterable[object] = ()) -> _Result:
        if query == "BEGIN IMMEDIATE":
            return _Result(
                self._connection.exec_driver_sql(
                    "SELECT pg_advisory_xact_lock(%s)", (self._lock_id,)
                )
            )
        return _Result(self._connection.exec_driver_sql(self._query(query), tuple(values)))

    def executemany(self, query: str, values: Iterable[Iterable[object]]) -> _Result:
        result = self._connection.exec_driver_sql("SELECT 1 WHERE FALSE")
        for group in batched((tuple(row) for row in values), 256):
            result = self._connection.exec_driver_sql(self._query(query), list(group))
        return _Result(result)

    def clock(self) -> float:
        value = self._connection.exec_driver_sql(
            "SELECT EXTRACT(epoch FROM clock_timestamp())"
        ).scalar_one()
        return float(value)


type WorkDB = sqlite3.Connection | _SharedConnection
type WorkRow = sqlite3.Row | _Row


class SharedWork:
    def __init__(self, engine: sa.Engine, scope: str):
        token = hashlib.sha256(scope.encode()).digest()
        self.schema = "mcs_work_" + token.hex()[:40]
        self.lock_id = int.from_bytes(token[:8], "big", signed=True)
        self.engine = engine
        self.ready = False
        self.lock = Lock()

    def _initialize(self) -> None:
        with self.lock:
            if self.ready:
                return
            with self.engine.begin() as conn:
                conn.exec_driver_sql("SELECT pg_advisory_xact_lock(%s)", (self.lock_id,))
                conn.exec_driver_sql(f"CREATE SCHEMA IF NOT EXISTS {self.schema}")
                conn.exec_driver_sql(f"SET LOCAL search_path TO {self.schema}")
                conn.exec_driver_sql(
                    JOBS.format(order=", enqueue_order BIGINT GENERATED BY DEFAULT AS IDENTITY")
                )
                conn.exec_driver_sql("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS provider TEXT")
                for query in (*JOB_INDEXES, *WATCHES):
                    conn.exec_driver_sql(query.format(binary="BYTEA"))
            self.ready = True

    @contextmanager
    def open(self) -> Iterator[WorkDB]:
        if not self.ready:
            self._initialize()
        with self.engine.begin() as conn:
            conn.exec_driver_sql(f"SET LOCAL search_path TO {self.schema}")
            yield _SharedConnection(conn, self.lock_id)


def work_clock(db: WorkDB, local: Callable[[], float]) -> float:
    return db.clock() if isinstance(db, _SharedConnection) else float(local())
