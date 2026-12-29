"""Run pytest -s tests/qualification_scale.py with disposable roots and database.

Distinguish a bulk catalog fixture, a generated watch provider, and real producers.
"""

import hashlib
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier

import pytest
import sqlalchemy as sa

from mcp_storage import Conflict, QuotaExceeded, Storage, WatchEntry, WatchPage

NAMES = 2_000_000
PRODUCERS = 200


def test_two_million_logical_names(factory):
    # Reuse a single physical payload. Build the fixture in SQL so the measurement
    # concerns reading a large catalog, not the throughput of two million uploads.
    store = factory()
    seed = store.save("seed", b"seed")
    start = time.monotonic()
    with store._db.transaction() as conn:
        if conn.dialect.name == "sqlite":
            numbers = """WITH RECURSIVE n(i) AS (
                SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<999
            ), ids(id) AS (
                SELECT a.i * 1000 + b.i + :first FROM n a CROSS JOIN n b
            )"""
            path = "printf('catalog/%04d/item-%07d', id / 1000, id)"
            uid = "printf('%032x', id + 1)"
        else:
            numbers = "WITH ids(id) AS (SELECT generate_series(:first, :first + 999999))"
            path = "'catalog/' || lpad((id / 1000)::text,4,'0') || '/item-' || lpad(id::text,7,'0')"
            uid = "lpad(to_hex(id + 1),32,'0')"
        sql = sa.text(f"""{numbers}
            INSERT INTO mcs_files (space,path,digest,lineage,generation,meta,archived)
            SELECT :space, {path}, :digest, {uid}, {uid}, '{{}}', false FROM ids""")
        for first in range(0, NAMES, 1_000_000):
            conn.execute(sql, dict(space=store._space, digest=seed.sha256, first=first))
    print("seed_seconds", time.monotonic() - start, flush=True)
    start = time.monotonic()
    totals = store.admin.stats()
    assert totals.files == NAMES + 1
    assert totals.retained_unique_bytes == 4
    assert totals.logical_bytes == (NAMES + 1) * 4
    assert store.directories.size("catalog").files == NAMES
    folders = []
    cursor = None
    for _ in range(4):
        page = store.list_files("catalog", limit=500, cursor=cursor)
        folders.extend(page.directories)
        cursor = page.next_cursor
    assert cursor is None
    assert folders == [f"catalog/{i:04d}" for i in range(2000)]
    for index in (0, 999, 1000, 1999):
        folder = folders[index]
        one = store.list_files(folder, limit=500)
        assert one.next_cursor
        two = store.list_files(folder, cursor=one.next_cursor, limit=500)
        assert two.next_cursor is None
        assert [f.path for f in one.files + two.files] == [
            f"{folder}/item-{index * 1000 + i:07d}" for i in range(1000)
        ]
    end = f"catalog/1999/item-{NAMES - 1:07d}"
    assert [f.path for f in store.list_files(search="item-1999999").files] == [end]
    store.rename(end, "renamed")
    assert not store.exists(end) and store.read("renamed") == b"seed"
    store.delete("renamed", expected_sha256=seed.sha256)
    assert store.read("catalog/0000/item-0000000") == b"seed"
    assert store.admin.quota().used_bytes == 4
    print("query_and_mutation_seconds", time.monotonic() - start, flush=True)


def test_discovery_two_million_logical_entries_after_restart(tmp_path):
    size = NAMES + 3

    class GeneratedSource:
        seen = 0

        def access(self, source):
            raise AssertionError("A discovery scan should not read file contents")

        def identify(self, root):
            return "revision"

        def page(self, root, identity, folder, position, limit):
            assert identity == "revision" and folder == ""
            assert position == self.seen
            end = min(size, position + limit)
            self.seen = end
            return WatchPage(
                [
                    WatchEntry(f"{i}.mov" if i % 1000 == 0 else f"{i}.tmp", False, str(i), 1)
                    for i in range(position, end)
                ],
                end if end < size else None,
            )

    source = GeneratedSource()

    def open_store():
        s = Storage(tmp_path, namespace="scan")
        s.backups.register_source("generated", source)
        return closing(s)

    with open_store() as store:
        watch = store.backups.watch_folder("", "out", exclude=["**/*.tmp"])
        for _ in range(2000):
            assert not store.backups.scan(watch.id, force=True, limit=500)
        assert source.seen == NAMES // 2
    with open_store() as store:
        for _ in range(2003):
            if store.backups.scan(watch.id, force=True, limit=500):
                break
        status = store.backups.status(watch.id)
        assert status.error is None and not status.scanning
        assert source.seen == size
        assert status.counts["queued"] == 2001
        found = []
        after = None
        while page := store.jobs.list_jobs(after=after, limit=500):
            found.extend(j.path for j in page)
            assert len(found) <= 2001
            after = page[-1].id
        assert sorted(found) == sorted(f"out/{i}.mov" for i in range(0, size, 1000))


@pytest.mark.parametrize("scenario", ["distinct", "identical", "same-name", "quota", "overwrite"])
def test_simultaneous_producers(factory, scenario):
    store = factory(quota_bytes=400 if scenario == "quota" else None)
    if scenario == "overwrite":
        original = store.save("one", b"original")
    gate = Barrier(PRODUCERS, timeout=60)
    start = time.monotonic()

    def produce(index):
        data = (0 if scenario == "identical" else index).to_bytes(4, "big")
        name = "one" if scenario in ("same-name", "overwrite") else f"x/{index}"
        gate.wait()
        try:
            if scenario == "overwrite":
                item = store.update(name, data, original.sha256)
            else:
                item = store.save(name, data)
            assert item.sha256 == hashlib.sha256(data).hexdigest()
            return "ok", name, data
        except (QuotaExceeded, Conflict) as exc:
            return type(exc).__name__, name, data

    with ThreadPoolExecutor(max_workers=PRODUCERS) as pool:
        futures = [pool.submit(produce, i) for i in range(PRODUCERS)]
    errors = Counter(type(f.exception()).__name__ for f in futures if f.exception() is not None)
    results = [f.result() for f in futures if f.exception() is None]
    counts = Counter(outcome for outcome, _, _ in results)
    print(scenario, "duration", time.monotonic() - start, counts, errors, flush=True)
    for result, name, data in results:
        if result == "ok":
            assert store.read(name) == data
    assert store.admin.quota().reserved_bytes == 0
    assert not errors, [str(f.exception())[:100] for f in futures if f.exception()][:2]
    if scenario in ("same-name", "overwrite"):
        assert counts == {"ok": 1, "Conflict": PRODUCERS - 1}
        assert store.admin.stats().versions == int(scenario == "overwrite")
    elif scenario == "quota":
        assert counts == {"ok": 100, "QuotaExceeded": PRODUCERS - 100}
    else:
        assert counts == {"ok": PRODUCERS}
    assert store.admin.stats().files == counts["ok"]
    if scenario == "identical":
        assert store.admin.quota().used_bytes == 4
