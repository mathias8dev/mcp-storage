"""Protect the work bound for paged discovery in a large, flat directory."""

import os
from contextlib import contextmanager
from pathlib import Path

import pytest


@pytest.mark.parametrize("page_size", [50, 500])
def test_paged_discovery_visits_each_entry_at_most_twice(factory, tmp_path, monkeypatch, page_size):
    source = tmp_path / "captures"
    source.mkdir()
    files = 20_001
    for index in range(files):
        (source / f"capture-{index:05d}").touch()
    store = factory(root=tmp_path / "store")
    watch = store.backups.watch(source, "archive")
    scandir = os.scandir
    visits = 0

    def counted(entries):
        nonlocal visits
        for entry in entries:
            visits += 1
            yield entry

    @contextmanager
    def instrumented(path):
        with scandir(path) as entries:
            yield counted(entries) if Path(path) == source else entries

    monkeypatch.setattr("mcp_storage.watch.os.scandir", instrumented)
    for _ in range((files + page_size - 1) // page_size + 1):
        before = visits
        done = store.backups.scan(watch, limit=page_size)
        assert visits - before <= page_size
        if done:
            break
    else:
        pytest.fail("Discovery did not finish in one pass")
    assert visits <= 2 * files
