"""Exercise SQLite contention at job admission without changing the configured timeout."""

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Event

import pytest

from mcp_storage import Storage


@pytest.mark.parametrize("block", [False, True])
def test_unclaimed_download_survives_queue_contention(tmp_path, monkeypatch, block):
    target = tmp_path / "restored"
    with closing(Storage(tmp_path / "host", namespace="queue")) as store:
        store.save("file", b"download")
        job = store.jobs.enqueue_download("file", target)
        entered, ready = Event(), Event()
        claim = store.jobs._claim

        def pause_before_claim(*args, **kwargs):
            entered.set()
            assert ready.wait(30)
            return claim(*args, **kwargs)

        error = None
        with monkeypatch.context() as change, ThreadPoolExecutor(max_workers=1) as pool:
            change.setattr(store.jobs, "_claim", pause_before_claim)
            future = pool.submit(store.jobs.run_pending)
            try:
                assert entered.wait(30)
                with closing(sqlite3.connect(store.jobs.file)) as blocker:
                    if block:
                        blocker.execute("BEGIN EXCLUSIVE")
                    ready.set()
                    try:
                        future.result(timeout=12)
                    except TimeoutError:
                        # An implementation that keeps waiting can now proceed.
                        pass
                    except sqlite3.OperationalError as exc:
                        assert block and exc.sqlite_errorcode == sqlite3.SQLITE_BUSY
                        error = exc
                if error is None:
                    future.result(timeout=30)
            finally:
                ready.set()
        state = store.jobs.status(job.id).state
        print("first pass", state, "exception", error)
        if error is not None:
            assert state == "queued" and not target.exists()
        if state != "done":
            store.jobs.run_pending()
        assert store.jobs.status(job.id).state == "done"
        assert target.read_bytes() == b"download"
        assert store.jobs.run_pending() == []
