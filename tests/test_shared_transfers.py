import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest

from mcp_storage import Interrupted, TransferEnvironment, adaptive, controlled
from mcp_storage.adaptive import MIB, TransferPool


def test_reject_unlikely_completion_before_dispatch():
    pool = TransferPool(resources=TransferEnvironment)
    pool.window.rate = MIB
    pool.window.latency = 0.1
    try:
        with controlled(timeout=1):
            with pytest.raises(Interrupted, match="unlikely"):
                pool.request(lambda: pytest.fail("unexpected dispatch"), size=2 * MIB)
            assert pool.request(lambda: (True, 1024), size=1024)
        assert not pool.diagnostics().waiting
    finally:
        pool.close()


def test_file_rotation_and_bounded_bypass():
    env = TransferEnvironment(memory_bytes=16 * MIB)
    pool = TransferPool(resources=lambda: env)
    pool.window.limit = 2
    gate = Event()
    entered = Event()
    order = []

    def hold():
        entered.set()
        assert gate.wait(5)
        return None, 0

    def queue(owner, size):
        return pool.request(lambda: (order.append(owner), 0), owner=owner, size=size)

    def waiting(count):
        deadline = time.monotonic() + 5
        while pool.diagnostics().waiting != count:
            assert time.monotonic() < deadline
            time.sleep(0.005)

    try:
        with ThreadPoolExecutor(max_workers=8) as threads:
            active = threads.submit(pool.request, hold, size=6 * MIB)
            try:
                assert entered.wait(5)
                large = [threads.submit(queue, "movie", 8 * MIB) for _ in range(3)]
                waiting(3)
                threads.submit(queue, "thumb", MIB).result(5)
                waiting(3)
                b = threads.submit(queue, "song", MIB)
                waiting(4)
                c = threads.submit(queue, "image", MIB)
                waiting(5)
                assert order == ["thumb"]
                pool.window.limit = 1
            finally:
                gate.set()
            for f in [active, *large, b, c]:
                f.result(5)
        assert order == ["thumb", "movie", "song", "image", "movie", "movie"]
    finally:
        pool.close()


@pytest.mark.parametrize("operation", ["read", "range", "repair", "verify"])
def test_one_overlapping_call_per_object(factory, cloud, monkeypatch, operation):
    s3, client = cloud
    s = factory(s3=s3, cloud_recovery=True)
    s.save("movie", b"abcdef")
    joined = Event()
    entered = Event()
    release = Event()
    wait = adaptive.wait

    def watching(futures, **kw):
        if kw.get("timeout") == 0.1:
            joined.set()
        return wait(futures, **kw)

    monkeypatch.setattr(adaptive, "wait", watching)
    provider = s._objects
    if operation == "repair":
        client.delete_object(Bucket=s3.bucket, Key=f"{s._space}/_mcs/v1/files/movie.json")

        def work():
            return s.admin.repair_file("movie")

        obj, method = provider, "verified_blocks"
    elif operation == "verify":

        def work():
            return s.admin.verify("movie")

        obj, method = provider, "stream"
    else:

        def work():
            return s.read("movie", offset=1, length=2) if operation == "range" else s.read("movie")

        obj, method = provider.pool, "request"
    original = getattr(obj, method)
    calls = []

    def slow(*args, **kwargs):
        calls.append(1)
        entered.set()
        assert release.wait(5)
        return original(*args, **kwargs)

    monkeypatch.setattr(obj, method, slow)
    with ThreadPoolExecutor(max_workers=2) as threads:
        a = threads.submit(work)
        try:
            assert entered.wait(5)
            b = threads.submit(work)
            assert joined.wait(5)
        finally:
            release.set()
        assert a.result() == b.result()
    assert len(calls) == 1
    work()
    assert len(calls) == 2


def test_interrupted_leader_does_not_cancel_follower(monkeypatch):
    group = adaptive.InFlight()
    joined = Event()
    started = Event()
    wait = adaptive.wait

    def watching(*a, **kw):
        joined.set()
        return wait(*a, **kw)

    monkeypatch.setattr(adaptive, "wait", watching)

    def cancel():
        started.set()
        assert joined.wait(5)
        raise Interrupted("cancelled")

    with ThreadPoolExecutor(max_workers=2) as threads:
        a = threads.submit(group.run, 1, cancel)
        assert started.wait(5)
        b = threads.submit(group.run, 1, lambda: 7)
        with pytest.raises(Interrupted):
            a.result()
        assert b.result() == 7
