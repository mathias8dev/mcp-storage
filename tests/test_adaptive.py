from collections import Counter
from types import SimpleNamespace

import opendal
import pytest

from mcp_storage import Codec, Compression, IntegrityError, Storage, adaptive, payload
from mcp_storage.adaptive import MIB, Window, ranges, transfers


def test_window_gains_marginal_samples_and_sustained_slowdown():
    window = Window()
    window.observe(100)
    assert window.limit == 2
    window.observe(105)
    assert window.limit == 2
    window.observe(98)
    assert window.limit == 1
    for _ in range(4):
        window.observe(100)
    assert window.limit == 2
    for rate in [175, 260, 350, 490, 490, 600, 600]:
        window.observe(rate)
    assert window.limit == 8
    window.observe(110)
    assert window.limit == 8
    window.observe(115)
    assert window.limit == 2
    assert window.range_size() == MIB
    window.back_off()
    assert window.limit == 1
    assert window.range_size() == 5 * MIB


def test_retry_only_interrupted_ranges_and_keep_order(monkeypatch):
    sleeps = []
    calls = Counter()
    monkeypatch.setattr(adaptive.time, "sleep", sleeps.append)

    def read(key, offset, size):
        calls[offset] += 1
        if offset == 5 * MIB and calls[offset] == 1:
            raise opendal.exceptions.RateLimited()
        return bytes([offset // MIB]) * size

    result = list(ranges(SimpleNamespace(read=read), "id", 11 * MIB))
    assert [len(block) for block in result] == [5 * MIB, 5 * MIB, MIB]
    assert [block[0] for block in result] == [0, 5, 10]
    assert len(sleeps) == 1 and sleeps[0] > 0
    assert calls == {0: 1, 5 * MIB: 2, 10 * MIB: 1}
    with pytest.raises(IntegrityError):
        list(ranges(SimpleNamespace(read=lambda *a, **k: b""), "id", 12 * MIB))


def test_concurrency_is_bounded_and_transient_failures_back_off(monkeypatch):
    from threading import Event

    delays = []
    backed_off = Event()

    def observe_delay(seconds):
        delays.append(seconds)
        backed_off.set()

    monkeypatch.setattr(adaptive.time, "sleep", observe_delay)
    policy = Window()
    policy.observe(1000)
    calls = Counter()

    def transfer(number):
        calls[number] += 1
        if number == 0:
            # Ensure the failure is observed before the first slot can refill.
            assert backed_off.wait(2)
        if number == 1:
            raise TimeoutError
        return number, 1000

    with pytest.raises(TimeoutError):
        list(transfers(range(40), transfer, policy))
    assert policy.limit == 1
    assert calls == {0: 1, 1: 2}
    assert len(delays) == 1 and delays[0] > 0

    def denied(item):
        raise opendal.exceptions.PermissionDenied()

    with pytest.raises(opendal.exceptions.PermissionDenied):
        list(transfers([1], denied))
    assert len(delays) == 1 and delays[0] > 0


def test_short_receipt_windows_grow_with_demand_and_preserve_order():
    from time import sleep

    pool = adaptive.TransferPool(
        lambda: adaptive.TransferEnvironment(processors=2, memory_bytes=32 * MIB)
    )

    def request(item):
        sleep(0.125)
        return item, 1_000_000

    try:
        assert list(pool.map(range(22), request)) == list(range(22))
        diag = pool.diagnostics()
        assert 1 < diag.peak <= diag.limit <= diag.ceiling == 8
        assert MIB <= diag.range_bytes <= 8 * MIB
        pool.window.rate = 100 * MIB
        assert pool.window.range_size() == 8 * MIB
        assert diag.transferred_bytes == 22_000_000 and diag.latency_ms > 0
    finally:
        pool.close()


def test_refill_before_slowest_request_and_share_budget():
    from threading import Event

    pool = adaptive.TransferPool()
    pool.window.limit = 2
    tail = Event()

    def task(i):
        if i == 0:
            assert tail.wait(2)
        elif i == 2:
            tail.set()
        return i, 100

    try:
        assert list(pool.map(range(10), task)) == list(range(10))
        assert pool.diagnostics().peak == 2
        assert pool.diagnostics().outstanding_bytes == 0
    finally:
        pool.close()


def test_budget_protects_concurrent_transfers_and_cancellation():
    import time
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    pool = adaptive.TransferPool(lambda: adaptive.TransferEnvironment(memory_bytes=16 * MIB))
    pool.window.limit = 3
    busy, release, cancel = Event(), Event(), Event()

    def hold():
        busy.set()
        assert release.wait(3)
        return None, 5 * MIB

    def waiting():
        with adaptive.controlled(cancel=cancel):
            pool.request(lambda: pytest.fail("over budget"), size=5 * MIB)

    try:
        with ThreadPoolExecutor(2) as workers:
            first = workers.submit(pool.request, hold, size=5 * MIB)
            assert busy.wait(2)
            second = workers.submit(waiting)
            for _ in range(100):
                if pool.diagnostics().waiting:
                    break
                time.sleep(0.005)
            assert (
                pool.diagnostics().waiting == 1 and pool.diagnostics().outstanding_bytes == 5 * MIB
            )
            cancel.set()
            with pytest.raises(adaptive.Interrupted):
                second.result(timeout=1)
            release.set()
            first.result(timeout=1)
        assert pool.diagnostics().peak == 1
    finally:
        pool.close()


def test_route_change_power_pressure_and_reservation(monkeypatch):
    from dataclasses import replace

    env = adaptive.TransferEnvironment(processors=8)
    now = [1.0]
    monkeypatch.setattr(adaptive, "time", SimpleNamespace(monotonic=lambda: now[0]))
    pool = adaptive.TransferPool(lambda: env)
    pool.window.limit = 8
    pool.window.rate = 128 * MIB
    assert pool.part_size(100 * MIB) == 8 * MIB
    assert pool.file_slots() == 18
    now[0] += 2
    env = replace(env, power_limited=True, memory_bytes=16 * MIB)
    assert pool.file_slots() == 4 and pool.window.limit == 2
    now[0] += 2
    env = replace(env, route="cell", metered=True)
    assert pool.part_size(10 * MIB) == 8 * MIB
    assert pool.window.limit == 1 and pool.window.rate == 0 and pool.diagnostics().conservative
    assert pool.diagnostics().generation == 2
    pool.close()


def test_provider_cooldown_never_overruns_deadline():
    pool = adaptive.TransferPool()

    def fail():
        raise adaptive.Deferred(30)

    with pytest.raises(adaptive.Interrupted), adaptive.controlled(timeout=0.1):
        pool.request(fail)
    assert pool.diagnostics().cooldown_ms > 0
    with pytest.raises(adaptive.Interrupted), adaptive.controlled(timeout=0.1):
        pool.request(lambda: pytest.fail("request during cooldown"))
    pool.close()


def test_shared_disk_headroom_and_copy_pressure(tmp_path, monkeypatch):
    from mcp_storage import StorageError, staging

    monkeypatch.setattr(staging.os, "statvfs", lambda _: SimpleNamespace(f_bavail=2, f_frsize=MIB))
    with (
        staging.reserve(tmp_path, 2 * MIB),
        pytest.raises(StorageError, match="scratch"),
        staging.reserve(tmp_path, 1),
    ):
        pass
    with staging.reserve(tmp_path, 2 * MIB):
        pass
    copy = staging.LocalCopy()
    initial = copy.size
    copy.observe(initial, 0.2)
    assert copy.size < initial
    reduced = copy.size
    copy.observe(copy.size, 0.0001)
    assert copy.size > reduced


@pytest.mark.parametrize("compression", [Compression.NONE, Compression.FAST, Compression.ARCHIVE])
def test_offload_preserves_representation_without_staging(factory, cloud, monkeypatch, compression):
    store = factory(s3=cloud[0], hybrid=True)
    data = b"abcdef" * 200000
    before = store.save("object", data, compression=compression)

    def no_stage(*args, **kw):
        pytest.fail("temporary copy during offload")

    monkeypatch.setattr(payload.tempfile, "TemporaryFile", no_stage)
    after = store.lifecycle.offload("object")
    assert before.codec == after.codec and before.stored_size == after.stored_size
    assert (
        after.remote and store.read("object", offset=MIB - 1, length=5) == data[MIB - 1 : MIB + 4]
    )


def test_auto_adapts_to_actual_disk_space(factory, monkeypatch):
    from mcp_storage import staging

    free = 0
    monkeypatch.setattr(
        staging.os, "statvfs", lambda _: SimpleNamespace(f_bavail=free, f_frsize=4096)
    )
    store = factory()
    assert store.save("auto", b"A" * MIB).codec == Codec.RAW
    free = 2
    assert store.save("compressed", b"B" * MIB).codec == Codec.ZSTD


def test_auto_falls_back_when_the_filesystem_cannot_create_a_spool(factory, monkeypatch):
    import errno

    def full(*args, **kwargs):
        raise OSError(errno.ENOSPC, "No free inodes")

    cloud = factory()
    monkeypatch.setattr(payload.tempfile, "TemporaryFile", full)
    assert cloud.save("raw", b"A" * MIB).codec == Codec.RAW
    with pytest.raises(adaptive.Deferred, match="scratch"):
        cloud.save("compress", b"B" * MIB, compression=Compression.FAST)
    assert not cloud.exists("compress")


def test_sampler_observes_nested_cgroup_limits_and_reclaimable_memory(tmp_path, monkeypatch):
    mount = tmp_path / "mount"
    parent = mount / "worker.slice"
    worker = parent / "job.scope"
    worker.mkdir(parents=True)
    membership = tmp_path / "membership"
    membership.write_text("0::/worker.slice/job.scope\n")
    meminfo = tmp_path / "meminfo"
    meminfo.write_text("MemFree: 1024 kB\nMemAvailable: 4194304 kB\n")
    monkeypatch.setattr(adaptive, "_CGROUP_MOUNT", mount)
    monkeypatch.setattr(adaptive, "_CGROUP_MEMBERSHIP", membership)
    monkeypatch.setattr(adaptive, "_MEMINFO", meminfo)
    monkeypatch.setattr(adaptive.os, "sched_getaffinity", lambda _: set(range(32)), raising=False)
    (parent / "cpu.max").write_text("250000 100000")
    (worker / "cpu.max").write_text("800000 100000")
    (parent / "memory.max").write_text(str(768 * MIB))
    (parent / "memory.current").write_text(str(256 * MIB))
    (worker / "memory.max").write_text("max")

    first = adaptive.environment()
    assert first.processors == 3
    assert first.memory_bytes == 256 * MIB
    (parent / "memory.current").write_text(str(736 * MIB))
    assert adaptive.environment().memory_bytes == 16 * MIB
    (parent / "memory.max").write_text("max")
    assert adaptive.environment().memory_bytes == 1024 * MIB


def test_request_and_file_limits_scale_with_available_resources():
    resources = adaptive.TransferEnvironment(processors=64, memory_bytes=1024 * MIB)
    pool = adaptive.TransferPool(resources=lambda: resources)
    try:
        # Simulate the higher window already learned by sustained load.
        pool.window.limit = 40
        assert pool.file_slots() == 82
        assert pool.diagnostics().limit == 40
        assert pool.diagnostics().ceiling == 256
    finally:
        pool.close()


def test_rebuilt_video_uses_authenticated_ranges(factory, cloud, tmp_path, monkeypatch):
    from uuid import uuid4

    s3, _ = cloud
    space = "media-" + uuid4().hex
    source = factory(space, s3=s3, cloud_recovery=True)
    data = b"abc" * (4 * MIB) + b"!"
    source.save("video", data, compression=Compression.NONE)
    source.close()
    fresh = Storage(tmp_path / "new", namespace=space, s3=s3, cloud_recovery=True)

    def no_full_download(*args):
        pytest.fail("unexpected full video download")

    monkeypatch.setattr(payload.Objects, "stream", no_full_download)
    try:
        assert (
            fresh.read("video", offset=10 * MIB - 3, length=10) == data[10 * MIB - 3 : 10 * MIB + 7]
        )
        assert fresh.read("video", offset=len(data) - 2, length=5) == data[-2:]
    finally:
        fresh.close()
