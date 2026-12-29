"""Cross actual queue restarts with a simulated clock and local-only providers."""

import errno
import hashlib
import time
from contextlib import closing

import pytest

from mcp_storage import (
    Conflict,
    EncryptionPolicy,
    Invalid,
    JobState,
    LocalKeyProvider,
    QuotaExceeded,
    Storage,
    jobs,
)
from mcp_storage.adaptive import Deferred
from mcp_storage.cloud_tree import CloudTree

TIB = 1024**4


@pytest.mark.parametrize("direction", ["upload", "download"])
def test_three_days_of_deferrals_with_restarts(factory, tmp_path, monkeypatch, direction):
    # Only queue time is accelerated. Each pass persists a real retry and
    # actually closes the store, including the database connection pool.
    now = time.time()
    monkeypatch.setattr(jobs, "work_clock", lambda db, local: now)
    data = b"durable input"
    source = tmp_path / "source"
    destination = tmp_path / "destination"
    source.write_bytes(data)
    with closing(factory()) as s:
        if direction == "upload":
            job = s.jobs.enqueue_upload("video", source)
        else:
            s.save("video", data)
            job = s.jobs.enqueue_download("video", destination)
    faults = (
        Deferred(1800, "paused"),
        ConnectionResetError("network interrupted"),
        OSError(errno.ENETUNREACH, "no route"),
        OSError(errno.ENOSPC, "disk pressure"),
        OSError(errno.EHOSTUNREACH, "provider down"),
        TimeoutError("no response"),
    )
    for hour in range(72):
        with closing(factory()) as s, monkeypatch.context() as change:

            def unavailable(row, hour=hour):
                raise faults[hour % len(faults)].with_traceback(None)

            change.setattr(s.jobs, "_execute", unavailable)
            (waiting,) = s.jobs.run_pending()
            assert waiting.id == job.id and waiting.state == JobState.WAITING
            assert waiting.attempts == hour + 1 and waiting.failures == 0
            assert now < waiting.retry_at <= now + 3600
            assert not s.jobs.run_pending()
            assert not destination.exists()
            assert source.read_bytes() == data
            if direction == "upload":
                assert not s.exists("video")
        now += 3600
    with closing(factory()) as s:
        (done,) = s.jobs.run_pending()
        assert done.state == JobState.DONE and done.id == job.id
        assert done.attempts == 73 and not done.failures
        assert s.read("video") == data
        if direction == "download":
            assert destination.read_bytes() == data
        assert not s.jobs.run_pending()
        assert not s.versions.list_versions("video").entries


@pytest.mark.parametrize("policy", ["create_only", "skip_unchanged", "latest_only", "versioned"])
@pytest.mark.parametrize("release", [True, False])
def test_watch_source_changes_each_pass_before_worker_runs(
    factory, cloud, tmp_path, policy, release
):
    src = tmp_path / "in"
    src.mkdir()
    target = src / "movie"
    target.write_bytes(b"v0")
    root = tmp_path / "app"
    with closing(factory(root=root, s3=cloud[0], cloud_recovery=True)) as s:
        watch = s.backups.watch(src, "out", policy=policy, release_local=release)
        for i in range(1, 33):
            assert s.backups.scan(watch, force=True)
            data = f"v{i}".encode() + b"." * i
            target.write_bytes(data)
            if i % 2 == 0:
                s.backups.run_pending()
            assert target.read_bytes() == data
            assert not s.exists("out/movie")
    with closing(factory(root=root, s3=cloud[0], cloud_recovery=True)) as s:
        assert s.backups.scan(watch, force=True)
        s.backups.run_pending()
        assert s.read("out/movie") == data
        assert target.exists() is not release
        assert len([j for j in s.jobs.list_jobs() if j.state == JobState.DONE]) == 1
        assert not s.versions.list_versions("out/movie").entries
        assert s.admin.quota().reserved_bytes == 0


@pytest.mark.parametrize(
    "size", [0, 1, 2**31 - 1, 2**31, 2**32 + 1, 100 * 1024**3 + 1, TIB, 5 * TIB]
)
@pytest.mark.parametrize("direct", [False, True])
def test_transfer_extremes_last_part_and_quota(factory, cloud, size, direct):
    # No giant payload: negotiate length, send the last inline part or sign
    # its cloud equivalent, then verify reservation accounting on cancellation.
    s = factory(s3=cloud[0], quota_bytes=size + 1)
    t = s.transfers.prepare("movie", size, "a" * 64, direct=direct)
    assert s.admin.quota().reserved_bytes == size
    with pytest.raises(QuotaExceeded):
        s.transfers.prepare("other", 2, "b" * 64)
    with pytest.raises(Invalid):
        t.length(-1)
    with pytest.raises(Invalid):
        t.length(t.count)
    if size:
        last = t.count - 1
        assert last * t.part_size + t.length(last) == size
        if direct:
            assert t.count <= 10000
            assert s.transfers.sign_part(t.id, last).length == t.length(last)
        else:
            chunk = b"a" * t.length(last)
            s.transfers.put(t.id, last, chunk)
            s.transfers.put(t.id, last, chunk)
            with pytest.raises(Conflict):
                s.transfers.put(t.id, last, b"b" * len(chunk))
            progress = s.transfers.status(t.id, position=last, limit=1)
            assert progress.received == [last] and progress.next_position is None
    assert s.transfers.abort(t.id)["aborted"]
    assert s.admin.quota().reserved_bytes == 0
    assert not s.exists("movie")
    for bad_size in (-1, 5 * TIB + 1):
        with pytest.raises(Invalid):
            s.transfers.prepare("other", bad_size, "c" * 64, direct=direct)


@pytest.mark.parametrize("encrypted", [True, False])
@pytest.mark.parametrize("ack", ["before", "after"])
def test_receipt_outage_then_disk_full_then_host_loss(tmp_path, cloud, monkeypatch, encrypted, ack):
    key = EncryptionPolicy(LocalKeyProvider({"trial": b"t" * 32}), "trial") if encrypted else None

    def open_store(name):
        return closing(
            Storage(
                tmp_path / name,
                namespace="receipt",
                s3=cloud[0],
                cloud_recovery=True,
                encryption=key,
            )
        )

    data = b"new contents" * 25000
    source = tmp_path / "source"
    source.write_bytes(data)
    original = CloudTree.write_record

    def interrupt(tree, key, value, **kwargs):
        if "/operations/v1/jobs/" in key:
            if ack == "after":
                original(tree, key, value, **kwargs)
            raise ConnectionResetError("lost ack")
        return original(tree, key, value, **kwargs)

    with open_store("host") as s:
        s.jobs.enable_history("out")
        s.admin.set_quota(3 * len(data))
        s.save("movie", b"old")
        job = s.jobs.enqueue_upload("movie", source, policy="versioned")
        with monkeypatch.context() as change:
            change.setattr(CloudTree, "write_record", interrupt)
            assert s.jobs.run_pending()[0].state == JobState.WAITING
        assert source.read_bytes() == data
    with open_store("host") as s:
        s.jobs.enable_history("out")
        if s.jobs.status(job.id).state != JobState.DONE:
            s.jobs.retry(job.id)
            s.jobs.run_pending()
        assert s.jobs.status(job.id).state == JobState.DONE
        target = tmp_path / "restored"
        download = s.jobs.enqueue_download("movie", target)

        def no_space(*args, **kwargs):
            raise OSError(errno.ENOSPC, "full")

        with monkeypatch.context() as change:
            change.setattr("mcp_storage.download.download", no_space)
            assert s.jobs.run_pending()[0].state == JobState.WAITING
        assert not target.exists()
        assert s.jobs.status(download.id).failures == 0
    (tmp_path / "host").rename(tmp_path / "detached")
    source.rename(tmp_path / "detached-source")
    with open_store("cold") as s:
        s.jobs.enable_history("out")
        assert s.jobs.status(job.id).state == JobState.DONE
        assert s.admin.quota().limit_bytes == 3 * len(data)
        assert s.admin.audit_recovery().tree_matches
        assert len(s.versions.list_versions("movie").entries) == 1
        s.download("movie", target)
        assert hashlib.sha256(target.read_bytes()).digest() == hashlib.sha256(data).digest()
