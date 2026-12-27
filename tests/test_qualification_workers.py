"""Exercise independent processes sharing one catalog and one S3 namespace."""

import os
import random
import signal
import subprocess
import sys
import time
from contextlib import closing, contextmanager

import pytest

from mcp_storage import Compression, Conflict, JobState, Storage, multipart
from mcp_storage.adaptive import MIB
from mcp_storage.schema import multipart as sessions

WORKER = r"""
import os
import sys
import time
from pathlib import Path

from mcp_storage import S3, Storage, controlled, multipart
from mcp_storage.cloud_tree import CloudTree

root, namespace, bucket, endpoint, marker, phase, target = sys.argv[1:]
store = Storage(root, namespace=namespace, s3=S3(bucket, "us-east-1", endpoint, "test", "test"),
                database_url=os.environ.get("MCS_WORKER_DB"), cloud_recovery=True,
                shared_job_group=os.environ.get("MCS_WORKER_GROUP"))

def wait_for_termination():
    Path(marker).touch()
    deadline = time.monotonic() + 50
    while time.monotonic() < deadline:
        time.sleep(0.05)
    raise RuntimeError("The controller did not stop the test worker")

if phase == "download":
    def stop_after_receipt(size):
        if size:
            wait_for_termination()

    with controlled(progress=stop_after_receipt):
        store.download("video", Path(target))
else:
    if phase == "part":
        send = multipart._send

        def stop_before_second_part(client, **options):
            if options["PartNumber"] == 2:
                wait_for_termination()
            return send(client, **options)

        multipart._send = stop_before_second_part
    else:
        def stop_after_journal(self, batch, checksum):
            wait_for_termination()

        CloudTree._apply = stop_after_journal
    store.jobs.run_pending()
"""


@contextmanager
def paused_worker(store, provider, marker, phase, db_url, download_path=None, *, group=None):
    """Wait for a protocol boundary, without relying on process startup timing."""
    env = dict(os.environ)
    env.pop("MCS_WORKER_DB", None)
    env.pop("MCS_WORKER_GROUP", None)
    if group is not None:
        env["MCS_WORKER_GROUP"] = group
    if db_url is not None:
        env["MCS_WORKER_DB"] = db_url
    args = [
        sys.executable,
        "-c",
        WORKER,
        str(store._root),
        store._space,
        provider.bucket,
        provider.endpoint,
        str(marker),
        phase,
        str(download_path or ""),
    ]
    error_log = marker.with_suffix(".stderr")
    with error_log.open("wb") as errors:
        worker = subprocess.Popen(args, env=env, stdout=subprocess.DEVNULL, stderr=errors)
        try:
            deadline = time.monotonic() + 30
            while not marker.exists() and worker.poll() is None and time.monotonic() < deadline:
                time.sleep(0.02)
            assert marker.exists(), error_log.read_text()
            yield worker
        finally:
            if worker.poll() is None:
                worker.kill()
            worker.wait(timeout=10)


def stop_worker(worker):
    worker.kill()
    assert worker.wait(timeout=10) == -signal.SIGKILL


def expire_leases(store):
    # Advance only the claims in the disposable fixture, without waiting for production TTLs.
    with store.jobs._db() as db:
        db.execute("UPDATE jobs SET expires=0 WHERE state='running'")
    with store._db.locked() as conn:
        conn.execute(sessions.update().where(sessions.c.space == store._space).values(expires=0))


@pytest.mark.parametrize("phase", ["part", "journal"])
def test_shared_queue_recovers_after_a_worker_is_killed(
    factory, db_url, cloud, tmp_path, monkeypatch, phase
):
    provider, _ = cloud
    store = factory(root=tmp_path / "host", s3=provider, cloud_recovery=True)
    data = b"raw clip" * (2 * MIB) if phase == "part" else b"publication"
    source = tmp_path / "source"
    source.write_bytes(data)
    task = store.jobs.enqueue_upload("video", source, compression=Compression.NONE)

    with paused_worker(store, provider, tmp_path / "worker-paused", phase, db_url) as worker:
        assert store.jobs.status(task.id).state == JobState.RUNNING
        confirmed = store.jobs.status(task.id).confirmed
        if phase == "part":
            assert confirmed > 0
            # SQLite queue claims and SQL catalog locks have separate lifetimes.
            assert store.jobs.run_pending() == []
            assert not store.exists("video")
        stop_worker(worker)

    attempted_parts = []
    send = multipart._send

    def track_part(client, **options):
        attempted_parts.append(options["PartNumber"])
        return send(client, **options)

    monkeypatch.setattr(multipart, "_send", track_part)
    next_worker = factory(root=store._root, s3=provider, cloud_recovery=True)
    expire_leases(next_worker)
    (completed,) = next_worker.jobs.run_pending()
    assert completed.state == JobState.DONE and completed.attempts == 2
    assert completed.confirmed == len(data)
    if phase == "part":
        assert attempted_parts and 1 not in attempted_parts
    else:
        assert attempted_parts == []
    with closing(
        Storage(tmp_path / "cold", namespace=store._space, s3=provider, cloud_recovery=True)
    ) as cold:
        assert b"".join(cold.iter_bytes("video")) == data


@pytest.mark.parametrize("same_path", [False, True], ids=["unrelated-path", "same-path"])
def test_independent_roots_share_postgres_while_an_upload_is_interrupted(
    factory, db_url, cloud, tmp_path, same_path
):
    if db_url is None:
        pytest.skip("This scenario requires a PostgreSQL catalog shared by independent roots")
    provider, _ = cloud
    first = factory(root=tmp_path / "host-a", s3=provider, cloud_recovery=True)
    second = factory(root=tmp_path / "host-b", s3=provider, cloud_recovery=True)
    source = tmp_path / "large"
    data = b"original clip" * MIB
    source.write_bytes(data)
    job = first.jobs.enqueue_upload("video", source, compression=Compression.NONE)
    competing_path = "video" if same_path else "other-video"
    with paused_worker(first, provider, tmp_path / "part-paused", "part", db_url) as worker:
        assert second.jobs.list_jobs() == []
        second.save(competing_path, b"independent writer")
        assert second.read(competing_path) == b"independent writer"
        stop_worker(worker)
    expire_leases(first)
    first.jobs.run_pending()
    result = first.jobs.status(job.id)
    if same_path:
        assert result.state == JobState.FAILED and result.error == "Conflict"
    else:
        assert result.state == JobState.DONE
    with closing(
        Storage(tmp_path / "cold", namespace=first._space, s3=provider, cloud_recovery=True)
    ) as cold:
        assert cold.read(competing_path) == b"independent writer"
        if not same_path:
            assert b"".join(cold.iter_bytes("video")) == data


def test_independent_processes_cannot_write_the_same_download_staging_file(
    factory, db_url, cloud, tmp_path
):
    provider, _ = cloud
    store = factory(root=tmp_path / "host", s3=provider, cloud_recovery=True)
    data = b"video" * (3 * MIB)
    store.save("video", data, compression=Compression.NONE)
    destination = tmp_path / "output"
    with paused_worker(
        store, provider, tmp_path / "download-paused", "download", db_url, destination
    ) as worker:
        with pytest.raises(Conflict, match="already active"):
            store.download("video", destination)
        assert not destination.exists()
        stop_worker(worker)
    store.download("video", destination)
    assert destination.read_bytes() == data
    assert store.admin.transfer_diagnostics().reused_bytes > 0


def test_cancelled_worker_lease_expires_without_leaving_work(factory, db_url, cloud, tmp_path):
    provider, _ = cloud
    store = factory(root=tmp_path / "host", s3=provider, cloud_recovery=True)
    source = tmp_path / "original"
    source.write_bytes(b"footage" * (2 * MIB))
    job = store.jobs.enqueue_upload("video", source, compression=Compression.NONE)

    with paused_worker(store, provider, tmp_path / "cancel-paused", "part", db_url) as worker:
        assert store.jobs.cancel(job.id).state == JobState.RUNNING
        stop_worker(worker)

    expire_leases(store)
    store.jobs.run_pending()
    assert store.jobs.status(job.id).state == JobState.CANCELLED
    assert source.stat().st_size == 14 * MIB
    assert not store.exists("video")
    assert not store.jobs._work(job.id).exists()


def test_cancel_after_durable_commit_keeps_completion_state_after_worker_loss(
    factory, db_url, cloud, tmp_path
):
    provider, _ = cloud
    store = factory(root=tmp_path / "host", s3=provider, cloud_recovery=True)
    source = tmp_path / "original"
    source.write_bytes(b"already committed")
    job = store.jobs.enqueue_upload("video", source)
    with paused_worker(
        store, provider, tmp_path / "committed-before-cancel", "journal", db_url
    ) as worker:
        assert store.jobs.cancel(job.id).state == JobState.RUNNING
        stop_worker(worker)

    resumed = factory(root=store._root, s3=provider, cloud_recovery=True)
    expire_leases(resumed)
    resumed.jobs.run_pending()
    with closing(
        Storage(
            tmp_path / "cold-after-cancel", namespace=store._space, s3=provider, cloud_recovery=True
        )
    ) as cold:
        assert cold.read("video") == b"already committed"
    assert resumed.jobs.status(job.id).state == JobState.DONE


def test_postgres_workers_resume_the_same_watch_and_job_from_different_roots(
    factory,
    db_url,
    cloud,
    tmp_path,
):
    if db_url is None:
        pytest.skip("Shared work requires PostgreSQL")
    provider, _ = cloud
    group = "production-workers"
    options = dict(s3=provider, cloud_recovery=True, shared_job_group=group)
    first = factory(root=tmp_path / "host-a", **options)
    other = factory(root=tmp_path / "host-b", **options)
    isolated = factory(
        root=tmp_path / "host-c",
        s3=provider,
        cloud_recovery=True,
        shared_job_group="other-workers",
    )
    source = tmp_path / "shared-source"
    source.mkdir()
    data = random.Random(1902).randbytes(17 * MIB)
    (source / "movie").write_bytes(data)
    watch = first.backups.watch(source, "movies")
    first.backups.scan(watch)
    (job,) = first.jobs.list_jobs()
    assert isolated.jobs.list_jobs() == []
    with paused_worker(
        first, provider, tmp_path / "shared-paused", "part", db_url, group=group
    ) as worker:
        waiting = other.jobs.status(job.id)
        assert waiting.state == JobState.RUNNING and waiting.confirmed
        assert other.backups.status(watch).generation == first.backups.status(watch).generation
        assert other.jobs.run_pending() == []
        stop_worker(worker)
    expire_leases(other)
    (done,) = other.backups.run_pending()
    assert done.id == job.id and done.state == JobState.DONE
    assert other.admin.transfer_diagnostics().reused_bytes >= waiting.confirmed
    assert b"".join(other.iter_bytes("movies/movie")) == data
