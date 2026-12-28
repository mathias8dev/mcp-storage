"""Exercise lifecycle boundaries around discovery, leases, cleanup and retention."""

import os
import shutil
import subprocess
from collections import Counter
from types import SimpleNamespace

import pytest

from mcp_storage import Conflict, Invalid, JobState, Missing, StorageError, backup_jobs
from mcp_storage.backup import BackupOptions, list_snapshots, snapshot
from mcp_storage.backup_jobs import (
    BackupPhase,
    BackupPolicy,
    BackupState,
    backup_status,
    run_backup_if_due,
)


def test_registration_scopes_release_and_preserves_already_queued_work(factory, cloud, tmp_path):
    store = factory(root=tmp_path / "host", s3=cloud[0], cloud_recovery=True)
    source = tmp_path / "inventory"
    child = source / "nested"
    child.mkdir(parents=True)
    (source / "keep").write_bytes(b"visible")
    watch = store.backups.watch(source, "movies", release_local=True)
    assert store.backups.watch(source, "movies", release_local=True) == watch
    with pytest.raises(Conflict, match="destinations"):
        store.backups.watch(child, "movies/nested")
    with pytest.raises(Conflict, match="source shared"):
        store.backups.watch(child, "another")
    with pytest.raises(Invalid, match="patterns"):
        store.backups.watch(child, "another", exclude="*.tmp")
    with pytest.raises(Invalid, match="policy"):
        store.backups.watch(child, "another", interval_seconds=0)
    store.backups.scan(watch)
    store.backups.unwatch(watch)
    with pytest.raises(Missing):
        store.backups.status(watch)
    (finished,) = store.backups.run_pending()
    assert finished.state == JobState.DONE
    assert (source / "keep").read_bytes() == b"visible"
    assert store.read("movies/keep") == b"visible"


@pytest.mark.parametrize("replacement", ["new-directory", "symlink"])
def test_watched_root_is_not_replaced_with_another_tree(factory, tmp_path, replacement):
    store = factory(root=tmp_path / "host")
    source = tmp_path / "source"
    source.mkdir()
    original = source / "movie"
    original.write_bytes(b"original")
    watch = store.backups.watch(source, "movies", delete_remote=True)
    store.backups.run_pending()
    displaced = tmp_path / "displaced"
    source.rename(displaced)
    if replacement == "new-directory":
        source.mkdir()
        (source / "movie").write_bytes(b"unrelated")
    else:
        source.symlink_to(displaced, target_is_directory=True)
    with pytest.raises(Conflict):
        store.backups.scan(watch, force=True)
    assert store.read("movies/movie") == b"original"
    assert not store.versions.list_trash().entries


def test_directory_replaced_inside_watch_is_not_treated_as_source_deletion(factory, tmp_path):
    store = factory(root=tmp_path / "host")
    source = tmp_path / "source"
    directory = source / "folder"
    directory.mkdir(parents=True)
    (directory / "movie").write_bytes(b"original")
    watch = store.backups.watch(source, "movies", delete_remote=True)
    store.backups.run_pending()
    elsewhere = tmp_path / "elsewhere"
    directory.rename(elsewhere)
    directory.symlink_to(elsewhere, target_is_directory=True)
    with pytest.raises(Conflict, match="redirected"):
        store.backups.scan(watch, force=True)
    assert store.read("movies/folder/movie") == b"original"
    assert not store.versions.list_trash().entries


def test_worker_cancelled_after_queueing_cannot_reclaim_work_after_new_job(factory, tmp_path):
    store = factory(root=tmp_path / "host")
    source = tmp_path / "input"
    source.write_bytes(b"data")
    cancelled = store.jobs.enqueue_upload("video", source)
    assert store.jobs.cancel(cancelled.id).state == JobState.CANCELLED
    with pytest.raises(Conflict):
        store.jobs.discard_work(store.jobs.enqueue_upload("video", source).id)
    with pytest.raises(Conflict, match="already scheduled"):
        store.jobs.retry(cancelled.id)
    (completed,) = store.jobs.run_pending()
    assert completed.state == JobState.DONE
    assert store.jobs.status(cancelled.id).state == JobState.CANCELLED
    assert store.read("video") == b"data"


@pytest.mark.skipif(shutil.which("restic") is None, reason="Restic CLI is optional")
@pytest.mark.parametrize("failed_step", ["forget", "prune"])
def test_restic_maintenance_recovers_after_restart_without_creating_another_snapshot(
    factory, tmp_path, monkeypatch, failed_step
):
    for key in list(os.environ):
        if key.startswith("RESTIC_"):
            monkeypatch.delenv(key)
    monkeypatch.setenv("RESTIC_REPOSITORY", str(tmp_path / "restic-repository"))
    monkeypatch.setenv("RESTIC_PASSWORD", "test-only-restic-password")
    monkeypatch.setenv("RESTIC_CACHE_DIR", str(tmp_path / "restic-cache"))
    subprocess.run(["restic", "init"], check=True, capture_output=True, timeout=30)
    store = factory(root=tmp_path / "host")
    item = store.save("hello", b"before")
    options = BackupOptions(work_dir=tmp_path / "scratch", restic_timeout_seconds=45)
    snapshot(store, options=options)
    store.save("hello", b"after", replace_sha256=item.sha256)
    policy = BackupPolicy(
        60,
        keep_last=1,
        verify_interval_seconds=60,
        prune_interval_seconds=60,
        retry_seconds=1,
        options=options,
    )
    execute = backup_jobs._restic
    calls = Counter()

    def fail_once(root, *args, timeout=None):
        calls[args[0]] += 1
        if args[0] == failed_step and calls[args[0]] == 1:
            raise OSError("Temporary repository failure")
        return execute(root, *args, timeout=timeout)

    monkeypatch.setattr(backup_jobs, "_restic", fail_once)
    with pytest.raises(StorageError, match="Scheduled backup failed"):
        run_backup_if_due(store, policy)
    failed = backup_status(store)
    assert failed.state == BackupState.FAILED
    assert failed.phase == (BackupPhase.RETENTION if failed_step == "forget" else BackupPhase.PRUNE)
    assert (
        failed.pending_snapshot_id
        and failed.last_verified_snapshot_id == failed.pending_snapshot_id
    )
    assert len(list_snapshots(store).entries) == (2 if failed_step == "forget" else 1)
    store.close()
    restarted = factory(root=store._root)
    monkeypatch.setattr(backup_jobs, "time", SimpleNamespace(time=lambda: failed.retry_at))
    done = run_backup_if_due(restarted, policy)
    assert done.state == BackupState.SUCCEEDED and done.pending_snapshot_id is None
    assert done.last_snapshot_id == failed.pending_snapshot_id
    assert done.last_verified_snapshot_id == failed.last_verified_snapshot_id
    assert len(list_snapshots(restarted).entries) == 1
    assert run_backup_if_due(restarted, policy) == done


def test_one_source_release_error_does_not_starve_other_verified_sources(
    factory, cloud, monkeypatch, tmp_path
):
    store = factory(root=tmp_path / "host", s3=cloud[0], cloud_recovery=True)
    source = tmp_path / "source"
    source.mkdir()
    for name in ("alpha", "beta", "gamma"):
        (source / name).write_bytes(name.encode())
    watch = store.backups.watch(source, "movies", release_local=True)
    assert store.backups.scan(watch)
    assert all(job.state == JobState.DONE for job in store.jobs.run_pending())
    release = store.lifecycle._release
    blocked = []

    def fail_one(path, original, *args, **kwargs):
        if not blocked:
            blocked.append(path)
        if path == blocked[0]:
            raise Conflict("Provider verification failed for one original")
        return release(path, original, *args, **kwargs)

    monkeypatch.setattr(store.lifecycle, "_release", fail_one)
    for _ in range(3):
        store.backups.run_pending()
    assert blocked
    assert store.read(blocked[0]) == blocked[0].rsplit("/", 1)[1].encode()
    assert {path.name for path in source.iterdir()} == {blocked[0].rsplit("/", 1)[1]}


def test_release_batch_accepts_more_than_a_catalog_page(factory, tmp_path, monkeypatch):
    s = factory()
    inputs = [(f"archive/{i}", tmp_path / str(i), "digest") for i in range(551)]
    released = []

    def release(path, source, digest, marker):
        assert marker is None
        released.append((path, source, digest))
        return path

    monkeypatch.setattr(s.lifecycle, "_release", release)
    assert s.lifecycle.release_sources(inputs) == [path for path, _, _ in inputs]
    assert released == inputs
    assert s.lifecycle.release_sources([]) == []


def test_cancelled_sink_discards_only_unpublished_work_and_can_restart(factory):
    store = factory()
    data = b"restored content"
    item = store.save("clip", data)
    partial = bytearray(data[:4])
    released = []
    output = []

    class Sink:
        interrupted = True

        def resume(self):
            return len(partial)

        def append(self, offset, part):
            assert offset == len(partial)
            if self.interrupted:
                raise ConnectionError("retry later")
            partial.extend(part)

        def commit(self):
            assert partial == data
            output.append(bytes(partial))
            partial.clear()

        def discard(self):
            released.append(bytes(partial))
            partial.clear()

    sink = Sink()

    def resolve(ident, path, size, sha):
        assert (ident, path, size, sha) == (job.id, "out", item.size, item.sha256)
        return sink

    store.jobs.register_sink("workspace", resolve)
    job = store.jobs.restore("clip", "out", provider="workspace")
    (waiting,) = store.jobs.run_pending()
    assert waiting.state == JobState.WAITING and waiting.confirmed == 4
    with pytest.raises(Conflict):
        store.jobs.discard_work(job.id)
    assert not released
    cancelled = store.jobs.cancel(job.id)
    assert cancelled.state == JobState.CANCELLED and cancelled.confirmed == 0
    assert released == [data[:4]] and not output
    sink.interrupted = False
    store.jobs.retry(job.id)
    assert store.jobs.run_pending()[0].state == JobState.DONE
    store.jobs.discard_work(job.id)
    assert output == [data] and released == [data[:4]]
