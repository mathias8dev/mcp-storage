import json
import time
from threading import Event
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from mcp_storage import (
    Compression,
    Conflict,
    IntegrityError,
    Invalid,
    JobState,
    Storage,
    TransferEnvironment,
    multipart,
)
from mcp_storage import UploadPolicy as Policy
from mcp_storage.adaptive import MIB, TransferPool, read_range


@pytest.mark.parametrize("policy", list(Policy))
def test_policies(factory, tmp_path, cloud, policy):
    s = factory(s3=cloud[0], cloud_recovery=True)
    src = tmp_path / "input"

    def put(data):
        src.write_bytes(data)
        s.jobs.enqueue_upload("video", src, policy=policy)
        (job,) = s.jobs.run_pending()
        assert job.policy == policy
        return job

    assert put(b"one").state == JobState.DONE
    same = put(b"one")
    assert (same.state == JobState.DONE) == (policy != Policy.CREATE_ONLY)
    if policy == Policy.CREATE_ONLY:
        s.jobs.retry(same.id)
        assert s.jobs.run_pending()[0].state == JobState.FAILED
    changed = policy in (Policy.VERSIONED, Policy.LATEST_ONLY)
    assert (put(b"two").state == JobState.DONE) == changed
    s.close()
    rebuilt = Storage(tmp_path / "cold", namespace=s._space, s3=cloud[0], cloud_recovery=True)
    try:
        assert rebuilt.read("video") == (b"two" if changed else b"one")
        assert len(rebuilt.versions.list_versions("video").entries) == int(
            policy == Policy.VERSIONED
        )
    finally:
        rebuilt.close()


def test_version_and_latest_verify_and_prevent_races(factory, tmp_path):
    s = factory()
    a = s.save("a", b"old")
    s.copy("a", "alias")
    b = s.save("a", b"current", replace_sha256=a.sha256)
    src = tmp_path / "source"
    src.write_bytes(b"new")
    s.jobs.enqueue_upload("a", src, policy=Policy.LATEST_ONLY)
    s.set_metadata("a", {"changed": "yes"}, b.sha256)
    assert s.jobs.run_pending()[0].error == "Conflict"
    assert s.read("a") == b"current"
    job = s.jobs.enqueue_upload("a", src, policy=Policy.LATEST_ONLY)
    with patch.object(s, "_verify_record", side_effect=IntegrityError("broken")):
        assert s.jobs.run_pending()[0].state == JobState.FAILED
    assert len(s.versions.list_versions("a").entries) == 2
    s.jobs.retry(job.id)
    assert s.jobs.run_pending()[0].state == JobState.DONE
    assert s.read("alias") == b"old" and s.read("a") == b"new"
    assert not s.versions.list_versions("a").entries


@pytest.mark.parametrize("policy", [Policy.SKIP_UNCHANGED, Policy.VERSIONED, Policy.LATEST_ONLY])
def test_identical_upload_detects_metadata_roundtrip_during_verification(
    factory, tmp_path, monkeypatch, policy
):
    store = factory()
    original = store.save("video", b"video")
    source = tmp_path / "source"
    source.write_bytes(b"video")
    job = store.jobs.enqueue_upload("video", source, policy=policy)
    provider = store._provider(store._record("video"))
    verify = provider.verify

    def concurrent_edit(record):
        verify(record)
        store.set_metadata("video", {"writer": "other"}, original.sha256)
        store.set_metadata("video", {}, original.sha256)

    monkeypatch.setattr(provider, "verify", concurrent_edit)
    (completed,) = store.jobs.run_pending()
    assert completed.id == job.id and completed.state == JobState.FAILED
    assert completed.error == "Conflict"
    assert store.read("video") == b"video"


def test_repeated_offline_and_real_failures(factory, tmp_path, cloud):
    s = factory(s3=cloud[0], transfer_environment=lambda: TransferEnvironment(online=False))
    src = tmp_path / "src"
    src.write_bytes(b"a")
    job = s.jobs.enqueue_upload("a", src)
    now = time.time()
    with patch(
        "mcp_storage.jobs.time", SimpleNamespace(time=lambda: now, monotonic=time.monotonic)
    ):
        for _ in range(8):
            (result,) = s.jobs.run_pending()
            assert result.state == JobState.WAITING and result.failures == 0
            now += 600
        s.close()
        s = factory(s3=cloud[0])
        assert s.jobs.run_pending()[0].state == JobState.DONE
        assert s.jobs.status(job.id).attempts == 9
        s.jobs.enqueue_upload("b", src)
        with patch.object(s.jobs, "_execute", side_effect=ConnectionError("offline")):
            for _ in range(7):
                (network,) = s.jobs.run_pending()
                assert network.state == JobState.WAITING and network.failures == 0
                now += 600
        with patch.object(s.jobs, "_execute", side_effect=OSError("bad")):
            for n in range(12):
                (result,) = s.jobs.run_pending()
                assert result.failures == n + 1
                assert result.state == JobState.WAITING
                now += 600
        assert s.jobs.run_pending()[0].state == JobState.DONE


def test_queue_resumes_before_fresh_and_interleaves(tmp_path, factory):
    s = factory()
    src = tmp_path / "in"
    src.write_bytes(b"x")
    for path in ["a", "b", "c", "d", "e"]:
        s.jobs.enqueue_upload(path, src)
    with s.jobs._db() as db:
        db.execute("UPDATE jobs SET state='waiting' WHERE path IN ('c','d','e')")
        db.execute("UPDATE jobs SET confirmed=1 WHERE path='e'")
    assert [s.jobs.run_pending(limit=1)[0].path for _ in range(5)] == list("eacbd")


def test_small_final_part_and_reuse_work(factory, tmp_path, cloud):
    s = factory(s3=cloud[0])
    src = tmp_path / "src"
    src.write_bytes(b"x" * (8 * MIB + 1))
    job = s.jobs.enqueue_upload("film", src, compression=Compression.NONE)
    original = multipart._send
    sent = []

    def interrupt(client, **kwargs):
        sent.append(kwargs["ContentLength"])
        if len(sent) == 2:
            raise OSError("down")
        return original(client, **kwargs)

    with patch.object(multipart, "_send", side_effect=interrupt):
        assert s.jobs.run_pending()[0].confirmed == 8 * MIB
        s.close()
        s = factory(s3=cloud[0])
        s.jobs.retry(job.id)
        with (
            patch.object(s._pool, "_fits", wraps=s._pool._fits) as fits,
            patch("mcp_storage.working.encode", side_effect=AssertionError),
        ):
            s.jobs.run_pending(timeout=3)
            assert fits.call_args_list[0].args[0] == 1
        assert sent == [8 * MIB, 1, 1]
        if s.jobs.status(job.id).state == JobState.WAITING:
            s.jobs.retry(job.id)
            assert s.jobs.run_pending()[0].state == JobState.DONE
        assert s.jobs.status(job.id).state == JobState.DONE


def test_compressed_work_survives_reopen(factory, tmp_path, cloud):
    s = factory(s3=cloud[0])
    source = tmp_path / "src"
    source.write_bytes(b"original" * 30000)
    job = s.jobs.enqueue_upload("movie", source, compression=Compression.FAST)
    with patch.object(s, "_send_object", side_effect=OSError):
        assert s.jobs.run_pending()[0].state == JobState.WAITING
    folder = s.jobs._work(job.id)
    assert (folder / "payload").stat().st_size < source.stat().st_size
    s.close()
    s = factory(s3=cloud[0])
    s.jobs.retry(job.id)
    with patch("mcp_storage.working.encode", side_effect=AssertionError):
        assert s.jobs.run_pending()[0].state == JobState.DONE
    assert not folder.exists() and s.read("movie") == source.read_bytes()


def test_range_retries_suffix_and_admits_during_read():
    pool = TransferPool(resources=TransferEnvironment)
    fired = Event()
    calls = []

    class Stream:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def read(self, n):
            if calls[-1] == (10, 6):
                if not getattr(self, "seen", False):
                    self.seen = True
                    time.sleep(0.5)
                    return b"abcd"
                assert fired.wait(3)
                raise OSError("cut")
            return b"ef"

    def open_range(key, mode, offset, size):
        calls.append((offset, size))
        return Stream()

    def task(n):
        if n:
            fired.set()
            return b"other", 5
        return read_range(SimpleNamespace(open=open_range), "movie", 10, 6), 6

    try:
        assert list(pool.map([0, 1], task, weight=lambda n: 6)) == [b"abcdef", b"other"]
        assert calls == [(10, 6), (14, 2)]
        diag = pool.diagnostics()
        assert (
            diag.received_bytes == 6
            and diag.peak == 2
            and diag.retries == 1
            and diag.first_byte_ms > 0
        )
    finally:
        pool.close()


def test_watch_resume_exclusions_and_revisions(tmp_path):
    src = tmp_path / "source"
    src.mkdir()
    (src / "empty").mkdir()
    (src / "node_modules").mkdir()
    (src / "node_modules" / "skip").write_bytes(b"no")
    (src / "bad.tmp").write_bytes(b"ignore")
    (src / "file").write_bytes(b"one")
    (src / "link").symlink_to(src / "file")

    def start():
        return Storage(tmp_path / "store", namespace="test")

    s = start()
    try:
        w = s.backups.watch(src, "films", exclude=["**/node_modules/**", "**/*.tmp"])
        assert not s.backups.scan(w, limit=1)
        s.close()
        s = start()
        for _ in range(20):
            if s.backups.scan(w, limit=1):
                break
        else:
            pytest.fail("scan never finished")
        assert len(s.jobs.run_pending()) == 1
        assert s.read("films/file") == b"one"
        assert not s.exists("films/link") and not s.exists("films/bad.tmp")
        assert "films/empty/" in s.directories.tree().paths
        assert s.backups.scan(w, force=True)
        assert not s.jobs.run_pending()
        (src / "file").write_bytes(b"two")
        s.backups.scan(w, force=True)
        (src / "file").write_bytes(b"third")
        s.backups.scan(w, force=True)
        assert len(s.jobs.run_pending()) == 1
        assert s.read("films/file") == b"third"
        assert len(s.versions.list_versions("films/file").entries) == 1
        (src / "file").unlink()
        s.backups.scan(w, force=True)
        assert s.exists("films/file")
    finally:
        s.close()


def test_watch_trash_and_root_guard(tmp_path):
    source = tmp_path / "in"
    source.mkdir()
    file = source / "movie"
    file.write_bytes(b"hello")
    s = Storage(tmp_path / "sdk", namespace="test")
    try:
        watch = s.backups.watch(source, "out", delete_remote=True)
        assert s.backups.run_pending()[0].state == JobState.DONE
        source.rename(tmp_path / "moved")
        source.mkdir()
        with pytest.raises(Conflict):
            s.backups.scan(watch, force=True)
        assert s.exists("out/movie")
        source.rmdir()
        (tmp_path / "moved").rename(source)
        file.unlink()
        assert s.backups.scan(watch, force=True)
        assert not s.exists("out/movie") and len(s.versions.list_trash().entries) == 1
    finally:
        s.close()


def test_release_by_batch_only_for_verified_revisions(tmp_path, cloud):
    source = tmp_path / "in"
    source.mkdir()
    s = Storage(tmp_path / "sdk", namespace="test", s3=cloud[0], cloud_recovery=True)
    try:
        with pytest.raises(Invalid):
            s.backups.watch(source, "out", delete_remote=True, release_local=True)
        with pytest.raises(Invalid):
            s.backups.watch(tmp_path, "out")
        watch = s.backups.watch(source, "out", release_local=True)
        for i in range(4):
            (source / str(i)).write_bytes(str(i).encode())
        s.backups.scan(watch)
        assert all(j.state == JobState.DONE for j in s.jobs.run_pending())
        (source / "0").write_bytes(b"changed")
        tree = s._db.recovery.tree
        with patch.object(tree, "records", wraps=tree.records) as calls:
            s.backups.run_pending()
            assert calls.call_count == 1
        assert list(source.iterdir()) == [source / "0"]
        assert (source / "0").read_bytes() == b"changed"
        for i in range(4):
            s.lifecycle.hydrate("out/" + str(i))
        with patch.object(tree, "records", wraps=tree.records) as calls:
            s.lifecycle.evict_many(["out/" + str(i) for i in range(4)])
            assert calls.call_count == 1
    finally:
        s.close()


def test_watch_failure_isolated_and_observable(tmp_path):
    a = tmp_path / "a"
    a.mkdir()
    b = tmp_path / "b"
    b.mkdir()
    (b / "file").write_bytes(b"ok")
    s = Storage(tmp_path / "store", namespace="test")
    try:
        first = s.backups.watch(a, "first")
        second = s.backups.watch(b, "second", versioning=False)
        a.rename(tmp_path / "other")
        jobs = s.backups.run_pending()
        assert len(jobs) == 1 and jobs[0].state == JobState.DONE
        assert s.backups.status(first).error == "FileNotFoundError"
        assert not s.backups.status(second).error
        assert s.read("second/file") == b"ok"
        (b / "file").write_bytes(b"more")
        s.backups.scan(second, force=True)
        s.backups.run_pending()
        assert s.read("second/file") == b"more"
        assert not s.versions.list_versions("second/file").entries
        s.backups.unwatch(second)
        (b / "file").write_bytes(b"new")
        assert not s.backups.run_pending()
    finally:
        s.close()


def test_remote_change_blocks_watch_and_latest_during_commit(tmp_path):
    src = tmp_path / "src"
    src.mkdir()
    p = src / "file"
    p.write_bytes(b"one")
    s = Storage(tmp_path / "store", namespace="test")
    try:
        w = s.backups.watch(src, "backup", delete_remote=True)
        s.backups.run_pending()
        path = "backup/file"
        p.write_bytes(b"two")
        s.backups.scan(w, force=True)
        original = s._send_object

        def race(*args):
            result = original(*args)
            s.set_metadata(path, {"keep": "yes"}, s.stat(path).sha256)
            return result

        with patch.object(s, "_send_object", side_effect=race):
            assert s.jobs.run_pending()[0].error == "Conflict"
        assert s.read(path) == b"one"
        p.unlink()
        with pytest.raises(Conflict):
            s.backups.scan(w, force=True)
        assert s.read(path) == b"one"
    finally:
        s.close()


def test_old_queue_schema_upgrades(factory, tmp_path):
    import sqlite3

    s = factory()
    with sqlite3.connect(s.jobs.file) as db:
        db.execute("""CREATE TABLE jobs(
        id TEXT PRIMARY KEY, path TEXT NOT NULL, local TEXT NOT NULL,
        direction TEXT NOT NULL, state TEXT NOT NULL, size INTEGER NOT NULL,
        stamp TEXT, digest TEXT, compression TEXT NOT NULL,
        confirmed INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
        retry_at REAL NOT NULL DEFAULT 0, error TEXT,
        owner TEXT, expires REAL NOT NULL DEFAULT 0, cancel INTEGER NOT NULL DEFAULT 0)""")
        db.execute(
            "INSERT INTO jobs(id,path,local,direction,state,size,compression) VALUES('old','a','local','upload','done',4,'none')"
        )
    job = s.jobs.status("old")
    assert job.policy == Policy.CREATE_ONLY and job.state == JobState.DONE
    src = tmp_path / "in"
    src.write_bytes(b"v1")
    s.jobs.enqueue_upload("new", src, policy=Policy.VERSIONED)
    assert s.jobs.run_pending()[0].state == JobState.DONE


def test_decay_stall_and_progress_counters():
    from mcp_storage import adaptive

    pool = TransferPool(resources=TransferEnvironment)
    now = 1234.0

    def send():
        nonlocal now
        adaptive.sent(3)
        now += 31
        diag = pool.diagnostics()
        assert diag.sent_bytes == 3 and diag.confirmed_upload_bytes == 0 and diag.stalled == 1
        return None, 3

    try:
        with patch.object(adaptive.time, "monotonic", side_effect=lambda: now):
            pool.request(send, size=3)
            assert pool.diagnostics().confirmed_upload_bytes == 3
            assert not pool.diagnostics().stalled
            pool.window.back_off()
            pool.window.limit = 8
            pool.window.rate = 10 * MIB
            now += 30
            pool.file_slots()
            assert 1 < pool.window.limit < 8
            assert 0 < pool.window.rate < 10 * MIB
            now += 120
            pool.file_slots()
            assert pool.window.limit == 1 and pool.window.rate == 0
    finally:
        pool.close()


def test_worker_reconciles_other_pending_writer(factory, tmp_path, cloud):
    from mcp_storage import StorageError
    from mcp_storage.cloud_tree import CloudTree

    store = factory(s3=cloud[0], cloud_recovery=True)
    src = tmp_path / "original"
    src.write_bytes(b"first")
    store.jobs.enqueue_upload("first", src)
    verify = store._objects.verify

    def overlap(rec):
        verify(rec)
        with (
            patch.object(CloudTree, "publish", side_effect=OSError("interrupted")),
            pytest.raises(StorageError, match="pending"),
        ):
            store.save("second", b"second")
        assert store.exists("second")

    with patch.object(store._objects, "verify", side_effect=overlap):
        (result,) = store.jobs.run_pending()
    assert result.state == JobState.DONE
    assert store.admin.audit_recovery().tree_matches
    assert store.read("first") == b"first" and store.read("second") == b"second"


@pytest.mark.parametrize("occupied", [True, False])
def test_aba_on_tree_and_absence(factory, tmp_path, occupied):
    store = factory()
    path = "tree/movie"
    src = tmp_path / "input"
    src.write_bytes(b"later")
    if occupied:
        store.save(path, b"prior")
    store.jobs.enqueue_upload(path, src, policy=Policy.LATEST_ONLY)
    if occupied:
        store.directories.move("tree", "away")
        store.directories.move("away", "tree")
    else:
        new = store.save(path, b"prior")
        store.delete(path, expected_sha256=new.sha256)
    assert store.jobs.run_pending()[0].error == "Conflict"
    assert store.exists(path) == occupied


def test_watch_config_and_reconciliation(factory, tmp_path):
    s = factory(root=tmp_path / "host")
    src = tmp_path / "captures"
    src.mkdir()
    item = src / "episode"
    item.write_bytes(b"a" * 10000)
    watch = s.backups.watch(src, "archive", policy=Policy.VERSIONED)
    s.backups.run_pending()
    s.backups.pause(watch)
    item.write_bytes(b"b")
    assert s.backups.list_watches()[0].paused
    assert not s.backups.run_pending()
    s.backups.update(watch, policy=Policy.LATEST_ONLY, interval_seconds=12)
    s.lifecycle.compress("archive/episode", Compression.ARCHIVE)
    s.backups.resume(watch)
    s.backups.run_pending()
    assert s.read("archive/episode") == b"b"
    assert not s.versions.list_versions("archive/episode").entries
    s.rename("archive/episode", "moved")
    s.backups.scan(watch, force=True)
    s.jobs.run_pending()
    assert s.read("archive/episode") == s.read("moved") == b"b"
    s.save("archive/episode", b"diverged", replace_sha256=s.stat("archive/episode").sha256)
    s.backups.scan(watch, force=True)
    assert s.backups.status(watch).error == "Conflict"
    assert s.read("archive/episode") == b"diverged"


def test_watch_isolates_directory_collision_and_cancelled_file(factory, tmp_path):
    s = factory(root=tmp_path / "host")
    root = tmp_path / "source"
    (root / "occupied").mkdir(parents=True)
    (root / "ok").write_text("ok")
    s.save("archive/occupied", b"existing")
    watch = s.backups.watch(root, "archive")
    assert s.backups.scan(watch)
    (job,) = s.jobs.list_jobs()
    assert s.backups.status(watch).error == "Conflict"
    s.jobs.cancel(job.id)
    (root / "occupied").rmdir()
    s.backups.scan(watch, force=True)
    assert s.backups.status(watch).error == "Cancelled"
    s.jobs.retry(job.id)
    s.backups.run_pending()
    assert not s.backups.status(watch).error
    assert s.read("archive/ok") == b"ok"


def test_reconfiguring_watch_does_not_infer_deleted_or_excluded_originals(factory, tmp_path, cloud):
    source = tmp_path / "source"
    (source / "keep").mkdir(parents=True)
    (source / "keep/movie").write_bytes(b"keep")
    (source / "release").write_bytes(b"release")
    store = factory(root=tmp_path / "store", s3=cloud[0], cloud_recovery=True)
    watch = store.backups.watch(source, "films")
    store.backups.run_pending()
    store.backups.update(watch, exclude=["keep"], release_local=True)
    store.backups.run_pending()
    assert not (source / "release").exists()
    assert (source / "keep/movie").read_bytes() == b"keep"
    (source / "keep/movie").unlink()
    store.backups.update(watch, release_local=False, delete_remote=True)
    store.backups.run_pending()
    assert store.read("films/release") == b"release"
    assert store.read("films/keep/movie") == b"keep"


def test_failed_create_only_can_be_resolved_by_changing_watch_policy(factory, tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    original = source / "movie"
    original.write_bytes(b"first")
    store = factory(root=tmp_path / "store")
    watch = store.backups.watch(source, "films", policy=Policy.CREATE_ONLY)
    store.backups.run_pending()
    original.write_bytes(b"edited")
    store.backups.scan(watch, force=True)
    (failed,) = store.backups.run_pending()
    assert failed.state == JobState.FAILED
    store.backups.update(watch, policy=Policy.VERSIONED)
    store.backups.run_pending()
    assert store.read("films/movie") == b"edited"
    assert len(store.versions.list_versions("films/movie").entries) == 1


def test_unowned_destination_conflict_does_not_create_new_jobs_forever(factory, tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "movie").write_bytes(b"edited")
    store = factory(root=tmp_path / "store")
    store.save("films/movie", b"independent")
    watch = store.backups.watch(source, "films", policy=Policy.VERSIONED)
    (failed,) = store.backups.run_pending()
    assert failed.state == JobState.FAILED
    store.backups.scan(watch, force=True)
    assert not store.backups.run_pending()
    assert store.read("films/movie") == b"independent"


def test_operator_directory_watch_stays_logical_across_rebuild(factory, tmp_path, cloud):
    import json
    from contextlib import closing
    from dataclasses import asdict

    from mcp_storage import Conflict, Invalid

    provider, client = cloud
    source = tmp_path / "host-private"
    (source / "films").mkdir(parents=True)
    (source / "films/movie").write_bytes(b"movie")
    (source / "shortcut").symlink_to(tmp_path)
    store = factory(root=tmp_path / "catalog", s3=provider, cloud_recovery=True)
    store.backups.register_directory("output", source)
    with pytest.raises(Invalid):
        store.backups.watch_folder("../", "untrusted")
    with pytest.raises(Conflict):
        store.backups.watch_folder("shortcut", "untrusted")
    cfg = store.backups.watch_folder("films", "archive")
    assert cfg.source == "films" and cfg.provider == "output"
    store.backups.run_pending()
    assert store.read("archive/movie") == b"movie"
    for obj in client.list_objects_v2(Bucket=provider.bucket)["Contents"]:
        if "/operations/" in obj["Key"]:
            assert (
                b"host-private"
                not in client.get_object(Bucket=provider.bucket, Key=obj["Key"])["Body"].read()
            )
    with closing(
        Storage(tmp_path / "new", namespace=store._space, s3=provider, cloud_recovery=True)
    ) as cold:
        cold.backups.register_directory("output", source)
        recovered = cold.backups.status(cfg.id)
        assert recovered.paused and "host-private" not in json.dumps(asdict(recovered))
        cold.backups.resume(cfg.id)
        cold.backups.run_pending()
        assert not cold.backups.status(cfg.id).error


@pytest.mark.parametrize("versioning", [True, False])
def test_watch_registration_survives_07_upgrade(factory, tmp_path, versioning):
    store = factory(root=tmp_path / "store")
    source = tmp_path / "source"
    source.mkdir()
    options = dict(
        versioning=versioning,
        interval=300,
        delete_remote=False,
        release_local=False,
        exclude=["**/*.tmp"],
    )
    watch = store.backups.watch(
        source, "archive", versioning=versioning, exclude=options["exclude"]
    )
    with store.backups._db() as db:
        db.execute("UPDATE watches SET options=? WHERE id=?", (json.dumps(options), watch))

    def register(policy):
        return store.backups.watch(source, "archive", policy=policy, exclude=options["exclude"])

    policy = Policy.VERSIONED if versioning else Policy.LATEST_ONLY
    assert register(policy) == watch
    with pytest.raises(Conflict):
        register(Policy.CREATE_ONLY)
    store.backups.pause(watch)
    store.backups.resume(watch)
    assert register(policy) == watch
    assert store.backups.status(watch).policy == policy
