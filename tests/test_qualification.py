"""Exercise combinations of failures at the SDK boundaries."""

import hashlib
import random
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace
from uuid import uuid4

import pytest
import sqlalchemy as sa

from mcp_storage import (
    Compression,
    Conflict,
    IntegrityError,
    JobState,
    QuotaExceeded,
    Storage,
    StorageError,
    TransferEnvironment,
    UploadPolicy,
    controlled,
    multipart,
    staging,
)
from mcp_storage.adaptive import MIB
from mcp_storage.audit import Finding


@pytest.fixture
def independent_catalog(db_url):
    """Use a fresh SQL catalog even when the ordinary fixture uses PostgreSQL."""
    if db_url is None:
        yield None
        return
    url = sa.make_url(db_url).set(drivername="postgresql+psycopg")
    schema = f"qualification_{uuid4().hex}"
    engine = sa.create_engine(url)
    try:
        with engine.begin() as conn:
            conn.execute(sa.schema.CreateSchema(schema))
        cold = url.update_query_dict({"options": f"-csearch_path={schema}"})
        yield cold.render_as_string(hide_password=False)
    finally:
        with engine.begin() as conn:
            conn.execute(sa.schema.DropSchema(schema, cascade=True, if_exists=True))
        engine.dispose()


@pytest.fixture
def independent_storage(tmp_path, independent_catalog):
    with ExitStack() as stack:

        def reopen(namespace, provider):
            root = tmp_path / f"cold-{uuid4().hex}"
            store = Storage(
                root,
                namespace=namespace,
                s3=provider,
                cloud_recovery=True,
                database_url=independent_catalog,
            )
            stack.callback(store.close)
            return store

        yield reopen


@pytest.mark.parametrize("remote", [False, True], ids=["local", "s3"])
@pytest.mark.parametrize("duplicate", [False, True], ids=["distinct", "same-content"])
def test_concurrent_saves_charge_only_committed_distinct_bytes(
    factory, cloud, monkeypatch, remote, duplicate
):
    store = factory(s3=cloud[0] if remote else None, cloud_recovery=remote, quota_bytes=100)
    barrier = Barrier(2)
    send = store._send_object

    def synchronized_send(*args):
        barrier.wait(timeout=10)
        return send(*args)

    def save(path, data):
        try:
            store.save(path, data, compression=Compression.NONE)
        except QuotaExceeded:
            return False
        return True

    monkeypatch.setattr(store, "_send_object", synchronized_send)
    with ThreadPoolExecutor(2) as workers:
        first = workers.submit(save, "one", b"a" * 60)
        second = workers.submit(save, "two", (b"a" if duplicate else b"b") * 60)
        assert sum([first.result(timeout=20), second.result(timeout=20)]) == 1 + duplicate
    assert store.admin.quota().used_bytes == 60


@pytest.mark.parametrize("remote", [False, True], ids=["local", "s3"])
def test_ingestion_boundaries_and_empty_transfers(factory, cloud, tmp_path, remote):
    store = factory(s3=cloud[0] if remote else None, cloud_recovery=remote)
    # Keep content distinct across codecs so deduplication cannot skip encoding.
    for mode in Compression:
        for size in (0, 1, MIB - 1, MIB, MIB + 1):
            data = bytes([list(Compression).index(mode) + 32]) * size
            path = f"été/{mode}/{size}"
            saved = store.save(path, data, compression=mode)
            assert (saved.size, saved.sha256) == (
                size,
                hashlib.sha256(data).hexdigest(),
            )
            target = tmp_path / f"{mode}-{size}"
            store.download(path, target)
            assert target.read_bytes() == data
        empty_path = f"été/{mode}/empty-upload"
        upload = store.transfers.prepare(empty_path, 0, hashlib.sha256(b"").hexdigest())
        assert store.transfers.complete(upload.id).size == 0
        assert store.read(empty_path) == b""


def test_mixed_catalog_operations_rebuild_without_the_original_database(
    factory, cloud, independent_storage
):
    provider, _ = cloud
    for seed in range(3):
        randomizer = random.Random(seed)
        store = factory(
            f"test-mixed-{uuid4().hex}",
            s3=provider,
            cloud_recovery=True,
        )
        expected = {}
        store.directories.create("movies/empty")
        for index in range(20):
            action = randomizer.choice(
                ["write", "rename", "copy", "trash", "meta", "replace", "archive"]
            )
            name = randomizer.choice(sorted(expected)) if expected else None
            destination = f"movies/{index}"
            if name is None or action == "write":
                data = randomizer.randbytes(64 + index)
                store.save(destination, data)
                expected[destination] = data
                continue
            current = store.stat(name)
            if action == "rename":
                store.rename(name, destination)
                expected[destination] = expected.pop(name)
            elif action == "copy":
                store.copy(name, destination)
                expected[destination] = expected[name]
            elif action == "trash" and not current.archived:
                store.versions.trash(name, current.sha256)
                expected.pop(name)
            elif action == "meta":
                store.set_metadata(name, {"seed": str(seed)}, current.sha256)
            elif action == "replace" and not current.archived:
                data = randomizer.randbytes(index + 32)
                store.save(name, data, replace_sha256=current.sha256)
                expected[name] = data
            elif action == "archive":
                store.archive(name)
        tree = store.directories.tree("movies")
        stats = store.admin.stats()
        descriptions = {name: store.stat(name) for name in expected}
        histories = {name: store.versions.list_versions(name) for name in expected}
        store.close()
        recovered = independent_storage(store._space, provider)
        assert recovered.directories.tree("movies") == tree
        assert recovered.admin.stats() == stats
        for name, data in expected.items():
            assert recovered.read(name) == data
            assert recovered.stat(name) == descriptions[name]
            assert recovered.versions.list_versions(name) == histories[name]


@pytest.mark.parametrize("policy", list(UploadPolicy))
def test_queued_upload_rejects_an_intervening_edit_even_if_the_content_returns(
    factory, tmp_path, policy
):
    store = factory(root=tmp_path / "store")
    before = store.save("movie", b"before")
    source = tmp_path / "source"
    source.write_bytes(b"queued")
    job = store.jobs.enqueue_upload("movie", source, policy=policy)
    intervening = store.save("movie", b"intervening", replace_sha256=before.sha256)
    store.save("movie", b"before", replace_sha256=intervening.sha256)
    store.jobs.run_pending()
    assert store.jobs.status(job.id).state == JobState.FAILED
    assert store.read("movie") == b"before"
    assert len(store.versions.list_versions("movie").entries) == 2


def watch_source(tmp_path, store):
    source = tmp_path / "source"
    source.mkdir()
    (source / "file").write_bytes(b"one")
    return source, store.backups.watch(source, "target")


def test_invalid_local_name_does_not_hide_ordinary_files(factory, tmp_path):
    store = factory(root=tmp_path / "store")
    source, watch = watch_source(tmp_path, store)
    (source / "invalid\nname").write_bytes(b"local only")
    store.backups.run_pending()
    assert store.exists("target/file"), store.backups.status(watch)


def test_watched_directory_keeps_discovering_existing_files_during_additions(factory, tmp_path):
    store = factory(root=tmp_path / "store")
    source, watch = watch_source(tmp_path, store)
    expected = {f"target/static-{i:03d}" for i in range(64)}
    for name in expected:
        (source / Path(name).name).write_bytes(b"original")
    for index in range(32):
        (source / f"arriving-{index:03d}").write_bytes(b"new")
        store.backups.scan(watch, limit=8)
    discovered = {job.path for job in store.jobs.list_jobs(limit=500)}
    assert expected <= discovered


def test_watch_adopts_verified_current_file_after_rebuild(
    factory, cloud, independent_storage, tmp_path
):
    provider, _ = cloud
    store = factory(s3=provider, cloud_recovery=True, root=tmp_path / "store")
    source, _ = watch_source(tmp_path, store)
    (first,) = store.backups.run_pending()
    assert first.state == JobState.DONE
    recovered = independent_storage(store._space, provider)
    assert recovered.read("target/file") == b"one"
    watch = recovered.backups.watch(source, "target")
    recovered.backups.run_pending()
    (source / "file").write_bytes(b"two")
    recovered.backups.scan(watch, force=True)
    recovered.backups.run_pending()
    assert recovered.read("target/file") == b"two"
    assert not recovered.backups.status(watch).error


def test_remote_audit_and_repair_after_payload_disappears(
    factory, cloud, independent_storage, tmp_path
):
    provider, client = cloud
    store = factory(s3=provider, cloud_recovery=True, root=tmp_path / "store")
    source, watch = watch_source(tmp_path, store)
    store.backups.run_pending()
    key = store._record("target/file").key
    client.delete_object(Bucket=provider.bucket, Key=f"{store._space}/{key}")
    store.backups.scan(watch, force=True)
    store.backups.run_pending()
    with pytest.raises(IntegrityError):
        store.admin.verify("target/file")
    results = {item.name: item.issues for item in store.admin.audit_recovery().items}
    assert Finding.MISSING_PAYLOAD in results["target/file"]
    store.admin.repair_file("target/file", source=source / "file")
    recovered = independent_storage(store._space, provider)
    assert recovered.read("target/file") == b"one"


@pytest.fixture
def worker_clock(monkeypatch):
    wall_origin = time.time()
    elapsed = [0]
    clock = SimpleNamespace(monotonic=lambda: time.monotonic() + elapsed[0], sleep=time.sleep)
    monkeypatch.setattr("mcp_storage.adaptive.time", clock)
    monkeypatch.setattr(
        "mcp_storage.jobs.time",
        SimpleNamespace(time=lambda: wall_origin + elapsed[0], monotonic=clock.monotonic),
    )

    def advance(seconds):
        elapsed[0] += seconds

    return advance


def test_watch_retries_io_errors_and_surfaces_permanent_failures(
    factory, tmp_path, monkeypatch, worker_clock
):
    store = factory(root=tmp_path / "store")
    _, watch = watch_source(tmp_path, store)
    store.backups.scan(watch)
    with monkeypatch.context() as injection:

        def fail(*args):
            raise OSError("Temporary test I/O failure")

        injection.setattr(store.jobs, "_execute", fail)
        for _ in range(12):
            (job,) = store.jobs.run_pending()
            assert job.state == JobState.WAITING
            worker_clock(600)
    with monkeypatch.context() as injection:

        def reject(*args):
            raise Conflict("Source needs attention")

        injection.setattr(store.jobs, "_execute", reject)
        (job,) = store.jobs.run_pending()
    assert job.state == JobState.FAILED
    assert store.backups.status(watch).error == "Conflict"
    store.jobs.retry(job.id)
    (completed,) = store.backups.run_pending()
    assert completed.state == JobState.DONE
    assert store.backups.status(watch).error is None


def test_prolonged_offline_returns_without_spending_io_failures(
    factory, cloud, tmp_path, worker_clock
):
    online = False
    store = factory(
        s3=cloud[0],
        cloud_recovery=True,
        transfer_environment=lambda: TransferEnvironment(online=online),
    )
    source = tmp_path / "source"
    source.write_bytes(b"data")
    queued = store.jobs.enqueue_upload("movie", source)
    for _ in range(12):
        store.jobs.run_pending()
        job = store.jobs.status(queued.id)
        assert job.state == JobState.WAITING and job.failures == 0
        assert not store.exists("movie")
        worker_clock(900)
    online = True
    (job,) = store.jobs.run_pending()
    assert job.state == JobState.DONE and job.failures == 0
    assert store.read("movie") == b"data"


def test_small_job_can_use_a_window_that_cannot_finish_a_large_part(
    factory, cloud, tmp_path, monkeypatch
):
    store = factory(s3=cloud[0], cloud_recovery=True, root=tmp_path / "store")
    large = tmp_path / "video"
    large.write_bytes(b"a" * (17 * MIB))
    small = tmp_path / "thumbnail"
    small.write_bytes(b"x")
    queued = store.jobs.enqueue_upload("video", large, compression=Compression.NONE)
    send = multipart._send

    def interrupt(client, **options):
        if options["PartNumber"] == 2:
            raise OSError("Connection lost after one completed part")
        return send(client, **options)

    with monkeypatch.context() as injection:
        injection.setattr(multipart, "_send", interrupt)
        (first,) = store.jobs.run_pending()
    assert first.state == JobState.WAITING and first.confirmed == 8 * MIB
    thumbnail = store.jobs.enqueue_upload("thumbnail", small)
    store.jobs.retry(queued.id)
    # Pin the estimated link speed so the 8 MiB part cannot fit in a
    # two-second window, without relying on subsecond emulator round trips.
    results = {}
    for _ in range(2):
        store._pool.window.rate = MIB
        (attempt,) = store.jobs.run_pending(limit=1, timeout=2)
        results[attempt.id] = attempt
    assert results[thumbnail.id].state == JobState.DONE
    assert results[queued.id].state == JobState.WAITING
    assert results[queued.id].confirmed == first.confirmed

    store.jobs.retry(queued.id)
    store.jobs.run_pending(limit=2)
    assert store.jobs.status(queued.id).state == JobState.DONE


def test_download_recovers_after_scratch_space_is_freed(factory, cloud, tmp_path, monkeypatch):
    store = factory(s3=cloud[0], cloud_recovery=True, root=tmp_path / "store")
    data = b"clip" * MIB
    store.save("movie", data, compression=Compression.FAST)
    destination = tmp_path / "restored"
    job = store.jobs.enqueue_download("movie", destination)
    statvfs = staging.os.statvfs
    nearly_full = SimpleNamespace(f_bavail=0, f_frsize=MIB)
    with monkeypatch.context() as injection:
        injection.setattr(
            staging.os,
            "statvfs",
            lambda path: nearly_full if Path(path) == tmp_path else statvfs(path),
        )
        (paused,) = store.jobs.run_pending()
    assert paused.state == JobState.WAITING and paused.failures == 0
    assert not destination.exists()
    store.jobs.retry(job.id)
    (restored,) = store.jobs.run_pending()
    assert restored.state == JobState.DONE
    assert destination.read_bytes() == data


def test_external_writer_preserves_the_download_destination(factory, cloud, tmp_path):
    store = factory(s3=cloud[0])
    store.save("movie", b"verified")
    destination = tmp_path / "result"

    def write_destination(verified):
        if verified:
            destination.write_bytes(b"written independently")

    with controlled(progress=write_destination), pytest.raises(FileExistsError):
        store.download("movie", destination)
    assert destination.read_bytes() == b"written independently"


def test_release_preserves_original_until_missing_reference_is_restored(
    factory, cloud, independent_storage, tmp_path
):
    provider, client = cloud
    store = factory(s3=provider, cloud_recovery=True, root=tmp_path / "store")
    original = tmp_path / "original"
    original.write_bytes(b"verified")
    saved = store.save("movie", original.read_bytes())
    location = {
        "Bucket": provider.bucket,
        "Key": f"{store._space}/_mcs/v1/files/movie.json",
    }
    reference = client.get_object(**location)["Body"].read()
    client.delete_object(**location)
    with pytest.raises(StorageError):
        store.lifecycle.release_source("movie", original, expected_sha256=saved.sha256)
    assert original.read_bytes() == b"verified"
    client.put_object(**location, Body=reference)
    store.lifecycle.release_source("movie", original, expected_sha256=saved.sha256)
    assert not original.exists()
    assert independent_storage(store._space, provider).read("movie") == b"verified"


def test_release_refuses_to_delete_a_concurrent_source_replacement(
    factory, cloud, tmp_path, monkeypatch
):
    store = factory(s3=cloud[0], cloud_recovery=True, root=tmp_path / "store")
    original = tmp_path / "original"
    original.write_bytes(b"old")
    saved = store.save("movie", b"old")
    rename = Path.rename

    def replace_before_rename(path, target):
        if path == original:
            path.unlink()
            path.write_bytes(b"new")
        return rename(path, target)

    monkeypatch.setattr(Path, "rename", replace_before_rename)
    with pytest.raises(Conflict):
        store.lifecycle.release_source("movie", original, expected_sha256=saved.sha256)
    assert original.read_bytes() == b"new"
    assert store.read("movie") == b"old"
