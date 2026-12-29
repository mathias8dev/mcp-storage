"""Watch ownership, lost operational records and isolation on disposable storage."""

from contextlib import closing

import pytest

from mcp_storage import (
    Conflict,
    EncryptionPolicy,
    IntegrityError,
    LocalKeyProvider,
    QuotaExceeded,
    Storage,
    StorageError,
)
from mcp_storage.cloud_tree import CloudTree


@pytest.mark.parametrize("policy", ["versioned", "latest_only"])
@pytest.mark.parametrize("local_action", ["edit", "remove"])
@pytest.mark.parametrize("other_writer", [False, True])
def test_watch_respects_independent_replacement(
    tmp_path, factory, policy, local_action, other_writer
):
    source = tmp_path / "input"
    source.mkdir()
    f = source / "movie"
    f.write_bytes(b"first")
    store = factory(root=tmp_path / "storage")
    store.backups.register_directory("out", source)
    watch = store.backups.watch_folder("", "remote", policy=policy, delete_remote=True)
    (job,) = store.backups.run_pending()
    assert job.state == "done"
    if other_writer:
        second = store.update(job.path, b"independent", job.sha256)
        store.update(job.path, b"first", second.sha256)
        assert store.admin.stats().versions == 2

    if local_action == "edit":
        f.write_bytes(b"next production")
    else:
        f.unlink()
    try:
        store.backups.scan(watch.id, force=True)
    except Conflict:
        if not other_writer:
            raise
    store.jobs.run_pending()
    stats = store.admin.stats()
    if other_writer:
        assert (store.exists(job.path), stats.trashed, stats.versions) == (True, 0, 2)
        assert store.read(job.path) == b"first"
    elif local_action == "edit":
        assert store.read(job.path) == b"next production"
        assert stats.versions == int(policy == "versioned")
    else:
        assert not store.exists(job.path) and stats.trashed == 1


@pytest.mark.parametrize("missing", [None, "quota", "watches", "jobs"])
@pytest.mark.parametrize("encrypted", [False, True])
def test_rebuild_distinguishes_lost_configuration_from_empty_configuration(
    tmp_path, cloud, db_url, missing, encrypted
):
    provider, client = cloud
    key = EncryptionPolicy(LocalKeyProvider({"trial": b"t" * 32}), "trial") if encrypted else None
    folder = tmp_path / "outputs"
    folder.mkdir()
    (folder / "video").write_bytes(b"abc")

    def open_store(name, **options):
        return closing(
            Storage(
                tmp_path / name,
                namespace=provider.bucket,
                s3=provider,
                cloud_recovery=True,
                encryption=key,
                **options,
            )
        )

    with open_store("original", quota_bytes=4) as store:
        store.backups.register_directory("out", folder)
        store.jobs.enable_history("out")
        watch = store.backups.watch_folder("", "remote")
        (job,) = store.backups.run_pending()
        assert job.state == "done"
        assert store.admin.audit_recovery().tree_matches

    if missing:
        records = client.list_objects_v2(Bucket=provider.bucket)["Contents"]
        (victim,) = [
            item["Key"] for item in records if f"/_mcs/operations/v1/{missing}" in item["Key"]
        ]
        client.delete_object(Bucket=provider.bucket, Key=victim)

    try:
        with open_store("empty", database_url=db_url) as store:
            store.backups.register_directory("out", folder)
            store.jobs.enable_history("out")
            health = store.admin.health()
            intact = store.admin.audit_recovery().tree_matches and all(health.values())
            assert store.read("remote/video") == b"abc"
            if missing is None:
                assert intact
                assert [w.id for w in store.backups.list_watches()] == [watch.id]
                assert store.jobs.status(job.id).state == "done"
            if missing == "quota":
                with pytest.raises((QuotaExceeded, IntegrityError, Conflict)):
                    store.save("extra", b"xx")
            else:
                assert store.admin.quota().limit_bytes == 4
                with pytest.raises(QuotaExceeded):
                    store.save("extra", b"xx")
            if missing:
                assert not intact, f"Lost {missing} silently on cold recovery"
    except IntegrityError:
        if missing is None:
            raise


@pytest.mark.parametrize("outage", [False, True])
def test_watch_publication_failure_isolated_from_unrelated_scan(
    tmp_path, cloud, db_url, monkeypatch, outage
):
    folder = tmp_path / "outputs"
    for name in ("left", "right"):
        (folder / name).mkdir(parents=True)
    with closing(
        Storage(
            tmp_path / "store",
            namespace=cloud[0].bucket,
            database_url=db_url,
            s3=cloud[0],
            cloud_recovery=True,
        )
    ) as store:
        store.backups.register_directory("out", folder)
        a = store.backups.watch_folder("left", "A")
        b = store.backups.watch_folder("right", "B")
        (folder / "right" / "episode").write_bytes(b"ok")
        write = CloudTree.write_record

        def fail_only_a(tree, key, *args, **kwargs):
            if key.endswith("/" + a.id):
                raise ConnectionError("Only A is offline")
            return write(tree, key, *args, **kwargs)

        if outage:
            monkeypatch.setattr(CloudTree, "write_record", fail_only_a)
            with pytest.raises(StorageError, match="pending"):
                store.backups.pause(a.id)
        else:
            store.backups.pause(a.id)
        assert store.backups.status(a.id).paused
        assert store.backups.update(b.id, interval_seconds=60).interval_seconds == 60
        if outage:
            assert store.admin.health().get("watches") is False
        try:
            store.backups.tick(transfer=True)
        except StorageError:
            if not outage:
                raise
        assert store.backups.status(b.id).generation > 0
        assert store.read("B/episode") == b"ok"
        monkeypatch.setattr(CloudTree, "write_record", write)
        store.backups.tick()
        assert store.admin.health().get("watches", True)


def test_partial_history_loss_and_repair(tmp_path, cloud, db_url):
    provider, client = cloud

    def open_store(root, **kwargs):
        return closing(
            Storage(
                tmp_path / root,
                namespace=provider.bucket,
                s3=provider,
                cloud_recovery=True,
                **kwargs,
            )
        )

    with open_store("original") as store:
        store.jobs.enable_history("out")
        source = tmp_path / "source"
        source.write_bytes(b"shared")
        first, second = [store.jobs.enqueue_upload(name, source) for name in ("left", "right")]
        assert [j.state for j in store.jobs.run_pending()] == ["done", "done"]
    objects = client.list_objects_v2(Bucket=provider.bucket)["Contents"]
    (victim,) = [e["Key"] for e in objects if e["Key"].endswith("/" + first.id)]
    saved = client.get_object(Bucket=provider.bucket, Key=victim)["Body"].read()
    client.delete_object(Bucket=provider.bucket, Key=victim)
    with open_store("cold", database_url=db_url) as store:
        store.jobs.enable_history("out")
        assert store.admin.health()["history"] is False
        assert store.jobs.status(second.id).state == "done"
        assert store.read(first.path) == b"shared"
        client.put_object(Bucket=provider.bucket, Key=victim, Body=saved)
        store.jobs.enable_history("out")
        assert store.admin.health().get("history", True)
        assert {j.id for j in store.jobs.list_jobs()} == {first.id, second.id}
