"""Cross feature regressions. Use independent local catalogs against one disposable bucket."""

from contextlib import closing

import pytest

from mcp_storage import (
    Conflict,
    EncryptionPolicy,
    IntegrityError,
    LocalKeyProvider,
    Storage,
    StorageError,
)
from mcp_storage.cloud_tree import CloudTree


def open_store(tmp_path, cloud, name="host", **options):
    return Storage(
        tmp_path / name, namespace="contracts", s3=cloud[0], cloud_recovery=True, **options
    )


@pytest.mark.parametrize("after", [False, True])
def test_quota_failure_replays_before_new_admission(tmp_path, cloud, monkeypatch, after):
    write = CloudTree.write_record

    def lose(tree, key, value, **kwargs):
        if not key.endswith("/quota"):
            return write(tree, key, value, **kwargs)
        if after:
            write(tree, key, value, **kwargs)
        raise ConnectionError("interrupted")

    with closing(open_store(tmp_path, cloud)) as s, monkeypatch.context() as change:
        change.setattr(CloudTree, "write_record", lose)
        with pytest.raises(StorageError, match="pending"):
            s.admin.set_quota(3)
        assert s.admin.quota().limit_bytes == 3
        with pytest.raises(StorageError):
            s.save("blocked", b"four")
    with closing(open_store(tmp_path, cloud)) as s:
        assert s.admin.quota().limit_bytes == 3
        s.save("clip", b"abc")
        assert s.admin.audit_recovery().tree_matches
    with closing(open_store(tmp_path, cloud, "cold")) as s:
        assert s.read("clip") == b"abc" and s.admin.quota().limit_bytes == 3


def test_preexisting_quota_published_on_upgrade_and_checked_before_release(tmp_path, cloud):
    provider, client = cloud
    with closing(open_store(tmp_path, cloud, quota_bytes=30)) as s:
        record = s.save("clip", b"abc")

    def remove_quota():
        key = next(
            item["Key"]
            for item in client.list_objects_v2(Bucket=provider.bucket)["Contents"]
            if item["Key"].endswith("/quota")
        )
        client.delete_object(Bucket=provider.bucket, Key=key)

    # Catalogs written by 0.7 already have a checkpoint but no quota record.
    remove_quota()
    with closing(open_store(tmp_path, cloud)) as s:
        assert s.admin.quota().limit_bytes == 30
    with closing(open_store(tmp_path, cloud, "cold")) as s:
        assert s.admin.quota().limit_bytes == 30
        remove_quota()
        assert s.admin.audit_recovery().tree_matches is False
        with pytest.raises(IntegrityError):
            s.lifecycle.release_verified("clip", record.sha256, lambda: pytest.fail("released"))
        assert s.admin.audit_recovery(repair=True).tree_matches


@pytest.mark.parametrize("policy", ["versioned", "latest_only"])
@pytest.mark.parametrize("encrypted", [False, True])
def test_cold_watch_changed_before_first_scan_preserves_ownership(
    tmp_path, cloud, policy, encrypted
):
    key = EncryptionPolicy(LocalKeyProvider({"trial": b"t" * 32}), "trial") if encrypted else None
    source = tmp_path / "source"
    source.mkdir()
    for name in ("own", "foreign", "tagged"):
        (source / name).write_bytes(b"old")
    with closing(open_store(tmp_path, cloud, encryption=key)) as s:
        s.backups.register_directory("out", source)
        wid = s.backups.watch_folder("", "archive", policy=policy).id
        s.backups.run_pending()
        sha = s.stat("archive/own").sha256
        s.update("archive/foreign", b"independent", sha)
        s.set_metadata("archive/tagged", {"keep": "label"}, sha)
    for name in ("own", "foreign", "tagged"):
        (source / name).write_bytes(b"edited")
    with closing(open_store(tmp_path, cloud, "cold", encryption=key)) as s:
        s.backups.register_directory("out", source)
        assert s.backups.status(wid).paused
        s.backups.resume(wid)
        s.backups.run_pending()
        assert s.read("archive/own") == b"edited"
        assert len(s.versions.list_versions("archive/own").entries) == int(policy == "versioned")
        assert s.read("archive/tagged") == b"edited"
        assert s.stat("archive/tagged").metadata == {"keep": "label"}
        assert s.read("archive/foreign") == b"independent"
        assert s.backups.status(wid).error == "Conflict"


@pytest.mark.parametrize(
    "boundary,policy",
    [
        ("catalog", "create_only"),
        ("receipt", "create_only"),
        ("receipt", "skip_unchanged"),
        ("receipt", "latest_only"),
    ],
)
def test_cancel_waiting_commit_reconciles_without_reupload(
    tmp_path, cloud, monkeypatch, boundary, policy
):
    f = tmp_path / "input"
    f.write_bytes(b"ready")
    with closing(open_store(tmp_path, cloud)) as s:
        s.jobs.enable_history("out")
        if policy != "create_only":
            s.save("video", b"before")
            s.save("video", b"ready", replace_sha256=s.stat("video").sha256)
        ident = s.jobs.enqueue_upload("video", f, policy=policy).id
        write = CloudTree.write_record

        def fail_receipt(tree, key, value, **kwargs):
            if "/operations/v1/jobs/" in key:
                raise ConnectionError("interrupted")
            return write(tree, key, value, **kwargs)

        def fail(*args, **kwargs):
            raise ConnectionError("interrupted")

        with monkeypatch.context() as change:
            if boundary == "catalog":
                change.setattr(CloudTree, "publish", fail)
            else:
                change.setattr(CloudTree, "write_record", fail_receipt)
            assert s.jobs.run_pending()[0].state == "waiting"
        f.unlink()
        assert s.jobs.cancel(ident).state != "cancelled"
        s.jobs.run_pending()
        assert s.jobs.status(ident).state == "done"
        assert not s.jobs._receipt(ident)
    with closing(open_store(tmp_path, cloud, "cold")) as s:
        s.jobs.enable_history("out")
        assert s.jobs.status(ident).state == "done"
        assert s.read("video") == b"ready"
        assert len(s.versions.list_versions("video").entries) == int(policy == "skip_unchanged")


def test_invalid_receipt_is_reported_without_hiding_valid_history(tmp_path, cloud):
    provider, client = cloud
    with closing(open_store(tmp_path, cloud)) as s:
        s.jobs.enable_history("out")
        f = tmp_path / "input"
        f.write_bytes(b"ready")
        ident = s.jobs.enqueue_upload("video", f).id
        s.jobs.run_pending()
        key = next(
            item["Key"]
            for item in client.list_objects_v2(Bucket=provider.bucket)["Contents"]
            if item["Key"].endswith(ident)
        )
        client.put_object(Bucket=provider.bucket, Key=key[:-32] + "1" * 32, Body=b"broken")
    with closing(open_store(tmp_path, cloud, "cold")) as s:
        s.jobs.enable_history("out")
        assert s.admin.health()["history"] is False
        assert s.jobs.status(ident).state == "done" and s.read("video") == b"ready"


def test_duplicate_upload_at_quota_does_not_bypass_content_checks(factory):
    s = factory(quota_bytes=4)
    sha = s.save("first", b"same").sha256
    for target, data in [("bad", b"nope"), ("good", b"same")]:
        transfer = s.transfers.prepare(target, len(data), sha)
        assert s.admin.quota().reserved_bytes == 0
        s.transfers.put(transfer.id, 0, data)
        if target == "bad":
            with pytest.raises(IntegrityError):
                s.transfers.complete(transfer.id)
            s.transfers.abort(transfer.id)
        else:
            assert s.transfers.complete(transfer.id).sha256 == sha
    assert s.admin.quota().used_bytes == 4


def test_metadata_precondition_and_watch_refresh(factory, tmp_path):
    s = factory(root=tmp_path / "catalog")
    source = tmp_path / "folder"
    source.mkdir()
    for name in ("episode", ".mcs-release-film.txt"):
        (source / name).write_bytes(b"first")
    wid = s.backups.watch(source, "out")
    s.backups.run_pending()
    assert s.exists("out/.mcs-release-film.txt")
    file = s.stat("out/episode")
    s.set_metadata(file.path, {"title": "keep"}, file.sha256, expected_metadata={})
    with pytest.raises(Conflict):
        s.set_metadata(file.path, {"title": "stale"}, file.sha256, expected_metadata={})
    (source / "episode").write_bytes(b"new")
    s.backups.scan(wid, force=True)
    s.backups.run_pending()
    assert s.stat(file.path).metadata == {"title": "keep"}
    assert s.read(file.path) == b"new"


@pytest.mark.parametrize("operation", ["create", "update", "remove"])
def test_watch_config_ack_loss_replays_after_restart(tmp_path, cloud, monkeypatch, operation):
    directory = tmp_path / "outputs"
    directory.mkdir()
    with closing(open_store(tmp_path, cloud)) as s:
        s.backups.register_directory("out", directory)
        if operation != "create":
            wid = s.backups.watch_folder("", "remote").id
        with monkeypatch.context() as change:
            method = "delete" if operation == "remove" else "write_record"
            target = type(s._db.recovery.tree.op) if operation == "remove" else CloudTree
            original = getattr(target, method)

            def lost(obj, key, *args, **kwargs):
                original(obj, key, *args, **kwargs)
                if "/watches/" in key:
                    raise ConnectionError("response lost")

            change.setattr(target, method, lost)
            with pytest.raises(StorageError, match="pending"):
                if operation == "create":
                    s.backups.watch_folder("", "remote")
                elif operation == "update":
                    s.backups.update(wid, interval_seconds=33)
                else:
                    s.backups.unwatch(wid)
            if operation != "remove":
                (created,) = s.backups.list_watches()
                with pytest.raises(StorageError, match="pending"):
                    s.backups.scan(created.id, force=True)
    for instance in ("host", "rebuild"):
        with closing(open_store(tmp_path, cloud, instance)) as s:
            s.backups.register_directory("out", directory)
            rows = s.backups.list_watches()
            assert len(rows) == int(operation != "remove")
            if operation == "update":
                assert rows[0].interval_seconds == 33


def test_newest_first_job_paging_and_logical_restore_target(factory, tmp_path):
    s = factory()
    f = tmp_path / "in"
    f.write_bytes(b"v")
    s.save("a", b"v")
    s.jobs.register_sink("workspace", lambda *args: None)
    first = s.jobs.enqueue_upload("b", f, request_id="f" * 32)
    second = s.jobs.restore("a", "movies/new", provider="workspace")
    third = s.jobs.enqueue_download("a", tmp_path / "dest")
    assert s.jobs.list_jobs(recent_first=True, limit=2) == [third, second]
    assert s.jobs.list_jobs(recent_first=True, after=second.id) == [first]
    assert second.destination == "movies/new" and third.destination is None


def test_release_requires_all_payloads_for_strict_rebuild(tmp_path, cloud):
    with closing(open_store(tmp_path, cloud)) as s:
        s.save("other", b"unrelated")
        info = s.save("episode", b"episode")
        s._objects.op.delete(s._record("other").key)
        with pytest.raises(IntegrityError):
            s.lifecycle.release_verified(info.path, info.sha256, lambda: pytest.fail("released"))


def test_stale_catalog_never_resets_a_changed_cloud_quota(tmp_path, cloud):
    with closing(open_store(tmp_path, cloud)) as s:
        s.save("clip", b"video")
        with closing(open_store(tmp_path, cloud, "second")) as active:
            active.admin.set_quota(30)
        # A stale operator may still be open. It must not erase the new
        # limit through audit repair or an ordinary quota edit.
        assert s.admin.audit_recovery(repair=True).tree_matches is False
        with pytest.raises(Conflict):
            s.admin.set_quota(40)
    with pytest.raises(Conflict), closing(open_store(tmp_path, cloud)):
        pass
    with closing(open_store(tmp_path, cloud, "third")) as s:
        assert s.admin.quota().limit_bytes == 30


def test_enabling_mirror_does_not_trash_already_missing_source(factory, tmp_path):
    s = factory(root=tmp_path / "db")
    source = tmp_path / "video"
    source.mkdir()
    f = source / "clip"
    f.write_bytes(b"old")
    wid = s.backups.watch(source, "out")
    s.backups.run_pending()
    f.unlink()
    s.backups.scan(wid, force=True)
    s.backups.update(wid, delete_remote=True)
    s.backups.scan(wid, force=True)
    assert s.read("out/clip") == b"old"
    f.write_bytes(b"new")
    s.backups.scan(wid, force=True)
    s.backups.run_pending()
    assert s.read("out/clip") == b"new"
    f.unlink()
    s.backups.scan(wid, force=True)
    assert not s.exists("out/clip")


def test_inline_work_is_returned_to_disk(tmp_path):
    with closing(Storage(tmp_path, namespace="demo")) as s:
        import hashlib

        data = b"x" * 2**21
        tx = s.transfers.prepare("video", len(data), hashlib.sha256(data).hexdigest())
        for n in range(tx.count):
            s.transfers.put(tx.id, n, data[n * tx.part_size : (n + 1) * tx.part_size])
        file = tmp_path / "catalog.sqlite3"
        peak = file.stat().st_size
        s.transfers.complete(tx.id)
        assert peak - file.stat().st_size > len(data) // 2


@pytest.mark.parametrize("quota", [True, 1.5, 2**63, -1])
def test_invalid_quota_keeps_previous_limit(tmp_path, quota):
    from mcp_storage import Invalid

    with closing(Storage(tmp_path / "host", namespace="test", quota_bytes=10)) as s:
        with pytest.raises(Invalid):
            s.admin.set_quota(quota)
        assert s.admin.quota().limit_bytes == 10
    with (
        pytest.raises(Invalid),
        closing(Storage(tmp_path / "new", namespace="test", quota_bytes=quota)),
    ):
        pass
