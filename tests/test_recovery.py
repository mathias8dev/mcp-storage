import json
from contextlib import closing
from dataclasses import replace
from uuid import uuid4

import pytest

from mcp_storage import (
    Codec,
    Compression,
    Conflict,
    Forbidden,
    IntegrityError,
    Invalid,
    Permission,
    Storage,
    StorageError,
)
from mcp_storage.cloud_tree import CloudTree


def keys(client, s3):
    return {entry["Key"] for entry in client.list_objects_v2(Bucket=s3.bucket).get("Contents", [])}


def test_cold_rebuild(factory, cloud, tmp_path):
    provider, client = cloud
    s3 = replace(provider, prefix="apps/demo")
    space = "media-" + uuid4().hex
    source = factory(space, s3=s3, cloud_recovery=True)
    prefix = f"{s3.prefix}/{space}/"
    path = "prod/Cléopâtre #1 %/final.mp4"
    source.directories.create("prod")
    source.directories.create("prod/empty")
    first = source.save(path, b"a" * 10000)
    source.set_metadata(path, {"mtime_ns": "112", "mode": "0644"}, first.sha256)
    source.copy(path, "other")
    current = source.save(path, b"b" * 20000, replace_sha256=first.sha256)
    source.lifecycle.compress("other", Compression.ARCHIVE)
    source.archive(path)
    source.directories.move("prod", "studio")
    source.directories.copy("studio", "copy")
    next_path = path.replace("prod/", "studio/")
    trash = source.versions.trash("other", first.sha256)["trash_id"]
    long_path = "é" * 512
    source.save(long_path, b"b" * 20000)
    source.save("delete", b"b" * 20000)
    source.delete("delete", expected_sha256=current.sha256)
    objects = keys(client, s3)
    assert prefix + "_mcs/v1/files/" + next_path + ".json" in objects
    assert prefix + "_mcs/v1/files/" + path + ".json" not in objects
    assert (
        len([k for k in objects if "/" not in k.removeprefix(prefix)]) == 3
    )  # Old encoding awaits GC.
    tree = source.directories.tree()
    versions = source.versions.list_versions(next_path)
    source.close()

    recovered = Storage(tmp_path / "clean", namespace=space, s3=s3, cloud_recovery=True)
    try:
        assert recovered.directories.tree() == tree
        assert recovered.versions.list_versions(next_path) == versions
        assert recovered.admin.quota().used_bytes == 30000
        assert recovered.read(long_path, offset=123, length=15) == b"b" * 15
        assert recovered.stat(next_path).archived
        assert recovered.stat(next_path).metadata["mode"] == "0644"
        assert recovered.versions.restore_trash(trash).codec == Codec.XZ
        recovered.versions.restore_version(next_path, versions.entries[0].id, current.sha256)
        assert recovered.read(next_path) == b"a" * 10000
    finally:
        recovered.close()


def test_upgrade_legacy(factory, cloud, tmp_path):
    provider, client = cloud
    space = "test-" + uuid4().hex
    old = factory(space, s3=provider)
    old.save("media", b"original")
    old.close()
    original = keys(client, provider)
    with pytest.raises(Conflict, match="original catalog"):
        Storage(tmp_path / "lost", namespace=space, s3=provider, cloud_recovery=True)
    with pytest.raises(Forbidden):
        factory(space, s3=provider, cloud_recovery=True, permissions=[Permission.READ])
    new = factory(space, s3=provider, cloud_recovery=True)
    assert original < keys(client, provider)
    new.close()
    with pytest.raises(Conflict):
        factory(space, s3=provider)
    fresh = Storage(tmp_path / "fresh", namespace=space, s3=provider, cloud_recovery=True)
    assert fresh.read("media") == b"original"
    fresh.close()


def test_interrupted_rename_recovers_without_original_volume(factory, cloud, tmp_path, monkeypatch):
    provider, _ = cloud
    space = "test-" + uuid4().hex
    store = factory(space, s3=provider, cloud_recovery=True)
    store.save("before", b"123")
    with monkeypatch.context() as m:

        def fail(*args):
            raise OSError("test")

        m.setattr(CloudTree, "_apply", fail)
        with pytest.raises(StorageError, match="pending"):
            store.rename("before", "after")
    store.close()
    fresh = Storage(tmp_path / "clean", namespace=space, s3=provider, cloud_recovery=True)
    assert fresh.read("after") == b"123" and not fresh.exists("before")
    fresh.close()
    resumed = factory(space, s3=provider, cloud_recovery=True)
    assert resumed.read("after") == b"123"


@pytest.mark.parametrize("damage", ["payload", "record", "missing", "state"])
def test_failed_rebuild_is_atomic(factory, cloud, tmp_path, damage):
    provider, client = cloud
    space = "test-" + uuid4().hex
    store = factory(space, s3=provider, cloud_recovery=True)
    store.save("one", b"sample")
    store.save("two", b"2")
    store.close()
    key = f"{space}/_mcs/v1/files/two.json"
    if damage == "payload":
        key = next(k for k in keys(client, provider) if "_mcs/" not in k)
    if damage == "state":
        key = f"{space}/_mcs/v1/state.jsonl"
    obj = dict(Bucket=provider.bucket, Key=key)
    original = client.get_object(**obj)["Body"].read()
    if damage in ("missing", "state"):
        client.delete_object(**obj)
    else:
        body = (
            b"wrong"
            if damage == "payload"
            else json.dumps({**json.loads(original), "archived": True}).encode()
        )
        client.put_object(**obj, Body=body)

    def rebuild():
        return Storage(tmp_path / "clean", namespace=space, s3=provider, cloud_recovery=True)

    with pytest.raises((IntegrityError, Conflict)):
        rebuild()
    client.put_object(**obj, Body=original)
    fresh = rebuild()
    assert fresh.read("one") == b"sample" and fresh.read("two") == b"2"
    fresh.close()


def test_cloud_recovery_rejects_an_archive_without_remote_payloads(factory, cloud, tmp_path):
    with pytest.raises(Invalid):
        factory(cloud_recovery=True)
    provider, _ = cloud
    source = factory(s3=provider, hybrid=True)
    source.save("old", b"initial local content")
    with pytest.raises(IntegrityError):
        factory(s3=provider, hybrid=True, cloud_recovery=True)
    # A rejected activation leaves the original hybrid catalog usable.
    old = factory(s3=provider, hybrid=True)
    assert old.read("old") == b"initial local content"
    old.lifecycle.offload("old")
    source.close()
    old.close()
    recovered_hybrid = factory(s3=provider, hybrid=True, cloud_recovery=True)
    assert recovered_hybrid.save("new", b"already remote").remote
    recovered_hybrid.lifecycle.hydrate("new")
    recovered_hybrid.close()
    fresh = Storage(
        tmp_path / "cold-hybrid",
        namespace=source._space,
        s3=provider,
        hybrid=True,
        cloud_recovery=True,
    )
    try:
        assert fresh.read("old") == b"initial local content"
        assert fresh.read("new") == b"already remote"
    finally:
        fresh.close()


def test_changes_are_incremental_and_failed_local_transaction_stays_private(
    factory, cloud, tmp_path
):
    from mcp_storage import Change, Operation

    provider, client = cloud
    client.put_bucket_versioning(
        Bucket=provider.bucket, VersioningConfiguration={"Status": "Enabled"}
    )
    space = "test-" + uuid4().hex
    source = factory(space, s3=provider, cloud_recovery=True)
    source.directories.create("dir")
    first = source.save("dir/a", b"1234")
    source.copy("dir/a", "untouched")
    root = f"{space}/_mcs/v1/"
    obj = dict(Bucket=provider.bucket, Key=root + "files/untouched.json")
    original = client.head_object(**obj)["VersionId"]
    changes = [
        Change(Operation.RENAME, "dir/a", first.sha256, "dir/b"),
        Change(Operation.ARCHIVE, "dir/b", first.sha256),
    ]
    with pytest.raises(Conflict):
        source.directories.batch([*changes, Change(Operation.TRASH, "untouched", "0" * 64)])
    assert root + "files/dir/b.json" not in keys(client, provider)
    source.directories.batch(changes)
    source.directories.delete("dir", expected_files=1)
    source.versions.empty_trash()
    assert client.head_object(**obj)["VersionId"] == original
    mapping = json.loads(client.get_object(**obj)["Body"].read())
    assert {k for k in keys(client, provider) if k.startswith(root)} == {
        root + "state.jsonl",
        root + "indexes/" + mapping["key"],
        obj["Key"],
    }
    source.close()
    new = Storage(tmp_path / "rebuild", namespace=space, s3=provider, cloud_recovery=True)
    assert new.directories.tree().paths == ["untouched"]
    assert new.versions.list_trash().entries == []
    new.close()


def test_retry_before_journal_and_no_obsolete_writers(factory, cloud, monkeypatch):
    s3, _ = cloud
    legacy = factory(s3=s3)
    legacy.save("one", b"original")
    store = factory(s3=s3, cloud_recovery=True)
    with pytest.raises(Conflict):
        legacy.rename("one", "old")
    with monkeypatch.context() as m:

        def fail(*args):
            raise OSError("sensitive provider details")

        m.setattr(CloudTree, "publish", fail)
        with pytest.raises(StorageError, match="pending"):
            store.rename("one", "two")
    store.close()
    with pytest.raises(Forbidden):
        factory(s3=s3, cloud_recovery=True, permissions=[Permission.READ])
    resumed = factory(s3=s3, cloud_recovery=True)
    assert resumed.read("two") == b"original"
    reader = factory(s3=s3, cloud_recovery=True, permissions=[Permission.READ])
    assert reader.read("two") == b"original"
    with pytest.raises(Forbidden):
        reader.rename("two", "three")


def test_replay_multi_page_initial_publication(cloud, tmp_path, monkeypatch):
    s3, client = cloud
    space = "bulk"
    root = tmp_path / "old"
    original = Storage(root, namespace=space, s3=s3)
    first = original.save("first", b"one shared payload")
    original.set_metadata("first", {"description": "x" * 16000}, first.sha256)
    for i in range(260):
        original.copy("first", f"media/{i}")
    original.close()

    def interrupt(*args):
        raise OSError("interrupted publication")

    with monkeypatch.context() as m:
        m.setattr(CloudTree, "_apply", interrupt)
        with pytest.raises(StorageError, match="pending"):
            Storage(root, namespace=space, s3=s3, cloud_recovery=True)
    state = dict(Bucket=s3.bucket, Key="bulk/_mcs/v1/state.jsonl")
    assert client.head_object(**state)["ContentLength"] > 4 * 1024**2
    new = Storage(tmp_path / "fresh", namespace=space, s3=s3, cloud_recovery=True)
    try:
        assert client.head_object(**state)["ContentLength"] < 1024
        assert new.admin.stats().files == 261
        assert new.admin.quota().used_bytes == first.size
        assert new.read("media/259") == b"one shared payload"
    finally:
        new.close()


def test_complete_never_acknowledges_unpublished_transfer(factory, cloud, tmp_path, monkeypatch):
    import hashlib

    provider, _ = cloud
    space = "test-" + uuid4().hex
    s = factory(space, s3=provider, cloud_recovery=True)
    tx = s.transfers
    data = b"valuable"
    t = tx.prepare("important", len(data), hashlib.sha256(data).hexdigest())
    tx.put(t.id, 0, data)

    def interrupt(*args):
        raise OSError("down")

    with monkeypatch.context() as m:
        m.setattr(CloudTree, "publish", interrupt)
        for _ in range(2):
            with pytest.raises(StorageError, match="pending"):
                tx.complete(t.id)
        for check in (lambda: tx.status(t.id), lambda: s.admin.verify(t.path)):
            with pytest.raises(Conflict, match="pending"):
                check()
    assert tx.complete(t.id).sha256 == t.digest
    assert s.admin.verify(t.path)["status"] == "verified"
    s.close()
    clean = Storage(tmp_path / "after", namespace=space, s3=provider, cloud_recovery=True)
    assert clean.read(t.path) == data
    clean.close()


def test_evict_keeps_copy_with_broken_reference(factory, cloud, tmp_path):
    s3, client = cloud
    space = "test-" + uuid4().hex
    s = factory(space, s3=s3, cloud_recovery=True)
    s.save("video", b"data")
    s.lifecycle.hydrate("video")
    client.delete_object(Bucket=s3.bucket, Key=space + "/_mcs/v1/files/video.json")
    with pytest.raises(IntegrityError):
        s.lifecycle.evict("video")
    assert next((tmp_path / "replicas" / space).iterdir()).read_bytes() == b"data"


@pytest.mark.parametrize("damage_object", [False, True])
def test_corrupt_portable_index_cannot_authenticate_a_range(
    factory, cloud, tmp_path, damage_object
):
    provider, client = cloud
    source = factory(s3=provider, cloud_recovery=True)
    data = b"abc" * 2000
    source.save("video", data, compression=Compression.NONE)
    prefix = f"{source._space}/"
    record = json.loads(
        client.get_object(
            Bucket=provider.bucket,
            Key=prefix + "_mcs/v1/files/video.json",
        )["Body"].read()
    )
    sidecar = prefix + "_mcs/v1/indexes/" + record["key"]
    length = client.head_object(Bucket=provider.bucket, Key=sidecar)["ContentLength"]
    client.put_object(Bucket=provider.bucket, Key=sidecar, Body=b"0" * length)
    if damage_object:
        client.put_object(Bucket=provider.bucket, Key=prefix + record["key"], Body=b"x" * len(data))
    with closing(
        Storage(tmp_path / "cold", namespace=source._space, s3=provider, cloud_recovery=True)
    ) as cold:
        if damage_object:
            with pytest.raises(IntegrityError):
                cold.read("video", offset=4, length=17)
        else:
            assert cold.read("video", offset=4, length=17) == data[4:21]


@pytest.mark.parametrize("compression", [Compression.FAST, Compression.ARCHIVE])
def test_rebuild_uses_compressed_frame_index(factory, cloud, tmp_path, monkeypatch, compression):
    import os

    from mcp_storage.payload import BLOCK, Objects

    s3, _ = cloud
    space = "test-" + uuid4().hex
    source = factory(space, s3=s3, cloud_recovery=True)
    raw = os.urandom(BLOCK) + b"sample" * (BLOCK // 3) + b"!"
    assert source.save("video", raw, compression=compression).codec != Codec.RAW
    source.close()
    clean = Storage(tmp_path / "fresh", namespace=space, s3=s3, cloud_recovery=True)
    monkeypatch.setattr(Objects, "stream", lambda *a: pytest.fail("full read"))
    assert clean.read("video", offset=BLOCK - 13, length=33) == raw[BLOCK - 13 : BLOCK + 20]
    assert clean.read("video", offset=len(raw) - 2, length=9) == raw[-2:]
    clean.close()
