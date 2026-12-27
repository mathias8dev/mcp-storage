import hashlib
import json
from unittest.mock import patch

import pytest

from mcp_storage import (
    CloudRecovery,
    Compression,
    Conflict,
    Finding,
    IntegrityError,
    Invalid,
    Storage,
    StorageError,
)
from mcp_storage.cloud_tree import CloudTree
from mcp_storage.schema import blocks


def ref(s, name):
    return f"{s._space}/_mcs/v1/files/{name}.json"


def payload(s, name):
    return f"{s._space}/{s._record(name).key}"


@pytest.mark.parametrize("missing", [False, True])
def test_interrupted_finalization_never_accepts_lost_bytes(factory, cloud, missing):
    s3, client = cloud
    s = factory(s3=s3, cloud_recovery=True)
    tx = s.transfers
    data = b"valuable"
    t = tx.prepare("important", len(data), hashlib.sha256(data).hexdigest())
    tx.put(t.id, 0, data)
    with (
        patch.object(CloudTree, "publish", side_effect=OSError("down")),
        pytest.raises(StorageError, match="pending"),
    ):
        tx.complete(t.id)
    key = payload(s, t.path)
    if missing:
        client.delete_object(Bucket=s3.bucket, Key=key)
    else:
        client.put_object(Bucket=s3.bucket, Key=key, Body=b"tampered")
    for check in (
        lambda: tx.complete(t.id),
        lambda: tx.status(t.id),
        lambda: s.admin.verify(t.path),
    ):
        with pytest.raises(IntegrityError):
            check()


def test_independent_recovery_and_salvage(factory, cloud, tmp_path):
    s3, client = cloud
    s = factory(s3=s3, cloud_recovery=True)
    s.directories.create("empty")
    first = s.save("été", b"a" * 10000, compression=Compression.ARCHIVE)
    current = s.save("été", b"b" * 20000, compression=Compression.FAST, replace_sha256=first.sha256)
    version = s.versions.list_versions("été").entries[0].id
    s.copy("été", "alias")
    s.lifecycle.hydrate("été")
    for name in ("lost", "bad", "truncated", "missing"):
        s.save(name, name.encode())
    client.delete_object(Bucket=s3.bucket, Key=ref(s, "lost"))
    client.put_object(Bucket=s3.bucket, Key=ref(s, "bad"), Body=b"{")
    client.put_object(Bucket=s3.bucket, Key=payload(s, "truncated"), Body=b"x")
    client.delete_object(Bucket=s3.bucket, Key=payload(s, "missing"))
    with pytest.raises(IntegrityError):
        s.lifecycle.evict("été")
    assert (s._replicas / s._record("été").key).is_file()
    with pytest.raises(IntegrityError):
        Storage(tmp_path / "strict", namespace=s._space, s3=s3, cloud_recovery=True)
    dst = tmp_path / "restored"
    root = tmp_path / "offline"
    with CloudRecovery(namespace=s._space, s3=s3) as rescue:
        with pytest.raises(Conflict):
            rescue.restore_file("été", dst, expected_sha256=first.sha256)
        with pytest.raises(IntegrityError):
            rescue.restore_file("truncated", dst)
        assert not dst.exists()
        rescue.restore_file("été", dst, expected_sha256=current.sha256)
        with pytest.raises(FileExistsError):
            rescue.restore_file("alias", dst)
        rescue.restore_file("été", tmp_path / "old", version_id=version)
        report = rescue.salvage(root)
    assert dst.read_bytes() == b"b" * 20000
    assert (tmp_path / "old").read_bytes() == b"a" * 10000
    assert (report.recovered, report.distinct_blobs, report.rejected) == (4, 2, 3)
    assert not report.checksum_matches
    assert len(report.report.read_text().splitlines()) == 4
    local = Storage(root, namespace=s._space)
    try:
        assert local.read("alias", offset=1, length=18) == b"b" * 18
        local.versions.restore_version("été", version, current.sha256)
        assert local.read("été") == b"a" * 10000
        assert not local.exists("missing")
    finally:
        local.close()


def test_incremental_repair_and_divergence(factory, cloud, tmp_path):
    s3, client = cloud
    s = factory(s3=s3, cloud_recovery=True)
    s.save("a", b"alpha")
    s.save("b", b"beta")
    client.delete_object(Bucket=s3.bucket, Key=ref(s, "a"))
    client.put_object(Bucket=s3.bucket, Key=ref(s, "b"), Body=b"{")
    page = s.admin.audit_recovery(limit=1)
    assert page.items[0].issues == (Finding.MISSING_REFERENCE,)
    assert page.tree_matches is None and page.next_cursor
    last = s.admin.audit_recovery(limit=1, cursor=page.next_cursor)
    assert last.items[0].issues == (Finding.CORRUPT_REFERENCE,)
    assert not last.tree_matches and not last.next_cursor
    fixed = s.admin.audit_recovery(repair=True)
    assert [i.repaired for i in fixed.items] == [
        (Finding.MISSING_REFERENCE,),
        (Finding.CORRUPT_REFERENCE,),
    ]
    assert fixed.tree_matches
    fresh = Storage(tmp_path / "rebuilt", namespace=s._space, s3=s3, cloud_recovery=True)
    try:
        assert fresh.read("a") == b"alpha" and fresh.read("b") == b"beta"
    finally:
        fresh.close()
    s.save("c", b"gamma")
    with pytest.raises(Conflict):
        s.admin.audit_recovery(cursor=page.next_cursor)
    key = ref(s, "a")
    body = json.loads(client.get_object(Bucket=s3.bucket, Key=key)["Body"].read())
    body["path"] = "unexpected"
    other = json.dumps(body).encode()
    client.put_object(Bucket=s3.bucket, Key=key, Body=other)
    assert s.admin.repair_file("a").issues == (Finding.DIVERGENT,)
    assert client.get_object(Bucket=s3.bucket, Key=key)["Body"].read() == other


@pytest.mark.parametrize("compression", [Compression.NONE, Compression.FAST, Compression.ARCHIVE])
def test_repair_payload_and_index(factory, cloud, tmp_path, compression):
    s3, client = cloud
    s = factory(s3=s3, cloud_recovery=True)
    data = b"original" * 8192
    s.save("film", data, compression=compression)
    key = payload(s, "film")
    src = tmp_path / "src"
    src.write_bytes(b"wrong")
    client.delete_object(Bucket=s3.bucket, Key=key)
    assert s.admin.repair_file("film").issues == (Finding.MISSING_PAYLOAD,)
    with pytest.raises(Conflict):
        s.admin.repair_file("film", source=src)
    src.write_bytes(data)
    assert s.admin.repair_file("film", source=src).repaired == (Finding.MISSING_PAYLOAD,)
    with s._db.locked() as c:
        c.execute(blocks.delete().where(blocks.c.space == s._space))
    assert s.admin.audit_recovery().items[0].issues == (Finding.INDEX,)
    assert s.admin.repair_file("film").repaired == (Finding.INDEX,)
    assert s.read("film", offset=3, length=9) == data[3:12]
    s.lifecycle.hydrate("film")
    client.delete_object(Bucket=s3.bucket, Key=key)
    assert s.admin.audit_recovery(repair=True).items[0].repaired == (Finding.MISSING_PAYLOAD,)
    client.put_object(Bucket=s3.bucket, Key=key, Body=b"another")
    assert s.admin.repair_file("film", source=src).issues == (Finding.CORRUPT_PAYLOAD,)


def test_release_guard(cloud, tmp_path):
    s3, client = cloud
    s = Storage(tmp_path / "sdk", namespace="test", s3=s3, cloud_recovery=True)
    src = tmp_path / "src"
    src.write_bytes(b"original")
    try:
        f = s.save("a", src.read_bytes())

        def release():
            s.lifecycle.release_source("a", src, expected_sha256=f.sha256)

        link = tmp_path / "link"
        link.symlink_to(src)
        with pytest.raises(Invalid):
            s.lifecycle.release_source("a", link, expected_sha256=f.sha256)
        verify = s._objects.verify

        def race(rec):
            verify(rec)
            src.write_bytes(b"modified")

        with patch.object(s._objects, "verify", race), pytest.raises(Conflict):
            release()
        assert src.read_bytes() == b"modified"
        src.write_bytes(b"original")
        client.delete_object(Bucket=s3.bucket, Key=ref(s, "a"))
        with pytest.raises(IntegrityError):
            release()
        assert src.exists()
        s.admin.repair_file("a")
        release()
        assert not src.exists() and s.read("a") == b"original"
    finally:
        s.close()


def test_marker_loss_requires_independent_digest(factory, cloud, tmp_path):
    s3, client = cloud
    s = factory(s3=s3, cloud_recovery=True)
    f = s.save("a", b"saved")
    client.delete_object(Bucket=s3.bucket, Key=f"{s._space}/_mcs/v1/state.jsonl")
    dst = tmp_path / "original"
    with CloudRecovery(namespace=s._space, s3=s3) as recovery:
        with pytest.raises(IntegrityError):
            recovery.restore_file("a", dst)
        recovery.restore_file("a", dst, expected_sha256=f.sha256)
        report = recovery.salvage(tmp_path / "independent")
        assert report.recovered == 1 and not report.checksum_matches
    assert dst.read_bytes() == b"saved"
    with pytest.raises(IntegrityError):
        s.admin.repair_file("a")


def test_recovery_permissions(factory, cloud, tmp_path):
    from mcp_storage import Forbidden, Permission

    s3, _ = cloud
    s = factory(s3=s3, cloud_recovery=True)
    f = s.save("movie", b"data")
    s.close()
    reader = factory(s3=s3, cloud_recovery=True, permissions=[Permission.READ])
    with pytest.raises(Forbidden):
        reader.admin.audit_recovery()
    reader.close()
    auditor = factory(s3=s3, cloud_recovery=True, permissions=[Permission.READ, Permission.MANAGE])
    assert auditor.admin.audit_recovery().tree_matches
    with pytest.raises(Forbidden):
        auditor.admin.audit_recovery(repair=True)
    with pytest.raises(Forbidden):
        auditor.admin.repair_file("movie")
    with pytest.raises(Forbidden):
        auditor.lifecycle.release_source("movie", tmp_path / "unused", expected_sha256=f.sha256)
