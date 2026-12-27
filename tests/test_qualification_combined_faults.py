"""Combine storage, provider, process and state changes in the same transfer."""

import hashlib
from pathlib import Path
from types import SimpleNamespace

import httpx
import opendal
import pytest

from mcp_storage import (
    Compression,
    Conflict,
    IntegrityError,
    JobState,
    Missing,
    QuotaExceeded,
    TransferEnvironment,
    controlled,
    staging,
)
from mcp_storage.adaptive import MIB, Deferred
from mcp_storage.transfers import State


@pytest.mark.parametrize("damage", ["none", "payload", "receipt"])
@pytest.mark.parametrize("compression", [Compression.NONE, Compression.FAST])
def test_restore_after_disk_pressure_offline_restart_and_optional_damage(
    factory, cloud, monkeypatch, tmp_path, compression, damage
):
    provider, _ = cloud
    root = tmp_path / "host"
    store = factory(root=root, s3=provider, cloud_recovery=True)
    data = b"first-frame" * MIB + b"last-frame" * (MIB // 4)
    store.save("video", data, compression=compression)
    destination = tmp_path / "restored"
    original_statvfs = staging.os.statvfs
    disk_full = False
    written = 0

    def exhaust_disk(offset):
        nonlocal disk_full, written
        if offset:
            written = offset
            disk_full = True

    def available(path):
        if disk_full and Path(path) == tmp_path:
            return SimpleNamespace(f_bavail=0, f_frsize=MIB)
        return original_statvfs(path)

    with monkeypatch.context() as injection:
        injection.setattr(staging.os, "statvfs", available)
        with controlled(progress=exhaust_disk), pytest.raises(Deferred):
            store.download("video", destination)
    assert 0 < written < len(data)
    assert not destination.exists()
    store.close()

    offline = factory(
        root=root,
        s3=provider,
        cloud_recovery=True,
        transfer_environment=lambda: TransferEnvironment(online=False),
    )
    job = offline.jobs.enqueue_download("video", destination)
    (deferred,) = offline.jobs.run_pending()
    assert deferred.state == JobState.WAITING and deferred.failures == 0
    assert deferred.confirmed == written and not destination.exists()
    offline.close()

    (stage,) = tmp_path.glob(".mcs-download-*")
    if damage != "none":
        with (stage / ("payload" if damage == "payload" else "receipts")).open("r+b") as partial:
            partial.write(b"\xff" * 8)

    online = factory(root=root, s3=provider, cloud_recovery=True)
    online.jobs.retry(job.id)
    (finished,) = online.jobs.run_pending()
    assert finished.state == JobState.DONE
    assert finished.confirmed == len(data)
    with destination.open("rb") as restored:
        assert (
            hashlib.file_digest(restored, "sha256").hexdigest() == hashlib.sha256(data).hexdigest()
        )
    assert online.admin.transfer_diagnostics().reused_bytes == (written if damage == "none" else 0)
    assert not stage.exists()


def test_restore_never_publishes_a_different_revision_after_pressure_and_restart(
    factory, cloud, monkeypatch, tmp_path
):
    provider, _ = cloud
    root = tmp_path / "host"
    store = factory(root=root, s3=provider, cloud_recovery=True)
    initial = store.save("video", b"before")
    destination = tmp_path / "restore"
    job = store.jobs.enqueue_download("video", destination)
    with monkeypatch.context() as injection:
        original = staging.os.statvfs
        injection.setattr(
            staging.os,
            "statvfs",
            lambda p: (
                SimpleNamespace(f_bavail=0, f_frsize=MIB) if Path(p) == tmp_path else original(p)
            ),
        )
        (waiting,) = store.jobs.run_pending()
    assert waiting.state == JobState.WAITING and not destination.exists()
    store.close()
    restarted = factory(root=root, s3=provider, cloud_recovery=True)
    restarted.save("video", b"replacement", replace_sha256=initial.sha256)
    restarted.jobs.retry(job.id)
    (failed,) = restarted.jobs.run_pending()
    assert failed.state == JobState.FAILED and failed.error == "Conflict"
    assert not destination.exists()
    restarted.download("video", destination)
    assert destination.read_bytes() == b"replacement"


@pytest.mark.parametrize("direct", [False, True], ids=["inline", "signed-put"])
def test_failed_digest_competing_completion_and_reservation_release(factory, cloud, direct):
    provider, _ = cloud
    body = b"verified object"
    rejected = b"x" * len(body)
    assert len(body) == len(rejected)
    store = factory(s3=provider, cloud_recovery=True, quota_bytes=2 * len(body))
    uploads = store.transfers
    digest = hashlib.sha256(body).hexdigest()
    bad = uploads.prepare("file", len(body), digest, direct=direct)
    good = uploads.prepare("file", len(body), digest, direct=direct)
    assert store.admin.quota().reserved_bytes == 2 * len(body)

    def send(upload, data):
        if direct:
            signed = uploads.sign_part(upload.id, 0)
            assert httpx.put(signed.url, content=data, timeout=10).is_success
        else:
            uploads.put(upload.id, 0, data)

    send(bad, rejected)
    with pytest.raises(IntegrityError):
        uploads.complete(bad.id)
    assert not store.exists("file")
    assert uploads.status(bad.id).upload.state == State.OPEN
    with pytest.raises(QuotaExceeded):
        store.save("new", b"x")
    send(good, body)
    saved = uploads.complete(good.id)
    assert saved.sha256 == digest and uploads.complete(good.id) == saved
    assert store.read("file") == body
    with pytest.raises(Conflict):
        uploads.complete(bad.id)
    assert store.admin.quota().reserved_bytes == len(body)
    uploads.abort(bad.id)
    assert uploads.status(bad.id).upload.state == State.ABORTED
    with pytest.raises(Conflict):
        uploads.complete(bad.id)
    assert store.admin.quota().reserved_bytes == 0
    assert store.admin.quota().used_bytes == len(body)


def test_late_signed_put_after_abort_is_never_visible_and_is_collected(factory, cloud, monkeypatch):
    provider, client = cloud
    store = factory(s3=provider, cloud_recovery=True, quota_bytes=1)
    body = b"x"
    job = store.transfers.prepare("discarded", 1, hashlib.sha256(body).hexdigest(), direct=True)
    signed = store.transfers.sign_part(job.id, 0)
    store.transfers.abort(job.id)
    assert httpx.put(signed.url, content=body, timeout=10).is_success
    assert store.admin.quota().reserved_bytes == 0
    with pytest.raises(Conflict):
        store.transfers.complete(job.id)
    store.save("replacement", b"y")
    assert not store.exists("discarded")
    address = f"{store._space}/{job.key(0)}"
    assert client.head_object(Bucket=provider.bucket, Key=address)["ContentLength"] == 1

    monkeypatch.setattr("time.time", lambda: signed.expires + 120)
    assert store.admin.cleanup()["objects"] >= 1
    keys = client.list_objects_v2(Bucket=provider.bucket)["Contents"]
    assert address not in {record["Key"] for record in keys}
    assert store.read("replacement") == b"y"


def test_corrupt_read_cache_then_provider_loss_does_not_yield_unverified_bytes(factory, cloud):
    provider, client = cloud
    store = factory(s3=provider, cloud_recovery=True, cache_bytes=MIB)
    original = b"payload" * 30
    store.save("video", original)
    assert b"".join(store.iter_bytes("video")) == original
    cache = store._cache
    assert cache is not None
    with cache._connection() as db:
        db.execute("UPDATE cache SET data=zeroblob(length(data))")
    key = f"{store._space}/{store._record('video').key}"
    client.delete_object(Bucket=provider.bucket, Key=key)
    iterator = store.iter_bytes("video")
    with pytest.raises((opendal.exceptions.NotFound, IntegrityError)):
        next(iterator)
    assert cache.used() == 0


def test_transfer_state_and_parts_do_not_cross_namespaces(factory, cloud):
    provider, _ = cloud
    owner = factory(s3=provider, cloud_recovery=True)
    foreign = factory("foreign-namespace", s3=provider, cloud_recovery=True)
    upload = owner.transfers.prepare("video", 1, hashlib.sha256(b"a").hexdigest())
    for action in (
        lambda: foreign.transfers.status(upload.id),
        lambda: foreign.transfers.put(upload.id, 0, b"a"),
        lambda: foreign.transfers.complete(upload.id),
        lambda: foreign.transfers.abort(upload.id),
    ):
        with pytest.raises(Missing):
            action()
    owner.transfers.put(upload.id, 0, b"a")
    assert owner.transfers.complete(upload.id).size == 1
