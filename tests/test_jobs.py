from threading import Event

import pytest

from mcp_storage import (
    Compression,
    Conflict,
    EncryptionPolicy,
    Forbidden,
    Interrupted,
    JobState,
    LocalKeyProvider,
    Permission,
    TransferEnvironment,
    controlled,
    multipart,
    payload,
    staging,
)
from mcp_storage.adaptive import MIB


def test_resume_multipart_across_reopen(factory, cloud, monkeypatch, tmp_path):
    s3, client = cloud
    store = factory(s3=s3, cloud_recovery=True)
    data = b"clip" * (3 * MIB)
    source = tmp_path / "original"
    source.write_bytes(data)
    task = store.jobs.enqueue_upload("a/movie", source, compression=Compression.NONE)
    original = multipart._send
    sent = []

    def interrupt(client, **options):
        sent.append((options["UploadId"], options["PartNumber"]))
        if len(sent) == 2:
            raise OSError("private sensitive failure")
        return original(client, **options)

    monkeypatch.setattr(multipart, "_send", interrupt)
    (waiting,) = store.jobs.run_pending()
    assert waiting.state == JobState.WAITING and waiting.error == "OSError"
    assert 0 < waiting.confirmed < len(data)
    assert not store.exists("a/movie")
    store.close()
    again = factory(s3=s3, cloud_recovery=True)
    assert again.jobs.status(task.id) == waiting
    assert again.jobs.retry(task.id).state == JobState.QUEUED
    (done,) = again.jobs.run_pending()
    assert done.state == JobState.DONE and done.confirmed == len(data)
    assert [n for _, n in sent][:3] == [1, 2, 2]
    assert len({key for key, _ in sent}) == 1
    assert not client.list_multipart_uploads(Bucket=s3.bucket).get("Uploads")
    assert b"".join(again.iter_bytes("a/movie")) == data
    assert again.admin.transfer_diagnostics().reused_bytes == waiting.confirmed
    assert source.read_bytes() == data


@pytest.mark.parametrize("damage", [False, True])
@pytest.mark.parametrize("encrypted", [False, True], ids=["clear", "encrypted"])
def test_resume_download_only_verified_prefix(
    factory, cloud, tmp_path, monkeypatch, damage, encrypted
):
    s3, _ = cloud
    encryption = (
        EncryptionPolicy(LocalKeyProvider({"test-version": b"k" * 32}), "test-version")
        if encrypted
        else None
    )
    store = factory(s3=s3, encryption=encryption)
    data = b"frame!" * (2 * MIB)
    store.save("file", data, compression=Compression.FAST)
    target = tmp_path / "output"
    cancel = Event()
    offsets = []
    read = payload.Objects.part

    def track(self, rec, start, *args, **kwargs):
        offsets.append(start)
        return read(self, rec, start, *args, **kwargs)

    monkeypatch.setattr(payload.Objects, "part", track)
    progress = []

    def stop_after_receipt(size):
        progress.append(size)
        if size:
            cancel.set()

    with pytest.raises(Interrupted), controlled(cancel=cancel, progress=stop_after_receipt):
        store.download("file", target)
    assert not target.exists() and offsets == [0]
    store.close()
    if damage:
        with next(tmp_path.glob(".mcs-download-*/payload")).open("r+b") as f:
            f.write(b"BAD")
    again = factory(s3=s3, encryption=encryption)
    again.download("file", target)
    assert offsets[1] == (0 if damage else progress[-1])
    assert target.read_bytes() == data and not list(tmp_path.glob(".mcs-download-*"))
    assert again.admin.transfer_diagnostics().reused_bytes == offsets[1]


def test_queue_claim_recovery_and_retry(factory, tmp_path):
    store = factory()
    original = tmp_path / "source"
    original.write_bytes(b"one")
    upload = store.jobs.enqueue_upload("file", original)
    with pytest.raises(Conflict):
        store.jobs.enqueue_upload("file", original)
    assert store.jobs.cancel(upload.id).state == JobState.CANCELLED
    assert not store.jobs.run_pending()
    store.jobs.retry(upload.id)
    assert store.jobs._claim(upload.id, "other")
    assert not store.jobs.run_pending()
    with store.jobs._db() as db:
        db.execute("UPDATE jobs SET expires=0")
    (done,) = store.jobs.run_pending()
    assert done.state == JobState.DONE and done.attempts == 2
    target = tmp_path / "copy"
    download = store.jobs.enqueue_download("file", target)
    store.close()
    again = factory()
    assert len(again.jobs.list_jobs(limit=1)) == 1
    assert again.jobs.run_pending()[0].state == JobState.DONE
    assert target.read_bytes() == b"one"
    with again.jobs._db() as db:
        db.execute("UPDATE jobs SET state='running',expires=0 WHERE id=?", (download.id,))
    assert again.jobs.run_pending()[0].state == JobState.DONE
    with pytest.raises(Forbidden):
        factory(permissions=[Permission.READ]).jobs.status(upload.id)


def test_jobs_refuse_changed_input_and_destination(factory, tmp_path):
    store = factory()
    source = tmp_path / "in"
    source.write_bytes(b"one")
    store.jobs.enqueue_upload("a", source)
    source.write_bytes(b"new")
    store.save("b", b"old")
    dest = tmp_path / "dest"
    store.jobs.enqueue_download("b", dest)
    dest.write_bytes(b"existing")
    store.jobs.enqueue_download("b", tmp_path / "other")
    store.save("b", b"new", replace_sha256=store.stat("b").sha256)
    result = store.jobs.run_pending()
    assert len(result) == 3 and all(
        j.state == JobState.FAILED and j.error == "Conflict" for j in result
    )
    assert not store.exists("a") and dest.read_bytes() == b"existing"
    assert not (tmp_path / "other").exists()


def test_no_staging_of_regular_file_and_reject_mutation(factory, tmp_path, monkeypatch):
    s = factory()
    source = tmp_path / "regular"
    source.write_bytes(b"data")

    def no_stage(*args, **kwargs):
        pytest.fail("unnecessary temporary copy")

    monkeypatch.setattr(staging.tempfile, "TemporaryFile", no_stage)
    with source.open("rb") as f:
        s.save("a", f, compression=Compression.NONE)
        assert f.tell() == 4
    old = payload.Objects.upload

    def mutate(*args):
        old(*args)
        source.write_bytes(b"changed")

    monkeypatch.setattr(payload.Objects, "upload", mutate)
    source.write_bytes(b"second")
    with source.open("rb") as f, pytest.raises(Conflict):
        s.save("b", f, compression=Compression.NONE)
    assert not s.exists("b") and s.read("a") == b"data"


def test_offline_job_deferred_without_publishing(factory, cloud, tmp_path):
    source = tmp_path / "src"
    source.write_bytes(b"test")
    store = factory(s3=cloud[0], transfer_environment=lambda: TransferEnvironment(online=False))
    store.jobs.enqueue_upload("offline", source)
    (task,) = store.jobs.run_pending()
    assert task.state == JobState.WAITING and task.retry_at and not store.exists("offline")


def test_process_exit_after_first_part(cloud, tmp_path, monkeypatch):
    import subprocess
    import sys

    from mcp_storage import Storage
    from mcp_storage.schema import multipart as sessions

    s3, _ = cloud
    source = tmp_path / "original"
    source.write_bytes(b"0123456789" * MIB)
    child = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import os,sys
from pathlib import Path
from mcp_storage import S3,Storage,Compression,multipart
root=Path(sys.argv[1])
s=Storage(root,namespace="crash",s3=S3(sys.argv[2],"us-east-1",sys.argv[3],"test","test"),cloud_recovery=True)
send=multipart._send
def crash(client,**kwargs):
    if kwargs["PartNumber"]==2:
        os._exit(37)
    return send(client,**kwargs)
multipart._send=crash
s.jobs.enqueue_upload("file",root/"original",compression=Compression.NONE)
s.jobs.run_pending()
""",
            str(tmp_path),
            s3.bucket,
            s3.endpoint,
        ],
        timeout=45,
    )
    assert child.returncode == 37
    store = Storage(tmp_path, namespace="crash", s3=s3, cloud_recovery=True)
    try:
        (job,) = store.jobs.list_jobs()
        assert job.state == JobState.RUNNING and job.confirmed > 0
        assert store.jobs.run_pending() == []
        with store.jobs._db() as db:
            db.execute("UPDATE jobs SET expires=0")
        with store._db.locked() as c:
            c.execute(sessions.update().values(expires=0))
        sent = []
        send = multipart._send

        def track(client, **kw):
            sent.append(kw["PartNumber"])
            return send(client, **kw)

        monkeypatch.setattr(multipart, "_send", track)
        (finished,) = store.jobs.run_pending()
        assert finished.state == JobState.DONE and finished.attempts == 2
        assert sent and 1 not in sent
    finally:
        store.close()
    cold = Storage(tmp_path / "after", namespace="crash", s3=s3, cloud_recovery=True)
    try:
        assert b"".join(cold.iter_bytes("file")) == source.read_bytes()
    finally:
        cold.close()


def test_job_reconciles_pending_publication_without_reupload(factory, cloud, tmp_path, monkeypatch):
    from mcp_storage.cloud_tree import CloudTree

    source = tmp_path / "private-name"
    source.write_bytes(b"the data")
    store = factory(s3=cloud[0], cloud_recovery=True)
    job = store.jobs.enqueue_upload("private-path", source)

    def unavailable(*a):
        raise OSError("down")

    with monkeypatch.context() as m:
        m.setattr(CloudTree, "publish", unavailable)
        assert store.jobs.run_pending()[0].state == JobState.WAITING
    source.unlink()
    store.close()
    later = factory(s3=cloud[0], cloud_recovery=True)
    later.jobs.retry(job.id)
    monkeypatch.setattr(payload.Objects, "upload", unavailable)
    assert later.jobs.run_pending()[0].state == JobState.DONE
    assert later.read("private-path") == b"the data"


def test_anonymous_diagnostics(factory, cloud, tmp_path, caplog):
    import logging

    store = factory(s3=cloud[0])
    source = tmp_path / "private-source"
    source.write_bytes(b"private-data")
    task = store.jobs.enqueue_upload("private-target", source)
    with caplog.at_level(logging.DEBUG, logger="mcp_storage"):
        assert store.jobs.run_pending()[0].state == JobState.DONE
    trace = [r.getMessage() for r in caplog.records if r.name.startswith("mcp_storage")]
    job = next(line for line in trace if task.id in line)
    assert any("request=" in line and line.split()[0] == job.split()[0] for line in trace)
    assert all("private-" not in line and cloud[0].bucket not in line for line in trace)


def test_cleanup_aborts_abandoned_upload(factory, cloud, monkeypatch):
    from mcp_storage.catalog import garbage

    s3, client = cloud
    store = factory(s3=s3)

    def interrupted(*args, **kwargs):
        raise OSError("interrupted")

    monkeypatch.setattr(multipart, "_send", interrupted)
    with pytest.raises(OSError):
        store.save("unfinished", b"data" * (3 * MIB), compression=Compression.NONE)
    assert client.list_multipart_uploads(Bucket=s3.bucket).get("Uploads")
    assert store.collect() == 0
    with store._db.locked() as c:
        c.execute(garbage.update().where(garbage.c.space == store._space).values(after=0))
    assert store.collect() == 1
    assert not client.list_multipart_uploads(Bucket=s3.bucket).get("Uploads")
    assert not store.exists("unfinished")


def test_versioned_range_upload_resumes_without_a_local_staging_file(
    factory, cloud, monkeypatch, tmp_path
):
    """Use the native multipart queue with an opaque non-filesystem source."""
    import hashlib
    from contextlib import contextmanager
    from io import BytesIO

    from mcp_storage import RangeFingerprint, RangeSource, UploadPolicy

    s3, _ = cloud
    store = factory(s3=s3, cloud_recovery=True)
    data = b"range-source" * (3 * MIB)
    original = store.save("movie", b"prior revision", compression=Compression.NONE)

    class Access:
        def fingerprint(self, block_size):
            return RangeFingerprint(
                hashlib.sha256(data).hexdigest(),
                tuple(
                    hashlib.sha256(data[i : i + block_size]).hexdigest()
                    for i in range(0, len(data), block_size)
                ),
            )

        @contextmanager
        def open(self, offset, length):
            with BytesIO(data[offset : offset + length]) as stream:
                yield stream

        def verify(self):
            pass

    ref = RangeSource("runner", "render.mov", "revision-a", len(data))
    store.jobs.register_range_source("runner", lambda source: Access())
    request_id = "a" * 32
    job = store.jobs.enqueue_upload(
        "movie", ref, policy=UploadPolicy.VERSIONED, request_id=request_id
    )
    assert (
        store.jobs.enqueue_upload(
            "movie", ref, policy=UploadPolicy.VERSIONED, request_id=request_id
        )
        == job
    )
    with pytest.raises(Conflict, match="identifier"):
        store.jobs.enqueue_upload("movie", ref, request_id=request_id)
    send = multipart._send
    attempted = []

    def interrupted(client, **options):
        attempted.append((options["UploadId"], options["PartNumber"]))
        if len(attempted) == 2:
            raise OSError("transient test interruption")
        return send(client, **options)

    def never_stage(*args, **kwargs):
        pytest.fail("A range upload must not prepare a full local copy")

    monkeypatch.setattr(multipart, "_send", interrupted)
    monkeypatch.setattr("mcp_storage.storage.working_copy", never_stage)
    (waiting,) = store.jobs.run_pending()
    assert waiting.state == JobState.WAITING and waiting.confirmed
    assert store.stat("movie") == original
    store.close()
    reopened = factory(s3=s3, cloud_recovery=True)
    reopened.jobs.register_range_source("runner", lambda source: Access())
    reopened.jobs.retry(job.id)
    (done,) = reopened.jobs.run_pending()
    assert done.state == JobState.DONE and done.sha256 == hashlib.sha256(data).hexdigest()
    assert len({upload for upload, _ in attempted}) == 1
    assert [number for _, number in attempted].count(attempted[0][1]) == 1
    assert reopened.versions.list_versions("movie").entries[0].file.sha256 == original.sha256
    reopened.close()
    cold = factory(root=tmp_path / "cold", s3=s3, cloud_recovery=True)
    assert b"".join(cold.iter_bytes("movie")) == data


def test_additive_queue_migration_keeps_pending_local_jobs(factory, db_url, tmp_path):
    options = {"shared_job_group": "migration-test"} if db_url else {}
    first = factory(**options)
    original = tmp_path / "existing-job"
    original.write_bytes(b"already queued")
    task = first.jobs.enqueue_upload("legacy", original)
    with first.jobs._db() as db:
        db.execute("ALTER TABLE jobs DROP COLUMN provider")
    first.close()

    reopened = factory(**options)
    assert reopened.jobs.status(task.id).state == JobState.QUEUED
    (done,) = reopened.jobs.run_pending()
    assert done.id == task.id and done.state == JobState.DONE
    assert reopened.read("legacy") == original.read_bytes()


@pytest.mark.parametrize("changed", ["source", "destination"])
def test_range_publication_preserves_previous_revision_on_conflict(factory, changed):
    import hashlib
    from contextlib import contextmanager
    from io import BytesIO

    from mcp_storage import RangeFingerprint, RangeSource, UploadPolicy

    storage = factory()
    storage.save("video", b"before")
    payload = b"new revision"

    class Access:
        opened = False

        def fingerprint(self, block_size):
            digest = hashlib.sha256(payload).hexdigest()
            return RangeFingerprint(digest, (digest,))

        @contextmanager
        def open(self, offset, length):
            self.opened = True
            if changed == "destination":
                current = storage.stat("video")
                storage.save("video", b"concurrent", replace_sha256=current.sha256)
            with BytesIO(payload[offset : offset + length]) as stream:
                yield stream

        def verify(self):
            if changed == "source" and self.opened:
                raise Conflict("Source revision changed")

    access = Access()
    storage.jobs.register_range_source("runner", lambda source: access)
    storage.jobs.enqueue_upload(
        "video",
        RangeSource("runner", "render.mov", "revision-a", len(payload)),
        policy=UploadPolicy.LATEST_ONLY,
    )
    (result,) = storage.jobs.run_pending()
    assert result.state == JobState.FAILED and result.error == "Conflict"
    assert storage.read("video") == (b"before" if changed == "source" else b"concurrent")
    history = storage.versions.list_versions("video").entries
    assert len(history) == int(changed == "destination")
