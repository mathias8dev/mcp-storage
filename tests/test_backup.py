import json
import os
import shutil
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from types import SimpleNamespace

import pytest

from mcp_storage import (
    Compression,
    Conflict,
    Forbidden,
    Invalid,
    Permission,
    Storage,
    StorageError,
    backup,
    backup_jobs,
)
from mcp_storage.backup import BackupOptions, list_snapshots, restore_snapshot, snapshot
from mcp_storage.backup_jobs import BackupPolicy, BackupState, backup_status, run_backup_if_due
from mcp_storage.catalog import garbage
from mcp_storage.payload import Objects


def test_recovery_guards(tmp_path):
    with pytest.raises(Forbidden):
        snapshot(Storage(tmp_path, namespace="demo", permissions=[Permission.READ]))
    with pytest.raises(Invalid):
        restore_snapshot(Storage(tmp_path, namespace="demo"), "latest")


def test_snapshot_allows_concurrent_writes_and_protects_the_old_representation(
    factory, monkeypatch
):
    source = factory()
    writer = factory()
    before = source.save("example.txt", b"before" * 50_000, compression=Compression.ARCHIVE)
    reading = Event()
    release = Event()
    read_original = backup._read_original

    def wait_then_read(store, record):
        reading.set()
        assert release.wait(5)
        return read_original(store, record)

    def restic(root, *args, timeout=None):
        assert (root / "objects" / before.sha256).read_bytes() == b"before" * 50_000
        assert json.loads((root / "files.jsonl").read_text())["meta"] == "{}"
        return b'{"message_type":"summary","snapshot_id":"aaaaaaaa"}'

    monkeypatch.setattr(backup, "_read_original", wait_then_read)
    monkeypatch.setattr(backup, "_restic", restic)
    with ThreadPoolExecutor(max_workers=2) as pool:
        running = pool.submit(snapshot, source)
        try:
            assert reading.wait(5)
            with pytest.raises(Conflict, match="already running"):
                snapshot(writer)
            rewrite = pool.submit(writer.lifecycle.compress, "example.txt", Compression.FAST)
            assert rewrite.result(3).codec != before.codec
            writer.set_metadata("example.txt", {"edited": "yes"}, before.sha256)
            with writer._db.transaction() as c:
                c.execute(garbage.update().where(garbage.c.space == writer._space).values(after=0))
            assert writer.collect() == 0
        finally:
            release.set()
        assert running.result(5) == "aaaaaaaa"
    assert writer.collect() == 1


def test_backup_cache_reuses_verified_data_and_bounds_staging(factory, tmp_path, monkeypatch):
    source = factory()
    data = b"first"
    record = source.save("file", data)
    work = tmp_path / "scratch"
    stale = work / (".mcs-backup-stage-" + source._space + "-" + "1" * 32 + "-abandoned")
    stale.mkdir(parents=True)
    (stale / "payload").write_bytes(data)
    options = BackupOptions(work, cache_bytes=len(data), max_stage_bytes=len(data))
    cache = work / (".mcs-backup-cache-" + source._space)
    reads = []
    read_original = backup._read_original

    def counted(store, record):
        reads.append(record.info.sha256)
        return read_original(store, record)

    def restic(root, *args, timeout=None):
        staged = root / "objects" / record.sha256
        assert staged.read_bytes() == data
        assert staged.samefile(cache / record.sha256)
        return b'{"message_type":"summary","snapshot_id":"aaaaaaaa"}'

    monkeypatch.setattr(backup, "_read_original", counted)
    monkeypatch.setattr(backup, "_restic", restic)
    monkeypatch.setattr(Objects, "link_raw", lambda *_: False)
    for _ in range(2):
        assert snapshot(source, options=options) == "aaaaaaaa"
    assert not stale.exists()
    assert reads == [record.sha256]
    (cache / record.sha256).write_bytes(b"wrong")
    assert snapshot(source, options=options) == "aaaaaaaa"
    assert reads == [record.sha256, record.sha256]
    source.save("oversize", b"much larger")
    with pytest.raises(StorageError, match="staging limit"):
        snapshot(source, options=options)
    assert reads == [record.sha256, record.sha256]


def test_raw_snapshot_shares_the_verified_local_inode(factory, tmp_path, monkeypatch):
    store = factory()
    item = store.save("file", b"bytes", compression=Compression.NONE)
    original = next((tmp_path / "objects" / store._space).iterdir())

    def restic(root, *args, timeout=None):
        assert (root / "objects" / item.sha256).samefile(original)
        return b'{"message_type":"summary","snapshot_id":"aaaaaaaa"}'

    monkeypatch.setattr(backup, "_restic", restic)
    assert snapshot(store) == "aaaaaaaa"


@pytest.mark.skipif(shutil.which("restic") is None, reason="Restic CLI is optional")
def test_backup_policy_retries_verification_and_keeps_only_the_last_snapshot(
    factory,
    tmp_path,
    monkeypatch,
):
    for name in list(os.environ):
        if name.startswith("RESTIC_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("RESTIC_REPOSITORY", str(tmp_path / "repo"))
    monkeypatch.setenv("RESTIC_PASSWORD", os.urandom(24).hex())
    monkeypatch.setenv("RESTIC_CACHE_DIR", str(tmp_path / "cache"))
    subprocess.run(["restic", "init"], check=True, capture_output=True)

    source = factory()
    first = source.save("hello", b"before")
    options = BackupOptions(work_dir=tmp_path / "scratch", restic_timeout_seconds=45)
    old = snapshot(source, options=options)
    source.save("hello", b"after", replace_sha256=first.sha256)
    policy = BackupPolicy(
        60, keep_last=1, verify_interval_seconds=86400, retry_seconds=1, options=options
    )
    verify = backup_jobs._verify_recovery

    def failed(*args, **kwargs):
        raise StorageError("hidden provider details")

    monkeypatch.setattr(backup_jobs, "_verify_recovery", failed)
    with pytest.raises(StorageError, match="restore_test"):
        run_backup_if_due(source, policy)
    status = backup_status(source)
    assert status.state == BackupState.FAILED and status.error == "StorageError"
    assert status.last_success_at is None and status.pending_snapshot_id
    before_retry = list_snapshots(source)
    assert len(before_retry.entries) == 2
    assert any(item.id.startswith(old) for item in before_retry.entries)

    monkeypatch.setattr(backup_jobs, "_verify_recovery", verify)
    monkeypatch.setattr(backup_jobs, "time", SimpleNamespace(time=lambda: status.retry_at))
    done = run_backup_if_due(source, policy)
    assert done.state == BackupState.SUCCEEDED and done.pending_snapshot_id is None
    assert done.last_snapshot_id == status.pending_snapshot_id == done.last_verified_snapshot_id
    assert len(list_snapshots(source).entries) == 1
    assert run_backup_if_due(source, policy) == done

    assert done.last_success_at is not None
    due = done.last_success_at + policy.interval_seconds + 1
    monkeypatch.setattr(backup_jobs, "time", SimpleNamespace(time=lambda: due))
    next_run = run_backup_if_due(source, policy)
    assert next_run.last_snapshot_id != done.last_snapshot_id
    assert next_run.last_snapshot_id == next_run.last_verified_snapshot_id
    assert len(list_snapshots(source).entries) == 1


@pytest.mark.skipif(shutil.which("restic") is None, reason="Restic CLI is optional")
def test_recover_two_versions_and_retry(tmp_path, monkeypatch, db_url):
    for name in list(os.environ):
        if name.startswith("RESTIC_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("RESTIC_REPOSITORY", str(tmp_path / "repo"))
    monkeypatch.setenv("RESTIC_PASSWORD", os.urandom(24).hex())
    monkeypatch.setenv("RESTIC_CACHE_DIR", str(tmp_path / "cache"))
    subprocess.run(["restic", "init"], check=True, capture_output=True)
    src = Storage(tmp_path / "live", namespace="app", database_url=db_url)
    first = src.save("dir/file", b"old" * 5000)
    src.copy("dir/file", "history")
    src.archive("history")
    src.directories.create("dir/empty")
    src.set_metadata("dir/file", {"lang": "fr"}, first.sha256)
    dead = src.save("deleted", b"trash")
    trash = src.versions.trash("deleted", dead.sha256)
    a = snapshot(src)
    src.save("dir/file", b"new", replace_sha256=first.sha256)
    b = snapshot(src)
    assert a != b
    page = list_snapshots(src, limit=1)
    assert page.next_cursor
    second = list_snapshots(src, cursor=page.next_cursor)
    assert len(second.entries) == 1
    assert all(any(e.id.startswith(sid) for e in page.entries + second.entries) for sid in (a, b))
    with pytest.raises(Conflict):
        restore_snapshot(Storage(tmp_path / "target", namespace="other"), a)
    with pytest.raises(Conflict):
        restore_snapshot(src, a)
    assert src.read("dir/file") == b"new"
    for sid, data in ((a, b"old" * 5000), (b, b"new")):
        dest = Storage(tmp_path / sid, namespace="app")
        assert restore_snapshot(dest, sid) == 2
        assert dest.read("dir/file") == data
        assert dest.stat("dir/file").metadata == {"lang": "fr"}
        assert dest.versions.list_trash().entries[0].id == trash["trash_id"]
        assert bool(dest.versions.list_versions("dir/file").entries) == (sid == b)
        assert "dir/empty/" in dest.directories.tree().paths
        assert dest.stat("history").archived and dest.read("history") == b"old" * 5000
        assert restore_snapshot(dest, sid) == 2


def test_v1_snapshot_and_atomic_recovery(tmp_path, monkeypatch):
    import hashlib
    import json

    from mcp_storage import backup
    from mcp_storage.model import QuotaExceeded

    ident = "a" * 64

    def restic(root, *args):
        if args[0] == "snapshots":
            return json.dumps(
                [dict(id=ident, tags=["mcp-storage-app"], time="2026-01-01")]
            ).encode()
        target = Path(args[-1])
        (target / "format.json").write_text(json.dumps({"format": 1, "namespace": "app"}))
        (target / "objects").mkdir()
        with (target / "files.jsonl").open("w") as manifest:
            for name in ("abc", "def"):
                data = name.encode()
                digest = hashlib.sha256(data).hexdigest()
                (target / "objects" / digest).write_bytes(data)
                print(json.dumps([name, digest, "raw", False]), file=manifest)
        return b""

    monkeypatch.setattr(backup, "_restic", restic)
    s = Storage(tmp_path, namespace="app", quota_bytes=3)
    with pytest.raises(QuotaExceeded):
        restore_snapshot(s, ident)
    assert not s.list_files().files and s.admin.quota().used_bytes == 0
    s.admin.set_quota(6)
    assert restore_snapshot(s, ident) == 2
    assert s.read("abc") == b"abc"
    assert restore_snapshot(s, ident) == 2
    s.rename("abc", "changed")
    with pytest.raises(Conflict):
        restore_snapshot(s, ident)
    assert not s.exists("abc")
