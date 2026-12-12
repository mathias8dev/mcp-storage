import os
import shutil
import subprocess

import pytest

from mcp_storage import Conflict, Forbidden, Invalid, Permission, Storage
from mcp_storage.backup import list_snapshots, restore_snapshot, snapshot


def test_recovery_guards(tmp_path):
    with pytest.raises(Forbidden):
        snapshot(Storage(tmp_path, namespace="demo", permissions=[Permission.READ]))
    with pytest.raises(Invalid):
        restore_snapshot(Storage(tmp_path, namespace="demo"), "latest")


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
    from pathlib import Path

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
