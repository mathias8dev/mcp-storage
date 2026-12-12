import os
import shutil
import subprocess

import pytest

from mcp_storage import Conflict, Forbidden, Invalid, Permission, Storage
from mcp_storage.backup import restore_snapshot, snapshot


def test_recovery_guards(tmp_path):
    with pytest.raises(Forbidden):
        snapshot(Storage(tmp_path, namespace="demo", permissions=[Permission.READ]))
    with pytest.raises(Invalid):
        restore_snapshot(Storage(tmp_path, namespace="demo"), "latest")


@pytest.mark.skipif(shutil.which("restic") is None, reason="Restic CLI is optional")
def test_recover_two_versions_and_retry(tmp_path, monkeypatch):
    for name in list(os.environ):
        if name.startswith("RESTIC_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("RESTIC_REPOSITORY", str(tmp_path / "repo"))
    monkeypatch.setenv("RESTIC_PASSWORD", os.urandom(24).hex())
    monkeypatch.setenv("RESTIC_CACHE_DIR", str(tmp_path / "cache"))
    subprocess.run(["restic", "init"], check=True, capture_output=True)
    src = Storage(tmp_path / "live", namespace="app")
    first = src.save("dir/file", b"old" * 5000)
    src.copy("dir/file", "history")
    src.archive("history")
    a = snapshot(src)
    src.save("dir/file", b"new", replace_sha256=first.sha256)
    b = snapshot(src)
    assert a != b
    with pytest.raises(Conflict):
        restore_snapshot(Storage(tmp_path / "target", namespace="other"), a)
    with pytest.raises(Conflict):
        restore_snapshot(src, a)
    assert src.read("dir/file") == b"new"
    for sid, data in ((a, b"old" * 5000), (b, b"new")):
        dest = Storage(tmp_path / sid, namespace="app")
        assert restore_snapshot(dest, sid) == 2
        assert dest.read("dir/file") == data
        assert dest.stat("history").archived and dest.read("history") == b"old" * 5000
        assert restore_snapshot(dest, sid) == 2
