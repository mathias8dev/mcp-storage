"""Run explicitly with trusted historical release wheels in dist/."""

import subprocess
import sys
from pathlib import Path

import pytest
from upgrade_from_wheel import OLD, SETUP

REPO = Path(__file__).resolve().parents[1]
RELEASES = ("0.1.0", "0.2.0", "0.3.0", "0.4.0", "0.6.0", "0.7.0", "0.8.0")
LOCAL = """
from contextlib import closing
from pathlib import Path
import sys
sys.path.insert(0,sys.argv[2])
from mcp_storage import Storage
index=int(sys.argv[3])
with closing(Storage(Path(sys.argv[1])/"host",namespace="chain")) as s:
    for old in range(index):
        assert s.read(f"folder/file-{old}")==f"v{old}".encode()
    s.save(f"folder/file-{index}",f"v{index}".encode())
    if index:
        previous=s.stat("latest")
        assert s.read("latest")==f"v{index-1}".encode()
        s.save("latest",f"v{index}".encode(),replace_sha256=previous.sha256)
    else:
        s.save("latest",b"v0")
    assert s.read("latest")==f"v{index}".encode()
"""
MIDDLE = """
wid=(base/"watch").read_text()
with store("host") as s:
    assert s.read("movies/clip")==b"one"
    assert s.admin.quota().limit_bytes==30
    (folder/"clip").write_bytes(b"second")
    s.backups.scan(wid,force=True)
    assert s.backups.run_pending()[0].state=="done"
"""
COLD = """
wid=(base/"watch").read_text()
with store("host") as s:
    assert s.read("movies/clip")==b"second"
    assert s.backups.status(wid).policy=="versioned"
    (folder/"clip").write_bytes(b"third")
    s.backups.scan(wid,force=True)
    assert s.backups.run_pending()[0].state=="done"
(base/"host").rename(base/"inaccessible-host")
folder.rename(base/"inaccessible-source")
with store("cold") as s:
    assert s.admin.quota().limit_bytes==30
    assert s.read("movies/clip")==b"third"
    assert len(s.versions.list_versions("movies/clip").entries)==2
    assert s.admin.audit_recovery().tree_matches
    assert not s.backups.list_watches()
"""


def run(root, release, program, step):
    path = REPO / "dist" / f"mcp_storage-{release}-py3-none-any.whl" if release else REPO / "src"
    if not path.exists():
        pytest.fail(f"Missing test input {path.name}")
    print("opening with", path.name, flush=True)
    result = subprocess.run(
        [sys.executable, "-BI", "-c", program, root, path, str(step)],
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert result.returncode == 0, (path.name, result.stderr)


@pytest.mark.parametrize("start", RELEASES)
def test_successive_local_catalog_upgrades(tmp_path, start):
    for step, version in enumerate((*RELEASES[RELEASES.index(start) :], None)):
        run(tmp_path, version, LOCAL, step)


def test_successive_cloud_upgrades_and_loss_of_both_local_roots(tmp_path):
    for step, (version, program) in enumerate((("0.7.0", OLD), ("0.8.0", MIDDLE), (None, COLD))):
        run(tmp_path, version, SETUP + program, step)
