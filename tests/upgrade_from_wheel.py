"""Run with the pathname of a trusted 0.7 or 0.8 wheel. Only uses disposable local providers."""

import subprocess
import sys
import tempfile
from pathlib import Path

# Separate interpreters exercise each release's real schemas and serialization.
SETUP = """
from contextlib import closing
from pathlib import Path
import sys, opendal
base=Path(sys.argv[1])
sys.path.insert(0,sys.argv[2])
from mcp_storage import Storage,S3
original=opendal.Operator
def local(scheme,**opts):
    if scheme!="s3":
        return original(scheme,**opts)
    path=base/"bucket"/opts["root"].lstrip("/")
    path.mkdir(exist_ok=True,parents=True)
    return original("fs",root=str(path))
opendal.Operator=local
cloud=S3("archive","us-east-1","https://s3.example.test","test","test",prefix="root")
def store(name):
    return closing(Storage(base/name,namespace="example",s3=cloud,cloud_recovery=True))
folder=base/"outputs"
"""
OLD = """
folder.mkdir()
(folder/"clip").write_bytes(b"one")
with store("host") as s:
    s.admin.set_quota(30)
    wid=s.backups.watch(folder,"movies",versioning=True)
    (base/"watch").write_text(wid)
    assert s.backups.run_pending()[0].state=="done"
"""
NEW = """
wid=(base/"watch").read_text()
with store("host") as s:
    assert s.admin.quota().limit_bytes==30
    assert s.backups.status(wid).policy=="versioned"
    (folder/"clip").write_bytes(b"two")
    s.backups.scan(wid,force=True)
    assert s.backups.run_pending()[0].state=="done"
with store("cold") as s:
    assert s.admin.quota().limit_bytes==30
    assert s.read("movies/clip")==b"two"
    assert len(s.versions.list_versions("movies/clip").entries)==1
    assert s.admin.audit_recovery().tree_matches
    assert not s.backups.list_watches()  # a physical host path is never mirrored
"""


def main():
    wheel = Path(sys.argv[1]).resolve(strict=True)
    repo = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(dir=repo, prefix=".upgrade-") as root:
        for path, stage in ((wheel, OLD), (repo / "src", NEW)):
            subprocess.run(
                [sys.executable, "-BI", "-c", SETUP + stage, root, path], check=True, timeout=90
            )
    print(f"Upgrade and cold recovery passed for {wheel.name}")


if __name__ == "__main__":
    main()
