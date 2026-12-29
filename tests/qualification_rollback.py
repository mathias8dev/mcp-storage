"""Run with python tests/qualification_rollback.py path/to/trusted-wheel.whl."""

import subprocess
import sys
import tempfile
from pathlib import Path

from upgrade_from_wheel import SETUP

CREATE = """
folder.mkdir()
(folder/"movie").write_bytes(b"first")
with store("host") as s:
    s.backups.register_directory("out",folder)
    s.backups.watch_folder("","archive")
    assert s.backups.run_pending()[0].state == "done"
    assert s.admin.audit_recovery().tree_matches
"""
EDIT = """
with store("host") as s:
    assert s.read("archive/movie") == b"first"
    s.set_metadata("archive/movie", {"title":"updated"}, s.stat("archive/movie").sha256)
    assert s.admin.verify("archive/movie")["status"] == "verified"
"""
CHECK = """
for name in ("fresh", "host"):
    with store(name) as s:
        assert s.read("archive/movie") == b"first"
        assert s.stat("archive/movie").metadata == {"title":"updated"}
        assert s.admin.audit_recovery().tree_matches
        assert s.admin.verify("archive/movie")["status"] == "verified"
        print(name, "catalog and payload verified", flush=True)
"""


def main():
    wheel = Path(sys.argv[1]).resolve(strict=True)
    src = Path(__file__).resolve().parents[1] / "src"
    with tempfile.TemporaryDirectory(dir=src.parent, prefix=".rollback-") as root:
        for path, stage in ((src, CREATE), (wheel, EDIT), (src, CHECK)):
            result = subprocess.run(
                [sys.executable, "-BI", "-c", SETUP + stage, root, path], timeout=90
            )
            if result.returncode:
                raise SystemExit(result.returncode)


if __name__ == "__main__":
    main()
