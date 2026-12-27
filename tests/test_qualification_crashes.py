"""Exercise abrupt process loss while durable filesystem/cloud state changes."""

import subprocess
import sys
from contextlib import closing

import pytest

from mcp_storage import Compression, Storage
from mcp_storage.adaptive import MIB

CHILD = """
import logging,os,sys
from pathlib import Path
from mcp_storage import S3,Storage,controlled
from mcp_storage.cloud_tree import CloudTree
logging.disable(logging.CRITICAL)
root=Path(sys.argv[1])
source=Path(sys.argv[2])
s=Storage(root,namespace=sys.argv[3],s3=S3(sys.argv[4],"us-east-1",sys.argv[5],"test","test"),cloud_recovery=True)
case=sys.argv[6]
if case=="download":
    def progress(size):
        if size:
            os._exit(38)
    with controlled(progress=progress):
        s.download("movie",source)
if case=="release":
    old=Path.rename
    def renamed(path,dest):
        result=old(path,dest)
        if path==source:
            os._exit(39)
        return result
    Path.rename=renamed
    s.lifecycle.release_source("movie",source,expected_sha256=s.stat("movie").sha256)
if case=="publication":
    def stop(*args,**kwargs):
        os._exit(40)
    CloudTree.publish=stop
    s.save("movie",b"awaiting remote publication")
"""


@pytest.mark.parametrize(
    ("stage", "exit_code"),
    [
        ("download", 38),
        ("publication", 40),
        ("release", 39),
    ],
)
def test_process_exit_preserves_confirmed_state(cloud, tmp_path, stage, exit_code):
    provider, _ = cloud
    namespace = "crash-" + stage
    root = tmp_path / "sdk"
    path = tmp_path / "target"
    original = b"complete frame\n" * MIB

    def open_store(directory):
        return Storage(directory, namespace=namespace, s3=provider, cloud_recovery=True)

    with closing(open_store(root)) as initial:
        if stage != "publication":
            initial.save("movie", original, compression=Compression.NONE)
    if stage == "release":
        path.write_bytes(original)

    process = subprocess.run(
        [
            sys.executable,
            "-c",
            CHILD,
            str(root),
            str(path),
            namespace,
            provider.bucket,
            provider.endpoint,
            stage,
        ],
        timeout=45,
        capture_output=True,
        text=True,
        check=False,
    )
    assert process.returncode == exit_code, process.stderr

    if stage == "download":
        assert not path.exists()
        with closing(open_store(root)) as resumed:
            resumed.download("movie", path)
            assert resumed.admin.transfer_diagnostics().reused_bytes > 0
        assert path.read_bytes() == original
    elif stage == "publication":
        with closing(open_store(tmp_path / "cold-before")) as fresh:
            assert not fresh.exists("movie")
        with closing(open_store(root)) as resumed:
            assert resumed.read("movie") == b"awaiting remote publication"
        with closing(open_store(tmp_path / "cold-after")) as fresh:
            assert fresh.read("movie") == b"awaiting remote publication"
    else:
        with closing(open_store(tmp_path / "cold")) as fresh:
            assert b"".join(fresh.iter_bytes("movie")) == original
        with closing(open_store(root)) as resumed:
            resumed.admin.cleanup()
        assert not list(tmp_path.glob(".mcs-release-*/original"))
