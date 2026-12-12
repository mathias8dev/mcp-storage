"""Exercise the installed SDK without a network or server."""

from pathlib import Path
from tempfile import TemporaryDirectory

from mcp_storage import Storage

with TemporaryDirectory() as root:
    storage = Storage(root, namespace="demo")
    item = storage.save("drafts/first.txt", b"offline example")
    storage.rename(item.path, "published/first.txt")
    output = Path(root) / "result.txt"
    storage.download("published/first.txt", output)
    assert output.read_bytes() == b"offline example"
    storage.close()
