"""Run File Manager on loopback. Mount it on an authenticated host for remote use."""

import argparse
from contextlib import closing, nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory

from mcp.server.fastmcp import FastMCP

from mcp_storage import Permission, Storage, StorageFeature
from mcp_storage.file_manager import register_file_manager
from mcp_storage.tools import register_storage_tools


def run(root: Path, document: Path | None, port: int, demo: bool) -> None:
    app = FastMCP(
        "File Manager", host="127.0.0.1", port=port, stateless_http=True, json_response=True
    )
    with closing(
        Storage(root, namespace="files", permissions=set(Permission) - {Permission.MANAGE})
    ) as store:
        if demo:
            store.directories.create("Projects")
            store.directories.create("Reference")
            store.write_text("Projects/brief.md", "# Production brief\n\nReview the final exports.")
            note = store.write_text("Notes.txt", "A first draft")
            store.write_text(note.path, "A reviewed draft", expected_sha256=note.sha256)
            store.save("Reference/example.csv", b"name,role\nAda,editor\n")
        register_storage_tools(
            app,
            store,
            features={
                StorageFeature.FILES,
                StorageFeature.DIRECTORIES,
                StorageFeature.TRANSFERS,
                StorageFeature.VERSIONING,
            },
        )
        register_file_manager(app, document, browser_path="/storage")
        app.run(transport="streamable-http")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("storage"))
    parser.add_argument(
        "--document", type=Path, help="Override the packaged explorer for development"
    )
    parser.add_argument("--port", type=int, default=8120)
    parser.add_argument("--demo", action="store_true", help="Use disposable sample files")
    args = parser.parse_args()
    with TemporaryDirectory() if args.demo else nullcontext(args.root) as root:
        run(Path(root), args.document, args.port, args.demo)
