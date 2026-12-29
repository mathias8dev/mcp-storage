"""Exercise the packaged explorer in a local browser with a real independent MCP client.

Run pytest tests/qualification_watch.py with the UI dependencies installed.
"""

import asyncio
import socket
from contextlib import closing
from pathlib import Path

import pytest
import uvicorn
from mcp.server.fastmcp import FastMCP

from mcp_storage import Storage, StorageFeature
from mcp_storage.file_manager import register_file_manager
from mcp_storage.tools import register_storage_tools


@pytest.mark.parametrize("concurrent", [False, True])
def test_interval_edit_preserves_concurrent_watch_options(tmp_path, concurrent):
    folder = tmp_path / "source"
    folder.mkdir()
    ui = Path(__file__).resolve().parents[1] / "ui"
    with closing(Storage(tmp_path / "store", namespace="watch")) as store:
        store.backups.register_directory("out", folder)
        watch = store.backups.watch_folder("", "movies", interval_seconds=300)
        app = FastMCP(
            "Watch qualification", host="127.0.0.1", stateless_http=True, json_response=True
        )
        register_storage_tools(app, store, features=StorageFeature)
        register_file_manager(app, browser_path="/storage")
        server = uvicorn.Server(uvicorn.Config(app.streamable_http_app(), log_level="error"))

        async def run():
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                sock.listen(16)
                port = sock.getsockname()[1]
                task = asyncio.create_task(server.serve(sockets=[sock]))
                try:
                    async with asyncio.timeout(10):
                        while not server.started:
                            if task.done():
                                await task
                                pytest.fail("Test server exited during startup")
                            await asyncio.sleep(0.01)
                    proc = await asyncio.create_subprocess_exec(
                        "node",
                        "tests/watch-editor.mjs",
                        str(port),
                        watch.id,
                        "concurrent" if concurrent else "single",
                        cwd=ui,
                    )
                    try:
                        assert await asyncio.wait_for(proc.wait(), 45) == 0
                    finally:
                        if proc.returncode is None:
                            proc.kill()
                            await proc.wait()
                finally:
                    server.should_exit = True
                    await task

        asyncio.run(run())
        current = store.backups.status(watch.id)
        if concurrent:
            assert (current.policy, current.exclude) == ("latest_only", ["**/*.tmp"])
        else:
            assert (current.policy, current.exclude) == ("versioned", [])
        assert current.interval_seconds == 60
