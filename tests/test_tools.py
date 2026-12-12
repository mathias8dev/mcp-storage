import asyncio
import base64

from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session

from mcp_storage import Permission
from mcp_storage.tools import register_storage_tools


def test_protocol(factory):
    first = FastMCP("producer")
    second = FastMCP("independent")
    meta = {"securitySchemes": [{"type": "oauth2", "scopes": ["files:use"]}]}
    store = factory()
    register_storage_tools(first, store, meta=meta)
    register_storage_tools(
        second, factory(space="other", permissions=[Permission.READ]), prefix="fs_"
    )

    async def scenario():
        async with create_connected_server_and_client_session(first) as client:
            tools = {t.name: t for t in (await client.list_tools()).tools}
            assert len(tools) == 9 and tools["list_files"].meta == meta
            assert tools["delete_file"].annotations.destructiveHint
            assert tools["download_file"].annotations.readOnlyHint
            assert not tools["save_file"].annotations.readOnlyHint

            async def call(name, **args):
                result = await client.call_tool(name, args)
                assert not result.isError, result.content
                assert result.structuredContent is not None
                return result.structuredContent

            for path, data in [("../unsafe", "YQ=="), ("bad", "??"), ("huge", "A" * 350000)]:
                assert (
                    await client.call_tool("save_file", {"path": path, "data_base64": data})
                ).isError
            item = await call("save_file", path="a", data_base64="YWJj")
            assert item["size"] == 3 and item == await call("file_info", path="a")
            assert (await call("list_files"))["files"] == [item]
            first_chunk = await call("download_file", path="a", length=2)
            assert first_chunk["next_offset"] == 2
            assert (
                await client.call_tool(
                    "download_file", {"path": "a", "offset": 2, "expected_sha256": "stale"}
                )
            ).isError
            last = await call("download_file", path="a", offset=2, expected_sha256=item["sha256"])
            assert base64.b64decode(last["data_base64"]) == b"c" and last["next_offset"] is None
            await call("copy_file", path="a", destination="b")
            await call("rename_file", path="b", destination="x/c")
            assert (await call("archive_file", path="x/c"))["archived"]
            await call("restore_file", path="x/c")
            assert (await call("delete_file", path="x/c", expected_sha256=item["sha256"]))[
                "deleted"
            ]
        async with create_connected_server_and_client_session(second) as client:
            names = {t.name for t in (await client.list_tools()).tools}
            assert names == {"fs_list_files", "fs_download_file", "fs_file_info"}
            assert (await client.call_tool("fs_file_info", {"path": "a"})).isError

    asyncio.run(scenario())


def test_redaction(factory, monkeypatch):
    s = factory()

    def fail(*args):
        raise RuntimeError("credential-placeholder")

    monkeypatch.setattr(s, "stat", fail)
    server = FastMCP("test")
    register_storage_tools(server, s)

    async def scenario():
        async with create_connected_server_and_client_session(server) as client:
            result = await client.call_tool("file_info", {"path": "x"})
            assert result.isError and "credential-placeholder" not in str(result)

    asyncio.run(scenario())
