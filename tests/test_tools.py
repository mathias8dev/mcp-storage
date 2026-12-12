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
    register_storage_tools(first, store, prefix="", meta=meta)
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
    register_storage_tools(server, s, prefix="")

    async def scenario():
        async with create_connected_server_and_client_session(server) as client:
            result = await client.call_tool("file_info", {"path": "x"})
            assert result.isError and "credential-placeholder" not in str(result)

    asyncio.run(scenario())


def test_extended_protocol(factory):
    import hashlib

    from mcp_storage import StorageFeature

    app = FastMCP("workshop")

    @app.tool()
    def download_file():
        """An existing application tool."""
        return {"host": True}

    s = factory()
    register_storage_tools(app, s, features=StorageFeature)

    async def scenario():
        async with create_connected_server_and_client_session(app) as client:
            tools = {t.name: t for t in (await client.list_tools()).tools}
            assert "download_file" in tools and "storage_download_file" in tools
            assert (
                not {"storage_import_url", "storage_share_file", "storage_sign_upload_part"}
                & tools.keys()
            )
            assert all(
                t.outputSchema and t.description
                for key, t in tools.items()
                if key.startswith("storage_")
            )

            async def call(name, **args):
                result = await client.call_tool("storage_" + name, args)
                assert not result.isError, result.content
                return result.structuredContent

            await call("create_directory", path="documents")
            item = await call("write_text", path="documents/a", text="Bonjour")
            assert (await call("exists", path=item["path"]))["exists"]
            await call(
                "set_metadata",
                path=item["path"],
                metadata={"project": "test"},
                expected_sha256=item["sha256"],
            )
            current = await call(
                "append_file", path=item["path"], expected_sha256=item["sha256"], data_base64="IQ=="
            )
            assert (await call("read_text", path=item["path"]))["text"] == "Bonjour!"
            versions = await call("list_versions", path=item["path"])
            restored = await call(
                "restore_version",
                path=item["path"],
                expected_sha256=current["sha256"],
                version_id=versions["entries"][0]["id"],
            )
            assert restored["sha256"] == item["sha256"]
            await call(
                "batch_operations",
                changes=[
                    dict(
                        operation="copy",
                        path=item["path"],
                        expected_sha256=item["sha256"],
                        destination="copy",
                    )
                ],
            )
            assert (await call("find_duplicates"))["groups"][0]["files"] == 2
            reply = await call("trash_file", path="copy", expected_sha256=item["sha256"])
            await call("restore_trash", trash_id=reply["trash_id"])
            assert (await call("stats"))["files"] == 2
            assert (await call("verify_integrity", path="copy"))["status"] == "verified"
            assert (await call("health"))["catalog"]
            data = b"media" * 54000
            upload = await call(
                "prepare_upload",
                path="movie",
                size=len(data),
                sha256=hashlib.sha256(data).hexdigest(),
            )
            for i, chunk in enumerate([data[: upload["part_size"]], data[upload["part_size"] :]]):
                await call(
                    "upload_part",
                    upload_id=upload["id"],
                    position=i,
                    data_base64=base64.b64encode(chunk).decode(),
                )
            assert (await call("transfer_status", upload_id=upload["id"]))["received"] == [0, 1]
            assert (await call("complete_upload", upload_id=upload["id"]))["size"] == len(data)
            assert s.read("movie") == data

    asyncio.run(scenario())


def test_feature_and_permission_intersection(factory):
    from mcp_storage import StorageFeature

    app = FastMCP("reader")
    register_storage_tools(app, factory(permissions=[Permission.READ]), features=StorageFeature)

    async def scenario():
        async with create_connected_server_and_client_session(app) as client:
            tools = (await client.list_tools()).tools
            assert {t.name for t in tools} == {
                "storage_" + name
                for name in [
                    "list_files",
                    "file_info",
                    "download_file",
                    "read_text",
                    "exists",
                    "tree",
                    "directory_size",
                    "list_versions",
                    "list_trash",
                ]
            }
            assert all(
                t.annotations.readOnlyHint and not t.annotations.destructiveHint for t in tools
            )
            assert (await client.call_tool("storage_cleanup", {})).isError

    asyncio.run(scenario())
