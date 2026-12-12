import asyncio

from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session

from mcp_storage import Permission, StorageFeature
from mcp_storage.file_manager import CatalogSource, FileCopy, FileSource, register_file_manager
from mcp_storage.tools import register_storage_tools


def test_file_manager_resource_and_permissions(tmp_path, factory):
    bundle = tmp_path / "bundle.html"
    bundle.write_text('<html><head></head><body><script type="module">0</script></body></html>')
    app = FastMCP("Host")
    register_storage_tools(
        app, factory(permissions={Permission.READ}), prefix="docs_", features=StorageFeature
    )
    security = {"securitySchemes": [{"type": "oauth2", "scopes": ["docs:read"]}]}
    register_file_manager(
        app, bundle, prefix="docs_", meta=security, connect_domains=["https://s3.example.org"]
    )

    async def verify():
        async with create_connected_server_and_client_session(app) as session:
            tools = {t.name: t for t in (await session.list_tools()).tools}
            opening = tools["docs_open_file_manager"]
            assert opening.annotations.readOnlyHint
            assert opening.meta["securitySchemes"] == security["securitySchemes"]
            uri = opening.meta["ui"]["resourceUri"]
            contents = (await session.read_resource(uri)).contents[0]
            assert contents.mimeType == "text/html;profile=mcp-app"
            assert contents.text == bundle.read_text()
            assert contents.meta["ui"]["csp"]["connectDomains"] == ["https://s3.example.org"]
            opened = await session.call_tool(opening.name)
            assert not opened.isError
            assert opened.structuredContent["prefix"] == "docs_"
            actions = set(opened.structuredContent["actions"])
            assert {"list_files", "list_trash", "download_file"} <= actions
            assert {"trash_file", "prepare_upload", "restore_version"}.isdisjoint(actions)

    asyncio.run(verify())


def test_packaged_manager_uses_registered_tools_only(factory):
    app = FastMCP("Host")
    register_storage_tools(app, factory(permissions={Permission.READ}), prefix="cloud_")

    @app.tool()
    def list_workspace() -> dict:
        return {"entries": [], "total": 0, "next_offset": 0}

    @app.tool()
    def start_copy(path: str) -> dict:
        return {"path": path}

    register_file_manager(
        app,
        prefix="",
        sources=[
            FileSource("local", "Local", "list_workspace", download_tool="missing_download"),
            CatalogSource("cloud", "Cloud", prefix="cloud_"),
            CatalogSource("archive", "Archive", prefix="archive_"),
        ],
        copies=[FileCopy("local", "cloud", "start_copy", "missing_status")],
    )

    async def verify():
        async with create_connected_server_and_client_session(app) as session:
            opening = next(
                t for t in (await session.list_tools()).tools if t.name == "open_file_manager"
            )
            contents = (await session.read_resource(opening.meta["ui"]["resourceUri"])).contents[0]
            assert '<div id="root"></div><script type="module">' in contents.text
            result = await session.call_tool(opening.name)
            assert not result.isError
            local, cloud, archive = result.structuredContent["sources"]
            assert local["available"] and local["download_tool"] is None
            assert cloud["available"] and "download_file" in cloud["actions"]
            assert not archive["available"] and archive["actions"] == []
            assert result.structuredContent["copies"] == []

    asyncio.run(verify())
