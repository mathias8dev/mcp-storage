"""Validate file explorer contracts at the MCP and HTTP boundaries."""

import asyncio
import re

import httpx
import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session

from mcp_storage import Invalid, Permission
from mcp_storage.file_manager import CatalogSource, FileCopy, FileSource, register_file_manager
from mcp_storage.tools import register_storage_tools


@pytest.mark.parametrize(
    "options",
    [
        {"sources": []},
        {"sources": [FileSource("local", "First", "list"), CatalogSource("local", "Same ID")]},
        {"sources": [FileSource("constructor", "Invalid", "list")]},
        {"sources": [FileSource("Invalid ID", "Invalid", "list")]},
        {"sources": [CatalogSource("archive", "Archive", prefix="invalid/prefix")]},
        {"prefix": "invalid/prefix"},
        {"browser_path": "relative"},
        {"browser_path": "/mcp"},
        {"connect_domains": ["http://archive.example.org"]},
        {"connect_domains": ["https://archive.example.org/subdirectory"]},
        {"connect_domains": ["https://archive.example.org?mode=test"]},
        {
            "sources": [CatalogSource("archive", "Archive")],
            "copies": [FileCopy("unknown", "archive", "submit", "status")],
        },
        {
            "sources": [FileSource("local", "Local", "list"), CatalogSource("archive", "Archive")],
            "copies": [FileCopy("local", "archive", "submit", "status")] * 2,
        },
    ],
)
def test_invalid_explorer_configuration_is_rejected_before_registration(options):
    app = FastMCP("host")
    with pytest.raises(Invalid):
        register_file_manager(app, **options)
    assert asyncio.run(app.list_tools()) == []


@pytest.mark.parametrize("explicit_source", [False, True])
def test_explorer_disables_open_when_no_listing_tool_is_registered(explicit_source):
    app = FastMCP("host")
    sources = [FileSource("local", "Local", "absent_tool")] if explicit_source else None
    register_file_manager(app, sources=sources)

    async def verify():
        async with create_connected_server_and_client_session(app) as session:
            result = await session.call_tool("storage_open_file_manager")
            assert result.isError
            assert "unavailable" in result.content[0].text

    asyncio.run(verify())


def test_explorer_http_route_serves_only_static_config_and_matches_its_csp_nonce(factory):
    app = FastMCP("host")
    writer = factory()
    writer.save("private-file-name", b"private file contents")
    register_storage_tools(app, factory(permissions={Permission.READ}))
    register_file_manager(
        app, browser_path="/storage", connect_domains=["https://archive.example.org"]
    )

    async def verify():
        transport = httpx.ASGITransport(app=app.streamable_http_app())
        async with httpx.AsyncClient(transport=transport, base_url="http://localhost") as client:
            response = await client.get("/storage")
        assert response.status_code == 200
        assert response.headers["cache-control"] == "no-store"
        assert response.headers["referrer-policy"] == "no-referrer"
        assert response.headers["x-content-type-options"] == "nosniff"
        csp = response.headers["content-security-policy"]
        assert "'self' https://archive.example.org" in csp
        assert "frame-ancestors 'none'" in csp
        nonce = re.search(r"script-src 'nonce-([^']+)'", csp)
        assert nonce is not None
        assert f'<script type="module" nonce="{nonce[1]}">' in response.text
        assert (
            "private-file-name" not in response.text
            and "private file contents" not in response.text
        )

    asyncio.run(verify())
