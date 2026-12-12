"""Mount the optional React Finder bundle on a host that already owns storage tools."""

import re
from collections.abc import Iterable
from hashlib import sha256
from html import escape
from pathlib import Path
from secrets import token_urlsafe
from typing import Any
from urllib.parse import urlsplit

from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from mcp.server.fastmcp.resources.types import TextResource
from mcp.types import ToolAnnotations
from pydantic import AnyUrl
from starlette.requests import Request
from starlette.responses import HTMLResponse, Response

from .model import Invalid

_ACTIONS = frozenset(
    [
        "list_files",
        "file_info",
        "download_file",
        "read_text",
        "copy_file",
        "rename_file",
        "create_directory",
        "move_directory",
        "copy_directory",
        "directory_size",
        "delete_directory",
        "list_trash",
        "trash_file",
        "restore_trash",
        "list_versions",
        "restore_version",
        "prepare_upload",
        "upload_part",
        "sign_upload_part",
        "transfer_status",
        "complete_upload",
        "abort_upload",
        "export_file",
        "revoke_share",
    ]
)


def _origins(domains: Iterable[str]) -> list[str]:
    result = []
    for value in domains:
        url = urlsplit(value)
        if (
            url.scheme != "https"
            or not url.hostname
            or url.username is not None
            or url.path
            or url.query
            or url.fragment
            or not re.fullmatch(r"https://[A-Za-z0-9.-]+(?::[0-9]+)?", value)
        ):
            raise Invalid("File manager connect domains must be HTTPS origins")
        result.append(value)
    return result


def register_file_manager(
    server: FastMCP,
    document: Path,
    *,
    prefix: str = "storage_",
    browser_path: str | None = None,
    connect_domains: Iterable[str] = (),
    meta: dict[str, Any] | None = None,
) -> None:
    """Expose the file manager via MCP Apps and optionally mount its same-origin web page.

    Register storage tools before serving the app, using the same prefix and trust
    context. The host authenticates the MCP endpoint, including browser requests.
    The browser route itself serves static HTML with no catalog data or credentials.
    """
    if not re.fullmatch(r"[a-zA-Z0-9_-]{0,40}", prefix):
        raise Invalid("Invalid tool prefix")
    if browser_path is not None and not re.fullmatch(r"/[a-zA-Z0-9_/-]+", browser_path):
        raise Invalid("Expected an absolute local browser path")
    endpoint = server.settings.streamable_http_path
    if browser_path == endpoint:
        raise Invalid("Choose a browser path distinct from the MCP endpoint")
    domains = _origins(connect_domains)
    html = document.read_text(encoding="utf-8")
    opener = prefix + "open_file_manager"
    version = sha256(html.encode()).hexdigest()[:16]
    mount = f"ui://mcp-storage/{prefix}file-manager-{version}.html"
    server.add_resource(
        TextResource(
            uri=AnyUrl(mount),
            name=opener,
            title="File Manager",
            description="Browse and manage this application's storage.",
            mime_type="text/html;profile=mcp-app",
            text=html,
            meta={"ui": {"csp": {"connectDomains": domains}}},
        )
    )

    async def open_file_manager() -> dict[str, Any]:
        """Open an interactive explorer for this application's files and folders."""
        actions = sorted(
            t.name[len(prefix) :]
            for t in await server.list_tools()
            if t.name.startswith(prefix) and t.name[len(prefix) :] in _ACTIONS
        )
        if "list_files" not in actions:
            raise ToolError("File browsing is unavailable for this registration")
        if not domains:
            actions = [action for action in actions if action != "sign_upload_part"]
        return {"prefix": prefix, "actions": actions}

    server.add_tool(
        open_file_manager,
        name=opener,
        annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=False),
        meta={**(meta or {}), "ui": {"resourceUri": mount}},
    )

    if browser_path is not None:

        async def file_manager_page(_: Request) -> Response:
            nonce = token_urlsafe(24)
            config = (
                f'<meta name="mcp-endpoint" content="{escape(endpoint, quote=True)}">'
                f'<meta name="mcp-open-tool" content="{escape(opener, quote=True)}">'
            )
            page = html.replace("</head>", config + "</head>", 1).replace(
                '<script type="module">', f'<script type="module" nonce="{nonce}">', 1
            )
            return HTMLResponse(
                page,
                headers={
                    "Cache-Control": "no-store",
                    "Referrer-Policy": "no-referrer",
                    "X-Content-Type-Options": "nosniff",
                    "Content-Security-Policy": (
                        f"default-src 'none'; script-src 'nonce-{nonce}'; style-src 'unsafe-inline'; "
                        f"connect-src 'self' {' '.join(domains)}; img-src blob: data:; media-src blob:; "
                        "base-uri 'none'; frame-ancestors 'none'; form-action 'none'"
                    ),
                },
            )

        server.custom_route(browser_path, methods=["GET"])(file_manager_page)
