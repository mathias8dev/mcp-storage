"""Mount the packaged file explorer on a host that already owns its file tools."""

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from gzip import decompress
from hashlib import sha256
from html import escape
from importlib.resources import files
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
from .payload import INLINE_LIMIT, MAX_RANGE

_ACTIONS = frozenset(
    [
        "watch_folder",
        "list_watches",
        "pause_watch",
        "resume_watch",
        "update_watch",
        "unwatch",
        "scan_watch",
        "list_jobs",
        "job_status",
        "retry_job",
        "cancel_job",
        "discard_job_work",
        "stats",
        "health",
        "transfer_diagnostics",
        "get_quota",
        "set_quota",
        "backup_status",
        "set_metadata",
        "verify_integrity",
        "hydrate_file",
        "evict_file",
        "offload_file",
        "compress_file",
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


@dataclass(frozen=True)
class CatalogSource:
    """A catalog served by register_storage_tools, with the same tool prefix."""

    id: str
    label: str
    prefix: str = "storage_"
    root_label: str = "Files"
    unavailable: str = "Storage is unavailable."


@dataclass(frozen=True)
class FileSource:
    """A host filesystem served by offset listing, bounded text and HTTPS link tools."""

    id: str
    label: str
    list_tool: str
    read_tool: str | None = None
    download_tool: str | None = None
    root_label: str = "/"
    download_args: dict[str, Any] | None = None


@dataclass(frozen=True)
class FileCopy:
    """A host-managed copy from a FileSource to a CatalogSource."""

    source: str
    destination: str
    submit_tool: str
    status_tool: str
    restore_tool: str | None = None
    release_tool: str | None = None


def _catalog_actions(names: set[str], prefix: str, direct_upload: bool) -> list[str]:
    return sorted(
        action
        for action in _ACTIONS
        if prefix + action in names and (direct_upload or action != "sign_upload_part")
    )


def _download_budget(tools: dict[str, dict[str, Any]], prefix: str) -> dict[str, int]:
    props = tools.get(prefix + "download_file", {}).get("properties", {})
    maximum = props.get("length", {}).get("maximum")
    if type(maximum) is int and INLINE_LIMIT < maximum <= MAX_RANGE:
        return {"download_chunk_bytes": maximum}
    return {}


def _source_manifest(
    source: CatalogSource | FileSource, tools: dict[str, dict[str, Any]], direct_upload: bool
) -> dict[str, Any]:
    base = {"id": source.id, "label": source.label, "root_label": source.root_label}
    names = set(tools)
    if isinstance(source, CatalogSource):
        actions = _catalog_actions(names, source.prefix, direct_upload)
        return {
            **base,
            "kind": "catalog",
            "prefix": source.prefix,
            "available": "list_files" in actions,
            "unavailable": source.unavailable,
            "actions": actions,
            **_download_budget(tools, source.prefix),
        }
    return {
        **base,
        "kind": "files",
        "available": source.list_tool in names,
        "list_tool": source.list_tool,
        "read_tool": source.read_tool if source.read_tool in names else None,
        "download_tool": source.download_tool if source.download_tool in names else None,
        "download_args": source.download_args or {},
    }


def _validate_sources(
    sources: Sequence[CatalogSource | FileSource], copies: Sequence[FileCopy]
) -> None:
    by_id = {source.id: source for source in sources}
    if not sources or len(by_id) != len(sources):
        raise Invalid("Configure at least one source and give each source a unique ID")
    for source in sources:
        if source.id == "constructor" or not re.fullmatch(r"[a-z][a-z0-9-]{0,39}", source.id):
            raise Invalid("Invalid file source ID")
        if isinstance(source, CatalogSource) and not re.fullmatch(
            r"[a-zA-Z0-9_-]{0,40}", source.prefix
        ):
            raise Invalid("Invalid catalog tool prefix")
    routes = {(copy.source, copy.destination) for copy in copies}
    if len(routes) != len(copies):
        raise Invalid("Configure only one copy per source and destination")
    for copy in copies:
        if not isinstance(by_id.get(copy.source), FileSource) or not isinstance(
            by_id.get(copy.destination), CatalogSource
        ):
            raise Invalid("A copy must connect a file source to a catalog source")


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
    document: Path | None = None,
    *,
    prefix: str = "storage_",
    browser_path: str | None = None,
    connect_domains: Iterable[str] = (),
    meta: dict[str, Any] | None = None,
    title: str = "File Manager",
    sources: Sequence[CatalogSource | FileSource] | None = None,
    copies: Sequence[FileCopy] = (),
) -> None:
    """Expose the file manager via MCP Apps and optionally mount its same-origin web page.

    Register file tools under the host's trust context before serving the app.
    The host authenticates the MCP endpoint, including browser requests.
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
    if sources is not None or copies:
        _validate_sources(tuple(sources or ()), copies)
    configured_sources = tuple(sources) if sources is not None else None
    configured_copies = tuple(copies)
    html = (
        document.read_text(encoding="utf-8")
        if document is not None
        else decompress(files("mcp_storage").joinpath("file-manager.html.gz").read_bytes()).decode()
    )
    opener = prefix + "open_file_manager"
    version = sha256(html.encode()).hexdigest()[:16]
    mount = f"ui://mcp-storage/{prefix}file-manager-{version}.html"
    server.add_resource(
        TextResource(
            uri=AnyUrl(mount),
            name=opener,
            title=title,
            description="Browse and manage this application's storage.",
            mime_type="text/html;profile=mcp-app",
            text=html,
            meta={"ui": {"csp": {"connectDomains": domains}}},
        )
    )

    async def open_file_manager() -> dict[str, Any]:
        """Open an interactive explorer for this application's files and folders."""
        tools = {tool.name: tool.inputSchema for tool in await server.list_tools()}
        if configured_sources is None:
            actions = _catalog_actions(set(tools), prefix, bool(domains))
            if "list_files" not in actions:
                raise ToolError("File browsing is unavailable for this registration")
            return {"prefix": prefix, "actions": actions, **_download_budget(tools, prefix)}
        locations = [
            _source_manifest(source, tools, bool(domains)) for source in configured_sources
        ]
        available = {source["id"] for source in locations if source["available"]}
        if not available:
            raise ToolError("File browsing is unavailable for this registration")
        return {
            "title": title,
            **({"reopen_tool": opener} if len(available) < len(locations) else {}),
            "sources": locations,
            "copies": [
                {
                    "source": copy.source,
                    "destination": copy.destination,
                    "submit_tool": copy.submit_tool,
                    "status_tool": copy.status_tool,
                    **({"restore_tool": copy.restore_tool} if copy.restore_tool in tools else {}),
                    **({"release_tool": copy.release_tool} if copy.release_tool in tools else {}),
                    **(
                        {"options": True}
                        if {"policy", "mode", "destination"}
                        <= tools[copy.submit_tool].get("properties", {}).keys()
                        else {}
                    ),
                }
                for copy in configured_copies
                if {copy.source, copy.destination} <= available
                and {copy.submit_tool, copy.status_tool} <= tools.keys()
            ],
        }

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
