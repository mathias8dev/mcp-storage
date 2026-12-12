"""Opt-in tools for the official MCP SDK. The embedding server owns identity."""

import base64
import binascii
import re
from collections.abc import Callable
from dataclasses import dataclass
from functools import partial
from typing import Any

import anyio
from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from mcp.types import ToolAnnotations

from .model import Compression, FileInfo, Invalid, Page, Permission, StorageError
from .storage import Storage

INLINE_LIMIT = 256 * 1024


@dataclass(frozen=True)
class Download:
    file: FileInfo
    data_base64: str
    next_offset: int | None


async def _run[T](call: Callable[..., T], *args: Any, **kwargs: Any) -> T:
    try:
        return await anyio.to_thread.run_sync(partial(call, *args, **kwargs))
    except StorageError as exc:
        raise ToolError(str(exc)) from None
    except Exception:
        # Provider exceptions may contain a request URL or a database connection string.
        raise ToolError("Storage operation failed") from None


def register_storage_tools(
    server: FastMCP, storage: Storage, *, prefix: str = "", meta: dict[str, Any] | None = None
) -> None:
    """Register tools for one trusted application scope on an existing FastMCP server."""
    if not re.fullmatch(r"[a-zA-Z0-9_-]{0,40}", prefix):
        raise Invalid("Invalid tool prefix")

    async def list_files(
        directory: str = "",
        search: str | None = None,
        archived: bool = False,
        cursor: str | None = None,
        limit: int = 50,
    ) -> Page:
        """Browse a directory or recursively search paths. Pass next_cursor for more."""
        return await _run(
            storage.list_files,
            directory,
            search=search,
            archived=archived,
            cursor=cursor,
            limit=limit,
        )

    async def file_info(path: str) -> FileInfo:
        """Inspect a logical file and obtain its SHA-256 digest."""
        return await _run(storage.stat, path)

    async def save_file(
        path: str, data_base64: str, compression: Compression = Compression.AUTO
    ) -> FileInfo:
        """Create a file from up to 256 KiB of base64-encoded bytes. Never overwrites."""
        if len(data_base64) > 4 * ((INLINE_LIMIT + 2) // 3):
            raise ToolError("File exceeds the inline limit")
        try:
            data = base64.b64decode(data_base64, validate=True)
        except (binascii.Error, ValueError):
            raise ToolError("Invalid base64") from None
        if len(data) > INLINE_LIMIT:
            raise ToolError("File exceeds the inline limit")
        return await _run(storage.save, path, data, compression=compression)

    async def download_file(
        path: str, offset: int = 0, length: int = 65536, expected_sha256: str | None = None
    ) -> Download:
        """Read up to 256 KiB. Continue with next_offset and the first response's file.sha256."""
        if not 1 <= length <= INLINE_LIMIT:
            raise ToolError("Chunk must contain 1–262144 bytes")
        if offset and not expected_sha256:
            raise ToolError("Pass expected_sha256 for subsequent chunks")
        info, data = await _run(
            storage.read_chunk, path, offset=offset, length=length, expected_sha256=expected_sha256
        )
        end = offset + len(data)
        return Download(
            info, base64.b64encode(data).decode("ascii"), end if end < info.size else None
        )

    async def copy_file(path: str, destination: str) -> FileInfo:
        """Copy a logical file to an unused path without duplicating its bytes."""
        return await _run(storage.copy, path, destination)

    async def rename_file(path: str, destination: str) -> FileInfo:
        """Move a file to an unused logical path, including across directories."""
        return await _run(storage.rename, path, destination)

    async def archive_file(path: str) -> FileInfo:
        """Move a name to the archive view. Its bytes and digest stay unchanged."""
        return await _run(storage.archive, path)

    async def restore_file(path: str) -> FileInfo:
        """Return an archived file to the active listing."""
        return await _run(storage.restore, path)

    async def delete_file(path: str, expected_sha256: str) -> dict[str, bool]:
        """Remove one file only if its current digest matches. Obtain it via file_info."""
        await _run(storage.delete, path, expected_sha256=expected_sha256)
        return {"deleted": True}

    async def share_file(path: str, seconds: int = 300) -> dict[str, str]:
        """Issue a private bearer URL for an uncompressed cloud file for 1–3600 seconds."""
        return {"url": await _run(storage.signed_url, path, seconds)}

    def add(fn: Callable[..., Any], *required: Permission, destructive: bool = False) -> None:
        if storage.allows(*required):
            server.add_tool(
                fn,
                name=prefix + fn.__name__,
                structured_output=True,
                meta=meta,
                annotations=ToolAnnotations(
                    readOnlyHint=required == (Permission.READ,),
                    destructiveHint=destructive,
                    openWorldHint=storage.cloud,
                ),
            )

    for view in (list_files, file_info, download_file):
        add(view, Permission.READ)
    add(save_file, Permission.WRITE)
    add(copy_file, Permission.READ, Permission.WRITE)
    add(rename_file, Permission.READ, Permission.WRITE, Permission.DELETE, destructive=True)
    add(archive_file, Permission.READ, Permission.WRITE, destructive=True)
    add(restore_file, Permission.READ, Permission.WRITE)
    add(delete_file, Permission.DELETE, destructive=True)
    if storage.cloud:
        add(share_file, Permission.READ, Permission.SHARE)
