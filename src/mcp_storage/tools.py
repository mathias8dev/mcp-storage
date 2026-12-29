"""Opt-in tools for the official MCP SDK. The embedding server owns identity."""

import base64
import binascii
import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from functools import partial, wraps
from importlib.util import find_spec
from typing import Annotated, Any

import anyio
from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import Field, Strict

from .audit import AuditItem
from .backup import Snapshots, list_snapshots, restore_snapshot, snapshot, verify_recovery
from .backup_jobs import BackupStatus, backup_status
from .model import (
    Compression,
    FileInfo,
    Invalid,
    Permission,
    StorageError,
    UploadPolicy,
)
from .model import StorageFeature as Feature
from .payload import INLINE_LIMIT
from .storage import Storage


@dataclass(frozen=True)
class Download:
    file: FileInfo
    data_base64: str
    next_offset: int | None


def _decode(data_base64: str, limit: int = INLINE_LIMIT) -> bytes:
    if len(data_base64) > 4 * ((limit + 2) // 3):
        raise Invalid("Part exceeds the inline limit")
    try:
        data = base64.b64decode(data_base64, validate=True)
    except (binascii.Error, ValueError):
        raise Invalid("Invalid base64") from None
    if len(data) > limit:
        raise Invalid("Part exceeds the inline limit")
    return data


def strict_tool(server: FastMCP, name: str) -> None:
    """Keep the advertised schema and FastMCP's runtime model in sync."""
    tool = server._tool_manager.get_tool(name)
    if tool is None:
        raise Invalid("Tool registration failed")
    model = tool.fn_metadata.arg_model
    model.model_config["extra"] = "forbid"
    for field in model.model_fields.values():
        if field.annotation in (bool, bool | None, int, int | None):
            field.metadata.append(Strict())
    model.model_rebuild(force=True)
    tool.parameters = model.model_json_schema(by_alias=True)


def register_storage_tools(
    server: FastMCP,
    storage: Storage,
    *,
    prefix: str = "storage_",
    meta: dict[str, Any] | None = None,
    features: Iterable[Feature] | None = None,
) -> None:
    """Expose the compact default set or selected groups, always subject to SDK permissions."""
    if not re.fullmatch(r"[a-zA-Z0-9_-]{0,40}", prefix):
        raise Invalid("Invalid tool prefix")
    enabled = None if features is None else frozenset(Feature(f) for f in features)
    inline = storage._inline_transfer_bytes

    def add(
        group: Feature,
        name: str,
        fn: Callable[..., Any],
        *required: Permission,
        core: bool = False,
        read: bool = False,
        destructive: bool = False,
        external: bool = False,
        description: str | None = None,
    ) -> None:
        if not (core if enabled is None else group in enabled) or not storage.allows(*required):
            return

        @wraps(fn)
        async def handler(**kwargs: Any) -> Any:
            try:
                return await anyio.to_thread.run_sync(partial(fn, **kwargs))
            except StorageError as exc:
                raise ToolError(str(exc)) from None
            except Exception:
                # Provider failures can carry signed URLs or connection strings.
                raise ToolError("Storage operation failed") from None

        server.add_tool(
            handler,
            name=prefix + name,
            description=description,
            structured_output=True,
            meta=meta,
            annotations=ToolAnnotations(
                readOnlyHint=read, destructiveHint=destructive, openWorldHint=external
            ),
        )

        strict_tool(server, prefix + name)

    def file_info(path: str) -> FileInfo:
        """Inspect a file and obtain its current SHA-256 digest."""
        return storage.stat(path)

    def save_file(
        path: str, data_base64: str, compression: Compression = Compression.AUTO
    ) -> FileInfo:
        """Create a file within the host inline budget. Use prepare_upload for larger files."""
        return storage.save(path, _decode(data_base64, inline), compression=compression)

    def update_file(
        path: str,
        data_base64: str,
        expected_sha256: str,
        compression: Compression = Compression.AUTO,
        policy: UploadPolicy = UploadPolicy.VERSIONED,
    ) -> FileInfo:
        """Replace active content under the chosen retention policy, checking the prior digest."""
        return storage.update(
            path, _decode(data_base64, inline), expected_sha256, compression, policy
        )

    def append_file(
        path: str,
        data_base64: str,
        expected_sha256: str,
        policy: UploadPolicy = UploadPolicy.VERSIONED,
    ) -> FileInfo:
        """Append within the host inline budget to the specified revision."""
        return storage.append(path, _decode(data_base64, inline), expected_sha256, policy)

    def download_file(
        path: str,
        offset: int = 0,
        length: Annotated[int, Field(ge=1, le=inline)] = 65536,
        expected_sha256: str | None = None,
    ) -> Download:
        """Read a bounded chunk. Continue with next_offset and the first response's file.sha256."""
        if not 1 <= length <= inline:
            raise Invalid(f"Chunk must contain 1–{inline} bytes")
        if offset and not expected_sha256:
            raise Invalid("Pass expected_sha256 for subsequent chunks")
        info, data = storage.read_chunk(
            path, offset=offset, length=length, expected_sha256=expected_sha256
        )
        end = offset + len(data)
        return Download(
            info, base64.b64encode(data).decode("ascii"), end if end < info.size else None
        )

    def delete_file(path: str, expected_sha256: str) -> dict[str, bool]:
        """Permanently remove this name and its history if its digest matches. Prefer trash_file for recovery."""
        storage.delete(path, expected_sha256=expected_sha256)
        return {"deleted": True}

    def exists(path: str) -> dict[str, bool]:
        """Check whether a logical file exists, including archived files."""
        return {"exists": storage.exists(path)}

    def read_text(path: str) -> dict[str, str]:
        """Read a complete UTF-8 document within the host inline budget."""
        return {"text": storage.read_text(path)}

    def upload_part(upload_id: str, position: int, data_base64: str) -> dict[str, int]:
        """Submit one base64-encoded upload part at its zero-based position."""
        return storage.transfers.put(upload_id, position, _decode(data_base64, inline))

    def empty_trash(limit: int = 100) -> dict[str, int]:
        """Permanently purge up to limit trashed files including their history."""
        return {"purged": storage.versions.empty_trash(limit)}

    def backup() -> dict[str, str]:
        """Save this namespace in the host's configured Restic repository."""
        return {"snapshot_id": snapshot(storage)}

    def list_backups(cursor: str | None = None, limit: int = 50) -> Snapshots:
        """Page through this namespace's Restic snapshot IDs and timestamps."""
        return list_snapshots(storage, cursor, limit)

    def restore_backup(snapshot_id: str) -> dict[str, int]:
        """Restore an explicit snapshot into an empty or identical namespace."""
        return {"files": restore_snapshot(storage, snapshot_id)}

    def repair_file(path: str) -> AuditItem:
        """Repair a Cloud recovery reference, index or payload using the data already available."""
        return storage.admin.repair_file(path)

    def verify_backup(snapshot_id: str) -> dict[str, int]:
        """Verify a Restic snapshot by restoring it into a disposable catalog."""
        return {"files": verify_recovery(storage, snapshot_id)}

    def scheduled_backup_status() -> BackupStatus:
        """Read the host's scheduled Restic backup status."""
        return backup_status(storage)

    r, w, d, m, share = (
        Permission.READ,
        Permission.WRITE,
        Permission.DELETE,
        Permission.MANAGE,
        Permission.SHARE,
    )
    group = Feature.FILES
    add(group, "list_files", storage.list_files, r, read=True, core=True)
    add(group, "file_info", file_info, r, read=True, core=True)
    add(group, "download_file", download_file, r, read=True, core=True)
    add(group, "save_file", save_file, w, core=True)
    add(group, "copy_file", storage.copy, r, w, core=True)
    add(group, "rename_file", storage.rename, r, w, d, destructive=True, core=True)
    add(group, "archive_file", storage.archive, r, w, destructive=True, core=True)
    add(group, "restore_file", storage.restore, r, w, core=True)
    add(group, "delete_file", delete_file, d, destructive=True, core=True)
    add(group, "update_file", update_file, r, w, d, destructive=True)
    add(group, "append_file", append_file, r, w, d, destructive=True)
    add(group, "read_text", read_text, r, read=True)
    add(group, "write_text", storage.write_text, w, destructive=True)
    add(group, "exists", exists, r, read=True)
    add(group, "set_metadata", storage.set_metadata, r, w, destructive=True)
    add(group, "batch_operations", storage.directories.batch, r, w, d, destructive=True)

    group = Feature.DIRECTORIES
    dirs = storage.directories
    add(group, "create_directory", dirs.create, w)
    add(group, "move_directory", dirs.move, r, w, d, destructive=True)
    add(group, "copy_directory", dirs.copy, r, w)
    add(group, "delete_directory", dirs.delete, r, d, destructive=True)
    add(group, "tree", dirs.tree, r, read=True)
    add(group, "directory_size", dirs.size, r, read=True)

    group = Feature.TRANSFERS
    tx = storage.transfers
    add(group, "prepare_upload", tx.prepare, w)
    add(group, "upload_part", upload_part, w)
    add(group, "complete_upload", tx.complete, w, destructive=True)
    add(group, "abort_upload", tx.abort, w, destructive=True)
    add(group, "transfer_status", tx.status, w, read=True)
    if storage._import_hosts:
        add(group, "import_url", tx.import_url, w, external=True)
    if storage.cloud and not storage._db.encrypted and find_spec("botocore"):
        add(group, "sign_upload_part", tx.sign_part, w, share, external=True)

    jobs = storage.jobs
    add(
        group,
        "job_status",
        jobs.status,
        r,
        m,
        read=True,
        description="Read a durable transfer job.",
    )
    add(
        group,
        "list_jobs",
        jobs.list_jobs,
        r,
        m,
        read=True,
        description="Page by ID or newest local submission first. Use the last returned ID as after.",
    )
    add(group, "retry_job", jobs.retry, r, m, description="Requeue an interrupted transfer job.")
    add(
        group,
        "cancel_job",
        jobs.cancel,
        r,
        m,
        destructive=True,
        description="Cancel an unfinished transfer job.",
    )
    add(group, "discard_job_work", jobs.discard_work, r, m, destructive=True)
    add(
        group,
        "run_pending_jobs",
        jobs.run_pending,
        r,
        w,
        m,
        external=True,
        description="Run one worker pass on eligible durable transfer jobs.",
    )

    life = storage.lifecycle
    if storage.cloud and not storage._db.encrypted:
        add(Feature.SHARING, "share_file", life.share, r, share, external=True, core=True)
        add(
            Feature.SHARING,
            "revoke_share",
            life.revoke,
            share,
            destructive=True,
            external=True,
            core=True,
        )
        add(Feature.SHARING, "export_file", life.export, r, share, external=True)
    if storage.cloud:
        add(Feature.LIFECYCLE, "offload_file", life.offload, r, w, destructive=True)
        add(Feature.LIFECYCLE, "hydrate_file", life.hydrate, r, w)
        add(Feature.LIFECYCLE, "evict_file", life.evict, r, w, destructive=True)
        add(
            Feature.LIFECYCLE,
            "evict_files",
            life.evict_many,
            r,
            w,
            destructive=True,
            external=True,
            description="Verify remote data and release the local SDK replicas for these paths.",
        )
    add(Feature.LIFECYCLE, "compress_file", life.compress, r, m, destructive=True)

    group = Feature.VERSIONING
    versions = storage.versions
    add(group, "trash_file", versions.trash, d, destructive=True)
    add(group, "list_trash", versions.list_trash, r, read=True)
    add(group, "restore_trash", versions.restore_trash, r, w)
    add(group, "empty_trash", empty_trash, d, m, destructive=True)
    add(group, "list_versions", versions.list_versions, r, read=True)
    add(group, "restore_version", versions.restore_version, r, w, d, destructive=True)

    group = Feature.ADMIN
    admin = storage.admin
    add(group, "stats", admin.stats, r, m, read=True)
    add(group, "transfer_diagnostics", admin.transfer_diagnostics, m, read=True)
    add(group, "get_quota", admin.quota, m, read=True)
    add(group, "set_quota", admin.set_quota, m)
    add(group, "analyze_usage", admin.analyze, r, m, read=True)
    add(group, "find_duplicates", admin.duplicates, r, m, read=True)
    add(group, "verify_integrity", admin.verify, r, m, read=True)
    if storage._db.recovery is not None:
        can_repair = storage.allows(w)
        add(
            group,
            "audit_recovery",
            admin.audit_recovery,
            r,
            m,
            read=not can_repair,
            destructive=can_repair,
            external=True,
        )
        add(group, "repair_file", repair_file, r, w, m, destructive=True, external=True)
    add(
        group,
        "clear_cache",
        storage.clear_cache,
        m,
        destructive=True,
        description="Drop the SDK read cache and return the number of removed entries.",
    )
    add(group, "collect_garbage", storage.collect, m, destructive=True, external=storage.cloud)
    if storage._retention is None or storage.allows(d):
        add(group, "cleanup", admin.cleanup, m, destructive=True)
    add(group, "health", admin.health, m, read=True)
    group = Feature.BACKUP
    add(group, "backup", backup, r, m, external=True)
    add(group, "list_backups", list_backups, r, m, read=True, external=True)
    add(group, "restore_backup", restore_backup, r, w, m, external=True, destructive=True)
    add(group, "backup_status", scheduled_backup_status, r, m, read=True)
    add(group, "verify_backup", verify_backup, r, m, read=True, external=True)

    watches = storage.backups
    if watches.providers:
        add(
            group, "watch_folder", watches.watch_folder, r, w, d, m, destructive=True, external=True
        )
    add(group, "list_watches", watches.list_watches, r, w, m, read=True)
    add(group, "update_watch", watches.update, r, w, d, m, destructive=True, external=True)
    add(group, "pause_watch", watches.pause, r, w, d, m, destructive=True)
    add(group, "resume_watch", watches.resume, r, w, d, m, destructive=True, external=True)
    add(
        group,
        "watch_status",
        watches.status,
        r,
        w,
        m,
        read=True,
        description=(
            "Read scan status and cumulative linked job counts. After resume, wait for a "
            "generation newer than at pause, scanning=false and next_at>0. Check error and jobs."
        ),
    )
    add(group, "scan_watch", watches.scan, r, w, d, m, destructive=True, external=storage.cloud)
    add(group, "unwatch", watches.unwatch, r, w, d, m, destructive=True)
    add(
        group,
        "run_pending_watches",
        watches.run_pending,
        r,
        w,
        d,
        m,
        destructive=True,
        external=True,
    )
