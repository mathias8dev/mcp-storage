import asyncio
import base64
import os
import shutil
import subprocess

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session

from mcp_storage import Permission, StorageFeature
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


def test_mcp_operates_host_registered_jobs_and_watches(factory, tmp_path):
    store = factory(root=tmp_path / "store")
    original = tmp_path / "original"
    original.write_bytes(b"job contents")
    job = store.jobs.enqueue_upload("video", original)
    incoming = tmp_path / "incoming"
    incoming.mkdir()
    (incoming / "episode.txt").write_text("watch contents")
    watch = store.backups.watch(incoming, "archive")
    app = FastMCP("host")
    register_storage_tools(
        app, store, features={StorageFeature.TRANSFERS, StorageFeature.BACKUP, StorageFeature.ADMIN}
    )

    async def scenario():
        async with create_connected_server_and_client_session(app) as client:
            tools = {t.name: t for t in (await client.list_tools()).tools}
            assert tools["storage_job_status"].annotations.readOnlyHint
            assert tools["storage_cancel_job"].annotations.destructiveHint
            assert tools["storage_unwatch"].annotations.destructiveHint
            assert not tools["storage_run_pending_watches"].annotations.readOnlyHint
            for name in ("watch", "enqueue_upload", "enqueue_download", "release_source"):
                assert "storage_" + name not in tools

            async def call(name, **args):
                result = await client.call_tool("storage_" + name, args)
                assert not result.isError, result.content
                return result.structuredContent

            assert (await call("job_status", ident=job.id))["state"] == "queued"
            assert (await call("list_jobs", limit=1, after=""))["result"][0]["id"] == job.id
            assert (await call("cancel_job", ident=job.id))["state"] == "cancelled"
            await call("discard_job_work", ident=job.id)
            assert (await call("retry_job", ident=job.id))["state"] == "queued"
            assert (await call("run_pending_jobs", limit=1, timeout=5))["result"][0][
                "state"
            ] == "done"
            assert store.read("video") == b"job contents"

            assert (await call("watch_status", watch=watch))["generation"] == 0
            assert (await call("scan_watch", watch=watch, limit=10, force=True))["result"]
            assert (await call("run_pending_watches", limit=10, timeout=5))["result"][0][
                "state"
            ] == "done"
            assert store.read("archive/episode.txt") == b"watch contents"
            await call("unwatch", watch=watch)
            assert (await client.call_tool("storage_watch_status", {"watch": watch})).isError

            assert (await call("backup_status"))["state"] == "idle"
            assert (await call("set_quota", limit_bytes=1024))["limit_bytes"] == 1024
            assert (await call("clear_cache"))["result"] == 0
            assert (await call("collect_garbage", limit=1))["result"] == 0
            assert "storage_audit_recovery" not in tools
            assert "storage_repair_file" not in tools

    asyncio.run(scenario())


def test_mcp_audit_repair_and_batch_eviction(factory, cloud):
    s3, bucket = cloud
    store = factory(s3=s3, cloud_recovery=True)
    file = store.save("movie", b"cloud payload")
    store.lifecycle.hydrate("movie")
    key = f"{store._space}/_mcs/v1/files/movie.json"
    bucket.delete_object(Bucket=s3.bucket, Key=key)

    reader = FastMCP("auditor")
    register_storage_tools(
        reader,
        factory(s3=s3, cloud_recovery=True, permissions={Permission.READ, Permission.MANAGE}),
        features={StorageFeature.ADMIN, StorageFeature.TRANSFERS, StorageFeature.BACKUP},
    )
    writer = FastMCP("operator")
    register_storage_tools(writer, store, features={StorageFeature.ADMIN, StorageFeature.LIFECYCLE})

    async def scenario():
        async with create_connected_server_and_client_session(reader) as client:
            tools = {t.name: t for t in (await client.list_tools()).tools}
            assert tools["storage_audit_recovery"].annotations.readOnlyHint
            assert "storage_repair_file" not in tools
            assert "storage_run_pending_jobs" not in tools
            assert "storage_scan_watch" not in tools
            audit = await client.call_tool("storage_audit_recovery", {"limit": 1})
            assert not audit.isError, audit.content
            assert audit.structuredContent["items"][0]["issues"] == ["missing_reference"]
            denied = await client.call_tool("storage_audit_recovery", {"repair": True})
            assert denied.isError
        async with create_connected_server_and_client_session(writer) as client:
            tools = {t.name: t for t in (await client.list_tools()).tools}
            assert all(tool.outputSchema and tool.description for tool in tools.values())
            assert not tools["storage_audit_recovery"].annotations.readOnlyHint
            assert tools["storage_repair_file"].inputSchema["properties"].keys() == {"path"}
            fixed = await client.call_tool("storage_repair_file", {"path": "movie"})
            assert not fixed.isError, fixed.content
            assert fixed.structuredContent["repaired"] == ["missing_reference"]
            evicted = await client.call_tool("storage_evict_files", {"paths": ["movie"]})
            assert not evicted.isError, evicted.content
            assert evicted.structuredContent["result"][0]["sha256"] == file.sha256
            assert store.read("movie") == b"cloud payload"

    asyncio.run(scenario())


@pytest.mark.skipif(shutil.which("restic") is None, reason="Restic CLI is optional")
def test_mcp_verifies_a_restic_snapshot(factory, tmp_path, monkeypatch):
    for name in list(os.environ):
        if name.startswith("RESTIC_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("RESTIC_REPOSITORY", str(tmp_path / "repo"))
    monkeypatch.setenv("RESTIC_PASSWORD", "isolated-mcp-test")
    monkeypatch.setenv("RESTIC_CACHE_DIR", str(tmp_path / "cache"))
    subprocess.run(["restic", "init"], check=True, capture_output=True)
    store = factory(root=tmp_path / "catalog")
    store.save("document.txt", b"verified backup")
    app = FastMCP("restic")
    register_storage_tools(app, store, features={StorageFeature.BACKUP})

    async def scenario():
        async with create_connected_server_and_client_session(app) as client:
            created = await client.call_tool("storage_backup", {})
            assert not created.isError, created.content
            verified = await client.call_tool(
                "storage_verify_backup", {"snapshot_id": created.structuredContent["snapshot_id"]}
            )
            assert not verified.isError, verified.content
            assert verified.structuredContent == {"files": 1}

    asyncio.run(scenario())


def test_strict_tool_input_and_effects(factory):
    server = FastMCP("strict")
    store = factory()
    register_storage_tools(server, store, features=StorageFeature)
    item = store.save("doc", b"before")

    async def scenario():
        async with create_connected_server_and_client_session(server) as client:
            response = await client.call_tool(
                "storage_update_file",
                dict(
                    path="doc",
                    data_base64="YQ==",
                    expected_sha256=item.sha256,
                    versioning=False,
                ),
            )
            assert response.isError
            assert store.read("doc") == b"before"
            response = await client.call_tool(
                "storage_scan_watch", dict(watch="missing", versioning=False)
            )
            assert response.isError and "versioning" in str(response.content)
            updated = await client.call_tool(
                "storage_write_text",
                dict(path="doc", text="next", expected_sha256=item.sha256, policy="versioned"),
            )
            assert not updated.isError
            assert len(store.versions.list_versions("doc").entries) == 1
            appended = await client.call_tool(
                "storage_append_file",
                dict(
                    path="doc",
                    data_base64="IQ==",
                    expected_sha256=updated.structuredContent["sha256"],
                    policy="latest_only",
                ),
            )
            assert not appended.isError
            assert store.read("doc") == b"next!"
            assert not store.versions.list_versions("doc").entries
            for tool in (await client.list_tools()).tools:
                assert tool.inputSchema["additionalProperties"] is False, tool.name

    asyncio.run(scenario())


def test_invalid_boolean_never_enables_destructive_option(factory, tmp_path):
    store = factory(root=tmp_path / "catalog")
    source = tmp_path / "folder"
    source.mkdir()
    store.backups.register_directory("inbox", source)
    server = FastMCP("strict")
    register_storage_tools(server, store, features=StorageFeature)

    async def scenario():
        async with create_connected_server_and_client_session(server) as client:
            response = await client.call_tool(
                "storage_watch_folder",
                {"source": "", "destination": "out", "delete_remote": "true"},
            )
            assert response.isError
            assert not store.backups.list_watches()
            watch = store.backups.watch_folder("", "out")
            updated = await client.call_tool(
                "storage_update_watch", {"watch": watch.id, "delete_remote": 1}
            )
            assert updated.isError
            assert not store.backups.status(watch.id).delete_remote
            wrong_quota = await client.call_tool("storage_set_quota", {"limit_bytes": True})
            assert wrong_quota.isError
            assert store.admin.quota().limit_bytes is None

    asyncio.run(scenario())
