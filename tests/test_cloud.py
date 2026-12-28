import hashlib
import os
from dataclasses import replace
from urllib.parse import parse_qs, urlparse

import httpx
import pytest

from mcp_storage import Codec, Compression, Conflict, Invalid


def test_multipart_download_range_and_signature(factory, cloud):
    provider, client = cloud
    store = factory(s3=provider)
    data = os.urandom(10 * 1024**2)
    item = store.save("movie", data)
    assert item.codec == Codec.RAW
    assert store.read("movie", offset=8000000, length=200) == data[8000000:8000200]
    assert b"".join(store.iter_bytes("movie")) == data
    link = store.signed_url("movie", seconds=123)
    assert parse_qs(urlparse(link).query)["X-Amz-Expires"] == ["123"]
    response = httpx.get(link, headers={"Range": "bytes=17-42"})
    import asyncio

    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session

    from mcp_storage.tools import register_storage_tools

    async def share():
        host = FastMCP("cloud")
        register_storage_tools(host, store)
        async with create_connected_server_and_client_session(host) as client:
            shared = await client.call_tool("storage_share_file", {"path": "movie", "seconds": 60})
            assert not shared.isError
            assert parse_qs(urlparse(shared.structuredContent["url"]).query)["X-Amz-Expires"] == [
                "60"
            ]

    asyncio.run(share())
    assert response.status_code == 206 and response.content == data[17:43]
    with pytest.raises(Invalid):
        store.signed_url("movie", 3601)
    store.copy("movie", "duplicate")
    store.rename("duplicate", "copy")
    # Shared URLs use separate expiring payloads so each can be revoked independently.
    assert client.list_objects_v2(Bucket=provider.bucket)["KeyCount"] == 3
    text = b"transcript" * 10000
    store.save("log", text, compression=Compression.FAST)
    assert store.read("log") == text
    assert httpx.get(store.signed_url("log")).content == text


def test_scoped_s3_prefix_isolates_provider_keys_and_binds_the_catalog(factory, cloud):
    provider, client = cloud
    scoped = replace(provider, prefix="apps/pepite/jobs/one")
    store = factory(s3=scoped)
    store.save("source", b"video")
    objects = client.list_objects_v2(Bucket=provider.bucket)["Contents"]
    assert len(objects) == 1 and objects[0]["Key"].startswith(f"{scoped.prefix}/")
    assert store.read("source") == b"video"
    with pytest.raises(Conflict, match="Catalog provider"):
        factory(s3=replace(provider, prefix="apps/pepite/jobs/two"))


def test_cache_eviction_repair_and_stream_bypass(factory, cloud, tmp_path, monkeypatch):
    import sqlite3
    from contextlib import closing

    from mcp_storage.payload import Objects

    store = factory(s3=cloud[0], cache_bytes=8)
    for key in ["one", "two", "foo", "muchlarger"]:
        store.save(key, key.encode())
    fetch = Objects.stream
    requests = []

    def count(self, rec):
        requests.append(rec.info.path)
        yield from fetch(self, rec)

    monkeypatch.setattr(Objects, "stream", count)
    for key in ["one", "two", "one", "foo", "two", "muchlarger", "muchlarger"]:
        assert store.read(key) == key.encode()
    assert requests == ["one", "two", "foo", "two", "muchlarger", "muchlarger"]
    with closing(sqlite3.connect(next(tmp_path.glob("cache-*.sqlite3")))) as db, db:
        db.execute("UPDATE cache SET data=zeroblob(3)")
    assert store.read("two") == b"two" and requests[-1] == "two"
    assert store.clear_cache() == 2 and store.clear_cache() == 0


def test_backup_reuses_an_unchanged_cloud_original(factory, cloud, tmp_path, monkeypatch):
    from mcp_storage import backup
    from mcp_storage.backup import BackupOptions, snapshot
    from mcp_storage.payload import Objects

    store = factory(s3=cloud[0])
    data = b"private test transcript" * 100
    saved = store.save("transcript", data)
    options = BackupOptions(work_dir=tmp_path / "scratch", cache_bytes=len(data))

    def restic(root, *args, timeout=None):
        assert (root / "objects" / saved.sha256).read_bytes() == data
        return b'{"message_type":"summary","snapshot_id":"aaaaaaaa"}'

    monkeypatch.setattr(backup, "_restic", restic)
    snapshot(store, options=options)

    def unavailable(*args):
        raise AssertionError("Should reuse a verified cached original")

    monkeypatch.setattr(Objects, "stream", unavailable)
    assert snapshot(store, options=options) == "aaaaaaaa"


def test_hybrid_lifecycle_and_versioned_cleanup(factory, cloud, tmp_path, monkeypatch):
    import time

    provider, client = cloud
    client.put_bucket_versioning(
        Bucket=provider.bucket, VersioningConfiguration={"Status": "Enabled"}
    )
    data = b"recording" * 300000
    local = factory()
    f = local.save("audio", data, compression=Compression.ARCHIVE)
    local.close()
    store = factory(s3=provider, hybrid=True)
    file = next((tmp_path / "objects").glob("*/*"))
    with pytest.raises(Invalid):
        store.lifecycle.evict("audio")
    from mcp_storage.payload import Objects

    with monkeypatch.context() as m:

        def fail(*args):
            raise OSError("cloud offline")

        m.setattr(Objects, "upload", fail)
        with pytest.raises(OSError):
            store.lifecycle.offload("audio")
        assert file.exists() and not store.stat("audio").remote
    assert store.lifecycle.offload("audio").remote and not file.exists()
    assert store.read("audio", offset=1050001, length=555) == data[1050001:1050556]
    store.lifecycle.hydrate("audio")
    pinned = next((tmp_path / "replicas").glob("*/*"))
    assert pinned.read_bytes() == data
    with monkeypatch.context() as m:
        m.setattr(Objects, "part", fail)
        assert store.read("audio", offset=3, length=11) == data[3:14]
    assert b"".join(store.iter_bytes("audio")) == data
    store.lifecycle.evict("audio")
    assert not pinned.exists()
    store.save("alias", data, compression=Compression.NONE)
    first, second = [store.lifecycle.share("alias") for _ in range(2)]
    assert httpx.get(first.url).content == data
    store.lifecycle.revoke(first.share_id)
    assert httpx.get(first.url).status_code == 404
    assert httpx.get(second.url).content == data
    store.lifecycle.revoke(second.share_id)
    store.delete("alias", expected_sha256=f.sha256)
    assert store.read("audio", length=20) == data[:20]
    store.delete("audio", expected_sha256=f.sha256)
    later = time.time() + 3700
    monkeypatch.setattr(time, "time", lambda: later)
    assert store.collect() == 1
    result = client.list_object_versions(Bucket=provider.bucket)
    assert not result.get("Versions") and not result.get("DeleteMarkers")


def test_active_direct_upload_preserves_previously_signed_parts(factory, cloud, monkeypatch):
    import time
    from types import SimpleNamespace

    import sqlalchemy as sa

    from mcp_storage import transfers
    from mcp_storage.catalog import garbage

    clock = int(time.time())
    monkeypatch.setattr(
        transfers, "time", SimpleNamespace(time=lambda: clock, monotonic=time.monotonic)
    )
    provider, client = cloud
    store = factory(s3=provider, upload_idle_seconds=600)
    data = b"a" * (8 * 1024**2) + b"z"
    tx = store.transfers
    upload = tx.prepare("direct", len(data), hashlib.sha256(data).hexdigest(), direct=True)
    tx.sign_part(upload.id, 0)
    key = f"{store._space}/{upload.key(0)}"
    client.put_object(Bucket=provider.bucket, Key=key, Body=data[: upload.part_size])
    clock += 550
    tx.sign_part(upload.id, 1)
    renewed = tx.status(upload.id)
    assert renewed.upload.expires > upload.expires
    assert renewed.received == [0]
    with store._db.engine.connect() as c:
        deadline = c.scalar(sa.select(garbage.c.after).where(garbage.c.key == upload.key(0)))
    assert deadline >= renewed.upload.expires
    clock = upload.expires + 120
    assert tx.status(upload.id).received == [0]
    client.put_object(
        Bucket=provider.bucket, Key=f"{store._space}/{upload.key(1)}", Body=data[upload.part_size :]
    )
    assert tx.complete(upload.id).sha256 == upload.digest


@pytest.mark.parametrize("prefix", ["", "apps/direct"])
def test_direct_put(factory, cloud, prefix):
    import hashlib

    from mcp_storage import Conflict, Forbidden, Permission

    data = os.urandom(8 * 1024**2 + 5)
    provider = replace(cloud[0], prefix=prefix)
    store = factory(s3=provider)
    t = store.transfers
    digest = hashlib.sha256(data).hexdigest()
    with pytest.raises(Forbidden):
        factory(s3=provider, permissions=[Permission.WRITE]).transfers.prepare(
            "p", len(data), digest, direct=True
        )
    a = t.prepare("p", len(data), digest, direct=True)
    with pytest.raises(Conflict):
        t.complete(a.id)
    for i in [1, 0]:
        put = t.sign_part(a.id, i)
        if prefix:
            assert urlparse(put.url).path.startswith(f"/{provider.bucket}/{prefix}/")
        assert "content-length" in parse_qs(urlparse(put.url).query)["X-Amz-SignedHeaders"][0]
        part = data[a.part_size * i : a.part_size * (i + 1)]
        assert len(part) == put.length
        assert httpx.put(put.url, content=part).is_success
    assert t.status(a.id).received == [0, 1]
    assert t.complete(a.id).sha256 == digest
    assert b"".join(store.iter_bytes("p")) == data


@pytest.mark.parametrize("cloud_recovery", [False, True])
def test_complete_tool_catalog_and_export(factory, cloud, cloud_recovery, tmp_path):
    import asyncio

    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session

    from mcp_storage import StorageFeature
    from mcp_storage.tools import register_storage_tools

    app = FastMCP("full")
    s = factory(
        root=tmp_path / "store",
        s3=cloud[0],
        import_hosts=("files.example.org",),
        cloud_recovery=cloud_recovery,
    )
    if cloud_recovery:
        source = tmp_path / "outputs"
        source.mkdir()
        s.backups.register_directory("outputs", source)
    register_storage_tools(app, s, features=StorageFeature)
    names = [
        "list_files",
        "file_info",
        "save_file",
        "download_file",
        "copy_file",
        "rename_file",
        "archive_file",
        "restore_file",
        "delete_file",
        "update_file",
        "append_file",
        "read_text",
        "write_text",
        "exists",
        "set_metadata",
        "batch_operations",
        "create_directory",
        "move_directory",
        "copy_directory",
        "delete_directory",
        "tree",
        "directory_size",
        "prepare_upload",
        "upload_part",
        "sign_upload_part",
        "complete_upload",
        "abort_upload",
        "transfer_status",
        "import_url",
        "job_status",
        "list_jobs",
        "retry_job",
        "cancel_job",
        "discard_job_work",
        "run_pending_jobs",
        "export_file",
        "share_file",
        "revoke_share",
        "trash_file",
        "list_trash",
        "restore_trash",
        "empty_trash",
        "list_versions",
        "restore_version",
        "offload_file",
        "hydrate_file",
        "evict_file",
        "evict_files",
        "compress_file",
        "stats",
        "transfer_diagnostics",
        "get_quota",
        "set_quota",
        "clear_cache",
        "collect_garbage",
        "analyze_usage",
        "find_duplicates",
        "verify_integrity",
        "cleanup",
        "backup",
        "list_backups",
        "restore_backup",
        "backup_status",
        "verify_backup",
        "watch_status",
        "list_watches",
        "update_watch",
        "pause_watch",
        "resume_watch",
        "scan_watch",
        "unwatch",
        "run_pending_watches",
        "health",
    ]
    if cloud_recovery:
        import re
        from pathlib import Path

        names.extend(["audit_recovery", "repair_file", "watch_folder"])
        readme = (Path(__file__).parents[1] / "README.md").read_text()
        documented = [
            name
            for line in readme.splitlines()
            if re.match(r"^\| [A-Z_]+ \|", line)
            for name in re.findall(r"`(\w+)`", line.split("|")[2])
        ]
        assert sorted(documented) == sorted(names)
        assert f"{len(names)} suffixes" in readme
    content = b"test" * 10000
    f = s.save("media", content, compression=Compression.ARCHIVE)

    async def scenario():
        async with create_connected_server_and_client_session(app) as client:
            tools = {t.name: t for t in (await client.list_tools()).tools}
            assert set(tools) == {"storage_" + n for n in names}
            assert (await client.call_tool("storage_transfer_diagnostics", {})).structuredContent[
                "active"
            ] == 0
            assert tools["storage_import_url"].annotations.openWorldHint
            assert (
                await client.call_tool(
                    "storage_export_file", dict(path="media", expected_sha256="stale")
                )
            ).isError
            result = await client.call_tool(
                "storage_export_file", dict(path="media", expected_sha256=f.sha256)
            )
            link = result.structuredContent["download"]
            assert httpx.get(link["url"]).content == content
            assert not (
                await client.call_tool("storage_revoke_share", dict(share_id=link["share_id"]))
            ).isError
            assert httpx.get(link["url"]).status_code == 404

    asyncio.run(scenario())


def test_history_retries_publication_then_recovers_inert_receipts(
    factory, cloud, tmp_path, monkeypatch
):
    from mcp_storage import UploadOrigin
    from mcp_storage.cloud_tree import CloudTree
    from mcp_storage.jobs import JobState

    provider, _ = cloud
    store = factory(s3=provider, cloud_recovery=True)
    store.jobs.enable_history("workspace")
    source = tmp_path / "host-private-file"
    source.write_bytes(b"movie")
    origin = UploadOrigin("original", "etag", 123, True)
    transfer = store.jobs.enqueue_upload("backup", source, origin=origin)
    publish = CloudTree.write_record

    def fail_receipt(self, key, data, **kw):
        if "/operations/v1/jobs/" in key:
            assert b"host-private-file" not in data
            raise ConnectionError("interrupted")
        return publish(self, key, data, **kw)

    with monkeypatch.context() as change:
        change.setattr(CloudTree, "write_record", fail_receipt)
        assert store.jobs.run_pending()[0].state == JobState.WAITING
    store.jobs.retry(transfer.id)
    (done,) = store.jobs.run_pending()
    assert done.state == JobState.DONE
    assert store.jobs.latest_upload("original") == (done, origin)
    from contextlib import closing

    from mcp_storage import Storage

    with closing(
        Storage(tmp_path / "cold", namespace=store._space, s3=provider, cloud_recovery=True)
    ) as cold:
        cold.jobs.enable_history("workspace")
        assert cold.jobs.latest_upload("original") == (done, origin)
        assert cold.jobs.status(transfer.id).sha256 == done.sha256
        with pytest.raises(Conflict):
            cold.jobs.retry(transfer.id)
        assert cold.jobs.run_pending() == []
