import os
import socket
from urllib.parse import parse_qs, urlparse
from uuid import uuid4

import boto3
import httpx
import pytest
from moto.server import ThreadedMotoServer

from mcp_storage import S3, Codec, Compression, Invalid


@pytest.fixture
def cloud():
    # Fail immediately if a restricted runner cannot create a loopback socket.
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    try:
        _, port = server.get_host_and_port()
        endpoint = f"http://127.0.0.1:{port}"
        provider = S3("test-" + uuid4().hex, "us-east-1", endpoint, "test", "test")
        client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            region_name="us-east-1",
            aws_access_key_id="test",
            aws_secret_access_key="test",
        )
        client.create_bucket(Bucket=provider.bucket)
        yield provider, client
    finally:
        server.stop()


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
            shared = await client.call_tool("share_file", {"path": "movie", "seconds": 60})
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


def test_direct_put(factory, cloud):
    import hashlib

    from mcp_storage import Conflict, Forbidden, Permission

    data = os.urandom(8 * 1024**2 + 5)
    store = factory(s3=cloud[0])
    t = store.transfers
    digest = hashlib.sha256(data).hexdigest()
    with pytest.raises(Forbidden):
        factory(s3=cloud[0], permissions=[Permission.WRITE]).transfers.prepare(
            "p", len(data), digest, direct=True
        )
    a = t.prepare("p", len(data), digest, direct=True)
    with pytest.raises(Conflict):
        t.complete(a.id)
    for i in [1, 0]:
        put = t.sign_part(a.id, i)
        assert "content-length" in parse_qs(urlparse(put.url).query)["X-Amz-SignedHeaders"][0]
        part = data[a.part_size * i : a.part_size * (i + 1)]
        assert len(part) == put.length
        assert httpx.put(put.url, content=part).is_success
    assert t.status(a.id).received == [0, 1]
    assert t.complete(a.id).sha256 == digest
    assert b"".join(store.iter_bytes("p")) == data
