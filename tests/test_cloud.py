import os
from urllib.parse import parse_qs, urlparse

import boto3
import httpx
import pytest
from moto.server import ThreadedMotoServer

from mcp_storage import S3, Codec, Compression, Invalid


@pytest.fixture
def cloud():
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    try:
        _, port = server.get_host_and_port()
        endpoint = f"http://127.0.0.1:{port}"
        provider = S3("testing", "us-east-1", endpoint, "test", "test")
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
    assert response.status_code == 206 and response.content == data[17:43]
    with pytest.raises(Invalid):
        store.signed_url("movie", 3601)
    store.copy("movie", "duplicate")
    store.rename("duplicate", "copy")
    assert client.list_objects_v2(Bucket=provider.bucket)["KeyCount"] == 1
    text = b"transcript" * 10000
    store.save("log", text, compression=Compression.FAST)
    assert store.read("log") == text
    with pytest.raises(Invalid):
        store.signed_url("log")
