import os
import socket
from uuid import uuid4

import boto3
import pytest
from moto.server import ThreadedMotoServer

from mcp_storage import S3, Storage


@pytest.fixture(params=["sqlite", "postgres"] if os.getenv("MCS_TEST_POSTGRES") else ["sqlite"])
def db_url(request):
    return os.environ["MCS_TEST_POSTGRES"] if request.param == "postgres" else None


@pytest.fixture
def factory(tmp_path, db_url):
    opened = []
    name = "test-" + uuid4().hex

    def make(space=name, *, root=None, **options):
        s = Storage(
            tmp_path if root is None else root,
            namespace=space,
            database_url=db_url,
            **options,
        )
        opened.append(s)
        return s

    yield make
    for s in opened:
        s.close()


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
