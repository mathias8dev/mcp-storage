"""Exercise the actual SDK and wire clients with a file-backed, local S3 test server."""

import hashlib
import os
import random
import re
import shutil
import time
from contextlib import contextmanager
from dataclasses import replace
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock, Thread
from urllib.parse import parse_qs, urlsplit
from xml.etree import ElementTree as XML

import pytest

from mcp_storage import (
    Compression,
    EncryptionPolicy,
    LocalKeyProvider,
    RangeFingerprint,
    RangeSource,
    Storage,
    TransferEnvironment,
    multipart,
)
from mcp_storage.adaptive import MIB
from mcp_storage.encryption import FRAME_OVERHEAD


def exercise(size, root, provider, monkeypatch, encrypted, *, ranged=False):
    wire_size = size + (size + MIB - 1) // MIB * FRAME_OVERHEAD if encrypted else size
    policy = (
        EncryptionPolicy(LocalKeyProvider({"test-key": b"t" * 32}), "test-key")
        if encrypted
        else None
    )
    if shutil.disk_usage(root).free < wire_size + size + 8 * 1024 * MIB:
        pytest.fail("Insufficient scratch space. Use --basetemp on a volume with enough space.")
    original = root / "original"
    with original.open("wb") as file:
        for offset in range(0, size, 64 * MIB):
            file.seek(offset)
            file.write(random.Random(offset).randbytes(min(64 * 1024, size - offset)))
        file.truncate(size)

    payload = root / "received"
    payload.touch()
    lock = Lock()
    state = {
        "key": None,
        "published": False,
        "parts": {},
        "listed": 0,
        "reads": 0,
        "served_bytes": 0,
    }

    def environment():
        return TransferEnvironment(processors=8, memory_bytes=256 * MIB)

    probe = Storage(root / "unit", namespace="probe", transfer_environment=environment)
    unit = probe._pool.part_size(wire_size)
    probe.close()
    endpoint = urlsplit(provider.endpoint)

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def respond(self, status, data=b"", length=None, **headers):
            self.send_response(status)
            self.send_header("Content-Length", str(len(data) if length is None else length))
            self.send_header("Connection", "close")
            for key, value in headers.items():
                self.send_header(key.replace("_", "-"), str(value))
            self.end_headers()
            self.close_connection = True
            if self.command != "HEAD" and data:
                self.wfile.write(data)

        def xml(self, name, fields, parts=()):
            doc = XML.Element(name, xmlns="http://s3.amazonaws.com/doc/2006-03-01/")
            for field, value in fields.items():
                XML.SubElement(doc, field).text = str(value)
            for number, (etag, length) in parts:
                part = XML.SubElement(doc, "Part")
                for field, value in {
                    "PartNumber": number,
                    "ETag": etag,
                    "Size": length,
                }.items():
                    XML.SubElement(part, field).text = str(value)
            self.respond(200, XML.tostring(doc), Content_Type="application/xml")

        def forward(self, body):
            connection = HTTPConnection(endpoint.hostname, endpoint.port, timeout=30)
            try:
                connection.request(self.command, self.path, body, dict(self.headers.items()))
                response = connection.getresponse()
                headers = {
                    k: v
                    for k, v in response.getheaders()
                    if k.lower()
                    not in {
                        "connection",
                        "transfer-encoding",
                        "server",
                        "date",
                        "content-length",
                        "status",
                    }
                }
                length = (
                    int(response.getheader("Content-Length", "0"))
                    if self.command == "HEAD"
                    else None
                )
                self.respond(response.status, response.read(), length, **headers)
            finally:
                connection.close()

        def serve(self):
            parsed = urlsplit(self.path)
            query = parse_qs(parsed.query, keep_blank_values=True)
            if self.command == "POST" and "uploads" in query:
                state["key"] = parsed.path
                self.xml("InitiateMultipartUploadResult", {"UploadId": "isolated-upload"})
                return
            if parsed.path != state["key"]:
                self.forward(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
                return
            if self.command == "PUT" and "partNumber" in query:
                number = int(query["partNumber"][0])
                offset = (number - 1) * unit
                length = int(self.headers["Content-Length"])
                assert length == min(unit, wire_size - offset), (number, length, unit)
                checksum = hashlib.md5(usedforsecurity=False)
                with payload.open("r+b", buffering=0) as file:
                    file.seek(offset)
                    left = length
                    while left:
                        chunk = self.rfile.read(min(left, MIB))
                        if not chunk:
                            return
                        checksum.update(chunk)
                        if chunk.count(0) == len(chunk):
                            file.seek(len(chunk), os.SEEK_CUR)
                        else:
                            file.write(chunk)
                        left -= len(chunk)
                tag = '"' + checksum.hexdigest() + '"'
                with lock:
                    state["parts"][number] = tag, length
                self.respond(200, ETag=tag)
                return
            if self.command == "GET" and "uploadId" in query:
                marker = int(query.get("part-number-marker", ["0"])[0])
                available = [(n, v) for n, v in sorted(state["parts"].items()) if n > marker]
                page = available[:1000]
                state["listed"] += 1
                self.xml(
                    "ListPartsResult",
                    {
                        "PartNumberMarker": marker,
                        "NextPartNumberMarker": page[-1][0] if page else marker,
                        "IsTruncated": str(len(available) > len(page)).lower(),
                    },
                    page,
                )
                return
            if self.command == "POST" and "uploadId" in query:
                request = XML.fromstring(self.rfile.read(int(self.headers["Content-Length"])))
                seen = []
                for part in request.findall(".//{*}Part"):
                    number = int(part.findtext("{*}PartNumber"))
                    assert part.findtext("{*}ETag") == state["parts"][number][0]
                    seen.append(number)
                assert seen == list(range(1, (wire_size + unit - 1) // unit + 1))
                with payload.open("r+b") as file:
                    file.truncate(wire_size)
                state["published"] = True
                self.xml("CompleteMultipartUploadResult", {"ETag": "complete"})
                return
            if not state["published"]:
                self.respond(404)
                return
            selected = self.headers.get("Range")
            start, stop = 0, wire_size - 1
            headers = {"Accept_Ranges": "bytes", "ETag": '"complete"'}
            if selected:
                match = re.fullmatch(r"bytes=(\d+)-(\d*)", selected)
                assert match is not None
                start = int(match[1])
                stop = int(match[2]) if match[2] else wire_size - 1
                stop = min(stop, wire_size - 1)
                headers["Content_Range"] = f"bytes {start}-{stop}/{wire_size}"
            length = stop - start + 1
            self.respond(206 if selected else 200, length=length, **headers)
            if self.command == "GET":
                with lock:
                    state["reads"] += 1
                    state["served_bytes"] += length
                with payload.open("rb") as file:
                    self.connection.sendfile(file, offset=start, count=length)

        do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = serve

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    cfg = replace(provider, endpoint=f"http://127.0.0.1:{server.server_port}")

    original_stamp = original.stat()

    class TestSource:
        def fingerprint(self, block_size):
            digest, blocks = hashlib.sha256(), []
            with original.open("rb") as file:
                for block in iter(lambda: file.read(block_size), b""):
                    digest.update(block)
                    blocks.append(hashlib.sha256(block).hexdigest())
            return RangeFingerprint(digest.hexdigest(), tuple(blocks))

        @contextmanager
        def open(self, offset, length):
            assert 0 <= offset < size and length <= size - offset
            with original.open("rb") as file:
                file.seek(offset)
                yield file

        def verify(self):
            current = original.stat()
            assert (current.st_ino, current.st_size, current.st_ctime_ns) == (
                original_stamp.st_ino,
                original_stamp.st_size,
                original_stamp.st_ctime_ns,
            )

    def reopen(path):
        store = Storage(
            path,
            namespace="large-test",
            s3=cfg,
            cloud_recovery=True,
            encryption=policy,
            transfer_environment=environment,
        )
        if ranged:
            store.jobs.register_range_source("qualification", lambda source: TestSource())
        return store

    start = time.monotonic()
    store = None
    send = multipart._send
    interrupted = False

    def cut(client, **options):
        nonlocal interrupted
        number = options["PartNumber"]
        if not interrupted and number > (wire_size // unit) // 2:
            interrupted = True
            raise OSError("Injected multipart interruption")
        return send(client, **options)

    try:
        store = reopen(root / "sdk")
        if ranged:
            job = store.jobs.enqueue_upload(
                "video", RangeSource("qualification", "video", "fixture-version", size)
            )

            def staging_forbidden(*args, **kwargs):
                pytest.fail("A range upload must not encode or spool on the gateway")

            monkeypatch.setattr("mcp_storage.storage.working_copy", staging_forbidden)
        else:
            job = store.jobs.enqueue_upload("video", original, compression=Compression.NONE)
        monkeypatch.setattr(multipart, "_send", cut)
        (first,) = store.jobs.run_pending()
        print(
            "interrupted",
            first.state,
            first.confirmed,
            first.error,
            "unit",
            unit,
            flush=True,
        )
        assert first.state == "waiting" and not store.exists("video")
        if ranged:
            files = (path for path in (root / "sdk").rglob("*") if path.is_file())
            assert sum(path.stat().st_size for path in files) < 64 * MIB
        acknowledged = len(state["parts"])
        store.close()
        monkeypatch.setattr(multipart, "_send", send)
        store = reopen(root / "sdk")
        store.jobs.retry(job.id)
        (second,) = store.jobs.run_pending()
        print(
            "resumed",
            second.state,
            second.confirmed,
            second.error,
            "list_parts_pages",
            state["listed"],
            "registered_parts",
            acknowledged,
            "seconds",
            round(time.monotonic() - start, 2),
            flush=True,
        )
        assert second.state == "done" and second.confirmed == size
        assert state["listed"] == (acknowledged + 999) // 1000
        assert store.admin.transfer_diagnostics().reused_bytes >= first.confirmed
        store.close()
        reads = state["reads"]
        store = reopen(root / "cold")
        assert state["reads"] == reads
        info = store.stat("video")
        assert info.size == size and info.stored_size == wire_size
        delivered = state["served_bytes"]
        with original.open("rb") as source:
            offset = 2 * MIB - 13
            source.seek(offset)
            assert store.read("video", offset=offset, length=83) == source.read(83)
        assert 0 < state["served_bytes"] - delivered <= 3 * MIB
        print("cold_catalog", info.size, round(time.monotonic() - start, 2), flush=True)
        target = root / "restored"
        store.download("video", target)
        with original.open("rb") as a, target.open("rb") as b:
            assert (
                hashlib.file_digest(a, "sha256").hexdigest()
                == hashlib.file_digest(b, "sha256").hexdigest()
                == info.sha256
            )
        print(
            "verified_full_restore",
            size,
            round(time.monotonic() - start, 2),
            flush=True,
        )
    finally:
        multipart._send = send
        if store is not None:
            store.close()
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.parametrize(
    "size",
    [
        pytest.param(32 * MIB + 1, id="32-mib"),
        pytest.param(
            20 * 1024 * MIB + 1,
            id="20-gib",
            marks=pytest.mark.skipif(
                os.getenv("MCS_RUN_LARGE") != "1",
                reason="Enable MCS_RUN_LARGE=1 for the 20 GiB case",
            ),
        ),
    ],
)
@pytest.mark.parametrize("encrypted", [False, True], ids=["clear", "encrypted"])
def test_multipart_interruption_cold_catalog_and_exact_restore(
    cloud, tmp_path, monkeypatch, size, encrypted
):
    with TemporaryDirectory(dir=tmp_path) as folder:
        exercise(size, Path(folder), cloud[0], monkeypatch, encrypted)


@pytest.mark.parametrize(
    "size",
    [
        pytest.param(32 * MIB + 1, id="32-mib"),
        pytest.param(
            30 * 1024 * MIB,
            id="30-gib",
            marks=pytest.mark.skipif(
                os.getenv("MCS_RUN_LARGE") != "1",
                reason="Enable MCS_RUN_LARGE=1 for the 30 GiB case",
            ),
        ),
    ],
)
def test_ranged_source_resumes_and_restores_without_payload_staging(
    cloud, tmp_path, monkeypatch, size
):
    with TemporaryDirectory(dir=tmp_path) as folder:
        exercise(size, Path(folder), cloud[0], monkeypatch, encrypted=False, ranged=True)
