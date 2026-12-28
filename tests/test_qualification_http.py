"""Exercise range retries, HTTP cooldown and resource changes on a loopback S3 provider."""

import hashlib
import random
import time
from dataclasses import replace
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from socket import SHUT_WR
from tempfile import TemporaryDirectory
from threading import Lock, Thread
from urllib.parse import urlsplit
from uuid import uuid4

import pytest

from mcp_storage import Compression, Storage, TransferEnvironment
from mcp_storage.adaptive import MIB

original = random.Random(137).randbytes(12 * MIB + 9)
digest = hashlib.sha256(original).hexdigest()


def scenario(provider, flow, status=None, cuts=0, mixed=False, lost=None):
    with TemporaryDirectory(prefix="mcs-wire-") as name:
        root = Path(name)
        upstream = urlsplit(provider.endpoint)
        phase = {
            "armed": False,
            "failures": 0,
            "offsets": [],
            "times": [],
            "count": 0,
            "peak": 0,
            "active": 0,
            "fault_at": None,
            "lost_bytes": 0,
            "dropped_ack": False,
        }
        lock = Lock()
        env = TransferEnvironment(processors=8, memory_bytes=112 * MIB, route="fast")
        pressure = TransferEnvironment(
            processors=1,
            memory_bytes=12 * MIB,
            route="constrained",
            metered=True,
            power_limited=True,
        )

        def dynamic_env():
            return pressure if mixed and 3 <= phase["count"] < 25 else env

        class Proxy(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def proxy(self):
                upload = self.command == "PUT" and "partNumber=" in self.path
                download = self.command == "GET" and bool(self.headers.get("Range"))
                active = phase["armed"] and (
                    upload
                    if flow == "upload"
                    else download
                    if flow == "download"
                    else download or self.command == "PUT"
                )
                if active:
                    with lock:
                        phase["active"] += 1
                        phase["peak"] = max(phase["peak"], phase["active"])
                try:
                    self._proxy(active, download)
                finally:
                    if active:
                        with lock:
                            phase["active"] -= 1

            def _proxy(self, active, is_range):
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length)
                index = 0
                if active:
                    with lock:
                        phase["count"] += 1
                        index = phase["count"]
                        if is_range:
                            phase["offsets"].append(self.headers["Range"])
                        if index == 1 and status:
                            phase["failures"] += 1
                            phase["fault_at"] = time.monotonic()
                        elif phase["fault_at"] is not None:
                            phase["times"].append(round(time.monotonic() - phase["fault_at"], 3))
                    if index == 1 and status:
                        self.send_response(status)
                        self.send_header("Content-Length", "0")
                        self.send_header("Retry-After", "3")
                        self.send_header("Connection", "close")
                        self.end_headers()
                        self.close_connection = True
                        return
                    if mixed:
                        time.sleep(0.35 if index % 5 == 0 else 0.06)
                c = HTTPConnection(upstream.hostname, upstream.port, timeout=20)
                try:
                    c.request(self.command, self.path, body, dict(self.headers.items()))
                    r = c.getresponse()
                    data = r.read()
                    after_part = (
                        lost == "part" and self.command == "PUT" and "partNumber=" in self.path
                    )
                    after_complete = (
                        lost == "complete" and self.command == "POST" and "uploadId=" in self.path
                    )
                    if phase["armed"] and (after_part or after_complete) and r.status == 200:
                        with lock:
                            drop = not phase["dropped_ack"]
                            phase["dropped_ack"] = True
                        if drop:
                            self.close_connection = True
                            self.connection.shutdown(SHUT_WR)
                            return
                    self.send_response(r.status)
                    for key, value in r.getheaders():
                        if key.lower() not in (
                            "connection",
                            "transfer-encoding",
                            "date",
                            "server",
                        ):
                            self.send_header(key, value)
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.close_connection = True
                    if self.command == "HEAD":
                        return
                    if active and is_range and index <= cuts and len(data) > MIB:
                        phase["failures"] += 1
                        phase["lost_bytes"] += MIB
                        self.wfile.write(data[:MIB])
                        self.wfile.flush()
                        self.connection.shutdown(SHUT_WR)
                        return
                    self.wfile.write(data)
                finally:
                    c.close()

            do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = proxy

        server = ThreadingHTTPServer(("127.0.0.1", 0), Proxy)
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        cfg = replace(provider, endpoint=f"http://127.0.0.1:{server.server_port}")
        store = None
        try:
            store = Storage(
                root / "store",
                namespace="wire-" + uuid4().hex,
                s3=cfg,
                transfer_environment=dynamic_env,
            )
            source = root / "original"
            source.write_bytes(original)
            dest = root / "result"
            if flow == "download":
                store.save("video", original, compression=Compression.NONE)
                job = store.jobs.enqueue_download("video", dest)
            else:
                job = store.jobs.enqueue_upload("video", source, compression=Compression.NONE)
            if mixed:
                for i in range(24):
                    p = root / f"small-{i}"
                    p.write_bytes(random.Random(i).randbytes(131072 * (1 + i % 6)))
                    store.jobs.enqueue_upload(p.name, p, compression=Compression.NONE)
                store.save("on-server", b"remote" * MIB, compression=Compression.FAST)
                store.jobs.enqueue_download("on-server", root / "also-restored")
            phase["armed"] = True
            start = time.monotonic()
            results = store.jobs.run_pending()
            first = store.jobs.status(job.id)
            first_requests = list(phase["offsets"])
            if first.state == "waiting":
                phase["offsets"].clear()
                store.jobs.retry(job.id)
                store.jobs.run_pending()
            last = store.jobs.status(job.id)
            phase["armed"] = False
            final_bytes = (
                dest.read_bytes() if flow == "download" else b"".join(store.iter_bytes("video"))
            )
            assert last.state == "done" and hashlib.sha256(final_bytes).hexdigest() == digest
            info = store.admin.transfer_diagnostics()
            if mixed:
                assert (root / "also-restored").read_bytes() == b"remote" * MIB
                assert all(row.state == "done" for row in results)
                assert all(
                    (root / f"small-{i}").read_bytes() == store.read(f"small-{i}")
                    for i in range(24)
                )
            return {
                "direction": flow,
                "status_injected": status,
                "cut_count": cuts,
                "mixed": mixed,
                "lost_ack": lost,
                "ack_actually_dropped": phase["dropped_ack"],
                "sizes_preserved": True,
                "first_state": str(first.state),
                "first_confirmed": first.confirmed,
                "first_ranges": first_requests[:8],
                "after_first_ranges": phase["offsets"][:8],
                "time_to_first_retry": phase["times"][0] if phase["times"] else None,
                "resource_generations": info.generation,
                "peak_http": phase["peak"],
                "requests": phase["count"],
                "attempted_faults": phase["failures"],
                "seconds": round(time.monotonic() - start, 3),
            }
        finally:
            if store is not None:
                store.close()
            server.shutdown()
            server.server_close()
            thread.join()


@pytest.mark.parametrize("cuts", [1, 3])
def test_interrupted_http_body_continues_at_the_next_byte(cloud, cuts):
    result = scenario(cloud[0], "download", cuts=cuts)
    assert result["attempted_faults"] == cuts
    assert result["first_ranges"][1].startswith("bytes=1048576-")
    if result["first_state"] == "waiting":
        assert result["after_first_ranges"] and not result["after_first_ranges"][0].startswith(
            "bytes=0-"
        )


@pytest.mark.parametrize("status", [429, 503])
@pytest.mark.parametrize("flow", ["upload", "download"])
def test_http_retry_after_is_respected(cloud, flow, status):
    result = scenario(cloud[0], flow, status=status)
    assert result["attempted_faults"] == 1
    assert result["time_to_first_retry"] >= 2.9


@pytest.mark.parametrize("missing", ["part", "complete"])
def test_multipart_confirmation_lost_after_provider_commit(cloud, missing):
    result = scenario(cloud[0], "upload", lost=missing)
    assert result["ack_actually_dropped"]
    if missing == "complete":
        assert result["requests"] == 2, "Confirmed parts should not be uploaded again"


def test_overlapping_uploads_and_download_survive_resource_and_route_changes(cloud):
    result = scenario(cloud[0], "mixed", mixed=True)
    assert result["resource_generations"] >= 2


def test_previous_multipart_ranges_are_copied_on_provider(factory, cloud, monkeypatch):
    from mcp_storage import multipart

    store = factory(s3=cloud[0], cloud_recovery=True)
    data = random.Random(127).randbytes(13 * MIB)
    original = store.save("video", data, compression=Compression.NONE)
    first = store.admin.transfer_diagnostics()
    assert first.sent_bytes == len(data)
    assert first.confirmed_upload_bytes == len(data)
    changed = b"x" + data[1:]
    calls = []
    send = multipart._send

    def track(client, **kw):
        calls.append(kw["ContentLength"])
        return send(client, **kw)

    monkeypatch.setattr(multipart, "_send", track)
    store.save("video", changed, compression=Compression.NONE, replace_sha256=original.sha256)
    after = store.admin.transfer_diagnostics()
    assert calls == [5 * MIB]
    assert after.sent_bytes - first.sent_bytes == sum(calls)
    assert after.reused_bytes - first.reused_bytes >= len(changed) - sum(calls)
    assert store.admin.verify("video")["sha256"] == hashlib.sha256(changed).hexdigest()
