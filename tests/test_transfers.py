import hashlib
import io
import socket
from unittest.mock import MagicMock

import pytest

from mcp_storage import Conflict, Forbidden, IntegrityError, Invalid, Missing, Permission
from mcp_storage.model import QuotaExceeded
from mcp_storage.transfers import State


def digest(data):
    return hashlib.sha256(data).hexdigest()


def test_resumable(factory):
    body = b"abc" * 200000
    store = factory(quota_bytes=len(body))
    upload = store.transfers.prepare("media", len(body), digest(body))
    assert store.admin.quota().available_bytes == 0
    with pytest.raises(QuotaExceeded):
        store.save("other", b"x")
    with pytest.raises(QuotaExceeded):
        store.transfers.prepare("other", 1, digest(b"x"))
    store.transfers.put(upload.id, 2, body[upload.part_size * 2 :])
    with pytest.raises(Conflict):
        store.transfers.complete(upload.id)
    assert not store.exists("media")
    store.close()
    with pytest.raises(Missing):
        factory(space="other-" + upload.id).transfers.status(upload.id)
    s = factory()
    t = s.transfers
    assert t.status(upload.id).received == [2]
    assert t.status(upload.id, limit=1).next_position == 1
    for pos in (1, 0, 1):
        t.put(upload.id, pos, body[pos * upload.part_size : (pos + 1) * upload.part_size])
    with pytest.raises(Conflict):
        t.put(upload.id, 1, b"x" * upload.part_size)
    assert t.complete(upload.id) == t.complete(upload.id)
    assert s.read("media") == body
    assert s.admin.quota().reserved_bytes == 0
    assert s.admin.quota().used_bytes == len(body)
    assert t.status(upload.id).upload.state == State.COMPLETED
    with pytest.raises(Conflict):
        t.abort(upload.id)


def test_failed_digest_cancel_expiry_and_permissions(factory, monkeypatch):
    s = factory()
    t = s.transfers
    a = t.prepare("media", 3, digest(b"yes"))
    t.put(a.id, 0, b"not")
    with pytest.raises(IntegrityError):
        t.complete(a.id)
    assert not s.exists(a.path)
    t.abort(a.id)
    assert t.status(a.id).upload.state == State.ABORTED
    assert s.admin.quota().reserved_bytes == 0
    t.prepare("expired", 10, digest(b""))
    with pytest.raises(Forbidden):
        factory(permissions=[Permission.READ]).transfers.prepare("media", 0, digest(b""))
    with pytest.raises(Invalid):
        t.prepare("media", 3, digest(b"yes"), direct=True)
    monkeypatch.setattr("time.time", lambda: a.expires + 100)
    assert s.admin.cleanup()["transfers"] == 2
    assert s.admin.quota().reserved_bytes == 0


def test_import(factory, monkeypatch):
    s = factory(import_hosts=["files.example.org"])
    url = "https://files.example.org/upload?token=redacted"

    def fetch(uri):
        return s.transfers.import_url("image", uri, 3, digest(b"img"))

    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **kw: [(0, 0, 0, 0, ("127.0.0.1", 443))])
    for uri in (
        url,
        "https://other.invalid",
        "https://user:pass@files.example.org",
        "http://files.example.org",
        "https://files.example.org:8000",
    ):
        with pytest.raises(Invalid, match="public|configured"):
            fetch(uri)
    conn = MagicMock()
    monkeypatch.setattr("mcp_storage.transfers._connect", lambda *_: (conn, "/upload"))
    response = conn.getresponse.return_value.__enter__.return_value
    response.status = 302
    with pytest.raises(Invalid):
        fetch(url)
    response.status = 200
    response.length = None
    for data in (b"im", b"imgg", b"bad"):
        response.read = io.BytesIO(data).read
        with pytest.raises(IntegrityError):
            fetch(url)
        assert not s.exists("image")
    response.read = io.BytesIO(b"img").read
    assert fetch(url).sha256 == digest(b"img")
