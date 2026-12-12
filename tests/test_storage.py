import hashlib
import io
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from mcp_storage import (
    S3,
    Codec,
    Compression,
    Conflict,
    Forbidden,
    IntegrityError,
    Invalid,
    Missing,
    Permission,
)
from mcp_storage.payload import Objects


@pytest.mark.parametrize(
    ("policy", "codec"),
    [
        (Compression.NONE, Codec.RAW),
        (Compression.AUTO, Codec.ZSTD),
        (Compression.FAST, Codec.ZSTD),
        (Compression.ARCHIVE, Codec.XZ),
    ],
)
def test_round_trip_restart_ranges_and_download(factory, tmp_path, policy, codec):
    s = factory()
    payload = b"hello world\n" * 200000
    f = s.save("books/été", io.BytesIO(payload), compression=policy)
    assert f.sha256 == hashlib.sha256(payload).hexdigest() and f.codec == codec
    s.close()
    s = factory()
    assert s.read(f.path, offset=1048572, length=15) == payload[1048572:1048587]
    assert s.read(f.path, offset=len(payload)) == b""
    assert b"".join(s.iter_bytes(f.path)) == payload
    out = tmp_path / "destination"
    assert s.download(f.path, out) == f and out.read_bytes() == payload
    with pytest.raises(FileExistsError):
        s.download(f.path, out)
    with pytest.raises(Invalid):
        s.signed_url(f.path)
    with pytest.raises(Invalid):
        s.read(f.path, length=9 * 1024**2)


def test_pagination_literals_and_paths(factory):
    s = factory()
    for path in ["a/b/c", "a/b/d", "a/é", "x", "A/b", "r%/u_", "a/y"]:
        s.save(path, b"")
    page = s.list_files(limit=2)
    assert page.directories == ["A", "a"]
    assert s.list_files(cursor=page.next_cursor).directories == ["r%"]
    assert s.list_files("a").directories == ["a/b"]
    assert {f.path for f in s.list_files("a", search="b/").files} == {"a/b/c", "a/b/d"}
    assert [f.path for f in s.list_files(search="%/u_").files] == ["r%/u_"]
    for bad in ["a", "x/new", "a/b", "x"]:
        with pytest.raises(Conflict):
            s.save(bad, b"")
    with pytest.raises(Invalid):
        s.list_files(limit=0)
    assert s.read("x") == b""


def test_lifecycle_and_dedup(factory, tmp_path, monkeypatch):
    s = factory()
    f = s.save("v1", b"data" * 10000)
    other = s.save("v2", b"data" * 10000, compression=Compression.NONE)
    assert other.codec == f.codec
    s.copy("v1", "v3")
    s.rename("v3", "collection/v4")
    with pytest.raises(Missing):
        s.stat("v3")
    assert s.archive("v2").archived
    assert s.list_files(archived=True).files == [s.stat("v2")]
    assert not s.restore("v2").archived
    assert len(list((tmp_path / "objects").glob("*/*"))) == 1
    s.delete("v1", expected_sha256=f.sha256)
    s.delete("v2", expected_sha256=f.sha256)
    assert s.collect() == 0
    assert s.read("collection/v4") == b"data" * 10000
    s.delete("collection/v4", expected_sha256=f.sha256)
    assert s.collect() == 0
    later = time.time() + 3700
    monkeypatch.setattr(time, "time", lambda: later)
    assert s.collect() == 1
    assert not list((tmp_path / "objects").glob("*/*"))


def test_replace_is_conditional(factory):
    s = factory()
    f = s.save("p", b"first")
    assert s.save("p", b"first", replace_sha256=f.sha256) == f
    updated = s.save("p", b"second", replace_sha256=f.sha256)
    with pytest.raises(Conflict):
        s.save("p", b"late", replace_sha256=f.sha256)
    with pytest.raises(Conflict):
        s.delete("p", expected_sha256=f.sha256)
    assert s.read("p") == b"second"
    s.archive("p")
    with pytest.raises(Conflict):
        s.save("p", b"value", replace_sha256=updated.sha256)


def test_confidentiality_and_provider_binding(factory):
    writer = factory()
    f = writer.save("private", b"original")
    with pytest.raises(Missing):
        factory(space="other-" + f.sha256[:12]).stat("private")
    limited = factory(permissions=[Permission.READ])
    assert limited.read("private") == b"original"
    for action in (
        lambda: limited.save("new", b""),
        lambda: limited.signed_url("private"),
        lambda: limited.rename("private", "renamed"),
        lambda: limited.delete("private", expected_sha256=f.sha256),
        lambda: limited.collect(),
        lambda: factory(permissions=[]).list_files(),
    ):
        with pytest.raises(Forbidden):
            action()
    with pytest.raises(Conflict):
        factory(s3=S3("bucket", "r", "https://s3.example.org", "fake", "fake"))


def test_corrupt_content_never_publishes_download(factory, tmp_path):
    s = factory()
    s.save("object", b"original")
    next((tmp_path / "objects").glob("*/*")).write_bytes(b"modified")
    with pytest.raises(IntegrityError):
        s.download("object", tmp_path / "out")
    assert not (tmp_path / "out").exists()


def test_lost_upload_and_failed_collection_are_recoverable(factory, monkeypatch):
    s = factory()
    old = s.save("value", b"first")
    upload = Objects.upload

    def fail_upload(*args):
        upload(*args)
        raise OSError("interrupted")

    monkeypatch.setattr(Objects, "upload", fail_upload)
    with pytest.raises(OSError):
        s.save("value", b"next", replace_sha256=old.sha256)
    assert s.read("value") == b"first"
    later = time.time() + 87000
    monkeypatch.setattr(time, "time", lambda: later)
    with monkeypatch.context() as patch:

        def fail_delete(*args):
            raise OSError("provider unavailable")

        patch.setattr(Objects, "remove", fail_delete)
        with pytest.raises(OSError):
            s.collect()
    assert s.collect() == 1 and s.collect() == 0


def test_concurrent_names(factory):
    stores = [factory() for _ in range(4)]

    def create(i):
        try:
            return stores[i].save("one", bytes([i])).sha256
        except Conflict:
            return None

    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(create, range(4)))
        assert [x for x in results if x] == [stores[0].stat("one").sha256]
        copies = list(pool.map(lambda i: stores[i].save(str(i), b"same"), range(4)))
        assert len({c.sha256 for c in copies}) == 1


def test_directory_prefix_is_literal_and_case_sensitive(factory):
    store = factory()
    for path in ["a0", "a.", "A/x", "a%/x", "a_/x", "a/é/子", "a/é0", "ab/deep"]:
        store.save(path, b"content")
    page = store.list_files("a")
    assert page.directories == ["a/é"]
    assert [f.path for f in page.files] == ["a/é0"]
    for directory in ["a%", "a_", "A", "a/é"]:
        with pytest.raises(Conflict):
            store.save(directory, b"more")
    store.save("a1", b"new")


@pytest.mark.parametrize("mode", [Compression.NONE, Compression.FAST, Compression.ARCHIVE])
def test_authenticated_ranges(factory, tmp_path, mode):
    s = factory()
    raw = b"0123456789" * 280000
    f = s.save("file", raw, compression=mode)
    assert s.read("file", offset=2000000, length=200000) == raw[2000000:2200000]
    target = next((tmp_path / "objects").glob("*/*"))
    with target.open("r+b") as fp:
        fp.write(b"BAD")
    # Independent frames can still authenticate an unaffected range.
    assert s.read("file", offset=2400000, length=3) == raw[2400000:2400003]
    with pytest.raises(IntegrityError):
        s.read_chunk("file", offset=1, length=2, expected_sha256=f.sha256)


def test_v1_migration_and_legacy_range_authentication(tmp_path):
    import lzma
    import sqlite3
    from contextlib import closing

    from mcp_storage import Storage

    dest = tmp_path / "objects" / "old"
    dest.mkdir(parents=True)
    data = b"legacy" * 30000
    payload = lzma.compress(data)
    key = "e" * 32
    digest = hashlib.sha256(data).hexdigest()
    (dest / key).write_bytes(payload)
    with closing(sqlite3.connect(tmp_path / "catalog.sqlite3")) as db, db:
        db.executescript("""
          CREATE TABLE mcs_spaces(space TEXT PRIMARY KEY,backend TEXT,version INTEGER);
          CREATE TABLE mcs_files(space TEXT,path TEXT,digest TEXT,archived BOOLEAN,PRIMARY KEY(space,path));
          CREATE TABLE mcs_blobs(space TEXT,digest TEXT,key TEXT,size INTEGER,stored_size INTEGER,codec TEXT,PRIMARY KEY(space,digest));
          CREATE TABLE mcs_gc(space TEXT,key TEXT,after INTEGER,PRIMARY KEY(space,key));
        """)
        db.execute("INSERT INTO mcs_spaces VALUES ('old',?,1)", ("fs:" + str(dest),))
        db.execute("INSERT INTO mcs_files VALUES ('old','data',?,0)", (digest,))
        db.execute(
            "INSERT INTO mcs_blobs VALUES ('old',?,?,?,?,'xz')",
            (digest, key, len(data), len(payload)),
        )
    s = Storage(tmp_path, namespace="old")
    assert s.read("data", offset=1300, length=200) == data[1300:1500]
    (dest / key).write_bytes(payload[:-4] + b"oops")
    with pytest.raises(IntegrityError):
        s.read("data", offset=1, length=5)
    s.close()
