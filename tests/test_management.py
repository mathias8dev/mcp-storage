import time

import pytest

from mcp_storage import Codec, Compression, Conflict, Forbidden, Invalid, Missing, Permission
from mcp_storage.directories import Change, Operation
from mcp_storage.model import QuotaExceeded


def test_versions_quota_and_trash(factory):
    s = factory(quota_bytes=10)
    a = s.write_text("a", "first")
    s.set_metadata("a", {"title": "1"}, a.sha256)
    s.copy("a", "b")
    assert s.admin.stats().saved_by_deduplication == 5
    assert s.admin.duplicates().groups[0].path == a.sha256
    assert s.admin.quota().available_bytes == 5
    with pytest.raises(QuotaExceeded):
        s.write_text("a", "longer", a.sha256)
    assert s.read_text("a") == "first"
    b = s.write_text("a", "next", a.sha256)
    s.set_metadata("a", {"title": "2"}, b.sha256)
    s.rename("a", "x/new")
    rev = s.versions.list_versions("x/new").entries[0]
    assert rev.file.metadata == {"title": "1"}
    with pytest.raises(Missing):
        s.versions.restore_version("b", rev.id, a.sha256)
    s.versions.restore_version("x/new", rev.id, b.sha256)
    assert s.stat("x/new").metadata == {"title": "1"}
    assert s.read_text("x/new") == "first"
    page = s.versions.list_versions("x/new", limit=1)
    assert s.versions.list_versions("x/new", cursor=page.next_cursor).entries[0] == rev
    ident = s.versions.trash("x/new", a.sha256)["trash_id"]
    assert s.versions.list_trash().entries[0].id == ident and not s.exists("x/new")
    assert s.admin.stats().trashed == 1 and s.admin.quota().used_bytes == 9
    s.versions.restore_trash(ident, "restored")
    assert len(s.versions.list_versions("restored").entries) == 2
    s.versions.trash("restored", a.sha256)
    assert s.versions.empty_trash() == 1
    assert s.admin.quota().used_bytes == 5
    assert s.read_text("b") == "first"
    with pytest.raises(Conflict):
        s.admin.set_quota(3)
    s.admin.set_quota(50)
    assert s.append("b", b"!", a.sha256).size == 6
    assert s.admin.verify("b")["status"] == "verified"
    assert s.admin.health()["catalog"]


def test_directories_and_batch_atomicity(factory):
    s = factory()
    d = s.directories
    d.create("a/nested/empty")
    assert s.list_files("a/nested").directories == ["a/nested/empty"]
    assert s.list_files("a/nested/empty").directories == []
    with pytest.raises(Conflict):
        s.save("a", b"collision")
    f = s.save("a/x", b"one")
    s.save("a/b/y", b"two")
    s.save("a_/other", b"!")
    assert d.size("a").files == 2
    assert d.size("a").logical_bytes == 6
    assert d.copy("a", "a%")["files"] == 2
    assert d.move("a%", "other")["explicit_directories"] == 1
    assert d.tree("other").paths == ["other/b/y", "other/nested/empty/", "other/x"]
    assert d.tree("other", limit=1).next_cursor == "other/b/y"
    assert s.admin.analyze("a").groups[0].path == "a/b/"
    with pytest.raises(Invalid):
        d.move("a", "a/b/z")
    with pytest.raises(Conflict):
        d.delete("a")
    assert d.delete("other", expected_files=2)["trashed"] == 2
    assert len(s.versions.list_trash().entries) == 2
    move = Change(Operation.RENAME, "a/x", f.sha256, "moved")
    with pytest.raises(Conflict):
        d.batch([move, Change(Operation.ARCHIVE, "a/b/y", f.sha256)])
    assert s.exists("a/x") and not s.exists("moved")
    assert d.batch([move, Change(Operation.COPY, "moved", f.sha256, "new")])["applied"] == 2
    assert s.read_text("new") == "one"
    assert s.admin.stats().files == 4


def test_reencode_permissions_and_retention(factory, monkeypatch):
    s = factory(retention_days=1)
    a = s.save("x", b"abc" * 20000, compression=Compression.NONE)
    s.copy("x", "alias")
    assert s.lifecycle.compress("x").codec == Codec.XZ
    assert s.stat("alias").codec == Codec.XZ
    assert s.lifecycle.compress("alias", Compression.NONE).sha256 == a.sha256
    s.versions.trash("x", a.sha256)
    restricted = factory(permissions=[Permission.READ])
    for fn in (
        restricted.admin.stats,
        restricted.versions.empty_trash,
        lambda: restricted.lifecycle.compress("alias"),
        lambda: restricted.directories.delete("alias"),
    ):
        with pytest.raises(Forbidden):
            fn()
    assert s.admin.cleanup()["trash"] == 0
    later = time.time_ns() + 2 * 86400 * 10**9
    monkeypatch.setattr(time, "time_ns", lambda: later)
    assert s.admin.cleanup()["trash"] == 1
    assert s.stat("alias").sha256 == a.sha256
