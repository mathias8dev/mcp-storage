"""Crash boundaries for a committed SQL mutation and its remote redo journal."""

import json
from contextlib import closing
from enum import StrEnum
from threading import Lock

import pytest

from mcp_storage import CloudRecovery, IntegrityError, Storage, StorageError
from mcp_storage.cloud_tree import STATE


class Boundary(StrEnum):
    BEFORE_JOURNAL = "before-journal"
    AFTER_JOURNAL = "after-journal"
    AFTER_REFERENCE = "after-reference"
    BEFORE_FINAL_MARKER = "before-final-marker"
    AFTER_FINAL_MARKER = "after-final-marker"


class PublicationFault:
    """Fail one actual provider operation on the selected side of its commit."""

    def __init__(self, operator, boundary):
        self.operator = operator
        self.boundary = boundary
        self.fired = False
        self.lock = Lock()

    def __getattr__(self, name):
        return getattr(self.operator, name)

    def cut(self, boundary):
        with self.lock:
            if boundary == self.boundary and not self.fired:
                self.fired = True
                raise OSError("Injected publication interruption")

    def write(self, key, data, **options):
        if key != STATE:
            written = self.operator.write(key, data, **options)
            self.cut(Boundary.AFTER_REFERENCE)
            return written
        pending = json.loads(data.split(b"\n", 1)[0])["journal"] is not None
        self.cut(Boundary.BEFORE_JOURNAL if pending else Boundary.BEFORE_FINAL_MARKER)
        written = self.operator.write(key, data, **options)
        self.cut(Boundary.AFTER_JOURNAL if pending else Boundary.AFTER_FINAL_MARKER)
        return written

    def delete(self, key):
        self.operator.delete(key)
        self.cut(Boundary.AFTER_REFERENCE)


def inventory(store):
    """Compare file contents, metadata, revisions and trash using the SDK."""
    paths = store.directories.tree().paths
    return (
        paths,
        [
            (path, store.read(path), store.stat(path), store.versions.list_versions(path))
            for path in paths
            if not path.endswith("/")
        ],
        store.versions.list_trash(),
    )


@pytest.mark.parametrize("operation", ["create", "rename", "trash", "purge"])
@pytest.mark.parametrize("boundary", list(Boundary))
def test_publication_interruption_has_a_complete_recovery_state(
    factory, cloud, monkeypatch, tmp_path, operation, boundary
):
    provider, _ = cloud
    store = factory(root=tmp_path / "authority", s3=provider, cloud_recovery=True)
    store.directories.create("movies/empty")
    before = store.save("movies/clip", b"before")
    current = store.save("movies/clip", b"current", replace_sha256=before.sha256)
    if operation == "purge":
        store.versions.trash("movies/clip", current.sha256)
    original = inventory(store)
    action = {
        "create": lambda: store.save("movies/new", b"new"),
        "rename": lambda: store.rename("movies/clip", "movies/renamed"),
        "trash": lambda: store.versions.trash("movies/clip", current.sha256),
        "purge": store.versions.empty_trash,
    }[operation]

    tree = store._db.recovery.tree
    fault = PublicationFault(tree.op, boundary)
    with monkeypatch.context() as injection:
        injection.setattr(tree, "op", fault)
        with pytest.raises(StorageError, match="publication pending"):
            action()
    assert fault.fired, f"The mutation never reached {boundary}"

    committed = inventory(store)
    assert original != committed
    # Open a completely fresh catalog before letting the original authority repair.
    with closing(
        Storage(tmp_path / "cold-first", namespace=store._space, s3=provider, cloud_recovery=True)
    ) as cold:
        expected = original if boundary == Boundary.BEFORE_JOURNAL else committed
        assert inventory(cold) == expected

    # An authority with its original SQL outbox can complete an unpublished mutation.
    repaired = factory(root=store._root, s3=provider, cloud_recovery=True)
    assert inventory(repaired) == committed
    with closing(
        Storage(tmp_path / "cold-after", namespace=store._space, s3=provider, cloud_recovery=True)
    ) as cold:
        assert inventory(cold) == committed


@pytest.mark.parametrize("problem", ["empty", "wrong-namespace", "journal-hash", "trailing-bytes"])
def test_corrupt_recovery_state_is_not_treated_as_an_empty_namespace(
    factory, cloud, tmp_path, problem
):
    provider, client = cloud
    store = factory(s3=provider, cloud_recovery=True)
    info = store.save("important", b"backup")
    address = {"Bucket": provider.bucket, "Key": f"{store._space}/{STATE}"}
    good = client.get_object(**address)["Body"].read()
    state = json.loads(good)
    payload = {
        "empty": b"",
        "wrong-namespace": json.dumps({**state, "space": "another-space"}).encode() + b"\n",
        "journal-hash": store._db.recovery.tree._header(state["checksum"], "f" * 64)
        + b"bad-journal",
        "trailing-bytes": good + b"unrecognized-continuation",
    }[problem]
    client.put_object(**address, Body=payload)

    # A canonical committed header may intentionally ignore trailing object bytes.
    if problem == "trailing-bytes":
        with closing(
            Storage(tmp_path / "again", namespace=store._space, s3=provider, cloud_recovery=True)
        ) as cold:
            assert cold.read("important") == b"backup"
    else:
        with pytest.raises(IntegrityError):
            Storage(tmp_path / "again", namespace=store._space, s3=provider, cloud_recovery=True)

    client.put_object(**address, Body=good)
    with CloudRecovery(namespace=store._space, s3=provider) as recovery:
        target = tmp_path / "restored"
        recovery.restore_file("important", target, expected_sha256=info.sha256)
        assert target.read_bytes() == b"backup"


def test_collection_waits_for_publication_even_after_the_garbage_deadline(
    factory, cloud, monkeypatch, tmp_path
):
    provider, client = cloud
    store = factory(root=tmp_path / "authority", s3=provider, cloud_recovery=True)
    saved = store.save("old", b"still referenced by the last published catalog")
    key = f"{store._space}/{store._record('old').key}"
    tree = store._db.recovery.tree

    def unavailable(*args):
        raise OSError("Temporary write outage")

    with monkeypatch.context() as injection:
        injection.setattr(tree, "publish", unavailable)
        with pytest.raises(StorageError, match="publication pending"):
            store.delete("old", expected_sha256=saved.sha256)
        with store._db.locked() as conn:
            from mcp_storage.catalog import garbage

            conn.execute(garbage.update().where(garbage.c.space == store._space).values(after=0))
        with pytest.raises(StorageError, match="publication pending"):
            store.collect()
    assert client.head_object(Bucket=provider.bucket, Key=key)["ContentLength"] > 0
    with CloudRecovery(namespace=store._space, s3=provider) as recovery:
        target = tmp_path / "previous"
        assert (
            recovery.restore_file("old", target, expected_sha256=saved.sha256).sha256
            == saved.sha256
        )
    assert store.collect() == 1
    assert key not in {
        item["Key"] for item in client.list_objects_v2(Bucket=provider.bucket).get("Contents", [])
    }
    with closing(
        Storage(tmp_path / "cold", namespace=store._space, s3=provider, cloud_recovery=True)
    ) as cold:
        assert not cold.exists("old")
