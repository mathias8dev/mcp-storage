"""Compare seeded catalog histories with an independent model of visible state."""

import hashlib
import random
from collections import Counter
from contextlib import closing
from dataclasses import dataclass, field, replace

import pytest

from mcp_storage import Conflict, Storage


@dataclass(frozen=True)
class RevisionModel:
    payload: bytes
    archived: bool = False
    metadata: dict[str, str] = field(default_factory=dict)

    @property
    def digest(self):
        return hashlib.sha256(self.payload).hexdigest()


@dataclass
class EntryModel:
    head: RevisionModel
    history: list[RevisionModel] = field(default_factory=list)

    def revise(self, head):
        self.history.insert(0, self.head)
        self.head = head


def assert_catalog(store, entries, trash):
    size = 0
    retained = set()

    def compare(actual, expected):
        assert (actual.sha256, actual.archived, actual.metadata) == (
            expected.digest,
            expected.archived,
            expected.metadata,
        )

    assert set(store.directories.tree(limit=500).paths) == set(entries)
    for name, entry in sorted(entries.items()):
        compare(store.stat(name), entry.head)
        assert store.read(name) == entry.head.payload
        versions = store.versions.list_versions(name, limit=500).entries
        assert len(versions) == len(entry.history)
        for actual, expected in zip(versions, entry.history, strict=True):
            compare(actual.file, expected)
        retained.update(item.payload for item in [entry.head, *entry.history])
        size += len(entry.head.payload)

    actual = {
        revision.id: revision.file for revision in store.versions.list_trash(limit=500).entries
    }
    assert set(actual) == set(trash)
    for identity, entry in trash.items():
        compare(actual[identity], entry.head)
        retained.update(item.payload for item in [entry.head, *entry.history])

    assert store.admin.stats().logical_bytes == size
    assert store.admin.quota().used_bytes == sum(map(len, retained))


@pytest.mark.parametrize("seed", [12, 861])
@pytest.mark.parametrize("remote", [False, True], ids=["local", "s3"])
def test_seeded_mutations_match_public_catalog_and_retained_bytes(
    factory, cloud, tmp_path, remote, seed
):
    rng = random.Random(seed)
    provider = cloud[0] if remote else None
    store = factory(root=tmp_path / "host", s3=provider, cloud_recovery=remote)
    entries = {}
    trash = {}
    actions_seen = Counter()

    def existing_actions(entry):
        actions = ["rename", "copy", "trash", "delete", "metadata", "stale"]
        if not entry.head.archived:
            actions.extend(["replace", "append", "archive"])
        else:
            actions.append("unarchive")
        if entry.history:
            actions.append("rewind")
        return actions

    for step in range(52):
        name = rng.choice(sorted(entries)) if entries else None
        entry = entries.get(name)
        actions = ["create"] * 2
        if entry is not None:
            actions.extend(existing_actions(entry))
        if trash:
            actions.extend(["recover", "purge"])
        action = rng.choice(actions)
        actions_seen[action] += 1
        fresh = f"take-{step:02d}"
        data = rng.choice([b"", b"same bytes", rng.randbytes(64)])

        if action == "create":
            store.save(fresh, data)
            entries[fresh] = EntryModel(RevisionModel(data))
        elif action == "recover":
            trash_id = rng.choice(list(trash))
            store.versions.restore_trash(trash_id, destination=fresh)
            entries[fresh] = trash.pop(trash_id)
        elif action == "purge":
            assert store.versions.empty_trash(limit=500) == len(trash)
            trash.clear()
        else:
            assert entry is not None and name is not None
            expected = entry.head
            if action == "rename":
                store.rename(name, fresh)
                entries[fresh] = entries.pop(name)
            elif action == "copy":
                store.copy(name, fresh)
                entries[fresh] = EntryModel(expected)
            elif action == "trash":
                trashed = store.versions.trash(name, expected.digest)
                trash[trashed["trash_id"]] = entries.pop(name)
            elif action == "delete":
                store.delete(name, expected_sha256=expected.digest)
                entries.pop(name)
            elif action == "metadata":
                metadata = {"seed": str(seed), "take": str(step)}
                store.set_metadata(name, metadata, expected.digest)
                entry.head = replace(expected, metadata=metadata)
            elif action == "stale":
                with pytest.raises(Conflict):
                    store.delete(name, expected_sha256="0" * 64)
            elif action in ("replace", "append"):
                payload = data if action == "replace" else expected.payload + data
                if action == "replace":
                    store.save(name, data, replace_sha256=expected.digest)
                else:
                    store.append(name, data, expected.digest)
                if payload != expected.payload:
                    entry.revise(replace(expected, payload=payload))
            elif action in ("archive", "unarchive"):
                operation = store.archive if action == "archive" else store.restore
                operation(name)
                entry.head = replace(expected, archived=action == "archive")
            else:
                index = rng.randrange(len(entry.history))
                previous = entry.history[index]
                versions = store.versions.list_versions(name, limit=500).entries
                store.versions.restore_version(name, versions[index].id, expected.digest)
                entry.revise(previous)

        if step % 7 == 0:
            try:
                assert_catalog(store, entries, trash)
            except AssertionError as err:
                raise AssertionError(f"seed={seed}, operation {step} ({action})") from err

    assert len(actions_seen) >= 8
    assert_catalog(store, entries, trash)
    if remote:
        with closing(
            Storage(tmp_path / "cold", namespace=store._space, s3=provider, cloud_recovery=True)
        ) as cold:
            assert_catalog(cold, entries, trash)
    else:
        store.close()
        reopened = factory(root=store._root)
        assert_catalog(reopened, entries, trash)
