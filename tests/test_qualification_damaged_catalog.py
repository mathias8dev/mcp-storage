"""Exercise strict reconstruction and partial salvage with damaged S3 records."""

import hashlib
import json
from contextlib import closing

import pytest

from mcp_storage import CloudRecovery, Conflict, IntegrityError, Storage
from mcp_storage.cloud_tree import MAX_RECORD, STATE, encode


@pytest.mark.parametrize(
    "damage",
    [
        "missing-reference",
        "empty-reference",
        "overlength-reference",
        "not-an-object",
        "wrong-namespace",
        "wrong-kind",
        "wrong-name",
        "invalid-digest",
        "invalid-lineage",
        "negative-size",
        "boolean-size",
        "invalid-archived",
        "invalid-metadata",
        "unknown-codec",
        "missing-payload",
        "wrong-payload-length",
        "wrong-payload-hash",
    ],
)
def test_one_bad_record_cannot_publish_a_partial_catalog_and_salvage_keeps_the_rest(
    factory, cloud, tmp_path, damage
):
    provider, client = cloud
    store = factory(root=tmp_path / "authority", s3=provider, cloud_recovery=True)
    store.save("healthy", b"healthy payload")
    store.save("damaged", b"damaged payload")
    root = store._space
    address = {"Bucket": provider.bucket, "Key": f"{root}/_mcs/v1/files/damaged.json"}
    raw = client.get_object(**address)["Body"].read()
    record = json.loads(raw)
    edits = {
        "wrong-namespace": {"space": "different-namespace"},
        "wrong-kind": {"kind": "unknown"},
        "wrong-name": {"path": "different-file"},
        "invalid-digest": {"digest": "not-a-digest"},
        "invalid-lineage": {"lineage": "not-a-lineage"},
        "negative-size": {"size": -1},
        "boolean-size": {"stored_size": True},
        "invalid-archived": {"archived": 1},
        "invalid-metadata": {"metadata": {"invalid": []}},
        "unknown-codec": {"codec": "missing-codec"},
    }

    if damage in edits:
        changed = encode({**record, **edits[damage]})
    elif damage.startswith(("missing-payload", "wrong-payload")):
        address["Key"] = f"{root}/{record['key']}"
        changed = {
            "missing-payload": None,
            "wrong-payload-length": b"short",
            "wrong-payload-hash": b"x" * record["stored_size"],
        }[damage]
    else:
        changed = {
            "missing-reference": None,
            "empty-reference": b"",
            "overlength-reference": b" " * (MAX_RECORD + 1),
            "not-an-object": b"[1, 2, 3]",
        }[damage]

    original = client.get_object(**address)["Body"].read()
    if changed is None:
        client.delete_object(**address)
    else:
        client.put_object(**address, Body=changed)

    cold_root = tmp_path / "cold"
    if damage == "wrong-payload-hash":
        with closing(Storage(cold_root, namespace=root, s3=provider, cloud_recovery=True)) as cold:
            assert cold.stat("damaged").size == record["size"]
            with pytest.raises(IntegrityError):
                cold.download("damaged", tmp_path / "damaged-output")
            assert not (tmp_path / "damaged-output").exists()
            with pytest.raises(IntegrityError):
                cold.admin.verify("damaged")
    else:
        with pytest.raises(IntegrityError):
            Storage(cold_root, namespace=root, s3=provider, cloud_recovery=True)
    with CloudRecovery(namespace=root, s3=provider) as recovery:
        target = tmp_path / "candidate"
        with pytest.raises((IntegrityError, Conflict)):
            recovery.restore_file("damaged", target)
        assert not target.exists()
        report = recovery.salvage(tmp_path / "salvaged")
    assert report.recovered == 1
    assert report.rejected == (0 if damage == "missing-reference" else 1)
    if damage in edits or damage in {
        "missing-reference",
        "empty-reference",
        "overlength-reference",
        "not-an-object",
    }:
        assert not report.checksum_matches
    else:
        assert (
            report.checksum_matches
        )  # Catalog references still match, despite damaged payload bytes.
    with closing(Storage(tmp_path / "salvaged", namespace=root)) as offline:
        assert offline.read("healthy") == b"healthy payload"
        assert not offline.exists("damaged")

    # Retrying the same empty SQL root after healing must work without manual resets.
    client.put_object(**address, Body=original)
    with closing(Storage(cold_root, namespace=root, s3=provider, cloud_recovery=True)) as cold:
        assert cold.read("healthy") == b"healthy payload"
        assert cold.read("damaged") == b"damaged payload"


@pytest.mark.parametrize("journal", ["wrong-hash", "invalid-record", "oversized-record"])
def test_corrupt_pending_journal_cannot_advance_recovery(factory, cloud, tmp_path, journal):
    provider, client = cloud
    store = factory(s3=provider, cloud_recovery=True)
    store.save("good", b"good")
    address = {"Bucket": provider.bucket, "Key": f"{store._space}/{STATE}"}
    committed = client.get_object(**address)["Body"].read()
    tree = store._db.recovery.tree
    data = b"[" + b" " * MAX_RECORD + b"]\n" if journal == "oversized-record" else b"[]\n"
    journal_hash = "0" * 64 if journal == "wrong-hash" else hashlib.sha256(data).hexdigest()
    pending = tree._header(json.loads(committed)["checksum"], journal_hash) + data
    client.put_object(**address, Body=pending)
    with pytest.raises(IntegrityError):
        Storage(tmp_path / "cold", namespace=store._space, s3=provider, cloud_recovery=True)
    assert client.get_object(**address)["Body"].read() == pending
    client.put_object(**address, Body=committed)
    with closing(
        Storage(tmp_path / "cold", namespace=store._space, s3=provider, cloud_recovery=True)
    ) as cold:
        assert cold.read("good") == b"good"
