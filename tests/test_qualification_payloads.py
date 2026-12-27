"""Exercise corrupt indexes, legacy streams and interrupted working encodings."""

import hashlib
import lzma
from contextlib import closing

import pytest
import zstandard

from mcp_storage import Codec, Compression, IntegrityError, JobState, Storage
from mcp_storage.adaptive import MIB
from mcp_storage.catalog import blobs
from mcp_storage.schema import blocks


@pytest.mark.parametrize(
    "damage", ["missing-middle", "negative-offset", "outside-object", "bad-hash"]
)
def test_corrupt_range_index_cannot_publish_download_and_audit_can_rebuild_it(
    factory, cloud, tmp_path, damage
):
    store = factory(root=tmp_path / "host", s3=cloud[0], cloud_recovery=True)
    data = b"abc" * (MIB + 3)
    store.save("video", data, compression=Compression.NONE)
    rec = store._record("video")
    where = (blocks.c.space == store._space, blocks.c.key == rec.key, blocks.c.position == 1)
    with store._db.locked() as conn:
        if damage == "missing-middle":
            conn.execute(blocks.delete().where(*where))
        else:
            fields = {
                "negative-offset": {"offset": -1},
                "outside-object": {"length": 9 * MIB},
                "bad-hash": {"hash": "0" * 64},
            }[damage]
            conn.execute(blocks.update().where(*where).values(**fields))

    # A full read verifies the whole object independently of its block index.
    assert store.read("video") == data
    with pytest.raises(IntegrityError):
        if damage == "missing-middle":
            store.read("video", offset=MIB - 1, length=MIB + 3)
        else:
            store.read("video", offset=MIB, length=1)

    result = tmp_path / "result"
    with pytest.raises(IntegrityError):
        store.download("video", result)
    assert not result.exists()
    store.admin.repair_file("video")
    store.download("video", result)
    assert result.read_bytes() == data


@pytest.mark.parametrize("codec", [Codec.XZ, Codec.ZSTD])
def test_legacy_single_compressed_stream_rebuilds_and_verifies_before_any_slice(
    factory, cloud, tmp_path, codec
):
    provider, client = cloud
    previous = factory(s3=provider)
    data = b"legacy frame" * (MIB // 3)
    info = previous.save("legacy", data, compression=Compression.NONE)
    key = previous._record("legacy").key
    raw = lzma.compress(data) if codec == Codec.XZ else zstandard.ZstdCompressor().compress(data)
    object_id = {"Bucket": provider.bucket, "Key": f"{previous._space}/{key}"}
    client.put_object(**object_id, Body=raw)
    # Older catalogs could store the original in one compressed frame with no index.
    with previous._db.locked() as conn:
        conn.execute(
            blobs.update()
            .where(blobs.c.space == previous._space, blobs.c.digest == info.sha256)
            .values(codec=codec.value, stored_size=len(raw))
        )
        conn.execute(blocks.delete().where(blocks.c.space == previous._space, blocks.c.key == key))
    previous.close()
    factory(s3=provider, cloud_recovery=True).close()
    with closing(
        Storage(tmp_path / "new", namespace=previous._space, s3=provider, cloud_recovery=True)
    ) as cold:
        assert cold.read("legacy", offset=MIB - 16, length=80) == data[MIB - 16 : MIB + 64]
        client.put_object(**object_id, Body=raw[:-4] + b"bad!")
        with pytest.raises(IntegrityError):
            cold.read("legacy", offset=1, length=1)


@pytest.mark.parametrize("damage", ["index", "encoded-bytes"])
def test_prepared_encoding_is_rebuilt_if_its_receipt_or_payload_is_damaged(
    factory, cloud, tmp_path, monkeypatch, damage
):
    store = factory(root=tmp_path / "host", s3=cloud[0], cloud_recovery=True)
    source = tmp_path / "source"
    data = b"compressible frame" * MIB
    source.write_bytes(data)
    job = store.jobs.enqueue_upload("video", source, compression=Compression.FAST)

    def cut(*args):
        raise ConnectionError("Interrupted before provider publish")

    with monkeypatch.context() as injection:
        injection.setattr(store, "_send_object", cut)
        (waiting,) = store.jobs.run_pending()
    assert waiting.state == JobState.WAITING and waiting.failures == 0
    assert not store.exists("video")
    work = store.jobs._work(job.id)
    (work / ("index" if damage == "index" else "payload")).write_bytes(b"corrupted")
    store.close()
    resumed = factory(root=store._root, s3=cloud[0], cloud_recovery=True)
    resumed.jobs.retry(job.id)
    (done,) = resumed.jobs.run_pending()
    assert done.state == JobState.DONE and not work.exists()
    assert resumed.stat("video").sha256 == hashlib.sha256(data).hexdigest()
    assert b"".join(resumed.iter_bytes("video")) == data
