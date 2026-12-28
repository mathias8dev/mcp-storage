"""Public behavior and failure cases for protected cloud namespaces."""

import asyncio
import base64
import hashlib
import io
import os
import shutil
import subprocess
from contextlib import closing
from dataclasses import replace

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session

from mcp_storage import (
    CloudRecovery,
    Codec,
    Compression,
    Conflict,
    EncryptionPolicy,
    Finding,
    Forbidden,
    IntegrityError,
    Invalid,
    KeyUnavailable,
    LocalKeyProvider,
    Storage,
    StorageError,
    StorageFeature,
)
from mcp_storage.adaptive import MIB
from mcp_storage.backup import restore_snapshot, snapshot
from mcp_storage.cloud_tree import CloudTree
from mcp_storage.encryption import BOOTSTRAP, FRAME_OVERHEAD, PROTECTED_STATE, PayloadCipher
from mcp_storage.payload import Block, EncryptedReader
from mcp_storage.tools import register_storage_tools

VERSION_1 = b"K" * 32
VERSION_2 = b"L" * 32
MARKER = b"private-picture-marker-f3b673da"


def policy(reference="first", **keys):
    return EncryptionPolicy(LocalKeyProvider(keys or {"first": VERSION_1}), reference)


def stored(cloud, key):
    s3, client = cloud
    return client.get_object(Bucket=s3.bucket, Key=key)["Body"].read()


def remote_key(store, path):
    return store._s3._object_root(store._space) + "/" + store._record(path).key


def listed(cloud):
    s3, client = cloud
    return [item["Key"] for item in client.list_objects_v2(Bucket=s3.bucket)["Contents"]]


@pytest.mark.parametrize(
    ("compression", "codec"),
    [
        (Compression.NONE, Codec.RAW),
        (Compression.FAST, Codec.ZSTD),
        (Compression.ARCHIVE, Codec.XZ),
    ],
)
def test_ciphertext_only_and_cold_tree(factory, cloud, tmp_path, compression, codec):
    s3, _ = cloud
    writer = factory(s3=s3, encryption=policy())
    writer.directories.create("sensitive/empty-dir")
    data = MARKER + b"abC4" * (MIB // 2)
    path = "sensitive/secret-filename.mp4"
    old = writer.save(path, data, compression=compression)
    assert old.codec == codec
    if codec is Codec.RAW:
        assert old.stored_size == old.size + 3 * FRAME_OVERHEAD
    writer.copy(path, "duplicate")
    assert remote_key(writer, path) == remote_key(writer, "duplicate")
    selected = writer.set_metadata(path, {"origin": "private-metadata"}, old.sha256)
    current = writer.save(
        path, data + b"-new", replace_sha256=selected.sha256, compression=compression
    )
    writer.rename(path, "new-name")
    trash = writer.versions.trash("duplicate", old.sha256)["trash_id"]
    writer.save("empty-payload", b"")
    versions = writer.versions.list_versions("new-name")
    tree = writer.directories.tree()
    name = writer._space
    keys = listed(cloud)
    assert f"{name}/{BOOTSTRAP}" in keys
    assert sum("/" not in key.removeprefix(name + "/") for key in keys) == 3
    assert any("/sealed/" in key for key in keys)
    for key in keys:
        assert all(
            item not in key.encode() and item not in stored(cloud, key)
            for item in (
                MARKER,
                b"secret-filename",
                b"sensitive",
                b"new-name",
                b"private-metadata",
                old.sha256.encode(),
            )
        )
    writer.close()

    with closing(Storage(tmp_path / "fresh", namespace=name, s3=s3, encryption=policy())) as cold:
        assert cold.directories.tree() == tree
        assert cold.versions.list_versions("new-name") == versions
        assert cold.stat("new-name").metadata == {"origin": "private-metadata"}
        assert cold.read("empty-payload") == b""
        assert cold.read("new-name", offset=MIB - 9, length=42) == data[MIB - 9 : MIB + 33]
        destination = tmp_path / "recovered"
        cold.download("new-name", destination)
        assert destination.read_bytes() == data + b"-new"
        assert cold.versions.restore_trash(trash).sha256 == old.sha256
        cold.versions.restore_version("new-name", versions.entries[0].id, current.sha256)
        assert cold.read("new-name") == data


def test_reopen_rotation_and_independent_restore(factory, cloud, tmp_path):
    s3, _ = cloud
    first = factory(s3=s3, encryption=policy())
    saved = first.save("first", MARKER)
    name = first._space
    first.close()
    rotating = policy("second", first=VERSION_1, second=VERSION_2)
    second = factory(name, s3=s3, encryption=rotating)
    second.save("second", b"after rotation")
    assert second._record("first").encryption.reference == "first"
    assert second._record("second").encryption.reference == "second"
    second.close()

    with pytest.raises(KeyUnavailable):
        Storage(tmp_path / "missing", namespace=name, s3=s3)
    with pytest.raises(KeyUnavailable):
        Storage(tmp_path / "wrong", namespace=name, s3=s3, encryption=policy(first=VERSION_2))
    with pytest.raises(KeyUnavailable):
        CloudRecovery(namespace=name, s3=s3, encryption=policy("second", second=VERSION_2))
    with CloudRecovery(namespace=name, s3=s3, encryption=policy()) as reader:
        assert reader.restore_file("first", tmp_path / "one", expected_sha256=saved.sha256) == saved
        with pytest.raises(KeyUnavailable):
            reader.restore_file("second", tmp_path / "missing-key")
        assert not (tmp_path / "missing-key").exists()
        report = reader.salvage(tmp_path / "partially-salvaged")
        assert report.recovered == report.rejected == 1
    assert (tmp_path / "one").read_bytes() == MARKER
    with CloudRecovery(namespace=name, s3=s3, encryption=rotating) as reader:
        assert reader.salvage(tmp_path / "salvaged").checksum_matches
    with closing(Storage(tmp_path / "salvaged", namespace=name)) as local:
        assert local.read("first") == MARKER
        assert local.read("second") == b"after rotation"


@pytest.mark.parametrize("attack", ["payload", "truncate", "swap-frames", "swap-objects"])
def test_damage_keeps_download_and_source_atomic(factory, cloud, tmp_path, attack):
    s3, client = cloud
    store = factory(s3=s3, encryption=policy(), root=tmp_path / "store")
    data = b"a" * MIB + b"b" * MIB
    source = tmp_path / "original"
    source.write_bytes(data)
    saved = store.save("movie", data, compression=Compression.NONE)
    obj = {"Bucket": s3.bucket, "Key": remote_key(store, "movie")}
    original = stored(cloud, obj["Key"])
    wire_frame = MIB + FRAME_OVERHEAD
    if attack == "payload":
        damaged = bytearray(original)
        damaged[5] ^= 0x80
    elif attack == "truncate":
        damaged = original[:-1]
    elif attack == "swap-frames":
        damaged = original[wire_frame:] + original[:wire_frame]
    else:
        store.save("other", b"c" * len(data), compression=Compression.NONE)
        damaged = stored(cloud, remote_key(store, "other"))
    client.put_object(**obj, Body=bytes(damaged))
    if attack != "truncate":
        with pytest.raises(IntegrityError):
            store.read("movie", offset=4, length=20)
    with pytest.raises(IntegrityError):
        store.download("movie", tmp_path / "result")
    with pytest.raises(IntegrityError):
        store.lifecycle.release_source("movie", source, expected_sha256=saved.sha256)
    assert source.read_bytes() == data and not (tmp_path / "result").exists()
    client.put_object(**obj, Body=original)
    store.lifecycle.release_source("movie", source, expected_sha256=saved.sha256)
    assert not source.exists()


@pytest.mark.parametrize("kind", ["sealed-state", "sealed/", "indexes/"])
def test_remote_metadata_tampering_blocks_reconstruction(factory, cloud, tmp_path, kind):
    s3, client = cloud
    store = factory(s3=s3, encryption=policy())
    store.save("movie", MARKER, compression=Compression.NONE)
    name = store._space
    store.close()
    key = next(key for key in listed(cloud) if "/_mcs/v1/" + kind in key)
    original = stored(cloud, key)
    obj = dict(Bucket=s3.bucket, Key=key)
    client.put_object(**obj, Body=original[:-1] + bytes([original[-1] ^ 1]))

    def rebuild():
        return Storage(tmp_path / "empty", namespace=name, s3=s3, encryption=policy())

    if kind == "indexes/":
        # A damaged portable index falls back to authenticated payload frames.
        with closing(rebuild()) as cold:
            assert cold.read("movie", offset=1, length=3) == MARKER[1:4]
            assert cold.admin.audit_recovery().items[0].issues == (Finding.INDEX,)
            assert cold.admin.repair_file("movie").repaired == (Finding.INDEX,)
            assert cold.admin.audit_recovery().items[0].issues == ()
    else:
        with pytest.raises(IntegrityError):
            rebuild()
    client.put_object(**obj, Body=original)
    with closing(rebuild()) as cold:
        assert cold.read("movie", offset=1, length=3) == MARKER[1:4]


def test_interrupted_publication_replays_the_encrypted_journal(
    factory, cloud, tmp_path, monkeypatch
):
    s3, _ = cloud
    store = factory(s3=s3, encryption=policy())
    store.save("before-sensitive", MARKER)
    name = store._space
    with monkeypatch.context() as patch:

        def stop(*args):
            raise OSError("injected restart")

        patch.setattr(CloudTree, "_apply", stop)
        with pytest.raises(StorageError, match="pending"):
            store.rename("before-sensitive", "after-sensitive")
    state = stored(cloud, f"{name}/{PROTECTED_STATE}")
    assert b"before-sensitive" not in state and b"after-sensitive" not in state
    store.close()
    with closing(Storage(tmp_path / "empty", namespace=name, s3=s3, encryption=policy())) as cold:
        assert cold.read("after-sensitive") == MARKER
        assert not cold.exists("before-sensitive")


def test_interrupted_journal_write_keeps_previous_archive(factory, cloud, tmp_path):
    s3, _ = cloud
    store = factory(s3=s3, encryption=policy())
    store.save("before", MARKER)
    name = store._space
    address = f"{name}/{PROTECTED_STATE}"
    previous = stored(cloud, address)
    tree = store._db.recovery.tree

    class InterruptedJournal:
        remaining = 17 * MIB

        def read(self, size):
            if not self.remaining:
                raise OSError("injected partial journal")
            self.remaining -= size
            return b"x" * size

    with pytest.raises(OSError, match="injected"):
        tree.write_stream(PROTECTED_STATE, InterruptedJournal(), 18 * MIB)
    assert stored(cloud, address) == previous
    store.close()
    with closing(Storage(tmp_path / "cold", namespace=name, s3=s3, encryption=policy())) as cold:
        assert cold.read("before") == MARKER


def test_missing_ciphertext_repaired_from_verified_encoding(factory, cloud, tmp_path):
    s3, client = cloud
    store = factory(s3=s3, encryption=policy())
    original = tmp_path / "original"
    original.write_bytes(MARKER * 1000)
    store.save("archive", original.read_bytes(), compression=Compression.ARCHIVE)
    obj = dict(Bucket=s3.bucket, Key=remote_key(store, "archive"))
    before = stored(cloud, obj["Key"])
    client.delete_object(**obj)
    assert store.admin.repair_file("archive", source=original).repaired == (
        Finding.MISSING_PAYLOAD,
    )
    assert stored(cloud, obj["Key"]) == before


def test_existing_clear_namespaces_require_explicit_migration(factory, cloud, tmp_path):
    s3, _ = cloud
    clear = factory(s3=s3)
    clear.save("original", MARKER)
    name = clear._space
    keys = listed(cloud)
    clear.close()
    with pytest.raises((Conflict, Invalid)):
        factory(name, s3=s3, encryption=policy())
    with pytest.raises(Invalid, match="migrate"):
        Storage(tmp_path / "empty", namespace=name, s3=s3, encryption=policy())
    assert listed(cloud) == keys
    assert factory(name, s3=s3).read("original") == MARKER
    with pytest.raises(Invalid, match="cloud storage"):
        factory("no-s3", encryption=policy())


def test_missing_bootstrap_does_not_allow_clear_reopen(factory, cloud, tmp_path):
    s3, client = cloud
    store = factory(s3=s3, encryption=policy())
    store.save("original", MARKER)
    name = store._space
    store.close()
    entry = dict(Bucket=s3.bucket, Key=f"{name}/{BOOTSTRAP}")
    ciphertext = stored(cloud, entry["Key"])
    client.delete_object(**entry)
    with pytest.raises(KeyUnavailable):
        Storage(tmp_path / "cold", namespace=name, s3=s3)
    with pytest.raises(Invalid, match="migrate"):
        Storage(tmp_path / "cold", namespace=name, s3=s3, encryption=policy())
    client.put_object(**entry, Body=ciphertext)
    with closing(Storage(tmp_path / "cold", namespace=name, s3=s3, encryption=policy())) as cold:
        assert cold.read("original") == MARKER


def test_inline_mcp_resume_and_forbidden_signed_io(factory, cloud):
    s3, _ = cloud
    store = factory(s3=s3, encryption=policy())
    name = store._space
    data = MARKER + b"z" * (MIB + 12)
    digest = hashlib.sha256(data).hexdigest()
    part = store.transfers.prepare("upload", len(data), digest)
    store.transfers.put(part.id, 0, data[: part.part_size])
    store.close()
    store = factory(name, s3=s3, encryption=policy())
    for i, offset in enumerate(range(0, len(data), part.part_size)):
        store.transfers.put(part.id, i, data[offset : offset + part.part_size])
    info = store.transfers.complete(part.id)
    assert store.transfers.complete(part.id) == info
    assert MARKER not in stored(cloud, remote_key(store, "upload"))
    with pytest.raises(Forbidden):
        store.transfers.prepare("signed", len(data), digest, direct=True)
    with pytest.raises(Forbidden):
        store.transfers.sign_part(part.id, 0)
    with pytest.raises(Forbidden):
        store.lifecycle.share("upload")

    service = FastMCP("protected")
    register_storage_tools(service, store, prefix="enc_", features=StorageFeature)

    async def verify():
        async with create_connected_server_and_client_session(service) as session:
            names = {tool.name for tool in (await session.list_tools()).tools}
            assert {"enc_sign_upload_part", "enc_share_file", "enc_export_file"}.isdisjoint(names)
            result = await session.call_tool(
                "enc_download_file",
                {"path": "upload", "offset": MIB - 9, "length": 45, "expected_sha256": digest},
            )
            assert not result.isError
            assert (
                base64.b64decode(result.structuredContent["data_base64"])
                == data[MIB - 9 : MIB + 36]
            )

    asyncio.run(verify())


def test_watched_source_rewrite_and_cold_restore(factory, cloud, tmp_path):
    s3, _ = cloud
    root = tmp_path / "catalog"
    store = factory(s3=s3, encryption=policy(), root=root, hybrid=True)
    incoming = tmp_path / "incoming"
    incoming.mkdir()
    original = incoming / "video"
    data = MARKER * 10000
    original.write_bytes(data)
    watch = store.backups.watch(incoming, "verified", release_local=True)
    store.backups.scan(watch)
    assert store.jobs.run_pending()[0].state == "done"
    store.backups.run_pending()
    assert not original.exists()
    assert store.stat("verified/video").remote
    store.lifecycle.hydrate("verified/video")
    store.copy("verified/video", "copy")
    store.lifecycle.compress("verified/video", Compression.NONE)
    assert store.stat("copy").codec == Codec.RAW
    assert remote_key(store, "verified/video") == remote_key(store, "copy")
    assert MARKER not in stored(cloud, remote_key(store, "copy"))
    store.lifecycle.evict("copy")
    space = store._space
    store.close()
    with closing(Storage(tmp_path / "cold", namespace=space, s3=s3, encryption=policy())) as cold:
        assert cold.read("verified/video") == data
        assert cold.read("copy") == data


@pytest.mark.skipif(shutil.which("restic") is None, reason="Restic CLI is optional")
def test_restic_snapshot_can_recover_into_another_encrypted_prefix(
    factory, cloud, tmp_path, monkeypatch
):
    s3, _ = cloud
    for name in list(os.environ):
        if name.startswith("RESTIC_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("RESTIC_REPOSITORY", str(tmp_path / "restic-repository"))
    monkeypatch.setenv("RESTIC_PASSWORD", os.urandom(24).hex())
    monkeypatch.setenv("RESTIC_CACHE_DIR", str(tmp_path / "restic-cache"))
    subprocess.run(["restic", "init"], check=True, capture_output=True)
    writer = factory(s3=s3, encryption=policy())
    writer.save("report", MARKER, compression=Compression.NONE)
    ident = snapshot(writer)
    other = replace(s3, prefix="recovered")
    with closing(
        Storage(
            tmp_path / "restore",
            namespace=writer._space,
            s3=other,
            encryption=policy("new", new=VERSION_2),
        )
    ) as restored:
        assert restore_snapshot(restored, ident) == 1
        assert restore_snapshot(restored, ident) == 1
        assert restored.read("report") == MARKER
        assert MARKER not in stored(cloud, remote_key(restored, "report"))
        assert restored._record("report").encryption.reference == "new"


def test_interleaved_upload_reads_seal_each_pending_frame_once(monkeypatch):
    blocks = [b"a" * MIB, b"b" * MIB]
    index = [
        Block(pos * MIB, len(data), hashlib.sha256(data).hexdigest())
        for pos, data in enumerate(blocks)
    ]
    frame_size = MIB + FRAME_OVERHEAD
    cipher = PayloadCipher(b"k" * 32, "space", "object", Codec.RAW, 2 * MIB)
    seal = cipher.seal
    positions = []

    def counted(position, data):
        positions.append(position)
        return seal(position, data)

    monkeypatch.setattr(cipher, "seal", counted)
    source = EncryptedReader(io.BytesIO(b"".join(blocks)), index, cipher, 2 * frame_size)
    with source.fork() as first, source.fork() as second:
        second.seek(frame_size)
        a = bytearray()
        b = bytearray()
        for start in range(0, frame_size, 8192):
            length = min(8192, frame_size - start)
            a.extend(first.read(length))
            b.extend(second.read(length))
        assert bytes(a) == seal(0, blocks[0])
        assert bytes(b) == seal(1, blocks[1])
    assert positions == [0, 1]


def test_host_keyring_is_optional_and_validates_active_version(tmp_path):
    import base64
    import json

    from mcp_storage import Invalid

    assert EncryptionPolicy.from_env(env={}) is None
    data = {
        "active": "v2",
        "keys": {
            "v1": base64.b64encode(b"a" * 32).decode(),
            "v2": base64.b64encode(b"b" * 32).decode(),
        },
    }
    secret = tmp_path / "keyring"
    secret.write_text(json.dumps(data))
    assert (
        EncryptionPolicy.from_env(env={"MCP_STORAGE_KEYRING_FILE": str(secret)}).wrapping_key
        == "v2"
    )
    data["active"] = "v3"
    with pytest.raises(Invalid):
        EncryptionPolicy.from_env(env={"MCP_STORAGE_KEYRING": json.dumps(data)})
