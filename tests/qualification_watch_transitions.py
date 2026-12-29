"""Race watch reconfiguration against cleanup after a confirmed upload."""

from contextlib import closing

import pytest

from mcp_storage import Storage

CHANGES = (
    "unchanged",
    "pause",
    "exclude",
    "keep",
    "unwatch",
    "replace",
    "edit",
    "new-cloud",
    "restored-cloud",
)


@pytest.mark.parametrize("change", CHANGES)
@pytest.mark.parametrize("registered", [True, False])
def test_watch_rechecks_release_intent_and_source_after_remote_io(
    factory, tmp_path, cloud, monkeypatch, change, registered
):
    options = dict(s3=cloud[0], cloud_recovery=True)
    source = tmp_path / "source"
    source.mkdir()
    movie = source / "movie"
    original = b"published bytes"
    movie.write_bytes(original)
    with closing(factory(root=tmp_path / "host", **options)) as store:
        namespace = store._space
        watches = store.backups
        if registered:
            watches.register_directory("in", source)
            watch = watches.watch_folder("", "out", release_local=True).id
        else:
            watch = watches.watch(source, "out", release_local=True)
        watches.scan(watch, force=True)
        watches.pause(watch)
        (job,) = watches.run_pending()
        assert job.state == "done"
        assert movie.read_bytes() == original
        watches.resume(watch)
        old_verify = store._objects.verify
        raced = False

        def verify_then_change(rec):
            nonlocal raced
            result = old_verify(rec)
            if not raced:
                raced = True
                if change == "pause":
                    watches.pause(watch)
                elif change == "exclude":
                    watches.update(watch, exclude=["movie"])
                elif change == "keep":
                    watches.update(watch, release_local=False)
                elif change == "unwatch":
                    watches.unwatch(watch)
                elif change == "replace":
                    new = tmp_path / "same-bytes-new-inode"
                    new.write_bytes(original)
                    new.replace(movie)
                elif change == "edit":
                    movie.write_bytes(b"edited")
                elif change in {"new-cloud", "restored-cloud"}:
                    other = store.update(job.path, b"new-cloud", job.sha256)
                    if change == "restored-cloud":
                        store.update(job.path, original, other.sha256)
            return result

        with monkeypatch.context() as injection:
            injection.setattr(store._objects, "verify", verify_then_change)
            watches.run_pending()
        assert raced
        if change == "unchanged":
            assert not movie.exists()
        else:
            assert movie.read_bytes() == (b"edited" if change == "edit" else original)
    with closing(Storage(tmp_path / "cold", namespace=namespace, **options)) as cold:
        expected = b"new-cloud" if change == "new-cloud" else original
        assert cold.read("out/movie") == expected
        if registered:
            cold.backups.register_directory("in", source)
            restored = cold.backups.list_watches()
            if change == "unwatch":
                assert restored == []
            else:
                (w,) = restored
                assert w.paused and w.id == watch
                assert w.release_local == (change != "keep")
                assert w.exclude == (["movie"] if change == "exclude" else [])
