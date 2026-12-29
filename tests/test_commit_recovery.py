"""Close the test driver's own connection at commit, then recover without its cache."""

from contextlib import closing

import pytest
import sqlalchemy as sa

from mcp_storage import Storage

ACTIONS = ("create", "version", "rename", "metadata", "trash", "delete", "quota")


@pytest.mark.parametrize("operation", ACTIONS)
@pytest.mark.parametrize("committed", [False, True])
def test_database_loss_at_commit_and_remote_replay(
    factory, cloud, monkeypatch, tmp_path, operation, committed
):
    options = dict(s3=cloud[0], cloud_recovery=True)
    with closing(factory(root=tmp_path / "host", **options)) as store:
        namespace = store._space
        first = store.save("video", b"first")
        store.admin.set_quota(30)
        actions = {
            "create": lambda: store.save("other", b"extra"),
            "version": lambda: store.update("video", b"second", first.sha256),
            "rename": lambda: store.rename("video", "new/place"),
            "metadata": lambda: store.set_metadata("video", {"language": "fr"}, first.sha256),
            "trash": lambda: store.versions.trash("video", first.sha256),
            "delete": lambda: store.delete("video", expected_sha256=first.sha256),
            "quota": lambda: store.admin.set_quota(15),
        }
        engine = store._db.engine
        table = "mcs_policy" if operation == "quota" else "mcs_files"
        original = engine.dialect.do_commit
        armed = interrupted = False

        def observe(conn, cursor, statement, params, context, many):
            nonlocal armed
            if statement.startswith(
                (f"INSERT INTO {table} ", f"UPDATE {table} ", f"DELETE FROM {table} ")
            ):
                armed = True

        def lose_connection(connection):
            nonlocal interrupted
            if not armed or interrupted:
                return original(connection)
            if committed:
                original(connection)
            interrupted = True
            connection.dbapi_connection.close()
            raise ConnectionResetError("test database connection lost")

        sa.event.listen(engine, "after_cursor_execute", observe)
        try:
            with monkeypatch.context() as change:
                change.setattr(engine.dialect, "do_commit", lose_connection)
                with pytest.raises((ConnectionError, sa.exc.DBAPIError)):
                    actions[operation]()
        finally:
            sa.event.remove(engine, "after_cursor_execute", observe)
        assert interrupted

    def verify(s):
        changed = operation if committed else None
        assert s.admin.quota().limit_bytes == (15 if changed == "quota" else 30)
        assert s.admin.quota().reserved_bytes == 0
        assert s.admin.stats().versions == int(changed == "version")
        assert s.admin.stats().trashed == int(changed == "trash")
        assert s.exists("other") == (changed == "create")
        assert s.exists("new/place") == (changed == "rename")
        assert s.exists("video") == (changed not in ("rename", "delete", "trash"))
        if changed == "create":
            assert s.read("other") == b"extra"
        if changed not in ("trash", "delete"):
            path = "new/place" if changed == "rename" else "video"
            assert s.read(path) == (b"second" if changed == "version" else b"first")
            assert s.stat(path).metadata == ({"language": "fr"} if changed == "metadata" else {})
        assert s.admin.audit_recovery().tree_matches

    # Reopen the interrupted writer first to replay committed, unpublished changes.
    with closing(factory(root=tmp_path / "host", **options)) as warm:
        verify(warm)
    with closing(Storage(tmp_path / "empty", namespace=namespace, **options)) as rebuilt:
        verify(rebuilt)
