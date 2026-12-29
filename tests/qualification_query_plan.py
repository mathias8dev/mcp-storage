"""PostgreSQL diagnostic after a burst. Run explicitly with pytest -s.

All simulated statistics are confined to tables local to one SQL session.
The 45-second measurement window only bounds this diagnostic's two statements.
"""

import time

import pytest
import sqlalchemy as sa


def test_catalog_after_bulk_growth(factory, db_url):
    if not db_url:
        pytest.skip("This query plan measurement needs PostgreSQL")
    prior = factory()
    for i in range(10):
        prior.save(f"old/{i}", str(i).encode())
    current = factory(space="imported", root=prior._root / "second")
    seed = current.save("seed", b"data")
    captured = []

    def capture(conn, cursor, statement, parameters, context, many):
        if "anon_1.item" in statement:
            captured.append((statement, parameters))

    engine = current._db.engine
    sa.event.listen(engine, "before_cursor_execute", capture)
    try:
        current.list_files("catalog", limit=500)
    finally:
        sa.event.remove(engine, "before_cursor_execute", capture)
    ((sql, params),) = captured

    results = {}
    with engine.begin() as conn:
        for name in ("mcs_blobs", "mcs_files"):
            conn.exec_driver_sql(
                f"CREATE TEMP TABLE {name} (LIKE public.{name} INCLUDING ALL) ON COMMIT DROP"
            )
            conn.exec_driver_sql(f"INSERT INTO pg_temp.{name} SELECT * FROM public.{name}")
            conn.exec_driver_sql(f"ANALYZE pg_temp.{name}")
        conn.execute(
            sa.text("""INSERT INTO pg_temp.mcs_files(space,path,digest,lineage,generation,meta,archived)
           SELECT :space, 'catalog/' || lpad((id/1000)::text,4,'0') || '/item-' || lpad(id::text,7,'0'),
              :digest,lpad(to_hex(id+1),32,'0'),lpad(to_hex(id+1),32,'0'),'{}',false
           FROM generate_series(0,1999999) id"""),
            dict(space=current._space, digest=seed.sha256),
        )
        conn.exec_driver_sql("SET LOCAL statement_timeout = '45s'")
        for condition in ("before", "after"):
            if condition == "after":
                conn.exec_driver_sql("ANALYZE pg_temp.mcs_files")
            plan = conn.exec_driver_sql("EXPLAIN " + sql, params).all()
            print(
                condition,
                [
                    r[0].strip()
                    for r in plan
                    if any(
                        k in r[0] for k in ("Nested Loop", "Hash Join", "Merge Join", " Seq Scan")
                    )
                ],
                flush=True,
            )
            start = time.monotonic()
            try:
                with conn.begin_nested():
                    page = conn.exec_driver_sql(sql, params).all()
            except sa.exc.DBAPIError as exc:
                if getattr(exc.orig, "sqlstate", None) != "57014":
                    raise
                results[condition] = "timeout"
            else:
                assert [row[0] for row in page] == [f"catalog/{i:04d}/" for i in range(501)]
                results[condition] = round(time.monotonic() - start, 3)
            print("first page seconds", condition, results[condition], flush=True)
    assert "timeout" not in results.values(), results
