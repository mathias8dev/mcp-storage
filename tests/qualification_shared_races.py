"""Run against isolated SDK roots and a disposable shared PostgreSQL database."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier

import pytest

from mcp_storage import Conflict, Storage

WORKERS = 6


def race(workers, action):
    barrier = Barrier(len(workers), timeout=30)

    def run(index):
        barrier.wait()
        return action(workers[index], index)

    with ThreadPoolExecutor(max_workers=len(workers)) as pool:
        return list(pool.map(run, range(len(workers))))


@pytest.fixture
def workers(tmp_path, factory, db_url, cloud):
    provider = cloud[0]
    shared = dict(shared_job_group="media") if db_url else {}
    stores = [
        factory(
            root=tmp_path / (f"app-{n}" if db_url else "app"),
            s3=provider,
            cloud_recovery=True,
            **shared,
        )
        for n in range(WORKERS)
    ]
    for s in stores:
        s.jobs.enable_history("out")
    return stores


@pytest.mark.parametrize("same_request", [True, False])
def test_concurrent_request_replay_and_claim(workers, tmp_path, same_request):
    source = tmp_path / "clip"
    source.write_bytes(b"version one")
    ident = "b" * 32

    def request(s, index):
        name = "video" if same_request else f"video-{index}"
        try:
            return s.jobs.enqueue_upload(name, source, request_id=ident).path
        except Conflict:
            return None

    paths = race(workers, request)
    assert paths.count(None) == (0 if same_request else WORKERS - 1)
    (job,) = workers[0].jobs.list_jobs()
    assert job.id == ident and job.path in paths
    batches = race(workers, lambda s, i: s.jobs.run_pending(limit=1))
    # A worker losing the claim returns a status snapshot, including "running".
    # Verify actual execution count on the durable row after all clients join.
    assert {j.id for batch in batches for j in batch} == {ident}
    print("single request observations", sum(map(len, batches)))
    for worker in workers:
        status = worker.jobs.status(ident)
        assert status.state == "done" and status.attempts == 1
        assert worker.read(job.path) == source.read_bytes()
    source.write_bytes(b"version two")
    with pytest.raises(Conflict):
        workers[1].jobs.enqueue_upload(job.path, source, request_id=ident)


def test_partial_watch_edits_and_rebuild(workers, tmp_path, cloud):
    root = tmp_path / "original"
    root.mkdir()
    for worker in workers:
        worker.backups.register_directory("out", root)
    watch = workers[0].backups.watch_folder("", "jobs")
    edits = [
        dict(exclude=["*.tmp"]),
        dict(interval_seconds=913),
        dict(policy="latest_only"),
        dict(delete_remote=True),
    ]
    race(workers[: len(edits)], lambda s, i: s.backups.update(watch.id, **edits[i]))

    def check(w):
        assert (w.id, w.exclude, w.interval_seconds, w.policy, w.delete_remote) == (
            watch.id,
            ["*.tmp"],
            913,
            "latest_only",
            True,
        )

    check(workers[0].backups.status(watch.id))
    with closing(
        Storage(tmp_path / "cold", namespace=workers[0]._space, s3=cloud[0], cloud_recovery=True)
    ) as cold:
        cold.backups.register_directory("out", root)
        check(cold.backups.status(watch.id))


def test_six_workers_drain_one_queue_then_restore_history(workers, tmp_path, cloud):
    paths = {}
    owner = workers[0]
    for index in range(24):
        name = f"clip-{index}"
        source = tmp_path / name
        source.write_bytes(f"body-{index % 8}".encode())
        job = owner.jobs.enqueue_upload(name, source)
        paths[job.id] = name
    observed = []
    for _ in range(24):
        batches = race(workers, lambda s, i: s.jobs.run_pending(limit=2))
        if not any(batches):
            break
        for batch in batches:
            for j in batch:
                assert j.id in paths and j.state in ("running", "done"), j
                observed.append(j.id)
    assert set(observed) == set(paths)
    committed = owner.jobs.list_jobs()
    print("observations", len(observed), "committed", len(committed))
    assert {j.id for j in committed} == set(paths)
    assert all(j.state == "done" and j.attempts == 1 for j in committed)
    assert all(not owner.versions.list_versions(name).entries for name in paths.values())
    assert owner.admin.stats().files == 24
    assert owner.admin.stats().retained_unique_bytes == 8 * len(b"body-0")
    with closing(
        Storage(tmp_path / "cold", namespace=owner._space, s3=cloud[0], cloud_recovery=True)
    ) as cold:
        cold.jobs.enable_history("out")
        assert {j.id: j.path for j in cold.jobs.list_jobs()} == paths
        for path in paths.values():
            assert cold.read(path) == (tmp_path / path).read_bytes()
