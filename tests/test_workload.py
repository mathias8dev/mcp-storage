"""Exercise the SDK's real host queue, object reads and receipts against loopback S3."""

import hashlib
import json
import os
import random
import time
from dataclasses import asdict
from threading import Lock
from uuid import uuid4

from mcp_storage import Compression, JobState, Storage, TransferEnvironment
from mcp_storage.adaptive import MIB

# Anonymous size bands and folder counts from Look Contents drive_copy_workload_test.dart.
BANDS = [
    (6, 36174),
    (36, 660028),
    (45, 1486285),
    (14, 634596),
    (25, 1365253),
    (40, 2818821),
    (39, 3467879),
    (31, 3453898),
    (32, 4399120),
    (24, 4160435),
    (15, 3280221),
    (10, 2716138),
    (11, 3826914),
    (5, 2243902),
    (5, 3078508),
    (1, 1045386),
]
FOLDERS = [54, 59, 96, 49, 19, 37, 2, 23]


def test_replay_339_files(cloud, tmp_path, monkeypatch):
    sizes = [total // count + (i < total % count) for count, total in BANDS for i in range(count)]
    random.Random(42).shuffle(sizes)
    delay = int(os.getenv("MCS_DELAY_MS", "0"))
    tail = int(os.getenv("MCS_TAIL_MS", "0"))
    provider, _ = cloud
    space = "load-" + uuid4().hex
    source = Storage(tmp_path, namespace=space, s3=provider)
    files = {}
    try:
        for folder, count in enumerate(FOLDERS):
            for _ in range(count):
                i = len(files)
                data = random.Random(i).randbytes(sizes[i])
                path = f"folder-{folder}/file-{i}"
                source.save(path, data, compression=Compression.NONE)
                files[path] = hashlib.sha256(data).digest()
    finally:
        source.close()
    store = Storage(
        tmp_path,
        namespace=space,
        s3=provider,
        transfer_environment=lambda: TransferEnvironment(processors=8, memory_bytes=112 * MIB),
    )
    lock = Lock()
    peak = active = 0
    durations = []
    limits = []
    read = store._objects.part

    def delayed(rec, *args, **kw):
        nonlocal active, peak
        start = time.monotonic()
        with lock:
            active += 1
            peak = max(peak, active)
        try:
            index = int(rec.info.path.rsplit("-", 1)[1])
            time.sleep((delay + (tail if index % 20 == 0 else 0)) / 1000)
            return read(rec, *args, **kw)
        finally:
            with lock:
                active -= 1
                durations.append(round(1000 * (time.monotonic() - start)))
                limit = store.admin.transfer_diagnostics().limit
                if not limits or limits[-1] != limit:
                    limits.append(limit)

    monkeypatch.setattr(store._objects, "part", delayed)
    try:
        pages = 0
        target = tmp_path / "destination"
        for folder in range(len(FOLDERS)):
            parent = f"folder-{folder}"
            (target / parent).mkdir(parents=True)
            cursor = None
            while True:
                page = store.list_files(parent, limit=25, cursor=cursor)
                pages += 1
                for item in page.files:
                    store.jobs.enqueue_download(item.path, target / item.path)
                cursor = page.next_cursor
                if cursor is None:
                    break
        start = time.monotonic()
        done = store.jobs.run_pending(limit=500)
        elapsed = time.monotonic() - start
        assert len(done) == len(files) == len(durations) == 339
        assert all(job.state == JobState.DONE for job in done)
        assert sum(job.confirmed for job in done) == 38673558
        assert pages > len(FOLDERS)
        for path, digest in files.items():
            assert hashlib.sha256((target / path).read_bytes()).digest() == digest
        diag = store.admin.transfer_diagnostics()
        assert diag.active == diag.waiting == diag.failures == diag.outstanding_bytes == active == 0
        assert diag.transferred_bytes == sum(sizes)
        assert 1 <= peak <= diag.ceiling
        durations.sort()
        print(
            json.dumps(
                dict(
                    files=len(done),
                    pages=pages,
                    elapsed_ms=round(elapsed * 1000),
                    delay_ms=delay,
                    tail_ms=tail,
                    peak_reads=peak,
                    limits=limits,
                    read_ms={p: durations[len(durations) * p // 100] for p in (50, 95, 99)},
                    pool=asdict(diag),
                )
            )
        )
    finally:
        store.close()
