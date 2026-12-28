# Storage qualification

## Running the suite

Run the SDK suite with the locked development dependencies. With a disposable
PostgreSQL URL in `MCS_TEST_POSTGRES`, the catalog contracts run on both
SQLite and PostgreSQL. The shared-worker tests also run real subprocesses
with a PostgreSQL queue and distinct SDK roots.

~~~sh
uv run --locked --all-extras pytest -q
~~~

The same tests run against SQLite and the disposable PostgreSQL service.
Shared worker cases need PostgreSQL. Run the separate large-file cases with
`MCS_RUN_LARGE=1` on a volume with enough space for the fixture server and
restored output. This covers clear and encrypted 20 GiB uploads and a 30 GiB
range source, including restart, cold recovery and digest comparison. The
range test forbids staging and checks the SDK working directory size. The
provider is local. Results do not establish live Backblaze performance.

Run `npm run check`, `npm run check-package` and `npm test` under `ui/` for the
browser contract. The Universal Sandbox repository exercises the same bundle
in an iframe and the gateway with a real MCP client and a disposable provider.

## Coverage by workflow

| Workflow | Conditions exercised | Invariants checked |
| --- | --- | --- |
| MCP policies | Unexpected parameters, replacement, append, metadata races, create/delete races, identical uploads at quota | The runtime rejects unknown fields. Retention applies after verification. An older request cannot replace a newer revision. |
| Cross-version transfer | A one-byte change in a 13 MiB raw object | The unchanged provider ranges use server-side copy and the modified 5 MiB part is transmitted. The original SHA-256 remains verifiable. |
| Recovery of receipts | Receipt publication failure, retry and cold recovery | Failed publication defers completion. Recovery imports history without physical paths or replaying writes. |
| Upload and quota | Inline and signed parts, wrong digest at the correct length, competing completions, late PUT after abort, multipart interruption | Incomplete data never become a published file. Resumption reuses confirmed parts. Quota reservations are released. |
| Payload representations | Damaged block indexes, single-frame legacy XZ or Zstandard, damaged prepared representation or receipt | Whole-object reads remain verifiable independently. Range reads reject bad indexes. After repair, reconstruction preserves the original digest. |
| Catalogue mutations | Seeded sequences of replace, append, rename, copy, archive, trash, restore, purge and metadata changes | The catalogue, history, retained unique bytes and restored content match an independent model. |
| Publication | Create, rename, trash and purge at five failure boundaries around the redo journal and completed marker | A cold catalogue recovers a complete published state. The original authority can replay its SQL outbox. Garbage collection waits for successful publication. |
| Shared workers | Actual child processes, shared queue, independent hosts sharing PostgreSQL, conflicting writes, termination after multipart or journal progress | A live claim stays exclusive. A replacement worker reconciles durable work. A conflicting writer cannot overwrite another host's completed file. |
| Restore | Verified prefix followed by disk exhaustion, an offline restart, corrupted bytes or receipts, a changed source revision | The destination stays unpublished until verified. A valid prefix survives restart. Invalid receipts and stale revisions cannot publish a file. |
| Damaged cloud data | Missing or malformed records, invalid namespace or attributes, lost payload, wrong length or digest, corrupt pending journal | Strict rebuild fails closed. Partial salvage keeps verified files and reports dropped entries. A repaired archive can be rebuilt in the same initially empty SQL root. |
| Watch, cleanup and retention | Reconfigured watches, root replacements, redirected subdirectories, release failures, expiry, failure during Restic retention or prune | Unrelated files are preserved. Recovery resumes durable work, including verified snapshots awaiting maintenance. |
| Encrypted namespaces | Raw, Zstandard and XZ, wrong and unavailable key versions, altered or swapped ciphertext, truncated objects, damaged remote indexes and interrupted journal writes | Only sealed payloads and references appear in the bucket. Range reads authenticate each touched frame. An index can be rebuilt and repaired from verified data. A partial write preserves the previous checkpoint. |
| Encrypted recovery | Cold catalogue and range reads, selective restore, independent salvage, watched source release, resumable downloads and Restic restore into a new prefix | Verified data remains recoverable from the remote tree and historical keys. Failed verification does not publish an output or release an original. Incomplete multipart work reuses its acknowledged parts. |
| Explorer contracts | Invalid mounts and sources, unavailable listing tools, HTTP response policy, registered capabilities | Invalid configuration is rejected before registration. The static page carries its matching nonce and contains no catalogue entries. |

The tests use disposable local files, PostgreSQL, loopback HTTP and an S3
emulator. Disk pressure and some provider errors are injected. Process loss
and interruption of HTTP bodies use real processes and connections. Backblaze
B2 behaviour, operating system variants, extended load and untested fault
interleavings remain separate qualification dimensions.

## Regressions covered

| Area | Behavior asserted |
| --- | --- |
| Concurrent revisions | A queued write detects A → B → A. A competing write cannot cause latest-only to prune a different lineage revision. |
| Discovery | Unsupported names leave valid siblings eligible. Insertions and removals during a scan preserve its progress. Large directories resume from a durable inventory. |
| Watch recovery and status | A rebuilt watch can adopt a verified matching file. Permanent transfer failures surface in watch status. |
| Transfer scheduling | Resumed jobs receive service while new and delayed jobs advance across passes with small limits. |
| HTTP downloads | 429 and 503 cooldowns are respected. Body interruptions retry the remaining suffix while bytes are still arriving. |
| Source release | Cleanup can resume an interrupted unlink after verifying the selected original. A release failure leaves other watched files eligible. |
| Worker cancellation | A replacement worker clears cancelled scratch files after the lease expires. A durable commit is reconciled even if the worker dies during cancellation. |
| Shared queues | A worker in a different SDK root can resume the same watched upload and reuse remotely confirmed parts. Different worker groups keep separate queues. |

## Transfer load

The loopback download test restored all 339 files and verified their digests.
With 300 ms of simulated latency and an extra 1.5 seconds on one file in 20,
the restore pass ran for 54.8 seconds and peaked at six concurrent reads.
The SDK opened and reduced its request window during the pass.

## Large file recovery

The 20 GiB loopback scenario runs in clear and encrypted modes. Each variant
interrupts the upload after roughly 10 GiB and reuses 1,280 acknowledged parts.
It reconstructs the catalogue in an empty SDK root and checks that reconstruction
reads no payload bodies.
It validates a range that spans two frames by measuring the network
bytes and compares the SHA-256 of the full restored file with the original.
The large cases run separately from the default suite.

The narrower tests exercise activity-based renewal beyond the original upload
deadline, limits negotiated over MCP, browser parts completing out of order,
authenticated reads from portable indexes and fallback when an index is
damaged. Browser downloads check the original digest before completing.

## Coverage checkpoint

The SQLite qualification run increased branch coverage from 1,242 to 1,290
of 1,556 branches (79.8% to 82.9%). Statement coverage increased from 92.2%
to 93.5%. These figures describe the instrumented Linux runs.

The 20 GiB test and all bounded cases use temporary data. Coverage can be
measured with a branch coverage runner such as coverage.py. Run the initial
suite and then the extended suite with the same database mode when comparing
results, and combine subprocess coverage when measuring child workers.
