# mcp-storage

[![Check](https://github.com/mathias8dev/mcp-storage/actions/workflows/check.yml/badge.svg)](https://github.com/mathias8dev/mcp-storage/actions/workflows/check.yml)

Give an existing Python application its own file catalog, local or S3-compatible storage, and optional MCP tools. Each application runs independently. No central storage service is required.

## Try it locally

Use Python 3.12+ and install directly from GitHub. Pin a reviewed commit in production. The base install works without MCP, PostgreSQL, credentials or a network connection at runtime.

```sh
python -m pip install "mcp-storage @ https://github.com/mathias8dev/mcp-storage/archive/refs/heads/main.zip"
```

```python
from mcp_storage import Storage

store = Storage("./storage", namespace="studio")
item = store.save("drafts/story.txt", b"Opening scene")
store.copy(item.path, "history/story.txt")
store.rename(item.path, "published/story.txt")
print(store.read("published/story.txt"))
print(store.list_files("published"))
store.archive("history/story.txt")
print(store.list_files(archived=True, search="story"))
store.restore("history/story.txt")
store.delete("history/story.txt", expected_sha256=item.sha256)
store.close()
```

The example creates persistent names. Run it in an empty directory or use [the disposable example](examples/local.py). A second create at an occupied path fails. For an intentional replacement, pass `replace_sha256=previous.sha256` to `save`.

## Attach tools to an MCP

Install the `mcp` extra for FastMCP 1.x. Add `postgres` for PostgreSQL and `direct` for signed uploads to a private S3-compatible bucket.

```python
from mcp.server.fastmcp import FastMCP
from mcp_storage import Permission, S3, Storage, StorageFeature
from mcp_storage.tools import register_storage_tools

app = FastMCP("Studio")
store = Storage(
    "./storage",
    namespace="studio",
    s3=S3.from_env(),
    cache_bytes=256 * 1024**2,
    permissions={Permission.READ, Permission.WRITE},
)
register_storage_tools(
    app,
    store,
    features={StorageFeature.FILES, StorageFeature.TRANSFERS},
)
```

The host starts its usual transport. It authenticates callers and selects the namespace, permissions and optional security metadata via `meta=`. Each registration shares one authority. Use a separate secured registration per trust boundary. The SDK defaults to all permissions for trusted Python code. Pass the minimum needed in an MCP. The tool adapter uses worker threads and applies the same checks as SDK operations. Tools never select host paths, credentials, buckets, repositories or namespaces.

**Upgrade to 0.2**. Names now start with `storage_` to avoid collisions. Pass `prefix=""` to keep bare names or supply a unique prefix. Omitting `features` enables the first nine file tools and, with cloud credentials, sharing and revocation. An explicit group set replaces this selection. Passing an empty set registers nothing. Back up the catalog and objects before upgrading. Stop older processes before opening a v1 catalog. The first open upgrades all namespaces in that database in one transaction. Running v1 writers against v2 is unsupported.

### Tool catalog

These 76 suffixes are available across eight groups. Registration intersects the selected groups with provider availability and permissions.

| StorageFeature | Tool suffixes | Authority |
| --- | --- | --- |
| FILES | `list_files`, `file_info`, `download_file` | Read |
| FILES | `save_file`, `copy_file`, `rename_file`, `archive_file`, `restore_file`, `delete_file` | Create needs write. Copy and archive changes also need read. Rename additionally needs delete. Permanent deletion needs delete and the digest. |
| FILES | `read_text`, `exists`, `write_text`, `update_file`, `append_file`, `set_metadata`, `batch_operations` | Reading needs read. Creating text needs write. Metadata needs both. Replacing, appending and batches require both plus delete. |
| DIRECTORIES | `create_directory`, `move_directory`, `copy_directory`, `delete_directory`, `tree`, `directory_size` | Create needs write, listing needs read, copy needs both. Move also needs delete. Recursive deletion needs read and delete. |
| TRANSFERS | `prepare_upload`, `upload_part`, `transfer_status`, `complete_upload`, `abort_upload`, `sign_upload_part`, `import_url` | Write. Replacing a file needs read and delete. Comparing an existing digest requires read. Direct uploads also require share, a bucket and botocore. Imports require an explicit origin allowlist. |
| TRANSFERS | `job_status`, `list_jobs`, `retry_job`, `cancel_job`, `discard_job_work`, `run_pending_jobs` | Read and manage. A worker pass also requires write. |
| SHARING | `share_file`, `export_file`, `revoke_share` | Cloud and share. Issuing links also requires read. |
| VERSIONING | `trash_file`, `list_trash`, `restore_trash`, `empty_trash`, `list_versions`, `restore_version` | Delete to trash, read to list, both read and write to recover. Replacing a revision also needs delete. Emptying requires delete and manage. |
| LIFECYCLE | `offload_file`, `hydrate_file`, `evict_file`, `evict_files`, `compress_file` | Read and write for cloud placement or eviction. Recompression requires read and manage. |
| ADMIN | `stats`, `get_quota`, `analyze_usage`, `find_duplicates`, `verify_integrity`, `cleanup`, `health`, `transfer_diagnostics` | Manage, plus read for statistics, breakdowns and verification. Retention pruning also needs delete. |
| ADMIN | `set_quota`, `clear_cache`, `collect_garbage` | Manage. |
| ADMIN | `audit_recovery`, `repair_file` | Cloud recovery, read and manage. Any repair also requires write. |
| BACKUP | `backup`, `list_backups`, `restore_backup`, `verify_backup`, `backup_status` | Read and manage. Restoring into the active namespace also needs write. The host configures the Restic repository and schedule. |
| BACKUP | `watch_folder`, `list_watches`, `watch_status`, `update_watch`, `pause_watch`, `resume_watch`, `scan_watch`, `unwatch`, `run_pending_watches` | Read, write and manage. All except `list_watches` and `watch_status` also need delete. |

Use `ident` for job actions and `after` with `limit` to page through jobs by
ID. A worker pass accepts `limit` and an optional `timeout`. Watch actions take
the `watch` ID returned by `watch_folder` or supplied by the host. `scan_watch` accepts
`limit` and `force`. A watch worker pass accepts `limit` and `timeout`.

Use `audit_recovery(limit=100, cursor=None, repair=False)` for a page of
findings and `repair_file(path)` for one existing Cloud file. Use
`verify_backup(snapshot_id)` to check a Restic snapshot using a disposable
restore and `backup_status()` to inspect the scheduled backup.

MCP calls accept logical catalog paths and IDs. Host code registers watch
sources and local transfer paths, supplies originals for repair or release,
and chooses filesystem destinations for recovery.

### Monitoring a host-authorized tree

The host calls `store.backups.register_source("workspace", adapter)` **before**
`register_storage_tools`. The adapter implements `WatchSource` to identify a
logical root, page through direct children, test existence, open a revision via
`RangeAccess` and conditionally release a verified source. Register only trusted
adapters. The MCP cannot specify an arbitrary host directory. Without a registered
source, the creation tool stays hidden.

For a service that can read a local directory, use
`store.backups.register_directory("outputs", Path("/data/outputs"))` instead.
The path must be separate from the SDK storage root. The MCP receives only
the provider name and relative paths. Discovery uses the local upload engine.
After losing the catalog, register the directory again, review the paused
watches and resume the selected ones.

Call `storage_watch_folder` with these arguments to back up new revisions automatically.

```json
{"source":"projects","destination":"productions","policy":"versioned",
 "interval_seconds":300,"exclude":["**/*.tmp"],"delete_remote":false,"release_local":false}
```

- A source of `""` selects the registered root. Use `provider` when more than one exists.
- Use `storage_list_watches(after="",limit=100)` and `storage_watch_status(watch)` to check the configuration, scan generation, job counts, pause state and errors. After resuming a watch, wait for a newer generation than at pause, `scanning=false` and `next_at>0`. A previously completed job can appear before the new scan begins.
- Change `policy`, `interval_seconds`, `exclude`, `delete_remote` or `release_local` with `storage_update_watch(watch,...)`. Existing transfers retain their original policy. `storage_pause_watch` suspends discovery and cleanup. `storage_resume_watch` makes the next scan due. `storage_unwatch` removes the registration.
- `storage_scan_watch(watch,limit=100,force=false)` advances one discovery page. Repeat while false. True can mean complete, paused or not due. Uploads run separately. `storage_run_pending_watches` also pumps the shared transfer queue, including independent jobs.
- A continuous host can run `store.jobs.run_worker(stop)` in a dedicated thread and schedule `store.backups.tick()` independently. Otherwise call `store.backups.run_pending()` on a timer.
- The host can register a verified resumable receiver with `store.jobs.register_sink(name, resolver)`, then call `store.jobs.restore(path,destination,provider=name,expected_sha256=digest)`. A `DownloadSink` returns the verified prefix from `resume()`, acknowledges durable `append(offset,data)` calls and publishes under `commit()` after the receiver checks the full digest. Its idempotent `discard()` removes only unpublished data on cancellation or explicit `discard_job_work`. Transient interruptions retain the verified prefix for retry.

### Files, revisions and directories

- Use relative, case-sensitive paths with slash separators. Ancestors are implicit. Use `store.directories.create` to retain an empty directory. Browse with `list_files` or `store.directories.tree`. Continue with the same filters and `next_cursor`. Search matches literal path substrings. Pages contain at most 500 entries.
- Creating an occupied path fails. Updating or appending content requires the current digest and retains the prior revision. Rename carries history and metadata. Copy gives the new name its own history. `store.versions.restore_version` keeps the displaced revision. Metadata accepts up to 64 string attributes and 16 KiB of serialized JSON.
- `archive_file` changes listing membership. Archived content remains readable. `trash_file` frees the logical name and retains recovery history. `delete_file` removes the name and its entire history permanently. Directory deletion checks the caller's expected file count and trashes the files. A batch can apply up to 100 digest-checked copy, rename, trash, archive or restore changes in one transaction.
- Deduplication uses the SHA-256 of original bytes within a namespace. A second save reuses the existing encoding. `Compression.AUTO` samples 64 KiB before trying Zstandard. `FAST` tries Zstandard level 3, `ARCHIVE` tries XZ level 6 and `NONE` requests raw bytes. The SDK keeps raw bytes if compression would expand them. `store.lifecycle.compress` rewrites the shared representation for every reference while preserving the original digest.

### Transfers and sharing

Pass an open binary file to `store.save` for large application outputs. To download to a host-selected unused path, call `store.download(path, destination)`. Consume `iter_bytes` to completion for whole-object verification. SDK ranges are capped at 8 MiB. New objects use independently hashed 1 MiB frames, including compressed ranges. Reading a range from a v1 object requires full verification until re-encoded.

Inline MCP writes use base64 and accept 256 KiB by default. The negotiated budget applies to text, save, update and append operations. Unknown arguments are rejected before the tool runs.
`update_file`, `append_file` and `write_text` accept `policy` (default `versioned`).
Replacing an existing file requires its `expected_sha256`. Without it,
`write_text` can only create a new file.
`prepare_upload` accepts `policy` (default `create_only`) and an optional `expected_sha256`.
The SDK fences the destination at preparation and checks it again before publication.
`skip_unchanged` accepts matching verified bytes. `versioned` retains revisions.
`latest_only` prunes older revisions after successful verification.

For multipart uploads and downloads, hosts can set `inline_transfer_bytes` on
`Storage` to match their gateway's message budget, up to 8 MiB per part. Upload
sessions return their part size and the file manager discovers the download
budget from the tool schema. Allow room for base64 and JSON framing in gateway
limits. On download, continue with `next_offset` and the first response's
`file.sha256` as `expected_sha256`.

1. For a larger upload, call `storage_prepare_upload` with `path`, original `size` and lowercase `sha256`. Keep the returned `id` and `part_size`. Activity renews the reservation. By default, an idle upload is eligible for
   cleanup after 24 hours. Set `upload_idle_seconds` on the host to choose a
   different inactivity period. Direct parts share a renewal window so an active
   upload can keep all earlier parts without updating thousands of deadlines on
   each request. The name is checked again on completion.
2. Submit zero-based parts with `storage_upload_part` using `upload_id`, `position` and `data_base64`. Identical repeats are safe. Alternatively prepare with `direct=true` and call `storage_sign_upload_part` for each position. PUT the original part bytes to the returned URL with the exact returned Content-Length. URLs last at most 15 minutes. Keep them private.
3. After a restart, inspect `storage_transfer_status` by position. Complete with `storage_complete_upload` or cancel with `storage_abort_upload`. Completion reads all parts, verifies the original size and digest, stages the canonical object and commits the name. A part mismatch prevents publication. If the state is `finalizing`, the file exists but retention has not been confirmed. Retry `storage_complete_upload` with the same ID. No part needs to be resent. Abort and expiry release reservations through cancellation or cleanup. Outstanding PUTs can still write temporary data until their signatures expire.
4. Inline parts occupy catalog space until closed. Direct parts use separate temporary bucket objects. Raw completion streams the durable parts into an unpublished object and rebuilds its index during verification. Requesting compression can require a raw spool and an encoded copy. Signing avoids relaying the request body through MCP. Completion still reads the staged data and verifies the final object, which can incur transfer costs.

URL imports are disabled by default. Set `import_hosts=("files.example.org",)` in trusted Python code to permit exact HTTPS hosts. Supply the expected size and SHA-256. The importer pins a public address, verifies TLS and rejects redirects.

`store.lifecycle.share(path, seconds=300)` materializes an independent verified original in the private bucket, including for XZ or Zstandard. Treat its signed URL as a bearer credential. A link lasts 1–3600 seconds. `export_file` also checks an expected digest and returns metadata. Save the `share_id` for immediate revocation via `store.lifecycle.revoke`. Previously downloaded bytes cannot be recalled. Deleting or trashing the file queues associated links for the next cleanup. The Python shortcut `signed_url` returns just the URL.

## Configure storage

Local mode stores the catalog and objects under a persistent private root. Set all five [B2 settings](.env.example) in the host environment to use Backblaze's S3-compatible API. Supply the HTTPS S3 origin without a bucket or path. `S3.from_env()` returns `None` if all fields are empty. Incomplete settings fail at startup. The SDK never loads a dotenv file implicitly.

Use a dedicated bucket or provider-enforced prefix and scoped credentials for each application. Permit reading, writing and removing SDK objects including specific versions. Reserve the namespace for the SDK. By default, payload keys are opaque and the **catalog must persist even in cloud mode**. Enable cloud recovery below to rebuild the file tree after losing the database.

Set `S3(prefix="...", ...)` or `MCP_STORAGE_B2_PREFIX` to place the namespace under a trusted, provider-scoped prefix. A prefix of `apps/example` and namespace `media` store objects under `apps/example/media/`. The prefix is part of the catalog's backend identity. Changing it requires an explicit migration.

- With S3 configured, new unique objects go to the bucket by default. With `hybrid=True`, they start locally unless cloud recovery is enabled. With both options, the bucket is authoritative and local copies can be pinned or cached. A local catalog can opt into hybrid storage using the same persistent root and a fixed cloud destination. A provider change never silently moves existing data.
- `store.lifecycle.offload` verifies a remote copy before releasing local content for that digest. `hydrate` pins a verified local original for full and range reads. `evict` verifies the authoritative remote bytes before releasing the replica and its cache entry. Pins are host-local and outside the LRU limit.
- SQLite suits a single persistent host. For independent replicas, use the same PostgreSQL `database_url`, namespace and cloud configuration. The database role must be able to create and migrate the tables. Local or hybrid primary objects require a shared persistent filesystem. Pin and cache cleanup is local to the host performing it.

### Rebuild the file tree from S3 or Backblaze B2

For storage with an authoritative cloud copy, enable recovery in the host.
The default recovery layout exposes logical paths and application metadata to
bucket readers. To protect these fields, configure
[client-side encryption](#encrypt-a-cloud-namespace). Keep the bucket private,
grant the SDK permission to list its prefix and keep credentials out of metadata.

```python
from mcp_storage import S3, Storage

store = Storage(
    "/var/lib/example",
    namespace="media",
    s3=S3.from_env(),
    cloud_recovery=True,
)
```

**First activation** requires read, write and manage access. Stop all writers,
keep the original database and open that database with the option enabled.
The SDK streams and verifies each distinct payload, then publishes references
without uploading the payloads again. This upgrades only that namespace to
catalog version 3. Use the same option and a single shared catalog for all
subsequent workers, including readers. Start the management process first.
An older SDK cannot open an upgraded namespace. A bucket of opaque keys alone
cannot be imported. Before activating recovery on an existing hybrid store, offload all retained payloads. Activation verifies that every retained object is recoverable.

**After volume loss**, stop the old workers and run the same code with an empty
catalog, the same namespace, bucket and prefix, and the intended quota. A cold
open lists the references, validates their checksum and checks the presence and
stored size of each distinct payload before committing the reconstructed catalog.
Normal startup checks the state marker without downloading the tree. A download
checks the entire original SHA-256 before publishing its output. Run
`store.admin.audit_recovery()` across its pages to verify the whole archive.
Activation of an existing namespace also verifies the whole archive.
Independent catalogs must never write the same prefix. A mismatched or damaged
tree aborts recovery. Restore missing objects before retrying.

Under the namespace, payloads keep their immutable SDK keys. For example,
`_mcs/v1/files/studio/clip.mp4.json` describes a file and points to its payload.
`folders/` stores explicit directories and `history/` stores revisions and trash
under the same `_mcs/v1/` prefix. Oversized keys use `long/` with the original
path in the record. The SDK preserves supplied string attributes, including
timestamps or modes set with `set_metadata`. It cannot infer filesystem
attributes from an arbitrary byte stream.

A change queues affected names in SQL and publishes only their records.
`_mcs/v1/state.jsonl` normally holds one fixed-size checksum and format header.
While an update is in progress it also contains the changes needed to replay
that transaction after a crash. A publication error can follow a local commit.
Keep the original catalog and reopen it with management access to retry.
Only remove the original source after successful publication. Account for
old object versions retained by the provider, including metadata versions.

Recovery restores active and archived files, empty folders, revisions, trash,
deduplication and used bytes. Quotas and logical watches use separate records
under `_mcs/operations/v1/`, protected by the same archive cipher when enabled.
Register the same provider after cold recovery, check the source tree and resume
the paused watches explicitly. Physical host directories, open transfer parts,
credentials, temporary shares, cleanup queues and caches stay outside recovery.

A quota change and its pending publication are committed together. After a
provider error, keep the catalog and reopen it with management access. The SDK
also publishes an existing local limit on upgrade when its remote record is
missing. A different remote limit requires reconciliation. Never use a stale
catalog to replace the current one. Logical watch changes replay on provider
registration and worker ticks. A manual scan cannot apply an unconfirmed change.
A failed publication leaves that watch pending while other watches can advance.
The explorer submits only settings edited in the open form.

Each new quota, portable watch or job receipt also writes a small presence marker
under `_mcs/required/v1/`. Keep both prefixes together. During cold recovery a
missing required quota blocks startup, a missing watch blocks registration of
that provider, and a missing receipt marks history unhealthy. Older records
without markers remain readable. Losing both a record and its marker cannot
be distinguished from a record that was never published.

To keep completed transfer receipts across volume loss, call
`store.jobs.enable_history("productions")` before starting workers on every
host sharing the queue. Each success publishes one small record under
`_mcs/operations/v1/jobs/` using the catalog's encryption policy. After a rebuild,
successful transfers are queryable again but cannot be replayed. A host may
supply `origin=UploadOrigin(path, revision, submitted_ns, snapshot=False)` when
enqueuing an upload to retrieve the latest successful receipt with
`store.jobs.latest_upload(path)`. Only pass logical names and non-secret revisions.
A receipt describes a past operation. Verify the current destination and source
before releasing the original. Active jobs, partial downloads and upload sessions
need their original working volume. Re-scan recovered watches after reviewing
their roots and retention settings. An unreadable receipt leaves valid jobs
available and sets `history=false` in `admin.health()`. Repair the damaged
record and call `enable_history` again. Network failures still propagate.

A restore receiver can implement `published() -> bool` to resolve a lost commit
reply before cancellation. Verify the final file and its expected digest.
A complete staging file alone must return false. If the result is unknown,
raise an error and retry reconciliation. A receiver without this check must
support replay of an uncertain commit. After a confirmed commit, a retry of the
history write never publishes the file a second time.

Use `EncryptionPolicy.from_env()` for an optional host keyring. Set either
`MCP_STORAGE_KEYRING` or `MCP_STORAGE_KEYRING_FILE` with a JSON document containing
an `active` version name and a `keys` mapping from names to base64-encoded
32-byte keys. Keep all required keys independently of the storage volume.
Garbage left by an interrupted upload may remain in the bucket. New objects
publish a block index whose checksum is recorded in their recovery references.
A partial read loads that index on demand and verifies only the touched frames.
For older objects without an index, the first partial read builds one from verified
bytes when the encoding supports it. A legacy single stream without independent
frames uses full verification on partial reads. A restored raw object can resume
from a retained offset and verifies the completed file before publication. Deletions and purges in the SDK update the tree. Keep independent
Restic snapshots for point-in-time recovery and loss of the bucket itself.

### Encrypt a cloud namespace

Install `mcp-storage[encryption]` and enable the policy in trusted host code
for a **new cloud namespace**. Each namespace can have its own key provider
and wrapping-key reference. Provision the 32-byte wrapping key through the
host's secret store and keep a recoverable copy outside the bucket.

```python
from mcp_storage import EncryptionPolicy, LocalKeyProvider, S3, Storage

# load_secret_bytes is supplied by the host and returns the raw wrapping key.
encryption = EncryptionPolicy(
    LocalKeyProvider({"media-v1": load_secret_bytes("media-v1")}),
    wrapping_key="media-v1",
)
store = Storage(
    "/var/lib/example",
    namespace="private-media",
    s3=S3.from_env(),
    encryption=encryption,
)
```

The SDK compresses eligible originals and seals each frame before uploading it.
Resuming multipart reuses the captured object identity and wrapped key, so it
can reuse acknowledged parts without staging a full ciphertext copy. Range reads
authenticate the required frames before exposing their bytes. Whole downloads
also verify the original SHA-256 before making the destination visible.

Encryption enables cloud recovery automatically. Logical paths, file data,
original hashes, application metadata, the publication journal and the range
indexes are sealed. Bucket listings reveal the storage prefix and namespace, opaque
identifiers, object sizes, timestamps and standard provider metadata. The
bootstrap object contains the format and the wrapped key for recovery metadata.
SQL, pinned replicas, working copies and caches belong to the trusted host and
can hold plaintext. Protect those volumes according to the host's policy.

To reconstruct after losing the volume, use the same bucket, prefix, namespace
and key provider with an empty SDK root and catalog. Use `CloudRecovery` with
the same policy to restore one file without creating a catalog. Run the
archive audit to verify the payloads across the whole namespace. Copy retained
files and metadata through the SDK when migrating an existing clear prefix.
In-place activation on a clear namespace is rejected to avoid a mixed archive.

To select a new wrapping key, supply the old and new key versions to the provider
and set `wrapping_key` to the new reference. New payloads use that reference.
Keep earlier versions for existing payloads and in-progress uploads. The catalog
bootstrap keeps its original wrapping-key version. Removing an earlier key
requires migrating the archive to a fresh namespace. A custom `KeyProvider`
can delegate wrapping and unwrapping to a KMS using the supplied binding.

Use authenticated SDK or MCP transfers with this policy. The existing direct
signed PUT, share and export helpers handle plaintext bucket objects and are
unavailable for encrypted namespaces. Restic snapshots use their own repository
encryption and credentials.

### Verify, repair and recover individual files

`store.admin.verify(path)` hashes the authoritative bytes and rechecks the
current revision. With cloud recovery enabled it also checks the namespace
marker and the exact remote reference. After an interrupted upload, retry
`complete_upload` with its original ID to reconcile publication. Repeating
completion or querying a completed upload in recovery mode rereads the
payload. A successful check covers this revision only.

The following operations belong to the trusted Python host. Do not expose
arbitrary local paths through MCP. For a read-only rescue, use the same S3
prefix and namespace as the original store. No source database is needed.

```python
from pathlib import Path
from mcp_storage import CloudRecovery

with CloudRecovery(namespace="productions", s3=s3) as rescue:
    rescue.restore_file("films/final.mp4", Path("/restore/final.mp4"), expected_sha256=known_digest)
    report = rescue.salvage(Path("/restore/new-sdk-root"))
```

- `restore_file` reads one reference and verifies the decoded content before
  publishing at an unused path in an existing directory. Pass `version_id` for
  a historical revision with its recorded logical path. An independent SHA-256
  is optional with an intact marker and mandatory if the marker is missing.
  A single-file restore does not validate unrelated mappings.
- `salvage` creates a **new offline** root. Reopen it with
  `Storage(root, namespace="productions")` without S3. It keeps valid entries,
  verifies each distinct stored object and recreates its indexes. Inspect
  `salvage.jsonl` for rejected keys and the summary. Counts include folders
  and revisions. A missing reference has no name to report. A false
  `checksum_matches` means the tree is unconfirmed or incomplete. A true
  value checks mappings only, so also check `rejected`. Never promote a
  partial root automatically. Both rescue operations reject a pending journal
  or invalid state. Provider or disk failures may interrupt the operation.
  Use a new destination after investigating a failed attempt.

With the original SQL catalog still available, audit it in pages. This needs
READ and MANAGE. Repairs also require WRITE.

```python
cursor = None
while True:
    page = store.admin.audit_recovery(limit=50, cursor=cursor)
    for item in page.items:
        if item.issues:
            print(item.kind, item.name, item.issues)
    cursor = page.next_cursor
    if cursor is None:
        print("Remote mapping checksum matches", page.tree_matches)
        break
```

Every page verifies referenced payloads, sharing work for repeated blobs on
that page. Only the last page scans all remote mappings for missing or extra
entries. Restart if the catalog changes. Use `repair=True` to recreate missing
or malformed JSON references from matching SQL fingerprints, rebuild frame
indexes, and restore missing payloads from hydrated originals. Alternatively,
`store.admin.repair_file(path, source=original)` accepts a host-selected file.
Repair snapshots that input locally, checks the exact original digest, codec
and encoded length, uses conditional provider writes and verifies the result.
Allow scratch space for the original and its encoded copy. Inspect `repaired`
and unresolved `issues`. A conflicting JSON object, an existing damaged payload
or an unsupported conditional write requires operator intervention. No repair
deletes extra remote keys. Run a fresh audit and a clean restore drill before
relying on a repaired backup.

**Releasing local files** is explicit. With recovery enabled, `lifecycle.evict`
and `store.lifecycle.release_source(path, original, expected_sha256=digest)`
check the whole mapping tree, quota and stored length of every referenced
object. A missing object elsewhere would prevent strict reconstruction. The
SDK reads the selected payload to verify its digest. Batch releases amortize
the inventory cost. `admin.payload_present(path, digest)` only checks the
catalog digest and provider size. It cannot authorize deletion. Eviction removes a hydrated replica. Releasing
a source requires READ, MANAGE and DELETE, an active cloud revision and a
single-link regular file outside the SDK root. Stop writers and use a private
directory. The SDK checks the digest and file identity, then isolates the name
before unlinking it. After an interruption, `store.admin.cleanup()` uses the
local release journal to verify the remote revision and finish the interrupted
operation. If either copy has changed, it reports the error and retains the
original. Automatic release requires a separate explicit watch option.

### Network reuse between revisions

For a raw, unencrypted multipart replacement, the SDK compares the previous
object's block index and asks S3 to copy unchanged parts internally. Each
non-final part spans at least 5 MiB. A provider without part-copy support
can fall back to ordinary uploads. The destination is verified in full.
A distinct revision remains a complete object. Compression and per-object
encryption can change the stored representation and use the normal upload path.
`sent_bytes` counts multipart data once per attempt even if the signer rewinds
the body. `range_source_bytes` measures reads from registered sources and
`verified_bytes` counts whole streams checked against their original digest.

### Adaptive transfers

A `Storage` instance shares request admission across simultaneous uploads, indexed
downloads, large raw reads and batches of recovery metadata. Start at one
request and refill slots as requests finish. The policy checks aggregate
throughput, confirms marginal gains, and backs off after sustained slowdown or
provider throttling. Available CPU and memory determine the request and file
preparation budgets. Power-saving and metered connections lower concurrency.
Ordered reads reserve room for buffered results. A route change discards stale
measurements. Temporary provider cooldowns honor `Retry-After`. Interrupted
ranges keep making progress across request retries. Repeated stalls return
control to the caller or persistent queue. Explicit deadlines still apply.

Admission rotates between waiting files. When the first part cannot fit in
memory, one smaller request can pass before the pool drains for that part.
For requests with a known size and deadline, the pool estimates completion
from outstanding bytes, throughput and latency before dispatch. Estimates
are conservative and cannot interrupt a provider call already in progress.
Overlapping reads of the same stored ranges, verification and repair calls
can share work within an instance. A completed call is never cached as proof
for a later verification.

The default sampler uses CPU affinity, cgroup v2 limits inherited by the worker,
available RAM and the default route where measurable. Pass a callable as
`transfer_environment` to supply a `TransferEnvironment` with your own CPU
count, memory budget in bytes, route identifier, online state and metered or
power-saving flags. The SDK samples at most once per second. Memory limits
guide admission and sizing. A single transfer unit, SDK buffers and decoder
allocations still need RAM.

- Pass bytes or an ordinary binary file positioned at zero to avoid a full
  temporary copy. File identity and timestamps are checked before publication.
  Non-seekable input needs a spool. Hybrid offload reuses the encoded file.
  Scratch writes account for filesystem allocation units and concurrent
  reservations on the same volume. Automatic compression falls back to raw
  when it cannot allocate scratch space.
- S3 uploads use native resumable multipart when the stored object exceeds the
  adaptive part size. Retrying the same path and content reuses the saved part
  layout and acknowledged parts. The SDK verifies the complete object before
  publishing its name. Run cleanup to abort abandoned sessions after their 24-hour grace
  period. Configure the bucket to expire orphaned multipart uploads after a
  longer interval in case a process dies before saving the provider session ID.
- Downloads and hydration keep private `.mcs-download-*` directories beside
  their destinations until successful publication. Retry with the same path
  and revision. The SDK rechecks local receipts, truncates damaged tails, then
  requests missing ranges of indexed remote objects. Legacy and local inputs
  can require rereading the prefix. The final SHA-256 covers the entire file.
  Keep destination directories private. Cancellation retains partial bytes
  for resumption. Remove abandoned partial directories only after stopping
  their workers.
- For synchronous calls, use `with controlled(cancel=event, timeout=seconds,
  progress=callback):` from `mcp_storage`. Progress reports the cumulative
  acknowledged bytes for multipart uploads or verified bytes for downloads.
  Cancellation and deadlines apply between work units. An in-flight provider
  call may finish first.

Interrupted ranged reads retain the received prefix for the next attempt in
the same request. Only complete authenticated ranges are checkpointed for
restart. Transfer diagnostics expose elapsed time to first received bytes,
live throughput, bytes supplied to upload writers, received bytes, confirmed
upload bytes and requests stalled for at least 30 seconds. These counters
measure SDK activity, including retries. Provider calls can still block until
their own timeouts. Progress samples can open more slots before completion.
Idle capacity decays every 15 seconds and resets after two minutes.

### Persistent host transfer queue

The trusted host schedules files and drives the queue. No background daemon
starts on import. By default, the queue stores local paths in SQLite under a
private, persistent root. Use one root per host and catalog. These paths stay
outside the MCP tool surface.

To share jobs and watch cursors across workers on different hosts, set the
same `shared_job_group` on each `Storage` instance, alongside the same PostgreSQL
`database_url`, namespace and provider configuration. Mount job source and
restore directories at identical absolute paths for all workers. The filesystem
must report stable file and directory identities across those mounts. The
database role needs permission to create the group's schema. A replacement
worker can claim interrupted jobs and regenerate any host-local working files
it needs. Existing SQLite jobs stay in their original queue.

```python
from pathlib import Path
from mcp_storage import JobState

# Schedule once. Retain the job ID in the host if needed.
job = store.jobs.enqueue_upload("studio/clip.mp4", Path("/workspace/clip.mp4"))

# Run this from the host worker on each tick, including after a restart.
for result in store.jobs.run_pending(limit=100, timeout=300):
    if result.state == JobState.FAILED:
        print(result.id, result.error)

if store.jobs.status(job.id).state == JobState.DONE:
    store.jobs.enqueue_download("studio/clip.mp4", Path("/exports/clip.mp4"))
```

Use existing parent directories and unused destinations. Queue uploads use the
same storage tier as `save`. The runner needs manage, read and write permissions.
`list_jobs(limit=100, after=last_id)` pages through retained jobs. Pass
`recent_first=True` for reverse insertion order and keep the same order across
pages. Imported receipts use import order. Provider restores report their
logical `destination`. Physical host paths stay private. Use
`cancel(id)` for cooperative cancellation and `retry(id)` to requeue a waiting,
cancelled or failed job. A changed input or unexpected destination revision
fails safely. Queue workers renew a 60-second lease. A native upload lease can
defer a restart by up to ten minutes. The queue prioritizes partially confirmed
transfers and alternates between resumed, new and delayed work. Transient failures and resource deferrals remain scheduled with backoff.
Conflicts, bad input and failed integrity checks surface as terminal errors.
Jobs report attempts, counted failures and the exception class. The
transfer queue itself never deletes the original source. After a verified
commit, cancellation lets pending publication finish. A host that creates
temporary snapshots can register `jobs.register_snapshot_cleanup(callback)`.
Explicit `jobs.discard_work(id)` then removes the host snapshot of a stopped
job. Cancellation alone leaves that snapshot available for a retry.

During retries the host reuses a digest for an unchanged regular file and
retains a checksummed block index plus any compressed representation in
`work/<namespace>/<job-id>`. The original must remain available until commit.
Changed scratch files trigger re-encoding. Uploaded data is verified against
the original digest. Success and cancellation discard the work directory.
For a terminal failure, `jobs.discard_work(id)` frees scratch space without
removing the source. Keep work files and the queue private.

For a versioned source outside the worker's filesystem, register a trusted
resolver with `store.jobs.register_range_source(provider, resolve)` on each
worker and enqueue a `RangeSource(provider, locator, revision, size)`.
The resolver returns a `RangeAccess` that supplies the file SHA-256 and ordered
block hashes for the requested block size, reads the requested ranges, and
checks the pinned revision before publication. Keep the provider identifier and
locator stable across restarts. Store credentials in the host adapter.

Range jobs use the raw codec, share the ordinary upload policies and persist
their native multipart progress. The SDK streams the requested ranges and
verifies the resulting object. A caller that needs a frozen local copy or
local compression can still enqueue a local `Path`. Use `request_id` to make
repeated submissions of the same job idempotent.

Inspect `store.admin.transfer_diagnostics()` or the manage-only MCP tool
`storage_transfer_diagnostics` for concurrent requests, outstanding and buffered
bytes, throughput, latency, cooldown, retries and reuse. Counts cover admitted
operations and can include verification reads. They are not a provider bill.
Enable DEBUG on `mcp_storage.adaptive` and `mcp_storage.jobs` for operation and
request IDs, attempts and durations without file names, URLs or content.

### Upload policies and recurring folder backups

```python
from pathlib import Path
from mcp_storage import UploadPolicy

job = store.jobs.enqueue_upload(
    "films/current.mp4", Path("/workspace/current.mp4"), policy=UploadPolicy.VERSIONED
)
```

| UploadPolicy | Behavior on an existing active destination |
| --- | --- |
| `CREATE_ONLY` (default) | Refuse an occupied path, even on retry of a conflicting job. |
| `SKIP_UNCHANGED` | Verify matching bytes and reuse them. Reject different content. |
| `VERSIONED` | Verify and reuse identical content or replace while retaining earlier revisions. |
| `LATEST_ONLY` | After verifying the current copy, remove earlier logical versions of this lineage, even on an identical upload. |

All four create missing files. The last two also require DELETE. Scheduling
captures the destination revision and a write generation. A destination that
changes and then returns to the same content still triggers a conflict. A receipt committed with the catalog lets a retry reconcile its own
upload after a crash. A verification failure leaves earlier revisions intact.
History cleanup affects neither other names sharing a blob nor independent
Restic snapshots. Unreferenced payloads follow ordinary garbage collection.
Allow quota for both revisions until the new one has been verified.

```python
from threading import Event
from mcp_storage import UploadPolicy

watch = store.backups.watch(
    source=Path("/workspace/productions"),
    destination="productions",
    policy=UploadPolicy.VERSIONED,
    interval_seconds=300,
    delete_remote=False,
    release_local=False,
    exclude=["**/node_modules/**", "**/.cache/**", "**/*.tmp"],
)
# On a host timer, advance each due scan, then run eligible transfers.
results = store.backups.run_pending(limit=100, timeout=300)
status = store.backups.status(watch)

# Alternatively run this in a dedicated worker and signal stop.set() on shutdown.
stop = Event()
# store.backups.run_loop(stop, poll_seconds=5, limit=100, timeout=300)
```

- The host grants MANAGE, READ, WRITE and DELETE and owns the worker. No
  background daemon starts on registration. Watches and their cursors use
  the persistent job database. Keep each source separate from the SDK root.
  The scanner can reconnect an existing file after verifying its archived bytes
  against the source. It reports a conflict when the existing file differs.
  Repeating the same registration returns its ID.
- Each tick advances a page per selected watch and pumps the shared job queue.
  The timeout applies to the transfer pass. Stop requests take effect between
  ticks. `scan(watch, limit=100, force=True)` advances discovery without
  running jobs. Repeat while it returns false. The interval starts after a
  full pass. Discovery saves the directory and offset after each page and
  keeps a bounded set of live iterators. On restart it replays the directory
  stream to the committed offset. Changes during a scan can be picked up
  on the next pass. An incomplete inventory blocks deletion reconciliation.
- Discovery polls ordinary files and directories, including empty folders.
  It skips symlinks, reports unsupported names and continues scanning siblings.
  Case-sensitive exclusions match relative paths. Device, inode, size and
  timestamps identify new revisions.
  A newer revision supersedes a queued older one. Running jobs recheck the
  source. Set `versioning=False` for latest-only retention.
- Inspect `status.error` for a discovery or cleanup error and `jobs.list_jobs()`
  for job details. A broken source or a failed release leaves other watched
  files eligible for processing.
  `unwatch(watch)` stops discovery and cleanup. Existing jobs remain scheduled.
- By default both originals and remote copies remain independent. Explicit
  `delete_remote=True` moves only matching linked files to the catalog trash
  after a completed scan and a second absence check. Empty remote directories
  remain. Excluded files and files released by the watch never count as local
  deletion requests. Enabling mirroring does not retroactively delete files
  already recorded as absent. Hosts releasing provider files separately must
  call `backups.record_release(source)` before removal and use
  `lifecycle.release_verified` to guard the removal itself. Explicit `release_local=True` instead removes verified local originals
  on a recovery-enabled cloud store. These options are mutually exclusive.
  Use private, stable source directories. Stop writers before releasing files.
- For manual batches use `lifecycle.evict_many(paths)` or
  `lifecycle.release_sources([(path, original, digest), ...])`. The items share
  a single tree check. Each file gets its own revision and payload checks. A failure stops the batch and leaves earlier releases in effect.

After cold recovery, a watch can update its own previously bound file even
when the source changed before the first scan. An independent replacement
clears ownership. If an older record has no binding, the watch can adopt
identical content when its policy permits. Metadata edits survive subsequent
watch updates. Editors can pass the previous attributes as
`expected_metadata` to `set_metadata` in addition to the digest to avoid
overwriting a concurrent edit. The explorer uses both checks.

### Capacity and recovery

1. Set `quota_bytes` at initialization or change it with `store.admin.set_quota`. The persisted quota covers retained unique originals, including history and trash, plus open reservations. Staging, database overhead, pinned copies, sharing exports, physical versions awaiting collection and caches can consume additional space. `store.admin.stats()` separates logical bytes from retained objects, replicas, exports and queued cleanup.
   A duplicate of an already retained digest needs no second payload reservation.
   The upload still has to match its declared size and SHA-256. A distinct new
   revision needs room until verification even under `latest_only`. New SQLite
   catalogs reclaim freed pages at commit. Existing databases retain their
   page-reuse policy to avoid an unexpected full rewrite on upgrade.
2. Set `cache_bytes` for a disposable local LRU cache. The default is zero. Partial reads and files above 512 MiB or the cache budget bypass this cache. Use `clear_cache()` for local eviction.
3. Run `store.admin.cleanup()` periodically, or wrap the host's run loop in `with store.admin.periodic_cleanup(interval_seconds=300):`. The context starts a worker and stops it on exit. Each pass collects bounded batches. Unreferenced objects have a one-hour grace period, abandoned stages expire after 24 hours and expired shares are collected separately. Failed deletes stay queued. Schedule long transfers and reads within those windows. Configure incomplete multipart cleanup and account for provider-side version retention.
4. Versions and trash are retained indefinitely unless explicitly purged or `retention_days` is set. Age-based pruning requires delete and manage. The SDK does not start background work by itself.
5. For independent encrypted backups, install Restic, initialize a separate repository and configure it through the operator environment. Use an absolute local path or remote URL and keep passwords outside the data root. Schedule snapshots separately from garbage collection.

```python
from mcp_storage.backup import snapshot, list_snapshots, restore_snapshot

snapshot_id = snapshot(store)
print(list_snapshots(store))
recovered = Storage("./recovered", namespace="studio")
restore_snapshot(recovered, snapshot_id)
```

Snapshots contain one verified original per digest plus the namespace's live names,
archive flags, metadata, explicit folders, trash and version history. A short
catalog transaction captures that inventory. A renewable lease delays physical
collection and replacement cleanup in the namespace until staging completes.
Run the same upgraded SDK on all writers sharing the catalog before scheduling
backups. Both SQLite and PostgreSQL create the backup tables on opening the catalog.

Restore from a trusted repository into an empty namespace with the same name,
with its writers stopped. The catalog is published in one transaction. Repeating
an identical recovery is safe. V1 snapshots retain their original file and
archive information. Configure quota, storage placement and credentials on the
recovery host. Protect workspace files outside the catalog and application
databases with their own backup jobs.

#### Scheduled snapshots

`run_backup_if_due` is an operator entry point for a timer. `run_backup_loop`
uses the same policy in a supervised process. Each namespace has a durable
schedule result available through `backup_status(store)`. Monitor
`last_success_at`, `state` and `phase` and alert when a successful run is overdue.

```python
from pathlib import Path

from mcp_storage.backup import BackupOptions
from mcp_storage.backup_jobs import BackupPolicy, run_backup_if_due

policy = BackupPolicy(
    interval_seconds=86400,
    keep_last=7,
    verify_interval_seconds=604800,
    options=BackupOptions(
        work_dir=Path("/backup-scratch/studio"),
        cache_bytes=20 * 1024**3,
        max_stage_bytes=200 * 1024**3,
        restic_timeout_seconds=3600,
    ),
)
status = run_backup_if_due(store, policy)
```

Schedule the process with `READ` and `MANAGE` permissions. Retention and
repository pruning also require `DELETE`. Supply a separate Restic repository
and credentials through the operator environment. Use a distinct namespace
for each backup policy in a shared repository.

- Set `keep_last=1` for one recovery point, a higher count for multiple points,
  or leave it unset to manage retention externally. A failed restore test holds
  retention and is retried against the saved snapshot. With
  `prune_interval_seconds` set, assign repository-wide pruning to one schedule per
  repository. Pruning locks the repository and can be timed separately.
- `verify_interval_seconds` schedules a full restore into a disposable local
  catalog, starting with the first backup. Retention also triggers a restore
  test before removing the last tested snapshot. `verify_recovery(store, snapshot_id)`
  can run the same check on demand. Allow room for the restored originals and
  the test catalog's objects on the working volume.
- Use a private `work_dir` for scratch data. The optional byte-bounded cache
  verifies SHA-256 before reusing an unchanged original and links it into the
  snapshot without another disk copy. Raw local originals on the same filesystem
  can also be linked. New compressed or remote originals still need whole-object
  staging. Restic deduplicates blocks in the repository. The staging limit counts
  the logical bytes of all distinct originals, including history and trash.

## Development

```sh
uv sync --locked --all-extras
mise run check
```

The gate runs Ruff, strict mypy, pytest and the package build. Tests use synthetic data, temporary roots, in-memory MCP sessions and a loopback S3 emulator. Install Restic to run recovery tests. Set `MCS_TEST_POSTGRES` to a **disposable** PostgreSQL database to repeat the contract suite on both engines. CI includes both. No production credentials are needed.

Replay the Look Contents workload against disposable loopback S3 with synthetic
bytes. The test restores 339 files in eight folders, verifies all 38,673,558
bytes and reports concurrency, elapsed time and read latency percentiles.
The example adds 300 ms to each read and 1,500 ms to every twentieth read.

```sh
MCS_DELAY_MS=300 MCS_TAIL_MS=1500 uv run --locked --all-extras pytest -q -s tests/test_workload.py
```

The qualification tests in `tests/test_qualification*.py` cover recovery after
process loss, conflicting updates, watched folders, resource pressure, HTTP
interruptions, and the publication and restoration of verified payloads. CI
runs the bounded cases. Known gaps use strict pytest expected failures.
Remove the marker when the corresponding guarantee is implemented.
The [qualification matrix](tests/QUALIFICATION.md) maps the failures to the
workflows and describes how to reproduce them.

Run the 20 GiB multipart interruption and cold restore test on a disk-backed
temporary directory with at least 49 GiB available for either mode. This test uses a loopback
S3 fixture, traverses more than one page of confirmed upload parts, and checks
the SHA-256 of the full restored file. It runs in clear and encrypted modes,
including a bounded range read after reconstruction. Its large files are removed
when the test exits.

```sh
test_scratch=$(mktemp -d "$PWD/.mcs-qualification.XXXXXX")
MCS_RUN_LARGE=1 uv run --locked --all-extras pytest -q -s \
  tests/test_qualification_large_file.py -k 20-gib --basetemp "$test_scratch"
```

## Optional File Manager

The File Manager uses React Finder for its paginated explorer. It calls the storage tools
registered by the host and uses the same catalog and permissions. The Python package
includes the explorer HTML for MCP Apps and same-origin web pages.

```sh
uv run --locked --extra mcp python examples/file_manager.py --demo
```

Open [the local demo](http://127.0.0.1:8120/storage). The sample files live in a
temporary namespace for that process. The demo binds to loopback. Omit
`--demo` and use `--root` for a persistent local workspace.

Install `mcp-storage[mcp]` from the SDK revision or wheel used by your project.
Register the explorer after the storage tools with the same prefix.

```python
from mcp_storage.file_manager import register_file_manager

register_file_manager(app, browser_path="/storage")
```

Consumers need Python to serve the self-contained bundle. The host
must protect the MCP endpoint for browser requests, for example with same-origin
session authentication. The HTML route serves a static shell and the browser client
uses its own origin to call MCP. Omit `browser_path` to expose only the MCP Apps
entry point. In a compatible MCP Apps host, invoke `storage_open_file_manager`.
Pass `meta=` with the host's OAuth tool metadata when needed. Maintenance deployments
currently forward only the MCP endpoint for ordinary children, so browser access
via that gateway requires web routing and browser authentication.

### Multiple sources

Declare sources and copies when the host already owns the corresponding tools.
Each location keeps its last open folder. Registered tools determine the actions
shown for a source. The host authenticates the requests and enforces path scope
and permissions.

```python
from mcp_storage.file_manager import CatalogSource, FileCopy, FileSource, register_file_manager

register_file_manager(
    app,
    prefix="",
    sources=[
        FileSource("local", "Local", list_tool="list_workspace", download_tool="publish_artifact"),
        CatalogSource("cloud", "Cloud"),
    ],
    copies=[FileCopy("local", "cloud", "copy_to_cloud", "cloud_copy_status")],
)
```

`CatalogSource` uses the ordinary storage tool contracts. `FileSource` maps
existing filesystem tools that return structured MCP content.

| Tool | Arguments | Structured result |
|---|---|---|
| List (required) | `path` relative to the source root (`.` for root), `offset`, `limit` | `entries` with `path`, `name`, `type` (`file`, `directory`, `symlink`), and `size` in bytes, plus `total` and `next_offset` |
| Text preview (`read_tool`) | `path`, `offset=0`, `limit=65536`, `encoding="text"` | `data` as text and `eof` |
| Download (`download_tool`) | `path` and optional public invocation options in `download_args` | `url` as an HTTPS link |
| Copy and status (`FileCopy`) | `path` from the source | `copy` with the destination `path` relative to its catalog, `state` (`queued`, `copying`, `verifying`, `copied`, `failed`), `size`, `received`, and nullable `error`. Status returns `copy: null` for a file with no request. |

The filesystem source offers viewing, text preview and link downloads. The host
implements copy policy, integrity checks and durable job status. Use only a
public path and non-secret options in the registration, since the client receives
the manifest. Configure optional sources such as B2 by registering their tools
when the backend is available.

SDK maintainers update the package asset with `npm ci --prefix ui` and
`npm run --prefix ui package` after changing the explorer. CI compares the
packaged HTML with a fresh build. An explicit `document` still mounts custom HTML.

### Catalog actions

Enable the file, directory, transfer, versioning and sharing groups as appropriate.
The manager offers list and grid views, catalog search, file and directory
management, verified transfers, trash, versions and revocable cloud links when the
underlying tools are available. Uploads adjust part concurrency based on the
browser's resources and observed throughput. Resume with the upload ID and the
original file. To allow direct B2 uploads, register the B2 origin in
`connect_domains` and configure CORS on the bucket for the browser or widget origin.
Use signed links for large cloud downloads. Browser downloads fetch ranges
concurrently and verify their ordered SHA-256. Buffered downloads use a budget
derived from device memory when available. A browser supporting the File System
Access API can stream larger local downloads. Preview support is limited to
bounded image, audio, video and text files.

Right-click a file, folder or the folder background in list or grid view to open
its context menu. Shift+F10 or the Menu key opens the same menu from a focused
item. The menu shows the actions available to the registration and applies
selection actions to all selected items when opened on one of them.

Open **Keyboard shortcuts** with the question mark button in the header or press
`?`. Common shortcuts include `F2` for rename, `Ctrl/⌘+C` / `X` / `V` for the
file manager clipboard, `Delete` for the trash confirmation, `Ctrl/⌘+F` for search,
and `Alt+Shift+N` for a new folder. `Ctrl/⌘+A` selects items on loaded pages.
Text fields keep their editing shortcuts.

To run the browser tests, build the bundle, install Chromium with Playwright and
run `npm --prefix ui test`. Tests use a disposable loopback MCP and also exercise
the MCP Apps bridge in a sandboxed iframe.
