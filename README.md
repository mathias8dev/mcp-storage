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

These 52 suffixes are available across eight groups. Registration intersects the selected groups with provider availability and permissions.

| StorageFeature | Tool suffixes | Authority |
| --- | --- | --- |
| FILES | `list_files`, `file_info`, `download_file` | Read |
| FILES | `save_file`, `copy_file`, `rename_file`, `archive_file`, `restore_file`, `delete_file` | Create needs write. Copy and archive changes also need read. Rename additionally needs delete. Permanent deletion needs delete and the digest. |
| FILES | `read_text`, `exists`, `write_text`, `update_file`, `append_file`, `set_metadata`, `batch_operations` | Reading needs read. Creating text needs write. Metadata needs both. Replacing, appending and batches require both plus delete. |
| DIRECTORIES | `create_directory`, `move_directory`, `copy_directory`, `delete_directory`, `tree`, `directory_size` | Create needs write, listing needs read, copy needs both. Move also needs delete. Recursive deletion needs read and delete. |
| TRANSFERS | `prepare_upload`, `upload_part`, `transfer_status`, `complete_upload`, `abort_upload`, `sign_upload_part`, `import_url` | Write. Direct uploads also require share, a bucket and botocore. Imports require an explicit origin allowlist. |
| SHARING | `share_file`, `export_file`, `revoke_share` | Cloud and share. Issuing links also requires read. |
| VERSIONING | `trash_file`, `list_trash`, `restore_trash`, `empty_trash`, `list_versions`, `restore_version` | Delete to trash, read to list, both read and write to recover. Replacing a revision also needs delete. Emptying requires delete and manage. |
| LIFECYCLE | `offload_file`, `hydrate_file`, `evict_file`, `compress_file` | Read and write for cloud placement. Recompression requires read and manage. |
| ADMIN | `stats`, `get_quota`, `analyze_usage`, `find_duplicates`, `verify_integrity`, `cleanup`, `health` | Manage, plus read for statistics, breakdowns and verification. Retention pruning also needs delete. |
| BACKUP | `backup`, `list_backups`, `restore_backup` | Read and manage. Recovery also needs write. Configure Restic in the host first. |

### Files, revisions and directories

- Use relative, case-sensitive paths with slash separators. Ancestors are implicit. Use `store.directories.create` to retain an empty directory. Browse with `list_files` or `store.directories.tree`. Continue with the same filters and `next_cursor`. Search matches literal path substrings. Pages contain at most 500 entries.
- Creating an occupied path fails. Updating or appending content requires the current digest and retains the prior revision. Rename carries history and metadata. Copy gives the new name its own history. `store.versions.restore_version` keeps the displaced revision. Metadata accepts up to 64 string attributes and 16 KiB of serialized JSON.
- `archive_file` changes listing membership. Archived content remains readable. `trash_file` frees the logical name and retains recovery history. `delete_file` removes the name and its entire history permanently. Directory deletion checks the caller's expected file count and trashes the files. A batch can apply up to 100 digest-checked copy, rename, trash, archive or restore changes in one transaction.
- Deduplication uses the SHA-256 of original bytes within a namespace. A second save reuses the existing encoding. `Compression.AUTO` samples 64 KiB before trying Zstandard. `FAST` tries Zstandard level 3, `ARCHIVE` tries XZ level 6 and `NONE` requests raw bytes. The SDK keeps raw bytes if compression would expand them. `store.lifecycle.compress` rewrites the shared representation for every reference while preserving the original digest.

### Transfers and sharing

Pass an open binary file to `store.save` for large application outputs. To download to a host-selected unused path, call `store.download(path, destination)`. Consume `iter_bytes` to completion for whole-object verification. SDK ranges are capped at 8 MiB. New objects use independently hashed 1 MiB frames, including compressed ranges. Reading a range from a v1 object requires full verification until re-encoded.

Inline MCP writes and download chunks allow 256 KiB of decoded data. Send base64 for binary input. On download, continue with `next_offset` and the first response's `file.sha256` as `expected_sha256`.

1. For a larger upload, call `storage_prepare_upload` with `path`, original `size` and lowercase `sha256`. Keep the returned `id` and `part_size`. The reservation lasts 24 hours. The name is checked again on completion.
2. Submit zero-based parts with `storage_upload_part` using `upload_id`, `position` and `data_base64`. Identical repeats are safe. Alternatively prepare with `direct=true` and call `storage_sign_upload_part` for each position. PUT the original part bytes to the returned URL with the exact returned Content-Length. URLs last at most 15 minutes. Keep them private.
3. After a restart, inspect `storage_transfer_status` by position. Complete with `storage_complete_upload` or cancel with `storage_abort_upload`. Completion reads all parts, verifies the original size and digest, stages the canonical object and commits the name with the final state. A failed verification publishes nothing. Abort and expiry release reservations through cancellation or cleanup. Outstanding PUTs can still write temporary data until their signatures expire.
4. Inline parts occupy catalog space until closed. Direct parts use separate temporary bucket objects. Both need local scratch space during finalization. Plan for the raw file and a possible encoded copy. Signing avoids relaying the request body through MCP. Completion still reads the staged data and verifies the final object, which can incur transfer costs.

URL imports are disabled by default. Set `import_hosts=("files.example.org",)` in trusted Python code to permit exact HTTPS hosts. Supply the expected size and SHA-256. The importer pins a public address, verifies TLS and rejects redirects.

`store.lifecycle.share(path, seconds=300)` materializes an independent verified original in the private bucket, including for XZ or Zstandard. Treat its signed URL as a bearer credential. A link lasts 1–3600 seconds. `export_file` also checks an expected digest and returns metadata. Save the `share_id` for immediate revocation via `store.lifecycle.revoke`. Previously downloaded bytes cannot be recalled. Deleting or trashing the file queues associated links for the next cleanup. The Python shortcut `signed_url` returns just the URL.

## Configure storage

Local mode stores the catalog and objects under a persistent private root. Set all five [B2 settings](.env.example) in the host environment to use Backblaze's S3-compatible API. Supply the HTTPS S3 origin without a bucket or path. `S3.from_env()` returns `None` if all fields are empty. Incomplete settings fail at startup. The SDK never loads a dotenv file implicitly.

Use a dedicated bucket or provider-enforced prefix and scoped credentials for each application. Permit reading, writing and removing SDK objects including specific versions. Use opaque SDK keys exclusively. Keep the **catalog persistent even in cloud mode**. Losing it loses the mapping between names and objects.

Set `S3(prefix="...", ...)` or `MCP_STORAGE_B2_PREFIX` to place the namespace under a trusted, provider-scoped prefix. A prefix of `apps/example` and namespace `media` store objects under `apps/example/media/`. The prefix is part of the catalog's backend identity. Changing it requires an explicit migration.

- With S3 configured, new unique objects go to the bucket by default. With `hybrid=True`, they start locally. A local catalog can opt into hybrid storage using the same persistent root and a fixed cloud destination. A provider change never silently moves existing data.
- `store.lifecycle.offload` verifies a remote copy before releasing local content for that digest. `hydrate` pins a verified local original for full and range reads. `evict` verifies the authoritative remote bytes before releasing the replica and its cache entry. Pins are host-local and outside the LRU limit.
- SQLite suits a single persistent host. For independent replicas, use the same PostgreSQL `database_url`, namespace and cloud configuration. The database role must be able to create and migrate the tables. Local or hybrid primary objects require a shared persistent filesystem. Pin and cache cleanup is local to the host performing it.

### Capacity and recovery

1. Set `quota_bytes` at initialization or change it with `store.admin.set_quota`. The persisted quota covers retained unique originals, including history and trash, plus open reservations. Staging, database overhead, pinned copies, sharing exports, physical versions awaiting collection and caches can consume additional space. `store.admin.stats()` separates logical bytes from retained objects, replicas, exports and queued cleanup.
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
underlying tools are available. Uploads can be resumed with the upload ID and the
original file. To allow direct B2 uploads, register the B2 origin in
`connect_domains` and configure CORS on the bucket for the browser or widget origin.
Use signed links for large cloud downloads. Buffered downloads are limited to
32 MiB. A browser supporting the File System Access API can stream larger local
downloads. Preview support is limited to bounded image, audio, video and text files.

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
