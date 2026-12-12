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

## Attach tools to an existing MCP

Install with the `[mcp]` extra for the official Python SDK 1.x. Add `postgres` to the extras if needed.

```sh
python -m pip install "mcp-storage[mcp] @ https://github.com/mathias8dev/mcp-storage/archive/refs/heads/main.zip"
```

```python
from mcp.server.fastmcp import FastMCP
from mcp_storage import Permission, S3, Storage
from mcp_storage.tools import register_storage_tools

app = FastMCP("Studio")
store = Storage(
    "./storage",
    namespace="studio",
    s3=S3.from_env(),
    cache_bytes=256 * 1024**2,
    permissions={Permission.READ, Permission.WRITE},
)
register_storage_tools(app, store, prefix="assets_")
```

The host starts its usual transport. It authenticates callers and selects the namespace and permissions. Every caller of this registration shares the same authority. Use a separate secured registration per trust boundary. Pass `meta=` to attach existing host security metadata. Use a unique prefix to avoid tool collisions.

| Tool | Required permissions | Behavior |
| --- | --- | --- |
| `list_files` | read | Browse immediate children, or search paths recursively. Pages contain at most 500 entries. |
| `file_info` | read | Return digest, original and stored sizes, codec and archive flag. |
| `download_file` | read | Return base64 bytes. Pass `next_offset` and `expected_sha256` for the next chunk. |
| `save_file` | write | Create from base64. The decoded limit is 256 KiB. |
| `copy_file` | read, write | Add an independent name for the same object. |
| `rename_file` | read, write, delete | Move across logical directories. |
| `archive_file`, `restore_file` | read, write | Change listing membership. Archived files remain readable by name. |
| `delete_file` | delete | Require the current digest and remove one name. |
| `share_file` | read, share | Sign a direct URL for an uncompressed cloud object. |

The SDK defaults to all permissions. Give MCP hosts the narrowest set they need. The tools never accept a host filesystem destination, credentials, a bucket or a namespace. Administrative tasks stay in the SDK.

## Store production files

- Pass an open binary file to `save` for large outputs. Calls are synchronous. MCP tools run the SDK in worker threads.
- Use `iter_bytes(path)` for a stream. Verify the whole-file hash by consuming it to completion. Use `download(path, Path(...))` to publish a verified file at a previously unused local path.
- `read(path, offset=0, length=...)` returns at most 8 MiB. `read_chunk` also returns metadata and accepts an expected digest. Partial reads cannot verify a whole-file digest. Compressed ranges decode from the beginning.
- Paths are relative, case-sensitive, slash-separated names. Directories are implicit. Use `next_cursor` with the same listing filters. Recursive search matches literal substrings.
- The first stored representation of a SHA-256 digest wins within each namespace. `Compression.AUTO` samples 64 KiB and attempts Zstandard when worthwhile. `FAST` tries Zstandard level 3 and `ARCHIVE` tries XZ level 6. Both keep raw bytes if compression would expand them. `NONE` requests raw bytes.
- For direct media delivery, use `Compression.NONE` from the first save. Only raw cloud objects support `signed_url(path, seconds=300)`. A link grants access to the underlying bytes for up to one hour, even if a name changes. Treat it as a bearer credential. A signed transfer bypasses SDK verification.
- Archiving a name is a catalog change. Choosing an archive codec at ingestion and taking a backup are separate operations.

## Configure storage

Local mode stores the catalog and objects under a private persistent root. Set all five [B2 settings](.env.example) in the host environment to use Backblaze's S3-compatible API. Supply the HTTPS S3 origin without a bucket or path. The default `S3.from_env()` returns `None` if all fields are empty. Partial settings fail at startup. Pass a custom prefix for existing environment names. The SDK never loads a dotenv file implicitly.

Use a dedicated bucket or provider-enforced prefix and scoped credentials for each application. A logical namespace alone cannot restrict someone with direct bucket access. Objects live under the namespace with opaque random keys. Keep the **catalog persistent even in cloud mode**. Losing it loses the mapping between names and objects. Switching providers does not migrate existing data.

SQLite is the default for a single persistent host. For replicas install `[postgres]`, supply `database_url` with a PostgreSQL connection URL, and share the same namespace and cloud configuration. The role needs permission to create the catalog tables. Use an isolated database per trust boundary. Each replica can have its own staging and cache directory. Version 1 creates its tables on first open.

### Capacity and recovery

1. Allow space for the raw upload plus a temporary encoded copy. Each new object is read back and verified before publication. Duplicate names are rejected and conflicting writers cannot overwrite each other silently.
2. Optional `cache_bytes` bounds verified original payloads in a disposable local LRU cache. The default is zero. Partial reads and files above 512 MiB or quota bypass the cache. SQLite overhead and temporary files are additional. Use `clear_cache()` for local eviction.
3. Run `collect(limit=100)` periodically from a trusted host job with the manage permission. It reclaims unreferenced objects after one hour and abandoned uploads after 24 hours. Failed deletes remain queued. Keep uploads below that deadline and schedule collection away from very long reads. Configure version retention and incomplete multipart cleanup at the provider.
4. Keep a separate, encrypted Restic repository. Install the Restic CLI, initialize a repository and supply its settings through the operator environment. Use an absolute local repository path or remote URL and keep passwords outside the data root. No scheduler or repository is created automatically.

```python
from mcp_storage.backup import snapshot, restore_snapshot

snapshot_id = snapshot(store)
# Use an offline destination with the same namespace and a new catalog.
recovered = Storage("./recovered", namespace="studio")
restore_snapshot(recovered, snapshot_id)
```

Snapshots stage one verified original per digest plus a manifest under the root. Budget scratch space accordingly. Restore only from a trusted repository into an empty or partially restored destination with writers stopped. Recovery validates payloads, rejects conflicting names and can be retried after interruption. It commits per file, leaves unrelated names alone and preserves archive membership. Use Restic for retention and repository integrity checks.

## Development

```sh
uv sync --locked --all-extras
mise run check
```

The gate runs Ruff, strict mypy, pytest and the package build. Tests use synthetic data, temporary roots, in-memory MCP sessions and a loopback S3 emulator. Install Restic to run recovery tests. Set `MCS_TEST_POSTGRES` to a **disposable** PostgreSQL database to repeat the contract suite on both engines. CI includes both. No production credentials are needed.
