# mcp-storage

This repository owns an embedded Python SDK and optional tools for the official MCP Python SDK. Hosts own authentication, deployment, namespace selection and secrets. Keep the SDK usable offline without importing MCP.

- Treat the Python exports, tool schemas, catalog layout, storage keys and backup format as public contracts. Review migrations and exercise old data before changing persistent formats.
- Keep paths logical. Only trusted host code chooses a root, database, bucket or namespace. Share application rules between the SDK and tools. Never log credentials, signed URLs or payloads.
- Verify payloads before publication. Deduplicate original bytes within a namespace. A name change must not transfer data. A cache entry must always be expendable.
- Review status, tests, documentation and history first. Keep consumer templates pinned to a verified revision. Use Conventional Commits and publish only when authorized.
- Run `uv sync --all-extras --locked` and `mise run check`. Use disposable providers for integration tests. Never use live credentials in CI.
