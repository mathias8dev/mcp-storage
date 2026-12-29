"""Additional scoped relations for version 2. Payload keys are independent of paths."""

from typing import Any

import sqlalchemy as sa

schema = sa.MetaData()


def table(name: str, *cols: sa.Column[Any]) -> sa.Table:
    return sa.Table(
        "mcs_" + name, schema, sa.Column("space", sa.String(63), primary_key=True), *cols
    )


def ident(name: str = "id") -> sa.Column[str]:
    return sa.Column(name, sa.String(32), primary_key=True)


blocks = table(
    "blocks",
    ident("key"),
    sa.Column("position", sa.BigInteger, primary_key=True),
    sa.Column("offset", sa.BigInteger, nullable=False),
    sa.Column("length", sa.Integer, nullable=False),
    sa.Column("hash", sa.String(64), nullable=False),
)
crypto_objects = table(
    "crypto_objects", ident("key"), sa.Column("envelope", sa.Text, nullable=False)
)
cloud_indexes = table(
    "cloud_indexes",
    ident("key"),
    sa.Column("checksum", sa.String(64), nullable=False),
    sa.Column("published", sa.Boolean, nullable=False),
    sa.Column("lazy", sa.Boolean, nullable=False, server_default=sa.false()),
)
folders = table("folders", sa.Column("path", sa.String(1024), primary_key=True))
backup_leases = table(
    "backup_leases",
    sa.Column("token", sa.String(32), nullable=False),
    sa.Column("expires", sa.BigInteger, nullable=False),
    sa.Column("reading", sa.Boolean, nullable=False),
)
backup_status = table("backup_status", sa.Column("payload", sa.Text, nullable=False))
history = table(
    "history",
    ident(),
    sa.Column("lineage", sa.String(32), nullable=False),
    sa.Column("path", sa.String(1024), nullable=False),
    sa.Column("digest", sa.String(64), nullable=False),
    sa.Column("archived", sa.Boolean, nullable=False),
    sa.Column("meta", sa.Text, nullable=False),
    sa.Column("removed", sa.Boolean, nullable=False),
    sa.Column("created", sa.BigInteger, nullable=False),
)
sa.Index("mcs_versions", history.c.space, history.c.lineage, history.c.removed, history.c.created)
sa.Index("mcs_retained", history.c.space, history.c.digest)
quota_pending = table("quota_pending")
policy = table(
    "policy",
    sa.Column("quota", sa.BigInteger, nullable=True),
    sa.Column("used", sa.BigInteger, nullable=False),
)
shares = table(
    "shares",
    ident(),
    sa.Column("lineage", sa.String(32), nullable=False),
    sa.Column("expires", sa.BigInteger, nullable=False),
    sa.Column("size", sa.BigInteger, nullable=False),
)
transfers = table(
    "transfers",
    ident(),
    sa.Column("path", sa.String(1024), nullable=False),
    sa.Column("size", sa.BigInteger, nullable=False),
    sa.Column("digest", sa.String(64), nullable=False),
    sa.Column("state", sa.String(16), nullable=False),
    sa.Column("expires", sa.BigInteger, nullable=False),
    sa.Column("part_size", sa.Integer, nullable=False),
    sa.Column("direct", sa.Boolean, nullable=False),
    sa.Column("compression", sa.String(16), nullable=False),
    sa.Column("policy", sa.String(16), nullable=False, server_default="create_only"),
    sa.Column("deduplicated", sa.Boolean, nullable=False, server_default=sa.false()),
    sa.Column("expected_sha256", sa.String(64)),
    sa.Column("generation", sa.String(32)),
)
# Admission may reuse an existing object. Publication still checks actual usage.
reservation_bytes = sa.case(
    (transfers.c.deduplicated, 0),
    (transfers.c.expected_sha256 == transfers.c.digest, 0),
    else_=transfers.c.size,
)
parts = table(
    "parts",
    ident(),
    sa.Column("position", sa.Integer, primary_key=True),
    sa.Column("body", sa.LargeBinary, nullable=False),
)
sa.Index("mcs_expiring", transfers.c.space, transfers.c.state, transfers.c.expires)


# Content fingerprints also serve as the durable publication queue. A deleted
# name remains dirty until its removal has reached the provider.
recovery_state = table(
    "recovery_state",
    sa.Column("checksum", sa.String(64)),
    sa.Column("ownership_checksum", sa.String(64)),
)
references = table(
    "references",
    sa.Column("kind", sa.String(8), primary_key=True),
    sa.Column("name", sa.String(1024), primary_key=True),
    sa.Column("fingerprint", sa.String(64)),
    sa.Column("dirty", sa.Boolean, nullable=False),
)
sa.Index("mcs_pending_refs", references.c.space, references.c.dirty)

# Commit acknowledgements bridge the SQL commit and the host queue checkpoint.
job_commits = table("job_commits", ident(), sa.Column("revision", sa.String(64), nullable=False))

multipart = table(
    "multipart",
    sa.Column("identity", sa.String(64), primary_key=True),
    sa.Column("key", sa.String(32), unique=True, nullable=False),
    sa.Column("upload_id", sa.Text),
    sa.Column("unit", sa.BigInteger, nullable=False),
    sa.Column("owner", sa.String(32), nullable=False),
    sa.Column("expires", sa.BigInteger, nullable=False),
)
