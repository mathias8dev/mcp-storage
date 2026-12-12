"""Additional scoped relations for version 2. User paths never become object keys."""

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
)
parts = table(
    "parts",
    ident(),
    sa.Column("position", sa.Integer, primary_key=True),
    sa.Column("body", sa.LargeBinary, nullable=False),
)
sa.Index("mcs_expiring", transfers.c.space, transfers.c.state, transfers.c.expires)
