"""Stable value types. Logical names never become host paths or payload keys."""

import json
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from urllib.parse import urlsplit


class StorageError(Exception):
    """Expected domain failure with a public, credential-free message."""


class Missing(StorageError):
    pass


class Conflict(StorageError):
    pass


class IntegrityError(StorageError):
    pass


class Forbidden(StorageError):
    pass


class Invalid(StorageError):
    pass


class QuotaExceeded(StorageError):
    pass


class StorageFeature(StrEnum):
    FILES = "files"
    DIRECTORIES = "directories"
    TRANSFERS = "transfers"
    SHARING = "sharing"
    LIFECYCLE = "lifecycle"
    VERSIONING = "versioning"
    BACKUP = "backup"
    ADMIN = "admin"


class Permission(StrEnum):
    READ = "read"
    WRITE = "write"
    DELETE = "delete"
    SHARE = "share"
    MANAGE = "manage"


class UploadPolicy(StrEnum):
    CREATE_ONLY = "create_only"
    SKIP_UNCHANGED = "skip_unchanged"
    VERSIONED = "versioned"
    LATEST_ONLY = "latest_only"


class Compression(StrEnum):
    NONE = "none"
    FAST = "fast"
    ARCHIVE = "archive"
    AUTO = "auto"


class Codec(StrEnum):
    RAW = "raw"
    ZSTD = "zstd"
    XZ = "xz"


@dataclass(frozen=True)
class FileInfo:
    path: str
    sha256: str
    size: int
    stored_size: int
    codec: Codec
    archived: bool
    metadata: dict[str, str] = field(default_factory=dict)
    remote: bool = False


@dataclass(frozen=True)
class Page:
    files: list[FileInfo]
    directories: list[str]
    next_cursor: str | None


@dataclass(frozen=True)
class S3:
    bucket: str
    region: str
    endpoint: str
    key_id: str = field(repr=False)
    application_key: str = field(repr=False)
    prefix: str = ""

    def __post_init__(self) -> None:
        if not all(
            s.strip() for s in (self.bucket, self.region, self.key_id, self.application_key)
        ):
            raise Invalid("Incomplete S3 credentials")
        u = urlsplit(self.endpoint)
        local = u.scheme == "http" and u.hostname in {"127.0.0.1", "localhost", "::1"}
        if (
            not u.hostname
            or (u.scheme != "https" and not local)
            or u.username is not None
            or u.query
            or u.fragment
            or u.path not in ("", "/")
        ):
            raise Invalid("Expected an HTTPS S3 origin or a loopback test endpoint")
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]{1,61}[a-zA-Z0-9]", self.bucket):
            raise Invalid("Invalid S3 bucket")
        if self.prefix and (
            len(self.prefix) > 512
            or any(
                not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*", part)
                for part in self.prefix.split("/")
            )
        ):
            raise Invalid("Invalid S3 prefix")

    @classmethod
    def from_env(
        cls, prefix: str = "MCP_STORAGE_B2_", *, env: Mapping[str, str] | None = None
    ) -> "S3 | None":
        source = os.environ if env is None else env
        keys = ("BUCKET_NAME", "REGION", "ENDPOINT", "KEY_ID", "APPLICATION_KEY")
        bucket, region, endpoint, key_id, application_key = (
            source.get(prefix + k, "") for k in keys
        )
        root = source.get(prefix + "PREFIX", "")
        if not any((bucket, region, endpoint, key_id, application_key, root)):
            return None
        return cls(bucket, region, endpoint, key_id, application_key, prefix=root)

    def _object_root(self, namespace: str) -> str:
        return f"{self.prefix}/{namespace}" if self.prefix else namespace


def metadata_json(values: dict[str, str]) -> str:
    if len(values) > 64 or any(
        not isinstance(k, str) or not k or not isinstance(v, str) for k, v in values.items()
    ):
        raise Invalid("Expected up to 64 string attributes")
    encoded = json.dumps(values, sort_keys=True)
    if len(encoded) > 16384:
        raise Invalid("Metadata exceeds 16 KiB")
    return encoded


def validate_quota(limit: int | None) -> None:
    if limit is not None and (type(limit) is not int or not 0 <= limit < 2**63):
        raise Invalid("Invalid byte limit")


def page_size(limit: int) -> int:
    if not 1 <= limit <= 500:
        raise Invalid("Page size must be 1–500")
    return limit


def namespace_name(value: str) -> str:
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,62}", value):
        raise Invalid("Use 1–63 lowercase letters, digits, underscores or hyphens")
    return value


def logical(path: str, *, root: bool = False) -> str:
    if root and path == "":
        return path
    if (
        len(path.encode()) > 1024
        or path.count("/") >= 64
        or re.search(r"[\x00-\x1f\x7f\\]", path)
        or any(p in {"", ".", ".."} for p in path.split("/"))
    ):
        raise Invalid("Invalid logical path")
    return path
