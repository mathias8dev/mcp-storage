"""Encryption policy and versioned authenticated framing for cloud storage."""

import base64
import hashlib
import hmac
import json
import os
import struct
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

import opendal

from .model import IntegrityError, Invalid, StorageError
from .staging import Reader as Reader

if TYPE_CHECKING:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCMSIV

BOOTSTRAP = "_mcs/encryption.json"
PROTECTED_STATE = "_mcs/v1/sealed-state"
FORMAT = 1
TAG = 16
NONCE = 12
FRAME_LENGTH = struct.Struct(">I")
FRAME_OVERHEAD = FRAME_LENGTH.size + TAG
METADATA_CHUNK = 1024**2
METADATA_HEADER = NONCE + 8 + TAG


class KeyUnavailable(StorageError):
    """The host cannot use the key referenced by this namespace or object."""


@dataclass(frozen=True)
class WrappedKey:
    """Key-provider reference (including its version) and protected key bytes."""

    reference: str
    ciphertext: bytes = field(repr=False)

    def json(self) -> dict[str, str]:
        return {
            "reference": self.reference,
            "ciphertext": base64.b64encode(self.ciphertext).decode(),
        }

    @classmethod
    def parse(cls, raw: Any) -> "WrappedKey":
        try:
            if (
                not isinstance(raw, dict)
                or set(raw) != {"reference", "ciphertext"}
                or not isinstance(raw["reference"], str)
                or not 1 <= len(raw["reference"]) <= 512
                or not isinstance(raw["ciphertext"], str)
                or len(raw["ciphertext"]) > 16384
            ):
                raise ValueError
            protected = base64.b64decode(raw["ciphertext"], validate=True)
            if not protected:
                raise ValueError
        except (ValueError, KeyError):
            raise IntegrityError("Invalid encrypted key envelope") from None
        return cls(raw["reference"], protected)


class SeekReader(Reader, Protocol):
    def seek(self, offset: int, whence: int = 0, /) -> int: ...


def read_up_to(source: Reader, size: int) -> bytes:
    # Network readers may return a short, non-empty read before EOF.
    chunk = source.read(size)
    if not chunk or len(chunk) == size:
        return chunk
    data = bytearray(chunk)
    while len(data) < size and (chunk := source.read(size - len(data))):
        data.extend(chunk)
    return bytes(data)


class KeyProvider(Protocol):
    """Wrap with a configured key and unwrap using a stable versioned reference."""

    def wrap(self, key: str, data_key: bytes, context: bytes) -> WrappedKey: ...

    def unwrap(self, wrapped: WrappedKey, context: bytes) -> bytes: ...


def _cipher(key: bytes) -> "AESGCMSIV":
    try:
        from cryptography.exceptions import UnsupportedAlgorithm
        from cryptography.hazmat.primitives.ciphers.aead import AESGCMSIV
    except ImportError:
        raise Invalid("Install mcp-storage[encryption] to use cloud encryption") from None
    try:
        return AESGCMSIV(key)
    except UnsupportedAlgorithm:
        raise Invalid("The installed cryptography backend does not support AES-GCM-SIV") from None


def _seal(cipher: "AESGCMSIV", source: bytes, context: bytes) -> bytes:
    nonce = os.urandom(NONCE)
    return nonce + cipher.encrypt(nonce, source, context)


def _open(cipher: "AESGCMSIV", sealed: bytes, context: bytes) -> bytes:
    from cryptography.exceptions import InvalidTag

    if len(sealed) < NONCE + TAG:
        raise IntegrityError("Truncated encrypted metadata")
    try:
        return cipher.decrypt(sealed[:NONCE], sealed[NONCE:], context)
    except InvalidTag:
        raise IntegrityError("Encrypted metadata authentication failed") from None


class LocalKeyProvider:
    """Use versioned 256-bit wrapping keys supplied by the trusted host."""

    def __init__(self, keys: Mapping[str, bytes]):
        if any(len(key) != 32 for key in keys.values()):
            raise Invalid("Wrapping keys must contain 32 bytes")
        self._keys = dict(keys)

    def _key(self, reference: str) -> bytes:
        try:
            return self._keys[reference]
        except KeyError:
            raise KeyUnavailable("Encryption key version is unavailable") from None

    def wrap(self, key: str, data_key: bytes, context: bytes) -> WrappedKey:
        return WrappedKey(key, _seal(_cipher(self._key(key)), data_key, context))

    def unwrap(self, wrapped: WrappedKey, context: bytes) -> bytes:
        try:
            return _open(_cipher(self._key(wrapped.reference)), wrapped.ciphertext, context)
        except IntegrityError:
            raise KeyUnavailable("Encryption key could not open the envelope") from None


@dataclass(frozen=True)
class EncryptionPolicy:
    key_provider: KeyProvider = field(repr=False)
    wrapping_key: str

    @classmethod
    def from_env(
        cls, prefix: str = "MCP_STORAGE_", *, env: Mapping[str, str] | None = None
    ) -> "EncryptionPolicy | None":
        """Load a versioned keyring supplied by a trusted host or mounted secret."""
        source = os.environ if env is None else env
        raw = source.get(prefix + "KEYRING", "")
        filename = source.get(prefix + "KEYRING_FILE", "")
        if not raw and not filename:
            return None
        if raw and filename:
            raise Invalid("Configure only one keyring source")
        try:
            data = json.loads(Path(filename).read_text() if filename else raw)
            keys = {
                name: base64.b64decode(value, validate=True) for name, value in data["keys"].items()
            }
            if data["active"] not in keys:
                raise ValueError
            return cls(LocalKeyProvider(keys), data["active"])
        except (TypeError, AttributeError, ValueError, KeyError, OSError):
            raise Invalid("Invalid or unavailable storage keyring") from None

    def __post_init__(self) -> None:
        if not isinstance(self.wrapping_key, str) or not 1 <= len(self.wrapping_key) <= 512:
            raise Invalid("Expected a wrapping-key reference")
        _cipher(bytes(32))


def context(*parts: object) -> bytes:
    return json.dumps(["mcp-storage", FORMAT, *parts], separators=(",", ":")).encode()


def new_key(policy: EncryptionPolicy, binding: bytes) -> tuple[WrappedKey, bytes]:
    data = os.urandom(32)
    try:
        result = policy.key_provider.wrap(policy.wrapping_key, data, binding)
    except Exception:
        raise KeyUnavailable("Encryption key provider could not protect a data key") from None
    return WrappedKey.parse(result.json()), data


def open_key(policy: EncryptionPolicy, key: WrappedKey, binding: bytes) -> bytes:
    try:
        data = policy.key_provider.unwrap(key, binding)
    except Exception:
        raise KeyUnavailable("Encryption key provider could not open an envelope") from None
    if not isinstance(data, bytes) or len(data) != 32:
        raise KeyUnavailable("Encryption key provider returned an invalid data key")
    return data


class PayloadCipher:
    """Authenticate each frame of an immutable representation under its own data key."""

    def __init__(self, data_key: bytes, space: str, key: str, codec: str, size: int):
        self._cipher = _cipher(data_key)
        self._binding = context("payload", space, key, codec, size)

    def seal(self, position: int, frame: bytes) -> bytes:
        size = FRAME_LENGTH.pack(len(frame) + TAG)
        # Reproduce an identical frame during a replay of the immutable encoding.
        # The writer checks the prepared frame digest before using this nonce.
        encrypted = self._cipher.encrypt(
            position.to_bytes(NONCE, "big"), frame, self._binding + size
        )
        return size + encrypted

    def open(self, position: int, sealed: bytes) -> bytes:
        from cryptography.exceptions import InvalidTag

        prefix = sealed[: FRAME_LENGTH.size]
        if len(sealed) <= FRAME_OVERHEAD or FRAME_LENGTH.unpack(prefix)[0] != len(sealed) - len(
            prefix
        ):
            raise IntegrityError("Invalid encrypted frame length")
        try:
            return self._cipher.decrypt(
                position.to_bytes(NONCE, "big"), sealed[len(prefix) :], self._binding + prefix
            )
        except InvalidTag:
            raise IntegrityError("Encrypted frame authentication failed") from None


class ArchiveCipher:
    """Encrypt recovery data and address logical names without exposing the paths."""

    def __init__(self, data_key: bytes, space: str):
        from cryptography.hazmat.primitives import hashes
        from cryptography.hazmat.primitives.kdf.hkdf import HKDF

        keys = HKDF(
            algorithm=hashes.SHA256(), length=64, salt=None, info=context("archive keys", space)
        ).derive(data_key)
        self._cipher = _cipher(keys[:32])
        self._names = keys[32:]
        self.space = space

    def name(self, kind: str, path: str) -> str:
        return hmac.digest(
            self._names, context("name", self.space, kind, path), hashlib.sha256
        ).hex()

    def seal(self, address: str, raw: bytes) -> bytes:
        return _seal(self._cipher, raw, context("record", self.space, address))

    def open(self, address: str, sealed: bytes) -> bytes:
        return _open(self._cipher, sealed, context("record", self.space, address))

    @staticmethod
    def stream_size(size: int) -> int:
        return (
            METADATA_HEADER + size + ((size + METADATA_CHUNK - 1) // METADATA_CHUNK) * (NONCE + TAG)
        )

    def seal_stream(self, address: str, source: Reader, size: int) -> Iterator[bytes]:
        binding = context("stream", self.space, address)
        header = _seal(self._cipher, struct.pack(">Q", size), binding)
        yield header
        for position, offset in enumerate(range(0, size, METADATA_CHUNK)):
            length = min(METADATA_CHUNK, size - offset)
            chunk = read_up_to(source, length)
            if len(chunk) != length:
                raise IntegrityError("Incomplete metadata source")
            yield _seal(self._cipher, chunk, binding + header + struct.pack(">Q", position))
        if source.read(1):
            raise IntegrityError("Unexpected trailing metadata")

    def open_stream(self, address: str, source: Reader, stored_size: int) -> Iterator[bytes]:
        binding = context("stream", self.space, address)
        header = read_up_to(source, METADATA_HEADER)
        if len(header) != METADATA_HEADER:
            raise IntegrityError("Truncated encrypted metadata header")
        size = struct.unpack(">Q", _open(self._cipher, header, binding))[0]
        if self.stream_size(size) != stored_size:
            raise IntegrityError("Unexpected encrypted metadata size")
        for position, offset in enumerate(range(0, size, METADATA_CHUNK)):
            length = min(METADATA_CHUNK, size - offset) + NONCE + TAG
            chunk = read_up_to(source, length)
            if len(chunk) != length:
                raise IntegrityError("Truncated encrypted metadata stream")
            yield _open(self._cipher, chunk, binding + header + struct.pack(">Q", position))
        if source.read(1):
            raise IntegrityError("Unexpected encrypted metadata suffix")


def require_unprotected(op: opendal.Operator) -> None:
    if op.exists(BOOTSTRAP) or op.exists(PROTECTED_STATE):
        raise KeyUnavailable("This cloud namespace requires its encryption policy")


def open_archive(
    op: opendal.Operator, space: str, policy: EncryptionPolicy, *, create: bool
) -> ArchiveCipher:
    binding = context("archive envelope", space)
    try:
        meta = op.stat(BOOTSTRAP)
    except opendal.exceptions.NotFound:
        if not create:
            raise IntegrityError("Missing encryption record") from None
        if any(not entry.path.endswith("/") for entry in op.list("/", recursive=True)):
            raise Invalid(
                "Encrypt a new cloud namespace or migrate the existing objects explicitly"
            ) from None
        protected, data = new_key(policy, binding)
        raw = json.dumps(
            {"format": FORMAT, "key": protected.json()}, separators=(",", ":")
        ).encode()
        # The writer holds the namespace lock. Independent catalogs must never
        # initialize or write the same cloud namespace concurrently.
        op.write(BOOTSTRAP, raw)
        if op.read(BOOTSTRAP) != raw:
            raise IntegrityError("Encryption record publication was not confirmed") from None
    else:
        if not 0 < meta.content_length < 20000:
            raise IntegrityError("Invalid encryption record size")
        try:
            info = json.loads(op.read(BOOTSTRAP, size=meta.content_length))
            if (
                not isinstance(info, dict)
                or set(info) != {"format", "key"}
                or type(info["format"]) is not int
                or info["format"] != FORMAT
            ):
                raise ValueError
        except (ValueError, TypeError, KeyError, RecursionError):
            raise IntegrityError("Invalid cloud encryption record") from None
        data = open_key(policy, WrappedKey.parse(info["key"]), binding)
    return ArchiveCipher(data, space)
