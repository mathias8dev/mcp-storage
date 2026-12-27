"""Job-local, disposable encoding and block index retained across upload attempts."""

import hashlib
import json
import os
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import IO

from .adaptive import control
from .model import Codec, Compression
from .payload import Block, encode
from .staging import identity, write

type Encoding = tuple[IO[bytes], Codec, int, list[Block]]


def _cached(work: Path, digest: str) -> tuple[Codec, int, list[Block]] | None:
    try:
        checksum, raw = (work / "index").read_bytes().split(b"\n", 1)
        if hashlib.sha256(raw).hexdigest().encode() != checksum:
            return None
        saved, codec, size, stamp, index = json.loads(raw)
        if saved != digest:
            return None
        if stamp is not None and list(identity((work / "payload").stat())) != stamp:
            return None
        return Codec(codec), size, [Block(*row) for row in index]
    except (FileNotFoundError, TypeError, ValueError):
        return None


@contextmanager
def working_copy(
    raw: IO[bytes], size: int, policy: Compression, root: Path, work: Path, digest: str
) -> Iterator[Encoding]:
    work.mkdir(parents=True, exist_ok=True, mode=0o700)
    payload = work / "payload"
    cached = _cached(work, digest)
    if cached:
        codec, length, index = cached
        if codec == Codec.RAW:
            raw.seek(0)
            yield raw, codec, length, index
        else:
            with payload.open("rb") as src:
                yield src, codec, length, index
        return
    (work / "index").unlink(missing_ok=True)
    payload.unlink(missing_ok=True)
    with tempfile.TemporaryDirectory(dir=work) as directory:
        tmp = Path(directory)
        with encode(raw, size, policy, root, output=tmp / "data") as result:
            data, codec, length, index = result
            stamp = None
            if codec != Codec.RAW:
                data.flush()
                os.fsync(data.fileno())

            control.get().check()
        if codec != Codec.RAW:
            (tmp / "data").replace(payload)
            stamp = identity(payload.stat())
        encoded = json.dumps(
            [digest, codec, length, stamp, [(b.offset, b.length, b.digest) for b in index]]
        ).encode()
        with (tmp / "index").open("xb") as out:
            write(out, hashlib.sha256(encoded).hexdigest().encode() + b"\n" + encoded, root)
            out.flush()
            os.fsync(out.fileno())
        (tmp / "index").replace(work / "index")
    if codec == Codec.RAW:
        raw.seek(0)
        yield raw, codec, length, index
    else:
        with payload.open("rb") as src:
            yield src, codec, length, index
