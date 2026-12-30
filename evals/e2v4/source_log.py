"""The hash chain of an ``e2-stream-v1`` source log: how a line is written, and the check before one is read.

e2-v1 has the same check (``evals/e2/chain.py``). That module also writes the live scoreboard's ledger, and only e2-v1
may import it (``tests/test_e2_manifest_guard.py``). So this version carries its own few lines, pinned by its own
manifest, and its tests hold the two to the same answers. Nothing here writes a file.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any


class ChainError(RuntimeError):
    """A source log is absent, broken, or not the log it should be."""


def canonical(record: Any) -> bytes:
    return json.dumps(record, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def digest(obj: Any) -> str:
    """sha256 of an object's canonical JSON."""
    return sha256_hex(canonical(obj))


def verify(path: Path, *, prereg_sha256: str) -> list[tuple[bytes, dict]]:
    """The log's ``(line, record)`` pairs. Each record's ``prev_sha256`` must be the sha256 of the previous line's exact
    bytes (``None`` for the first), and the first must carry ``prereg_sha256``. Raises :class:`ChainError`."""
    name, out, previous = Path(path).name, [], None
    data = Path(path).read_bytes()
    if data and not data.endswith(b"\n"):
        raise ChainError(f"{name}: its last line is not finished")
    for i, raw in enumerate(data.split(b"\n")):
        line = raw.rstrip(b"\r")
        if not line:
            continue
        try:
            record = json.loads(line)
            same = isinstance(record, dict) and canonical(record) == line
        except ValueError as exc:
            raise ChainError(f"{name} line {i}: not JSON ({exc})") from None
        if not same:
            raise ChainError(f"{name} line {i}: not a canonical JSON object")
        if record.get("prev_sha256") != previous:
            raise ChainError(f"{name} line {i}: prev_sha256 does not match the previous line")
        if not out and record.get("prereg_sha256") != prereg_sha256:
            raise ChainError(f"{name}: first record does not carry the pinned prereg_sha256")
        previous = sha256_hex(line)
        out.append((line, record))
    return out


def extend(pairs: list[tuple[bytes, dict]], records: Iterable[Mapping[str, Any]]) -> bytes:
    """The bytes that append ``records`` to a verified log."""
    previous, data = sha256_hex(pairs[-1][0]) if pairs else None, b""
    for r in records:
        line = canonical({**r, "prev_sha256": previous})
        data, previous = data + line + b"\n", sha256_hex(line)
    return data
