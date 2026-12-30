"""Notes about stored gateway decisions that must not be read at face value.

``gateway_decision_records`` is insert-only. When a stored value turns out to be
wrong the row stays, and a note in ``gateway_decision_notes`` (migration
``gateway_decision_notes_20261230``) says which part of it not to use. A note
says nothing about the rest of the row.

There is one note so far, :data:`UNMEASURED_PATTERN`. Until GRID #1940 the
past-patterns check read prices from a table nothing creates, so every window
came back empty, and it stored that as "100% flat".

Which rows get the note is decided from what each row holds
(:func:`classify_pattern`), not from its date or id.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Connection

TABLE: str = "gateway_decision_notes"

UNMEASURED_PATTERN: str = "pattern_result_not_measured"
UNMEASURED_PATTERN_PATH: str = "pattern.report.base_rates"
UNMEASURED_PATTERN_DETAIL: str = (
    "The past-patterns base rates were not measured: the check read prices from a table that "
    "does not exist and stored every window as flat. Repaired by GRID #1940."
)

UNMEASURED: str = "unmeasured"
OTHER: str = "other"
UNCLASSIFIED: str = "unclassified"

# The report the faulty check stored: these horizons, no more and no fewer.
_HORIZONS: frozenset[str] = frozenset({"1", "7", "30", "90"})
_ZERO_STATS: tuple[str, ...] = (
    "win_pct", "loss_pct", "median_return_pct", "p05_return_pct",
    "p95_return_pct", "mean_return_pct", "std_return_pct",
)
# How gateway_decision_record writes NaN, which is what the check used for "no price".
_MISSING_RETURN: dict[str, str] = {"nonfinite": "nan"}


class NoteConflict(RuntimeError):
    """A decision already has a different note under the same code."""


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _equals(value: Any, number: float) -> bool:
    return _is_number(value) and value == number


def classify_pattern(pattern: Any) -> str:
    """``unmeasured``, ``other`` or ``unclassified`` for a stored ``pattern`` value.

    ``unmeasured``: the whole report the faulty check stored. Every analog's
    return is missing (:data:`_MISSING_RETURN`) at all four horizons, and every
    horizon still counts all the analogs as flat, with every return statistic
    zero, at confidence 0.0.

    ``unclassified``: not a complete report of that shape, so it can't be
    judged; it is counted and never noted. Never raises.
    """
    report = pattern.get("report") if isinstance(pattern, Mapping) else None
    if not isinstance(report, Mapping):
        return UNCLASSIFIED
    analogs, rates, count = report.get("top_k_analogs"), report.get("base_rates"), report.get("analog_count")
    if (
        not isinstance(analogs, list) or not analogs
        or not isinstance(rates, Mapping) or set(rates) != _HORIZONS
        or not _equals(count, len(analogs))
        or not _is_number(pattern.get("confidence"))
        or not _is_number(report.get("confidence_signal"))
    ):
        return UNCLASSIFIED
    returns: list[Any] = []
    for analog in analogs:
        by_horizon = analog.get("forward_returns") if isinstance(analog, Mapping) else None
        if not isinstance(by_horizon, Mapping) or set(by_horizon) != _HORIZONS:
            return UNCLASSIFIED
        returns.extend(by_horizon.values())
    if not all(_is_number(value) or value == _MISSING_RETURN for value in returns):
        return UNCLASSIFIED
    for rate in rates.values():
        if not isinstance(rate, Mapping) or not _equals(rate.get("n_analogs"), len(analogs)):
            return UNCLASSIFIED
        if not all(_is_number(rate.get(key)) for key in ("flat_pct", *_ZERO_STATS)):
            return UNCLASSIFIED

    made_up = (
        all(value == _MISSING_RETURN for value in returns)
        and all(
            rate["flat_pct"] == 1.0 and all(rate[key] == 0.0 for key in _ZERO_STATS)
            for rate in rates.values()
        )
        and pattern["confidence"] == 0.0
        and report["confidence_signal"] == 0.0
    )
    return UNMEASURED if made_up else OTHER


@dataclass(frozen=True)
class PatternScan:
    """The stored decisions by :func:`classify_pattern`."""

    unmeasured: tuple[tuple[int, str], ...]  # (id, record_sha256), by id
    other: int
    unclassified: int

    @property
    def digest(self) -> str:
        """SHA-256 over the ids and hashes of the decisions to note."""
        lines = "".join(f"{record_id}:{sha}\n" for record_id, sha in self.unmeasured)
        return hashlib.sha256(lines.encode()).hexdigest()


def scan_patterns(conn: Connection) -> PatternScan:
    """Classify every stored decision. Reads only its id, hash and pattern part."""
    rows = conn.execute(text(
        "SELECT id, record_sha256, record->'pattern' AS pattern FROM gateway_decision_records ORDER BY id"
    ))
    unmeasured: list[tuple[int, str]] = []
    counts = {OTHER: 0, UNCLASSIFIED: 0}
    for row in rows:
        kind = classify_pattern(row.pattern)
        if kind == UNMEASURED:
            unmeasured.append((int(row.id), row.record_sha256))
        else:
            counts[kind] += 1
    return PatternScan(tuple(unmeasured), counts[OTHER], counts[UNCLASSIFIED])


def add_note(
    conn: Connection, record_id: int, sha: str, *, code: str, path: str, detail: str,
) -> bool:
    """Note one decision. True when added, False when it already has this very note.

    The database refuses an id and hash that are not one stored decision.
    Raises :class:`NoteConflict` when the decision has another note under
    ``code``.
    """
    note = {"id": record_id, "sha": sha, "code": code, "path": path, "detail": detail}
    if conn.execute(text(
        "INSERT INTO gateway_decision_notes "
        "(decision_record_id, record_sha256, note_code, affected_path, detail) "
        "VALUES (:id, :sha, :code, :path, :detail) "
        "ON CONFLICT (decision_record_id, note_code) DO NOTHING"
    ), note).rowcount:
        return True
    stored = conn.execute(text(
        "SELECT record_sha256, affected_path, detail FROM gateway_decision_notes "
        "WHERE decision_record_id = :id AND note_code = :code"
    ), {"id": record_id, "code": code}).one()
    if tuple(stored) != (sha, path, detail):
        raise NoteConflict(f"decision {record_id} already has a different {code} note")
    return False


def load_notes(conn: Connection, record_id: int, record_sha256: str) -> list[dict[str, Any]]:
    """The notes on one decision, oldest first.

    ``record_sha256`` is the hash of the decision the caller holds; a note
    written about another hash raises ``ValueError``.
    """
    rows = conn.execute(text(
        "SELECT record_sha256, note_code, affected_path, detail, noted_at FROM gateway_decision_notes "
        "WHERE decision_record_id = :id ORDER BY id"
    ), {"id": record_id})
    out = [dict(row._mapping) for row in rows]
    if any(note["record_sha256"] != record_sha256 for note in out):
        raise ValueError(f"a note on decision {record_id} is about another record hash")
    return out
