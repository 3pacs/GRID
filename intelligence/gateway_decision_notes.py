"""Notes about stored gateway decisions that must not be read at face value.

``gateway_decision_records`` is insert-only. When a stored value turns out to be
wrong the row stays, and a note in ``gateway_decision_notes`` (migration
``gateway_decision_notes_20261230``) says which part of it not to use.

There is one note so far, :data:`UNMEASURED_PATTERN`. Until GRID #1940 the
past-patterns check read prices from a table nothing creates, so every window
came back empty, and it stored that as "100% flat". No verdict used the value:
``confidence_signal`` was 0.0, which the gateway treats as no estimate.

Which rows get the note is decided from what each row holds
(:func:`has_unmeasured_pattern`), not from its date or id.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Connection

TABLE: str = "gateway_decision_notes"

UNMEASURED_PATTERN: str = "pattern_result_not_measured"
UNMEASURED_PATTERN_PATH: str = "pattern.report"
UNMEASURED_PATTERN_DETAIL: str = (
    "The past-patterns result was not measured: the check read prices from a table that does "
    "not exist and stored every window as flat. No verdict used it. Repaired by GRID #1940."
)

_ZERO_STATS: tuple[str, ...] = (
    "win_pct", "loss_pct", "median_return_pct", "p05_return_pct",
    "p95_return_pct", "mean_return_pct", "std_return_pct",
)
# How gateway_decision_record writes NaN, which is what the check used for "no price".
_MISSING_RETURN: dict[str, str] = {"nonfinite": "nan"}


def has_unmeasured_pattern(record: Mapping[str, Any]) -> bool:
    """Whether a stored record calls windows flat that were never read.

    True only when every analog's forward return is missing (stored as
    :data:`_MISSING_RETURN`) while every horizon still claims analogs, all
    flat, with every return statistic zero, and the stored confidence is 0.0.
    A record with a single return that was read is not matched, and neither is
    one whose pattern check carried a confidence into the verdict.
    """
    pattern = record.get("pattern")
    report = pattern.get("report") if isinstance(pattern, Mapping) else None
    if not isinstance(report, Mapping) or pattern.get("confidence") != 0.0:
        return False
    rates, analogs = report.get("base_rates"), report.get("top_k_analogs")
    if not isinstance(rates, Mapping) or not rates or not analogs:
        return False
    returns = [value for analog in analogs for value in (analog.get("forward_returns") or {}).values()]
    return (
        bool(returns)
        and all(value == _MISSING_RETURN for value in returns)
        and all(_claims_all_flat(rate) for rate in rates.values())
    )


def _claims_all_flat(rate: Mapping[str, Any]) -> bool:
    return (
        (rate.get("n_analogs") or 0) > 0
        and rate.get("flat_pct") == 1.0
        and all(rate.get(key) == 0.0 for key in _ZERO_STATS)
    )


def find_unmeasured_patterns(conn: Connection) -> tuple[list[tuple[int, str]], int]:
    """``(id, record_sha256)`` of every matching decision, and how many were read."""
    rows = conn.execute(text(
        "SELECT id, record_sha256, record FROM gateway_decision_records ORDER BY id"
    ))
    matched: list[tuple[int, str]] = []
    read = 0
    for row in rows:
        read += 1
        if has_unmeasured_pattern(row.record):
            matched.append((int(row.id), row.record_sha256))
    return matched, read


def add_notes(
    conn: Connection, decisions: list[tuple[int, str]], *, code: str, path: str, detail: str,
) -> int:
    """Insert one note per decision; a decision that has it is skipped.

    Returns how many were added. The decision's hash is copied so a note can be
    checked against the row it was written about.
    """
    added = 0
    for record_id, sha in decisions:
        added += conn.execute(text(
            "INSERT INTO gateway_decision_notes "
            "(decision_record_id, record_sha256, note_code, affected_path, detail) "
            "VALUES (:id, :sha, :code, :path, :detail) "
            "ON CONFLICT (decision_record_id, note_code) DO NOTHING"
        ), {"id": record_id, "sha": sha, "code": code, "path": path, "detail": detail}).rowcount
    return added


def load_notes(conn: Connection, record_id: int) -> list[dict[str, Any]]:
    """The notes on one decision, oldest first."""
    rows = conn.execute(text(
        "SELECT note_code, affected_path, detail, noted_at FROM gateway_decision_notes "
        "WHERE decision_record_id = :id ORDER BY id"
    ), {"id": record_id})
    return [dict(row._mapping) for row in rows]
