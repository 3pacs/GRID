"""Admin-only confidence cells: what the raw confidence has earned over every forecast.

Owner decision, 2026-12-29: the Oracle's private-use forecasts may teach a
second confidence table that only admin surfaces read. The public one
(``intelligence.raw_confidence``, ``raw1:`` rows) reads the public cohort, so
while the Oracle runs on private-use data it learns nothing new.

What this module does
---------------------
``build_admin_cells`` judges the same fairly graded forecasts by the same rule
(``raw_confidence.fairly_graded_calls`` and ``judge_cells``), with the
private-use forecasts included, and stores every cell in
``confidence_admin_cells``. ``read_admin_cells`` builds the payload of the one
admin-only route, ``GET /api/v1/oracle/admin-confidence``.

What it never does
------------------
It is a measurement. Nothing here writes ``confidence_reliability_curves``, a
forecast's stored ``confidence`` or its ``flow_context``, and no forecast path,
guard, ticket or scorecard reads these tables. There is no per-forecast lookup
in this module on purpose.

Why a separate table and not prefixed rows in ``confidence_reliability_curves``
-------------------------------------------------------------------------------
* The rows are built from private-use forecasts, so they are private. In a
  table of their own, the table name is the boundary:
  ``tests/test_admin_confidence.py`` fails when any other module names it. In
  the shared table every present and future reader would have to filter them.
* The operational rebuild truncates the shared table every night. Admin rows
  there would vanish until the admin build ran, and stay gone when it failed.
* A small cell has to be stored as "not measured" with its coverage. The shared
  table has no column for that; it holds a rate in every row.

A cell below the minimum coverage (``raw_confidence.MIN_CALLS``,
``MIN_CREATED_DAYS``, ``MIN_EXPIRY_MONTHS``) is stored with no hits, excess or
p, and a table constraint refuses a row that has them without that coverage.
The payload marks it unavailable with the reason
(``docs/reference/AVAILABILITY_CONTRACT.md``), and checks the coverage again
itself, so a row that got in some other way is still not shown as a number.

One build at a time: a build holds ``BUILD_LOCK`` until it commits. One
snapshot per read: the payload's build, count and cells come from a single
``REPEATABLE READ`` transaction, so they always describe the same build.
"""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

from intelligence.confidence_calibration import _bucket_for
from intelligence.raw_confidence import (
    MIN_CALLS,
    MIN_CREATED_DAYS,
    MIN_EXPIRY_MONTHS,
    MIN_OTHER_TICKERS,
    PROOF_ALPHA,
    Cell,
    fairly_graded_calls,
    judge_cells,
)
from store.availability import freshness

COHORT = "all_forecasts_private_use_included"
SOURCE = "confidence_admin_cells"
STALE_AFTER_DAYS = 2  # the build runs nightly
BUILD_LOCK = "confidence_admin_cells.build"

# Held to the end of the build's transaction (the house writer-lock form).
_BUILD_LOCK_SQL = "SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"
# First statement of a read: every later statement sees the same committed build.
_ONE_SNAPSHOT_SQL = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"

_INSERT_CELL = """
INSERT INTO confidence_admin_cells
    (model_name, bucket_lower, bucket_upper, calls, private_use_calls,
     created_days, expiry_months, measured, hits, excess, p, status, built_at)
VALUES (:m, :lo, :hi, :calls, :private, :days, :months, :measured, :hits, :excess, :p, :status, :built_at)
"""

_INSERT_BUILD = """
INSERT INTO confidence_admin_builds
    (built_at, window_days, calls, calls_with_raw, private_use_calls,
     cells, measured_cells, proven_cells)
VALUES (:built_at, :days, :calls, :with_raw, :private, :cells, :measured, :proven)
"""

_LATEST_BUILD = """
SELECT built_at, window_days, calls, calls_with_raw, private_use_calls,
       cells, measured_cells, proven_cells
  FROM confidence_admin_builds
 ORDER BY built_at DESC
 LIMIT 1
"""

_MODEL_FILTER = " WHERE (CAST(:model AS TEXT) IS NULL OR model_name = CAST(:model AS TEXT))"

_COUNT_CELLS = "SELECT COUNT(*) FROM confidence_admin_cells" + _MODEL_FILTER

_READ_CELLS = (
    """
SELECT model_name, bucket_lower, bucket_upper, calls, private_use_calls,
       created_days, expiry_months, measured, hits, excess, p, status
  FROM confidence_admin_cells"""
    + _MODEL_FILTER
    + """
 ORDER BY model_name, bucket_lower
 LIMIT :limit OFFSET :offset
"""
)


def _cell_row(cell: Cell, built_at: datetime) -> dict[str, Any]:
    """One stored row. A cell below the minimum coverage keeps its coverage and no number."""
    measured = cell.p is not None
    return {
        "m": cell.model_name, "lo": cell.bucket_lower, "hi": _bucket_for(cell.bucket_lower)[1],
        "calls": cell.calls, "private": cell.private_calls, "days": cell.days, "months": cell.months,
        "measured": measured,
        "hits": cell.hits if measured else None,
        "excess": cell.excess if measured else None,
        "p": cell.p,
        "status": cell.status, "built_at": built_at,
    }


def build_admin_cells(engine: Engine, days: int = 365) -> dict[str, Any]:
    """Judge every raw-confidence cell over all forecasts and replace the stored cells, in one transaction.

    A failure leaves the previous cells and adds no build row. A second build
    waits for the first, and takes its time after it has the lock, so build
    times follow commit order. The summary holds counts only, because the
    nightly job prints it.
    """
    summary: dict[str, Any] = {"failed": False, "calls": 0, "calls_with_raw": 0, "private_use_calls": 0,
                               "cells": 0, "measured_cells": 0, "proven_cells": 0}
    try:
        with engine.begin() as conn:
            conn.execute(text(_BUILD_LOCK_SQL), {"key": BUILD_LOCK})
            built_at = datetime.now(timezone.utc)
            calls = fairly_graded_calls(conn, days, include_private=True)
            rows = [_cell_row(cell, built_at) for cell in judge_cells(calls)]
            counts = {
                "calls": len(calls),
                "calls_with_raw": sum(c.raw is not None for c in calls),
                "private_use_calls": sum(c.private for c in calls),
                "cells": len(rows),
                "measured_cells": sum(r["measured"] for r in rows),
                "proven_cells": sum(r["status"] == "proven" for r in rows),
            }
            conn.execute(text("DELETE FROM confidence_admin_cells"))
            for row in rows:
                conn.execute(text(_INSERT_CELL), row)
            conn.execute(text(_INSERT_BUILD), {
                "built_at": built_at, "days": int(days), "calls": counts["calls"],
                "with_raw": counts["calls_with_raw"], "private": counts["private_use_calls"],
                "cells": counts["cells"], "measured": counts["measured_cells"], "proven": counts["proven_cells"],
            })
        summary.update(counts)
    except Exception as exc:  # noqa: BLE001
        summary["failed"] = True
        log.warning("admin_confidence.build_admin_cells failed: {e}", e=str(exc))
    log.info("admin_confidence: {m} of {c} cells measured, from {w} of {n} fairly graded calls with a raw value",
             m=summary["measured_cells"], c=summary["cells"], w=summary["calls_with_raw"], n=summary["calls"])
    return summary


def _thin_reason(calls: int, days: int, months: int) -> str:
    short = [
        f"{have} of {need} {what}"
        for have, need, what in ((calls, MIN_CALLS, "calls"), (days, MIN_CREATED_DAYS, "days"),
                                 (months, MIN_EXPIRY_MONTHS, "expiry months"))
        if have < need
    ]
    return ("below the minimum coverage: " + ", ".join(short) if short
            else "the stored cell is not a valid measurement")


def _is_a_measurement(row: Any) -> bool:
    """Marked measured, with the minimum coverage and numbers in range. The table enforces the same."""
    calls, days, months = int(row[3]), int(row[5]), int(row[6])
    if row[7] is not True or None in (row[8], row[9], row[10]):
        return False
    if calls < MIN_CALLS or days < MIN_CREATED_DAYS or months < MIN_EXPIRY_MONTHS:
        return False
    hits, excess, p = int(row[8]), float(row[9]), float(row[10])
    return (0 <= hits <= calls and math.isfinite(excess) and -1.0 <= excess <= 1.0
            and math.isfinite(p) and 0.0 <= p <= 1.0 and row[11] in ("proven", "provisional"))


def _entry(row: Any) -> dict[str, Any]:
    """One cell of the payload: its numbers when it was measured, otherwise unavailable with the reason."""
    calls, days, months = int(row[3]), int(row[5]), int(row[6])
    entry: dict[str, Any] = {
        "model_name": row[0], "bucket_lower": float(row[1]), "bucket_upper": float(row[2]),
        "coverage": {"calls": calls, "private_use_calls": int(row[4]), "created_days": days, "expiry_months": months},
    }
    if not _is_a_measurement(row):
        return {**entry, "available": False, "status": "unavailable", "reason": _thin_reason(calls, days, months),
                "judgement": None, "hits": None, "hit_rate": None, "excess_over_peers": None, "p": None}
    hits = int(row[8])
    return {**entry, "available": True, "status": "ok", "reason": None, "judgement": row[11],
            "hits": hits, "hit_rate": hits / calls, "excess_over_peers": float(row[9]), "p": float(row[10])}


def read_admin_cells(
    engine: Engine,
    *,
    model: str | None = None,
    limit: int = 200,
    offset: int = 0,
    now: datetime | None = None,
) -> dict[str, Any]:
    """The admin payload: the last build and its cells, ordered by model and bucket.

    For an admin request only. The three reads share one snapshot, so a build
    that commits meanwhile cannot give this build's time to that build's cells.
    Raises when the tables cannot be read; the route answers 503.
    """
    limit, offset = max(1, min(1000, int(limit))), max(0, int(offset))
    params = {"model": model, "limit": limit, "offset": offset}
    with engine.connect() as conn:
        conn.execute(text(_ONE_SNAPSHOT_SQL))
        build = conn.execute(text(_LATEST_BUILD)).fetchone()
        total = int(conn.execute(text(_COUNT_CELLS), {"model": model}).scalar() or 0) if build else 0
        rows = conn.execute(text(_READ_CELLS), params).fetchall() if build else []

    payload: dict[str, Any] = {
        "admin_only": True,
        "cohort": COHORT,
        "source": SOURCE,
        "minimums": {"calls": MIN_CALLS, "created_days": MIN_CREATED_DAYS, "expiry_months": MIN_EXPIRY_MONTHS,
                     "other_tickers": MIN_OTHER_TICKERS, "alpha": PROOF_ALPHA},
        "model": model, "total": total, "limit": limit, "offset": offset,
        "has_more": offset + len(rows) < total,
        "entries": [_entry(r) for r in rows],
    }
    if build is None:
        return {**payload, "available": False, "status": "unavailable", "as_of": None, "stale": None,
                "age_days": None, "build": None, "reason": "no admin confidence build has run yet"}

    built_at: datetime = build[0]
    if built_at.tzinfo is not None:
        built_at = built_at.astimezone(timezone.utc)
    age = freshness(built_at, stale_after_days=STALE_AFTER_DAYS, today=(now or datetime.now(timezone.utc)).date())
    reason = None
    if total == 0:
        reason = (f"no cell for model {model!r} in the last build" if model
                  else "the last build judged no cell: a cell needs fairly graded forecasts that carry a raw"
                       " confidence, with other tickers called on the same side, day and expiry")
    return {
        **payload, "available": True, "status": "ok", "reason": reason,
        "as_of": built_at.isoformat(), "stale": age.stale, "age_days": age.age_days,
        "build": {"built_at": built_at.isoformat(), "window_days": int(build[1]), "calls": int(build[2]),
                  "calls_with_raw": int(build[3]), "private_use_calls": int(build[4]), "cells": int(build[5]),
                  "measured_cells": int(build[6]), "proven_cells": int(build[7])},
    }
