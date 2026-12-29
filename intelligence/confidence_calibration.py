"""Per-model confidence reliability curves.

Background
==========

The audit chain in PRs #187 → #213 surfaced a saturated cluster of 612
trades pinned at exactly ``confidence = 0.950`` (and another 65 at
0.945). These come from six oracle paths that clamp raw confidence
with ``min(0.95, ...)``:

  * ``oracle/engine.py``                — raw / 5.0
  * ``intelligence/news_impact.py``     — total_explained / move_bps
  * ``oracle/contrast_distillation.py`` — 0.3 + 0.65 * divergence
  * ``oracle/psi_model.py``             — (sharpe - 1.0) / 3.0 + 0.3
  * ``oracle/forecaster_adapter.py``    — 1.0 - interval_pct / 10.0
  * ``store/astrogrid.py``              — opaque mid-pipeline ceiling

None of these caps use per-model reliability. Models that confidently
overstate edge (e.g. ``options_flow_mut_g34098`` with raw mean 0.62
and realized 9% hit-rate) all pin at 0.95 and dominate the saturated
cluster.

This module replaces the dumb ceiling with a measured one:

  * The Oracle stores each forecast's raw confidence, before any curve, in
    ``flow_context.confidence_raw`` (``RAW_CONFIDENCE_KEY``).
  * ``build_reliability_curves`` groups fairly graded forecasts by that raw
    value and keeps only the cells that beat the other calls (below).
  * ``measured_confidence(raw, model_name, engine)`` returns the realized
    strict-hit rate of a proven cell, else None.

Why raw only (2026-12-29)
=========================

Until then the table grouped forecasts by the *stored* confidence, which it
had already adjusted, while the lookup used the raw value. So it learned from
its own output and put rates in the wrong cells. Rows without a stored raw
value are therefore never used, and their old curves are never read: a curve
row is keyed ``RAW_CURVE_PREFIX + model_name``, so rows an older release wrote
are ignored until the next rebuild clears them.

What "proven" means
===================

A strict hit is worth something only against what the same call would have
earned anywhere. Each call's hit is compared with the strict-hit rate of the
other tickers called on the same side, day and expiry. Calls that settle in
the same month share one market, so each expiry month counts once. A cell is
proven with at least ``MIN_PREDICTIONS_PER_CELL`` calls, ``MIN_CREATED_DAYS``
days and ``MIN_EXPIRY_MONTHS`` expiry months, and a one-sided p below
``PROOF_ALPHA`` after Benjamini-Hochberg over every cell with that much data.

An unproven Oracle confidence is published at no more than
``UNPROVEN_CEILING`` (no edge), never at its raw value.

Schema
======

``confidence_reliability_curves``::

    model_name              TEXT NOT NULL,
    bucket_lower            DOUBLE PRECISION NOT NULL,
    bucket_upper            DOUBLE PRECISION NOT NULL,
    n_predictions           INTEGER NOT NULL,
    n_hits                  INTEGER NOT NULL,
    realized_hit_rate       DOUBLE PRECISION NOT NULL,
    last_updated            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (model_name, bucket_lower)

Bucket boundaries are fixed: ``[0.0, 0.10, 0.20, 0.30, 0.40, 0.50,
0.60, 0.70, 0.80, 0.90, 1.0]`` — 10 buckets of width 0.10. Fine
enough to capture the cap saturation around 0.9; coarse enough to
keep sample counts meaningful per bucket.

Only proven cells are stored, under the prefixed model name. An unproven cell
has no row.
"""

from __future__ import annotations

import math
import time
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

from store.options_provenance import VISIBLE_ORACLE_PREDICTIONS

# Bucket boundaries (lower-inclusive, upper-exclusive except the last).
BUCKET_BOUNDARIES: tuple[float, ...] = (
    0.0, 0.10, 0.20, 0.30, 0.40, 0.50, 0.60, 0.70, 0.80, 0.90, 1.0001,
)

RAW_CONFIDENCE_KEY: str = "confidence_raw"
CONFIDENCE_STATUS_KEY: str = "confidence_status"
STATUS_MEASURED: str = "measured"
STATUS_UNPROVEN: str = "unproven"
RAW_CURVE_PREFIX: str = "raw1:"
UNPROVEN_CEILING: float = 0.5

MIN_PREDICTIONS_PER_CELL: int = 30
MIN_CREATED_DAYS: int = 20
MIN_EXPIRY_MONTHS: int = 6
MIN_OTHER_TICKERS: int = 10
PROOF_ALPHA: float = 0.05

# A long-running writer must see the nightly rebuild, which another process runs.
CURVE_CACHE_SECONDS: float = 900.0


_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS confidence_reliability_curves (
    model_name        TEXT             NOT NULL,
    bucket_lower      DOUBLE PRECISION NOT NULL,
    bucket_upper      DOUBLE PRECISION NOT NULL,
    n_predictions     INTEGER          NOT NULL,
    n_hits            INTEGER          NOT NULL,
    realized_hit_rate DOUBLE PRECISION NOT NULL,
    last_updated      TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    PRIMARY KEY (model_name, bucket_lower)
);

CREATE INDEX IF NOT EXISTS idx_crc_model
    ON confidence_reliability_curves (model_name);
"""


def ensure_tables(engine: Engine) -> None:
    """Create ``confidence_reliability_curves`` if missing. Idempotent."""
    try:
        with engine.begin() as conn:
            for stmt in _TABLE_SQL.strip().split(";"):
                s = stmt.strip()
                if s:
                    conn.execute(text(s))
    except Exception as exc:  # noqa: BLE001
        log.warning("confidence_calibration.ensure_tables failed: {e}", e=str(exc))


def _bucket_for(raw: float) -> tuple[float, float]:
    """Return the (lower, upper) bucket boundaries containing ``raw``.

    Bucket lower is inclusive, upper is exclusive (except the last,
    which is closed). ``raw`` is clamped to [0.0, 1.0] before bucketing
    so out-of-range inputs land safely in the edge bucket.
    """
    r = max(0.0, min(1.0, float(raw)))
    for i in range(len(BUCKET_BOUNDARIES) - 1):
        lower = BUCKET_BOUNDARIES[i]
        upper = BUCKET_BOUNDARIES[i + 1]
        if lower <= r < upper:
            return (lower, upper)
    # r exactly at 1.0
    return (BUCKET_BOUNDARIES[-2], BUCKET_BOUNDARIES[-1])


@dataclass(frozen=True)
class CalibrationCurve:
    """One model's reliability curve, organised for fast lookup."""

    model_name: str
    total_predictions: int
    # bucket_lower → (n_predictions, n_hits, realized_hit_rate)
    buckets: dict[float, tuple[int, int, float]]


def _load_curve(engine: Engine, model_name: str) -> CalibrationCurve | None:
    """Read all buckets for ``model_name`` from
    ``confidence_reliability_curves``. Returns None if the model has
    no rows in the table (cold-start case).
    """
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    """
                    SELECT bucket_lower, n_predictions, n_hits, realized_hit_rate
                      FROM confidence_reliability_curves
                     WHERE model_name = :m
                    """
                ),
                {"m": RAW_CURVE_PREFIX + model_name},
            ).fetchall()
    except Exception as exc:  # noqa: BLE001
        log.debug(
            "confidence_calibration._load_curve failed for {m}: {e}",
            m=model_name, e=str(exc),
        )
        return None

    if not rows:
        return None

    buckets: dict[float, tuple[int, int, float]] = {}
    total = 0
    for r in rows:
        lower = float(r[0])
        n = int(r[1] or 0)
        hits = int(r[2] or 0)
        rate = float(r[3] or 0.0)
        buckets[lower] = (n, hits, rate)
        total += n

    return CalibrationCurve(
        model_name=model_name,
        total_predictions=total,
        buckets=buckets,
    )


# In-process cache so the hot path (per-prediction confidence) does not hit
# the DB on every call: model -> (loaded at, curve).
_CURVE_CACHE: dict[str, tuple[float, CalibrationCurve | None]] = {}


def invalidate_cache() -> None:
    """Drop the in-process curve cache. Call from build script after
    rebuilding the table."""
    _CURVE_CACHE.clear()


def measured_confidence(
    raw_confidence: float,
    model_name: str | None,
    engine: Engine,
) -> float | None:
    """The realized strict-hit rate of the proven cell holding ``raw_confidence``.

    None when the model has no proven cell there, or the table cannot be read.
    """
    if not model_name or not math.isfinite(float(raw_confidence)):
        return None
    cached = _CURVE_CACHE.get(model_name)
    if cached is None or time.monotonic() - cached[0] > CURVE_CACHE_SECONDS:
        cached = (time.monotonic(), _load_curve(engine, model_name))
        _CURVE_CACHE[model_name] = cached
    curve = cached[1]
    if curve is None:
        return None
    entry = curve.buckets.get(_bucket_for(raw_confidence)[0])
    return None if entry is None else max(0.0, min(1.0, entry[2]))


def publish_confidence(
    raw_confidence: float,
    model_name: str | None,
    engine: Engine,
) -> tuple[float, dict[str, Any]]:
    """What the Oracle states for a raw confidence, and the context to store.

    A proven cell publishes its realized rate. Anything else publishes at most
    ``UNPROVEN_CEILING``. The context always keeps the raw value: without it
    no later curve can be built.
    """
    raw = float(raw_confidence)
    measured = measured_confidence(raw, model_name, engine)
    if measured is None:
        return min(raw, UNPROVEN_CEILING), {
            RAW_CONFIDENCE_KEY: raw, CONFIDENCE_STATUS_KEY: STATUS_UNPROVEN}
    return measured, {RAW_CONFIDENCE_KEY: raw, CONFIDENCE_STATUS_KEY: STATUS_MEASURED}


def calibrate_confidence(
    raw_confidence: float,
    model_name: str | None,
    engine: Engine,
) -> float:
    """``measured_confidence``, or the raw value unchanged where nothing is proven.

    For scores that are not an Oracle forecast's published confidence; that one
    goes through ``publish_confidence``.
    """
    measured = measured_confidence(raw_confidence, model_name, engine)
    return float(raw_confidence) if measured is None else measured


def calibrate_confidence_default(
    raw_confidence: float,
    model_name: str | None,
) -> float:
    """Engine-less wrapper for hot call sites that don't already have an
    Engine in scope.

    Pulls the global engine lazily via ``db.get_engine`` and delegates.
    Falls back to the raw value on any failure (engine unavailable,
    table missing, import error). Designed as a drop-in replacement for
    a bare ``min(0.95, raw)`` cap.
    """
    if not model_name:
        return float(raw_confidence)
    try:
        from db import get_engine  # local import to avoid circular deps at module load
        return calibrate_confidence(float(raw_confidence), model_name, get_engine())
    except Exception:
        return float(raw_confidence)


@dataclass(frozen=True)
class GradedCall:
    """One fairly graded forecast. ``raw`` is None where the writer kept none."""

    model_name: str
    raw: float | None
    hit: bool
    ticker: str
    is_long: bool
    created: date
    expiry: date


def _one_sided_p(values: Sequence[float]) -> float:
    """P of a mean this far above zero by luck (Student t); 1.0 when it cannot be formed."""
    from scipy.stats import t as student_t

    n = len(values)
    if n < 2:
        return 1.0
    mean = math.fsum(values) / n
    sd = math.sqrt(math.fsum((v - mean) ** 2 for v in values) / (n - 1))
    if sd < 1e-12:  # no spread to judge by
        return 1.0
    return float(student_t.sf(mean / (sd / math.sqrt(n)), n - 1))


def proven_cells(calls: Iterable[GradedCall]) -> tuple[dict[tuple[str, float], tuple[int, int]], int]:
    """``(model, bucket_lower) -> (calls, strict hits)`` of proven cells, and how many were judged."""
    calls = list(calls)
    # Strict-hit share of each ticker on one side, day and expiry.
    by_ticker: dict[tuple[bool, date, date], dict[str, list[bool]]] = defaultdict(lambda: defaultdict(list))
    for c in calls:
        by_ticker[(c.is_long, c.created, c.expiry)][c.ticker].append(c.hit)
    rates = {key: {tk: sum(h) / len(h) for tk, h in tickers.items()} for key, tickers in by_ticker.items()}
    sums = {key: math.fsum(r.values()) for key, r in rates.items()}

    cells: dict[tuple[str, float], list[tuple[GradedCall, float]]] = defaultdict(list)
    for c in calls:
        if c.raw is None or not math.isfinite(c.raw):
            continue
        key = (c.is_long, c.created, c.expiry)
        others = len(rates[key]) - 1
        if others < MIN_OTHER_TICKERS:
            continue
        excess = float(c.hit) - (sums[key] - rates[key][c.ticker]) / others
        cells[(c.model_name, _bucket_for(c.raw)[0])].append((c, excess))

    judged: list[tuple[float, tuple[str, float]]] = []
    for cell, members in cells.items():
        months: dict[tuple[int, int], list[float]] = defaultdict(list)
        for c, excess in members:
            months[(c.expiry.year, c.expiry.month)].append(excess)
        if (len(members) < MIN_PREDICTIONS_PER_CELL or len(months) < MIN_EXPIRY_MONTHS
                or len({c.created for c, _ in members}) < MIN_CREATED_DAYS):
            continue
        judged.append((_one_sided_p([math.fsum(v) / len(v) for v in months.values()]), cell))
    judged.sort()
    passed = max((i for i, (p, _) in enumerate(judged, 1) if p <= PROOF_ALPHA * i / len(judged)), default=0)
    proven = {cell: (len(cells[cell]), sum(c.hit for c, _ in cells[cell])) for _, cell in judged[:passed]}
    return proven, len(judged)


def _graded_calls_sql() -> str:
    """Fairly graded public forecasts. Built from repository constants; values are bound."""
    from evaluation.edge_report import GRADEABLE_DIRECTION_SQL, LONG_DIRECTION_SQL

    return (
        """
        SELECT model_name, flow_context ->> :raw_key AS raw,
               verdict = 'hit' AS hit, ticker, direction IN """ + LONG_DIRECTION_SQL + """ AS is_long,
               CAST((created_at AT TIME ZONE 'UTC') AS DATE) AS created, expiry
          FROM """ + VISIBLE_ORACLE_PREDICTIONS + """ oracle_predictions
         WHERE created_at >= NOW() - make_interval(days => :days)
           AND verdict IN ('hit', 'miss', 'partial')
           AND direction IN """ + GRADEABLE_DIRECTION_SQL + """
           AND dedup_keep = TRUE
           AND model_name IS NOT NULL
           AND scored_at >= ((expiry + TIME '16:00') AT TIME ZONE 'America/New_York')
        """
    )


def _raw_value(stored: Any) -> float | None:
    try:
        value = float(stored)
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) and 0.0 <= value <= 1.0 else None


def build_reliability_curves(engine: Engine, days: int = 365) -> dict[str, Any]:
    """Rebuild ``confidence_reliability_curves`` from raw confidences in one
    transaction. The table then holds proven cells only, so it can be empty.
    Idempotent; a failure leaves the previous table in place.
    """
    ensure_tables(engine)
    summary: dict[str, Any] = {
        "calls": 0, "calls_with_raw": 0, "cells_judged": 0, "rows_written": 0, "failed": False,
    }
    try:
        with engine.begin() as conn:
            rows = conn.execute(
                text(_graded_calls_sql()), {"days": int(days), "raw_key": RAW_CONFIDENCE_KEY},
            ).fetchall()
            calls = [GradedCall(r[0], _raw_value(r[1]), bool(r[2]), r[3], bool(r[4]), r[5], r[6]) for r in rows]
            cells, judged = proven_cells(calls)
            conn.execute(text("TRUNCATE TABLE confidence_reliability_curves"))
            for (model_name, lower), (n, hits) in sorted(cells.items()):
                conn.execute(
                    text(
                        """
                        INSERT INTO confidence_reliability_curves
                            (model_name, bucket_lower, bucket_upper,
                             n_predictions, n_hits, realized_hit_rate,
                             last_updated)
                        VALUES (:m, :lo, :hi, :n, :h, :r, NOW())
                        """
                    ),
                    {"m": RAW_CURVE_PREFIX + model_name, "lo": lower, "hi": _bucket_for(lower)[1],
                     "n": n, "h": hits, "r": hits / n},
                )
        summary.update(calls=len(calls), calls_with_raw=sum(c.raw is not None for c in calls),
                       cells_judged=judged, rows_written=len(cells))
    except Exception as exc:  # noqa: BLE001
        summary["failed"] = True
        log.warning(
            "confidence_calibration.build_reliability_curves failed: {e}",
            e=str(exc),
        )

    invalidate_cache()
    log.info(
        "confidence_calibration: {r} of {j} judged cells proven, from {w} of {n} calls with a raw value",
        r=summary["rows_written"], j=summary["cells_judged"],
        w=summary["calls_with_raw"], n=summary["calls"],
    )
    return summary


def main(argv: list[str] | None = None) -> int:
    """CLI entry: rebuild ``confidence_reliability_curves`` from
    oracle_predictions over the last --days lookback window.
    """
    import argparse

    p = argparse.ArgumentParser(prog="confidence_calibration")
    p.add_argument(
        "--days", type=int, default=365,
        help="Lookback window in days (default 365)",
    )
    args = p.parse_args(argv)

    from db import get_engine
    engine = get_engine()
    summary = build_reliability_curves(engine, days=int(args.days))
    print(summary)
    return 1 if summary["failed"] else 0


if __name__ == "__main__":
    import sys
    sys.exit(main())
