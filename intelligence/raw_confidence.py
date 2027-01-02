"""What the Oracle's raw confidence has earned: a diagnostic that changes no call.

``intelligence.confidence_calibration`` groups forecasts by the *stored*
confidence, which its own table has already adjusted, while the Oracle looks a
cell up by the raw value. The raw value was stored nowhere, so no honest curve
could be built. This module fixes the evidence, not the policy:

* Each new forecast keeps its raw confidence, a status and the measured rate in
  ``flow_context`` (``confidence_context``). ``unproven`` is a label. It is not
  a 50% probability, and nothing here writes the stored ``confidence``.
* ``build_raw_cells`` groups fairly graded public forecasts by that raw value
  and reports every cell with its coverage. Only proven cells are stored, in
  ``confidence_reliability_curves`` under ``RAW_CURVE_PREFIX + model_name``,
  a name the operational lookup never asks for.

The guard, the ticket path, the ensemble and the Brier scorecards read none of
this. Giving a measured rate any weight there needs its own reviewed change.

What "proven" means: a strict hit is worth something only against what the same
call would have earned anywhere. Each hit is compared with the strict-hit rate
of the other tickers called on the same side, day and expiry. Calls that settle
in one month share one market, so each expiry month counts once. A cell needs
``MIN_CALLS``, ``MIN_CREATED_DAYS`` and ``MIN_EXPIRY_MONTHS``, and a one-sided
p that passes ``PROOF_ALPHA`` after Benjamini-Hochberg over every cell with that
much data. Every other cell is ``provisional``. The peers share side and dates,
not size of target, so "proven" is a research label and not a trading edge.
"""

from __future__ import annotations

import math
import time
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import asdict, dataclass
from datetime import date, datetime
from typing import Any

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

from intelligence.confidence_calibration import _bucket_for, _load_curve, ensure_tables
from store.options_provenance import (
    ORACLE_PRIVATE_USE_KEY,
    ORACLE_PRIVATE_USE_SCHWAB,
    VISIBLE_ORACLE_PREDICTIONS,
    visible_sql,
)

RAW_KEY = "confidence_raw"
STATUS_KEY = "confidence_status"
MEASURED_KEY = "confidence_measured"
MEASURED = "measured"
UNPROVEN = "unproven"
RAW_CURVE_PREFIX = "raw1:"

MIN_CALLS = 30
MIN_CREATED_DAYS = 20
MIN_EXPIRY_MONTHS = 6
MIN_OTHER_TICKERS = 10
PROOF_ALPHA = 0.05

# A long-running writer must see the nightly rebuild, which another process runs.
CACHE_SECONDS = 900.0
_CACHE: dict[str, tuple[float, dict[float, float]]] = {}


def invalidate_cache() -> None:
    """Forget the proven cells this process has read."""
    _CACHE.clear()


def measured_rate(raw: float, model_name: str | None, engine: Engine) -> float | None:
    """The realized strict-hit rate of the proven cell holding ``raw``, else None."""
    if not model_name:
        return None
    cached = _CACHE.get(model_name)
    if cached is None or time.monotonic() - cached[0] > CACHE_SECONDS:
        curve = _load_curve(engine, RAW_CURVE_PREFIX + model_name)
        cached = (time.monotonic(), {lo: rate for lo, (_, _, rate) in curve.buckets.items()} if curve else {})
        _CACHE[model_name] = cached
    return cached[1].get(_bucket_for(raw)[0])


def confidence_context(raw: float, model_name: str | None, engine: Engine) -> dict[str, Any]:
    """The ``flow_context`` entries for one forecast. Never raises: it must not cost a call."""
    try:
        value = float(raw)
        if not math.isfinite(value):
            return {RAW_KEY: None, STATUS_KEY: UNPROVEN, MEASURED_KEY: None}
        measured = measured_rate(value, model_name, engine)
    except Exception as exc:  # noqa: BLE001
        log.warning("raw_confidence: context unavailable for {m}: {e}", m=model_name, e=str(exc))
        return {RAW_KEY: None, STATUS_KEY: UNPROVEN, MEASURED_KEY: None}
    return {RAW_KEY: value, STATUS_KEY: UNPROVEN if measured is None else MEASURED, MEASURED_KEY: measured}


@dataclass(frozen=True)
class GradedCall:
    """One fairly graded forecast. ``raw`` is None where the writer kept none.

    ``private`` marks a private-use forecast. The public cohort holds none.
    """

    model_name: str
    raw: float | None
    hit: bool
    ticker: str
    is_long: bool
    created: date
    expiry: date
    private: bool = False


@dataclass(frozen=True)
class Cell:
    """One model's calls in one raw-confidence bucket. ``p`` is None below the minimum coverage."""

    model_name: str
    bucket_lower: float
    calls: int
    hits: int
    days: int
    months: int
    excess: float
    p: float | None
    status: str
    private_calls: int = 0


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


def judge_cells(calls: Iterable[GradedCall]) -> list[Cell]:
    """Every cell that has a peer comparison, ordered by model and bucket."""
    calls = list(calls)
    by_ticker: dict[tuple[bool, date, date], dict[str, list[bool]]] = defaultdict(lambda: defaultdict(list))
    for c in calls:
        by_ticker[(c.is_long, c.created, c.expiry)][c.ticker].append(c.hit)
    rates = {key: {tk: sum(h) / len(h) for tk, h in tickers.items()} for key, tickers in by_ticker.items()}
    sums = {key: math.fsum(r.values()) for key, r in rates.items()}

    members: dict[tuple[str, float], list[tuple[GradedCall, float]]] = defaultdict(list)
    for c in calls:
        key = (c.is_long, c.created, c.expiry)
        others = len(rates[key]) - 1
        if c.raw is None or others < MIN_OTHER_TICKERS:
            continue
        excess = float(c.hit) - (sums[key] - rates[key][c.ticker]) / others
        members[(c.model_name, _bucket_for(c.raw)[0])].append((c, excess))

    stats: dict[tuple[str, float], tuple[int, int, float, float | None]] = {}
    for cell, rows in members.items():
        months: dict[tuple[int, int], list[float]] = defaultdict(list)
        for c, excess in rows:
            months[(c.expiry.year, c.expiry.month)].append(excess)
        monthly = [math.fsum(v) / len(v) for _, v in sorted(months.items())]
        days = len({c.created for c, _ in rows})
        enough = len(rows) >= MIN_CALLS and days >= MIN_CREATED_DAYS and len(monthly) >= MIN_EXPIRY_MONTHS
        stats[cell] = (days, len(monthly), math.fsum(monthly) / len(monthly), _one_sided_p(monthly) if enough else None)

    judged = sorted((s[3], cell) for cell, s in stats.items() if s[3] is not None)
    passed = max((i for i, (p, _) in enumerate(judged, 1) if p <= PROOF_ALPHA * i / len(judged)), default=0)
    proven = {cell for _, cell in judged[:passed]}
    return [
        Cell(cell[0], cell[1], len(members[cell]), sum(c.hit for c, _ in members[cell]),
             days, n_months, round(excess, 4), p, "proven" if cell in proven else "provisional",
             sum(c.private for c, _ in members[cell]))
        for cell, (days, n_months, excess, p) in sorted(stats.items())
    ]


def _raw_value(stored: Any) -> float | None:
    try:
        value = float(stored)
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) and 0.0 <= value <= 1.0 else None


def _made_before_and_graded_after_the_close(
    ticker: str, expiry: date, created_at: datetime, scored_at: datetime,
) -> bool:
    """A forecast made after its own close, or graded before it, is not evidence."""
    from evaluation.realized_outcomes import expiry_session_date, session_close_utc

    session = expiry_session_date(ticker, expiry)
    if session is None:
        return False
    return created_at < session_close_utc(ticker, session) <= scored_at


def _graded_calls_sql() -> str:
    """Graded forecasts of the public cohort. Built from repository constants; values are bound."""
    from evaluation.realized_outcomes import GRADEABLE_DIRECTION_SQL, LONG_DIRECTION_SQL

    return (
        """
        SELECT model_name, flow_context ->> :raw_key AS raw,
               verdict = 'hit' AS hit, ticker, direction IN """ + LONG_DIRECTION_SQL + """ AS is_long,
               created_at, expiry, scored_at,
               COALESCE(flow_context ->> :private_key, '') = :private_value AS private
          FROM """ + VISIBLE_ORACLE_PREDICTIONS + """ oracle_predictions
         WHERE created_at >= NOW() - make_interval(days => :days)
           AND verdict IN ('hit', 'miss', 'partial')
           AND direction IN """ + GRADEABLE_DIRECTION_SQL + """
           AND dedup_keep = TRUE
           AND COALESCE(recording_policy, 'legacy') <> 'oracle_breadth_v1'
           AND model_name IS NOT NULL
           AND expiry IS NOT NULL
           AND scored_at IS NOT NULL
        """
    )


def fairly_graded_calls(conn: Any, days: int, include_private: Any = False) -> list[GradedCall]:
    """Forecasts made before their own close and graded after it, newest ``days`` days.

    The public cohort, unless ``include_private`` is exactly ``True``: then the
    private-use forecasts are read too. Only
    ``intelligence.admin_confidence`` may ask for that
    (``tests/test_admin_confidence.py``). One statement and one rule for both,
    so the two cohorts cannot drift apart.
    """
    rows = conn.execute(
        visible_sql(_graded_calls_sql(), include_private),
        {"days": int(days), "raw_key": RAW_KEY,
         "private_key": ORACLE_PRIVATE_USE_KEY, "private_value": ORACLE_PRIVATE_USE_SCHWAB},
    ).fetchall()
    return [
        GradedCall(r[0], _raw_value(r[1]), bool(r[2]), r[3], bool(r[4]), r[5].date(), r[6], bool(r[8]))
        for r in rows if _made_before_and_graded_after_the_close(r[3], r[6], r[5], r[7])
    ]


def build_raw_cells(engine: Engine, days: int = 365) -> dict[str, Any]:
    """Judge every raw-confidence cell and store the proven ones, in one transaction.

    Touches only ``RAW_CURVE_PREFIX`` rows. A failure leaves the previous ones.
    """
    ensure_tables(engine)
    summary: dict[str, Any] = {"calls": 0, "calls_with_raw": 0, "proven": 0, "cells": [], "failed": False}
    try:
        with engine.begin() as conn:
            calls = fairly_graded_calls(conn, days)
            cells = judge_cells(calls)
            proven = [c for c in cells if c.status == "proven"]
            conn.execute(
                text("DELETE FROM confidence_reliability_curves WHERE starts_with(model_name, :prefix)"),
                {"prefix": RAW_CURVE_PREFIX},
            )
            for c in proven:
                conn.execute(
                    text(
                        """
                        INSERT INTO confidence_reliability_curves
                            (model_name, bucket_lower, bucket_upper,
                             n_predictions, n_hits, realized_hit_rate, last_updated)
                        VALUES (:m, :lo, :hi, :n, :h, :r, NOW())
                        """
                    ),
                    {"m": RAW_CURVE_PREFIX + c.model_name, "lo": c.bucket_lower,
                     "hi": _bucket_for(c.bucket_lower)[1], "n": c.calls, "h": c.hits, "r": c.hits / c.calls},
                )
        summary.update(calls=len(calls), calls_with_raw=sum(c.raw is not None for c in calls),
                       proven=len(proven), cells=[asdict(c) for c in cells])
    except Exception as exc:  # noqa: BLE001
        summary["failed"] = True
        log.warning("raw_confidence.build_raw_cells failed: {e}", e=str(exc))
    invalidate_cache()
    log.info("raw_confidence: {p} of {c} cells proven, from {w} of {n} fairly graded calls with a raw value",
             p=summary["proven"], c=len(summary["cells"]), w=summary["calls_with_raw"], n=summary["calls"])
    return summary
