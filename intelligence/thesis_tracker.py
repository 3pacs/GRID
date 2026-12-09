"""
GRID Intelligence — Thesis Version Tracker & Post-Mortem System.

Every unified thesis (overall direction + model states) is versioned and
archived.  After the scoring window elapses, the thesis is compared against
actual market movement.  Wrong or partially-correct theses trigger automated
post-mortems that explain what went wrong, which models were right or wrong,
and what lessons should inform future thesis generation.

Pipeline:
  1. snapshot_thesis         — archive the current thesis with full model states
  2. score_old_theses        — compare unscored theses to actual SPY movement
  3. generate_thesis_postmortem — LLM-assisted failure analysis for wrong theses
  4. get_thesis_history      — evolution of thinking over time
  5. get_thesis_accuracy     — accuracy stats with per-model breakdowns
  6. run_thesis_cycle        — full cycle for hermes scheduling

Scoring rules:
  - Thesis said bullish  and SPY up   >0.5%  → correct
  - Thesis said bearish  and SPY down >0.5%  → correct
  - Thesis said bullish  and SPY down >0.5%  → wrong
  - Thesis said bearish  and SPY up   >0.5%  → wrong
  - Everything else                           → partial

Designed to be called by hermes_operator or via the API.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, asdict
from datetime import datetime, timedelta, timezone
from typing import Any

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

from evaluation.prices import session_close, session_has_closed, session_on_or_before
from intelligence.thesis_schema import require_thesis_connection
from store.options_provenance import VISIBLE_DAILY_SIGNALS, visible_sql


# Owner-approved hold (Wave 3 triage report, item #16, 2026-09-27/28).
# score_old_theses is the single write path that sets
# thesis_snapshots.outcome/actual_market_move/scored_at, reached from
# run_thesis_cycle (step 2) and directly from scripts/grid_cron.sh's
# "thesis-snapshot" job. It has a real look-ahead bug: _get_spy_price_near
# resolves an hourly snapshot's "price near timestamp" with
# ``signal_date/obs_date <= target_ts.date()``, so a mid-session snapshot
# (e.g. 14:00Z) is scored against that SAME day's close once it exists —
# a close that arrives hours after the snapshot was taken. It also compares
# 3 calendar days, not trading sessions. The scorer hasn't produced a
# correct/wrong verdict since 2026-04-17 in practice (the one weekday
# 06:00Z cron that drove it, scripts/daily_audio_briefing.py, was removed),
# but the code path itself is still live and reachable, so this holds it at
# the code level rather than relying on an absent cron entry.
# generate_thesis_postmortem (run_thesis_cycle step 3) is gated the same
# way: it is an LLM-narrated write over thesis_postmortems built from
# exactly the outcomes score_old_theses produces, i.e. the same standing
# "postmortem write that feeds learning" hold category Hermes already
# applies to postmortem_batch (see scripts/hermes_operator.py
# DAILY_INTEL_HOLD_REASONS["postmortem_batch"]).
# Re-enabling either is its own reviewed change (the §4.1/§4.2-style fix
# the triage report describes), not a runtime flag.
THESIS_SCORING_HELD = True


# ── Data Classes ──────────────────────────────────────────────────────────

ROOT_CAUSES = [
    "model_disagreement_ignored",
    "external_shock",
    "bad_data",
    "thesis_outdated",
    "correct_but_early",
]


@dataclass
class ThesisSnapshot:
    """A versioned snapshot of the unified thesis at a point in time."""

    id: int
    timestamp: str
    overall_direction: str          # bullish / bearish / neutral
    conviction: float | None        # raw stored value; legacy units may be unknown
    key_drivers: list[str]
    risk_factors: list[str]
    model_states: dict              # {model_name: {direction, confidence, current_state}}
    narrative: str

    # Filled later by scoring
    outcome: str | None = None      # correct / wrong / partial
    actual_market_move: float | None = None  # SPY % change over scoring period
    scored_at: str | None = None
    # Only explicit stored receipts establish units; old rows stay unknown.
    conviction_unit: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ThesisPostMortem:
    """Post-mortem analysis for a thesis that got it wrong."""

    snapshot_id: int
    thesis_direction: str
    actual_direction: str
    models_that_were_right: list[str]
    models_that_were_wrong: list[str]
    what_we_missed: str
    root_cause: str                 # one of ROOT_CAUSES
    lesson: str
    generated_at: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


# ── Table Setup ───────────────────────────────────────────────────────────

def _ensure_tables(engine: Engine) -> str:
    """Read-only readiness; schema preparation is a separate explicit action."""
    from intelligence.thesis_schema import require_thesis_schema
    return require_thesis_schema(engine)


# ── 1. Snapshot Current Thesis ────────────────────────────────────────────

def _snapshot_conviction_fraction(thesis_data: dict) -> float | None:
    """Normalize a declared input for the existing fractional storage contract.

    The legacy tracker type and direct API test fixtures declare fractions.
    The unified producer now declares percent explicitly. Missing/null remains
    unknown, and an explicit unknown or unsupported unit cannot be guessed.
    This validates prospective input only; it never interprets historical rows.
    """
    from decimal import Decimal, InvalidOperation

    value = thesis_data.get("conviction")
    if value is None:
        return None
    unit = thesis_data.get("conviction_unit", "fraction")
    if unit not in ("fraction", "percent"):
        raise ValueError("conviction_unit must be fraction or percent")
    if isinstance(value, bool):
        raise ValueError("conviction must be a finite number, not boolean")
    # Accept these representations explicitly, without invoking arbitrary
    # __float__ methods. Decimal(float) preserves the exact binary input;
    # decimal strings and Decimal values retain their exact supplied bounds.
    if type(value) not in (int, float, str, Decimal):
        raise ValueError("conviction must be int, float, decimal string, or Decimal")
    try:
        exact = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("conviction must be a valid decimal number") from exc
    maximum = 100 if unit == "percent" else 1
    if not exact.is_finite() or not 0 <= exact <= maximum:
        raise ValueError("conviction is outside its declared unit range")
    # Storage remains approximate float, but rounding cannot admit an invalid
    # original value. This does not clamp or infer the declared unit.
    number = float(exact)
    return number / 100.0 if unit == "percent" else number


def snapshot_thesis(engine: Engine, thesis_data: dict) -> int:
    """Archive the current unified thesis with full model states.

    Args:
        engine: SQLAlchemy engine.
        thesis_data: Dict with keys: overall_direction, conviction,
            key_drivers, risk_factors, model_states, narrative. conviction_unit
            is percent or fraction; omitted unit retains the legacy fraction
            input contract. Missing/null conviction is stored as NULL.

    Returns:
        Snapshot ID.
    """
    conviction = _snapshot_conviction_fraction(thesis_data)
    schema = _ensure_tables(engine)

    direction = thesis_data.get("overall_direction", "neutral")
    key_drivers = thesis_data.get("key_drivers", [])
    risk_factors = thesis_data.get("risk_factors", [])
    model_states = thesis_data.get("model_states", {})
    narrative = thesis_data.get("narrative", "")

    with engine.begin() as conn:
        require_thesis_connection(conn, expected_schema=schema)
        row = conn.execute(text("""
            INSERT INTO thesis_snapshots
                (overall_direction, conviction, conviction_unit, key_drivers, risk_factors,
                 model_states, narrative)
            VALUES
                (:direction, :conviction, :conviction_unit, :drivers, :risks, :states, :narrative)
            RETURNING id
        """), {
            "direction": direction,
            "conviction": conviction,
            "conviction_unit": "fraction" if conviction is not None else None,
            "drivers": json.dumps(key_drivers),
            "risks": json.dumps(risk_factors),
            "states": json.dumps(model_states, default=str),
            "narrative": narrative,
        }).fetchone()

    snapshot_id = row[0]
    log.info(
        "Thesis snapshot #{id} archived: {d} (conviction {c})",
        id=snapshot_id, d=direction,
        c=f"{conviction * 100:g}%" if conviction is not None else "unknown",
    )
    return snapshot_id


# ── 2. Score Old Theses ───────────────────────────────────────────────────

def score_old_theses(engine: Engine, lookback_days: int = 90) -> dict[str, Any]:
    """Score unscored thesis snapshots older than 3 days.

    For each unscored snapshot, compare its direction to actual SPY
    movement over the 3 days following the snapshot.

    Args:
        engine: SQLAlchemy engine.
        lookback_days: How far back to look for unscored snapshots (default 90).

    Returns:
        Summary dict with counts of correct/wrong/partial.
    """
    if THESIS_SCORING_HELD:
        log.info("score_old_theses: held (THESIS_SCORING_HELD) — see item #16")
        return {
            "held": True,
            "correct": 0, "wrong": 0, "partial": 0, "skipped": 0,
        }

    schema = _ensure_tables(engine)

    cutoff = datetime.now(timezone.utc) - timedelta(days=lookback_days)
    scoring_age = datetime.now(timezone.utc) - timedelta(days=3)

    results = {"correct": 0, "wrong": 0, "partial": 0, "skipped": 0}

    with engine.begin() as conn:
        require_thesis_connection(conn, expected_schema=schema)
        rows = conn.execute(text("""
            SELECT id, timestamp, overall_direction
            FROM thesis_snapshots
            WHERE outcome IS NULL
              AND timestamp >= :cutoff
              AND timestamp <= :scoring_age
            ORDER BY timestamp
        """), {"cutoff": cutoff, "scoring_age": scoring_age}).fetchall()

        for row in rows:
            snap_id, snap_ts, direction = row[0], row[1], row[2]

            # Get SPY price at snapshot time and 3 days later
            spy_at_snap = _get_spy_price_near(conn, snap_ts)
            spy_after = _get_spy_price_near(
                conn, snap_ts + timedelta(days=3),
            )

            if spy_at_snap is None or spy_after is None:
                results["skipped"] += 1
                continue

            pct_move = (spy_after - spy_at_snap) / spy_at_snap * 100

            # Score
            if direction == "bullish" and pct_move > 0.5:
                outcome = "correct"
            elif direction == "bearish" and pct_move < -0.5:
                outcome = "correct"
            elif direction == "bullish" and pct_move < -0.5:
                outcome = "wrong"
            elif direction == "bearish" and pct_move > 0.5:
                outcome = "wrong"
            elif direction == "neutral" and abs(pct_move) <= 0.5:
                outcome = "correct"
            else:
                outcome = "partial"

            conn.execute(text("""
                UPDATE thesis_snapshots
                SET outcome = :outcome,
                    actual_market_move = :move,
                    scored_at = NOW()
                WHERE id = :id
            """), {"outcome": outcome, "move": round(pct_move, 4), "id": snap_id})

            results[outcome] += 1

    total = results["correct"] + results["wrong"] + results["partial"]
    log.info(
        "Scored {n} theses: {c}C/{w}W/{p}P (skipped {s})",
        n=total, c=results["correct"], w=results["wrong"],
        p=results["partial"], s=results["skipped"],
    )
    return results


def _get_spy_price_near(conn, target_ts) -> float | None:
    """SPY's close for the session a timestamp's date names, or ``None``.

    The session is the latest NYSE session on or before the date; it must
    have closed, and no earlier session stands in for it
    (``evaluation.prices``, "One session's close"). Its completed close
    first, then its own options_daily_signals row (an intraday capture),
    then its own raw_series row.

    This does not lift the hold above: a mid-session snapshot is still
    priced at that same day's close (``THESIS_SCORING_HELD``).
    """
    target_date = target_ts.date() if hasattr(target_ts, "date") else target_ts
    session = session_on_or_before(target_date)
    if session is None or not session_has_closed(session):
        return None

    close = session_close(conn, "SPY", session)
    if close is not None:
        return close

    # The session's own options_daily_signals row
    row = conn.execute(visible_sql("""
        SELECT spot_price FROM """ + VISIBLE_DAILY_SIGNALS + """ ods
        WHERE ticker = 'SPY'
          AND signal_date = :d
          AND spot_price > 0
        LIMIT 1
    """), {"d": session}).fetchone()
    if row:
        return float(row[0])

    # Fallback to the session's own raw_series row
    row = conn.execute(text("""
        SELECT value FROM raw_series
        WHERE series_id = 'YF:SPY:close'
          AND obs_date = :d
          AND pull_status = 'SUCCESS'
        ORDER BY pull_timestamp DESC
        LIMIT 1
    """), {"d": session}).fetchone()
    if row:
        return float(row[0])

    return None


# ── 3. Generate Thesis Post-Mortem ────────────────────────────────────────

def generate_thesis_postmortem(
    engine: Engine, snapshot_id: int,
) -> ThesisPostMortem | None:
    """Generate a post-mortem for a wrong or partial thesis.

    Analyses which models were right vs wrong, uses LLM to determine
    root cause and produce an actionable lesson.

    Args:
        engine: SQLAlchemy engine.
        snapshot_id: thesis_snapshots.id

    Returns:
        ThesisPostMortem or None if snapshot not found or not wrong/partial.
    """
    schema = _ensure_tables(engine)

    with engine.connect() as conn:
        require_thesis_connection(conn, expected_schema=schema)
        snap = conn.execute(text("""
            SELECT id, timestamp, overall_direction, conviction,
                   key_drivers, risk_factors, model_states, narrative,
                   outcome, actual_market_move, scored_at
            FROM thesis_snapshots
            WHERE id = :id
        """), {"id": snapshot_id}).fetchone()

    if not snap:
        log.warning("Thesis post-mortem: snapshot {id} not found", id=snapshot_id)
        return None

    (sid, ts, direction, conviction, drivers_json, risks_json,
     states_json, narrative, outcome, actual_move, scored_at) = snap

    if outcome not in ("wrong", "partial"):
        log.debug(
            "Thesis post-mortem: snapshot {id} outcome={o} — not a failure",
            id=snapshot_id, o=outcome,
        )
        return None

    # Check if post-mortem already exists
    with engine.connect() as conn:
        require_thesis_connection(conn, expected_schema=schema)
        existing = conn.execute(text("""
            SELECT id FROM thesis_postmortems WHERE snapshot_id = :sid
        """), {"sid": snapshot_id}).fetchone()
    if existing:
        log.debug("Thesis post-mortem already exists for snapshot {id}", id=snapshot_id)
        return None

    # Parse stored JSON
    key_drivers = _parse_json(drivers_json, [])
    risk_factors = _parse_json(risks_json, [])
    model_states = _parse_json(states_json, {})
    actual_move_f = float(actual_move) if actual_move is not None else 0.0

    # Determine actual direction
    if actual_move_f > 0.5:
        actual_direction = "bullish"
    elif actual_move_f < -0.5:
        actual_direction = "bearish"
    else:
        actual_direction = "neutral"

    # Which models were right vs wrong
    models_right = []
    models_wrong = []
    for model_name, state in model_states.items():
        model_dir = state.get("direction", "neutral") if isinstance(state, dict) else "neutral"
        # Normalise direction labels
        model_dir_norm = _normalise_direction(model_dir)
        if model_dir_norm == actual_direction:
            models_right.append(model_name)
        elif model_dir_norm != "neutral":
            models_wrong.append(model_name)

    # Classify root cause (rule-based first, LLM refines)
    root_cause = _classify_root_cause(
        direction=direction,
        actual_direction=actual_direction,
        actual_move=actual_move_f,
        models_right=models_right,
        models_wrong=models_wrong,
        model_states=model_states,
    )

    # LLM-assisted analysis
    llm_result = _get_llm_thesis_postmortem(
        direction=direction,
        actual_direction=actual_direction,
        actual_move=actual_move_f,
        key_drivers=key_drivers,
        risk_factors=risk_factors,
        model_states=model_states,
        narrative=narrative or "",
        models_right=models_right,
        models_wrong=models_wrong,
        root_cause=root_cause,
    )

    what_missed = llm_result.get("what_we_missed", "Analysis unavailable.")
    lesson = llm_result.get("lesson", f"Re-evaluate weight of {', '.join(models_right) or 'dissenting models'}.")

    now = datetime.now(timezone.utc)

    pm = ThesisPostMortem(
        snapshot_id=snapshot_id,
        thesis_direction=direction,
        actual_direction=actual_direction,
        models_that_were_right=models_right,
        models_that_were_wrong=models_wrong,
        what_we_missed=what_missed,
        root_cause=root_cause,
        lesson=lesson,
        generated_at=now.isoformat(),
    )

    # Persist
    _store_thesis_postmortem(engine, pm, expected_schema=schema)

    log.info(
        "Thesis post-mortem for snapshot #{id}: {d}→{a} (root: {r})",
        id=snapshot_id, d=direction, a=actual_direction, r=root_cause,
    )
    return pm


# ── 4. Thesis History ─────────────────────────────────────────────────────

def get_thesis_history(engine: Engine, days: int = 90) -> list[ThesisSnapshot]:
    """Return archived theses with outcomes over the lookback window.

    Args:
        engine: SQLAlchemy engine.
        days: Lookback window in days.

    Returns:
        List of ThesisSnapshot ordered by timestamp descending.
    """
    schema = _ensure_tables(engine)
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)

    with engine.connect() as conn:
        require_thesis_connection(conn, expected_schema=schema)
        rows = conn.execute(text("""
            SELECT id, timestamp, overall_direction, conviction,
                   key_drivers, risk_factors, model_states, narrative,
                   outcome, actual_market_move, scored_at, conviction_unit
            FROM thesis_snapshots
            WHERE timestamp >= :cutoff
            ORDER BY timestamp DESC
        """), {"cutoff": cutoff}).fetchall()

    snapshots = []
    for r in rows:
        snapshots.append(ThesisSnapshot(
            id=r[0],
            timestamp=r[1].isoformat() if r[1] else "",
            overall_direction=r[2],
            conviction=float(r[3]) if r[3] is not None else None,
            key_drivers=_parse_json(r[4], []),
            risk_factors=_parse_json(r[5], []),
            model_states=_parse_json(r[6], {}),
            narrative=r[7] or "",
            outcome=r[8],
            actual_market_move=float(r[9]) if r[9] is not None else None,
            scored_at=r[10].isoformat() if r[10] else None,
            conviction_unit=(r[11] if len(r) > 11 and r[11] in ("fraction", "percent") else None),
        ))

    return snapshots


# ── 5. Thesis Accuracy Stats ─────────────────────────────────────────────

def get_thesis_accuracy(engine: Engine) -> dict[str, Any]:
    """Compute thesis accuracy statistics.

    Returns:
        Dict with overall accuracy, per-model accuracy, trend over time,
        and best-condition analysis.
    """
    schema = _ensure_tables(engine)

    with engine.connect() as conn:
        # Overall accuracy last 90 days
        require_thesis_connection(conn, expected_schema=schema)
        scored = conn.execute(text("""
            SELECT outcome, COUNT(*) as cnt,
                   AVG(actual_market_move) as avg_move
            FROM thesis_snapshots
            WHERE outcome IS NOT NULL
              AND timestamp >= NOW() - INTERVAL '90 days'
            GROUP BY outcome
        """)).fetchall()

        totals = {r[0]: {"count": r[1], "avg_move": float(r[2]) if r[2] else 0.0} for r in scored}
        total_scored = sum(v["count"] for v in totals.values())
        correct_count = totals.get("correct", {}).get("count", 0)
        overall_pct = correct_count / total_scored * 100 if total_scored > 0 else 0.0

        # Per-model accuracy: which models aligned with the correct outcome most often
        model_accuracy = _compute_model_accuracy(conn)

        # Trend: accuracy in 30-day windows
        trend = _compute_accuracy_trend(conn)

        # Best conditions: conviction level vs outcome
        best_conditions = _compute_best_conditions(conn)

    return {
        "overall": {
            "accuracy_pct": round(overall_pct, 1),
            "total_scored": total_scored,
            "correct": totals.get("correct", {}).get("count", 0),
            "wrong": totals.get("wrong", {}).get("count", 0),
            "partial": totals.get("partial", {}).get("count", 0),
        },
        "per_model": model_accuracy,
        "trend": trend,
        "best_conditions": best_conditions,
    }


def _compute_model_accuracy(conn) -> list[dict]:
    """For each model stored in model_states, compute how often it matched
    the actual market direction on scored theses."""
    rows = conn.execute(text("""
        SELECT model_states, outcome, actual_market_move
        FROM thesis_snapshots
        WHERE outcome IS NOT NULL
          AND model_states IS NOT NULL
          AND timestamp >= NOW() - INTERVAL '90 days'
    """)).fetchall()

    # Accumulate per model
    model_stats: dict[str, dict] = {}
    for r in rows:
        states = _parse_json(r[0], {})
        r[1]
        actual_move = float(r[2]) if r[2] is not None else 0.0

        if actual_move > 0.5:
            actual_dir = "bullish"
        elif actual_move < -0.5:
            actual_dir = "bearish"
        else:
            actual_dir = "neutral"

        for model_name, state in states.items():
            if model_name not in model_stats:
                model_stats[model_name] = {"correct": 0, "wrong": 0, "total": 0}

            model_dir = _normalise_direction(
                state.get("direction", "neutral") if isinstance(state, dict) else "neutral"
            )
            model_stats[model_name]["total"] += 1
            if model_dir == actual_dir:
                model_stats[model_name]["correct"] += 1
            elif model_dir != "neutral":
                model_stats[model_name]["wrong"] += 1

    result = []
    for name, stats in sorted(model_stats.items(), key=lambda x: -x[1].get("correct", 0)):
        total = stats["total"]
        pct = stats["correct"] / total * 100 if total > 0 else 0.0
        result.append({
            "model": name,
            "accuracy_pct": round(pct, 1),
            "correct": stats["correct"],
            "wrong": stats["wrong"],
            "total": total,
        })

    return result


def _compute_accuracy_trend(conn) -> list[dict]:
    """Compute accuracy in 30-day rolling windows for the last 90 days."""
    rows = conn.execute(text("""
        SELECT
            DATE_TRUNC('month', timestamp) as month,
            COUNT(*) FILTER (WHERE outcome = 'correct') as correct,
            COUNT(*) FILTER (WHERE outcome = 'wrong') as wrong,
            COUNT(*) FILTER (WHERE outcome = 'partial') as partial,
            COUNT(*) as total
        FROM thesis_snapshots
        WHERE outcome IS NOT NULL
          AND timestamp >= NOW() - INTERVAL '90 days'
        GROUP BY DATE_TRUNC('month', timestamp)
        ORDER BY month
    """)).fetchall()

    trend = []
    for r in rows:
        total = r[4]
        correct = r[1]
        pct = correct / total * 100 if total > 0 else 0.0
        trend.append({
            "month": r[0].isoformat() if r[0] else "",
            "accuracy_pct": round(pct, 1),
            "correct": correct,
            "wrong": r[2],
            "partial": r[3],
            "total": total,
        })

    return trend


def _compute_best_conditions(conn) -> dict:
    """Analyse when the thesis works best — by conviction level."""
    rows = conn.execute(text("""
        SELECT conviction, outcome
        FROM thesis_snapshots
        WHERE outcome IS NOT NULL
          AND conviction IS NOT NULL
          AND timestamp >= NOW() - INTERVAL '90 days'
    """)).fetchall()

    # Bucket by conviction: low (0-0.4), medium (0.4-0.7), high (0.7-1.0)
    buckets: dict[str, dict] = {
        "low_conviction": {"correct": 0, "total": 0},
        "medium_conviction": {"correct": 0, "total": 0},
        "high_conviction": {"correct": 0, "total": 0},
    }

    for r in rows:
        conv = float(r[0]) if r[0] is not None else 0.5
        outcome = r[1]

        if conv < 0.4:
            bucket = "low_conviction"
        elif conv < 0.7:
            bucket = "medium_conviction"
        else:
            bucket = "high_conviction"

        buckets[bucket]["total"] += 1
        if outcome == "correct":
            buckets[bucket]["correct"] += 1

    for k, v in buckets.items():
        v["accuracy_pct"] = round(
            v["correct"] / v["total"] * 100 if v["total"] > 0 else 0.0, 1,
        )

    return buckets


# ── 6. Full Thesis Cycle ─────────────────────────────────────────────────

def run_thesis_cycle(engine: Engine) -> dict[str, Any]:
    """Run a full thesis tracking cycle for hermes scheduling.

    1. Snapshot current thesis (if available from flow_thesis)
    2. Score old unscored theses
    3. Generate post-mortems for wrong/partial theses
    4. Return summary report

    Args:
        engine: SQLAlchemy engine.

    Returns:
        Summary dict with snapshot_id, scoring results, postmortem count.
    """
    schema = _ensure_tables(engine)
    report: dict[str, Any] = {}

    # Freshness guard — warn if core market data is stale
    try:
        from intelligence.freshness_guard import check_freshness, log_stale_features
        core_features = [
            "sp500_close", "vix_spot", "treasury_10y", "dxy_index",
            "hy_oas_spread", "gold_futures_close",
        ]
        statuses = check_freshness(engine, core_features)
        log_stale_features(statuses, caller="thesis_tracker.run_thesis_cycle")
    except Exception as exc:
        log.warning("Freshness check failed in thesis_tracker: {e}", e=exc)

    # 1. Snapshot current thesis (try to get from flow_thesis if available)
    snapshot_id = None
    thesis_data = None
    try:
        from analysis.flow_thesis import generate_unified_thesis
        thesis_data = generate_unified_thesis(engine)
        if thesis_data:
            snapshot_id = snapshot_thesis(engine, thesis_data)
            report["snapshot_id"] = snapshot_id
    except ImportError:
        log.debug("flow_thesis not available yet — skipping snapshot")
        report["snapshot_id"] = None
        report["snapshot_note"] = "flow_thesis module not available"
    except Exception as exc:
        log.warning("Thesis snapshot failed: {e}", e=str(exc))
        report["snapshot_id"] = None
        report["snapshot_error"] = str(exc)

    # 1b. Launch deep dive in background (never blocks the cycle)
    if snapshot_id and thesis_data:
        try:
            from intelligence.deep_dive import deep_dive_async
            deep_dive_async(engine, thesis_data, snapshot_id)
            report["deep_dive"] = "launched"
        except Exception as exc:
            log.warning("Deep dive launch failed: {e}", e=str(exc))
            report["deep_dive"] = f"failed: {exc}"

    # 2. Score old theses
    score_results = score_old_theses(engine)
    report["scoring"] = score_results

    # 3. Generate post-mortems for wrong/partial theses that lack one
    postmortems_generated = 0
    if THESIS_SCORING_HELD:
        # Same hold as score_old_theses (item #16): postmortems are an
        # LLM-narrated write over outcomes the (held) scorer produces —
        # the standing "postmortem write that feeds learning" category.
        report["postmortems_held"] = True
        log.info("run_thesis_cycle: postmortem generation held (THESIS_SCORING_HELD)")
    else:
        with engine.connect() as conn:
            require_thesis_connection(conn, expected_schema=schema)
            wrong_snaps = conn.execute(text("""
                SELECT ts.id
                FROM thesis_snapshots ts
                LEFT JOIN thesis_postmortems tp ON ts.id = tp.snapshot_id
                WHERE ts.outcome IN ('wrong', 'partial')
                  AND tp.id IS NULL
                  AND ts.timestamp >= NOW() - INTERVAL '30 days'
                ORDER BY ts.timestamp DESC
                LIMIT 20
            """)).fetchall()

        for row in wrong_snaps:
            try:
                pm = generate_thesis_postmortem(engine, row[0])
                if pm:
                    postmortems_generated += 1
            except Exception as exc:
                log.warning(
                    "Post-mortem for snapshot {id} failed: {e}",
                    id=row[0], e=str(exc),
                )

    report["postmortems_generated"] = postmortems_generated

    # 4. Quick accuracy summary
    try:
        accuracy = get_thesis_accuracy(engine)
        report["accuracy"] = accuracy["overall"]
    except Exception as exc:
        log.warning("Accuracy computation failed: {e}", e=str(exc))
        report["accuracy"] = {"error": str(exc)}

    log.info(
        "Thesis cycle complete: snap={s}, scored={sc}, postmortems={pm}",
        s=snapshot_id, sc=score_results.get("correct", 0) + score_results.get("wrong", 0),
        pm=postmortems_generated,
    )
    return report


# ── Load Post-Mortems ─────────────────────────────────────────────────────

def load_thesis_postmortems(
    engine: Engine, days: int = 90,
) -> list[dict[str, Any]]:
    """Load thesis post-mortems for the API.

    Args:
        engine: SQLAlchemy engine.
        days: Lookback window.

    Returns:
        List of post-mortem dicts with snapshot context.
    """
    schema = _ensure_tables(engine)
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)

    with engine.connect() as conn:
        require_thesis_connection(conn, expected_schema=schema)
        rows = conn.execute(text("""
            SELECT tp.id, tp.snapshot_id, tp.thesis_direction,
                   tp.actual_direction, tp.models_right, tp.models_wrong,
                   tp.what_we_missed, tp.root_cause, tp.lesson,
                   tp.generated_at,
                   ts.timestamp as thesis_ts, ts.conviction,
                   ts.narrative, ts.actual_market_move
            FROM thesis_postmortems tp
            JOIN thesis_snapshots ts ON tp.snapshot_id = ts.id
            WHERE tp.generated_at >= :cutoff
            ORDER BY tp.generated_at DESC
        """), {"cutoff": cutoff}).fetchall()

    results = []
    for r in rows:
        results.append({
            "id": r[0],
            "snapshot_id": r[1],
            "thesis_direction": r[2],
            "actual_direction": r[3],
            "models_right": _parse_json(r[4], []),
            "models_wrong": _parse_json(r[5], []),
            "what_we_missed": r[6],
            "root_cause": r[7],
            "lesson": r[8],
            "generated_at": r[9].isoformat() if r[9] else "",
            "thesis_timestamp": r[10].isoformat() if r[10] else "",
            "conviction": float(r[11]) if r[11] is not None else 0.0,
            "narrative": r[12] or "",
            "actual_market_move": float(r[13]) if r[13] is not None else None,
        })

    return results


# ── Helpers ───────────────────────────────────────────────────────────────

def _parse_json(val, default=None):
    """Safely parse a JSON value that may already be a Python object."""
    if val is None:
        return default if default is not None else {}
    if isinstance(val, (dict, list)):
        return val
    try:
        return json.loads(val)
    except (json.JSONDecodeError, TypeError):
        return default if default is not None else {}


def _normalise_direction(direction: str) -> str:
    """Normalise various direction labels to bullish/bearish/neutral."""
    d = direction.lower().strip()
    if d in ("bullish", "call", "long", "up", "buy"):
        return "bullish"
    if d in ("bearish", "put", "short", "down", "sell"):
        return "bearish"
    return "neutral"


def _classify_root_cause(
    *,
    direction: str,
    actual_direction: str,
    actual_move: float,
    models_right: list[str],
    models_wrong: list[str],
    model_states: dict,
) -> str:
    """Rule-based root cause classification for a wrong thesis."""
    # If many models disagreed with the thesis direction → model_disagreement_ignored
    if len(models_right) >= 2 and len(models_right) > len(models_wrong):
        return "model_disagreement_ignored"

    # If the actual move was very large (>3%), likely external shock
    if abs(actual_move) > 3.0:
        return "external_shock"

    # If direction was right but magnitude was small → correct_but_early
    if direction == actual_direction:
        return "correct_but_early"

    # If no models predicted the actual direction → possibly bad data
    if not models_right:
        return "bad_data"

    # Default: thesis was stale
    return "thesis_outdated"


def _store_thesis_postmortem(engine: Engine, pm: ThesisPostMortem, *, expected_schema: str) -> None:
    """Persist only under the caller's explicit, previously resolved namespace."""
    from intelligence.schema_readiness import SchemaNotReady
    if not isinstance(expected_schema, str) or not expected_schema:
        raise SchemaNotReady("postmortem persistence requires an explicit namespace")
    with engine.begin() as conn:
        require_thesis_connection(conn, expected_schema=expected_schema)
        conn.execute(text("""
            INSERT INTO thesis_postmortems
                (snapshot_id, thesis_direction, actual_direction,
                 models_right, models_wrong, what_we_missed,
                 root_cause, lesson, generated_at)
            VALUES
                (:snapshot_id, :thesis_dir, :actual_dir,
                 :models_right, :models_wrong, :what_missed,
                 :root_cause, :lesson, :generated_at)
        """), {
            "snapshot_id": pm.snapshot_id,
            "thesis_dir": pm.thesis_direction,
            "actual_dir": pm.actual_direction,
            "models_right": json.dumps(pm.models_that_were_right),
            "models_wrong": json.dumps(pm.models_that_were_wrong),
            "what_missed": pm.what_we_missed,
            "root_cause": pm.root_cause,
            "lesson": pm.lesson,
            "generated_at": pm.generated_at,
        })


# ── LLM Integration ──────────────────────────────────────────────────────

def _get_llm_thesis_postmortem(
    *,
    direction: str,
    actual_direction: str,
    actual_move: float,
    key_drivers: list[str],
    risk_factors: list[str],
    model_states: dict,
    narrative: str,
    models_right: list[str],
    models_wrong: list[str],
    root_cause: str,
) -> dict[str, Any]:
    """Ask the LLM for a thesis post-mortem narrative.

    Returns a dict with keys: what_we_missed, lesson.
    Falls back to rule-based defaults if LLM is unavailable.
    """
    defaults = {
        "what_we_missed": (
            f"Thesis was {direction} but market moved {actual_direction} "
            f"({actual_move:+.2f}%). "
            f"Models that called it correctly: {', '.join(models_right) or 'none'}."
        ),
        "lesson": (
            f"Root cause: {root_cause}. "
            f"Consider re-weighting models: {', '.join(models_right)} "
            f"showed better signal."
            if models_right
            else f"Root cause: {root_cause}. Review data inputs and thesis freshness."
        ),
    }

    try:
        from llm.router import get_llm, Tier
        llm = get_llm(Tier.REASON)
        if not llm.is_available:
            return defaults
    except Exception:
        return defaults

    # Build model state summary
    model_summary = []
    for name, state in model_states.items():
        if isinstance(state, dict):
            model_summary.append(
                f"  {name}: direction={state.get('direction', '?')}, "
                f"confidence={state.get('confidence', '?')}"
            )
    model_text = "\n".join(model_summary) if model_summary else "  (no model details)"

    drivers_text = ", ".join(key_drivers) if key_drivers else "none specified"
    risks_text = ", ".join(risk_factors) if risk_factors else "none specified"

    # RAG: retrieve historical thesis outcomes and similar market conditions
    rag_context = ""
    try:
        from intelligence.rag import get_rag_context
        from db import get_engine as _get_engine
        rag_query = (
            f"thesis {direction} postmortem {root_cause} "
            f"{' '.join(models_right[:2])} {' '.join(key_drivers[:2])}"
        )
        rag_context = get_rag_context(_get_engine(), rag_query, top_k=5, max_chars=1500)
    except Exception as exc:
        log.warning("RAG context retrieval failed in thesis_tracker: {e}", e=exc)

    prompt = (
        f"You are a quantitative trading analyst reviewing a thesis post-mortem.\n\n"
        f"THESIS DIRECTION: {direction}\n"
        f"ACTUAL DIRECTION: {actual_direction} ({actual_move:+.2f}% SPY)\n"
        f"ROOT CAUSE: {root_cause}\n\n"
    )
    if rag_context:
        prompt += f"{rag_context}\n"
    # Intelligence context: recent kill postmortems for pattern awareness
    try:
        from intelligence.context_provider import get_recent_postmortems
        from db import get_engine as _get_engine
        pm_context = get_recent_postmortems(_get_engine(), days=90, limit=5)
        if pm_context:
            prompt += f"\n{pm_context}\n\n"
    except Exception:
        pass
    prompt += (
        f"NARRATIVE AT TIME:\n{narrative[:800]}\n\n"
        f"KEY DRIVERS: {drivers_text}\n"
        f"RISK FACTORS: {risks_text}\n\n"
        f"MODEL STATES:\n{model_text}\n\n"
        f"MODELS THAT WERE RIGHT: {', '.join(models_right) or 'none'}\n"
        f"MODELS THAT WERE WRONG: {', '.join(models_wrong) or 'none'}\n\n"
        f"Provide:\n"
        f"1. What we missed — reference similar past thesis failures if available (2-3 sentences)\n"
        f"2. Actionable lesson (1-2 sentences)\n\n"
        f"Score thesis quality based on whether it identified a specific LEVER "
        f"(actor + valve) vs. merely described CONDITIONS. A thesis built on "
        f"conditions alone scores lower.\n\n"
        f"Format as:\n"
        f"MISSED: ...\n"
        f"LESSON: ..."
    )

    try:
        response = llm.generate(
            prompt=prompt,
            system="Rate thesis: CORRECT/PARTIAL/WRONG. Was confidence calibrated to outcome? Did the thesis identify a specific LEVER (actor + action + valve) or only CONDITIONS (volume, sentiment, volatility)? Lever-based theses score higher. What data would have changed the call? Label each finding confirmed/derived/estimated.",
            temperature=0.3,
        )

        if not response:
            return defaults

        result = dict(defaults)
        for line in response.strip().split("\n"):
            line = line.strip()
            if line.upper().startswith("MISSED:"):
                result["what_we_missed"] = line[7:].strip()
            elif line.upper().startswith("LESSON:"):
                result["lesson"] = line[7:].strip()

        return result

    except Exception as exc:
        log.debug("LLM thesis post-mortem failed: {e}", e=str(exc))
        return defaults
