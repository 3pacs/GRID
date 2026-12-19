"""
GRID — Options recommendation outcome tracker and self-improvement loop.

Tracks how past options recommendations performed, computes signal-level
attribution scores, and feeds learnings back to update scanner weights.

Pipeline:
  1. Score expired recommendations — compare predicted vs actual P&L
  2. Compute signal scores — which of the 7 scanner signals predict winners?
  3. Update scanner weights — amplify winning signals, dampen losers
  4. Generate improvement report — rule-based or LLM-assisted analysis

Designed to be called by hermes_operator on a recurring schedule.
"""

from __future__ import annotations

import json
import math
from datetime import date, datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

from evaluation.prices import (
    COMPLETED_CLOSE,
    DAILY_SIGNAL_SPOT,
    session_close,
    session_has_closed,
    session_on_or_before,
)
from evaluation.realized_outcomes import REASON_NO_PRICE, STATUS_PENDING, STATUS_VERDICT
from store.options_provenance import VISIBLE_DAILY_SIGNALS, VISIBLE_SNAPSHOTS, visible_sql


# ── Constants ──────────────────────────────────────────────────────────

# The 7 scanner signals from discovery/options_scanner.py
SCANNER_SIGNALS = [
    "pcr",
    "iv_skew",
    "max_pain_div",
    "term_structure",
    "oi_concentration",
    "iv_percentile",
    "gamma_squeeze",
]

# Default weights (all equal) — used when scanner_weights table is empty
DEFAULT_WEIGHTS = {s: 1.0 for s in SCANNER_SIGNALS}

# Weight evolution parameters
_MIN_WEIGHT = 0.1
_MAX_WEIGHT = 3.0
_LEARNING_RATE = 0.15
_MIN_SCORED_FOR_UPDATE = 5  # need at least N scored recs using a signal


# ── Market date and settlement basis (#1583) ───────────────────────────

_NY = ZoneInfo("America/New_York")

# What an expired recommendation settled on (``options_recommendations.settle_basis``).
# The settled close of the expiry session under the live grading rule
# (``evaluation/realized_outcomes.py``) is the price; the other three are the old
# chain, used only when no settled close exists after SETTLE_CLOSE_GRACE_DAYS.
SETTLE_BASIS_CLOSE = "settled_close"
# The newest visible options_daily_signals spot within the settle gap: often the expiry day's last
# capture (intraday, not the close), but it can be an earlier visible day (see the 2026-12-09 OPEN
# entry in .coordination.md).
SETTLE_BASIS_CAPTURE = "options_capture"
SETTLE_BASIS_RAW_CLOSE = "raw_close_window"     # raw_series YF close within the settle gap, may be an earlier day
SETTLE_BASIS_YFINANCE = "yfinance_download"     # live yfinance close within the settle gap
SETTLE_BASES = (SETTLE_BASIS_CLOSE, SETTLE_BASIS_CAPTURE, SETTLE_BASIS_RAW_CLOSE, SETTLE_BASIS_YFINANCE)
# Same grace the oracle grader gives a missing close before it becomes No data.
SETTLE_CLOSE_GRACE_DAYS = 4


def market_date(now: datetime | None = None) -> date:
    """The New York market date at ``now`` (default: the current instant).

    The scorer's "before today" and the portfolio reader's open count both use
    it (#1583), so a recommendation is open through its expiry date and
    settleable from the next New York date, whatever the server's time zone.
    A naive ``now`` is UTC.
    """
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    return now.astimezone(_NY).date()


# ── Table setup ────────────────────────────────────────────────────────

def _ensure_scanner_weights_table(engine: Engine) -> None:
    """Create the scanner_weights table if it doesn't exist."""
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS scanner_weights (
                id          SERIAL PRIMARY KEY,
                signal_name TEXT NOT NULL,
                weight      NUMERIC NOT NULL DEFAULT 1.0,
                updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                reason      TEXT
            )
        """))
        conn.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_scanner_weights_signal
                ON scanner_weights (signal_name, updated_at DESC)
        """))


# ── 1. Score expired recommendations ──────────────────────────────────

# Why a recommendation cannot be scored. The row keeps ``outcome`` and
# ``actual_return`` NULL (missing stays missing, #1583) and is retried on
# the next cycle, so a price that arrives later still scores it.
UNPRICED_NO_ENTRY = "entry premium missing"
UNPRICED_NO_STRIKE = "strike missing"
UNPRICED_NO_DIRECTION = "direction is not CALL or PUT"
UNPRICED_NO_SETTLE = "no underlying price at expiry"
# The oracle grader refused the expiry session's close (final; never priced by the fallback).
UNPRICED_SETTLE_REFUSED = "settled close refused"
# No settled close, and a split since the recommendation was generated: the fallback prices are as
# stored, not on the strike's share basis.
UNPRICED_SPLIT_SINCE_GENERATION = "split since generation, no settled close"


def _finite_positive(value: Any) -> float | None:
    """``value`` as a float when it is finite and > 0, else None."""
    if value is None or isinstance(value, bool):
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) and f > 0 else None


def _contract_unpriced_reason(direction: Any, strike: Any, entry: Any) -> str | None:
    """Why the recommendation's own fields cannot be scored, or None."""
    if _finite_positive(entry) is None:
        return UNPRICED_NO_ENTRY
    if _finite_positive(strike) is None:
        return UNPRICED_NO_STRIKE
    if direction not in ("CALL", "PUT"):
        return UNPRICED_NO_DIRECTION
    return None


def score_option_at_expiry(
    direction: Any, strike: Any, entry: Any, settle_price: Any,
) -> dict[str, Any]:
    """Score one long option held to expiry. Pure.

    Returns ``{"status": "SCORED", "outcome", "return", "intrinsic"}`` or
    ``{"status": "UNPRICED", "reason"}``. A missing, zero, negative or
    non-finite premium, strike or settlement price, or a direction other
    than CALL/PUT, is UNPRICED: no return and no WIN/LOSS/EXPIRED label is
    made up for it. ``return`` is (intrinsic - entry) / entry, a fraction
    (-1.0 = the premium is gone).
    """
    why = _contract_unpriced_reason(direction, strike, entry)
    if why is not None:
        return {"status": "UNPRICED", "reason": why}
    entry_f = float(entry)
    strike_f = float(strike)
    settle_f = _finite_positive(settle_price)
    if settle_f is None:
        return {"status": "UNPRICED", "reason": UNPRICED_NO_SETTLE}

    if direction == "CALL":
        intrinsic = max(0.0, settle_f - strike_f)
    else:
        intrinsic = max(0.0, strike_f - settle_f)
    actual_return = (intrinsic - entry_f) / entry_f
    if intrinsic <= 0:
        outcome = "EXPIRED"
    elif actual_return > 0:
        outcome = "WIN"
    else:
        outcome = "LOSS"
    return {"status": "SCORED", "outcome": outcome, "return": actual_return,
            "intrinsic": intrinsic}


def score_expired_recommendations(engine: Engine, now: datetime | None = None) -> dict[str, Any]:
    """Score all recommendations whose expiry day is over but outcome is NULL.

    Only expiries before the New York market date are scored (#1583,
    :func:`market_date`): on the expiry day itself the newest price can be
    the previous session or an intraday capture, and a scored row is never
    revisited. Same rule as the digest scorer (``expiry < as_of``); the
    portfolio's open count is its complement (``expiry >= market date``).

    For each expired recommendation:
      - Settle on the expiry session's settled close under the live grading
        rule (:func:`_settled_close_at_expiry`), on the share basis of the day
        the recommendation was generated. ``settle_basis = settled_close``.
      - With no settled close yet, wait (``awaiting_close``) until
        SETTLE_CLOSE_GRACE_DAYS after the session settled; then, only when
        there is simply no close (``no_price``) and no split since generation,
        fall back to :func:`_get_price_at_date` and record which leg priced it
        (``options_capture``, ``raw_close_window`` or ``yfinance_download``).
        A close the grader refuses (sources disagree, no Tiingo anchor, a split
        on an instrument that cannot split, generated after the session closed)
        stays unpriced, as the grader's No data does. A settled-close read that
        fails is not a missing close: the row waits (``settle_read_failed``)
        and is never scored on the fallback for it.
      - ``score_option_at_expiry``: WIN / LOSS / EXPIRED and the return
        relative to entry_price.
      - Update the DB row with outcome, actual_return, closed_at, settle_basis.

    A recommendation that cannot be priced (``score_option_at_expiry``
    UNPRICED) is not written: ``outcome`` and ``actual_return`` stay NULL.
    It is counted in ``unpriced`` and ``unpriced_reasons``. Those counts are
    the rows still unpriced on this run, not new ones: an unpriced row is
    counted again on every run until it can be scored.

    Returns:
        dict with keys: scored, wins, losses, expired, total_pnl, unpriced,
        unpriced_reasons, awaiting_close, settle_read_failed, settle_basis
        (count of scored rows per basis)
    """
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:  # a naive instant is UTC, as in market_date
        now = now.replace(tzinfo=timezone.utc)
    today = market_date(now)
    summary: dict[str, Any] = {
        "scored": 0, "wins": 0, "losses": 0, "expired": 0, "total_pnl": 0.0,
        "unpriced": 0, "unpriced_reasons": {},
        "awaiting_close": 0, "settle_read_failed": 0, "settle_basis": {},
    }

    def _unpriced(rec_id: Any, reason: str) -> None:
        summary["unpriced"] += 1
        summary["unpriced_reasons"][reason] = summary["unpriced_reasons"].get(reason, 0) + 1
        log.debug("Not scoring rec {id}: {why}", id=rec_id, why=reason)

    # Read the rows, then settle each in its own short transaction: the settled-close
    # reads use their own connections and the yfinance leg is a network call.
    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT id, ticker, direction, strike, expiry,
                   entry_price, target_price, stop_loss, generated_at
            FROM options_recommendations
            WHERE expiry < :today AND outcome IS NULL
            ORDER BY expiry
        """), {"today": today}).fetchall()

    if not rows:
        log.info("No expired recommendations to score")
        return summary

    log.info("Scoring {n} expired recommendations", n=len(rows))

    for r in rows:
        rec_id, ticker, direction, strike, expiry, entry_price, target_price, stop_loss, generated_at = r

        # Refuse on the recommendation's own fields before any price read.
        why = _contract_unpriced_reason(direction, strike, entry_price)
        if why is not None:
            _unpriced(rec_id, why)
            continue

        try:
            settle = _settled_close_at_expiry(engine, ticker, expiry, generated_at, now)
        except Exception as exc:  # a failed read is not a missing close: never fall back on it
            summary["settle_read_failed"] += 1
            log.warning("Settled close read failed for rec {id}: {t}: {e}",
                        id=rec_id, t=type(exc).__name__, e=str(exc)[:200])
            continue
        if settle.status == STATUS_VERDICT:
            actual_price, basis = settle.price, SETTLE_BASIS_CLOSE
        elif settle.status == STATUS_PENDING:
            summary["awaiting_close"] += 1
            continue
        elif settle.reason != REASON_NO_PRICE:
            # The grader refused the session's close (sources disagree, no Tiingo close
            # establishes the split basis, a split on an instrument that cannot split, or
            # generated after the session closed): final, never priced by the fallback.
            _unpriced(rec_id, f"{UNPRICED_SETTLE_REFUSED}: {settle.reason}")
            continue
        elif settle.split_since_basis:
            # The fallback legs are as stored, not on the strike's share basis.
            _unpriced(rec_id, UNPRICED_SPLIT_SINCE_GENERATION)
            continue
        else:
            fallback = _get_price_at_date(engine, ticker, expiry)
            actual_price, basis = fallback if fallback is not None else (None, None)
        result = score_option_at_expiry(direction, strike, entry_price, actual_price)
        if result["status"] == "UNPRICED":
            _unpriced(rec_id, result["reason"])
            continue

        outcome = result["outcome"]
        actual_return = result["return"]
        with engine.begin() as conn:
            written = conn.execute(text("""
                UPDATE options_recommendations
                SET outcome       = :outcome,
                    actual_return = :actual_return,
                    closed_at     = :closed_at,
                    settle_basis  = :settle_basis
                WHERE id = :id AND outcome IS NULL
            """), {
                "outcome": outcome,
                "actual_return": round(actual_return, 6),
                "closed_at": datetime.now(timezone.utc),
                "settle_basis": basis,
                "id": rec_id,
            }).rowcount
        if written == 0:  # scored by another run since the read: not counted twice
            continue
        summary[{"WIN": "wins", "LOSS": "losses", "EXPIRED": "expired"}[outcome]] += 1
        summary["total_pnl"] += actual_return
        summary["scored"] += 1
        summary["settle_basis"][basis] = summary["settle_basis"].get(basis, 0) + 1

    summary["total_pnl"] = round(summary["total_pnl"], 4)

    log.info(
        "Scored {s} recommendations: {w}W / {l}L / {e}E  |  Total P&L: {p:+.2%}"
        "  |  not scored, no price: {u} {why}  |  awaiting a settled close: {a}"
        "  |  settled-close read failed: {f}  |  basis: {b}",
        s=summary["scored"], w=summary["wins"],
        l=summary["losses"], e=summary["expired"],
        p=summary["total_pnl"], u=summary["unpriced"], why=summary["unpriced_reasons"],
        a=summary["awaiting_close"], f=summary["settle_read_failed"], b=summary["settle_basis"],
    )

    return summary


# ── 2. Compute signal scores ──────────────────────────────────────────

def compute_signal_scores(engine: Engine) -> dict[str, Any]:
    """Compute per-signal win rates and contribution metrics.

    For each of the 7 scanner signals, query all scored recommendations
    that had that signal active (score >= 3 in sanity_status signals),
    then compute:
      - win_rate: fraction of WIN outcomes when signal was present
      - avg_return: mean actual_return when signal was present
      - contribution: avg_return for winners minus avg_return for losers

    A recommendation with no finite ``actual_return`` is left out and
    counted in ``unpriced``; it is never averaged in as a 0% return
    (#1583). A statistic with no input is None, not 0.0: ``win_rate`` and
    ``avg_return`` when ``count`` is 0, ``contribution`` unless there is at
    least one winner and one loser.

    Returns:
        dict mapping signal_name -> {win_rate, avg_return, count,
        contribution, winners, losers, unpriced}
    """
    signal_scores: dict[str, dict[str, Any]] = {}

    with engine.connect() as conn:
        # Load all scored recommendations with their sanity_status (contains signals)
        rows = conn.execute(text("""
            SELECT id, ticker, direction, outcome, actual_return, sanity_status,
                   confidence, thesis
            FROM options_recommendations
            WHERE outcome IS NOT NULL
            ORDER BY closed_at DESC
        """)).fetchall()

    if not rows:
        log.info("No scored recommendations for signal analysis")
        return {}

    # Build per-signal buckets
    for signal_name in SCANNER_SIGNALS:
        wins: list[float] = []
        losses: list[float] = []
        all_returns: list[float] = []
        unpriced = 0

        for r in rows:
            rec_id, ticker, direction, outcome, actual_return, sanity_status, conf, thesis = r

            # Check if this signal was active in the recommendation
            # The sanity_status JSONB may contain signal info, or we check thesis text
            signal_active = _signal_was_active(signal_name, sanity_status, thesis)
            if not signal_active:
                continue

            ret = _finite_or_none(actual_return)
            if ret is None:
                unpriced += 1
                continue
            all_returns.append(ret)

            if outcome == "WIN":
                wins.append(ret)
            else:
                losses.append(ret)

        total = len(all_returns)
        if total == 0:
            signal_scores[signal_name] = {
                "win_rate": None, "avg_return": None, "count": 0,
                "contribution": None, "winners": 0, "losers": 0,
                "unpriced": unpriced,
            }
            continue

        win_rate = len(wins) / total
        avg_return = sum(all_returns) / total
        # Winners minus losers needs both sides; a missing side is not a 0% mean.
        contribution = (
            sum(wins) / len(wins) - sum(losses) / len(losses)
            if wins and losses else None
        )  # positive = signal helps

        signal_scores[signal_name] = {
            "win_rate": round(win_rate, 4),
            "avg_return": round(avg_return, 4),
            "count": total,
            "contribution": round(contribution, 4) if contribution is not None else None,
            "winners": len(wins),
            "losers": len(losses),
            "unpriced": unpriced,
        }

    # Rank by contribution; a signal with no measured contribution ranks last.
    ranked = sorted(
        signal_scores.items(),
        key=lambda x: (x[1]["contribution"] is not None, x[1]["contribution"] or 0.0),
        reverse=True,
    )
    log.info(
        "Signal scores computed for {n} signals across {t} scored recommendations",
        n=len(signal_scores), t=len(rows),
    )
    for rank, (name, scores) in enumerate(ranked, 1):
        log.debug("  #{r} {s}: {line}", r=rank, s=name, line=_signal_line(scores))

    return dict(ranked)


# ── 3. Generate improvement report ────────────────────────────────────

def generate_improvement_report(engine: Engine) -> str:
    """Generate a self-improvement report from the last 30 days of outcomes.

    Attempts LLM analysis via llamacpp; falls back to rule-based report.

    Returns:
        str: The improvement report text.
    """
    cutoff = date.today() - timedelta(days=30)

    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT ticker, direction, strike, expiry, entry_price,
                   target_price, outcome, actual_return, confidence,
                   generated_at, closed_at
            FROM options_recommendations
            WHERE outcome IS NOT NULL AND closed_at >= :cutoff
            ORDER BY closed_at DESC
        """), {"cutoff": cutoff}).fetchall()

    if not rows:
        return "No scored recommendations in the last 30 days. Nothing to report."

    # Aggregate stats
    outcomes = [r[6] for r in rows]
    returns = [v for v in (_finite_or_none(r[7]) for r in rows) if v is not None]
    no_return = len(rows) - len(returns)

    total = len(outcomes)
    wins = outcomes.count("WIN")
    losses = outcomes.count("LOSS")
    expired = outcomes.count("EXPIRED")
    win_rate = wins / total if total > 0 else 0.0
    # No finite return in the window: the average is unknown, not 0%.
    avg_return = sum(returns) / len(returns) if returns else None

    # Per-ticker breakdown
    ticker_stats: dict[str, dict[str, Any]] = {}
    for r in rows:
        t = r[0]
        if t not in ticker_stats:
            ticker_stats[t] = {"wins": 0, "losses": 0, "expired": 0, "returns": []}
        if r[6] == "WIN":
            ticker_stats[t]["wins"] += 1
        elif r[6] == "LOSS":
            ticker_stats[t]["losses"] += 1
        else:
            ticker_stats[t]["expired"] += 1
        ret = _finite_or_none(r[7])
        if ret is not None:
            ticker_stats[t]["returns"].append(ret)

    # Best/worst tickers, among tickers with at least one finite return
    ticker_perf = {
        t: sum(s["returns"]) / len(s["returns"])
        for t, s in ticker_stats.items() if s["returns"]
    }
    best_ticker = max(ticker_perf, key=ticker_perf.get) if ticker_perf else "N/A"  # type: ignore[arg-type]
    worst_ticker = min(ticker_perf, key=ticker_perf.get) if ticker_perf else "N/A"  # type: ignore[arg-type]

    # Signal scores for the report
    signal_scores = compute_signal_scores(engine)
    # Best/worst only among signals with a measured contribution (ranked order).
    measured = [n for n, s in signal_scores.items() if s.get("contribution") is not None]
    best_signal = measured[0] if measured else "N/A"
    worst_signal = measured[-1] if measured else "N/A"

    # Per-direction breakdown
    call_wins = sum(1 for r in rows if r[1] == "CALL" and r[6] == "WIN")
    call_total = sum(1 for r in rows if r[1] == "CALL")
    put_wins = sum(1 for r in rows if r[1] == "PUT" and r[6] == "WIN")
    put_total = sum(1 for r in rows if r[1] == "PUT")

    # Try LLM analysis
    llm_insight = _get_llm_improvement_analysis(rows, signal_scores)

    # Build report
    lines = [
        "═══════════════════════════════════════════════════════════",
        "  GRID Options Tracker — 30-Day Improvement Report",
        "═══════════════════════════════════════════════════════════",
        "",
        f"Period:          Last 30 days ({cutoff} to {date.today()})",
        f"Total scored:    {total}",
        f"Win rate:        {win_rate:.1%}  ({wins}W / {losses}L / {expired}E)",
        f"Avg return:      {_pct(avg_return)}"
        + (f"  ({no_return} scored without a return, left out)" if no_return else ""),
        "",
        "── Direction Breakdown ──",
        f"  CALL:  {call_wins}/{call_total} wins ({call_wins / call_total:.1%})" if call_total else "  CALL:  no data",
        f"  PUT:   {put_wins}/{put_total} wins ({put_wins / put_total:.1%})" if put_total else "  PUT:   no data",
        "",
        "── Signal Performance (ranked by contribution) ──",
    ]

    for name, scores in signal_scores.items():
        lines.append(f"  {name:20s}  {_signal_line(scores)}")

    lines.extend([
        "",
        f"Best signal:     {best_signal}",
        f"Worst signal:    {worst_signal}",
        f"Best ticker:     {best_ticker} (avg {_pct(ticker_perf.get(best_ticker))})",
        f"Worst ticker:    {worst_ticker} (avg {_pct(ticker_perf.get(worst_ticker))})",
        "",
    ])

    if llm_insight:
        lines.extend([
            "── LLM Analysis ──",
            llm_insight,
            "",
        ])

    lines.extend([
        "── Recommendations ──",
    ])

    # Rule-based recommendations
    if win_rate < 0.4:
        lines.append("  [!] Win rate below 40% — consider raising min_score threshold.")
    if expired > total * 0.3:
        lines.append("  [!] >30% expired worthless — strikes may be too far OTM.")
    if measured:
        if signal_scores[best_signal]["contribution"] > 0.05:
            lines.append(f"  [+] Signal '{best_signal}' is a strong winner — increase its weight.")
        if signal_scores[worst_signal]["contribution"] < -0.02:
            lines.append(f"  [-] Signal '{worst_signal}' is a net detractor — reduce its weight.")
    if call_total > 0 and put_total > 0:
        call_wr = call_wins / call_total
        put_wr = put_wins / put_total
        if abs(call_wr - put_wr) > 0.2:
            better = "CALL" if call_wr > put_wr else "PUT"
            lines.append(f"  [~] {better} direction significantly outperforms — check directional bias.")

    lines.append("")
    lines.append("═══════════════════════════════════════════════════════════")

    report = "\n".join(lines)
    log.info("Improvement report generated ({n} lines)", n=len(lines))
    return report


# ── 4. Update scanner weights ─────────────────────────────────────────

def update_scanner_weights(
    engine: Engine, signal_scores: dict[str, Any],
) -> dict[str, Any]:
    """Update scanner signal weights based on observed performance.

    Amplifies signals that correlate with winning trades; dampens losers.
    Stores the new weights in the scanner_weights table.

    Args:
        engine: SQLAlchemy engine.
        signal_scores: Output of compute_signal_scores().

    Returns:
        dict with old_weights and new_weights mappings.
    """
    _ensure_scanner_weights_table(engine)

    # Load current weights
    old_weights = _load_current_weights(engine)

    new_weights: dict[str, float] = {}
    reasons: dict[str, str] = {}

    for signal_name in SCANNER_SIGNALS:
        current_w = old_weights.get(signal_name, 1.0)
        scores = signal_scores.get(signal_name, {})
        count = scores.get("count", 0)

        if count < _MIN_SCORED_FOR_UPDATE:
            # Not enough data — keep current weight
            new_weights[signal_name] = current_w
            reasons[signal_name] = f"insufficient data (n={count})"
            continue

        win_rate = scores.get("win_rate")
        contribution = scores.get("contribution")
        if win_rate is None or contribution is None:
            # No measured contribution (only winners or only losers): keep the weight.
            new_weights[signal_name] = current_w
            reasons[signal_name] = f"no measured contribution (n={count})"
            continue

        # Target weight based on performance:
        # win_rate 0.5 + positive contribution → weight > 1.0
        # win_rate < 0.5 + negative contribution → weight < 1.0
        target = 0.5 + win_rate + contribution
        target = max(_MIN_WEIGHT, min(_MAX_WEIGHT, target))

        # Smooth update via learning rate
        new_w = current_w + _LEARNING_RATE * (target - current_w)
        new_w = round(max(_MIN_WEIGHT, min(_MAX_WEIGHT, new_w)), 4)

        new_weights[signal_name] = new_w
        direction = "up" if new_w > current_w else "down" if new_w < current_w else "unchanged"
        reasons[signal_name] = (
            f"win_rate={win_rate:.2%}, contribution={contribution:+.4f}, "
            f"weight {direction}: {current_w:.4f} -> {new_w:.4f}"
        )

    # Persist new weights
    with engine.begin() as conn:
        for signal_name, weight in new_weights.items():
            conn.execute(text("""
                INSERT INTO scanner_weights (signal_name, weight, updated_at, reason)
                VALUES (:signal, :weight, NOW(), :reason)
            """), {
                "signal": signal_name,
                "weight": weight,
                "reason": reasons.get(signal_name, ""),
            })

    log.info("Scanner weights updated: {w}", w=new_weights)
    for name in SCANNER_SIGNALS:
        old_w = old_weights.get(name, 1.0)
        new_w = new_weights.get(name, 1.0)
        if old_w != new_w:
            log.debug(
                "  {s}: {o:.4f} → {n:.4f} ({r})",
                s=name, o=old_w, n=new_w, r=reasons.get(name, ""),
            )

    return {
        "old_weights": old_weights,
        "new_weights": new_weights,
        "reasons": reasons,
    }


# ── 5. Run full improvement cycle ─────────────────────────────────────

def run_improvement_cycle(engine: Engine) -> dict[str, Any]:
    """Orchestrate the full outcome tracking and self-improvement loop.

    Steps:
      1. Score all expired recommendations
      2. Compute per-signal attribution scores
      3. Update scanner weights based on performance
      4. Generate human-readable improvement report

    Designed to be called by hermes_operator on a schedule.

    Returns:
        dict with scoring_summary, signal_scores, weight_update, report
    """
    log.info("═══ Options Improvement Cycle Starting ═══")

    # 1. Score expired recommendations
    scoring_summary = score_expired_recommendations(engine)

    # 2. Compute signal-level attribution
    signal_scores = compute_signal_scores(engine)

    # 3. Update scanner weights
    weight_update: dict[str, Any] = {}
    if signal_scores:
        weight_update = update_scanner_weights(engine, signal_scores)
    else:
        log.info("No signal scores available — skipping weight update")

    # 4. Generate improvement report
    report = generate_improvement_report(engine)

    result = {
        "scoring_summary": scoring_summary,
        "signal_scores": signal_scores,
        "weight_update": weight_update,
        "report": report,
    }

    log.info(
        "═══ Options Improvement Cycle Complete — "
        "scored={s}, signals={g}, weights_updated={w} ═══",
        s=scoring_summary.get("scored", 0),
        g=len(signal_scores),
        w=len(weight_update.get("new_weights", {})),
    )

    return result


# ── Internal helpers ───────────────────────────────────────────────────

def _finite_or_none(value: Any) -> float | None:
    """``value`` as a float when it is a finite number, else None."""
    if value is None or isinstance(value, bool):
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _pct(value: float | None) -> str:
    """Signed percent, or "n/a" for a missing value (never "+0.00%")."""
    return "n/a" if value is None else f"{value:+.2%}"


def _signal_line(scores: dict[str, Any]) -> str:
    """One signal's scores as text; a missing statistic reads "n/a"."""
    wr = scores.get("win_rate")
    c = scores.get("contribution")
    line = (
        f"win_rate={'n/a' if wr is None else f'{wr:.1%}'}  "
        f"avg_ret={_pct(scores.get('avg_return'))}  "
        f"contribution={'n/a' if c is None else f'{c:+.4f}'}  "
        f"n={scores.get('count', 0)}"
    )
    if scores.get("unpriced"):
        line += f"  (no return: {scores['unpriced']})"
    return line


def _settled_close_at_expiry(
    engine: Engine, ticker: str, expiry: date, generated_at: Any, now: datetime,
) -> Any:
    """The expiry session's settled close as the oracle grader reads it (an ``ExpiryClose``).

    ``realized_outcomes.expiry_close`` under ``LIVE_RULE`` at ``now``: the
    expiry date's session (or the last session before a non-trading expiry),
    settled vintages only, Tiingo-anchored, sources agreeing, nothing after the
    session; the price on the share basis of the New York date the
    recommendation was generated (the basis of its strike). Status VERDICT
    carries the price; PENDING means no close yet within the grace; NO_DATA
    names why (a refusal such as ``sources_disagree`` is final). Read errors
    propagate.
    """
    from evaluation import realized_outcomes as ro  # module object for the rule and the market

    with engine.connect() as conn:
        return ro.expiry_close(ro.PostgresSettledMarket(conn), ticker, expiry, created_at=generated_at,
                               now=now, rule=ro.LIVE_RULE, grace_days=SETTLE_CLOSE_GRACE_DAYS)


def _get_price_at_date(engine: Engine, ticker: str, target_date: date) -> tuple[float, str] | None:
    """The fallback settle price for a ticker at or shortly before a date, with its basis.

    Used only when no settled close exists after the grace period
    (:func:`_settled_close_at_expiry`). Checks (in order):
      1. options_daily_signals.spot_price (``options_capture``: the newest
         visible spot within the gap; often the expiry day's last capture,
         intraday and not the official close, but it can be an earlier day)
      2. raw_series with YF close data (``raw_close_window``)
      3. Live yfinance fetch, last resort (``yfinance_download``)

    Known limit: a Yahoo close (leg 2 pulled after a later split, or leg 3) is
    adjusted for splits up to its pull, so a split after the session can move
    it off the strike's basis. The scorer blocks only splits between generation
    and the session (``ExpiryClose.split_since_basis``).

    Each source is bounded to [target_date - _SETTLE_MAX_GAP_DAYS, target_date]
    (#1583): a ticker whose data stopped weeks earlier would otherwise
    "settle" at its old price, which scores a stale price as a real outcome.

    Returns:
        ``(price, basis)`` or None if unavailable.
    """
    lo = target_date - timedelta(days=_SETTLE_MAX_GAP_DAYS)
    with engine.connect() as conn:
        # 1. Try options_daily_signals
        row = conn.execute(visible_sql("""
            SELECT spot_price FROM """ + VISIBLE_DAILY_SIGNALS + """ ods
            WHERE ticker = :t AND signal_date <= :d AND signal_date >= :lo
              AND spot_price > 0
            ORDER BY signal_date DESC LIMIT 1
        """), {"t": ticker, "d": target_date, "lo": lo}).fetchone()
        if row:
            return float(row[0]), SETTLE_BASIS_CAPTURE

        # 2. Try raw_series (yfinance close)
        row = conn.execute(text("""
            SELECT value FROM raw_series
            WHERE series_id = :sid AND obs_date <= :d AND obs_date >= :lo
              AND pull_status = 'SUCCESS'
            ORDER BY obs_date DESC, pull_timestamp DESC LIMIT 1
        """), {"sid": f"YF:{ticker}:close", "d": target_date, "lo": lo}).fetchone()
        if row:
            return float(row[0]), SETTLE_BASIS_RAW_CLOSE

    # 3. Last resort: live yfinance
    price = _fetch_yfinance_price(ticker, target_date)
    return None if price is None else (price, SETTLE_BASIS_YFINANCE)


def _fetch_yfinance_price(ticker: str, target_date: date) -> float | None:
    """Fetch closing price from yfinance as a last resort.

    Gracefully returns None if yfinance is unavailable.
    """
    try:
        import yfinance as yf

        end = target_date + timedelta(days=5)  # buffer for weekends/holidays
        start = target_date - timedelta(days=5)
        # auto_adjust=False: the price this returns is compared against an
        # option *strike* to compute intrinsic value (see
        # score_expired_recommendations). Strikes are raw, unadjusted prices,
        # and the two earlier legs of this chain (options_daily_signals.
        # spot_price and raw_series "YF:{ticker}:close") are raw too. A
        # dividend-back-adjusted close understates CALL intrinsic and
        # overstates PUT intrinsic against the same strike.
        df = yf.download(
            ticker, start=str(start), end=str(end), progress=False,
            auto_adjust=False,
        )
        if df.empty:
            return None
        # The closest date <= target_date, within the settle gap. Nothing after
        # target_date is used: a post-expiry close is not the expiry price (#1583).
        dates = df.index.date  # type: ignore[union-attr]
        lo = target_date - timedelta(days=_SETTLE_MAX_GAP_DAYS)
        valid = df[(dates <= target_date) & (dates >= lo)]
        if valid.empty:
            return None
        close_col = "Close"
        if close_col not in valid.columns:
            return None
        return float(valid[close_col].iloc[-1])
    except Exception as exc:
        log.debug("yfinance fallback failed for {t}: {e}", t=ticker, e=str(exc))
        return None


def _signal_was_active(
    signal_name: str,
    sanity_status: Any,
    thesis: str | None,
) -> bool:
    """Determine if a scanner signal was active for a recommendation.

    Checks the sanity_status JSONB (which may contain signal data from
    the scanner) and the thesis text for signal name mentions.
    """
    # Check sanity_status if it's a dict or JSON string
    if sanity_status:
        status = sanity_status
        if isinstance(status, str):
            try:
                status = json.loads(status)
            except (json.JSONDecodeError, TypeError):
                status = {}

        if isinstance(status, dict):
            # Check for signal info in sanity status (scanner embeds signal data)
            for key, val in status.items():
                if signal_name in str(key).lower() or signal_name in str(val).lower():
                    return True

    # Fall back to checking the thesis text
    if thesis and signal_name.replace("_", " ") in thesis.lower():
        return True
    if thesis and signal_name in thesis.lower():
        return True

    # For broad attribution: assume all signals contributed unless
    # we have explicit evidence they didn't. This avoids under-counting
    # when signal metadata isn't persisted in sanity_status.
    # Once we have richer signal logging, tighten this heuristic.
    return True


def _load_current_weights(engine: Engine) -> dict[str, float]:
    """Load the most recent weight for each scanner signal.

    Returns DEFAULT_WEIGHTS if no weights have been stored yet.
    """
    _ensure_scanner_weights_table(engine)
    weights: dict[str, float] = {}

    with engine.connect() as conn:
        for signal_name in SCANNER_SIGNALS:
            row = conn.execute(text("""
                SELECT weight FROM scanner_weights
                WHERE signal_name = :s
                ORDER BY updated_at DESC
                LIMIT 1
            """), {"s": signal_name}).fetchone()
            if row:
                weights[signal_name] = float(row[0])

    if not weights:
        return dict(DEFAULT_WEIGHTS)

    # Fill any missing signals with default
    for s in SCANNER_SIGNALS:
        if s not in weights:
            weights[s] = 1.0

    return weights


def _get_llm_improvement_analysis(
    rows: list[Any],
    signal_scores: dict[str, Any],
) -> str | None:
    """Ask the LLM for pattern analysis on recommendation outcomes.

    Returns None if LLM is unavailable (graceful degradation).
    """
    try:
        from llm.router import get_llm, Tier

        llm = get_llm(Tier.REASON)
        if not llm.is_available:
            return None
    except Exception:
        return None

    # Build a concise data summary for the LLM
    total = len(rows)
    outcomes = [r[6] for r in rows]
    wins = outcomes.count("WIN")
    losses = outcomes.count("LOSS")
    expired = outcomes.count("EXPIRED")
    returns = [v for v in (_finite_or_none(r[7]) for r in rows) if v is not None]
    avg_ret = sum(returns) / len(returns) if returns else None

    signal_summary = "\n".join(
        f"  {name}: {_signal_line(s)}" for name, s in signal_scores.items()
    )

    # Sample of recent trades (up to 10)
    trade_lines = []
    for r in rows[:10]:
        ticker, direction, strike, expiry, entry, target, outcome, ret, conf = r[:9]
        ret_str = _pct(_finite_or_none(ret))
        trade_lines.append(
            f"  {ticker} {direction} ${float(strike):.0f} exp={expiry} "
            f"entry=${float(entry):.2f} outcome={outcome} return={ret_str} "
            f"confidence={float(conf):.2f}" if entry and strike and conf else
            f"  {ticker} {direction} outcome={outcome}"
        )
    trades_str = "\n".join(trade_lines)

    prompt = (
        f"You are analyzing options trading recommendation outcomes for GRID.\n\n"
        f"Last 30 days: {total} recommendations scored.\n"
        f"Results: {wins} wins, {losses} losses, {expired} expired worthless.\n"
        f"Average return: {_pct(avg_ret)}\n\n"
        f"Signal performance (ranked by contribution):\n{signal_summary}\n\n"
        f"Recent trades:\n{trades_str}\n\n"
        f"What patterns do you see? What specific changes would improve outcomes? "
        f"Be concise (3-5 bullet points)."
    )

    try:
        response = llm.generate(
            prompt=prompt,
            system="You are a quantitative trading analyst. Be specific and data-driven.",
            temperature=0.3,
        )
        if response and isinstance(response, dict):
            return response.get("response", response.get("text", ""))
        if isinstance(response, str):
            return response
        return None
    except Exception as exc:
        log.debug("LLM improvement analysis failed: {e}", e=str(exc))
        return None


# ── 6. Digest call track record (options_digest_calls) ────────────────
#
# The 100x digest (alerts/hundredx_digest.py) writes every emailed call to
# the insert-only ``options_digest_calls`` ledger. These helpers score those
# calls on read; nothing is written back. Every price read is bounded above
# by ``as_of`` so a track record built for date D only uses data dated <= D.

# A settlement spot further than this before expiry is not used: a ticker
# whose data stopped would otherwise "settle" at a weeks-old price.
_SETTLE_MAX_GAP_DAYS = 4

# Unique contracts scored for the running stats; the email shows fewer.
TRACK_RECORD_WINDOW = 50


def score_contract_outcome(
    direction: str,
    strike: float,
    entry: float,
    *,
    expiry: date,
    as_of: date,
    settle_spot: float | None = None,
    mark_mid: float | None = None,
) -> dict[str, Any]:
    """Score one long option bought at ``entry`` (per share).

    * ``SETTLED`` — expiry is before ``as_of``; value is intrinsic at the
      settlement spot.
    * ``OPEN`` — not expired; value is the latest quoted mid.
    * ``UNPRICED`` — the price needed for either is missing. No value is
      invented for it.

    ``return`` is value / entry - 1 (−1.0 = the premium is gone).
    """
    # A missing, zero, negative or non-finite price is missing (#1583).
    entry_f = _finite_positive(entry)
    if entry_f is None:
        return {"status": "UNPRICED", "return": None, "value": None,
                "detail": "entry premium missing"}
    strike_f = _finite_positive(strike)
    if strike_f is None:
        return {"status": "UNPRICED", "return": None, "value": None,
                "detail": "strike missing"}
    if expiry < as_of:
        settle_f = _finite_positive(settle_spot)
        if settle_f is None:
            return {"status": "UNPRICED", "return": None, "value": None,
                    "detail": "no underlying price for the expiry session"}
        if direction == "CALL":
            value = max(0.0, settle_f - strike_f)
        else:
            value = max(0.0, strike_f - settle_f)
        return {"status": "SETTLED", "return": value / entry_f - 1.0, "value": value,
                "detail": f"intrinsic at spot {settle_f:.2f}"}
    mid = _finite_or_none(mark_mid)
    if mid is None or mid < 0:
        return {"status": "UNPRICED", "return": None, "value": None,
                "detail": "no quote for the contract since the call"}
    return {"status": "OPEN", "return": mid / entry_f - 1.0, "value": mid,
            "detail": f"mid {mid:.2f}"}


def _settlement_spot(
    engine: Engine, ticker: str, expiry: date, as_of: date,
) -> tuple[float, date, str] | None:
    """Underlying price of the session ``expiry`` names (never after ``as_of``).

    The session is the latest NYSE session on or before ``expiry``, at most
    ``_SETTLE_MAX_GAP_DAYS`` back. Its completed close when one was on record
    by the end of ``as_of`` (``COMPLETED_CLOSE``), else its own
    options_daily_signals row (``DAILY_SIGNAL_SPOT``: an intraday capture,
    not the official close), else ``None``: the caller reports UNPRICED. An
    earlier session never stands in, so a ticker whose day these readers
    cannot see is unpriced, not settled on an older spot. No live-network
    fallback in the email path.

    Returns ``(price, session, basis)``.
    """
    session = session_on_or_before(expiry, max_gap_days=_SETTLE_MAX_GAP_DAYS)
    known_at = datetime.combine(as_of + timedelta(days=1), datetime.min.time(), tzinfo=timezone.utc)
    if session is None or session > as_of or not session_has_closed(session, known_at):
        return None
    with engine.connect() as conn:
        close = session_close(conn, ticker, session, as_of_ts=known_at)
        if close is not None:
            return close, session, COMPLETED_CLOSE
        row = conn.execute(visible_sql("""
            SELECT spot_price FROM """ + VISIBLE_DAILY_SIGNALS + """ ods
            WHERE ticker = :t AND signal_date = :d AND spot_price > 0
            LIMIT 1
        """), {"t": ticker, "d": session}).fetchone()
    if row is None:
        return None
    return float(row[0]), session, DAILY_SIGNAL_SPOT


def _contract_mark(
    engine: Engine, ticker: str, direction: str, expiry: date, strike: float,
    since: date, as_of: date,
) -> tuple[float, date] | None:
    """Latest bid/ask mid for the exact contract between ``since`` and ``as_of``."""
    with engine.connect() as conn:
        row = conn.execute(visible_sql("""
            SELECT bid, ask, snap_date FROM """ + VISIBLE_SNAPSHOTS + """ s
            WHERE ticker = :t AND expiry = :e AND opt_type = :o AND strike = :k
              AND snap_date >= :since AND snap_date <= :as_of
              AND bid IS NOT NULL AND ask IS NOT NULL AND ask > 0
            ORDER BY snap_date DESC LIMIT 1
        """), {"t": ticker, "e": expiry, "o": direction.lower(), "k": float(strike),
               "since": since, "as_of": as_of}).fetchone()
    if row is None:
        return None
    return (float(row[0]) + float(row[1])) / 2.0, row[2]


def _median(xs: list[float]) -> float | None:
    if not xs:
        return None
    s = sorted(xs)
    n = len(s)
    return s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2.0


def load_digest_track_record(
    engine: Engine,
    *,
    as_of: date | None = None,
    window: int = TRACK_RECORD_WINDOW,
    emailed_before: datetime | None = None,
) -> dict[str, Any]:
    """Score the last ``window`` unique contracts the digest emailed.

    ``as_of`` (a UTC calendar date) bounds every price read. Ledger rows are
    those emailed before ``emailed_before`` — by default the end of ``as_of``
    in UTC; the digest passes its own run time. Both are timezone-aware so a
    DATE is never compared against the TIMESTAMPTZ column in the session's
    timezone.

    A contract re-emailed later counts once, at its first emailed quote.
    Raises if the ledger cannot be read — the caller decides how to label it.
    """
    as_of = as_of or datetime.now(timezone.utc).date()
    if emailed_before is None:
        emailed_before = datetime.combine(as_of + timedelta(days=1), datetime.min.time(),
                                          tzinfo=timezone.utc)
    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT ticker, direction, expiry, strike, ask, emailed_at, score
            FROM options_digest_calls
            WHERE emailed_at < :before
            ORDER BY emailed_at DESC
            LIMIT :lim
        """), {"before": emailed_before, "lim": window * 4}).fetchall()

    first: dict[tuple, Any] = {}
    for r in rows:  # newest first; keep overwriting so the earliest wins
        first[(r[0], r[1], r[2], float(r[3]))] = r
    calls = sorted(first.values(), key=lambda r: r[5], reverse=True)[:window]

    scored: list[dict[str, Any]] = []
    for ticker, direction, expiry, strike, ask, emailed_at, score in calls:
        emailed_on = emailed_at.date() if hasattr(emailed_at, "date") else emailed_at
        settle = mark = None
        if expiry < as_of:
            settle = _settlement_spot(engine, ticker, expiry, as_of)
        else:
            mark = _contract_mark(engine, ticker, direction, expiry, float(strike),
                                  emailed_on, as_of)
        out = score_contract_outcome(
            direction, float(strike), float(ask) if ask is not None else None,
            expiry=expiry, as_of=as_of,
            settle_spot=settle[0] if settle else None,
            mark_mid=mark[0] if mark else None,
        )
        out.update(
            ticker=ticker, direction=direction, expiry=expiry, strike=float(strike),
            entry=float(ask) if ask is not None else None, emailed_at=emailed_at,
            score=score, priced_on=(settle or mark or (None, None))[1],
            priced_basis=settle[2] if settle else None,
        )
        scored.append(out)

    settled = [c["return"] for c in scored if c["status"] == "SETTLED"]
    opened = [c["return"] for c in scored if c["status"] == "OPEN"]
    return {
        "as_of": as_of,
        "calls": scored,
        "settled": len(settled),
        "settled_wins": sum(1 for r in settled if r > 0),
        "settled_hit_rate": (sum(1 for r in settled if r > 0) / len(settled)) if settled else None,
        "settled_median_return": _median(settled),
        "open": len(opened),
        "open_median_return": _median(opened),
        "unpriced": sum(1 for c in scored if c["status"] == "UNPRICED"),
    }
