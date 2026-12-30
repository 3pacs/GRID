"""
GRID Intelligence — Source Trust Scoring Framework.

Tracks every signal source (congressional traders, insiders, dark pool feeds,
social accounts, scanners) by comparing what they said vs what actually happened.
Sources that are consistently right get amplified; sources that are consistently
wrong get dampened (or flipped as contrarian indicators).

Pipeline:
  1. score_pending_signals  — evaluate unscored signals against actual price moves
  2. update_trust_scores    — recompute trust scores using Bayesian updating + recency
  3. detect_convergence     — find multi-source agreement on signal_type
  4. generate_trust_report  — ranked leaderboard + convergence events + narrative
  5. run_trust_cycle        — orchestrate the full loop for hermes_operator

The trust score uses a Bayesian beta-distribution prior:
    trust = (hits + 1) / (hits + misses + 2)
This shrinks toward 0.5 with few observations and converges to the true rate
as evidence accumulates. Recent signals are exponentially weighted (half-life 90 days).
"""

from __future__ import annotations

import json
import logging
import math
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable

from loguru import logger as log
from sqlalchemy import bindparam, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import OperationalError

from ingestion.altdata.quiverquant_identity import (
    calendar_dated_leftover_sql,
    feed_source_id,
    feed_source_id_sql,
    is_calendar_dated_leftover,
)
from evaluation.prices import (
    DAILY_SIGNAL_SPOT,
    closed_session_on_or_before,
    session_close,
    session_on_or_before,
)
from ingestion.altdata import quiverquant_transactions as tx
from intelligence.actor_identity import is_placeholder_ticker
from store.availability import measured_or_none
from store.options_provenance import VISIBLE_DAILY_SIGNALS, visible_sql


# ── Constants ──────────────────────────────────────────────────────────────

# How many days a signal must age before scoring
EVALUATION_WINDOWS: dict[str, int] = {
    "congressional": 30,
    "insider": 14,
    "darkpool": 5,
    "social": 5,
    "scanner": 7,
    "prediction_market": 5,    # Polymarket/Kalshi rapid shifts → fast market impact
    "whale_options": 7,        # Unusual options activity → near-term positioning
    "options_flow": 7,         # unusual_whales source_type alias
    "foreign_lobbying": 45,    # FARA lobbying → policy change lag is long
    "geopolitical": 7,         # GDELT tension spikes → rapid market impact
    "diplomatic_cable": 30,    # Declassified cables → contextual, slower
    "lobbying": 30,            # Domestic lobbying → policy change lag
    "campaign_finance": 60,    # PAC contributions → election cycle lag
    "offshore_leak": 14,       # Offshore leak exposure → reputation impact
    "ai_trader": 7,            # AI-Trader agent signals → near-term directional
    "sec_filing": 90,          # SEC 10-K/20-F filings → quarterly/annual cadence
    "chokepoint_crossing": 30, # Supply-chain chokepoint score jump → near-term margin hit
    # --- SYNTH-B wave (offensive alpha fanout) -----------------------------
    "holder_overlap": 14,           # institutional pre-positioning before M&A
    "fundamental_divergence": 60,   # fundamentals-vs-price gap takes ~2mo to resolve
    "cross_lens_supply_shock": 30,  # confirmed upstream shock → downstream drag
    "regulatory_threat": 30,        # FDA/FTC/SEC/DOJ/EPA enforcement actions
    # --- SYNTH-C wave (contagion + news fanout) ----------------------------
    "contagion": 14,                # chain contagion downstream margin hit (SYNTH-35)
    "news_trigger": 7,              # news-driven contagion shock (SYNTH-38)
}

# SIGNAL_WINDOWS is an alias preferred by some newer consumers
SIGNAL_WINDOWS: dict[str, int] = EVALUATION_WINDOWS

# Per-signal-type trust deltas applied on top of the Bayesian base score.
# SEC filings are near-100% reliable (legal consequences for misstatements)
# so they boost trust. Chokepoint crossings are risk flags so they penalize.
SIGNAL_TRUST_DELTA: dict[str, float] = {
    "sec_filing": 0.15,
    "chokepoint_crossing": -0.10,
    # --- SYNTH-B wave (offensive alpha fanout) -----------------------------
    # Positive deltas are confirmations (smart-money pre-positioning /
    # fundamentals agreeing with the call); negatives are veto-class
    # contradictions that should deprioritise the prediction entirely.
    "holder_overlap": 0.05,
    "fundamental_divergence": 0.05,
    "cross_lens_supply_shock": -0.08,
    "regulatory_threat": -0.15,
    # --- SYNTH-C wave (contagion + news fanout) ----------------------------
    # Neutral priors — contagion is a routing signal, not a confirmation;
    # the trade-outcome handler updates the weight once we have PnL.
    "contagion": 0.0,
    "news_trigger": 0.0,
}

# Per-signal-type half-life (days) for recency decay of the absolute deltas.
SIGNAL_HALF_LIFE_DAYS: dict[str, int] = {
    "sec_filing": 90,
    "chokepoint_crossing": 30,
    # --- SYNTH-B wave (match EVALUATION_WINDOWS per SYNTH-44 integrity) -----
    "holder_overlap": 14,
    "fundamental_divergence": 60,
    "cross_lens_supply_shock": 30,
    "regulatory_threat": 30,
    # --- SYNTH-C wave (contagion + news fanout) ----------------------------
    "contagion": 14,
    "news_trigger": 7,
}

# Minimum chokepoint score jump (within the lookback window) that counts as a crossing.
CHOKEPOINT_CROSSING_MIN_DELTA: float = 0.15

# Minimum price move to count as a signal_typeal outcome
MOVE_THRESHOLD_PCT: float = 1.0

# Source types whose signal_value describes an option contract, not the
# underlying. Their payload prices are premiums/strikes and must never be
# used as an entry price against an underlying close (see _extract_price).
_OPTIONS_SOURCE_TYPES: frozenset[str] = frozenset({
    "options_flow",     # unusual_whales UNUSUAL_OPTIONS tapes
    "whale_options",
})

# Payload keys that do carry the underlying spot on an options row.
_SPOT_PRICE_KEYS: tuple[str, ...] = (
    "spot", "spot_price", "underlying_price", "underlying",
)

# ── Price lookup guards ────────────────────────────────────────────────────
# 2026-09-10: the trust cycle was issuing ~11,000 failing yfinance downloads
# a day. Every PENDING signal past its window with no stored close hit
# yfinance twice per cycle, and ~250 of those tickers can never price
# (pseudo tickers such as MACRO / NONE, warrants, delisted names, class
# shares spelled BRK.A instead of BRK-A). The guards below keep the live
# fetch to symbols yfinance can serve, remember dead symbols for a while,
# and bound the raw_series lookup so it never walks the whole hypertable.
# Since 2026-12-09 that bound is one session: ``_get_price_near_date`` reads
# nothing dated before the session its target date names.

#: How long a symbol that returned no data stays out of the live fetch.
YF_NO_DATA_TTL_HOURS: int = 72

#: Symbols yfinance can plausibly serve: 1-6 alphanumerics, optional
#: class/currency suffix (BRK-B, HVT-A, BTC-USD).
_YF_SYMBOL_RE = re.compile(r"^[A-Z][A-Z0-9]{0,5}(-[A-Z]{1,3})?$")

#: Placeholders that some feeds write into ``signal_sources.ticker``.
_UNPRICEABLE_TICKERS: frozenset[str] = frozenset({
    "MACRO", "NONE", "NA", "N/A", "NULL", "UNKNOWN", "MARKET", "CASH", "USD",
})

#: yfinance symbol -> when it last returned no data (UTC).
_YF_NO_DATA: dict[str, datetime] = {}


def yf_symbol(ticker: str) -> str:
    """Return the yfinance spelling of *ticker* (class shares use a dash)."""
    return (ticker or "").strip().upper().replace(".", "-")


def is_priceable_ticker(ticker: str | None) -> bool:
    """True when *ticker* is a symbol a price feed can plausibly serve."""
    if not ticker:
        return False
    sym = yf_symbol(ticker)
    if sym in _UNPRICEABLE_TICKERS:
        return False
    return bool(_YF_SYMBOL_RE.match(sym))


def _yf_negative_cached(sym: str, now: datetime | None = None) -> bool:
    """True when *sym* returned no data within YF_NO_DATA_TTL_HOURS."""
    seen = _YF_NO_DATA.get(sym)
    if seen is None:
        return False
    now = now or datetime.now(timezone.utc)
    if now - seen > timedelta(hours=YF_NO_DATA_TTL_HOURS):
        _YF_NO_DATA.pop(sym, None)
        return False
    return True


def _remember_yf_no_data(sym: str, now: datetime | None = None) -> None:
    _YF_NO_DATA[sym] = now or datetime.now(timezone.utc)


def _last_close(
    frame: Any, target_date: date, not_before: date | None = None,
) -> float | None:
    """Pick the last close at or before *target_date* from a yfinance frame.

    With *not_before*, only bars dated from it to *target_date* count and a
    frame with none of them gives ``None``: no other bar stands in, and a
    frame whose dates cannot be read is refused.

    Handles both the flat and the multi-level (ticker-keyed) column layouts
    yfinance produces, and never calls ``float`` on a Series.
    """
    if frame is None or getattr(frame, "empty", True):
        return None
    if not_before is not None:
        try:
            days = frame.index.date  # type: ignore[union-attr]
            valid = frame[(days >= not_before) & (days <= target_date)]
        except Exception:  # noqa: BLE001 — undated frame: cannot prove the bar's day
            return None
        if getattr(valid, "empty", True):
            return None
    else:
        try:
            valid = frame[frame.index.date <= target_date]  # type: ignore[union-attr]
        except Exception:  # noqa: BLE001 — index without .date (unit tests, odd frames)
            valid = frame
        if getattr(valid, "empty", False):
            valid = frame
    if "Close" not in valid.columns:
        return None
    close = valid["Close"]
    if getattr(close, "ndim", 1) == 2:
        close = close.iloc[:, 0]
    close = close.dropna()
    if close.empty:
        return None
    value = float(close.iloc[-1])
    if math.isnan(value) or math.isinf(value) or value <= 0:
        return None
    return value

# Direction inference for ``score_pending_signals``. Pre-2026-05-13 the
# scorer only recognised literal "BUY" and "SELL" — every other
# signal_type (insider_sell, wsb_bullish, gov_contracts, NET_POSITION_DELTA,
# HEAT_SPIKE, UNUSUAL_SELL, …) defaulted to WRONG regardless of price.
# That inflated the WRONG count to 167K / 168K scored = 99.3% and made
# every downstream consumer (trust_scorer, lever_pullers) treat every
# source as untrustworthy.
#
# Each entry maps a signal_type → directional intent. Types absent from
# both maps require ``signal_value`` to declare the direction (e.g.
# UNUSUAL_OPTIONS sets ``"direction"`` in the payload). Anything we still
# can't classify stays PENDING — better than counting it as WRONG.
_BULLISH_SIGNAL_TYPES: frozenset[str] = frozenset({
    "BUY",
    "CLUSTER_BUY",
    "insider_buy",
    "wsb_bullish",
    "trade_idea_long",
    "gov_contracts",       # company being awarded a contract → bullish for them
    "CONTRACT_AWARD",
})
_BEARISH_SIGNAL_TYPES: frozenset[str] = frozenset({
    "SELL",
    "UNUSUAL_SELL",
    "insider_sell",
    "wsb_bearish",
    "trade_idea_short",
})

# Payload ``direction`` values, exact match. Options tapes speak in contract
# type: the unusual_whales puller writes a literal ``"CALL"`` / ``"PUT"``
# (ingestion/altdata/unusual_whales.py::_emit_whale_signal), so buying calls
# reads bullish and buying puts reads bearish.
_BULLISH_DIRECTIONS: frozenset[str] = frozenset({
    "up", "long", "bull", "bullish", "buy", "call", "calls",
})
_BEARISH_DIRECTIONS: frozenset[str] = frozenset({
    "down", "short", "bear", "bearish", "sell", "put", "puts",
})

# Token sets for compound directions (``CALL_SWEEP``, ``BULLISH_CALL``,
# ``BEAR_CALL_SPREAD``). Explicit sentiment outranks contract type — a
# bear call spread is bearish even though it is built out of calls — so
# these are checked before the call/put fallback.
_BULLISH_SENTIMENT_TOKENS: frozenset[str] = frozenset({
    "up", "long", "bull", "bullish", "buy", "buys", "bought",
})
_BEARISH_SENTIMENT_TOKENS: frozenset[str] = frozenset({
    "down", "short", "bear", "bearish", "sell", "sells", "sold",
})


def _payload_dict(signal_value: Any) -> dict[str, Any]:
    """Return ``signal_value`` as a dict.

    JSONB comes back from psycopg2 as a dict already; a text column (or a
    test double) may hand us the JSON document as a string. Scalars, lists
    and unparsable text give an empty dict so callers can ``.get`` safely.
    """
    if isinstance(signal_value, dict):
        return signal_value
    if isinstance(signal_value, (str, bytes, bytearray)):
        try:
            parsed = json.loads(signal_value)
        except (TypeError, ValueError):
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _direction_from_text(raw: Any) -> str:
    """Classify a free-form direction string into bullish / bearish / unknown.

    Parameters:
        raw: Payload ``direction`` value; coerced to ``str``.

    Returns:
        ``"bullish"``, ``"bearish"`` or ``"unknown"``.
    """
    text_l = str(raw or "").strip().lower()
    if not text_l:
        return "unknown"
    if text_l in _BULLISH_DIRECTIONS:
        return "bullish"
    if text_l in _BEARISH_DIRECTIONS:
        return "bearish"

    tokens = {tok for tok in re.split(r"[^a-z0-9]+", text_l) if tok}
    if tokens & _BULLISH_SENTIMENT_TOKENS:
        return "bullish"
    if tokens & _BEARISH_SENTIMENT_TOKENS:
        return "bearish"
    if tokens & {"call", "calls"}:
        return "bullish"
    if tokens & {"put", "puts"}:
        return "bearish"
    return "unknown"


def grade_signal_on_stock_move(direction: Any, entry_price: Any, exit_price: Any) -> str:
    """``"right"``, ``"wrong"`` or ``"ungraded"``: the signal's direction against the stock's own move.

    The option's profit or loss plays no part. The rule is the signal evaluator's
    (``evaluation.signal_outcomes``) with its dead band, ``MOVE_THRESHOLD_PCT``: a move of 1% or less
    either way proves nothing. An unknown or neutral direction and a missing or unusable price are
    ungraded too, never a wrong. The caller must pass two prices on one share basis, each of its own
    session.
    """
    from evaluation.signal_outcomes import _classify_direction

    side = {"bullish": "BUY", "bearish": "SELL"}.get(_direction_from_text(direction))
    prices: list[float] = []
    for raw in (entry_price, exit_price):
        try:
            price = float(raw) if not isinstance(raw, bool) else math.nan
        except (TypeError, ValueError):
            price = math.nan
        if not math.isfinite(price) or price <= 0:
            return "ungraded"
        prices.append(price)
    if side is None:
        return "ungraded"
    entry, exit_ = prices
    outcome = _classify_direction(side, (exit_ - entry) / entry * 100.0, MOVE_THRESHOLD_PCT)
    return {"CORRECT": "right", "WRONG": "wrong"}.get(outcome, "ungraded")


def _infer_signal_direction(
    signal_type: str | None,
    signal_value: Any,
) -> str:
    """Classify a signal into bullish / bearish / unknown.

    Direction precedence:
      1. Explicit name match (``_BULLISH_SIGNAL_TYPES`` / ``_BEARISH_SIGNAL_TYPES``)
      2. Substring fallback on the type name (handles future additions
         like ``cluster_long`` / ``short_squeeze_alert`` without code change)
      3. ``signal_value["direction"]`` — used by NET_POSITION_DELTA,
         HEAT_SPIKE, UNUSUAL_OPTIONS, etc. Options tapes declare a contract
         type (``CALL`` / ``PUT``); see ``_direction_from_text``.
      4. Transaction text on house_trading / senate_trading rows.
      5. ``unknown`` — caller must leave the row PENDING rather than
         force a WRONG.
    """
    if not signal_type:
        return "unknown"
    if signal_type in _BULLISH_SIGNAL_TYPES:
        return "bullish"
    if signal_type in _BEARISH_SIGNAL_TYPES:
        return "bearish"

    name_lower = signal_type.lower()
    # Substring tells you direction without enumerating every future type.
    if any(tok in name_lower for tok in ("bull", "_buy", "long")):
        if "bullish" in name_lower or name_lower.startswith("buy") or name_lower.endswith("_buy") or "_long" in name_lower or "long_" in name_lower:
            return "bullish"
    if any(tok in name_lower for tok in ("bear", "_sell", "short")):
        if "bearish" in name_lower or name_lower.startswith("sell") or name_lower.endswith("_sell") or "_short" in name_lower or "short_" in name_lower:
            return "bearish"

    payload: dict[str, Any] = _payload_dict(signal_value)

    direction = _direction_from_text(payload.get("direction"))
    if direction != "unknown":
        return direction

    # Congressional trading: direction is on the Transaction text.
    if signal_type in ("house_trading", "senate_trading"):
        tx = str(payload.get("Transaction", "") or "").lower()
        if any(tok in tx for tok in ("purchase", "buy")):
            return "bullish"
        if any(tok in tx for tok in ("sale", "sell")):
            return "bearish"

    return "unknown"


# Recency weighting half-life in days
RECENCY_HALF_LIFE_DAYS: int = 90

# What one losing trade takes off each signal that was wrong on it (a row in trade_signal_trust_events).
LOSING_TRADE_TRUST_DELTA: float = -0.03

# 2026-04-29: source_types proven noise by signal_replay_backtest.
# Membership rule: replay shows |lift_buy_minus_sell| < 0.5% over n>=200.
# These sources will still be ingested and stored but skip BUY/SELL
# registration so they stop voting directionally on predictions.
# Re-validate with `python -m scripts.signal_replay_backtest --days 90` after
# accumulating new data; remove a source here if the data flips informative.
_DIRECTIONAL_NOISE_SOURCES: set[str] = {
    "congressional",   # replay 2026-04-28: lift=-0.05%, n=407
}

# Convergence: minimum independent sources pointing the same way
MIN_CONVERGENCE_SOURCES: int = 3

# Lookback windows for insider edge queries
CONGRESSIONAL_LOOKBACK_DAYS: int = 45
INSIDER_LOOKBACK_DAYS: int = 30
DARKPOOL_LOOKBACK_DAYS: int = 7


# ── Data Classes ───────────────────────────────────────────────────────────

@dataclass
class SourceScore:
    """Trust profile for a single signal source."""

    source_type: str        # 'congressional', 'insider', 'darkpool', 'social', 'scanner'
    source_id: str          # member name, insider name, account handle
    trust_score: float      # 0-1, starts at 0.5 (Bayesian prior)
    hit_count: int
    miss_count: int
    total_signals: int
    win_rate: float
    avg_lead_time_hours: float   # how early before the move
    avg_return_on_hits: float
    best_ticker: str             # what they are most accurate on
    last_signal_date: str
    rank: int


@dataclass
class ConvergenceEvent:
    """Multiple independent sources agreeing on signal_type for a ticker."""

    ticker: str
    signal_type: str          # 'BUY' or 'SELL'
    source_count: int
    sources: list[dict]     # [{source_type, source_id, trust_score, signal_date}]
    combined_confidence: float
    detected_at: str


# ── Table Setup ────────────────────────────────────────────────────────────

#: Everything ``_ensure_tables`` creates.
_TRUST_RELATIONS: tuple[str, ...] = (
    "signal_sources",
    "idx_signal_sources_pending",
    "idx_signal_sources_type_id",
    "idx_signal_sources_ticker",
    "idx_signal_sources_trust",
    "source_trust_scores_cached",
    "idx_stsc_trust_desc",
    "idx_stsc_updated_at",
)


def _missing_trust_relations(conn: Any) -> list[str]:
    """Those of ``_TRUST_RELATIONS`` the search path doesn't have. Takes no table lock."""
    return [row[0] for row in conn.execute(text("""
        SELECT r.name FROM unnest(CAST(:names AS TEXT[])) AS r(name)
        WHERE pg_catalog.to_regclass(r.name) IS NULL
    """), {"names": list(_TRUST_RELATIONS)}).fetchall()]


def _ensure_tables(engine: Engine) -> None:
    """Create the trust tables and indexes that do not exist.

    Readers call this too, the dashboard included. ``CREATE INDEX IF NOT
    EXISTS`` locks the table before it looks for the index, so it waits for
    every open write to ``signal_sources`` and holds up the next ones. The
    dashboard's trust section timed out that way (2026-12-23, -28 and -29), so
    the DDL runs only when something is missing.
    """
    with engine.begin() as conn:
        if (getattr(getattr(conn, "dialect", None), "name", None) == "postgresql"
                and not _missing_trust_relations(conn)):
            return
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS signal_sources (
                id              BIGSERIAL PRIMARY KEY,
                source_type     TEXT NOT NULL,
                source_id       TEXT NOT NULL,
                ticker          TEXT NOT NULL,
                signal_type       TEXT NOT NULL CHECK (signal_type IN ('BUY', 'SELL')),
                signal_date     TIMESTAMPTZ NOT NULL,
                signal_value DOUBLE PRECISION,
                metadata        JSONB,

                -- Scoring fields (filled after evaluation)
                outcome         TEXT DEFAULT 'PENDING'
                                    CHECK (outcome IN ('PENDING', 'CORRECT', 'WRONG', 'EXPIRED')),
                outcome_return  DOUBLE PRECISION,
                scored_at       TIMESTAMPTZ,

                -- Trust aggregates (updated by update_trust_scores)
                trust_score     DOUBLE PRECISION DEFAULT 0.5,
                hit_count       INTEGER DEFAULT 0,
                miss_count      INTEGER DEFAULT 0,
                avg_lead_time_hours DOUBLE PRECISION DEFAULT 0.0,

                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """))
        conn.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_signal_sources_pending
                ON signal_sources (outcome, signal_date)
                WHERE outcome = 'PENDING' OR outcome IS NULL
        """))
        conn.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_signal_sources_type_id
                ON signal_sources (source_type, source_id)
        """))
        conn.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_signal_sources_ticker
                ON signal_sources (ticker, signal_date DESC)
        """))
        conn.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_signal_sources_trust
                ON signal_sources (trust_score DESC)
        """))
        # 2026-05-16 perf: cache table for nightly trust score refresh so the
        # dashboard cold path doesn't recompute 2,771 sources on every hit.
        # Populated by flows/refresh_trust_scores.py (Prefect nightly).
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS source_trust_scores_cached (
                source_type   TEXT NOT NULL,
                source_id     TEXT NOT NULL,
                trust_score   DOUBLE PRECISION NOT NULL,
                breakdown     JSONB NOT NULL,
                updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (source_type, source_id)
            )
        """))
        conn.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_stsc_trust_desc
                ON source_trust_scores_cached (trust_score DESC)
        """))
        conn.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_stsc_updated_at
                ON source_trust_scores_cached (updated_at DESC)
        """))
    log.debug("signal_sources + source_trust_scores_cached tables ensured")


# ── Value Extraction ──────────────────────────────────────────────────────

def _extract_price(signal_value: Any, source_type: str | None = None) -> float | None:
    """Extract a numeric entry price from signal_value (scalar or JSONB dict).

    Handles:
      - None / falsy -> None
      - float / int  -> float
      - dict with 'price' key -> float(price)
      - str -> attempt float()

    Options rows are the exception. For ``source_type`` in
    ``_OPTIONS_SOURCE_TYPES`` a bare ``price`` is the option premium (or the
    strike), never the underlying spot, so scoring it against a later
    *underlying* close compares two different instruments and produces
    nonsense returns. Only an explicitly-marked spot key is accepted; anything
    else returns ``None`` so the caller falls through to
    ``_get_price_near_date``, which prices the underlying.

    Parameters:
        signal_value: Raw ``signal_sources.signal_value`` (JSONB or scalar).
        source_type: Owning ``signal_sources.source_type``, used to apply the
            options guard. ``None`` keeps the pre-existing behaviour.

    Returns:
        Positive entry price, or ``None`` if the caller should look one up.
    """
    if signal_value is None:
        return None

    is_options = source_type in _OPTIONS_SOURCE_TYPES

    # A text column (or a test double) may hand the payload over as a JSON
    # string; parse it so those rows are not silently treated as scalars.
    payload = _payload_dict(signal_value)

    if payload:
        if is_options:
            for key in _SPOT_PRICE_KEYS:
                spot = payload.get(key)
                if spot is None:
                    continue
                try:
                    val = float(spot)
                except (TypeError, ValueError):
                    continue
                if val > 0:
                    return val
            return None
        price = payload.get("price")
        if price is not None:
            try:
                return float(price)
            except (TypeError, ValueError):
                return None
        return None

    if is_options:
        # A bare scalar on an options row is the notional premium.
        return None
    try:
        val = float(signal_value)
        return val if val > 0 else None
    except (TypeError, ValueError):
        return None


# ── Price Helpers ──────────────────────────────────────────────────────────

def _get_price_near_date(
    engine: Engine, ticker: str, target_date: date,
    as_of: datetime | None = None,
) -> float | None:
    """Get the last close known at *as_of* for the session *target_date* names.

    That session is the latest NYSE session on or before *target_date* that
    had closed by *as_of*: *target_date* itself, the session before a
    weekend or holiday, or the session before one that is still open. It is
    never more than ``evaluation.prices.SESSION_MAX_GAP_DAYS`` before
    *target_date*, and no older session ever stands in for it. Before
    2026-12-09 the newest options_daily_signals row dated on or before
    *target_date* answered, however old: a ticker whose days this reader
    cannot see (``store.options_provenance``) was priced weeks back, ahead
    of the real close.

    Point-in-time bounded on both axes: nothing dated after *target_date*
    is read (nothing after the session, when the target's own session is
    still open), and nothing pulled after *as_of*. *as_of* defaults to now,
    which is what the outcome scorer wants — the cycle's start time, so a
    re-run reproduces the same closes.

    Checks, all for that session (in order):
      1. its completed close (raw_series, as traded)
      2. its own options_daily_signals row (an intraday capture, not the close)
      3. raw_series YF close dated from the session to the target (latest
         vintage pulled by *as_of*; a later date exists only for instruments
         that print on non-NYSE days)
      4. yfinance live fetch (last resort, the same dates only)
    """
    as_of = as_of or datetime.now(timezone.utc)
    session = closed_session_on_or_before(target_date, as_of)
    if session is None:
        return None
    # A target whose own session is still open names the session before it,
    # and nothing dated after that session is read.
    newest = target_date if session == session_on_or_before(target_date) else session
    with engine.connect() as conn:
        close = session_close(conn, ticker, session, as_of_ts=as_of)
        if close is not None:
            return close

        row = conn.execute(visible_sql("""
            SELECT spot_price FROM """ + VISIBLE_DAILY_SIGNALS + """ ods
            WHERE ticker = :t AND signal_date = :d AND spot_price > 0
            LIMIT 1
        """), {"t": ticker, "d": session}).fetchone()
        # PostgreSQL ranks NaN above every number, so "> 0" alone lets one through.
        price = measured_or_none(row[0]) if row else None
        if price is not None:
            log.debug(
                "{t} {d}: no completed close on record, priced at the day's own "
                "options capture ({b})", t=ticker, d=session, b=DAILY_SIGNAL_SPOT,
            )
            return price

        # Bounded on both sides: raw_series is a hypertable and an open
        # lower bound walks every chunk for tickers with no stored closes.
        row = conn.execute(text("""
            SELECT value FROM raw_series
            WHERE series_id = :sid AND obs_date <= :d AND obs_date >= :lo
              AND pull_timestamp <= :as_of
              AND pull_status = 'SUCCESS'
            ORDER BY obs_date DESC, pull_timestamp DESC LIMIT 1
        """), {
            "sid": f"YF:{ticker}:close",
            "d": newest,
            "lo": session,
            "as_of": as_of,
        }).fetchone()
        if row:
            return float(row[0])

    # Last resort — live yfinance
    return _fetch_yfinance_price(ticker, newest)


def _fetch_yfinance_price(ticker: str, target_date: date) -> float | None:
    """Fetch the close of the session *target_date* names from yfinance.

    Only a bar dated from that session (the latest NYSE session on or before
    *target_date*) to *target_date* counts; with none, ``None``. Graceful
    degradation if unavailable.

    Skips symbols yfinance cannot serve and symbols that returned no data
    within ``YF_NO_DATA_TTL_HOURS``; silences yfinance's own error logger so
    a dead symbol does not spray ``Failed download`` into the journal.
    """
    if not is_priceable_ticker(ticker):
        return None
    sym = yf_symbol(ticker)
    now = datetime.now(timezone.utc)
    if _yf_negative_cached(sym, now):
        return None
    try:
        import yfinance as yf

        logging.getLogger("yfinance").setLevel(logging.CRITICAL)
        start = target_date - timedelta(days=5)
        end = target_date + timedelta(days=5)
        # auto_adjust=False is load-bearing, not cosmetic. This is the last
        # leg of a three-source price chain whose other two legs are raw,
        # unadjusted prices: options_daily_signals.spot_price, and raw_series
        # "YF:{ticker}:close" (written by ingestion/yfinance_pull.py, which
        # also passes auto_adjust=False and stores the adjusted series
        # separately as "YF:{ticker}:adj_close"). yfinance flipped this
        # default to True in 0.2.x, which back-adjusts historical closes for
        # dividends/splits. Scoring a signal by comparing an entry price on
        # one basis against an exit price on the other manufactures a return
        # equal to the cumulative adjustment factor between the two dates.
        df = yf.download(
            sym, start=str(start), end=str(end), progress=False,
            auto_adjust=False,
        )
        price = _last_close(
            df, target_date, not_before=session_on_or_before(target_date) or target_date,
        )
        if price is None:
            _remember_yf_no_data(sym, now)
        return price
    except Exception as exc:
        _remember_yf_no_data(sym, now)
        log.debug("yfinance fallback failed for {t}: {e}", t=ticker, e=str(exc))
        return None


# ── 1. Score Pending Signals ──────────────────────────────────────────────

def score_pending_signals(engine: Engine) -> dict[str, Any]:
    """Evaluate pending signals against actual price moves.

    For each pending signal whose evaluation window has elapsed:
      - Infer the signal's direction via ``_infer_signal_direction``.
      - Fetch actual price change from signal_date to now.
      - bullish + price up   >MOVE_THRESHOLD_PCT -> CORRECT
      - bearish + price down >MOVE_THRESHOLD_PCT -> CORRECT
      - Otherwise -> WRONG
      - Direction unknown -> left PENDING (never forced to WRONG)
      - Signals too old (>90 days pending) -> EXPIRED

    Entry price comes from the payload only when it refers to the scored
    instrument; options rows fall through to the underlying's close
    (see ``_extract_price``).

    Returns summary dict with counts.
    """
    _ensure_tables(engine)
    now = datetime.now(timezone.utc)
    today = date.today()

    summary: dict[str, Any] = {
        "scored": 0, "correct": 0, "wrong": 0, "expired": 0,
        "skipped_no_price": 0, "skipped_unpriceable": 0,
        "skipped_unknown_direction": 0, "skipped_qq_gov_leftover": 0,
    }

    # One price lookup per (ticker, date) per cycle, and once a ticker has
    # proven unpriceable in this cycle its remaining signals are skipped
    # without touching the DB or yfinance again. Every lookup is bounded
    # at the cycle's start instant so the whole run prices off one
    # point-in-time snapshot.
    price_memo: dict[tuple[str, date], float | None] = {}
    dead_tickers: set[str] = set()

    def _price(ticker: str, d: date) -> float | None:
        key = (ticker, d)
        if key not in price_memo:
            price_memo[key] = _get_price_near_date(engine, ticker, d, as_of=now)
        return price_memo[key]

    with engine.begin() as conn:
        rows = conn.execute(text("""
            SELECT id, source_type, source_id, ticker, signal_type,
                   signal_date, signal_value
            FROM signal_sources
            WHERE outcome = 'PENDING' OR outcome IS NULL
            ORDER BY signal_date
        """)).fetchall()

        if not rows:
            log.info("No pending signals to score")
            return summary

        log.info("Evaluating {n} pending signals", n=len(rows))

        for r in rows:
            sig_id, src_type, src_id, ticker, signal_type, signal_date, signal_value = r

            # Determine evaluation window for this source type
            eval_days = EVALUATION_WINDOWS.get(src_type, 7)
            signal_dt = signal_date if isinstance(signal_date, date) else signal_date.date()

            # A gov_contracts row the fiscal re-date could not move sits one
            # quarter late (often in the future) and would be scored as the
            # next quarter's award: never score it, never expire it.
            if src_type == QQ_GOV_CONTRACTS and is_calendar_dated_leftover(signal_dt, signal_value):
                summary["skipped_qq_gov_leftover"] += 1
                continue

            # Not enough time has passed yet
            if (today - signal_dt).days < eval_days:
                continue

            # Expire very old signals (>90 days)
            if (today - signal_dt).days > 90:
                conn.execute(text("""
                    UPDATE signal_sources
                    SET outcome = 'EXPIRED', scored_at = :now
                    WHERE id = :id
                """), {"id": sig_id, "now": now})
                summary["expired"] += 1
                continue

            # Direction first: an unclassifiable row must stay PENDING rather
            # than be forced to WRONG, and resolving it before the price
            # lookups keeps unscoreable rows off the yfinance fallback.
            direction = _infer_signal_direction(signal_type, signal_value)
            if direction == "unknown":
                summary["skipped_unknown_direction"] += 1
                continue

            if not is_priceable_ticker(ticker):
                summary["skipped_unpriceable"] += 1
                continue
            if ticker in dead_tickers:
                summary["skipped_no_price"] += 1
                continue

            # Get price at signal time if not stored
            entry_price = _extract_price(signal_value, source_type=src_type)
            if entry_price is None:
                entry_price = _price(ticker, signal_dt)
            if entry_price is None or entry_price <= 0:
                summary["skipped_no_price"] += 1
                if _yf_negative_cached(yf_symbol(ticker)):
                    dead_tickers.add(ticker)
                continue

            # Get current/evaluation price
            eval_date = signal_dt + timedelta(days=eval_days)
            if eval_date > today:
                eval_date = today
            current_price = _price(ticker, eval_date)
            if current_price is None:
                summary["skipped_no_price"] += 1
                if _yf_negative_cached(yf_symbol(ticker)):
                    dead_tickers.add(ticker)
                continue

            # Compute return
            pct_change = (current_price - entry_price) / entry_price * 100.0

            # Classify against the inferred direction, not the literal
            # signal_type. Matching on "BUY"/"SELL" alone forced every
            # richer type (UNUSUAL_OPTIONS, insider_buy, HEAT_SPIKE, …)
            # to WRONG no matter what the price did.
            if direction == "bullish" and pct_change > MOVE_THRESHOLD_PCT:
                outcome = "CORRECT"
                summary["correct"] += 1
            elif direction == "bearish" and pct_change < -MOVE_THRESHOLD_PCT:
                outcome = "CORRECT"
                summary["correct"] += 1
            else:
                outcome = "WRONG"
                summary["wrong"] += 1

            conn.execute(text("""
                UPDATE signal_sources
                SET outcome = :outcome,
                    outcome_return = :ret,
                    scored_at = :now
                WHERE id = :id
            """), {
                "outcome": outcome,
                "ret": round(pct_change, 4),
                "now": now,
                "id": sig_id,
            })
            summary["scored"] += 1

    log.info(
        "Signal scoring complete: {s} scored ({c} correct, {w} wrong, {e} expired), "
        "{sk} skipped (no price), {su} skipped (unpriceable ticker), "
        "{sd} left PENDING (direction unknown), {dead} tickers dead this cycle",
        s=summary["scored"], c=summary["correct"], w=summary["wrong"],
        e=summary["expired"], sk=summary["skipped_no_price"],
        su=summary["skipped_unpriceable"],
        sd=summary["skipped_unknown_direction"], dead=len(dead_tickers),
    )
    return summary


# ── 1b. Rescore an already-scored source type ─────────────────────────────

def rescore_source_type(
    engine: Engine,
    source_type: str,
    since_days: int = 120,
    dry_run: bool = True,
) -> dict[str, Any]:
    """Reset and re-score every row of *source_type* inside a recent window.

    Outcomes written under a broken classifier stay wrong forever: rows leave
    PENDING once and are never revisited. After fixing the classifier this
    resets ``outcome`` for the affected rows so the next scoring pass can
    judge them again.

    Only recent rows can be rescued: ``score_pending_signals`` EXPIREs
    anything older than 90 days, so rows beyond that in the window will come
    back EXPIRED rather than scored. The default 120-day window is
    deliberately wider than 90 so the expiry is explicit in the result rather
    than silently excluded.

    Parameters:
        engine: SQLAlchemy engine.
        source_type: ``signal_sources.source_type`` to rescore (exact match).
        since_days: Look back this many days from today over ``signal_date``.
        dry_run: When True (default) only report what would be reset; no
            writes and no scoring pass.

    Returns:
        Dict with ``source_type``, ``since_days``, ``dry_run``, ``eligible``
        (rows in window), ``reset`` (rows returned to PENDING), and, for a
        live run, ``scored`` / ``correct`` / ``wrong`` / ``expired`` /
        ``pending`` counts for this source type after the pass.
    """
    _ensure_tables(engine)

    result: dict[str, Any] = {
        "source_type": source_type,
        "since_days": since_days,
        "dry_run": dry_run,
        "eligible": 0,
        "reset": 0,
    }

    with engine.begin() as conn:
        eligible = conn.execute(text("""
            SELECT count(*) FROM signal_sources
            WHERE source_type = :st
              AND signal_date >= (CURRENT_DATE - make_interval(days => :days))
        """), {"st": source_type, "days": since_days}).scalar_one()
        result["eligible"] = int(eligible or 0)

        if dry_run:
            log.info(
                "rescore_source_type DRY RUN: {n} {st} rows in the last {d}d "
                "would be reset to PENDING",
                n=result["eligible"], st=source_type, d=since_days,
            )
            return result

        reset = conn.execute(text("""
            UPDATE signal_sources
            SET outcome = 'PENDING',
                outcome_return = NULL,
                scored_at = NULL
            WHERE source_type = :st
              AND signal_date >= (CURRENT_DATE - make_interval(days => :days))
        """), {"st": source_type, "days": since_days}).rowcount
        result["reset"] = int(reset or 0)

    log.info(
        "rescore_source_type: reset {n} {st} rows, re-scoring",
        n=result["reset"], st=source_type,
    )
    result["pass_summary"] = score_pending_signals(engine)

    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT coalesce(outcome, 'PENDING') AS outcome, count(*)
            FROM signal_sources
            WHERE source_type = :st
              AND signal_date >= (CURRENT_DATE - make_interval(days => :days))
            GROUP BY 1
        """), {"st": source_type, "days": since_days}).fetchall()

    by_outcome = {str(o).lower(): int(c) for o, c in rows}
    result["correct"] = by_outcome.get("correct", 0)
    result["wrong"] = by_outcome.get("wrong", 0)
    result["expired"] = by_outcome.get("expired", 0)
    result["pending"] = by_outcome.get("pending", 0)
    result["scored"] = result["correct"] + result["wrong"]

    log.info(
        "rescore_source_type {st}: {s} scored ({c} correct, {w} wrong), "
        "{e} expired, {p} still pending",
        st=source_type, s=result["scored"], c=result["correct"],
        w=result["wrong"], e=result["expired"], p=result["pending"],
    )
    return result


# ── 2. Update Trust Scores ────────────────────────────────────────────────

# S16 (docs/research/prune-rule-v1-preregistration.md). Under
# GRID_TRUST_USE_CORRECTED_OUTCOMES the trust inputs come from the additive
# signal_source_outcomes table instead of the legacy signal_sources.outcome
# (which counts every non-CORRECT case, sub-threshold moves and unpriced rows
# included, as WRONG). CORRECT is a hit and WRONG a miss; NO_MOVE (inside the
# dead band), INELIGIBLE and not-yet-scored rows count as neither.
OUTCOME_BASIS_LEGACY = "legacy:signal_sources.outcome"

QQ_GOV_CONTRACTS = "quiverquant:gov_contracts"


def _not_qq_gov_leftover(alias: str = "") -> str:
    """``NOT (...)`` for the gov_contracts rows the fiscal re-date left one
    quarter late (``is_calendar_dated_leftover``): duplicates of a quarter that
    already has its fiscal row, or a quarter whose fiscal slot is held. Their
    outcomes, scored at the wrong date, are not trust evidence."""
    return (f"NOT ({alias}source_type = '{QQ_GOV_CONTRACTS}' AND "
            f"{calendar_dated_leftover_sql(f'{alias}signal_date', f'{alias}signal_value')})")


_LEGACY_SCORED_ROWS_SQL = f"""
            SELECT source_type, source_id, outcome, outcome_return, signal_date, ticker
            FROM signal_sources
            WHERE outcome IN ('CORRECT', 'WRONG')
              AND {_not_qq_gov_leftover()}
            ORDER BY source_type, source_id, signal_date DESC
        """

_CORRECTED_SCORED_ROWS_SQL = f"""
            SELECT s.source_type, s.source_id, o.outcome, o.raw_return, o.signal_date, s.ticker
            FROM signal_source_outcomes o
            JOIN signal_sources s ON s.id = o.signal_source_id
            WHERE o.evaluation_version = :version
              AND o.outcome IN ('CORRECT', 'WRONG')
              AND {_not_qq_gov_leftover("s.")}
            ORDER BY s.source_type, s.source_id, o.signal_date DESC
        """

# Neither-hit-nor-miss outcomes, per raw source_id: a source with only these
# still gets a (prior) trust score instead of keeping a stale legacy one.
_CORRECTED_NEUTRAL_COUNTS_SQL = f"""
            SELECT s.source_type, s.source_id, o.outcome, COUNT(*), MAX(o.signal_date)
            FROM signal_source_outcomes o
            JOIN signal_sources s ON s.id = o.signal_source_id
            WHERE o.evaluation_version = :version
              AND o.outcome IN ('NO_MOVE', 'INELIGIBLE')
              AND {_not_qq_gov_leftover("s.")}
            GROUP BY s.source_type, s.source_id, o.outcome
        """


def corrected_outcome_version() -> str:
    """The ``signal_source_outcomes.evaluation_version`` trust reads when switched."""
    from evaluation.signal_outcomes import SESSION_EVALUATION_VERSION

    return SESSION_EVALUATION_VERSION


def use_corrected_outcomes() -> bool:
    """``GRID_TRUST_USE_CORRECTED_OUTCOMES`` (default off; any failure reads as off)."""
    try:
        from config import settings as _settings
    except Exception:  # noqa: BLE001
        return False
    return bool(getattr(_settings, "GRID_TRUST_USE_CORRECTED_OUTCOMES", False))


def _source_prior(src_type: str) -> float:
    try:
        from intelligence.source_trust_config import get_trust as _get_source_trust
        return float(_get_source_trust(src_type).get("base_trust", 0.5))
    except Exception:
        return 0.5


def _load_trust_inputs(
    conn: Any, use_corrected: bool,
) -> tuple[list[Any], dict[tuple[str, str], dict[str, Any]]]:
    """Scored rows plus (corrected mode only) per-feed NO_MOVE/INELIGIBLE counts."""
    if not use_corrected:
        return conn.execute(text(_LEGACY_SCORED_ROWS_SQL)).fetchall(), {}
    params = {"version": corrected_outcome_version()}
    rows = conn.execute(text(_CORRECTED_SCORED_ROWS_SQL), params).fetchall()
    neutral: dict[tuple[str, str], dict[str, Any]] = {}
    for src_type, src_id, outcome, count, last_date in conn.execute(
        text(_CORRECTED_NEUTRAL_COUNTS_SQL), params,
    ).fetchall():
        entry = neutral.setdefault(
            (src_type, feed_source_id(src_id)),
            {"NO_MOVE": 0, "INELIGIBLE": 0, "last_signal_date": None},
        )
        entry[outcome] = entry.get(outcome, 0) + int(count or 0)
        if last_date is not None:
            last = last_date if isinstance(last_date, date) else last_date.date()
            if entry["last_signal_date"] is None or last > entry["last_signal_date"]:
                entry["last_signal_date"] = last
    return rows, neutral


def compute_trust_scores(
    engine: Engine,
    *,
    use_corrected: bool | None = None,
    today: date | None = None,
) -> dict[str, Any]:
    """Compute trust for every (source_type, feed source_id); read-only.

    For each source:
      - Count hits/misses with recency-weighted exponential decay (half-life 90 days).
      - Bayesian trust with the ``source_trust_config`` prior (5 pseudo-observations).
      - Compute average lead time and average return on correct signals.
      - Find best ticker (highest hit rate per ticker).

    ``use_corrected`` (default: the ``GRID_TRUST_USE_CORRECTED_OUTCOMES``
    flag) picks the outcome basis. Writes nothing; ``update_trust_scores``
    propagates the result and the edge-report CLI diffs both bases.
    """
    if use_corrected is None:
        use_corrected = use_corrected_outcomes()
    today = today or date.today()
    decay_lambda = math.log(2) / RECENCY_HALF_LIFE_DAYS
    basis = f"corrected:{corrected_outcome_version()}" if use_corrected else OUTCOME_BASIS_LEGACY

    with engine.connect() as conn:
        scored_rows, neutral_counts = _load_trust_inputs(conn, use_corrected)

    if not scored_rows and not neutral_counts:
        log.info("No scored sources to update trust for")
        return {"sources": [], "total": 0, "outcome_basis": basis}

    rows_by_source: dict[tuple[str, str], list[tuple[Any, Any, Any, Any]]] = {}
    source_keys: list[tuple[str, str]] = []
    for src_type, src_id, outcome, ret, sig_date, ticker in scored_rows:
        # QuiverQuant act rows (qq_<endpoint>:<identity>) are scored as one
        # feed, exactly as when they shared a constant source_id; trust per
        # single act would be one outcome with a prior.
        key = (src_type, feed_source_id(src_id))
        if key not in rows_by_source:
            rows_by_source[key] = []
            source_keys.append(key)
        rows_by_source[key].append((outcome, ret, sig_date, ticker))
    for key in neutral_counts:
        if key not in rows_by_source:
            rows_by_source[key] = []
            source_keys.append(key)

    log.info("Computing trust scores for {n} sources ({b})", n=len(source_keys), b=basis)

    sources: list[dict[str, Any]] = []
    for src_type, src_id in source_keys:
        rows = rows_by_source.get((src_type, src_id), [])
        neutral = neutral_counts.get((src_type, src_id), {})

        weighted_hits = 0.0
        weighted_misses = 0.0
        raw_hits = 0
        raw_misses = 0
        hit_returns: list[float] = []
        ticker_hits: dict[str, int] = {}
        ticker_totals: dict[str, int] = {}
        last_signal_date = neutral.get("last_signal_date")

        for outcome, ret, sig_date, ticker in rows:
            sig_dt = sig_date if isinstance(sig_date, date) else sig_date.date()

            # Rows of one feed interleave (their source_ids differ per act),
            # so the newest date is a max, not the first row seen.
            if last_signal_date is None or sig_dt > last_signal_date:
                last_signal_date = sig_dt

            # Recency weight: exponential decay from today
            days_ago = (today - sig_dt).days
            weight = math.exp(-decay_lambda * days_ago)

            ticker_totals[ticker] = ticker_totals.get(ticker, 0) + 1

            if outcome == "CORRECT":
                weighted_hits += weight
                raw_hits += 1
                ticker_hits[ticker] = ticker_hits.get(ticker, 0) + 1
                if ret is not None:
                    hit_returns.append(float(ret))
            else:
                weighted_misses += weight
                raw_misses += 1

        # Bayesian trust score with informed prior from source_trust_config
        # Instead of flat Beta(1,1), use the source's base_trust as prior.
        # Prior strength of 5 pseudo-observations: enough to bias new sources
        # toward their tier, but quickly overridden by real data.
        base_trust = _source_prior(src_type)
        prior_strength = 5.0
        alpha_prior = base_trust * prior_strength
        beta_prior = (1.0 - base_trust) * prior_strength
        trust = (weighted_hits + alpha_prior) / (
            weighted_hits + weighted_misses + alpha_prior + beta_prior
        )

        total_signals = raw_hits + raw_misses
        win_rate = raw_hits / total_signals if total_signals > 0 else 0.0
        avg_return = sum(hit_returns) / len(hit_returns) if hit_returns else 0.0

        # Best ticker: highest hit rate with at least 2 signals
        best_ticker = ""
        best_ticker_rate = 0.0
        for t, total in ticker_totals.items():
            if total >= 2:
                rate = ticker_hits.get(t, 0) / total
                if rate > best_ticker_rate:
                    best_ticker_rate = rate
                    best_ticker = t

        # Average lead time: hours between signal and the move
        # (approximated as eval_window * 24 / 2 for now; refined when we
        #  have intraday timestamps)
        eval_window = EVALUATION_WINDOWS.get(src_type, 7)
        avg_lead = eval_window * 24.0 / 2.0

        entry = {
            "source_type": src_type,
            "source_id": src_id,
            "trust_score": round(trust, 4),
            "hit_count": raw_hits,
            "miss_count": raw_misses,
            "total_signals": total_signals,
            "win_rate": round(win_rate, 4),
            "avg_lead_time_hours": round(avg_lead, 1),
            "avg_return_on_hits": round(avg_return, 4),
            "best_ticker": best_ticker,
            "last_signal_date": str(last_signal_date) if last_signal_date else "",
        }
        if use_corrected:
            entry["no_move_count"] = int(neutral.get("NO_MOVE", 0))
            entry["ineligible_count"] = int(neutral.get("INELIGIBLE", 0))
            entry["outcome_basis"] = basis
        sources.append(entry)

    # Rank by trust score descending
    sources.sort(key=lambda s: -s["trust_score"])
    for rank, s in enumerate(sources, 1):
        s["rank"] = rank
    return {"sources": sources, "total": len(sources), "outcome_basis": basis}


#: Limit on the one read below. Hermes gives a pass 480 s, plus 300 s for what
#: cannot stop at that budget; a read this slow is not worth waiting for.
_STORED_TRUST_TIMEOUT_MS = 30_000

#: One row per feed and distinct stored aggregate. Every column of the UPDATE in
#: ``_propagate_trust`` is here, so one matching row means nothing to write.
#: The CASE is ``feed_source_id_sql()`` written out (a test compares them).
_STORED_TRUST_SQL = """
    SELECT source_type,
           CASE WHEN substr(source_id, 1, 3) = 'qq_' AND position(':' in source_id) > 0
                THEN split_part(source_id, ':', 1) ELSE source_id END AS feed_id,
           trust_score, hit_count, miss_count, avg_lead_time_hours
    FROM signal_sources
    GROUP BY 1, 2, 3, 4, 5, 6
"""


def _trust_values(ts: Any, hits: Any, misses: Any, lead: Any) -> tuple[Any, ...]:
    """The four stored aggregates, comparable whether the column is NUMERIC or double precision."""
    return tuple(None if v is None else float(v) for v in (ts, hits, misses, lead))


def _sources_already_stored(engine: Engine, sources: list[dict[str, Any]]) -> set[tuple[str, str]]:
    """Keys of the sources whose rows all hold exactly the aggregates just computed.

    One read replaces a walk of short transactions per source. A source with no
    stored row, or with rows that disagree, is not in the set, so it is written.

    The read counts against the caller's budget, so it has its own limit
    (``_STORED_TRUST_TIMEOUT_MS``). It only saves work: if the database cancels
    or drops it, nothing is skipped and every source is written, as before.
    """
    if not sources:
        return set()
    try:
        with engine.connect() as conn:
            if getattr(getattr(conn, "dialect", None), "name", None) == "postgresql":
                conn.execute(text("SELECT set_config('statement_timeout', :ms, true)"),
                             {"ms": str(_STORED_TRUST_TIMEOUT_MS)})
            rows = conn.execute(text(_STORED_TRUST_SQL)).fetchall()
    except OperationalError as exc:
        log.warning("Trust propagation: stored values unreadable, writing every source: {e}", e=str(exc)[:200])
        return set()
    stored: dict[tuple[str, str], set[tuple[Any, ...]]] = {}
    for src_type, feed_id, ts, hits, misses, lead in rows:
        stored.setdefault((str(src_type), str(feed_id)), set()).add((ts, hits, misses, lead))
    current: set[tuple[str, str]] = set()
    for s in sources:
        key = _trust_source_key(s)
        held = stored.get(key, set())
        if len(held) == 1 and _trust_values(*next(iter(held))) == _trust_values(
            s["trust_score"], s["hit_count"], s["miss_count"], s["avg_lead_time_hours"],
        ):
            current.add(key)
    return current


def _propagate_trust(engine: Engine, entry: dict[str, Any]) -> int:
    """Write one source's aggregates to its signal_sources rows (50-row pages).

    One UPDATE per short transaction changes at most 50 rows for every
    source. A row that already holds the four values is left alone, and the
    returned count is of rows changed. On failure the exception carries
    ``trust_rows_propagated`` (rows of this source already committed).
    """
    src_type, src_id = entry["source_type"], entry["source_id"]
    params = {
        "keyed_prefix": f"{src_id}:" if src_id.startswith("qq_") else None,
        "keyed_len": len(src_id) + 1,
        "ts": entry["trust_score"], "hc": entry["hit_count"], "mc": entry["miss_count"],
        "alt": entry["avg_lead_time_hours"], "st": src_type, "si": src_id,
    }
    after_id = 0
    propagated = 0
    while True:
        changed = 0
        try:
            with tx.write_transaction(engine) as (conn, check):
                ids = [row[0] for row in conn.execute(text("""
                    SELECT id FROM signal_sources
                    WHERE id > :after_id AND source_type = :st
                      AND (source_id = :si
                           OR (CAST(:keyed_prefix AS TEXT) IS NOT NULL
                               AND substr(source_id, 1, :keyed_len) = :keyed_prefix))
                    ORDER BY id LIMIT 50
                """), {**params, "after_id": after_id}).fetchall()]
                if ids:
                    check()
                    changed = conn.execute(text("""
                        UPDATE signal_sources
                        SET trust_score = :ts, hit_count = :hc, miss_count = :mc,
                            avg_lead_time_hours = :alt
                        WHERE id IN :target_ids AND source_type = :st
                          AND (source_id = :si
                               OR (CAST(:keyed_prefix AS TEXT) IS NOT NULL
                                   AND substr(source_id, 1, :keyed_len) = :keyed_prefix))
                          AND (trust_score IS DISTINCT FROM CAST(:ts AS DOUBLE PRECISION)
                               OR hit_count IS DISTINCT FROM CAST(:hc AS INTEGER)
                               OR miss_count IS DISTINCT FROM CAST(:mc AS INTEGER)
                               OR avg_lead_time_hours IS DISTINCT FROM CAST(:alt AS DOUBLE PRECISION))
                    """).bindparams(bindparam("target_ids", expanding=True)),
                        {**params, "target_ids": ids}).rowcount
        except Exception as exc:
            if isinstance(exc, tx.CommitAcknowledgedCleanupError):
                propagated += int(changed)
            exc.trust_rows_propagated = propagated
            raise
        if not ids:
            break
        propagated += int(changed)
        after_id = max(ids)
    return propagated


def _trust_source_key(entry: dict[str, Any]) -> tuple[str, str]:
    return (str(entry["source_type"]), str(entry["source_id"]))


def update_trust_scores(
    engine: Engine,
    *,
    should_continue: Callable[[], bool] | None = None,
    resume_after: tuple[str, str] | list[str] | None = None,
) -> dict[str, Any]:
    """Recompute trust scores (``compute_trust_scores``) and propagate them.

    Updates the trust aggregates (``trust_score``, ``hit_count``,
    ``miss_count``, ``avg_lead_time_hours``) on every ``signal_sources`` row
    of each source that does not hold them yet. Trust decays by calendar day,
    so a later pass of the same day repeats most values; those sources are
    skipped (``propagated_rows`` 0) and their rows already hold the same
    numbers. The outcome basis follows
    ``GRID_TRUST_USE_CORRECTED_OUTCOMES``.

    Returns ranked list of source dicts.

    Resumable mode (``should_continue`` or ``resume_after`` given; Hermes,
    2026-11-18): propagation walks sources in ``(source_type, source_id)``
    order, skips every key ``<= resume_after``, and checks
    ``should_continue()`` before each source. When it returns False the walk
    stops and the result carries ``complete=False`` plus ``resume_after``
    (the last key written), so the next call carries on from there. At
    ~13.6k sources the full walk takes ~12-14 min on grid-svr, longer than
    the Hermes step that used to wrap it (measured before unchanged sources
    were skipped). ``sources`` then holds only the sources covered by this
    call, ranked; ``ranked_sources`` holds the full
    ranked list. With neither argument the behaviour is unchanged: every
    source, in rank order.
    """
    _ensure_tables(engine)
    result = compute_trust_scores(engine)
    resumable = should_continue is not None or resume_after is not None
    after = tuple(resume_after) if resume_after else None
    todo = result["sources"]
    if resumable:
        todo = sorted(
            (s for s in todo if after is None or _trust_source_key(s) > after),
            key=_trust_source_key,
        )
    already_stored = _sources_already_stored(engine, todo)
    complete = True
    last_key = after
    sources_updated: list[dict[str, Any]] = []
    for entry in todo:
        if should_continue is not None and not should_continue():
            complete = False
            break
        try:
            entry["propagated_rows"] = (
                0 if _trust_source_key(entry) in already_stored else _propagate_trust(engine, entry)
            )
        except Exception as exc:
            exc.trust_rows_updated = (
                sum(s.get("propagated_rows", 0) for s in sources_updated)
                + int(getattr(exc, "trust_rows_propagated", 0))
            )
            raise
        sources_updated.append(entry)
        last_key = _trust_source_key(entry)

    log.info(
        "Trust propagation: {w} of {n} sources had changed values, {r} rows written",
        w=sum(_trust_source_key(s) not in already_stored for s in sources_updated),
        n=len(sources_updated), r=sum(s["propagated_rows"] for s in sources_updated),
    )

    if resumable:
        sources_updated.sort(key=lambda s: s.get("rank", 0))
        log.info(
            "Trust scores propagated for {n} sources this pass ({b}); "
            "complete={c}, {left} left",
            n=len(sources_updated), b=result["outcome_basis"], c=complete,
            left=len(todo) - len(sources_updated),
        )
        return {
            "sources": sources_updated,
            "total": len(sources_updated),
            "outcome_basis": result["outcome_basis"],
            "complete": complete,
            "resume_after": None if complete else (list(last_key) if last_key else None),
            "ranked_sources": result["sources"],
        }

    log.info(
        "Trust scores updated for {n} sources ({b}). "
        "Top: {top_id} ({top_ts:.3f}), Bottom: {bot_id} ({bot_ts:.3f})",
        n=len(sources_updated), b=result["outcome_basis"],
        top_id=sources_updated[0]["source_id"] if sources_updated else "N/A",
        top_ts=sources_updated[0]["trust_score"] if sources_updated else 0,
        bot_id=sources_updated[-1]["source_id"] if sources_updated else "N/A",
        bot_ts=sources_updated[-1]["trust_score"] if sources_updated else 0,
    )

    return {"sources": sources_updated, "total": len(sources_updated), "outcome_basis": result["outcome_basis"]}


# ── 2b. Cached Trust Score Read Path (perf 2026-05-16) ─────────────────────

# Stale-while-revalidate threshold — if cache is older than this, fall back to
# live recompute (heavy). Nightly flow refreshes well within this window.
_TRUST_CACHE_MAX_AGE_HOURS: int = 24


def write_trust_scores_cache(engine: Engine, payload: dict[str, Any]) -> int:
    """Persist the output of update_trust_scores() to source_trust_scores_cached.

    Called by the nightly Prefect flow (flows/refresh_trust_scores.py). The
    dashboard cold path then reads via load_trust_scores_cached() instead of
    recomputing 2,771 sources on every hit (was ~12s).

    Returns number of rows upserted.
    """
    _ensure_tables(engine)
    sources = payload.get("sources", [])
    if not sources:
        log.warning("write_trust_scores_cache: empty payload, skipping")
        return 0

    written = 0
    with engine.begin() as conn:
        # Truncate-and-insert is simpler than per-row UPSERT for ~3K rows and
        # avoids stale entries for sources that disappeared from signal_sources.
        conn.execute(text("DELETE FROM source_trust_scores_cached"))
        for s in sources:
            conn.execute(text("""
                INSERT INTO source_trust_scores_cached
                    (source_type, source_id, trust_score, breakdown, updated_at)
                VALUES (:st, :si, :ts, CAST(:bd AS JSONB), NOW())
            """), {
                "st": s["source_type"],
                "si": s["source_id"],
                "ts": float(s["trust_score"]),
                "bd": json.dumps(s),
            })
            written += 1
    log.info("write_trust_scores_cache: wrote {n} rows", n=written)
    return written


def load_trust_scores_cached(
    engine: Engine,
    max_age_hours: int = _TRUST_CACHE_MAX_AGE_HOURS,
) -> dict[str, Any] | None:
    """Read pre-computed trust scores from cache table.

    Returns the same shape as update_trust_scores() — {"sources": [...], "total": N}
    — so the dashboard call site can be a drop-in swap.

    Returns None if the cache is empty or staler than max_age_hours so the
    caller can fall back to a live recompute (stale-while-revalidate).

    Perf 2026-05-16: this replaces the 11-15s update_trust_scores() call on
    the dashboard cold path with a single indexed SELECT (~50ms).
    """
    _ensure_tables(engine)
    with engine.connect() as conn:
        # Reject the whole cache if the freshest row is older than the
        # threshold — we don't want to serve a stale snapshot when the
        # nightly flow has been failing for a week.
        freshest = conn.execute(text("""
            SELECT MAX(updated_at) FROM source_trust_scores_cached
        """)).scalar()
        if freshest is None:
            log.info("load_trust_scores_cached: cache empty, signal fallback")
            return None
        age_hours = (datetime.now(timezone.utc) - freshest).total_seconds() / 3600.0
        if age_hours > max_age_hours:
            log.warning(
                "load_trust_scores_cached: cache stale ({h:.1f}h > {m}h), signal fallback",
                h=age_hours, m=max_age_hours,
            )
            return None

        rows = conn.execute(text("""
            SELECT source_type, source_id, trust_score, breakdown
            FROM source_trust_scores_cached
            ORDER BY trust_score DESC
        """)).fetchall()

    sources: list[dict[str, Any]] = []
    for rank, (src_type, src_id, ts, bd) in enumerate(rows, 1):
        # breakdown JSONB stores the full dict written by update_trust_scores;
        # JSONB columns come back as dict already on psycopg2/asyncpg.
        if isinstance(bd, str):
            try:
                bd = json.loads(bd)
            except (json.JSONDecodeError, TypeError):
                bd = {}
        if not isinstance(bd, dict):
            bd = {}
        bd.setdefault("source_type", src_type)
        bd.setdefault("source_id", src_id)
        bd.setdefault("trust_score", float(ts))
        bd["rank"] = rank
        sources.append(bd)

    log.info("load_trust_scores_cached: served {n} sources from cache", n=len(sources))
    return {"sources": sources, "total": len(sources)}


# ── 2c. Pre-registered prune list (S16, prune_rule_v1) ───────────────────

PRUNE_RULE_VERSION = "prune_rule_v1"
PRUNE_VERDICTS = frozenset({"NO_EDGE", "ANTI_EDGE"})


@dataclass(frozen=True)
class PruneSet:
    """Units an operator-approved ``prune_rule_v1`` list gives weight 0."""

    source_types: frozenset[str]
    feeds: frozenset[tuple[str, str]]
    oracle_models: frozenset[str]
    astrogrid_models: frozenset[str]
    path: str = ""

    def is_source_pruned(self, source_type: str | None, source_id: str | None = None) -> bool:
        """True if the source type, or its (source_type, feed id), is pruned."""
        if not source_type:
            return False
        if source_type in self.source_types:
            return True
        if source_id is None:
            return False
        return (source_type, feed_source_id(source_id)) in self.feeds


_PRUNE_CACHE: dict[tuple[str, float], PruneSet | None] = {}


def parse_prune_list(payload: Any, path: str = "") -> PruneSet:
    """Build a ``PruneSet`` from a prune-list document.

    Raises ``TypeError`` for a malformed document and ``ValueError`` for a
    different rule version.

    Only ``NO_EDGE`` / ``ANTI_EDGE`` units are kept; ``EDGE`` and
    ``INSUFFICIENT`` entries (if present) never change a weight.
    """
    if not isinstance(payload, dict):
        raise TypeError("prune list must be a JSON object")
    if payload.get("rule_version") != PRUNE_RULE_VERSION:
        raise ValueError(f"prune list rule_version must be {PRUNE_RULE_VERSION!r}")
    units = payload.get("units")
    if not isinstance(units, list):
        raise TypeError("prune list 'units' must be a list")
    source_types: set[str] = set()
    feeds: set[tuple[str, str]] = set()
    oracle_models: set[str] = set()
    astrogrid_models: set[str] = set()
    for unit in units:
        if not isinstance(unit, dict) or unit.get("verdict") not in PRUNE_VERDICTS:
            continue
        family = unit.get("family")
        if family == "signal_source_type" and isinstance(unit.get("source_type"), str):
            source_types.add(unit["source_type"])
        elif (family == "signal_feed" and isinstance(unit.get("source_type"), str)
              and isinstance(unit.get("source_id"), str)):
            feeds.add((unit["source_type"], feed_source_id(unit["source_id"])))
        elif family == "oracle_model" and isinstance(unit.get("unit"), str):
            oracle_models.add(unit["unit"])
        elif family == "astrogrid_model" and isinstance(unit.get("unit"), str):
            astrogrid_models.add(unit["unit"])
    return PruneSet(
        frozenset(source_types), frozenset(feeds),
        frozenset(oracle_models), frozenset(astrogrid_models), path,
    )


def active_prune_set() -> PruneSet | None:
    """The operator-approved prune set, or ``None`` when pruning is off.

    Off unless ``GRID_TRUST_PRUNE_NO_EDGE`` is true and
    ``GRID_TRUST_PRUNE_LIST_PATH`` names a readable ``prune_rule_v1`` list.
    Any problem with the file fails open (no pruning) with a warning: a broken
    list must not silently zero sources.
    """
    try:
        from config import settings as _settings
    except Exception:  # noqa: BLE001
        return None
    if not bool(getattr(_settings, "GRID_TRUST_PRUNE_NO_EDGE", False)):
        return None
    path = str(getattr(_settings, "GRID_TRUST_PRUNE_LIST_PATH", "") or "").strip()
    if not path:
        log.warning("GRID_TRUST_PRUNE_NO_EDGE is on but GRID_TRUST_PRUNE_LIST_PATH is empty; not pruning")
        return None
    import os

    try:
        mtime = os.stat(path).st_mtime
    except OSError as exc:
        log.warning("Prune list {p} unreadable ({e}); not pruning", p=path, e=str(exc))
        return None
    key = (path, mtime)
    if key in _PRUNE_CACHE:
        return _PRUNE_CACHE[key]
    try:
        with open(path, encoding="utf-8") as fh:
            prune = parse_prune_list(json.load(fh), path)
    except (OSError, ValueError, TypeError) as exc:
        log.warning("Prune list {p} rejected ({e}); not pruning", p=path, e=str(exc))
        prune = None
    _PRUNE_CACHE.clear()
    _PRUNE_CACHE[key] = prune
    return prune


# ── 3. Get Trusted Sources ────────────────────────────────────────────────

def get_trusted_sources(
    engine: Engine,
    min_signals: int = 5,
    min_trust: float = 0.6,
) -> list[SourceScore]:
    """Return sources above the trust threshold with enough history.

    This is the primary query for the recommendation engine: only amplify
    signals from sources that have proven themselves.

    Args:
        engine: SQLAlchemy engine.
        min_signals: Minimum scored signals required.
        min_trust: Minimum trust_score to qualify.

    Returns:
        List of SourceScore sorted by trust_score descending.
    """
    _ensure_tables(engine)

    params: dict[str, Any] = {"min_sig": min_signals, "min_trust": min_trust}
    if use_corrected_outcomes():
        # Same aggregates (written by update_trust_scores from the corrected
        # basis); a row counts when its corrected outcome is CORRECT/WRONG.
        scored_filter = (
            "EXISTS (SELECT 1 FROM signal_source_outcomes o "
            "WHERE o.signal_source_id = signal_sources.id "
            "AND o.evaluation_version = :version "
            "AND o.outcome IN ('CORRECT', 'WRONG'))"
        )
        params["version"] = corrected_outcome_version()
    else:
        scored_filter = "outcome IN ('CORRECT', 'WRONG')"
    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT source_type, {feed_id} AS source_id,
                   trust_score, hit_count, miss_count,
                   avg_lead_time_hours,
                   MAX(signal_date) AS last_signal,
                   COUNT(*) AS total_signals
            FROM signal_sources
            WHERE {scored_filter}
            GROUP BY source_type, {feed_id}, trust_score, hit_count,
                     miss_count, avg_lead_time_hours
            HAVING (hit_count + miss_count) >= :min_sig
               AND trust_score >= :min_trust
            ORDER BY trust_score DESC
        """.replace("{feed_id}", feed_source_id_sql("source_id"))
           .replace("{scored_filter}", scored_filter)),
            params).fetchall()

    prune = active_prune_set()
    if prune is not None:
        kept = [r for r in rows if not prune.is_source_pruned(r[0], r[1])]
        if len(kept) != len(rows):
            log.info("Trusted sources: {n} pruned by {p}", n=len(rows) - len(kept), p=PRUNE_RULE_VERSION)
        rows = kept

    results: list[SourceScore] = []
    for rank, r in enumerate(rows, 1):
        src_type, src_id, trust, hits, misses, lead_time, last_sig, total = r
        total_scored = (hits or 0) + (misses or 0)
        wr = (hits or 0) / total_scored if total_scored > 0 else 0.0

        results.append(SourceScore(
            source_type=src_type,
            source_id=src_id,
            trust_score=float(trust or 0.5),
            hit_count=int(hits or 0),
            miss_count=int(misses or 0),
            total_signals=int(total or 0),
            win_rate=round(wr, 4),
            avg_lead_time_hours=float(lead_time or 0.0),
            avg_return_on_hits=0.0,  # filled from update_trust_scores cache
            best_ticker="",          # filled from update_trust_scores cache
            last_signal_date=str(last_sig) if last_sig else "",
            rank=rank,
        ))

    log.info(
        "Trusted sources: {n} sources meet criteria (min_signals={ms}, min_trust={mt})",
        n=len(results), ms=min_signals, mt=min_trust,
    )
    return results


# ── 4. Get Insider Edge ───────────────────────────────────────────────────

def get_insider_edge(engine: Engine, ticker: str) -> dict[str, Any] | None:
    """Check for intelligence signals on a specific ticker.

    Queries recent congressional trades, insider filings, and dark pool
    activity for the given ticker, weighted by source trust scores.

    Returns structured dict or None if no intelligence is available.
    """
    _ensure_tables(engine)
    edge: dict[str, Any] = {
        "ticker": ticker,
        "congressional": [],
        "insider": [],
        "darkpool": [],
        "has_signal": False,
    }

    with engine.connect() as conn:
        # Congressional trades (last 45 days)
        cong_rows = conn.execute(text("""
            SELECT source_id, signal_type, signal_date, signal_value,
                   trust_score, outcome, outcome_return, metadata
            FROM signal_sources
            WHERE source_type = 'congressional'
              AND ticker = :t
              AND signal_date >= NOW() - INTERVAL ':days days'
            ORDER BY signal_date DESC
        """.replace(":days", str(CONGRESSIONAL_LOOKBACK_DAYS))), {"t": ticker}).fetchall()

        for r in cong_rows:
            edge["congressional"].append({
                "member": r[0],
                "signal_type": r[1],
                "date": str(r[2]),
                "price": float(r[3]) if r[3] else None,
                "trust_score": float(r[4]) if r[4] else 0.5,
                "outcome": r[5],
                "return": float(r[6]) if r[6] else None,
                "metadata": r[7],
            })

        # Insider filings (last 30 days)
        insider_rows = conn.execute(text("""
            SELECT source_id, signal_type, signal_date, signal_value,
                   trust_score, outcome, outcome_return, metadata
            FROM signal_sources
            WHERE source_type = 'insider'
              AND ticker = :t
              AND signal_date >= NOW() - INTERVAL ':days days'
            ORDER BY signal_date DESC
        """.replace(":days", str(INSIDER_LOOKBACK_DAYS))), {"t": ticker}).fetchall()

        for r in insider_rows:
            edge["insider"].append({
                "insider": r[0],
                "signal_type": r[1],
                "date": str(r[2]),
                "price": float(r[3]) if r[3] else None,
                "trust_score": float(r[4]) if r[4] else 0.5,
                "outcome": r[5],
                "return": float(r[6]) if r[6] else None,
                "metadata": r[7],
            })

        # Dark pool unusual volume (last 7 days)
        dp_rows = conn.execute(text("""
            SELECT source_id, signal_type, signal_date, signal_value,
                   trust_score, outcome, outcome_return, metadata
            FROM signal_sources
            WHERE source_type = 'darkpool'
              AND ticker = :t
              AND signal_date >= NOW() - INTERVAL ':days days'
            ORDER BY signal_date DESC
        """.replace(":days", str(DARKPOOL_LOOKBACK_DAYS))), {"t": ticker}).fetchall()

        for r in dp_rows:
            edge["darkpool"].append({
                "source": r[0],
                "signal_type": r[1],
                "date": str(r[2]),
                "price": float(r[3]) if r[3] else None,
                "trust_score": float(r[4]) if r[4] else 0.5,
                "outcome": r[5],
                "return": float(r[6]) if r[6] else None,
                "metadata": r[7],
            })

    has_signal = bool(
        edge["congressional"] or edge["insider"] or edge["darkpool"]
    )
    edge["has_signal"] = has_signal

    if not has_signal:
        return None

    # Compute aggregate signal_typeal signal weighted by trust
    buy_weight = 0.0
    sell_weight = 0.0
    for category in ("congressional", "insider", "darkpool"):
        for sig in edge[category]:
            ts = sig.get("trust_score", 0.5)
            if sig["signal_type"] == "BUY":
                buy_weight += ts
            else:
                sell_weight += ts

    edge["net_signal_type"] = "BUY" if buy_weight > sell_weight else "SELL"
    edge["signal_type_confidence"] = round(
        max(buy_weight, sell_weight) / (buy_weight + sell_weight)
        if (buy_weight + sell_weight) > 0 else 0.5,
        4,
    )

    log.info(
        "Insider edge for {t}: {c} congressional, {i} insider, {d} darkpool — "
        "net {dir} (confidence {conf:.1%})",
        t=ticker,
        c=len(edge["congressional"]),
        i=len(edge["insider"]),
        d=len(edge["darkpool"]),
        dir=edge["net_signal_type"],
        conf=edge["signal_type_confidence"],
    )
    return edge


# ── 5. Detect Convergence ─────────────────────────────────────────────────

def detect_convergence(
    engine: Engine,
    ticker: str | None = None,
) -> list[dict[str, Any]]:
    """Find tickers where 3+ independent source types agree on signal_type.

    A convergence event is the highest-conviction signal the system produces.
    E.g., congressional BUY + insider cluster buy + bullish dark pool = convergence.

    Args:
        engine: SQLAlchemy engine.
        ticker: Optional — limit search to a single ticker.

    Returns:
        List of convergence event dicts with combined confidence.

    Read-only: it runs on GET paths (thesis, risk, money-flow), so it does
    not call ``_ensure_tables`` — ``signal_sources`` is owned by schema.sql
    and the writer paths (``register_signal``, scoring) that ensure it.
    """
    events: list[dict[str, Any]] = []
    now = datetime.now(timezone.utc)

    # Look at recent signals (last 14 days) that are still relevant
    params: dict[str, Any] = {"lookback": date.today() - timedelta(days=14)}
    if use_corrected_outcomes():
        # Corrected basis: drop only signals already graded WRONG; a legacy
        # "WRONG" that was really a dead-band move or unpriced stays live.
        params["version"] = corrected_outcome_version()
        query = text(
            "SELECT s.ticker, s.source_type, s.source_id, s.signal_type, "
            "       s.signal_date, s.trust_score "
            "FROM signal_sources s "
            "WHERE s.signal_date >= :lookback "
            "  AND NOT EXISTS (SELECT 1 FROM signal_source_outcomes o "
            "                  WHERE o.signal_source_id = s.id "
            "                    AND o.evaluation_version = :version "
            "                    AND o.outcome = 'WRONG') "
            + ("  AND s.ticker = :ticker " if ticker else "")
            + "ORDER BY s.ticker, s.signal_date DESC"
        )
        if ticker:
            params["ticker"] = ticker
    elif ticker:
        params["ticker"] = ticker
        query = text(
            "SELECT ticker, source_type, source_id, signal_type, "
            "       signal_date, trust_score "
            "FROM signal_sources "
            "WHERE signal_date >= :lookback "
            "  AND outcome IN ('PENDING', 'CORRECT') "
            "  AND ticker = :ticker "
            "ORDER BY ticker, signal_date DESC"
        )
    else:
        query = text(
            "SELECT ticker, source_type, source_id, signal_type, "
            "       signal_date, trust_score "
            "FROM signal_sources "
            "WHERE signal_date >= :lookback "
            "  AND outcome IN ('PENDING', 'CORRECT') "
            "ORDER BY ticker, signal_date DESC"
        )

    with engine.connect() as conn:
        rows = conn.execute(query, params).fetchall()

    if not rows:
        return events

    # prune_rule_v1: NO_EDGE / ANTI_EDGE units carry weight 0 -- they neither
    # count towards the source threshold nor the combined confidence.
    prune = active_prune_set()
    if prune is not None:
        rows = [r for r in rows if not prune.is_source_pruned(r[1], r[2])]

    # Group by ticker
    ticker_signals: dict[str, list[dict]] = {}
    for r in rows:
        t = r[0]
        ticker_signals.setdefault(t, []).append({
            "source_type": r[1],
            "source_id": r[2],
            "signal_type": r[3],
            "signal_date": str(r[4]),
            "trust_score": float(r[5]) if r[5] else 0.5,
        })

    for t, signals in ticker_signals.items():
        # Count distinct source types per signal_type
        buy_sources: dict[str, dict] = {}
        sell_sources: dict[str, dict] = {}

        for sig in signals:
            st = sig["source_type"]
            # Only count one signal per source_type (most recent)
            if sig["signal_type"] == "BUY" and st not in buy_sources:
                buy_sources[st] = sig
            elif sig["signal_type"] == "SELL" and st not in sell_sources:
                sell_sources[st] = sig

        # Check for convergence (3+ independent source types)
        for signal_type, sources_map in [("BUY", buy_sources), ("SELL", sell_sources)]:
            if len(sources_map) >= MIN_CONVERGENCE_SOURCES:
                # Combined confidence = weighted average of trust scores
                trust_sum = sum(s["trust_score"] for s in sources_map.values())
                combined = trust_sum / len(sources_map)

                events.append({
                    "ticker": t,
                    "signal_type": signal_type,
                    "source_count": len(sources_map),
                    "sources": [
                        {
                            "source_type": st,
                            "source_id": s["source_id"],
                            "trust_score": s["trust_score"],
                            "signal_date": s["signal_date"],
                        }
                        for st, s in sources_map.items()
                    ],
                    "combined_confidence": round(combined, 4),
                    "detected_at": now.isoformat(),
                })

    # Sort by combined confidence descending
    events.sort(key=lambda e: -e["combined_confidence"])

    log.info(
        "Convergence detection: {n} events found across {t} tickers",
        n=len(events), t=len(set(e["ticker"] for e in events)) if events else 0,
    )

    # Push convergence alerts to connected WebSocket clients
    try:
        from api.main import broadcast_event
        for ev in events:
            sources_desc = ", ".join(
                f"{s['source_type']}({s['source_id']})"
                for s in ev.get("sources", [])
            )
            broadcast_event("alert", {
                "severity": "high",
                "message": (
                    f"Convergence: {ev['source_count']} sources "
                    f"{ev['signal_type']} on {ev['ticker']} — {sources_desc}"
                ),
                "ticker": ev["ticker"],
                "signal_type": ev["signal_type"],
                "source_count": ev["source_count"],
                "combined_confidence": ev["combined_confidence"],
            })
    except Exception:
        pass  # graceful degradation if API module not loaded

    return events


# ── 6. Generate Trust Report ──────────────────────────────────────────────

def generate_trust_report(
    engine: Engine,
    *,
    trust_result: dict[str, Any] | None = None,
    convergence: list[dict[str, Any]] | None = None,
) -> str:
    """Generate a human-readable trust scoring report.

    Includes:
      - Top 10 most trusted sources across all types
      - Bottom 10 (consistently wrong — contrarian indicator candidates)
      - Convergence events in last 7 days
      - LLM narrative if available

    ``trust_result`` / ``convergence``: a caller that has just run
    ``update_trust_scores`` / ``detect_convergence`` (``run_trust_cycle``)
    passes their output so the report does not run them a second time.
    Before 2026-11-18 every trust cycle propagated all ~13.6k sources twice
    (~12 min each on grid-svr), once for the cycle and once here.
    """
    _ensure_tables(engine)

    # Get all scored sources
    if trust_result is None:
        trust_result = update_trust_scores(engine)
    all_sources = trust_result.get("sources", [])

    top_10 = all_sources[:10]
    bottom_10 = list(reversed(all_sources[-10:])) if len(all_sources) >= 10 else list(reversed(all_sources))

    # Convergence events
    if convergence is None:
        convergence = detect_convergence(engine)
    recent_convergence = [
        e for e in convergence
        if e.get("detected_at", "") >= (datetime.now(timezone.utc) - timedelta(days=7)).isoformat()
    ]

    # Build report
    lines = [
        "===============================================================",
        "  GRID Intelligence — Source Trust Report",
        "===============================================================",
        "",
        f"Total tracked sources: {len(all_sources)}",
        f"Report generated: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}",
        "",
    ]

    # Top trusted
    lines.append("-- Top 10 Most Trusted Sources --")
    if top_10:
        for s in top_10:
            lines.append(
                f"  #{s['rank']:>2}  {s['source_type']:>14} | {s['source_id']:<25} "
                f"trust={s['trust_score']:.3f}  "
                f"win_rate={s['win_rate']:.1%}  "
                f"({s['hit_count']}H/{s['miss_count']}M)  "
                f"best={s['best_ticker'] or 'N/A'}"
            )
    else:
        lines.append("  No scored sources yet.")
    lines.append("")

    # Bottom (contrarian candidates)
    lines.append("-- Bottom 10 (Contrarian Indicator Candidates) --")
    if bottom_10:
        for s in bottom_10:
            lines.append(
                f"  #{s['rank']:>2}  {s['source_type']:>14} | {s['source_id']:<25} "
                f"trust={s['trust_score']:.3f}  "
                f"win_rate={s['win_rate']:.1%}  "
                f"({s['hit_count']}H/{s['miss_count']}M)"
            )
    else:
        lines.append("  No scored sources yet.")
    lines.append("")

    # Convergence events
    lines.append("-- Convergence Events (Last 7 Days) --")
    if recent_convergence:
        for e in recent_convergence:
            src_list = ", ".join(
                f"{s['source_type']}({s['trust_score']:.2f})"
                for s in e["sources"]
            )
            lines.append(
                f"  {e['ticker']} {e['signal_type']} — "
                f"{e['source_count']} sources, "
                f"confidence={e['combined_confidence']:.3f}  "
                f"[{src_list}]"
            )
    else:
        lines.append("  No convergence events in the last 7 days.")
    lines.append("")

    # Try LLM narrative
    llm_narrative = _get_llm_trust_narrative(all_sources, recent_convergence)
    if llm_narrative:
        lines.extend([
            "-- LLM Analysis --",
            llm_narrative,
            "",
        ])

    lines.append("===============================================================")

    report = "\n".join(lines)
    log.info("Trust report generated ({n} lines)", n=len(lines))
    return report


def _get_llm_trust_narrative(
    sources: list[dict],
    convergence_events: list[dict],
) -> str | None:
    """Ask local LLM for pattern analysis. Returns None if unavailable."""
    try:
        from llm.router import get_llm, Tier

        llm = get_llm(Tier.REASON)
        if not llm.is_available:
            return None
    except Exception:
        return None

    top_5 = sources[:5] if sources else []
    bottom_5 = sources[-5:] if sources else []

    prompt = (
        "You are analyzing signal source trust scores for GRID.\n\n"
        "Top 5 trusted sources:\n"
        + "\n".join(
            f"  {s['source_type']}/{s['source_id']}: trust={s['trust_score']:.3f}, "
            f"win_rate={s['win_rate']:.1%}, signals={s['total_signals']}"
            for s in top_5
        )
        + "\n\nBottom 5:\n"
        + "\n".join(
            f"  {s['source_type']}/{s['source_id']}: trust={s['trust_score']:.3f}, "
            f"win_rate={s['win_rate']:.1%}, signals={s['total_signals']}"
            for s in bottom_5
        )
        + f"\n\nConvergence events: {len(convergence_events)}\n"
        + "\n".join(
            f"  {e['ticker']} {e['signal_type']} ({e['source_count']} sources, "
            f"confidence={e['combined_confidence']:.3f})"
            for e in convergence_events[:5]
        )
        + "\n\nWhat patterns stand out? Any sources worth investigating further? "
        "Any convergence events that look especially actionable? "
        "When evaluating a source's accuracy, assess whether it correctly identified "
        "the LEVER (actor + action + valve) or merely reported CONDITIONS "
        "(volume, volatility, sentiment). Sources that name levers are more trustworthy. "
        "Be concise (3-5 bullets)."
    )

    try:
        response = llm.generate(
            prompt=prompt,
            system="Evaluate source reliability 0-1. Key factors: recency, hit rate, source type, signal frequency. Distinguish sources that identified a specific LEVER (actor + valve) from those that merely described CONDITIONS. Output: score + one-line reasoning per source. Flag convergence events worth acting on.",
            temperature=0.3,
        )
        if response and isinstance(response, dict):
            return response.get("response", response.get("text", ""))
        if isinstance(response, str):
            return response
        return None
    except Exception as exc:
        log.debug("LLM trust narrative failed: {e}", e=str(exc))
        return None


# ── 7. Run Trust Cycle ────────────────────────────────────────────────────

def _score_forward_outcomes(engine: Engine) -> dict[str, Any]:
    """Append corrected outcomes when the operator flag is on; never raises.

    ``evaluation.signal_outcomes.score_forward`` writes only to
    ``signal_source_outcomes`` (versioned, append-only). It does not change
    ``signal_sources.outcome`` or any trust score computed from it.
    """
    try:
        from config import settings as _settings
    except Exception:  # noqa: BLE001
        return {"skipped": "settings unavailable"}
    if not bool(getattr(_settings, "GRID_ENABLE_SIGNAL_OUTCOME_FORWARD_SCORING", False)):
        return {"skipped": "GRID_ENABLE_SIGNAL_OUTCOME_FORWARD_SCORING off"}
    try:
        from evaluation.signal_outcomes import score_forward

        result = score_forward(engine)
        log.info(
            "Forward signal outcomes: {w} written of {r} evaluated ({o})",
            w=result.get("written", 0), r=result.get("rows", 0), o=result.get("by_outcome", {}),
        )
        return result
    except Exception as exc:  # noqa: BLE001 -- a side table must not stop the cycle
        log.warning("Forward signal outcome scoring failed: {e}", e=str(exc))
        return {"error": str(exc)}


def _sync_actor_trust(
    engine: Engine,
    scored: list[dict[str, Any]],
    should_continue: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Give the rows of sources without a computed trust their actor's score."""
    from intelligence.actor_signal_bridge import sync_actor_trust_to_signal_sources

    return sync_actor_trust_to_signal_sources(
        engine,
        scored_sources={_trust_source_key(s) for s in scored},
        should_continue=should_continue,
    )


def run_trust_cycle(
    engine: Engine,
    *,
    should_continue: Callable[[], bool] | None = None,
    progress: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Orchestrate the full trust scoring cycle.

    Steps:
      1. Score pending signals against actual price outcomes
      2. Update trust scores with Bayesian recency weighting
      3. Sync actor trust scores to the sources step 2 has no score for
      4. Detect convergence events
      5. Generate human-readable report (from steps 2 and 4)

    Designed to be called by hermes_operator on a recurring schedule.

    Order and end state. A scored source's rows hold its computed trust, and
    the rows of any other source its actor's score, before convergence reads
    them. Until 2026-12-29 the sync ran first and wrote every row with a known
    actor, about 1.07 million in one transaction, and the propagation then put
    the computed trust back on the scored ones: the same end state, with
    nearly every row written twice a cycle. The sync now leaves scored sources
    alone, so it needs the finished propagation's list and runs after it.

    Resumable (``should_continue`` and/or ``progress`` given, as Hermes
    does): ``progress`` is a caller-owned dict that carries the cycle across
    calls. A call with an empty ``progress`` scores pending signals and writes
    forward outcomes, then starts propagation. When
    ``should_continue()`` turns False mid-propagation, the call returns
    ``{"complete": False, ...}``, and ``progress`` keeps the scoring result
    and the last propagated key. The next call skips straight to propagation
    from that key. When propagation finishes, the actor sync, convergence and
    the report run, ``progress`` is cleared, and the result carries
    ``complete=True``. ``should_continue`` is checked between sources only, so
    the pre-propagation steps and one source's pages always run to completion.
    A sync cut short by it leaves the rest to the next cycle.
    With neither argument the cycle runs to completion in one call.

    Returns:
        dict with scoring, trust_update, convergence, report, complete, and the
        actor sync's committed rows and, when it stopped early, why.
    """
    if progress is None:
        progress = {}

    if progress.get("stage") != "propagate":
        log.info("=== Trust Scoring Cycle Starting ===")

        # 1. Score pending signals
        scoring = score_pending_signals(engine)

        # 1b. Corrected outcomes (additive table; legacy column untouched).
        forward_outcomes = _score_forward_outcomes(engine)

        progress.clear()
        progress.update({
            "stage": "propagate",
            "resume_after": None,
            "passes": 0,
            "propagated_sources": 0,
            "scoring": scoring,
            "forward_outcomes": forward_outcomes,
        })
    else:
        log.info(
            "=== Trust Scoring Cycle resuming propagation after {k} (pass {p}) ===",
            k=progress.get("resume_after"), p=int(progress.get("passes", 0)) + 1,
        )

    progress["passes"] = int(progress.get("passes", 0)) + 1
    resumable = should_continue is not None or progress.get("resume_after") is not None

    # 2. Update trust scores
    if resumable:
        trust_update = update_trust_scores(
            engine,
            should_continue=should_continue,
            resume_after=progress.get("resume_after"),
        )
    else:
        trust_update = update_trust_scores(engine)
    progress["propagated_sources"] = (
        int(progress.get("propagated_sources", 0)) + int(trust_update.get("total", 0))
    )
    scoring = progress.get("scoring") or {}

    if not trust_update.get("complete", True):
        progress["resume_after"] = trust_update.get("resume_after")
        log.info(
            "=== Trust Scoring Cycle paused: {n} sources propagated so far "
            "(pass {p}), resumes after {k} ===",
            n=progress["propagated_sources"], p=progress["passes"],
            k=progress["resume_after"],
        )
        return {
            "complete": False,
            "passes": progress["passes"],
            "propagated_sources": progress["propagated_sources"],
            "resume_after": progress["resume_after"],
            "scoring": scoring,
        }

    ranked = trust_update.pop("ranked_sources", None)
    report_input = {"sources": ranked if ranked is not None else trust_update.get("sources", [])}

    # 3. Actor scores for the sources without a computed trust
    actor_sync = _sync_actor_trust(engine, report_input["sources"], should_continue)

    # 4. Detect convergence
    convergence = detect_convergence(engine)

    # 5. Generate report from the propagation and convergence just done
    report = generate_trust_report(engine, trust_result=report_input, convergence=convergence)

    result = {
        "complete": True,
        "passes": progress.get("passes", 1),
        "scoring": scoring,
        "forward_outcomes": progress.get("forward_outcomes"),
        "trust_update": trust_update,
        "convergence": convergence,
        "convergence_count": len(convergence),
        "actor_trust_synced": actor_sync["rows"],
        "actor_trust_sync_incomplete": actor_sync["incomplete"],
        "report": report,
    }
    sources_total = len(report_input["sources"])
    progress.clear()

    log.info(
        "=== Trust Scoring Cycle Complete: "
        "{s} scored, {t} sources updated, {c} convergence events ===",
        s=scoring.get("scored", 0),
        t=sources_total,
        c=len(convergence),
    )
    return result


# ── Convenience: Register a New Signal ────────────────────────────────────

def register_signal(
    engine: Engine,
    source_type: str,
    source_id: str,
    ticker: str,
    signal_type: str,
    signal_date: datetime | None = None,
    signal_value: float | None = None,
    metadata: dict | None = None,
) -> int | None:
    """Insert a new signal into the tracking system.

    This is called by ingestion modules when they discover a signal
    (congressional trade, insider filing, dark pool print, etc.).

    Args:
        engine: SQLAlchemy engine.
        source_type: One of 'congressional', 'insider', 'darkpool', 'social', 'scanner'.
        source_id: Identifier for the specific source (member name, etc.).
        ticker: Stock ticker.
        signal_type: 'BUY' or 'SELL'.
        signal_date: When the signal was generated (defaults to now).
        signal_value: Price at signal time (auto-fetched if None).
        metadata: Optional extra context (filing URL, trade size, etc.).

    Returns:
        Row ID of the inserted signal, or None on failure.
    """
    _ensure_tables(engine)

    if signal_type not in ("BUY", "SELL"):
        log.warning("Invalid signal_type '{d}' for signal registration", d=signal_type)
        return None

    if is_placeholder_ticker(ticker, listed=True):
        log.warning("register_signal: no ticker ({t!r}) from {st}, not stored", t=ticker, st=source_type)
        return None

    # 2026-04-29: noise gate — sources that the replay backtester proved have
    # zero directional lift get registered as PENDING-but-no-BUY/SELL. We
    # still capture the trade event for audit + co-occurrence analysis, but
    # we don't let it vote directionally on predictions.
    #
    # Verdicts come from `python -m scripts.signal_replay_backtest`.
    # Add a source_type here only after replay shows |lift| < 0.5% on n>=200.
    if source_type in _DIRECTIONAL_NOISE_SOURCES:
        log.debug(
            "register_signal: skipping BUY/SELL for noise source '{st}' "
            "(replay-verified zero lift)",
            st=source_type,
        )
        return None

    now = datetime.now(timezone.utc)
    sig_date = signal_date or now

    # Auto-fetch price if not provided
    if signal_value is None:
        sig_dt = sig_date.date() if hasattr(sig_date, "date") else sig_date
        signal_value = _get_price_near_date(engine, ticker, sig_dt)

    # Use informed prior from source_trust_config for initial trust score
    try:
        from intelligence.source_trust_config import get_trust as _get_source_trust
        initial_trust = _get_source_trust(source_type).get("base_trust", 0.5)
    except Exception:
        initial_trust = 0.5

    try:
        with engine.begin() as conn:
            result = conn.execute(text("""
                INSERT INTO signal_sources
                    (source_type, source_id, ticker, signal_type, signal_date,
                     signal_value, metadata, trust_score)
                VALUES
                    (:st, :si, :t, :d, :sd, :p, :m, :ts)
                RETURNING id
            """), {
                "st": source_type,
                "si": source_id,
                "t": ticker.upper(),
                "d": signal_type,
                "sd": sig_date,
                "p": signal_value,
                "m": json.dumps(metadata) if metadata else None,
                "ts": initial_trust,
            })
            row_id = result.fetchone()
            sig_id = row_id[0] if row_id else None

        log.info(
            "Signal registered: {st}/{si} {d} {t} @ ${p} (id={id})",
            st=source_type, si=source_id, d=signal_type, t=ticker,
            p=f"{signal_value:.2f}" if signal_value else "N/A",
            id=sig_id,
        )
        return sig_id

    except Exception as exc:
        log.error(
            "Failed to register signal {st}/{si} {d} {t}: {e}",
            st=source_type, si=source_id, d=signal_type, t=ticker, e=str(exc),
        )
        return None


# ── TrustScorer (class wrapper) ───────────────────────────────────────────

class TrustScorer:
    """Object wrapper over the module-level trust-scoring functions.

    Provides a stable surface for API callers (``flows.py``,
    ``actor_detail.py``) that want recency-weighted trust and recent
    signals for a ticker or actor without reaching into the module
    functions directly.

    Signal sources:
      - ``signal_sources`` table for the 11 classical signal types
        (congressional, insider, darkpool, etc.).
      - ``capital_flows`` table for ``sec_filing`` signals (SEC 10-*/20-*
        filings are treated as near-100% reliable and boost trust by
        +0.15 absolute, decayed by a 90 day half-life).
      - ``supply_chain_edges`` / ``supply_chain_nodes`` for
        ``chokepoint_crossing`` signals (new or intensifying chokepoint
        exposure penalizes trust by -0.10 absolute, 30 day half-life).

    The class is deliberately defensive — every DB query is wrapped in
    try/except so a missing table returns an empty list rather than
    raising. This matches the existing adapter/flow consumers which
    already expect graceful degradation.
    """

    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    # ── Recency decay helper ──────────────────────────────────────

    @staticmethod
    def _recency_weight(days_ago: float, half_life_days: float) -> float:
        """Exponential decay with the given half-life."""
        if half_life_days <= 0:
            return 1.0
        lam = math.log(2) / half_life_days
        return math.exp(-lam * max(days_ago, 0.0))

    # ── SEC filing scoring ────────────────────────────────────────

    def _score_sec_filing(self, actor_or_ticker: str) -> list[dict[str, Any]]:
        """Return SEC-filing signals for *actor_or_ticker* within the 90d window.

        A signal is emitted for every ``capital_flows`` row where
        ``source_filing`` starts with ``10-`` or ``20-`` (SEC forms) and
        ``as_of`` falls within the last :data:`SIGNAL_HALF_LIFE_DAYS`
        ``['sec_filing']`` * 2 days. The matching is done on ``actor_id``
        first, then on ``counterparty_id`` so tickers appearing on either
        side of a flow are picked up.
        """
        if not actor_or_ticker:
            return []

        window_days = EVALUATION_WINDOWS["sec_filing"]
        half_life = SIGNAL_HALF_LIFE_DAYS["sec_filing"]
        base_delta = SIGNAL_TRUST_DELTA["sec_filing"]
        lookback = date.today() - timedelta(days=window_days)

        key_variants = {
            actor_or_ticker,
            actor_or_ticker.upper(),
            actor_or_ticker.lower(),
        }

        out: list[dict[str, Any]] = []
        try:
            with self.engine.connect() as conn:
                rows = conn.execute(
                    text(
                        "SELECT actor_id, counterparty_id, flow_type, direction, "
                        "       amount_usd, source_filing, confidence, as_of, "
                        "       fiscal_period, period_type "
                        "FROM capital_flows_current "
                        "WHERE (actor_id = ANY(:keys) OR counterparty_id = ANY(:keys)) "
                        "  AND (source_filing LIKE '10-%' OR source_filing LIKE '20-%') "
                        "  AND as_of >= :lb "
                        "ORDER BY as_of DESC "
                        "LIMIT 50"
                    ),
                    {"keys": list(key_variants), "lb": lookback},
                ).fetchall()
        except Exception as exc:
            log.debug("trust_scorer._score_sec_filing {a}: {e}",
                      a=actor_or_ticker, e=str(exc))
            return []

        today = datetime.now(timezone.utc)
        for r in rows:
            as_of = r[7]
            if as_of is None:
                continue
            as_of_dt = (
                as_of if isinstance(as_of, datetime)
                else datetime.combine(as_of, datetime.min.time(), tzinfo=timezone.utc)
            )
            if as_of_dt.tzinfo is None:
                as_of_dt = as_of_dt.replace(tzinfo=timezone.utc)
            days_ago = max((today - as_of_dt).days, 0)
            weight = self._recency_weight(days_ago, half_life)
            delta = base_delta * weight

            out.append({
                "signal_type": "sec_filing",
                "ticker": actor_or_ticker,
                "source_type": "sec_filing",
                "source_id": r[5],           # source_filing (e.g. "10-K")
                "signal_date": str(as_of),
                "days_ago": days_ago,
                "weight": round(weight, 4),
                "trust_delta": round(delta, 4),
                "confidence": r[6] or "confirmed",
                "direction": (r[3] or "").lower() or "neutral",
                "metadata": {
                    "actor_id": r[0],
                    "counterparty_id": r[1],
                    "flow_type": r[2],
                    "amount_usd": float(r[4]) if r[4] is not None else None,
                    "fiscal_period": str(r[8]) if r[8] else None,
                    "period_type": r[9],
                    "source_filing": r[5],
                },
            })
        return out

    # ── Chokepoint crossing scoring ───────────────────────────────

    def _score_chokepoint_crossing(self, actor_or_ticker: str) -> list[dict[str, Any]]:
        """Return chokepoint-crossing signals for *actor_or_ticker*.

        A crossing is any ``supply_chain_edges`` row where the
        *downstream_id* matches the ticker, ``chokepoint_score`` is at
        least :data:`CHOKEPOINT_CROSSING_MIN_DELTA`, and ``as_of`` is
        within the 30d window — or any edge whose upstream/downstream
        node has ``chokepoint_flag = TRUE``. A downstream ticker with
        new exposure gets a negative trust delta because margin
        compression is more likely when an upstream chokepoint rises.
        """
        if not actor_or_ticker:
            return []

        window_days = EVALUATION_WINDOWS["chokepoint_crossing"]
        half_life = SIGNAL_HALF_LIFE_DAYS["chokepoint_crossing"]
        base_delta = SIGNAL_TRUST_DELTA["chokepoint_crossing"]
        lookback = date.today() - timedelta(days=window_days)
        min_score = CHOKEPOINT_CROSSING_MIN_DELTA

        key_variants = {
            actor_or_ticker,
            actor_or_ticker.upper(),
            actor_or_ticker.lower(),
        }

        out: list[dict[str, Any]] = []
        try:
            with self.engine.connect() as conn:
                rows = conn.execute(
                    text(
                        "SELECT e.id, e.upstream_id, e.downstream_id, e.input_type, "
                        "       e.chokepoint_score, e.as_of, e.confidence, "
                        "       un.chokepoint_flag AS upstream_flag, "
                        "       dn.chokepoint_flag AS downstream_flag "
                        "FROM supply_chain_edges e "
                        "LEFT JOIN supply_chain_nodes un ON un.id = e.upstream_id "
                        "LEFT JOIN supply_chain_nodes dn ON dn.id = e.downstream_id "
                        "WHERE (e.downstream_id = ANY(:keys) OR e.upstream_id = ANY(:keys)) "
                        "  AND e.chokepoint_score IS NOT NULL "
                        "  AND e.chokepoint_score >= :min_score "
                        "  AND e.as_of >= :lb "
                        "ORDER BY e.chokepoint_score DESC, e.as_of DESC "
                        "LIMIT 50"
                    ),
                    {
                        "keys": list(key_variants),
                        "min_score": min_score,
                        "lb": lookback,
                    },
                ).fetchall()
        except Exception as exc:
            log.debug("trust_scorer._score_chokepoint_crossing {a}: {e}",
                      a=actor_or_ticker, e=str(exc))
            return []

        today = datetime.now(timezone.utc)
        for r in rows:
            as_of = r[5]
            if as_of is None:
                continue
            as_of_dt = (
                as_of if isinstance(as_of, datetime)
                else datetime.combine(as_of, datetime.min.time(), tzinfo=timezone.utc)
            )
            if as_of_dt.tzinfo is None:
                as_of_dt = as_of_dt.replace(tzinfo=timezone.utc)
            days_ago = max((today - as_of_dt).days, 0)
            weight = self._recency_weight(days_ago, half_life)
            # Scale penalty by how bad the chokepoint is above threshold.
            severity = min(float(r[4] or 0.0), 1.0)
            delta = base_delta * weight * max(severity, min_score)

            out.append({
                "signal_type": "chokepoint_crossing",
                "ticker": actor_or_ticker,
                "source_type": "chokepoint_crossing",
                "source_id": f"edge:{r[0]}",
                "signal_date": str(as_of),
                "days_ago": days_ago,
                "weight": round(weight, 4),
                "trust_delta": round(delta, 4),
                "confidence": r[6] or "derived",
                "direction": "bearish",
                "metadata": {
                    "edge_id": r[0],
                    "upstream_id": r[1],
                    "downstream_id": r[2],
                    "input_type": r[3],
                    "chokepoint_score": float(r[4]) if r[4] is not None else None,
                    "upstream_flag": bool(r[7]) if r[7] is not None else False,
                    "downstream_flag": bool(r[8]) if r[8] is not None else False,
                },
            })
        return out

    # ── Classical signals from signal_sources ────────────────────

    def _score_classical_signals(self, actor_or_ticker: str) -> list[dict[str, Any]]:
        """Return the most recent ``signal_sources`` rows for a ticker.

        Each row is recency-weighted with the source-type half-life
        (falls back to :data:`RECENCY_HALF_LIFE_DAYS`).
        """
        if not actor_or_ticker:
            return []
        out: list[dict[str, Any]] = []
        lookback = date.today() - timedelta(days=90)
        try:
            with self.engine.connect() as conn:
                rows = conn.execute(
                    text(
                        "SELECT source_type, source_id, signal_type, signal_date, "
                        "       trust_score, outcome "
                        "FROM signal_sources "
                        "WHERE ticker = :t AND signal_date >= :lb "
                        "ORDER BY signal_date DESC LIMIT 100"
                    ),
                    {"t": actor_or_ticker.upper(), "lb": lookback},
                ).fetchall()
        except Exception as exc:
            log.debug("trust_scorer._score_classical_signals {a}: {e}",
                      a=actor_or_ticker, e=str(exc))
            return []

        today = datetime.now(timezone.utc)
        for r in rows:
            src_type, src_id, sig_type, sig_date, trust_score, outcome = r
            if sig_date is None:
                continue
            sig_dt = (
                sig_date if isinstance(sig_date, datetime)
                else datetime.combine(sig_date, datetime.min.time(), tzinfo=timezone.utc)
            )
            if sig_dt.tzinfo is None:
                sig_dt = sig_dt.replace(tzinfo=timezone.utc)
            days_ago = max((today - sig_dt).days, 0)
            half_life = SIGNAL_HALF_LIFE_DAYS.get(src_type, RECENCY_HALF_LIFE_DAYS)
            weight = self._recency_weight(days_ago, half_life)
            out.append({
                "signal_type": src_type,
                "ticker": actor_or_ticker,
                "source_type": src_type,
                "source_id": src_id,
                "signal_date": str(sig_date),
                "days_ago": days_ago,
                "weight": round(weight, 4),
                "direction": sig_type,
                "trust_score": float(trust_score) if trust_score is not None else 0.5,
                "outcome": outcome,
            })
        return out

    # ── Public API ───────────────────────────────────────────────

    def get_recent_signals(
        self,
        actor_or_ticker: str,
        include_classical: bool = True,
    ) -> list[dict[str, Any]]:
        """Unified list of recent signals for a ticker or actor.

        Includes ``sec_filing`` and ``chokepoint_crossing`` signals on
        top of whatever the classical ``signal_sources`` table knows.
        Returns an empty list on any error — never raises.
        """
        if not actor_or_ticker:
            return []

        signals: list[dict[str, Any]] = []
        if include_classical:
            signals.extend(self._score_classical_signals(actor_or_ticker))
        signals.extend(self._score_sec_filing(actor_or_ticker))
        signals.extend(self._score_chokepoint_crossing(actor_or_ticker))
        signals.sort(
            key=lambda s: (s.get("days_ago") if s.get("days_ago") is not None else 999),
        )
        return signals

    def get_trust_score(self, actor_or_ticker: str) -> float | None:
        """Aggregate trust score for a ticker/actor in [0, 1].

        Starts from a neutral 0.5 prior, applies the average classical
        ``trust_score`` (from scored ``signal_sources`` rows) as the
        backbone, then adds the recency-weighted SEC-filing boost and
        chokepoint-crossing penalty. Returns ``None`` if no data exists
        (so callers can distinguish "unknown" from "neutral").
        """
        if not actor_or_ticker:
            return None

        classical = self._score_classical_signals(actor_or_ticker)
        sec = self._score_sec_filing(actor_or_ticker)
        choke = self._score_chokepoint_crossing(actor_or_ticker)

        if not classical and not sec and not choke:
            return None

        # Classical backbone (weighted average of trust_score).
        if classical:
            w_sum = sum(s["weight"] for s in classical) or 1.0
            weighted_trust = (
                sum(s["weight"] * s.get("trust_score", 0.5) for s in classical)
                / w_sum
            )
        else:
            weighted_trust = 0.5

        # Aggregate deltas (capped so a single signal type can't dominate).
        sec_delta = sum(s["trust_delta"] for s in sec)
        sec_delta = max(min(sec_delta, SIGNAL_TRUST_DELTA["sec_filing"]), -0.2)

        choke_delta = sum(s["trust_delta"] for s in choke)
        # choke_delta is already negative; floor at -0.2
        choke_delta = max(choke_delta, -0.2)

        trust = weighted_trust + sec_delta + choke_delta
        return max(0.0, min(1.0, round(trust, 4)))

    # ── Contract-driven feedback (Wave A: SYNTH-19, SYNTH-22) ───────

    def score_prediction_signals(
        self,
        *,
        prediction_id: Any,
        verdict: str,
        signals: list[Any],
    ) -> int:
        """Score every ``SignalRef`` that fed a ``PredictionScored`` event.

        Each ``SignalRef`` is a ``(signal_id, source, trust_at_prediction,
        weight_at_prediction)`` tuple (the Pydantic model in
        ``contracts/schemas.py``). We look the signal up in
        ``signal_sources`` and — if still PENDING — close it out with the
        prediction's verdict. Signals already scored by the batch cycle
        are left untouched so we never double-count.

        Returns the number of rows updated.
        """
        if not signals:
            return 0

        # Translate contract verdicts (HIT/MISS/PARTIAL) into the
        # trust_scorer outcome enum (CORRECT/WRONG) used by signal_sources.
        # oracle_predictions.verdict is lowercase; the contract enum is
        # uppercase. Normalize to lowercase + strip whitespace so both
        # producers map correctly, and short-circuit unknown/empty/None
        # verdicts so we never overwrite a PENDING row with "WRONG" by
        # accident (the historical #119-family bug).
        outcome_map = {
            "hit": "CORRECT",
            "partial": "CORRECT",
            "miss": "WRONG",
        }
        verdict_key = str(verdict).strip().lower() if verdict is not None else ""
        if verdict_key not in outcome_map:
            return 0
        outcome = outcome_map[verdict_key]
        now = datetime.now(timezone.utc)

        ids: list[str] = []
        for s in signals:
            sig_id = getattr(s, "signal_id", None)
            if sig_id is None and isinstance(s, dict):
                sig_id = s.get("signal_id")
            if sig_id is not None:
                ids.append(str(sig_id))

        if not ids:
            return 0

        updated = 0
        try:
            with self.engine.begin() as conn:
                result = conn.execute(
                    text(
                        "UPDATE signal_sources "
                        "SET outcome = :o, "
                        "    scored_at = :now "
                        "WHERE id::text = ANY(:ids) "
                        "  AND (outcome IS NULL OR outcome = 'PENDING')"
                    ),
                    {
                        "o": outcome,
                        "now": now,
                        "ids": ids,
                    },
                )
                updated = result.rowcount or 0
        except Exception as exc:
            log.debug(
                "trust_scorer.score_prediction_signals: {e}", e=str(exc)
            )
            return 0

        return updated

    def lower_trust_after_losing_trade(
        self,
        *,
        prediction_id: Any,
        wrong_signals: list[str],
        notes: str = "",
    ) -> int:
        """Lower trust in the signals that were wrong on a losing trade.

        Owner decision 2026-12-23: a signal that was right about the stock, or could not be graded,
        keeps its trust. ``wrong_signals`` are the names :func:`grade_signal_on_stock_move` graded
        wrong; the caller answers for that and for the trade having lost. Each gets one row in
        ``trade_signal_trust_events`` (``LOSING_TRADE_TRUST_DELTA``). The bus redelivers, so a trade
        that already has its row changes nothing. The ``trade_signal_trust`` view adds the rows up.

        Rows #1895 wrote came from the loss alone. Rows from here carry the graded prices at the
        start of ``notes`` ("stock ..."). This writer only inserts; the table itself doesn't refuse
        an UPDATE or DELETE, so check that before anything reads it.

        Returns the number of signals lowered.
        """
        wrong = sorted({str(n).strip() for n in wrong_signals or []} - {""})
        if not wrong:
            return 0

        try:
            with self.engine.begin() as conn:
                return sum(
                    conn.execute(
                        text(
                            "INSERT INTO trade_signal_trust_events "
                            "    (prediction_id, signal, delta, notes) "
                            "VALUES (:pid, :signal, :delta, :notes) "
                            "ON CONFLICT (prediction_id, signal) DO NOTHING"
                        ),
                        {
                            "pid": str(prediction_id),
                            "signal": name,
                            "delta": LOSING_TRADE_TRUST_DELTA,
                            "notes": notes[:500],
                        },
                    ).rowcount or 0
                    for name in wrong
                )
        except Exception as exc:
            log.warning(
                "trust_scorer.lower_trust_after_losing_trade: {n} signal(s) of {pid} not recorded: {e}",
                n=len(wrong), pid=prediction_id, e=str(exc),
            )
            return 0

    def get_convergence_alerts(
        self,
        ticker: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return convergence events from :func:`detect_convergence`.

        Events are annotated with ``has_sec_filing`` and
        ``has_chokepoint_crossing`` booleans so downstream consumers can
        surface the new signal types in UI badges without another query.
        """
        try:
            events = detect_convergence(self.engine, ticker=ticker)
        except Exception as exc:
            log.debug("trust_scorer.get_convergence_alerts: {e}", e=str(exc))
            return []

        for ev in events:
            tk = ev.get("ticker")
            if not tk:
                ev["has_sec_filing"] = False
                ev["has_chokepoint_crossing"] = False
                continue
            try:
                sec = self._score_sec_filing(tk)
                choke = self._score_chokepoint_crossing(tk)
            except Exception:
                sec = []
                choke = []
            ev["has_sec_filing"] = bool(sec)
            ev["has_chokepoint_crossing"] = bool(choke)
            if sec:
                ev["sec_filing_count"] = len(sec)
                ev["sec_filing_latest"] = sec[0].get("signal_date")
            if choke:
                ev["chokepoint_crossing_count"] = len(choke)
                ev["chokepoint_crossing_max_score"] = max(
                    (s.get("metadata", {}).get("chokepoint_score") or 0.0)
                    for s in choke
                )
        return events


# ── CLI Entry Point ───────────────────────────────────────────────────────

if __name__ == "__main__":
    from db import get_engine

    engine = get_engine()
    result = run_trust_cycle(engine)

    print("\n" + result["report"])
    print(f"\nConvergence events: {result['convergence_count']}")
    print(f"Signals scored: {result['scoring'].get('scored', 0)}")
    print(f"Sources tracked: {result['trust_update'].get('total', 0)}")
