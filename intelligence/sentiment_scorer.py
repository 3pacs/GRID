"""
GRID Intelligence — Deterministic Market Sentiment Scorer.

Computes a bounded sentiment score from data, not LLM vibes.
The LLM gets the score and interprets context — it never computes direction.

Architecture:
  1. Pull signal counts (trust-weighted) from signal_sources
  2. Pull net dollar flows from dollar_flows
  3. Pull regime state + confidence from decision_journal
  4. Pull price momentum from raw_series
  5. Combine via weighted average → score in [-1.0, +1.0]
  6. Log prediction for self-scoring
  7. Score past predictions against realized SPY returns

Self-learning loop:
  - Every prediction is stored with component weights
  - After the evaluation window, score vs realized return
  - Bayesian weight update: components that predicted correctly get weight boost
  - Weights are bounded [0.05, 0.5] to prevent any single component from dominating

Score interpretation:
  [-1.0, -0.6]  → Strongly bearish
  [-0.6, -0.2]  → Bearish
  [-0.2,  0.2]  → Neutral
  [ 0.2,  0.6]  → Bullish
  [ 0.6,  1.0]  → Strongly bullish
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any

from loguru import logger as log
from sqlalchemy import Date, text
from sqlalchemy.engine import Engine

from store.journal_qualification import DECISION_JOURNAL, non_provisional_journal_select
from store.observations import read_daily_policy_n, read_latest, read_window, read_window_known_at
from store.options_provenance import VISIBLE_DAILY_SIGNALS, visible_sql

_YF_DAILY_LOOKBACK_DAYS = 14


def _recent_closes(conn: Any, series_id: str, n: int) -> list[Any]:
    """The ``n`` newest policy-eligible yfinance daily closes for ``series_id``, newest first.

    Uses ``store.observations.read_daily_policy_n`` (matching
    ``ollama/market_briefing.py::_read_yf_snapshot_value`` and
    ``intelligence/market_diary.py``) so intraday ``INCOMPLETE`` or unmarked
    captures are never mixed with completed prior-session closes. Bounds the
    scan to a calendar window that holds ``n`` sessions (7/5 per session plus
    a 14-day holiday/gap margin).
    """
    now = datetime.now(timezone.utc)
    start = now.date() - timedelta(days=(n * 7) // 5 + 14)
    return read_daily_policy_n(
        conn, series_id, n, source="yfinance", start=start, as_of_ts=now,
    )


def _latest_daily_close(
    conn: Any,
    series_id: str,
    *,
    now: datetime | None = None,
) -> Any | None:
    """Newest policy-eligible yfinance daily close for ``series_id``, or ``None``.

    Matches ``ollama/market_briefing.py::_read_yf_snapshot_value``: reads via
    ``read_daily_policy_n(..., 1, source="yfinance", ...)`` with ``as_of_ts=now``
    so in-progress intraday pulls are withheld rather than mixed with prior-day
    completed closes.
    """
    ref_now = now if now is not None else datetime.now(timezone.utc)
    rows = read_daily_policy_n(
        conn,
        series_id,
        1,
        source="yfinance",
        start=ref_now.date() - timedelta(days=_YF_DAILY_LOOKBACK_DAYS),
        as_of_ts=ref_now,
    )
    return rows[0] if rows else None


def _is_unavailable_component(comp: SentimentComponent) -> bool:
    """True when a component abstained / has no directional reading."""
    return comp.abstain_reason is not None or comp.detail.endswith("available")

# ── Configuration ─────────────────────────────────────────────────────────

EVALUATION_WINDOW_DAYS = 5  # Score predictions after 5 trading days

# Default component weights (self-adjusted over time via Bayesian updates)
# Each component gets scored independently [-1, +1] then weighted into composite
DEFAULT_WEIGHTS = {
    # ── Price & Momentum ──
    "momentum": 0.08,          # SPY 5d/20d returns
    "breadth": 0.06,           # Advance/decline ratio
    "trend": 0.06,             # SPY vs 50d/200d moving averages
    # ── Volatility & Fear ──
    "volatility": 0.06,        # VIX absolute level
    "vol_term_structure": 0.05, # VIX/VIX3M spot term-structure slope
    "put_call_ratio": 0.05,    # Options put/call ratio
    # ── Flows & Positioning ──
    "flows": 0.08,             # Net dollar flows (inflow vs outflow)
    "dark_pool": 0.05,         # Dark pool buy/sell imbalance
    "etf_flows": 0.05,         # Net ETF fund flows
    # ── Signals & Intelligence ──
    "signals": 0.08,           # Trust-weighted buy/sell signal balance
    "insider": 0.06,           # Insider buy/sell ratio
    "congressional": 0.04,     # Congressional trading direction
    # ── Macro & Rates ──
    "regime": 0.06,            # Regime state from decision_journal
    "yield_curve": 0.05,       # 10Y-2Y spread direction
    "credit_spread": 0.05,     # HYG/LQD ratio (credit risk appetite)
    # ── Convergence ──
    "convergence": 0.04,       # Multi-source signal agreement
}

# Mood readings: shown beside the score, never part of it. No forward test has
# shown that any of them predicts returns. Enforced in compute_sentiment by
# name, because a stored sentiment_weights row written before this set existed
# still carries weights for social_sentiment and fear_greed.
MOOD_ONLY_COMPONENTS = frozenset({"social_sentiment", "fear_greed", "news_tone"})

# Added to each mood detail, which the briefing prompt prints as it is.
_MOOD_NOTE = "mood only: not part of the score, not a reason for it, not a forecast"

# Which components may enter the score. Separate from weights_version, which only
# counts learned weights: scores made under different policies are not comparable.
COMPOSITE_POLICY = "mood-excluded-20261229"

# Average text tone per ticker, each already in [-1, 1], one row per UTC fetch
# day, written by ingestion/social_sentiment.py. Stocks and SPY only: crypto
# posts are not stock-market mood.
_SOCIAL_SOURCE = "SocialSentiment"
_SOCIAL_TONE_SERIES = {
    "Bluesky": "BSKY:{t}:finbert_compound",
    "WallStreetBets": "TRADESTIE:wallstreetbets:{t}:sentiment_score",
}
# Feeds whose rows describe an earlier day than the fetch, and the payload key
# that names it. Tradestie publishes finished US/Eastern days.
_SOCIAL_DAY_KEYS = {"WallStreetBets": "tradestie_date"}
_SOCIAL_TICKERS = (
    "SPY", "NVDA", "AAPL", "MSFT", "GOOGL", "META", "AMZN", "TSLA", "AMD", "INTC", "AVGO",
)
_SOCIAL_MIN_TICKERS = 3
_SOCIAL_MAX_AGE_DAYS = 2
_REDDIT_DIRECTION_DAYS = 3
_REDDIT_MIN_RECORDS = 5
_FEAR_GREED_MAX_AGE_DAYS = 5   # covers a long weekend
_NEWS_TONE_MAX_AGE_DAYS = 14   # the index is published weekly
_PUT_CALL_MAX_AGE_DAYS = 5     # covers a long weekend

# Signal type → direction mapping
BULLISH_SIGNALS = {"BUY", "CLUSTER_BUY", "UNUSUAL_BUY", "CONTRACT_AWARD"}
BEARISH_SIGNALS = {"SELL", "UNUSUAL_SELL", "CLUSTER_SELL"}

# Regime → score mapping
REGIME_SCORES = {
    "GROWTH": 0.6,
    "EXPANSION": 0.8,
    "NEUTRAL": 0.0,
    "FRAGILE": -0.4,
    "CONTRACTION": -0.6,
    "CRISIS": -0.8,
}

LABEL_MAP = {
    (-1.0, -0.6): "STRONGLY_BEARISH",
    (-0.6, -0.2): "BEARISH",
    (-0.2, 0.2): "NEUTRAL",
    (0.2, 0.6): "BULLISH",
    (0.6, 1.0): "STRONGLY_BULLISH",
}


# ── Data classes ──────────────────────────────────────────────────────────

@dataclass
class SentimentComponent:
    """One input component contributing to the overall score."""
    name: str
    raw_value: float      # Unbounded raw measurement
    score: float          # Normalized to [-1, 1]
    weight: float         # Current weight
    detail: str           # Human-readable explanation
    abstain_reason: str | None = None
    obs_date: str | None = None


@dataclass
class SentimentResult:
    """Complete scored sentiment output."""
    score: float                              # [-1.0, +1.0]
    label: str                                # e.g. "BULLISH"
    components: list[SentimentComponent]       # Breakdown
    context: str                               # One-sentence summary
    timestamp: str
    weights_version: int = 0                   # Increments on each weight update

    def to_dict(self) -> dict[str, Any]:
        return {
            "score": round(self.score, 4),
            "label": self.label,
            "components": [
                {
                    "name": c.name,
                    "raw_value": round(c.raw_value, 4),
                    "score": round(c.score, 4),
                    "weight": round(c.weight, 4),
                    "detail": c.detail,
                    **({"abstain_reason": c.abstain_reason} if c.abstain_reason is not None else {}),
                    **({"obs_date": c.obs_date} if c.obs_date is not None else {}),
                }
                for c in self.components
            ],
            "context": self.context,
            "timestamp": self.timestamp,
            "weights_version": self.weights_version,
            "composite_policy": COMPOSITE_POLICY,
        }


# ── Table setup ───────────────────────────────────────────────────────────

_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS sentiment_predictions (
    id              SERIAL PRIMARY KEY,
    prediction_date DATE NOT NULL,
    score           REAL NOT NULL,
    label           TEXT NOT NULL,
    components      JSONB NOT NULL,
    weights         JSONB NOT NULL,
    weights_version INT NOT NULL DEFAULT 0,
    realized_return REAL,
    outcome         TEXT DEFAULT 'PENDING',
    scored_at       TIMESTAMPTZ,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_sentiment_pred_date
    ON sentiment_predictions (prediction_date);
CREATE INDEX IF NOT EXISTS idx_sentiment_pred_outcome
    ON sentiment_predictions (outcome);

CREATE TABLE IF NOT EXISTS sentiment_weights (
    id          SERIAL PRIMARY KEY,
    weights     JSONB NOT NULL,
    version     INT NOT NULL DEFAULT 0,
    accuracy    REAL,
    updated_at  TIMESTAMPTZ DEFAULT NOW()
);
"""


def _ensure_tables(engine: Engine) -> None:
    """Create tables if they don't exist."""
    try:
        with engine.connect() as conn:
            conn.execute(text(_TABLE_SQL))
            conn.commit()
    except Exception as e:
        log.warning("Could not ensure sentiment tables: {e}", e=e)


def _load_weights(engine: Engine) -> tuple[dict[str, float], int]:
    """Load latest learned weights, or return defaults."""
    try:
        with engine.connect() as conn:
            row = conn.execute(text(
                "SELECT weights, version FROM sentiment_weights "
                "ORDER BY version DESC LIMIT 1"
            )).fetchone()
            if row and row[0]:
                w = row[0] if isinstance(row[0], dict) else json.loads(row[0])
                return w, row[1]
    except Exception as exc:
        log.warning("Failed to load sentiment weights from DB: {e}", e=exc)
    return dict(DEFAULT_WEIGHTS), 0


# ── Component scorers ────────────────────────────────────────────────────

def _score_signals(engine: Engine, days: int = 7) -> SentimentComponent:
    """Score from trust-weighted buy/sell signal balance."""
    bull_score = 0.0
    bear_score = 0.0
    total = 0

    try:
        with engine.connect() as conn:
            rows = conn.execute(text(
                "SELECT signal_type, trust_score "
                "FROM signal_sources "
                "WHERE signal_date >= CURRENT_DATE - :days "
                "AND trust_score IS NOT NULL"
            ), {"days": days}).fetchall()

            for signal_type, trust in rows:
                trust = float(trust or 0)
                if signal_type in BULLISH_SIGNALS:
                    bull_score += trust
                    total += 1
                elif signal_type in BEARISH_SIGNALS:
                    bear_score += trust
                    total += 1
    except Exception as e:
        log.warning("Signal scoring failed: {e}", e=e)

    if total == 0:
        return SentimentComponent(
            name="signals", raw_value=0.0, score=0.0,
            weight=0.0, detail="No scored signals available",
        )

    # Net balance normalized to [-1, 1]
    net = bull_score - bear_score
    max_possible = bull_score + bear_score
    score = (net / max_possible) if max_possible > 0 else 0.0
    score = max(-1.0, min(1.0, score))

    return SentimentComponent(
        name="signals",
        raw_value=net,
        score=score,
        weight=0.0,  # Filled by caller
        detail=f"{total} signals: bull_weight={bull_score:.1f}, bear_weight={bear_score:.1f}, net={score:+.2f}",
    )


def _score_flows(engine: Engine, days: int = 7) -> SentimentComponent:
    """Score from net directional dollar flows (unsigned/neutral rows abstain)."""
    inflow = 0.0
    outflow = 0.0
    neutral = 0.0
    today = date.today()
    cutoff = today - timedelta(days=days)

    try:
        with engine.connect() as conn:
            rows = conn.execute(text(
                "SELECT direction, SUM(amount_usd) "
                "FROM dollar_flows "
                "WHERE flow_date >= :cutoff AND flow_date <= :today "
                # 13F is non-directional (owner decision 2026-11-23).
                "AND source_type <> '13f' "
                "GROUP BY direction"
            ), {"cutoff": cutoff, "today": today}).fetchall()

            for direction, amount in rows:
                amt = float(amount or 0)
                if direction == "inflow":
                    inflow += amt
                elif direction == "outflow":
                    outflow += amt
                else:
                    neutral += amt
    except Exception as e:
        log.warning("Flow scoring failed: {e}", e=e)

    total = inflow + outflow
    if total == 0:
        if neutral > 0:
            log.info(
                "Sentiment flows component abstaining: ${m:.1f}M unsigned/neutral volume has no directional measure",
                m=neutral / 1e6,
            )
        return SentimentComponent(
            name="flows", raw_value=0.0, score=0.0,
            weight=0.0, detail="No directional flow data available",
        )

    # Net flow ratio, clamped
    net_ratio = (inflow - outflow) / total
    score = max(-1.0, min(1.0, net_ratio * 2))  # Scale up slightly, cap at ±1

    return SentimentComponent(
        name="flows",
        raw_value=net_ratio,
        score=score,
        weight=0.0,
        detail=f"${inflow/1e9:.1f}B in, ${outflow/1e9:.1f}B out, net ratio={net_ratio:+.2f}",
    )


def _score_regime(engine: Engine) -> SentimentComponent:
    """Score from latest regime inference."""
    try:
        with engine.connect() as conn:
            row = conn.execute(
                non_provisional_journal_select(
                    "inferred_state", "state_confidence",
                )
                .order_by(DECISION_JOURNAL.c.decision_timestamp.desc())
                .limit(1)
            ).fetchone()

            if row:
                state = row[0]
                confidence = float(row[1] or 0.5)
                base_score = REGIME_SCORES.get(state.upper(), 0.0)
                # Scale by confidence — low confidence pulls toward neutral
                score = base_score * confidence
                return SentimentComponent(
                    name="regime",
                    raw_value=confidence,
                    score=max(-1.0, min(1.0, score)),
                    weight=0.0,
                    detail=f"{state} at {confidence:.0%} confidence → base={base_score:+.1f}, weighted={score:+.2f}",
                )
    except Exception as e:
        log.warning("Regime scoring failed: {e}", e=e)

    return SentimentComponent(
        name="regime", raw_value=0.0, score=0.0,
        weight=0.0, detail="No regime data available",
    )


def _score_momentum(engine: Engine) -> SentimentComponent:
    """Score from SPY price momentum (5d and 20d returns)."""
    ret_5d = 0.0
    ret_20d = 0.0

    try:
        with engine.connect() as conn:
            rows = _recent_closes(conn, "YF:^GSPC:close", 25)

            if len(rows) >= 6:
                latest = rows[0].value
                d5 = rows[5].value
                ret_5d = (latest - d5) / d5

            if len(rows) >= 21:
                d20 = rows[20].value
                ret_20d = (latest - d20) / d20
    except Exception as e:
        log.warning("Momentum scoring failed: {e}", e=e)

    if ret_5d == 0.0 and ret_20d == 0.0:
        return SentimentComponent(
            name="momentum", raw_value=0.0, score=0.0,
            weight=0.0, detail="No price data available",
        )

    # Blend 5d (60%) and 20d (40%), scale: ±5% maps to ±1.0
    blended = ret_5d * 0.6 + ret_20d * 0.4
    score = max(-1.0, min(1.0, blended / 0.05))

    return SentimentComponent(
        name="momentum",
        raw_value=blended,
        score=score,
        weight=0.0,
        detail=f"SPY 5d={ret_5d:+.2%}, 20d={ret_20d:+.2%}, blended={blended:+.2%}",
    )


def _score_volatility(engine: Engine) -> SentimentComponent:
    """Score from VIX level — high VIX = bearish, low VIX = bullish."""
    try:
        with engine.connect() as conn:
            row = _latest_daily_close(conn, "YF:^VIX:close")

            if row:
                vix = row.value
                # VIX scoring: 12 = very bullish (+0.8), 20 = neutral, 30 = bearish (-0.6), 40+ = crisis (-1.0)
                if vix <= 12:
                    score = 0.8
                elif vix <= 20:
                    score = 0.8 - (vix - 12) * (0.8 / 8)  # Linear from 0.8 to 0.0
                elif vix <= 35:
                    score = -(vix - 20) / 15  # Linear from 0.0 to -1.0
                else:
                    score = -1.0

                return SentimentComponent(
                    name="volatility",
                    raw_value=vix,
                    score=max(-1.0, min(1.0, score)),
                    weight=0.0,
                    detail=f"VIX={vix:.1f} as of {row.obs_date} → score={score:+.2f} (12=calm, 20=normal, 35+=fear)",
                )
    except Exception as e:
        log.warning("Volatility scoring failed: {e}", e=e)

    return SentimentComponent(
        name="volatility", raw_value=0.0, score=0.0,
        weight=0.0, detail="No VIX data available",
    )


def _score_vol_term_structure(engine: Engine) -> SentimentComponent:
    """VIX/VIX3M spot term-structure slope: upward-sloping (VIX < VIX3M) = calm/bullish,
    inverted (VIX > VIX3M) = fear/bearish.

    Pairs VIX and VIX3M strictly on the same latest policy-eligible observation
    date; abstains with an explicit reason when either leg is missing, invalid,
    or observed on a different date.
    """
    try:
        now = datetime.now(timezone.utc)
        with engine.connect() as conn:
            vix_obs = _latest_daily_close(conn, "YF:^VIX:close", now=now)
            vix3m_obs = _latest_daily_close(conn, "YF:^VIX3M:close", now=now)

            if vix_obs is None and vix3m_obs is None:
                return SentimentComponent(
                    name="vol_term_structure",
                    raw_value=0.0,
                    score=0.0,
                    weight=0.0,
                    detail="VIX/VIX3M spot term-structure slope abstained (missing VIX and VIX3M closes): no data available",
                    abstain_reason="missing_vix_and_vix3m",
                )
            if vix_obs is None:
                log.info(
                    "Sentiment vol_term_structure abstaining: missing VIX close (VIX3M as of {d3})",
                    d3=vix3m_obs.obs_date,
                )
                return SentimentComponent(
                    name="vol_term_structure",
                    raw_value=0.0,
                    score=0.0,
                    weight=0.0,
                    detail=(
                        f"VIX/VIX3M spot term-structure slope abstained "
                        f"(missing VIX close; VIX3M as of {vix3m_obs.obs_date}): "
                        f"date-matched pair unavailable"
                    ),
                    abstain_reason="missing_vix",
                )
            if vix3m_obs is None:
                log.info(
                    "Sentiment vol_term_structure abstaining: missing VIX3M close (VIX as of {d1})",
                    d1=vix_obs.obs_date,
                )
                return SentimentComponent(
                    name="vol_term_structure",
                    raw_value=0.0,
                    score=0.0,
                    weight=0.0,
                    detail=(
                        f"VIX/VIX3M spot term-structure slope abstained "
                        f"(missing VIX3M close; VIX as of {vix_obs.obs_date}): "
                        f"date-matched pair unavailable"
                    ),
                    abstain_reason="missing_vix3m",
                )

            if vix_obs.obs_date != vix3m_obs.obs_date:
                log.info(
                    "Sentiment vol_term_structure abstaining: mismatched observation dates "
                    "(VIX={d1} vs VIX3M={d3})",
                    d1=vix_obs.obs_date,
                    d3=vix3m_obs.obs_date,
                )
                return SentimentComponent(
                    name="vol_term_structure",
                    raw_value=0.0,
                    score=0.0,
                    weight=0.0,
                    detail=(
                        f"VIX/VIX3M spot term-structure slope abstained "
                        f"(mismatched observation dates: VIX {vix_obs.obs_date} vs VIX3M {vix3m_obs.obs_date}): "
                        f"date-matched pair unavailable"
                    ),
                    abstain_reason="mismatched_observation_dates",
                )

            vix = float(vix_obs.value)
            vix3m = float(vix3m_obs.value)
            if not math.isfinite(vix) or not math.isfinite(vix3m) or vix <= 0 or vix3m <= 0:
                log.warning(
                    "Sentiment vol_term_structure abstaining: non-positive/non-finite closes "
                    "on {d} (VIX={v1}, VIX3M={v3})",
                    d=vix_obs.obs_date,
                    v1=vix_obs.value,
                    v3=vix3m_obs.value,
                )
                return SentimentComponent(
                    name="vol_term_structure",
                    raw_value=0.0,
                    score=0.0,
                    weight=0.0,
                    detail=(
                        f"VIX/VIX3M spot term-structure slope abstained "
                        f"(invalid VIX/VIX3M close on {vix_obs.obs_date}): valid data unavailable"
                    ),
                    abstain_reason="invalid_vix_or_vix3m_value",
                )

            ratio = vix / vix3m
            # ratio < 1 = upward-sloping spot term structure (calm/bullish),
            # ratio > 1 = inverted spot term structure (near-term fear/bearish).
            score = max(-1.0, min(1.0, (1.0 - ratio) * 3))
            slope_state = (
                "upward-sloping" if ratio < 1.0 else ("inverted" if ratio > 1.0 else "flat")
            )
            obs_iso = vix_obs.obs_date.isoformat()
            return SentimentComponent(
                name="vol_term_structure",
                raw_value=ratio,
                score=score,
                weight=0.0,
                detail=f"VIX/VIX3M spot term-structure slope={ratio:.2f} as of {obs_iso} ({slope_state})",
                obs_date=obs_iso,
            )
    except Exception as e:
        log.debug("Vol term structure scoring failed: {e}", e=e)
    return SentimentComponent(
        name="vol_term_structure",
        raw_value=0.0,
        score=0.0,
        weight=0.0,
        detail="VIX/VIX3M spot term-structure slope abstained: no data available",
        abstain_reason="query_error",
    )


def _score_breadth(engine: Engine) -> SentimentComponent:
    """Market breadth from advance/decline data or sector dispersion."""
    try:
        with engine.connect() as conn:
            # Use sector ETF returns as breadth proxy
            etfs = ["SPY", "XLK", "XLF", "XLE", "XLV", "XLI", "XLC", "XLY", "XLP", "XLU", "XLRE"]
            positive = 0
            total = 0
            for etf in etfs:
                rows = _recent_closes(conn, f"YF:{etf}:close", 6)
                if len(rows) >= 2:
                    total += 1
                    if rows[0].value > rows[1].value:
                        positive += 1
            if total >= 5:
                ratio = positive / total
                score = (ratio - 0.5) * 2  # 0.5 → 0, 1.0 → 1.0, 0.0 → -1.0
                return SentimentComponent(
                    name="breadth", raw_value=ratio, score=max(-1.0, min(1.0, score)), weight=0.0,
                    detail=f"{positive}/{total} sector ETFs positive ({ratio:.0%})",
                )
    except Exception as e:
        log.debug("Breadth scoring failed: {e}", e=e)
    return SentimentComponent(name="breadth", raw_value=0.0, score=0.0, weight=0.0, detail="No data available")


def _score_trend(engine: Engine) -> SentimentComponent:
    """SPY position relative to 50d and 200d moving averages."""
    try:
        with engine.connect() as conn:
            rows = _recent_closes(conn, "YF:^GSPC:close", 200)
            n_sessions = len(rows)
            if n_sessions >= 50:
                latest = rows[0].value
                ma50 = sum(r.value for r in rows[:50]) / 50
                above_50 = latest > ma50
                if n_sessions < 200:
                    if above_50:
                        score = 0.3
                        detail = f"SPY above 50d MA; 200d MA unavailable ({n_sessions} sessions)"
                    else:
                        score = -0.3
                        detail = f"SPY below 50d MA; 200d MA unavailable ({n_sessions} sessions)"
                else:
                    ma200 = sum(r.value for r in rows[:200]) / 200
                    above_200 = latest > ma200
                    if above_50 and above_200:
                        score = 0.8
                        detail = "SPY above 50d & 200d MA (strong uptrend)"
                    elif above_50:
                        score = 0.3
                        detail = "SPY above 50d but below 200d MA (recovery)"
                    elif above_200:
                        score = -0.2
                        detail = "SPY below 50d but above 200d MA (pullback)"
                    else:
                        score = -0.8
                        detail = "SPY below 50d & 200d MA (downtrend)"

                return SentimentComponent(
                    name="trend", raw_value=latest, score=score, weight=0.0, detail=detail,
                )
    except Exception as e:
        log.debug("Trend scoring failed: {e}", e=e)
    return SentimentComponent(name="trend", raw_value=0.0, score=0.0, weight=0.0, detail="No data available")


def _score_put_call_ratio(engine: Engine) -> SentimentComponent:
    """SPY put/call ratio from options data — high = fear (contrarian bullish).

    Reads only rows that did not come from Schwab (``store/options_provenance.py``:
    this score is stored and served, so it may not use the owner's private data).
    Days captured from Schwab are therefore invisible here, and the newest visible
    row can be weeks old. An old row is not today's reading: abstain.
    """
    try:
        today = _utc_today()
        with engine.connect() as conn:
            row = conn.execute(
                visible_sql(
                    "SELECT ods.put_call_ratio, ods.signal_date "
                    "FROM " + VISIBLE_DAILY_SIGNALS + " ods "
                    "WHERE ods.ticker = :ticker "
                    "AND ods.put_call_ratio IS NOT NULL "
                    "AND ods.put_call_ratio > 0 "
                    "AND ods.signal_date <= :as_of "
                    "ORDER BY ods.signal_date DESC LIMIT 1"
                ).columns(signal_date=Date),
                {"ticker": "SPY", "as_of": today},
            ).fetchone()
            if row and row[0] is not None:
                pcr = float(row[0])
                if not math.isfinite(pcr) or pcr <= 0:
                    log.warning("SPY put/call ratio non-positive or non-finite ({v}); abstaining", v=row[0])
                else:
                    sig_date = row[1]
                    if (today - sig_date).days > _PUT_CALL_MAX_AGE_DAYS:
                        return _abstain(
                            "put_call_ratio", "stale_put_call_ratio",
                            f"SPY put/call abstained: the newest usable reading is from {sig_date}, "
                            f"more than {_PUT_CALL_MAX_AGE_DAYS} days old",
                            obs_date=sig_date,
                        )
                    # SPY PCR < 0.7 = complacent (bearish contrarian), > 1.0 = fear (bullish contrarian)
                    if pcr < 0.7:
                        score = -0.5
                    elif pcr < 0.85:
                        score = 0.0
                    elif pcr < 1.0:
                        score = 0.3
                    else:
                        score = min(1.0, (pcr - 1.0) * 2 + 0.5)
                    date_note = f" as of {sig_date}"
                    return SentimentComponent(
                        name="put_call_ratio", raw_value=pcr, score=max(-1.0, min(1.0, score)), weight=0.0,
                        detail=f"SPY P/C ratio={pcr:.2f}{date_note} ({'fear/contrarian bullish' if pcr > 1.0 else 'complacent' if pcr < 0.7 else 'normal'})",
                        obs_date=sig_date.isoformat(),
                    )
    except Exception as e:
        log.debug("Put/call scoring failed: {e}", e=e)
    return SentimentComponent(name="put_call_ratio", raw_value=0.0, score=0.0, weight=0.0, detail="No data available")


def _score_dark_pool(engine: Engine, days: int = 7) -> SentimentComponent:
    """Dark pool buy/sell imbalance from dollar_flows (abstains on unsigned volume)."""
    today = date.today()
    cutoff = today - timedelta(days=days)
    try:
        with engine.connect() as conn:
            rows = conn.execute(text(
                "SELECT direction, SUM(amount_usd) FROM dollar_flows "
                "WHERE source_type = 'darkpool' "
                "AND flow_date >= :cutoff AND flow_date <= :today "
                "GROUP BY direction"
            ), {"cutoff": cutoff, "today": today}).fetchall()
            inflow = sum(float(r[1] or 0) for r in rows if r[0] == "inflow")
            outflow = sum(float(r[1] or 0) for r in rows if r[0] == "outflow")
            neutral = sum(float(r[1] or 0) for r in rows if r[0] not in ("inflow", "outflow"))
            total = inflow + outflow
            if total > 0:
                net = (inflow - outflow) / total
                score = max(-1.0, min(1.0, net * 2))
                return SentimentComponent(
                    name="dark_pool", raw_value=net, score=score, weight=0.0,
                    detail=f"Dark pool: ${inflow/1e6:.0f}M in, ${outflow/1e6:.0f}M out, net={net:+.2f}",
                )
            if neutral > 0:
                log.info(
                    "Sentiment dark_pool component abstaining: ${m:.1f}M unsigned/neutral volume has no directional measure",
                    m=neutral / 1e6,
                )
    except Exception as e:
        log.debug("Dark pool scoring failed: {e}", e=e)
    return SentimentComponent(name="dark_pool", raw_value=0.0, score=0.0, weight=0.0, detail="No directional dark pool data available")


def _score_etf_flows(engine: Engine, days: int = 7) -> SentimentComponent:
    """ETF fund flows from dollar_flows table (abstains on unsigned volume)."""
    today = date.today()
    cutoff = today - timedelta(days=days)
    try:
        with engine.connect() as conn:
            rows = conn.execute(text(
                "SELECT direction, SUM(amount_usd) FROM dollar_flows "
                "WHERE source_type IN ('etf_flow', 'etf_flows') "
                "AND flow_date >= :cutoff AND flow_date <= :today "
                "GROUP BY direction"
            ), {"cutoff": cutoff, "today": today}).fetchall()
            inflow = sum(float(r[1] or 0) for r in rows if r[0] == "inflow")
            outflow = sum(float(r[1] or 0) for r in rows if r[0] == "outflow")
            neutral = sum(float(r[1] or 0) for r in rows if r[0] not in ("inflow", "outflow"))
            total = inflow + outflow
            if total > 0:
                net = (inflow - outflow) / total
                score = max(-1.0, min(1.0, net * 2))
                return SentimentComponent(
                    name="etf_flows", raw_value=net, score=score, weight=0.0,
                    detail=f"ETF flows: ${inflow/1e6:.0f}M in, ${outflow/1e6:.0f}M out",
                )
            if neutral > 0:
                log.info(
                    "Sentiment etf_flows component abstaining: ${m:.1f}M unsigned/neutral volume has no directional measure",
                    m=neutral / 1e6,
                )
    except Exception as e:
        log.debug("ETF flow scoring failed: {e}", e=e)
    return SentimentComponent(name="etf_flows", raw_value=0.0, score=0.0, weight=0.0, detail="No directional ETF flow data available")


def _score_insider(engine: Engine, days: int = 14) -> SentimentComponent:
    """Insider buy/sell ratio from signal_sources."""
    try:
        with engine.connect() as conn:
            rows = conn.execute(text(
                "SELECT signal_type, COUNT(*) FROM signal_sources "
                "WHERE source_type = 'insider' AND signal_date >= CURRENT_DATE - :days "
                "GROUP BY signal_type"
            ), {"days": days}).fetchall()
            buys = sum(r[1] for r in rows if r[0] in BULLISH_SIGNALS)
            sells = sum(r[1] for r in rows if r[0] in BEARISH_SIGNALS)
            total = buys + sells
            if total >= 3:
                ratio = buys / total
                score = (ratio - 0.5) * 2
                return SentimentComponent(
                    name="insider", raw_value=ratio, score=max(-1.0, min(1.0, score)), weight=0.0,
                    detail=f"Insiders: {buys} buys, {sells} sells, ratio={ratio:.0%}",
                )
    except Exception as e:
        log.debug("Insider scoring failed: {e}", e=e)
    return SentimentComponent(name="insider", raw_value=0.0, score=0.0, weight=0.0, detail="No data available")


def _score_congressional(engine: Engine, days: int = 30) -> SentimentComponent:
    """Congressional trading direction."""
    try:
        with engine.connect() as conn:
            rows = conn.execute(text(
                "SELECT signal_type, COUNT(*) FROM signal_sources "
                "WHERE source_type = 'congressional' AND signal_date >= CURRENT_DATE - :days "
                "GROUP BY signal_type"
            ), {"days": days}).fetchall()
            buys = sum(r[1] for r in rows if r[0] in BULLISH_SIGNALS)
            sells = sum(r[1] for r in rows if r[0] in BEARISH_SIGNALS)
            total = buys + sells
            if total >= 2:
                ratio = buys / total
                score = (ratio - 0.5) * 2
                return SentimentComponent(
                    name="congressional", raw_value=ratio, score=max(-1.0, min(1.0, score)), weight=0.0,
                    detail=f"Congress: {buys} buys, {sells} sells, ratio={ratio:.0%}",
                )
    except Exception as e:
        log.debug("Congressional scoring failed: {e}", e=e)
    return SentimentComponent(name="congressional", raw_value=0.0, score=0.0, weight=0.0, detail="No data available")


def _score_yield_curve(engine: Engine) -> SentimentComponent:
    """10Y-2Y spread — positive = normal (bullish), negative = inverted (bearish)."""
    try:
        with engine.connect() as conn:
            # The FRED puller stores this series as ``T10Y2Y`` (no prefix);
            # ``FRED:T10Y2Y`` matched nothing, so this component always read
            # "No data available". Verified against griddb 2026-09-17:
            # ``T10Y2Y`` present to 2026-09-17, ``FRED:T10Y2Y`` absent.
            row = read_latest(conn, "T10Y2Y")
            if row:
                spread = row.value
                # Spread > 0.5 = healthy, 0 to 0.5 = flattening, < 0 = inverted
                if spread > 1.0:
                    score = 0.8
                elif spread > 0:
                    score = spread * 0.8
                else:
                    score = max(-1.0, spread * 1.5)
                return SentimentComponent(
                    name="yield_curve", raw_value=spread, score=max(-1.0, min(1.0, score)), weight=0.0,
                    detail=f"10Y-2Y spread={spread:+.2f}% ({'inverted' if spread < 0 else 'normal'})",
                )
    except Exception as e:
        log.debug("Yield curve scoring failed: {e}", e=e)
    return SentimentComponent(name="yield_curve", raw_value=0.0, score=0.0, weight=0.0, detail="No data available")


def _score_credit_spread(engine: Engine) -> SentimentComponent:
    """HYG vs LQD ratio — rising = risk appetite (bullish), falling = flight to quality."""
    try:
        with engine.connect() as conn:
            hyg_rows = _recent_closes(conn, "YF:HYG:close", 21)
            lqd_rows = _recent_closes(conn, "YF:LQD:close", 21)
            if len(hyg_rows) >= 2 and len(lqd_rows) >= 2:
                hyg_now = hyg_rows[0].value
                lqd_now = lqd_rows[0].value
                ratio_now = hyg_now / lqd_now if lqd_now > 0 else 1.0

                hyg_prev = hyg_rows[-1].value
                lqd_prev = lqd_rows[-1].value
                ratio_prev = hyg_prev / lqd_prev if lqd_prev > 0 else 1.0

                change = (ratio_now - ratio_prev) / ratio_prev
                score = max(-1.0, min(1.0, change * 20))  # ±5% change → ±1.0
                return SentimentComponent(
                    name="credit_spread", raw_value=change, score=score, weight=0.0,
                    detail=f"HYG/LQD ratio change={change:+.2%} ({'risk-on' if change > 0 else 'risk-off'})",
                )
    except Exception as e:
        log.debug("Credit spread scoring failed: {e}", e=e)
    return SentimentComponent(name="credit_spread", raw_value=0.0, score=0.0, weight=0.0, detail="No data available")


def _abstain(name: str, reason: str, detail: str, obs_date: date | None = None) -> SentimentComponent:
    return SentimentComponent(
        name=name, raw_value=0.0, score=0.0, weight=0.0, detail=detail, abstain_reason=reason,
        obs_date=obs_date.isoformat() if obs_date else None,
    )


def _utc_today() -> date:
    return datetime.now(timezone.utc).date()


def _described_day(conn: Any, row_id: int | None, key: str) -> date | None:
    """The day a stored row describes, from its own payload; None when it does not say."""
    payload = conn.execute(
        text("SELECT raw_payload FROM raw_series WHERE id = :id AND pull_status = 'SUCCESS'"), {"id": row_id},
    ).scalar()
    try:
        if isinstance(payload, str):
            payload = json.loads(payload)
        return date.fromisoformat(payload[key])
    except (KeyError, TypeError, ValueError):
        return None


def _social_tone(conn: Any, pattern: str, day_key: str | None, today: date) -> tuple[float, int, date] | None:
    """(mean tone, tickers, day described) of the newest day in one feed, or None.

    One day only, so tickers read on different days are never averaged together.
    Freshness is judged on the day described, which can be earlier than the
    fetch day in ``obs_date``. A row that should name its day and does not is
    left out.
    """
    newest: list[tuple[date, float]] = []
    for t in _SOCIAL_TICKERS:
        rows = read_window_known_at(
            conn, pattern.format(t=t), source=_SOCIAL_SOURCE, as_of=today, lag=None,
            start=today - timedelta(days=_SOCIAL_MAX_AGE_DAYS), id_tiebreak=True,
        )
        if not rows or not -1.0 <= rows[-1].value <= 1.0:
            continue
        described = rows[-1].obs_date if day_key is None else _described_day(conn, rows[-1].row_id, day_key)
        if described is not None and 0 <= (today - described).days <= _SOCIAL_MAX_AGE_DAYS:
            newest.append((described, rows[-1].value))
    if not newest:
        return None
    day = max(d for d, _ in newest)
    tones = [v for d, v in newest if d == day]
    if len(tones) < _SOCIAL_MIN_TICKERS:
        return None
    return sum(tones) / len(tones), len(tones), day


def _reddit_direction(conn: Any, today: date) -> tuple[float, str, date] | None:
    """(net direction, detail, newest date) of tracked Reddit calls, or None.

    ingestion/altdata/smart_money.py stores these as signal_type HEAT_SPIKE with
    the direction inside signal_value. Its unique key keeps one row per author,
    ticker and day, so this counts those records, not distinct posts.
    """
    rows = conn.execute(text(
        "SELECT signal_value, signal_date FROM signal_sources "
        "WHERE source_type = 'social' AND signal_type = 'HEAT_SPIKE' "
        "AND signal_date >= :cutoff AND signal_date <= :today"
    ), {"cutoff": today - timedelta(days=_REDDIT_DIRECTION_DAYS), "today": today}).fetchall()
    bull = bear = 0
    newest: date | None = None
    for value, signal_date in rows:
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except ValueError:
                continue
        if not isinstance(value, dict) or value.get("platform") != "reddit":
            continue
        direction = value.get("direction")
        if direction not in ("BULLISH", "BEARISH"):
            continue
        bull += direction == "BULLISH"
        bear += direction == "BEARISH"
        day = signal_date if isinstance(signal_date, date) else date.fromisoformat(str(signal_date)[:10])
        newest = day if newest is None else max(newest, day)
    if newest is None or bull + bear < _REDDIT_MIN_RECORDS:
        return None
    detail = f"tracked Reddit author-ticker-days: {bull} bullish, {bear} bearish"
    return (bull - bear) / (bull + bear), detail, newest


def _score_social_sentiment(engine: Engine) -> SentimentComponent:
    """Mood of public posts: the plain mean of every social feed with a recent reading.

    Each feed is read on its own connection, so one that fails is named in the
    detail and the others still count.
    """
    name = "social_sentiment"
    today = _utc_today()

    def tone_reader(feed: str, pattern: str) -> Any:
        def read(conn: Any) -> tuple[float, str, date] | None:
            tone = _social_tone(conn, pattern, _SOCIAL_DAY_KEYS.get(feed), today)
            return None if tone is None else (tone[0], f"{feed} tone={tone[0]:+.2f} over {tone[1]} tickers", tone[2])
        return read

    readers = {feed: tone_reader(feed, pattern) for feed, pattern in _SOCIAL_TONE_SERIES.items()}
    readers["Reddit"] = lambda conn: _reddit_direction(conn, today)

    readings: list[tuple[float, str, date]] = []
    failed: list[str] = []
    for feed, read in readers.items():
        try:
            with engine.connect() as conn:
                reading = read(conn)
        except Exception as e:
            log.warning("Social mood: {f} read failed: {e}", f=feed, e=e)
            failed.append(feed)
            continue
        if reading is not None:
            readings.append(reading)
    if not readings:
        if failed:
            return _abstain(name, "read_failed", f"Read failed for {', '.join(failed)}; no social reading available")
        return _abstain(name, "no_recent_social_reading", "No recent social reading available")
    mean = sum(r[0] for r in readings) / len(readings)
    detail = "; ".join(f"{r[1]} ({r[2]})" for r in readings)
    if failed:
        detail += f"; read failed for {', '.join(failed)}"
    return SentimentComponent(
        name=name, raw_value=mean, score=mean, weight=0.0,
        detail=detail, obs_date=min(r[2] for r in readings).isoformat(),
    )


def _score_fear_greed(engine: Engine) -> SentimentComponent:
    """The stored CNN Fear & Greed Index. Unknown when missing or stale, never rebuilt from VIX."""
    name = "fear_greed"
    try:
        today = _utc_today()
        with engine.connect() as conn:
            obs = read_latest(conn, "feargreed.cnn_value", source="Fear_Greed", as_of=today)
    except Exception as e:
        log.warning("Fear & Greed read failed: {e}", e=e)
        return _abstain(name, "read_failed", "CNN Fear & Greed could not be read; no reading available")
    if obs is None:
        return _abstain(name, "missing_cnn_fear_greed", "No CNN Fear & Greed reading available")
    if (today - obs.obs_date).days > _FEAR_GREED_MAX_AGE_DAYS:
        return _abstain(
            name, "stale_cnn_fear_greed",
            f"CNN Fear & Greed last read {obs.obs_date}; no current reading available", obs.obs_date,
        )
    if not 0.0 <= obs.value <= 100.0:
        return _abstain(
            name, "invalid_cnn_fear_greed",
            "CNN Fear & Greed is outside 0-100; no valid reading available", obs.obs_date,
        )
    return SentimentComponent(
        name=name, raw_value=obs.value, score=(obs.value - 50.0) / 50.0, weight=0.0,
        detail=f"CNN Fear & Greed={obs.value:.0f}/100 ({obs.obs_date})", obs_date=obs.obs_date.isoformat(),
    )


def _score_news_tone(engine: Engine) -> SentimentComponent:
    """San Francisco Fed Daily News Sentiment Index: tone of economic news, not of public posts."""
    name = "news_tone"
    try:
        today = _utc_today()
        with engine.connect() as conn:
            obs = read_latest(conn, "sffed.news_sentiment", source="SF_Fed_News_Sentiment", as_of=today)
    except Exception as e:
        log.warning("News tone read failed: {e}", e=e)
        return _abstain(name, "read_failed", "News tone could not be read; no reading available")
    if obs is None:
        return _abstain(name, "missing_news_tone", "No San Francisco Fed news tone available")
    if not math.isfinite(obs.value):
        return _abstain(name, "invalid_news_tone", "San Francisco Fed news tone is not a number; no valid reading available")
    if (today - obs.obs_date).days > _NEWS_TONE_MAX_AGE_DAYS:
        return _abstain(
            name, "stale_news_tone",
            f"San Francisco Fed news tone last read {obs.obs_date}; no current reading available", obs.obs_date,
        )
    return SentimentComponent(
        name=name, raw_value=obs.value, score=max(-1.0, min(1.0, obs.value)), weight=0.0,
        detail=f"San Francisco Fed news sentiment={obs.value:+.2f} ({obs.obs_date})",
        obs_date=obs.obs_date.isoformat(),
    )


def _score_convergence(engine: Engine) -> SentimentComponent:
    """Multi-source signal convergence — strong agreement = higher conviction."""
    try:
        from intelligence.trust_scorer import detect_convergence
        events = detect_convergence(engine)
        if events:
            bull = sum(1 for e in events if e.get("signal_type", "").upper() in ("BUY", "BULLISH", "LONG"))
            bear = sum(1 for e in events if e.get("signal_type", "").upper() in ("SELL", "BEARISH", "SHORT"))
            total = bull + bear
            if total > 0:
                score = (bull - bear) / total
                return SentimentComponent(
                    name="convergence", raw_value=len(events), score=max(-1.0, min(1.0, score)), weight=0.0,
                    detail=f"{len(events)} convergence events: {bull} bullish, {bear} bearish",
                )
    except Exception as e:
        log.debug("Convergence scoring failed: {e}", e=e)
    return SentimentComponent(name="convergence", raw_value=0.0, score=0.0, weight=0.0, detail="No data available")


# ── Main scorer ──────────────────────────────────────────────────────────

def compute_sentiment(engine: Engine) -> SentimentResult:
    """Compute deterministic market sentiment from all available data.

    Returns a SentimentResult with score in [-1.0, +1.0] and full breakdown.
    """
    _ensure_tables(engine)
    weights, version = _load_weights(engine)

    # Score all components — each returns [-1, +1] independently
    components = [
        # Price & Momentum
        _score_momentum(engine),
        _score_breadth(engine),
        _score_trend(engine),
        # Volatility & Fear
        _score_volatility(engine),
        _score_vol_term_structure(engine),
        _score_put_call_ratio(engine),
        # Flows & Positioning
        _score_flows(engine),
        _score_dark_pool(engine),
        _score_etf_flows(engine),
        # Signals & Intelligence
        _score_signals(engine),
        _score_insider(engine),
        _score_congressional(engine),
        # Macro & Rates
        _score_regime(engine),
        _score_yield_curve(engine),
        _score_credit_spread(engine),
        # Convergence
        _score_convergence(engine),
        # Mood only (MOOD_ONLY_COMPONENTS): shown, never weighted
        _score_social_sentiment(engine),
        _score_fear_greed(engine),
        _score_news_tone(engine),
    ]

    # Apply weights: only components with a directional/valid reading participate.
    # Mood-only and abstained/unavailable components keep weight=0.0, and active weights are
    # renormalized to sum to 1.0 so missing/unsigned proxies carry zero weight.
    active_raw: list[tuple[SentimentComponent, float]] = []
    for comp in components:
        if comp.name in MOOD_ONLY_COMPONENTS:
            comp.weight = 0.0
            comp.detail = f"{comp.detail} [{_MOOD_NOTE}]"
            continue
        if _is_unavailable_component(comp):
            comp.weight = 0.0
            continue
        w = float(weights.get(comp.name, 0.0))
        if w <= 0.0:
            comp.weight = 0.0
            continue
        active_raw.append((comp, w))

    total_weight = sum(w for _, w in active_raw)
    weighted_sum = 0.0
    if total_weight > 0:
        for comp, w in active_raw:
            norm_w = w / total_weight
            comp.weight = norm_w
            weighted_sum += comp.score * norm_w

    score = max(-1.0, min(1.0, weighted_sum)) if total_weight > 0 else 0.0

    # Determine label
    label = "NEUTRAL"
    for (lo, hi), lbl in LABEL_MAP.items():
        if lo <= score <= hi:
            label = lbl
            break

    # Build context sentence
    active = [comp for comp, _ in active_raw]
    if active:
        strongest = max(active, key=lambda c: abs(c.score * c.weight))
        context = (
            f"Market sentiment is {label.lower().replace('_', ' ')} "
            f"(score {score:+.2f}), driven primarily by {strongest.name} "
            f"({strongest.detail})."
        )
    else:
        context = "Insufficient data to compute sentiment."

    return SentimentResult(
        score=score,
        label=label,
        components=components,
        context=context,
        timestamp=datetime.now(timezone.utc).isoformat(),
        weights_version=version,
    )


# ── Prediction logging ───────────────────────────────────────────────────

def log_prediction(engine: Engine, result: SentimentResult) -> int | None:
    """Store a sentiment prediction for later self-scoring.

    Returns the prediction ID or None on failure.
    """
    try:
        with engine.connect() as conn:
            # Don't double-log for the same date
            existing = conn.execute(text(
                "SELECT id FROM sentiment_predictions "
                "WHERE prediction_date = CURRENT_DATE LIMIT 1"
            )).fetchone()
            if existing:
                return existing[0]

            row = conn.execute(text(
                "INSERT INTO sentiment_predictions "
                "(prediction_date, score, label, components, weights, weights_version) "
                "VALUES (CURRENT_DATE, :score, :label, :components, :weights, :version) "
                "RETURNING id"
            ), {
                "score": result.score,
                "label": result.label,
                "components": json.dumps([
                    {"name": c.name, "score": c.score, "weight": c.weight}
                    for c in result.components
                ]),
                "weights": json.dumps(
                    {c.name: c.weight for c in result.components}
                ),
                "version": result.weights_version,
            }).fetchone()
            conn.commit()
            pred_id = row[0] if row else None
            log.info("Logged sentiment prediction id={id}, score={s}", id=pred_id, s=result.score)
            return pred_id
    except Exception as e:
        log.warning("Failed to log sentiment prediction: {e}", e=e)
        return None


# ── Self-scoring loop ────────────────────────────────────────────────────

def score_past_predictions(
    engine: Engine, *, update_weights: bool = True
) -> dict[str, Any]:
    """Score pending predictions whose evaluation window has passed.

    Compares predicted sentiment direction vs realized SPY 5-day return and
    records ``realized_return`` / ``outcome`` / ``scored_at`` on each row.

    ``update_weights`` (default True) keeps the historical contract of
    ``run_sentiment_cycle`` and ``scripts/grid_cron.sh sentiment``: once at
    least 3 predictions are scored in one call, ``_update_weights`` runs and
    may insert a new ``sentiment_weights`` version that later
    ``compute_sentiment`` calls consume. ``update_weights=False`` is the
    outcome-only path for the scheduled closer in ``intelligence/scheduler.py``:
    outcomes are recorded, no weight row is ever inserted. The returned
    ``weight_promotion`` says which happened: ``"disabled"``, ``"not_due"``
    (fewer than 3 scored) or ``"attempted"`` (``_update_weights`` ran; it
    still needs >= 10 scored rows in history to insert).

    Returns summary of scoring results.
    """
    _ensure_tables(engine)
    scored = 0
    correct = 0
    results = []

    try:
        with engine.connect() as conn:
            # Find predictions old enough to score
            pending = conn.execute(text(
                "SELECT id, prediction_date, score, label, components, weights "
                "FROM sentiment_predictions "
                "WHERE outcome = 'PENDING' "
                "AND prediction_date <= CURRENT_DATE - :window "
                "ORDER BY prediction_date"
            ), {"window": EVALUATION_WINDOW_DAYS}).fetchall()

            if not pending:
                return {
                    "scored": 0,
                    "message": "No predictions ready to score",
                    "weight_promotion": "disabled" if not update_weights else "not_due",
                }

            for pred in pending:
                pred_id, pred_date, pred_score, pred_label, comp_json, weight_json = pred

                # Get realized SPY return over the evaluation window
                spy_rows = read_window(
                    conn, "YF:^GSPC:close",
                    source="yfinance",
                    start=pred_date,
                    as_of=pred_date + timedelta(days=EVALUATION_WINDOW_DAYS + 3),  # Buffer for weekends
                )

                if len(spy_rows) < 2:
                    continue  # Not enough price data yet

                start_price = spy_rows[0].value
                end_price = spy_rows[-1].value
                realized = (end_price - start_price) / start_price

                # Did we get the direction right?
                predicted_dir = 1 if pred_score > 0.05 else (-1 if pred_score < -0.05 else 0)
                actual_dir = 1 if realized > 0.005 else (-1 if realized < -0.005 else 0)

                if predicted_dir == 0:
                    outcome = "NEUTRAL_CORRECT" if abs(realized) < 0.01 else "NEUTRAL_WRONG"
                    is_correct = abs(realized) < 0.01
                elif predicted_dir == actual_dir:
                    outcome = "CORRECT"
                    is_correct = True
                else:
                    outcome = "WRONG"
                    is_correct = False

                conn.execute(text(
                    "UPDATE sentiment_predictions "
                    "SET realized_return = :ret, outcome = :outcome, scored_at = NOW() "
                    "WHERE id = :id"
                ), {"ret": realized, "outcome": outcome, "id": pred_id})

                scored += 1
                if is_correct:
                    correct += 1

                results.append({
                    "date": str(pred_date),
                    "predicted": pred_score,
                    "realized": realized,
                    "outcome": outcome,
                })

            conn.commit()

    except Exception as e:
        log.warning("Scoring failed: {e}", e=e)
        return {"scored": 0, "error": str(e)}

    # Learned-weight promotion is coupled to scoring only on the default
    # path. The scheduled outcome closer passes update_weights=False, so
    # recording outcomes never inserts a sentiment_weights row unless the
    # operator enabled promotion (config.GRID_ENABLE_SENTIMENT_WEIGHT_PROMOTION).
    if not update_weights:
        weight_promotion = "disabled"
    elif scored >= 3:
        _update_weights(engine)
        weight_promotion = "attempted"
    else:
        weight_promotion = "not_due"

    accuracy = (correct / scored * 100) if scored > 0 else 0
    log.info(
        "Scored {n} predictions: {c}/{n} correct ({a:.0f}%), weight_promotion={w}",
        n=scored, c=correct, a=accuracy, w=weight_promotion,
    )

    return {
        "scored": scored,
        "correct": correct,
        "accuracy": round(accuracy, 1),
        "results": results,
        "weight_promotion": weight_promotion,
    }


def _update_weights(engine: Engine) -> None:
    """Bayesian weight update based on component-level accuracy.

    For each component, compute what fraction of correct predictions
    had that component pointing the right direction. Boost weights
    for reliable components, dampen unreliable ones.
    """
    try:
        with engine.connect() as conn:
            # Get all scored predictions
            rows = conn.execute(text(
                "SELECT score, components, outcome, realized_return "
                "FROM sentiment_predictions "
                "WHERE outcome IN ('CORRECT', 'WRONG', 'NEUTRAL_CORRECT', 'NEUTRAL_WRONG') "
                "ORDER BY prediction_date DESC "
                "LIMIT 60"  # Last ~3 months of daily predictions
            )).fetchall()

            if len(rows) < 10:
                return  # Need minimum history

            # Track per-component accuracy
            comp_hits: dict[str, float] = {}
            comp_total: dict[str, float] = {}

            for pred_score, comp_json, outcome, realized in rows:
                comps = comp_json if isinstance(comp_json, list) else json.loads(comp_json)

                for c in comps:
                    if float(c.get("weight") or 0.0) <= 0.0:
                        continue
                    name = c["name"]
                    comp_score = c["score"]
                    comp_total[name] = comp_total.get(name, 0) + 1

                    # Did this component's direction match reality?
                    comp_dir = 1 if comp_score > 0.05 else (-1 if comp_score < -0.05 else 0)
                    actual_dir = 1 if realized > 0.005 else (-1 if realized < -0.005 else 0)

                    if comp_dir == actual_dir or (comp_dir == 0 and abs(realized) < 0.01):
                        comp_hits[name] = comp_hits.get(name, 0) + 1

            # Compute new weights using Bayesian beta posterior
            new_weights = {}
            for name in DEFAULT_WEIGHTS:
                hits = comp_hits.get(name, 0)
                total = comp_total.get(name, 0)
                # Beta posterior: (hits + 1) / (total + 2)
                accuracy = (hits + 1) / (total + 2)
                # Map accuracy [0.3, 0.7] → weight [0.05, 0.5]
                weight = 0.05 + (accuracy - 0.3) * (0.45 / 0.4)
                new_weights[name] = round(max(0.05, min(0.5, weight)), 4)

            # Normalize to sum to 1.0
            total_w = sum(new_weights.values())
            new_weights = {k: round(v / total_w, 4) for k, v in new_weights.items()}

            # Get current version
            _, current_version = _load_weights(engine)
            new_version = current_version + 1

            # Overall accuracy
            correct_count = sum(1 for r in rows if r[2] in ("CORRECT", "NEUTRAL_CORRECT"))
            overall_accuracy = correct_count / len(rows)

            conn.execute(text(
                "INSERT INTO sentiment_weights (weights, version, accuracy) "
                "VALUES (:weights, :version, :accuracy)"
            ), {
                "weights": json.dumps(new_weights),
                "version": new_version,
                "accuracy": overall_accuracy,
            })
            conn.commit()

            log.info(
                "Updated sentiment weights v{v}: {w} (accuracy={a:.1%})",
                v=new_version, w=new_weights, a=overall_accuracy,
            )

    except Exception as e:
        log.warning("Weight update failed: {e}", e=e)


# ── Full cycle (called by Hermes) ────────────────────────────────────────

def run_sentiment_cycle(engine: Engine) -> dict[str, Any]:
    """Full sentiment cycle: score past predictions, compute current, log it.

    Call this from Hermes at market open and close.
    """
    # Step 1: Score any past predictions that are ready
    scoring_result = score_past_predictions(engine)

    # Step 2: Compute current sentiment
    result = compute_sentiment(engine)

    # Step 3: Log prediction
    pred_id = log_prediction(engine, result)

    return {
        "sentiment": result.to_dict(),
        "prediction_id": pred_id,
        "scoring": scoring_result,
    }
