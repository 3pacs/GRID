"""
GRID Oracle Engine — Self-improving prediction loop.

The Oracle makes direct, scoreable predictions and iterates on what works.
Every prediction is logged with full provenance. After expiry, predictions
are scored against reality. Model weights evolve based on track record.

Architecture:
  1. Signal Assembly  — gather all available signals for a ticker
  2. Anti-Signal Check — explicitly find contradicting evidence
  3. Model Ensemble   — run all active models, weight by track record
  4. Prediction Generation — specific strike, expiry, direction, confidence
  5. Immutable Logging — every prediction journaled with full context
  6. Post-Expiry Scoring — automated P/L and hit-rate tracking
  7. Weight Evolution — winning models get more weight, losers decay
  8. Oracle Report — formatted digest with predictions + anti-signals

The Oracle tests constantly. It doesn't wait for perfect signals.
It makes predictions at every confidence level and scores them ALL.
Low-confidence predictions that hit teach us something.
High-confidence predictions that miss teach us more.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import threading
from collections import Counter
from dataclasses import asdict, dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from enum import Enum
from typing import Any

import numpy as np
from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

from store.options_provenance import (
    ORACLE_PRIVATE_USE_KEY,
    ORACLE_PRIVATE_USE_SCHWAB,
    SIGNAL_ROW_IS_SCHWAB,
    VISIBLE_CAPTURE_BATCHES,
    VISIBLE_DAILY_SIGNALS,
    oracle_reads_schwab,
    provider_is_schwab,
    visible_sql,
)

# The market session an Oracle decision belongs to is a New York day.
_NY_SESSION_TZ = ZoneInfo("America/New_York")

# ── The options-signal row at the decision clock (live only) ─────────────
#
# ``options_daily_signals`` keeps one mutable row per (ticker, signal_date):
# every capture of the day overwrites it in place, and ``created_at`` is the
# time of its last write (``ingestion/options.py``; a lower bound, the writing
# transaction's start). There is no revision history and no commit-time
# availability clock. So, as ``analysis/thesis_scorer.py`` already does for
# this table:
#
# * only a live read is sound. A live read sees committed rows, and its
#   decision clock is the instant just before the read;
# * what the row said at a past decision clock cannot be reproduced. A replay
#   never reads this source: it is refused, not answered from the row as it
#   stands now, and no earlier session is substituted;
# * a row with no provable timing (no market day, no write time) is not used.
#
# Which of the two a caller is doing is DECLARED, never inferred. A replay of
# a 10:00 decision run at 10:08 looks, by its clocks, exactly like a decision
# being made at 10:08, and a row overwritten at 10:07 would pass any "recent
# enough" test. So the per-ticker pass takes a decision mode (AGENTS.md, "New
# knowledge: act on now, grade on then": every read that feeds a decision or a
# grade declares its mode and its cutoff), and an undeclared mode is a replay.
#
# The policy name is stored with every prediction's basis. A different rule
# gets a new name, never a rewrite of this one.
OPTIONS_SIGNAL_POLICY = "oracle_options_signal_live_v2"
#: What do we know now? A decision being made now, on its own recorded clock.
DECISION_MODE_ACTING = "acting"
#: What did we know when we decided? Replays, backtests, grading.
DECISION_MODE_REPLAY = "replay"
OPTIONS_USED = "used"
OPTIONS_NO_ROW = "no_row"
OPTIONS_UNREAD = "unread"
OPTIONS_OTHER_SESSION = "unavailable_other_market_session"
OPTIONS_TIMING_UNVERIFIABLE = "unavailable_timing_unverifiable"
# Same strings as analysis/thesis_scorer.py for the same two findings.
OPTIONS_REPLAY_UNAVAILABLE = "historical_replay_unavailable"
OPTIONS_WRITTEN_AFTER_CLOCK = "unavailable_written_after_decision_clock"

# The one options-signal row the Oracle reads per ticker: values, lineage,
# market day and last-write time in one statement
# (``OracleEngine._read_options_signal``).
_OPTIONS_SIGNAL_SQL = (
    "SELECT put_call_ratio, iv_atm, iv_skew, max_pain, spot_price,"
    " total_oi, term_structure_slope, oi_concentration, "
    + SIGNAL_ROW_IS_SCHWAB + " AS schwab_private, signal_date, created_at"
    " FROM " + VISIBLE_DAILY_SIGNALS
    + " ods WHERE ticker = :t AND total_oi >= 1000 AND (iv_atm IS NULL OR iv_atm >= 0.03)"
    " ORDER BY signal_date DESC LIMIT 1"
)


def _is_aware_clock(value: Any) -> bool:
    """True for a timezone-aware datetime (judged by behaviour, not by class)."""
    return (hasattr(value, "astimezone") and hasattr(value, "utcoffset")
            and getattr(value, "tzinfo", None) is not None and value.utcoffset() is not None)


def _as_market_day(value: Any) -> date | None:
    """A DATE column as a date, whatever the driver returned. None when it is not one."""
    if isinstance(value, str):
        try:
            return date.fromisoformat(value[:10])
        except ValueError:
            return None
    if hasattr(value, "utcoffset") and hasattr(value, "date"):      # a datetime
        return value.date()
    return value if hasattr(value, "isoformat") and hasattr(value, "toordinal") else None


def _as_utc_clock(value: Any) -> datetime | None:
    """A TIMESTAMPTZ column as an aware UTC datetime. None when it is missing or unzoned."""
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    return value.astimezone(timezone.utc) if _is_aware_clock(value) else None


@dataclass(frozen=True)
class OptionsSignalRead:
    """The options-signal row one Oracle pass consumed, and whether it is Schwab-derived.

    ``values`` is the eight signal columns, or ``None`` when the ticker has no
    qualifying row. ``schwab_private`` comes from the same statement as the
    values, so the prediction's tag describes exactly what it used.
    """

    values: tuple[Any, ...] | None
    schwab_private: bool
    #: The market day the row describes, its last-write time, and the instant
    #: just before it was read (the live decision clock). All three are set by
    #: the engine's own read; a read built by a caller has none, and
    #: ``decision_time_options_read`` does not use it.
    signal_date: date | None = None
    written_at: datetime | None = None
    read_at: datetime | None = None

from oracle.entry_price_policy import (
    ABSTENTION_KIND_KEY, ABSTENTION_NO_QUALIFIED_QUOTE, NULL_WRITE_POLICY, entry_price_score_note,
)
from store.journal_qualification import DECISION_JOURNAL, non_provisional_journal_select

from oracle.model_factory import signal_registry_enabled as _signal_registry_enabled

_USE_SIGNAL_REGISTRY = _signal_registry_enabled()


# ── Prediction Types ────────────────────────────────────────────────────────

class PredictionType(str, Enum):
    DIRECTION = "direction"        # Up/down by expiry
    STRIKE_HIT = "strike_hit"      # Will reach strike price
    RANGE = "range"                # Will stay within range
    FLOW_SHIFT = "flow_shift"      # Capital flow direction change


class Verdict(str, Enum):
    PENDING = "pending"
    HIT = "hit"
    MISS = "miss"
    PARTIAL = "partial"            # Right direction, wrong magnitude
    NO_DATA = "no_data"             # Price data unavailable at generation time


@dataclass
class Signal:
    """A single signal contributing to a prediction."""
    name: str
    family: str                    # rates, credit, vol, equity, etc.
    value: float
    z_score: float
    direction: str                 # "bullish", "bearish", "neutral"
    weight: float                  # Model weight for this signal
    freshness_hours: float | None  # Exact age, unknown for DATE-only observations
    provenance: dict[str, Any] = field(default_factory=dict)


MAX_ACTOR_RECEIPT_BYTES = 16_384

# Proportional anti-signal veto threshold: veto a call when opposing
# directional weighted mass exceeds this fraction of total directional mass.
OPPOSING_VETO_FRACTION: float = 0.40

# Conversion factor from calendar-day horizon to trading-day horizon when
# scaling daily trading-session realized volatility via sqrt(h_trading).
TRADING_DAYS_PER_CALENDAR_DAY: float = 252.0 / 365.0

# External cross-lens / regulatory anti-signal names that retain hard veto power.
_HARD_VETO_ANTI_SIGNALS: frozenset[str] = frozenset({
    "cross_lens_supply_shock",
    "regulatory_threat",
})

# How each model left a ticker in one ``_oracle_one_ticker`` call (reporting
# only; ``generate_predictions`` gathers them into ``_last_forward_detail``).
# Until 2026-12-01 every exit below except the vetoes and no_vol was silent, so
# a forward pass in which no model voted said only "no candidate": 11-27 and
# 11-30 needed production reads to find that 191 models had no signals and
# 114 had no directional ones. The two signal exits carry where the model's
# signals came from (registry rows, its feature families, or neither).
NO_VOTE_CANDIDATE = "candidate"
NO_VOTE_TOO_FEW_SIGNALS = "too_few_signals"
NO_VOTE_NO_DIRECTION = "no_direction"
NO_VOTE_VETO_OPPOSING = "veto_opposing"
NO_VOTE_VETO_HARD_ANTI = "veto_hard_anti"
NO_VOTE_NO_VOL = "no_vol"
NO_VOTE_MODEL_ERROR = "model_error"
NO_VOTE_TIMESFM_NO_FORECAST = "timesfm_no_forecast"
NO_VOTE_TIMESFM_HORIZON = "timesfm_horizon_mismatch"
NO_VOTE_TIMESFM_NO_CALL = "timesfm_no_call"
#: Added by ``generate_predictions`` after the model loop.
NO_VOTE_GUARD_REJECTED = "guard_rejected"
NO_VOTE_NOT_ADMITTED = "not_admitted"
SIGNAL_ORIGIN_REGISTRY = "registry"
SIGNAL_ORIGIN_FAMILIES = "families"
SIGNAL_ORIGIN_NO_FAMILIES = "no_families"

# Process-level daily dedup state for unknown-polarity feature logging so the
# set of unknown feature names is emitted at INFO once per process per day.
_UNKNOWN_POLARITY_LOG_LOCK = threading.Lock()
_UNKNOWN_POLARITY_LOGGED: dict[date, set[str]] = {}


def _log_unknown_polarity_features(unknown_names: set[str], today: date) -> None:
    """Log newly encountered unknown-polarity feature names at INFO once per day."""
    if not unknown_names:
        return
    with _UNKNOWN_POLARITY_LOG_LOCK:
        seen_today = _UNKNOWN_POLARITY_LOGGED.get(today)
        if seen_today is None:
            _UNKNOWN_POLARITY_LOGGED.clear()
            seen_today = set()
            _UNKNOWN_POLARITY_LOGGED[today] = seen_today
        new_names = sorted(unknown_names - seen_today)
        if new_names:
            seen_today.update(new_names)
    if new_names:
        log.info(
            "Oracle signal gather: {n} unknown-polarity feature(s) treated as "
            "non-directional on {day}: {names}",
            n=len(new_names),
            day=today.isoformat(),
            names=", ".join(new_names),
        )


def _inject_actor_evidence(signals: list[Signal], batch: dict[str, Any]) -> dict[str, Any]:
    """Plan complete used lineage, enforce size, then apply actor evidence atomically.

    The byte cap covers the audit and duplicated per-Signal provenance. Sampled
    excluded detail never implies completeness. A receipt that cannot fit yields
    no actor boost/vote, rather than a partial or unauditable contribution.
    """
    audit = {k: v for k, v in batch.items() if k != "signals"}
    audit.update(direct_vote_row_ids=[], weight_boosts=[], used_groups=[],
                 receipt_byte_limit=MAX_ACTOR_RECEIPT_BYTES)
    planned_boosts: list[tuple[Signal, float]] = []
    injected: list[Signal] = []
    used: dict[Any, dict] = {}
    if batch.get("complete"):
        actor_sigs = [s for s in batch.get("signals", []) if s["direction"] in {"bullish", "bearish"}]
        actor_trust_by_type: dict[str, float] = {}
        for asig in actor_sigs:
            channel = asig["signal_type"]
            trust = asig["actor_trust"] * asig["actor_influence"]
            actor_trust_by_type[channel] = max(actor_trust_by_type.get(channel, 0), trust)
        for sig in signals:
            source = getattr(sig, "source_module", "") or sig.family
            boost = actor_trust_by_type.get(source, 0)
            if boost > 0.5:
                contributors = [a for a in actor_sigs if a["signal_type"] == source
                                and a["actor_trust"] * a["actor_influence"] == boost]
                for a in contributors:
                    used[a["provenance"]["row_id"]] = a["provenance"]
                planned_boosts.append((sig, sig.weight * (0.5 + boost)))
                audit["weight_boosts"].append({
                    "signal_name": sig.name, "source_channel": source,
                    "prior_weight": sig.weight, "multiplier": 0.5 + boost,
                    "result_weight": sig.weight * (0.5 + boost),
                    "actor_row_ids": [a["provenance"]["row_id"] for a in contributors],
                })
        qualified = [s for s in actor_sigs if s["actor_influence"] > 0.7 and s["actor_trust"] > 0]
        audit["direct_vote_disposition_counts"] = {
            "injected": min(5, len(qualified)),
            "zero_weight": sum(s["actor_trust"] <= 0 for s in actor_sigs),
            "below_influence_threshold": sum(s["actor_influence"] <= 0.7 and s["actor_trust"] > 0
                                             for s in actor_sigs),
            "direct_vote_limit": max(0, len(qualified) - 5),
        }
        for asig in qualified[:5]:
            provenance = asig["provenance"]
            # Full support is stored once in the atomically replaced signals JSON. Each
            # displayed signal keeps its own timing/identity and an exact ref.
            signal_provenance = {k: v for k, v in provenance.items()
                                 if k not in {"supporting_rows", "supporting_row_ids"}}
            signal_provenance["used_group_row_id"] = provenance["row_id"]
            signal_provenance["used_group_location"] = "signals.actor_evidence.used_groups"
            injected.append(Signal(
                name=f"actor:{asig['actor']}", family="actor_intelligence",
                value=asig["actor_trust"],
                z_score=1.5 if asig["direction"] == "bullish" else -1.5,
                direction=asig["direction"],
                weight=asig["actor_trust"] * asig["actor_influence"],
                freshness_hours=None, provenance=signal_provenance,
            ))
            used[provenance["row_id"]] = provenance
            audit["direct_vote_row_ids"].append(provenance["row_id"])
        audit["direct_vote_limit"] = 5
        audit["eligible_group_count"] = len(actor_sigs)
    audit["used_groups"] = list(used.values())
    receipt = {"actor_evidence": audit, "actor_signals": [asdict(s) for s in injected]}
    if len(json.dumps(receipt, ensure_ascii=True, allow_nan=False).encode("utf-8")) > MAX_ACTOR_RECEIPT_BYTES:
        # Fixed-size summary only; do not copy arbitrarily long source strings.
        return {
            "as_of": batch.get("as_of"), "complete": False,
            "reason": "actor_receipt_size_limit_exceeded",
            "selection_reason": batch.get("reason"),
            "candidate_window_complete": bool(batch.get("complete")),
            "candidate_count_lower_bound": batch.get("candidate_count_lower_bound"),
            "observation_count": batch.get("observation_count", 0),
            "disposition_counts": batch.get("disposition_counts", {}),
            "observations": [], "observations_complete": False,
            "direct_vote_row_ids": [], "weight_boosts": [], "used_groups": [],
            "receipt_byte_limit": MAX_ACTOR_RECEIPT_BYTES,
        }
    for sig, weight in planned_boosts:
        sig.weight = weight
    signals.extend(injected)
    return audit


@dataclass
class AntiSignal:
    """Evidence contradicting the prediction."""
    name: str
    family: str
    value: float
    z_score: float
    contradiction: str             # What it contradicts and why
    severity: float                # 0-1, how much it undermines the prediction


@dataclass
class OraclePrediction:
    """A complete, scoreable prediction."""
    id: str                        # Unique hash
    timestamp: datetime
    ticker: str
    prediction_type: PredictionType
    direction: str                 # "CALL" / "PUT" / "LONG" / "SHORT"
    target_price: float | None     # Strike or target
    current_price: float | None
    expiry: date                   # When to score this
    confidence: float              # 0-1
    expected_move_pct: float       # Expected % move

    # Signal/anti-signal breakdown
    signals: list[Signal] = field(default_factory=list)
    anti_signals: list[AntiSignal] = field(default_factory=list)
    signal_strength: float = 0.0   # Net signal after anti-signal deduction
    coherence: float = 0.0         # How aligned are the signals (0-1)

    # Model attribution
    model_name: str = ""
    model_version: str = ""
    model_weights: dict = field(default_factory=dict)

    # Capital flow context
    flow_context: dict = field(default_factory=dict)

    # Scoring (filled after expiry)
    verdict: Verdict = Verdict.PENDING
    actual_price: float | None = None
    actual_move_pct: float | None = None
    pnl_pct: float | None = None
    scored_at: datetime | None = None
    score_notes: str = ""

    # Forecast horizon in calendar days (2026-09-10). Until now every
    # prediction expired at the next monthly options expiry (~35 d max), so
    # the 90 d calibration bucket could never fill (LEVER-PACKAGE.md §5.1).
    # None on legacy rows; derived from expiry when not explicitly requested.
    horizon_days: int | None = None
    recording_policy: str | None = None

    def to_dict(self) -> dict:
        d = asdict(self)
        d["prediction_type"] = self.prediction_type.value
        d["verdict"] = self.verdict.value
        d["timestamp"] = self.timestamp.isoformat()
        d["expiry"] = self.expiry.isoformat()
        d["signals"] = [asdict(s) for s in self.signals]
        d["anti_signals"] = [asdict(a) for a in self.anti_signals]
        if self.scored_at:
            d["scored_at"] = self.scored_at.isoformat()
        return d


# ── Model Registry ──────────────────────────────────────────────────────────

HORIZON_BUCKETS: tuple[str, ...] = ("1d", "7d", "30d", "90d")


def _default_horizon_buckets() -> dict[str, dict[str, float]]:
    return {
        bucket: {
            "weight": 1.0,
            "hits": 0,
            "misses": 0,
            "partials": 0,
            "scored": 0,
            "brier": 0.0,
            "ece": 0.0,
        }
        for bucket in HORIZON_BUCKETS
    }


def _parse_horizon_buckets(raw: Any) -> dict[str, dict[str, float]]:
    if raw is None:
        return _default_horizon_buckets()
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (TypeError, ValueError):
            return _default_horizon_buckets()
    if not isinstance(raw, dict):
        return _default_horizon_buckets()

    defaults = _default_horizon_buckets()
    parsed: dict[str, dict[str, float]] = {}
    for bucket_key in HORIZON_BUCKETS:
        stored = raw.get(bucket_key)
        if not isinstance(stored, dict):
            parsed[bucket_key] = defaults[bucket_key]
            continue
        merged = dict(defaults[bucket_key])
        for field_name in merged:
            if field_name not in stored:
                continue
            try:
                if field_name in {"weight", "brier", "ece"}:
                    merged[field_name] = float(stored[field_name])
                else:
                    merged[field_name] = int(stored[field_name])
            except (TypeError, ValueError):
                pass
        parsed[bucket_key] = merged
    return parsed


def _horizon_key(horizon: int | str | None, *, default: str = "7d") -> str:
    if horizon is None:
        return default
    if isinstance(horizon, str):
        candidate = horizon.strip().lower()
        if candidate in HORIZON_BUCKETS:
            return candidate
        if candidate.endswith("d") and candidate[:-1].isdigit():
            horizon = int(candidate[:-1])
        else:
            return default
    try:
        days = int(horizon)
    except (TypeError, ValueError):
        return default
    canonical = {1: "1d", 7: "7d", 30: "30d", 90: "90d"}
    if days in canonical:
        return canonical[days]
    nearest = min(canonical.keys(), key=lambda d: (abs(d - days), d))
    return canonical[nearest]


@dataclass
class OracleModel:
    """A prediction model with evolving weights."""
    name: str
    version: str
    description: str
    signal_families: list[str]     # Which signal families it uses
    weight: float = 1.0            # Current weight (evolves)
    predictions_made: int = 0
    hits: int = 0
    misses: int = 0
    partials: int = 0
    cumulative_pnl: float = 0.0
    sharpe: float = 0.0
    last_updated: datetime | None = None
    horizon_buckets: dict[str, dict[str, float]] = field(
        default_factory=_default_horizon_buckets
    )

    def bucket_weight(self, horizon: int | str | None) -> float:
        bucket = self.horizon_buckets.get(_horizon_key(horizon), {})
        weight = float(bucket.get("weight", 0.0) or 0.0)
        return weight if weight > 0.0 else float(self.weight)

    @property
    def hit_rate(self) -> float:
        total = self.hits + self.misses + self.partials
        return self.hits / total if total > 0 else 0.0

    @property
    def total_scored(self) -> int:
        return self.hits + self.misses + self.partials


# Default models — each combines different signal families
DEFAULT_MODELS = [
    OracleModel(
        name="flow_momentum",
        version="1.0",
        description="Capital flow direction + price momentum. "
                    "Predicts continuation when flows and momentum align.",
        signal_families=["equity", "flows", "breadth", "vol"],
    ),
    OracleModel(
        name="regime_contrarian",
        version="1.0",
        description="Regime state + mean reversion signals. "
                    "Contrarian when regime is extreme + OU parameters suggest reversion.",
        signal_families=["rates", "credit", "vol", "macro"],
    ),
    OracleModel(
        name="options_flow",
        version="1.0",
        description="Options positioning + dark pool signals. "
                    "PCR extremes + IV skew + max pain convergence.",
        signal_families=["sentiment", "vol", "equity"],
    ),
    OracleModel(
        name="cross_asset",
        version="1.0",
        description="Cross-asset confirmation. Rates, FX, commodities, credit "
                    "must all confirm equity direction.",
        signal_families=["rates", "fx", "commodity", "credit", "equity"],
    ),
    OracleModel(
        name="news_energy",
        version="1.0",
        description="News sentiment momentum + coherence. "
                    "When news energy aligns across sources, follow the force vector.",
        signal_families=["sentiment", "alternative", "equity"],
    ),
    OracleModel(
        name="timeseries_enhanced",
        version="1.0",
        description="TimesFM foundation model forecasts. "
                    "Uses probabilistic time-series predictions for direction, "
                    "confidence, and momentum signals.",
        signal_families=["timeseries_forecast"],
    ),
    OracleModel(
        name="holder_overlap",
        version="1.0",
        description="Institutional holder deal overlap.",
        signal_families=["insider", "flows"],
    ),
    OracleModel(
        name="fundamental",
        version="1.0",
        description="Fundamental-vs-price divergence.",
        signal_families=["macro", "equity"],
    ),
    OracleModel(
        name="contagion",
        version="1.0",
        description="Supply-chain shock propagation.",
        signal_families=["supply", "macro", "equity"],
    ),
]


class ModelRegistry:
    """Contract-driven oracle model weight updater."""

    _VERDICT_ADJ = {"HIT": 1.0, "PARTIAL": 0.5, "MISS": 0.0}
    _VERDICT_COL = {"HIT": "hits", "MISS": "misses", "PARTIAL": "partials"}
    _LR = 0.05
    _MIN_WEIGHT = 0.1
    _MAX_WEIGHT = 5.0

    def __init__(self, db_engine: Engine) -> None:
        self.engine = db_engine

    def update_from_contract(self, evt: Any) -> int:
        verdict = getattr(evt, "verdict", None)
        if verdict not in self._VERDICT_ADJ:
            return 0
        try:
            weights_at_prediction = dict(
                getattr(evt, "model_weights_at_prediction", None) or {}
            )
        except TypeError:
            return 0
        if not weights_at_prediction:
            return 0

        updated = 0
        bucket_key = _horizon_key(getattr(evt, "horizon", None))
        raw_regime = getattr(evt, "regime", None)
        regime_key = None
        if raw_regime is not None:
            from oracle.regime_router import _canonical_regime

            regime_key = _canonical_regime(raw_regime)
        try:
            conn_ctx = self.engine.begin()
        except Exception as exc:
            log.error(
                "ModelRegistry.update_from_contract: engine.begin() failed: {e}",
                e=str(exc),
            )
            return 0

        try:
            with conn_ctx as conn:
                for model_id, prior_weight in weights_at_prediction.items():
                    try:
                        prior = float(prior_weight)
                    except (TypeError, ValueError):
                        prior = 1.0
                    _, touched = self._nudge_single_model(
                        conn=conn,
                        model_id=str(model_id),
                        prior_weight=prior,
                        verdict_adj=self._VERDICT_ADJ[verdict],
                        verdict_col=self._VERDICT_COL[verdict],
                        bucket_key=bucket_key,
                        regime_key=regime_key,
                    )
                    if touched:
                        updated += 1
        except Exception as exc:
            log.error(
                "ModelRegistry.update_from_contract: tx failed verdict={v}: {e}",
                v=verdict,
                e=str(exc),
            )
            return 0
        return updated

    def _nudge_single_model(
        self,
        *,
        conn: Any,
        model_id: str,
        prior_weight: float,
        verdict_adj: float,
        verdict_col: str,
        bucket_key: str,
        regime_key: str | None = None,
    ) -> tuple[float, bool]:
        if verdict_col not in {"hits", "misses", "partials"}:
            return prior_weight, False

        try:
            row = conn.execute(
                text(
                    "SELECT weight, hits, partials, misses, predictions_made, "
                    "horizon_buckets, regime_buckets "
                    "FROM oracle_models WHERE name = :name"
                ),
                {"name": model_id},
            ).fetchone()
        except Exception:
            row = None

        if row is None:
            target = 0.5 + verdict_adj * 2.0
            new_weight = prior_weight + self._LR * (target - prior_weight)
            new_weight = max(self._MIN_WEIGHT, min(self._MAX_WEIGHT, new_weight))
            conn.execute(
                text(
                    "UPDATE oracle_models "
                    "SET weight = :w, "
                    "    " + verdict_col + " = " + verdict_col + " + 1, "
                    "    predictions_made = predictions_made + 1, "
                    "    last_updated = NOW() "
                    "WHERE name = :name"
                ),
                {"w": round(new_weight, 6), "name": model_id},
            )
            return new_weight, True

        try:
            db_weight = float(row[0]) if row[0] is not None else prior_weight
            hits = int(row[1] or 0)
            partials = int(row[2] or 0)
            misses = int(row[3] or 0)
            buckets_raw = row[5] if len(row) > 5 else None
            regime_buckets_raw = row[6] if len(row) > 6 else None
        except (TypeError, ValueError, IndexError):
            return prior_weight, False

        if verdict_col == "hits":
            hits += 1
        elif verdict_col == "partials":
            partials += 1
        else:
            misses += 1

        total = hits + partials + misses
        adj_rate = (hits + partials * 0.5) / total if total > 0 else 0.0
        target = 0.5 + adj_rate * 2.0
        new_weight = db_weight + self._LR * (target - db_weight)
        new_weight = max(self._MIN_WEIGHT, min(self._MAX_WEIGHT, new_weight))

        parsed_buckets = _parse_horizon_buckets(buckets_raw)
        target_bucket = dict(parsed_buckets.get(bucket_key, {}))
        bucket_weight = float(target_bucket.get("weight", 1.0) or 1.0)
        bucket_hits = int(target_bucket.get("hits", 0) or 0)
        bucket_partials = int(target_bucket.get("partials", 0) or 0)
        bucket_misses = int(target_bucket.get("misses", 0) or 0)
        bucket_scored = int(target_bucket.get("scored", 0) or 0)

        if verdict_col == "hits":
            bucket_hits += 1
        elif verdict_col == "partials":
            bucket_partials += 1
        else:
            bucket_misses += 1
        bucket_scored += 1
        bucket_total = bucket_hits + bucket_partials + bucket_misses
        bucket_adj = (
            (bucket_hits + bucket_partials * 0.5) / bucket_total
            if bucket_total > 0
            else 0.0
        )
        bucket_target = 0.5 + bucket_adj * 2.0
        bucket_new = bucket_weight + self._LR * (bucket_target - bucket_weight)
        bucket_new = max(self._MIN_WEIGHT, min(self._MAX_WEIGHT, bucket_new))

        target_bucket.update(
            {
                "weight": round(bucket_new, 6),
                "hits": bucket_hits,
                "misses": bucket_misses,
                "partials": bucket_partials,
                "scored": bucket_scored,
            }
        )
        parsed_buckets[bucket_key] = target_bucket
        bucket_weights = [
            float(parsed_buckets[key].get("weight", 1.0) or 1.0)
            for key in HORIZON_BUCKETS
        ]

        regime_target_bucket = None
        if regime_key is not None:
            from oracle.regime_router import parse_regime_buckets

            parsed_regimes = parse_regime_buckets(regime_buckets_raw)
            regime_target_bucket = dict(parsed_regimes.get(regime_key, {}))
            regime_weight = float(regime_target_bucket.get("weight", 1.0) or 1.0)
            regime_hits = int(regime_target_bucket.get("hits", 0) or 0)
            regime_partials = int(regime_target_bucket.get("partials", 0) or 0)
            regime_misses = int(regime_target_bucket.get("misses", 0) or 0)
            regime_scored = int(regime_target_bucket.get("scored", 0) or 0)

            if verdict_col == "hits":
                regime_hits += 1
            elif verdict_col == "partials":
                regime_partials += 1
            else:
                regime_misses += 1
            regime_scored += 1
            regime_total = regime_hits + regime_partials + regime_misses
            regime_adj = (
                (regime_hits + regime_partials * 0.5) / regime_total
                if regime_total > 0
                else 0.0
            )
            regime_target = 0.5 + regime_adj * 2.0
            regime_new = regime_weight + self._LR * (regime_target - regime_weight)
            regime_new = max(self._MIN_WEIGHT, min(self._MAX_WEIGHT, regime_new))
            regime_target_bucket.update(
                {
                    "weight": round(regime_new, 6),
                    "hits": regime_hits,
                    "misses": regime_misses,
                    "partials": regime_partials,
                    "scored": regime_scored,
                }
            )
            bucket_weights.append(float(regime_target_bucket["weight"]))

        aggregate_weight = sum(bucket_weights) / len(bucket_weights)
        aggregate_weight = max(
            self._MIN_WEIGHT,
            min(self._MAX_WEIGHT, aggregate_weight),
        )

        conn.execute(
            text(
                "UPDATE oracle_models "
                "SET horizon_buckets = jsonb_set("
                "    COALESCE(horizon_buckets, '{}'::jsonb), "
                "    :path, CAST(:bucket AS JSONB), true) "
                "WHERE name = :name"
            ),
            {
                "path": "{" + bucket_key + "}",
                "bucket": json.dumps(target_bucket),
                "name": model_id,
            },
        )
        if regime_key is not None and regime_target_bucket is not None:
            conn.execute(
                text(
                    "UPDATE oracle_models "
                    "SET regime_buckets = jsonb_set("
                    "    COALESCE(regime_buckets, '{}'::jsonb), "
                    "    :path, CAST(:bucket AS JSONB), true) "
                    "WHERE name = :name"
                ),
                {
                    "path": "{" + regime_key + "}",
                    "bucket": json.dumps(regime_target_bucket),
                    "name": model_id,
                },
            )
        conn.execute(
            text(
                "UPDATE oracle_models "
                "SET weight = :w, "
                "    " + verdict_col + " = " + verdict_col + " + 1, "
                "    predictions_made = predictions_made + 1, "
                "    last_updated = NOW() "
                "WHERE name = :name"
            ),
            {"w": round(aggregate_weight, 6), "name": model_id},
        )
        return aggregate_weight, True

    def decay_model_by_name(self, model_name: str, factor: float) -> int:
        """Multiplicatively decay a single oracle model by exact ``name``."""
        if not isinstance(model_name, str):
            return 0
        name = model_name.strip()
        if not name or factor <= 0:
            return 0
        with self.engine.begin() as conn:
            result = conn.execute(
                text(
                    "UPDATE oracle_models "
                    "SET weight = GREATEST(:min_w, weight * :f), "
                    "    last_updated = NOW() "
                    "WHERE name = :name"
                ),
                {
                    "f": float(factor),
                    "min_w": self._MIN_WEIGHT,
                    "name": name,
                },
            )
            return result.rowcount or 0

    def decay_model_by_source(self, source: str, factor: float) -> int:
        if not source or factor <= 0:
            return 0
        with self.engine.begin() as conn:
            result = conn.execute(
                text(
                    "UPDATE oracle_models "
                    "SET weight = GREATEST(:min_w, weight * :f), "
                    "    last_updated = NOW() "
                    "WHERE (signal_families)::text LIKE :needle"
                ),
                {
                    "f": float(factor),
                    "min_w": self._MIN_WEIGHT,
                    "needle": f"%{source}%",
                },
            )
            return result.rowcount or 0


# ── Prediction universe (shared with the close pullers) ────────────────────
#
# The tickers the oracle predicts on when no explicit list is given. Defined
# once here so the price pullers can collect a close for every one of them
# (ingestion/tiingo_pull.py::TiingoPuller.default_tickers). Until 2026-11 no
# routine puller derived its list from this: the biotech names the options
# scanner surfaced only had closes as a side effect of
# small_cap_enrichment.ensure_prices, whose sub-$2B cap gate dropped ~45 of
# them after their first enrichment on 2026-09-10 -- their closes stopped on
# 09-09 while the oracle kept predicting on them (S15).
ORACLE_ACTIVE_TICKERS_SQL = """
    SELECT DISTINCT ticker FROM options_daily_signals
    WHERE signal_date >= CURRENT_DATE - 7
    AND total_oi >= 1000
    ORDER BY ticker
"""

# Pending rows still need their expiry close after the ticker leaves the
# options universe. Served by the partial index idx_oracle_pred_expiry
# (WHERE verdict = 'pending'): ~30 ms on griddb (2026-11-06).
ORACLE_PENDING_TICKERS_SQL = """
    SELECT DISTINCT ticker FROM oracle_predictions
    WHERE verdict = 'pending'
"""


def oracle_close_universe(conn: Any) -> list[str]:
    """Every ticker whose close the oracle needs: active ∪ pending.

    Active = what ``OracleEngine.generate_predictions`` predicts on by default
    (``ORACLE_ACTIVE_TICKERS_SQL``); pending = tickers with a prediction still
    to be scored at expiry, whatever list produced it. Blank tickers are
    dropped; the result is upper-cased, sorted and de-duplicated.
    """
    tickers: set[str] = set()
    for sql in (ORACLE_ACTIVE_TICKERS_SQL, ORACLE_PENDING_TICKERS_SQL):
        for row in conn.execute(text(sql)).fetchall():
            t = str(row[0] or "").strip().upper()
            if t:
                tickers.add(t)
    return sorted(tickers)


# ── Oracle Engine ───────────────────────────────────────────────────────────

class OracleEngine:
    """The self-improving prediction engine."""

    def __init__(self, db_engine: Engine) -> None:
        # Process-level guard: _ensure_tables runs 8+ CREATE TABLE/INDEX.
        # See schema_guard.py.
        from schema_guard import ensure_once
        self.engine = db_engine
        ensure_once("OracleEngine.tables", self._ensure_tables)
        self.models = self._load_models()
        self._last_guard_verdicts: list = []
        log.info("Oracle initialised — {n} models loaded", n=len(self.models))

    def _ensure_tables(self) -> None:
        """Create oracle tables if they don't exist."""
        from oracle import scored_at_index

        with self.engine.begin() as conn:
            predictions_existed = scored_at_index.table_exists(conn)
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS oracle_predictions (
                    id TEXT PRIMARY KEY,
                    created_at TIMESTAMPTZ DEFAULT NOW(),
                    ticker TEXT NOT NULL,
                    prediction_type TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    target_price DOUBLE PRECISION,
                    entry_price DOUBLE PRECISION,
                    expiry DATE NOT NULL,
                    confidence DOUBLE PRECISION,
                    expected_move_pct DOUBLE PRECISION,
                    signal_strength DOUBLE PRECISION,
                    coherence DOUBLE PRECISION,
                    model_name TEXT NOT NULL,
                    model_version TEXT,
                    signals JSONB,
                    anti_signals JSONB,
                    flow_context JSONB,
                    model_weights JSONB,
                    verdict TEXT DEFAULT 'pending',
                    actual_price DOUBLE PRECISION,
                    actual_move_pct DOUBLE PRECISION,
                    pnl_pct DOUBLE PRECISION,
                    scored_at TIMESTAMPTZ,
                    score_notes TEXT,
                    dedup_keep BOOLEAN NOT NULL DEFAULT TRUE,
                    null_write_policy TEXT,
                    recording_policy TEXT
                )
            """))
            # The postmortem readers' index (oracle/scored_at_index.py). A table created just now is
            # empty, so the index is built here in the same transaction, instantly: a database
            # migrated before this first start (migration op_scored_at_idx_20261129 had no table to
            # index) still ends with it. An existing table is never indexed inline (that would block
            # writers on a large table); the migration owns it, and a missing one is only reported.
            if not predictions_existed:
                conn.execute(text(
                    f"CREATE INDEX IF NOT EXISTS {scored_at_index.INDEX_NAME} {scored_at_index.DEFINITION}"
                ))
                # IF NOT EXISTS skips silently when a relation of that name exists elsewhere; the same
                # exact postcondition as the migration's applies (Codex review 6102609101). Nothing
                # unrelated is dropped: the start fails until an operator resolves the name.
                # The rule: a brand-new table refuses to start without the exact index (a fresh
                # database has nothing to lose by stopping); an existing table only warns (below),
                # so a running Oracle is never stopped over this index, which the migration owns.
                created_state = scored_at_index.index_status(conn)
                if created_state != "ready":
                    owner = scored_at_index.index_owner(conn)
                    raise RuntimeError(
                        f"{scored_at_index.INDEX_NAME} is {created_state!r} after creating oracle_predictions: "
                        f"a relation of that name already exists (on {owner or 'an unknown relation'}). "
                        "Rename or drop it by hand, then start again; nothing was dropped."
                    )
            else:
                try:
                    # A savepoint, so a failing catalog read cannot abort the boot transaction.
                    with conn.begin_nested():
                        index_state = scored_at_index.index_status(conn)
                except Exception as exc:  # a report only; it must never stop the Oracle's start
                    index_state = f"unknown ({exc})"
                if index_state != "ready":
                    log.warning(
                        "Oracle: {idx} is {state} on the existing oracle_predictions; postmortem readers "
                        "fall back to slower plans until migration op_scored_at_idx_20261129 runs",
                        idx=scored_at_index.INDEX_NAME, state=index_state,
                    )
            # ADD COLUMN IF NOT EXISTS takes ACCESS EXCLUSIVE on the table even
            # when the column is already there, so it waits behind any open
            # reader of oracle_predictions. 2026-11-06 03:51Z it hit
            # statement_timeout and took the whole cycle down before a single
            # ticker ran. Each ALTER below runs only when its column is missing.
            existing_columns = {
                row[0] for row in conn.execute(text("""
                    SELECT column_name FROM information_schema.columns
                    WHERE table_schema = current_schema()
                      AND table_name = 'oracle_predictions'
                """))
            }
            if "dedup_keep" not in existing_columns:
                conn.execute(text("""
                    ALTER TABLE oracle_predictions
                    ADD COLUMN IF NOT EXISTS dedup_keep BOOLEAN NOT NULL DEFAULT TRUE
                """))
            # Historical-NULL provenance boundary (oracle_pred_nullable_0918):
            # NULL here means "predates the policy, or provenance unknown";
            # oracle.entry_price_policy.NULL_WRITE_POLICY means "this row's
            # entry_price/confidence NULL is the honest-measurement policy's
            # NULL." Both writers stamp it at INSERT, never on UPDATE.
            if "null_write_policy" not in existing_columns:
                conn.execute(text("""
                    ALTER TABLE oracle_predictions
                    ADD COLUMN IF NOT EXISTS null_write_policy TEXT
                """))
            # D-H11 / D-M32: `confidence` and `entry_price` are NULL when
            # nothing measured them. Both writers already bind None
            # (`_store_predictions` for a ticker with no spot, `oracle/publish.py`
            # for an unsupplied confidence). The CREATE above carries the
            # nullable shape for a fresh database; an existing table is
            # relaxed by alembic revision ``oracle_pred_nullable_0918`` at
            # deploy time, NOT here: ALTER COLUMN takes ACCESS EXCLUSIVE on
            # the table every time this bootstrap runs.
            # tests/test_oracle_predictions_schema_parity.py keeps the two in step.
            if "horizon_days" not in existing_columns:
                conn.execute(text("""
                    ALTER TABLE oracle_predictions
                    ADD COLUMN IF NOT EXISTS horizon_days INTEGER
                """))
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS oracle_models (
                    name TEXT PRIMARY KEY,
                    version TEXT,
                    description TEXT,
                    signal_families JSONB,
                    weight DOUBLE PRECISION DEFAULT 1.0,
                    active BOOLEAN DEFAULT TRUE,
                    predictions_made INTEGER DEFAULT 0,
                    hits INTEGER DEFAULT 0,
                    misses INTEGER DEFAULT 0,
                    partials INTEGER DEFAULT 0,
                    cumulative_pnl DOUBLE PRECISION DEFAULT 0.0,
                    sharpe DOUBLE PRECISION DEFAULT 0.0,
                    last_updated TIMESTAMPTZ
                )
            """))
            model_columns = {
                row[0] for row in conn.execute(text("""
                    SELECT column_name FROM information_schema.columns
                    WHERE table_schema = current_schema() AND table_name = 'oracle_models'
                """))
            }
            if "active" not in model_columns:
                # Unknown historical admission remains NULL and cannot publish.
                conn.execute(text("ALTER TABLE oracle_models ADD COLUMN active BOOLEAN"))
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS oracle_iterations (
                    id SERIAL PRIMARY KEY,
                    iteration_at TIMESTAMPTZ DEFAULT NOW(),
                    models_updated INTEGER,
                    predictions_scored INTEGER,
                    best_model TEXT,
                    best_hit_rate DOUBLE PRECISION,
                    worst_model TEXT,
                    worst_hit_rate DOUBLE PRECISION,
                    weight_changes JSONB,
                    notes TEXT
                )
            """))
            conn.execute(text("""
                CREATE INDEX IF NOT EXISTS idx_oracle_pred_expiry
                ON oracle_predictions (expiry) WHERE verdict = 'pending'
            """))
            conn.execute(text("""
                CREATE INDEX IF NOT EXISTS idx_oracle_pred_ticker
                ON oracle_predictions (ticker, created_at DESC)
            """))
            if "recording_policy" not in existing_columns:
                conn.execute(text("""
                    ALTER TABLE oracle_predictions
                    ADD COLUMN IF NOT EXISTS recording_policy TEXT
                """))
            from oracle.dedup_index import ensure_dedup_index_on_connection
            ensure_dedup_index_on_connection(conn)
            conn.execute(text("""
                CREATE INDEX IF NOT EXISTS oracle_predictions_dedup_keep_created
                ON oracle_predictions (created_at DESC)
                WHERE dedup_keep = TRUE
            """))
            # TimesFM forecast storage (used by forecaster_adapter)
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS timeseries_forecasts (
                    ticker TEXT NOT NULL,
                    forecast_date DATE NOT NULL,
                    horizon INTEGER NOT NULL,
                    predictions TEXT NOT NULL,
                    lower_bound TEXT NOT NULL,
                    upper_bound TEXT NOT NULL,
                    forecast_std TEXT NOT NULL,
                    model_version TEXT,
                    created_at TIMESTAMPTZ DEFAULT NOW(),
                    PRIMARY KEY (ticker, forecast_date, horizon)
                )
            """))

    def _load_models(self) -> list[OracleModel]:
        """Load the explicitly active roster; empty/unknown registries abstain.

        Model creation is an explicit ModelFactory operation. Reading an empty
        registry must not create models or undo a prior retirement decision.
        """
        with self.engine.connect() as conn:
            rows = conn.execute(text("""
                SELECT name, version, description, signal_families, weight,
                       predictions_made, hits, misses, partials, cumulative_pnl,
                       sharpe, last_updated
                FROM oracle_models WHERE active IS TRUE ORDER BY name
            """)).fetchall()
        return [OracleModel(
            name=r[0], version=r[1] or "1.0", description=r[2] or "",
            signal_families=r[3] or [], weight=r[4] if r[4] is not None else 1.0,
            predictions_made=r[5] or 0, hits=r[6] or 0,
            misses=r[7] or 0, partials=r[8] or 0,
            cumulative_pnl=r[9] or 0.0, sharpe=r[10] or 0.0,
            last_updated=r[11],
        ) for r in rows]

    # ── Signal Assembly ─────────────────────────────────────────────────

    def _pit_store(self) -> Any:
        """Lazily construct the point-in-time store on this engine's connection."""
        store = getattr(self, "_pit_store_instance", None)
        if store is None:
            from store.pit import PITStore  # local import keeps oracle import-light
            store = PITStore(self.engine)
            self._pit_store_instance = store
        return store

    def _read_options_signal(self, ticker: str) -> OptionsSignalRead:
        """Read this ticker's options-signal row with its lineage. Raises on a DB error.

        The Oracle is the owner's private use (``oracle_reads_schwab()``), so a
        Schwab-captured day counts once the operator has turned it on. A NULL
        lineage reads as Schwab (fail closed).
        """
        # The live decision clock: the instant just before the read. A row
        # committed after it may be visible to the read; its write time then
        # exceeds this clock and decision_time_options_read refuses it.
        read_at = datetime.now(timezone.utc)
        with self.engine.connect() as conn:
            row = conn.execute(visible_sql(_OPTIONS_SIGNAL_SQL, oracle_reads_schwab()),
                               {"t": ticker}).fetchone()
        if row is None:
            return OptionsSignalRead(None, False, read_at=read_at)
        signal_date = _as_market_day(row[9]) if len(row) > 9 else None
        written_at = _as_utc_clock(row[10]) if len(row) > 10 else None
        return OptionsSignalRead(tuple(row[:8]), row[8] is None or bool(row[8]),
                                 signal_date, written_at, read_at)

    def _options_read_for(self, ticker: str, mode: str) -> OptionsSignalRead:
        """The options read of a decision in ``mode``. Only an acting decision reads the table.

        A replay does not query ``options_daily_signals`` at all: the row it
        would get is the row as it stands now. It gets an empty read (no row
        consumed, so nothing private-use consumed either).
        """
        if mode != DECISION_MODE_ACTING:
            return OptionsSignalRead(None, False)
        return self._read_options_signal(ticker)

    @staticmethod
    def decision_time_options_read(
        options_read: OptionsSignalRead | None, mode: str,
    ) -> tuple[OptionsSignalRead | None, dict[str, Any]]:
        """The options row a decision may use, and the receipt of that judgement.

        ``mode`` is the caller's declaration (``DECISION_MODE_ACTING`` or
        ``DECISION_MODE_REPLAY``). Anything that is not exactly the acting
        mode is a replay.

        * **Replay**: the row is never used, whatever the read holds and
          whenever it was written. This store cannot reproduce what it held
          at a past clock.
        * **Acting**: the row is used under the read's own recorded decision
          clock (``read_at``, the instant just before the read), only when the
          read carries its market day, its last-write time and that clock; the
          row describes that clock's New York session; and the row was last
          written at or before it. A read built by a caller, with no provable
          timing, is not used.

        A row that fails is not handed to the models (``values`` becomes
        ``None``) and no other session is substituted. The returned basis says
        which rule decided, with the mode and the clocks, and is stored on
        every prediction of the ticker (``flow_context.options_signal_basis``):
        a later in-place correction of the row changes neither the predictions
        already stored nor their basis. The read keeps its ``schwab_private``
        lineage either way: the private-use tag is judged on the read as made.
        """
        acting = mode == DECISION_MODE_ACTING
        basis: dict[str, Any] = {
            "policy": OPTIONS_SIGNAL_POLICY,
            "mode": DECISION_MODE_ACTING if acting else DECISION_MODE_REPLAY,
            "status": OPTIONS_UNREAD,
            "session_date": None, "signal_date": None, "written_at": None, "read_at": None,
        }
        if not acting:
            # Declared first and decided first: nothing about the read can change it.
            refused = None if options_read is None else replace(options_read, values=None)
            return refused, basis | {"status": OPTIONS_REPLAY_UNAVAILABLE}
        if options_read is None:
            return None, basis
        if options_read.values is None:
            return options_read, basis | {"status": OPTIONS_NO_ROW}

        def refuse(status: str) -> tuple[OptionsSignalRead, dict[str, Any]]:
            return replace(options_read, values=None), basis | {"status": status}

        read_at, written_at = options_read.read_at, options_read.written_at
        if options_read.signal_date is not None:
            basis["signal_date"] = options_read.signal_date.isoformat()
        if not (_is_aware_clock(read_at) and _is_aware_clock(written_at)) or options_read.signal_date is None:
            return refuse(OPTIONS_TIMING_UNVERIFIABLE)
        basis["written_at"] = written_at.astimezone(timezone.utc).isoformat()
        basis["read_at"] = read_at.astimezone(timezone.utc).isoformat()
        basis["session_date"] = read_at.astimezone(_NY_SESSION_TZ).date().isoformat()
        if options_read.signal_date.isoformat() != basis["session_date"]:
            return refuse(OPTIONS_OTHER_SESSION)
        if written_at > read_at:
            return refuse(OPTIONS_WRITTEN_AFTER_CLOCK)
        return options_read, basis | {"status": OPTIONS_USED}

    def _gather_signals(
        self, ticker: str, families: list[str], options_read: OptionsSignalRead | None = None,
    ) -> list[Signal]:
        """Gather all available signals for a ticker across specified families.

        Feature history is read through ``store.pit.PITStore`` so only
        observations *released* on or before today are visible
        (``release_date <= as_of``, ``LATEST_AS_OF`` vintage) and the
        ``assert_no_lookahead`` safety net runs. Until 2026-09-10 this read
        ``resolved_series`` directly with no vintage filter — the lookahead
        CLAUDE.md forbids on inference paths (LEVER-PACKAGE.md §4.1 item 3).
        Options signals still come from ``options_daily_signals``, which is
        same-day data with no revision history. ``_oracle_one_ticker`` passes
        the row it already read (and tagged the prediction from); a caller
        without one gets a fresh read.
        """
        from datetime import timedelta

        signals: list[Signal] = []
        today = date.today()
        window_start = today - timedelta(days=30)

        with self.engine.connect() as conn:
            feat_rows = conn.execute(text("""
                SELECT id, name, family
                FROM feature_registry
                WHERE family = ANY(:fams)
                AND model_eligible = TRUE
            """), {"fams": families}).fetchall()

        # Add options signals if available: the row the caller tagged from.
        if options_read is None:
            options_read = self._read_options_signal(ticker)
        opt_row = options_read.values

        # Feature z-scores over the trailing window, PIT-correct as of today.
        meta = {int(r[0]): (str(r[1]), str(r[2])) for r in feat_rows}
        if meta:
            try:
                matrix = self._pit_store().get_feature_matrix(
                    list(meta),
                    start_date=window_start,
                    end_date=today,
                    as_of_date=today,
                    vintage_policy="LATEST_AS_OF",
                )
            except Exception as exc:  # noqa: BLE001 — degrade to options-only, never lookahead
                log.warning("Oracle signal gather: PIT feature matrix failed — {e}", e=str(exc))
                matrix = None

            if matrix is not None and not matrix.empty:
                from oracle.feature_polarity import resolve_feature_polarity

                unknown_polarity_names: set[str] = set()
                for fid in matrix.columns:
                    fname, family = meta.get(int(fid), (None, None))
                    if fname is None:
                        continue
                    series = matrix[fid].dropna()
                    if len(series) < 5:
                        continue
                    values = [float(v) for v in series.values]
                    latest = values[-1]
                    mean = float(np.mean(values))
                    std = float(np.std(values)) if len(values) > 1 else 1.0
                    z = (latest - mean) / std if std > 0 else 0.0

                    # Explicit equity-direction polarity (+1 bullish, -1 bearish, 0 non-directional).
                    # Unknown features fail closed as non-directional (excluded from votes & coherence).
                    polarity, polarity_source = resolve_feature_polarity(fname, family)
                    if polarity_source == "unknown":
                        unknown_polarity_names.add(fname)
                    signed_z = polarity * z

                    # Determine direction from polarity-adjusted z; preserve raw z on Signal for display.
                    if signed_z > 0.5:
                        direction = "bullish"
                    elif signed_z < -0.5:
                        direction = "bearish"
                    else:
                        direction = "neutral"

                    # Freshness
                    latest_date = series.index[-1]
                    if hasattr(latest_date, "date"):
                        latest_date = latest_date.date()
                    hours_old = (today - latest_date).days * 24

                    signals.append(Signal(
                        name=fname, family=family,
                        value=latest, z_score=round(z, 3),
                        direction=direction, weight=1.0,
                        freshness_hours=hours_old,
                        provenance={
                            "polarity": polarity,
                            "polarity_source": polarity_source,
                            "signed_z": round(signed_z, 3),
                        },
                    ))
                if unknown_polarity_names:
                    _log_unknown_polarity_features(unknown_polarity_names, today)

        if opt_row:
            pcr, iv, skew, mp, spot, oi, term, conc = opt_row
            # No >=63-obs PIT history helper exists on options_daily_signals for
            # pcr or max_pain_gap; keep them as non-directional context (z=0,
            # direction="neutral") so they cannot skew coherence without a real z.
            if pcr is not None:
                signals.append(Signal("pcr", "sentiment", pcr, 0.0, "neutral", 1.0, 0))
            if iv is not None:
                signals.append(Signal("iv_atm", "vol", iv, 0.0, "neutral", 1.0, 0))
            if mp is not None and spot:
                mp_pct = (spot - mp) / spot * 100
                signals.append(Signal("max_pain_gap", "sentiment", mp_pct, 0.0, "neutral", 1.0, 0))

        return signals

    def _gather_signals_from_registry(self, ticker: str, model: Any) -> list[Signal]:
        """Gather signals from the signal_registry for a model's subscriptions.

        Returns signals in the same Signal format as _gather_signals() so
        downstream code (direction scoring, anti-signal, etc.) works unchanged.
        Returns [] if registry is empty or unavailable — caller falls back to legacy.
        """
        try:
            from oracle.model_factory import ModelFactory
            factory = ModelFactory(self.engine)
            raw = factory.get_signals_for_model(
                model.name, datetime.now(timezone.utc), ticker=ticker,
            )
            if not raw:
                return []

            signals = []
            for s in raw:
                direction = s.get("direction", "neutral")
                z = float(s.get("z_score") or s.get("value") or 0)
                conf = float(s.get("confidence", 0.5))
                name = s.get("source_module", "unknown")
                family = name.split(":")[1] if ":" in name else name
                sig_dir = "bullish" if direction == "bullish" else ("bearish" if direction == "bearish" else "neutral")
                signals.append(Signal(name, family, z, z, sig_dir, conf, 0))
            return signals
        except Exception as exc:
            log.debug("_gather_signals_from_registry failed for {m}: {e}", m=model.name, e=str(exc))
            return []

    def _find_anti_signals(
        self,
        signals: list[Signal],
        direction: str,
        ticker: str | None = None,
        *,
        external_anti_signals: list[AntiSignal] | None = None,
    ) -> list[AntiSignal]:
        """Find signals that contradict the predicted direction.

        When ``external_anti_signals`` is supplied (cached once per ticker in
        ``_oracle_one_ticker``), those ticker-level anti-signals are reused
        instead of re-querying supply-shock and regulatory tables per model.
        """
        anti = []
        target_dir = "bullish" if direction in ("CALL", "LONG") else "bearish"
        contra_dir = "bearish" if target_dir == "bullish" else "bullish"

        for sig in signals:
            if sig.direction == contra_dir and abs(sig.z_score) > 1.0:
                severity = min(1.0, abs(sig.z_score) / 3.0)
                anti.append(AntiSignal(
                    name=sig.name,
                    family=sig.family,
                    value=sig.value,
                    z_score=sig.z_score,
                    contradiction=f"{sig.name} ({sig.family}) at z={sig.z_score:.2f} "
                                  f"points {contra_dir} against predicted {target_dir}",
                    severity=severity,
                ))

        if external_anti_signals is not None:
            if direction in ("CALL", "LONG"):
                anti.extend(external_anti_signals)
        elif ticker:
            anti.extend(self._cross_lens_anti_signals(ticker, direction))
            anti.extend(self._regulatory_anti_signals(ticker, direction))

        return sorted(anti, key=lambda a: -a.severity)

    def _cross_lens_anti_signals(
        self,
        ticker: str,
        direction: str,
    ) -> list[AntiSignal]:
        """Surface confirmed upstream supply shocks against bullish calls."""
        if direction not in ("CALL", "LONG"):
            return []

        sql = text(
            """
            SELECT upstream_id, shock_date, shock_magnitude,
                   downstream_move_pct, correlation, confidence, evidence
            FROM supply_shock_attributions
            WHERE downstream_id = ANY(:keys)
              AND confidence IN ('derived', 'confirmed')
              AND shock_date >= CURRENT_DATE - INTERVAL '45 days'
            ORDER BY shock_date DESC
            LIMIT 5
            """
        )
        try:
            with self.engine.connect() as conn:
                rows = conn.execute(
                    sql.bindparams(keys=[ticker.upper(), ticker.lower()])
                ).fetchall()
        except Exception as exc:
            log.debug(
                "oracle._cross_lens_anti_signals({t}): {e}",
                t=ticker,
                e=str(exc),
            )
            return []

        out: list[AntiSignal] = []
        for row in rows:
            upstream, shock_date, shock_mag, _dmove, corr, conf, _evidence = row
            corr_val = float(corr or 0.0)
            severity = min(1.0, abs(corr_val))
            if severity < 0.2:
                continue
            out.append(
                AntiSignal(
                    name="cross_lens_supply_shock",
                    family="supply",
                    value=float(shock_mag or 0.0),
                    z_score=corr_val,
                    contradiction=(
                        f"cross_lens confirmed upstream shock {upstream!r} "
                        f"on {shock_date} (corr={corr_val:+.2f}, "
                        f"confidence={conf!r}) drags {ticker} downstream "
                        f"against predicted {direction}."
                    ),
                    severity=severity,
                )
            )
        return out

    _REG_SEVERITY_MAP = {
        "low": 0.2,
        "medium": 0.4,
        "high": 0.7,
        "critical": 1.0,
    }

    def _regulatory_anti_signals(
        self,
        ticker: str,
        direction: str = "CALL",
    ) -> list[AntiSignal]:
        """Surface recent high/critical regulatory threats against bullish calls."""
        if direction not in ("CALL", "LONG"):
            return []

        sql = text(
            """
            SELECT regulator, action_type, event_date, severity, title, url
            FROM regulatory_events
            WHERE :ticker = ANY(affected_tickers)
              AND severity IN ('high', 'critical')
              AND event_date >= CURRENT_DATE - INTERVAL '30 days'
            ORDER BY event_date DESC
            LIMIT 10
            """
        )
        try:
            with self.engine.connect() as conn:
                rows = conn.execute(sql.bindparams(ticker=ticker.upper())).fetchall()
        except Exception as exc:
            log.debug(
                "oracle._regulatory_anti_signals({t}): {e}",
                t=ticker,
                e=str(exc),
            )
            return []

        out: list[AntiSignal] = []
        for row in rows:
            regulator, action_type, event_date, severity, title, url = row
            mapped = self._REG_SEVERITY_MAP.get(str(severity or "").lower(), 0.5)
            out.append(
                AntiSignal(
                    name="regulatory_threat",
                    family="regulatory",
                    value=mapped,
                    z_score=0.0,
                    contradiction=(
                        f"{str(regulator).upper()} {action_type} "
                        f"({severity}) on {event_date}: {title or url or 'n/a'}"
                    ),
                    severity=mapped,
                )
            )
        return out

    def _get_sector_health_routing(self, sector: str) -> dict[str, float]:
        """Return family multipliers from latest sector health score."""
        if not sector:
            return {}
        try:
            with self.engine.connect() as conn:
                row = conn.execute(
                    text(
                        "SELECT score, snapshot_date "
                        "FROM sector_health_snapshots_current "
                        "WHERE sector_name = :s "
                        "ORDER BY snapshot_date DESC LIMIT 1"
                    ).bindparams(s=sector),
                ).fetchone()
        except Exception as exc:
            log.debug(
                "sector_health routing failed for {s}: {e}",
                s=sector,
                e=str(exc),
            )
            return {}
        if not row or row[0] is None:
            return {}
        try:
            score = float(row[0])
        except (TypeError, ValueError):
            return {}

        norm = max(-1.0, min(1.0, (score - 50.0) / 50.0))
        if abs(norm) < 0.2:
            return {}
        scale = 0.25 * norm
        return {
            "equity": 1.0 + scale,
            "flows": 1.0 + scale,
            "vol": 1.0 - scale,
            "credit": 1.0 - scale,
        }

    def _compute_coherence(self, signals: list[Signal], direction: str) -> float:
        """Measure how aligned directional (non-zero z) signals are with direction."""
        if not signals:
            return 0.0
        target = "bullish" if direction in ("CALL", "LONG") else "bearish"
        directional = [
            s for s in signals
            if s.direction in ("bullish", "bearish")
            and math.isfinite(s.z_score)
            and s.z_score != 0
        ]
        aligned = sum(1 for s in directional if s.direction == target)
        opposed = sum(1 for s in directional if s.direction != target)
        total = aligned + opposed
        return aligned / total if total > 0 else 0.5

    # ── Convergence Integration ────────────────────────────────────────

    def _get_convergence_for_ticker(self, ticker: str) -> list[dict]:
        """Query trust_scorer convergence events for this ticker.

        Returns list of convergence events, each with:
        - signal_type: BUY/SELL
        - source_count: number of independent source types
        - combined_confidence: weighted avg trust score
        - sources: list of {source_type, source_id, trust_score}
        """
        try:
            from intelligence.trust_scorer import detect_convergence
            events = detect_convergence(self.engine, ticker=ticker)
            return events or []
        except Exception as e:
            log.warning("Convergence detection failed for {t}: {e}", t=ticker, e=str(e))
            return []

    # ── Realized Volatility (PIT) ─────────────────────────────────────

    def _get_realized_daily_vol(
        self,
        ticker: str,
        *,
        as_of: datetime,
        window: int = 20,
    ) -> float | None:
        """Trailing ``window``-session realized daily log-return vol from PIT closes.

        Uses the same settled raw-close source (``load_expiry_closes`` +
        split rebasing via ``load_split_book`` / ``price_in_basis``) as the
        scoring loop, bounded strictly by ``as_of``. Fails closed (``None``)
        when fewer than ``window + 1`` settled closes exist or vol is invalid.
        """
        from scripts.score_oracle_trades import load_expiry_closes, load_split_book
        from store.observations import price_in_basis

        as_of_utc = as_of.astimezone(timezone.utc) if as_of.tzinfo is not None else as_of.replace(tzinfo=timezone.utc)
        end_date = as_of_utc.date()
        start_date = end_date - timedelta(days=max(60, window * 3))
        try:
            with self.engine.connect() as conn:
                price_book = load_expiry_closes(
                    conn, [ticker], start_date, end_date, as_of_ts=as_of_utc,
                )
                split_book = load_split_book(conn, [ticker], as_of_ts=as_of_utc)
        except Exception as exc:
            log.warning("Oracle realized vol lookup failed for {t}: {e}", t=ticker, e=str(exc))
            return None

        ticker_closes = price_book.get(ticker) or {}
        if len(ticker_closes) < window + 1:
            return None

        ordered = sorted(ticker_closes.items())[-(window + 1):]
        basis_date = ordered[-1][0]
        splits = split_book.get(ticker) or []
        prices: list[float] = []
        for obs_date, obs in ordered:
            px = price_in_basis(
                obs.value,
                obs_date,
                basis_date=basis_date,
                splits=splits,
                source=obs.source,
                pull_timestamp=obs.pull_timestamp,
            )
            if not math.isfinite(px) or px <= 0.0:
                return None
            prices.append(float(px))

        log_returns = np.diff(np.log(np.asarray(prices, dtype=float)))
        if len(log_returns) < window:
            return None
        sigma = float(np.std(log_returns, ddof=1))
        if not math.isfinite(sigma) or sigma <= 0.0:
            return None
        return sigma

    # ── Decision Journal Feedback ──────────────────────────────────────

    def _get_journal_feedback(self, ticker: str) -> dict[str, float]:
        """
        Read recent decision journal outcomes to adjust confidence.

        If recent predictions on this ticker/direction have been mostly wrong,
        reduce confidence. If mostly right, boost slightly.
        """
        try:
            with self.engine.connect() as conn:
                rows = conn.execute(
                    non_provisional_journal_select(
                        "grid_recommendation", "verdict",
                    )
                    .where(
                        DECISION_JOURNAL.c.decision_timestamp >= text("NOW() - INTERVAL '30 days'"),
                        DECISION_JOURNAL.c.verdict.is_not(None),
                    )
                    .order_by(DECISION_JOURNAL.c.decision_timestamp.desc())
                    .limit(50)
                ).fetchall()
            if not rows or len(rows) < 5:
                return {}
            hits = sum(1 for r in rows if r[1] == "HELPED")
            misses = sum(1 for r in rows if r[1] == "HARMED")
            total = hits + misses
            if total < 5:
                return {}
            hit_rate = hits / total
            # Bias: >60% hit rate → slight boost, <40% → penalize
            if hit_rate > 0.6:
                return {"confidence_multiplier": 1.0 + (hit_rate - 0.6) * 0.5}
            elif hit_rate < 0.4:
                return {"confidence_multiplier": 1.0 - (0.4 - hit_rate) * 0.5}
            return {}
        except Exception as e:
            log.warning("Journal feedback failed for {t}: {e}", t=ticker, e=str(e))
            return {}

    # ── Capital Flow Context ────────────────────────────────────────────

    def _get_flow_context(self, ticker: str) -> dict:
        """Get capital flow context for a ticker."""
        context = {}
        try:
            with self.engine.connect() as conn:
                # Get latest capital flow snapshot
                row = conn.execute(text("""
                    SELECT relative_strength, narrative FROM capital_flow_snapshots
                    ORDER BY snapshot_date DESC LIMIT 1
                """)).fetchone()
                if row and row[0]:
                    rs_data = row[0] if isinstance(row[0], dict) else json.loads(row[0])
                    # Find sector for this ticker from relative_strength
                    for sector, info in rs_data.items():
                        info.get("signal", "NEUTRAL") if isinstance(info, dict) else "NEUTRAL"
                        context.setdefault("sectors_scanned", []).append(sector)
                        # Match ticker to sector via options_daily_signals
                    if row[1]:
                        context["flow_narrative"] = str(row[1])[:200]

                # Get regime
                row = conn.execute(
                    non_provisional_journal_select(
                        "inferred_state", "state_confidence", "transition_probability",
                    )
                    .order_by(DECISION_JOURNAL.c.decision_timestamp.desc())
                    .limit(1)
                ).fetchone()
                if row:
                    context["regime"] = row[0]
                    context["regime_confidence"] = row[1]
                    context["transition_prob"] = row[2]
        except Exception as e:
            log.warning("Flow context failed: {e}", e=str(e))

        return context

    # ── TimesFM Forecast Integration ──────────────────────────────────────

    def _get_timesfm_forecast(self, ticker: str) -> dict | None:
        """Fetch the latest TimesFM forecast for a ticker from the database.

        Returns a dict with predictions, lower_bound, upper_bound,
        forecast_std, horizon, model_version — or None if unavailable.
        """
        try:
            with self.engine.connect() as conn:
                row = conn.execute(text("""
                    SELECT predictions, lower_bound, upper_bound,
                           forecast_std, horizon, model_version, forecast_date
                    FROM timeseries_forecasts
                    WHERE ticker = :t
                      AND forecast_date >= CURRENT_DATE - 3
                    ORDER BY forecast_date DESC
                    LIMIT 1
                """), {"t": ticker}).fetchone()

            if not row:
                return None

            import ast

            def _parse_list(val: str) -> list[float]:
                parsed = ast.literal_eval(val)
                return [float(x) for x in parsed]

            return {
                "predictions": _parse_list(row[0]),
                "lower_bound": _parse_list(row[1]),
                "upper_bound": _parse_list(row[2]),
                "forecast_std": _parse_list(row[3]),
                "horizon": int(row[4]),
                "model_version": row[5] or "unknown",
                "forecast_date": row[6],
            }
        except Exception as exc:
            log.debug(
                "TimesFM forecast lookup failed for {t}: {e}",
                t=ticker, e=str(exc),
            )
            return None

    # ── Prediction Generation ───────────────────────────────────────────

    def _expiry_for_horizon(self, now: datetime, horizon_days: int | None) -> date:
        """Expiry date for a prediction.

        ``horizon_days`` set → ``now + horizon_days`` (calendar days), which is
        how the weekly long-horizon sweep writes 90 d and 180 d predictions.
        ``None`` → the legacy behaviour, the next monthly options expiry.
        """
        if horizon_days is not None and int(horizon_days) > 0:
            return now.date() + timedelta(days=int(horizon_days))
        return self._next_monthly_expiry()

    @staticmethod
    def _horizon_days_for(now: datetime, expiry: date, horizon_days: int | None) -> int:
        """The horizon to record: the explicit request, else expiry minus today."""
        if horizon_days is not None and int(horizon_days) > 0:
            return int(horizon_days)
        return max(1, (expiry - now.date()).days)

    def _oracle_one_ticker(
        self,
        idx: int,
        ticker: str,
        total_tickers: int,
        now: datetime,
        signal_cache: dict,
        horizon_days: int | None = None,
        *,
        decision_mode: str = DECISION_MODE_REPLAY,
        exit_counts: dict[str, int] | None = None,
    ) -> list["OraclePrediction"]:
        """Run the per-ticker prediction pipeline once.

        ``exit_counts`` (optional, one dict per ticker) receives how each model
        left this ticker: ``NO_VOTE_*`` reasons for the exits that produce no
        candidate, ``candidate`` for the ones that did. Reporting only; it
        changes nothing the models read or decide.

        ``decision_mode`` declares whether this is a decision being made now
        (``DECISION_MODE_ACTING``) or anything else. It decides whether the
        mutable options-signal row may be read at all. The default is a
        replay: a caller that does not say it is acting does not get the row.
        ``generate_predictions`` declares acting.

        Returns the list of predictions for this ticker. Extracted
        from generate_predictions in 2026-05-08 to enable parallel
        ticker fanout (was 25min/cycle sequential).
        """
        ticker_predictions: list["OraclePrediction"] = []
        ticker_started = datetime.now(timezone.utc)

        def _exit(reason: str) -> None:
            if exit_counts is not None:
                exit_counts[reason] = exit_counts.get(reason, 0) + 1

        log.info("Oracle generating {idx}/{total}: {ticker}", idx=idx, total=total_tickers, ticker=ticker)
        flow_ctx = self._get_flow_context(ticker)
        log.info("Oracle {ticker}: flow context ready", ticker=ticker)

        # Freeze the exact observed reference receipt; undated daily spots
        # and previous closes cannot silently become today's entry.
        reference = self._get_entry_price_reference(ticker)
        spot = reference.get("price") if reference.get("status") == "measured" else None
        flow_ctx = {**(flow_ctx or {}), "entry_price_basis": reference}
        # The options-signal row is read once here; the tag below and every
        # model's signal gathering use this same read.
        options_read: OptionsSignalRead | None
        try:
            options_read = self._options_read_for(ticker, decision_mode)
        except Exception as exc:  # noqa: BLE001 - tagged below; gathering reads again
            log.warning("Oracle {t}: options-signal read failed: {e}", t=ticker, e=str(exc))
            options_read = None
        # Every prediction below (abstentions too: their receipt holds the
        # price) inherits this tag, which keeps it out of non-admin readers.
        if self._schwab_private_inputs(ticker, reference, options_read):
            flow_ctx[ORACLE_PRIVATE_USE_KEY] = ORACLE_PRIVATE_USE_SCHWAB
        # After the tag (judged on the read as made): the models get the row
        # only under OPTIONS_SIGNAL_POLICY, and the receipt goes on every row.
        options_read, options_basis = self.decision_time_options_read(options_read, decision_mode)
        flow_ctx["options_signal_basis"] = options_basis
        if options_read is None:
            # The read failed. Hand the models an empty read, never None:
            # given None, signal gathering would make its own read of the
            # table, outside this policy.
            options_read = OptionsSignalRead(None, True)
        if options_basis["status"] not in (OPTIONS_USED, OPTIONS_NO_ROW, OPTIONS_UNREAD):
            log.warning(
                "Oracle {t}: options-signal row not used ({s}; row dated {d}, written {w})",
                t=ticker, s=options_basis["status"], d=options_basis["signal_date"],
                w=options_basis["written_at"],
            )
        if not spot:
            log.warning(
                "Oracle: no spot price for {t} - storing no_data placeholder per model",
                t=ticker,
            )
            for model in self.models:
                pred_id = hashlib.md5(
                    f"{ticker}:{model.name}:no_data:{now.isoformat()}".encode()
                ).hexdigest()[:16]
                placeholder_expiry = self._expiry_for_horizon(now, horizon_days)
                placeholder = OraclePrediction(
                    id=pred_id,
                    timestamp=now,
                    ticker=ticker,
                    prediction_type=PredictionType.DIRECTION,
                    direction="NONE",
                    target_price=None,
                    current_price=None,
                    expiry=placeholder_expiry,
                    confidence=0.0,
                    expected_move_pct=0.0,
                    model_name=model.name,
                    model_version=model.version,
                    verdict=Verdict.NO_DATA,
                    score_notes=reference.get("reason") or "No qualified entry reference at decision time",
                    flow_context={**flow_ctx, ABSTENTION_KIND_KEY: ABSTENTION_NO_QUALIFIED_QUOTE},
                    horizon_days=self._horizon_days_for(now, placeholder_expiry, horizon_days),
                )
                ticker_predictions.append(placeholder)
            return ticker_predictions
        log.info("Oracle {ticker}: spot={spot:.4f}", ticker=ticker, spot=spot)

        # Decision journal feedback: learn from recent hits/misses
        journal_bias = self._get_journal_feedback(ticker)
        log.info("Oracle {ticker}: journal feedback={feedback}", ticker=ticker, feedback=journal_bias)

        # Per-ticker lookups the model loop below reads once per model (~400
        # times a ticker): fetch each once. 2026-11-06 profile of one ticker:
        # detect_convergence ran 239 times at ~70 ms (16.6 s) and the actor
        # bridge 400 times (3.4 s), every call returning the same rows.
        per_ticker: dict[str, Any] = {}

        for model in self.models:
            try:
                # ── TimesFM model: use forecaster_adapter ──────────
                if model.name == "timeseries_enhanced":
                    try:
                        from oracle.forecaster_adapter import (
                            forecast_to_anti_signals,
                            forecast_to_prediction,
                            forecast_to_signals,
                        )

                        fc = self._get_timesfm_forecast(ticker)
                        if not fc:
                            _exit(NO_VOTE_TIMESFM_NO_FORECAST)
                            continue  # No forecast available for this ticker
                        if horizon_days is not None and int(fc["horizon"]) != int(horizon_days):
                            # A seven-day forecast is not a next-session
                            # forecast. Never relabel its endpoint/target to
                            # make it fit the requested measurement cohort.
                            log.info("TimesFM {t}: cached horizon {h} does not match requested {r}",
                                     t=ticker, h=fc["horizon"], r=horizon_days)
                            _exit(NO_VOTE_TIMESFM_HORIZON)
                            continue

                        # Build a lightweight forecast result object
                        class _ForecastResult:
                            pass

                        fr = _ForecastResult()
                        fr.predictions = fc["predictions"]
                        fr.lower_bound = fc["lower_bound"]
                        fr.upper_bound = fc["upper_bound"]
                        fr.forecast_std = fc["forecast_std"]
                        fr.horizon = fc["horizon"]
                        fr.model_version = fc["model_version"]
                        fr.forecast_date = fc["forecast_date"]

                        tsf_signals = forecast_to_signals(fr, current_price=spot)
                        tsf_anti = forecast_to_anti_signals(fr, [])

                        pred = forecast_to_prediction(
                            fr, ticker, spot,
                            signals=tsf_signals,
                            anti_signals=tsf_anti,
                        )
                        if pred is not None:
                            # Apply journal feedback to confidence
                            journal_mult = journal_bias.get(
                                "confidence_multiplier", 1.0,
                            )
                            # Per-model reliability calibration — see
                            # intelligence.confidence_calibration for why the
                            # old blanket min(0.95, ...) was demoted in favour
                            # of an empirical lookup against
                            # confidence_reliability_curves.
                            adjusted = pred.confidence * journal_mult
                            try:
                                from intelligence.confidence_calibration import (
                                    calibrate_confidence,
                                )
                                adjusted = calibrate_confidence(
                                    adjusted,
                                    getattr(pred, "model_name", "") or "",
                                    self.engine,
                                )
                            except Exception:  # pragma: no cover — defensive
                                adjusted = min(0.95, adjusted)
                            pred = replace(
                                pred,
                                confidence=round(
                                    max(0.0, min(0.95, adjusted)), 4,
                                ),
                                model_weights={
                                    m.name: m.weight for m in self.models
                                },
                                flow_context={**pred.flow_context, **flow_ctx},
                            )
                            ticker_predictions.append(pred)
                            _exit(NO_VOTE_CANDIDATE)
                        else:
                            _exit(NO_VOTE_TIMESFM_NO_CALL)
                    except Exception as exc:
                        log.debug(
                            "TimesFM model skipped for {t}: {e}",
                            t=ticker, e=str(exc),
                        )
                        _exit(NO_VOTE_MODEL_ERROR)
                    continue  # Skip standard signal gathering for this model

                # Try signal registry first (when enabled), fall back to legacy
                signals = self._gather_signals_from_registry(ticker, model) if _USE_SIGNAL_REGISTRY else []
                # Where this model's signals came from, for the exit reasons below.
                origin = (SIGNAL_ORIGIN_REGISTRY if signals
                          else SIGNAL_ORIGIN_FAMILIES if model.signal_families
                          else SIGNAL_ORIGIN_NO_FAMILIES)
                if not signals:
                    family_key = tuple(sorted(str(f) for f in model.signal_families))
                    cache_key = (ticker, family_key)
                    if cache_key not in signal_cache:
                        signal_cache[cache_key] = self._gather_signals(
                            ticker, model.signal_families, options_read=options_read)
                    signals = [replace(sig) for sig in signal_cache[cache_key]]

                # Actor evidence is selected before any credibility boost or vote.
                # Keep all candidate dispositions, even when none qualifies.
                actor_evidence = {"complete": False, "reason": "reader_unavailable"}
                try:
                    from intelligence.actor_signal_bridge import get_actor_evidence_for_ticker
                    if "actor_evidence" not in per_ticker:
                        per_ticker["actor_evidence"] = get_actor_evidence_for_ticker(
                            self.engine, ticker, days=30, as_of=now,
                        )
                    actor_evidence = _inject_actor_evidence(signals, per_ticker["actor_evidence"])
                except Exception as exc:
                    log.debug("Actor signal enrichment skipped for {t}: {e}", t=ticker, e=str(exc))

                if len(signals) < 3:
                    _exit(f"{NO_VOTE_TOO_FEW_SIGNALS}/{origin}")
                    continue  # Not enough data for this model

                # ── Per-signal weight overrides ──────────────────────
                # Multipliers from intelligence.signal_weight_overrides
                # derived from the trade_postmortems corpus. This is
                # where the DEFERRED set (alpha_research:vix_exposure,
                # alpha_research:credit_cycle, news_intel, ...) actually
                # bites — these signals live in signals.items[] (here)
                # and don't reach signal_provenance's evidence loop.
                # Per 2026-05-13 advisory:
                #   alpha_research:vix_exposure  ×1.40 (1826r/0w)
                #   alpha_research:credit_cycle  ×0.20 (0r/1826w, suspected sign-inverted)
                #   news_intel                    ×0.60 (102r/204w)
                # Master switch GRID_SIGNAL_OVERRIDES_ENABLED (default ON).
                try:
                    from intelligence.signal_weight_overrides import (
                        SIGNAL_WEIGHT_OVERRIDES,
                        DEFERRED_SIGNAL_OVERRIDES,
                        SIGNAL_OVERRIDES_ENABLED,
                        SIGNAL_OVERRIDE_MIN,
                        SIGNAL_OVERRIDE_MAX,
                    )
                    if SIGNAL_OVERRIDES_ENABLED:
                        # Merge bare-name + full-name overrides — bare
                        # for asset families (equity/vol/...), full for
                        # the deferred research signals (alpha_research:*,
                        # news_intel).
                        _merged_overrides = {
                            **SIGNAL_WEIGHT_OVERRIDES,
                            **DEFERRED_SIGNAL_OVERRIDES,
                        }
                        for i, sig in enumerate(signals):
                            mult = _merged_overrides.get(sig.name)
                            if mult is None:
                                # Try the bare family name too (signals
                                # sometimes carry just "vol" instead of
                                # "feature:vol").
                                mult = _merged_overrides.get(
                                    getattr(sig, "family", "")
                                )
                            if mult is None:
                                continue
                            mult = max(
                                SIGNAL_OVERRIDE_MIN,
                                min(SIGNAL_OVERRIDE_MAX, float(mult)),
                            )
                            signals[i] = replace(sig, weight=sig.weight * mult)
                except Exception as exc:  # noqa: BLE001
                    log.debug("signal_weight_overrides skipped: {e}", e=str(exc))

                # Compute net direction using abs(z * weight) symmetrically on both sides.
                directional_signals = [
                    s for s in signals
                    if s.direction in ("bullish", "bearish")
                    and math.isfinite(s.z_score)
                    and math.isfinite(s.weight)
                    and s.z_score != 0
                    and s.weight > 0
                ]
                bull_score = sum(
                    abs(s.z_score * s.weight) for s in directional_signals if s.direction == "bullish"
                )
                bear_score = sum(
                    abs(s.z_score * s.weight) for s in directional_signals if s.direction == "bearish"
                )

                if bull_score > bear_score:
                    direction = "CALL"
                elif bear_score > bull_score:
                    direction = "PUT"
                else:
                    # Equal (usually zero) bullish and bearish mass.
                    _exit(f"{NO_VOTE_NO_DIRECTION}/{origin}")
                    continue  # No signal

                # Count-robust signal strength: |sum(w * z_signed)| / sqrt(sum(w^2)).
                # Opposing signals already net out here; no second anti_deduction subtraction.
                weight_l2 = math.sqrt(sum(s.weight * s.weight for s in directional_signals))
                signal_strength = abs(bull_score - bear_score) / weight_l2 if weight_l2 > 0 else 0.0

                # Cache ticker-level external (supply-shock + regulatory) anti-signals
                # once per ticker instead of re-querying inside the per-model loop.
                if direction in ("CALL", "LONG"):
                    if "external_anti_signals" not in per_ticker:
                        per_ticker["external_anti_signals"] = (
                            self._cross_lens_anti_signals(ticker, direction)
                            + self._regulatory_anti_signals(ticker, direction)
                        )
                    external_anti = per_ticker["external_anti_signals"]
                else:
                    external_anti = []
                anti_signals = self._find_anti_signals(
                    signals,
                    direction,
                    ticker=ticker,
                    external_anti_signals=external_anti,
                )

                # ── Anti-signal VETO ─────────────────────────────────
                # Proportional veto: discard if opposing weighted mass exceeds
                # OPPOSING_VETO_FRACTION of total directional mass. Plus retain
                # hard vetoes from cross-lens supply-shock and regulatory checks.
                _veto_min_count = int(os.environ.get("GRID_ANTI_VETO_HIGH_COUNT", "2"))
                _veto_high_sev = float(os.environ.get("GRID_ANTI_VETO_HIGH_SEVERITY", "0.5"))
                _veto_sum_threshold = float(os.environ.get("GRID_ANTI_VETO_SUM", "1.2"))
                _veto_enabled = os.environ.get("GRID_ANTI_VETO_ENABLED", "true").strip().lower() in ("1", "true", "yes", "on")
                if _veto_enabled:
                    total_directional_mass = bull_score + bear_score
                    opposing_mass = bear_score if direction == "CALL" else bull_score
                    opposing_fraction = (
                        opposing_mass / total_directional_mass if total_directional_mass > 0 else 0.0
                    )
                    if opposing_fraction > OPPOSING_VETO_FRACTION:
                        log.info(
                            "oracle: VETO {dir} on {tk} — opposing weighted mass "
                            "fraction {frac:.2f} exceeds {lim:.2f}",
                            dir=direction, tk=ticker,
                            frac=opposing_fraction, lim=OPPOSING_VETO_FRACTION,
                        )
                        _exit(NO_VOTE_VETO_OPPOSING)
                        continue  # skip this prediction entirely

                    hard_anti = [a for a in anti_signals if a.name in _HARD_VETO_ANTI_SIGNALS]
                    if hard_anti:
                        high_sev_count = sum(
                            1 for a in hard_anti if a.severity > _veto_high_sev
                        )
                        total_severity = sum(a.severity for a in hard_anti)
                        if (
                            high_sev_count >= _veto_min_count
                            or total_severity >= _veto_sum_threshold
                        ):
                            log.info(
                                "oracle: VETO {dir} on {tk} — "
                                "{hc} high-severity supply/regulatory anti-signals (>{thr}), "
                                "total severity {ts:.2f}",
                                dir=direction, tk=ticker,
                                hc=high_sev_count, thr=_veto_high_sev,
                                ts=total_severity,
                            )
                            _exit(NO_VOTE_VETO_HARD_ANTI)
                            continue  # skip this prediction entirely
                coherence = self._compute_coherence(signals, direction)

                # ── Convergence amplification ──────────────────────
                # If trust_scorer detects 3+ independent sources
                # agreeing on this ticker+direction, boost confidence
                convergence_boost = 1.0
                try:
                    if "convergence" not in per_ticker:
                        per_ticker["convergence"] = self._get_convergence_for_ticker(ticker)
                    convergence_events = per_ticker["convergence"]
                    pred_dir = "BUY" if direction in ("CALL", "LONG") else "SELL"
                    for evt in convergence_events:
                        if evt.get("signal_type") == pred_dir:
                            # Boost: 10% per source above minimum 3
                            src_count = evt.get("source_count", 0)
                            combined_conf = evt.get("combined_confidence", 0.5)
                            convergence_boost = 1.0 + 0.1 * (src_count - 2) * combined_conf
                            # Inject convergence sources as additional signals
                            for src in evt.get("sources", []):
                                signals.append(Signal(
                                    name=f"convergence:{src['source_type']}",
                                    family="convergence",
                                    value=src.get("trust_score", 0.5),
                                    z_score=1.5 if pred_dir == "BUY" else -1.5,
                                    direction="bullish" if pred_dir == "BUY" else "bearish",
                                    weight=src.get("trust_score", 0.5),
                                    freshness_hours=0,
                                ))
                            break  # Use first matching convergence event
                except Exception as e:
                    log.debug("Convergence signal skipped for {t}: {e}", t=ticker, e=str(e))

                # Count-robust base score before coherence/weight/boost multipliers,
                # clamped to [0.5, 0.95] before empirical reliability calibration.
                base_score = 0.5 + 0.45 * math.tanh(signal_strength / 3.0)
                journal_mult = journal_bias.get("confidence_multiplier", 1.0)
                raw_confidence = (
                    base_score * coherence * model.weight * convergence_boost * journal_mult
                )
                raw_capped = max(0.5, min(0.95, raw_confidence))

                # Per-model reliability curve (intelligence.confidence_calibration):
                # falls back to raw_capped when the model has no curve data (cold start).
                try:
                    from intelligence.confidence_calibration import calibrate_confidence
                    confidence = calibrate_confidence(raw_capped, model.name, self.engine)
                    confidence = max(0.05, min(0.95, confidence))
                except Exception:  # pragma: no cover — defensive fallback
                    confidence = min(0.95, raw_capped)

                # Expiry: explicit horizon when requested (long-horizon sweep),
                # else the next monthly options expiry (3rd Friday).
                expiry = self._expiry_for_horizon(now, horizon_days)
                effective_horizon = self._horizon_days_for(now, expiry, horizon_days)

                # Volatility- and horizon-scaled expected move from 20-session PIT vol.
                # Fail closed with reason "no_vol" rather than guessing a default vol.
                if "daily_vol" not in per_ticker:
                    per_ticker["daily_vol"] = self._get_realized_daily_vol(ticker, as_of=now)
                sigma_daily = per_ticker["daily_vol"]
                if sigma_daily is None or not math.isfinite(sigma_daily) or sigma_daily <= 0.0:
                    if not per_ticker.get("no_vol_warned"):
                        per_ticker["no_vol_warned"] = True
                        log.warning(
                            "oracle: reject predictions on {tk} — reason=no_vol",
                            tk=ticker,
                        )
                    _exit(NO_VOTE_NO_VOL)
                    continue

                strength_norm = min(1.0, signal_strength / 3.0)
                vol_scale = max(0.25, min(1.0, strength_norm))
                trading_horizon = effective_horizon * TRADING_DAYS_PER_CALENDAR_DAY
                expected_move = min(
                    30.0,
                    vol_scale * sigma_daily * math.sqrt(trading_horizon) * 100.0,
                )

                # Target price
                if direction == "CALL":
                    target = spot * (1 + expected_move / 100)
                else:
                    target = spot * (1 - expected_move / 100)

                # Create prediction
                pred_id = hashlib.md5(
                    f"{ticker}:{model.name}:{direction}:{now.isoformat()}".encode()
                ).hexdigest()[:16]

                pred = OraclePrediction(
                    id=pred_id,
                    timestamp=now,
                    ticker=ticker,
                    prediction_type=PredictionType.DIRECTION,
                    direction=direction,
                    target_price=round(target, 2),
                    current_price=spot,
                    expiry=expiry,
                    confidence=round(confidence, 4),
                    expected_move_pct=round(expected_move, 2),
                    # Preserve all inputs used by the decision. The UI may
                    # summarize them, but the immutable record must not.
                    signals=signals,
                    anti_signals=anti_signals,
                    signal_strength=round(signal_strength, 3),
                    coherence=round(coherence, 3),
                    model_name=model.name,
                    model_version=model.version,
                    model_weights={m.name: m.weight for m in self.models},
                    flow_context={**flow_ctx, "actor_evidence": actor_evidence},
                    horizon_days=effective_horizon,
                )

                ticker_predictions.append(pred)
                _exit(NO_VOTE_CANDIDATE)

            except Exception as e:
                log.warning("Model {m} failed for {t}: {e}", m=model.name, t=ticker, e=str(e))
                _exit(NO_VOTE_MODEL_ERROR)
        elapsed = (datetime.now(timezone.utc) - ticker_started).total_seconds()
        log.info(
            "Oracle ticker complete {idx}/{total}: {ticker} in {seconds:.1f}s; predictions={n}",
            idx=idx,
            total=total_tickers,
            ticker=ticker,
            seconds=elapsed,
            n=len(ticker_predictions),
        )

        return ticker_predictions

    def generate_predictions(
        self, tickers: list[str] | None = None, horizon_days: int | None = None,
        *, should_continue: Any = None,
    ) -> list[OraclePrediction]:
        """Generate and freeze at most two tickers per committed decision batch.

        Every batch finishes its inputs and guard before its UTC decision
        timestamp. Earlier quotes never wait for an entire universe to finish.
        An optional cooperative deadline fences both dispatch and publication;
        a timed-out worker cannot publish after returning from slow inputs.
        """
        import concurrent.futures
        import os as _os

        totals = {key: 0 for key in (
            "upsert_statements", "inserted", "updated", "predictions", "duplicates",
            "rejected", "abstentions", "qualified", "failed_tickers", "completed_batches",
        )}
        self._last_store_counts = dict(totals)
        self._last_guard_verdicts = []
        # Per-ticker outcomes and abstention reasons of this whole call
        # (oracle.forward_health.pass_outcome reads it). ``no_vote_reasons``:
        # per ticker, how each model left it (NO_VOTE_* counts), reporting only.
        forward_detail: dict[str, Any] = {"abstention_reasons": {}, "tickers": {}, "no_vote_reasons": {}}
        self._last_forward_detail = forward_detail

        def check_budget():
            if should_continue is not None and not should_continue():
                self._last_store_counts = dict(totals)
                raise TimeoutError("Oracle generation stopped before further publication")

        check_budget()
        # Empty/unknown admission never resurrects a default roster.
        self.models = self._load_models()
        if not self.models:
            return []
        if tickers is None:
            tickers = self._get_active_tickers()
        tickers = list(tickers)
        batch_size = min(2, max(1, int(_os.getenv("GRID_ORACLE_BATCH_SIZE", "2"))))
        workers = min(batch_size, max(1, int(_os.getenv("GRID_ORACLE_PARALLELISM", "4"))))
        total_tickers = len(tickers)
        all_predictions: list[OraclePrediction] = []
        model_stats = {m.name: {"hits": m.hits, "misses": m.misses, "partials": m.partials}
                       for m in self.models}
        calibration_report = None
        try:
            from oracle.calibration import compute_calibration
            calibration_report = compute_calibration(self.engine)
        except Exception:
            pass

        for offset in range(0, total_tickers, batch_size):
            check_budget()
            batch = tickers[offset:offset + batch_size]
            batch_started = datetime.now(timezone.utc)
            signal_cache: dict[tuple[str, tuple[str, ...]], list[Signal]] = {}
            # One dict per ticker, so worker threads never share one.
            batch_exits: dict[str, dict[str, int]] = {ticker: {} for ticker in batch}

            def run_one(args):
                idx, ticker = args
                try:
                    if should_continue is not None and not should_continue():
                        raise TimeoutError("Oracle ticker dispatch deadline elapsed")
                    # A decision being made now, stamped below with this
                    # process's own clock: the acting mode, declared.
                    return self._oracle_one_ticker(
                        idx, ticker, total_tickers, batch_started, signal_cache,
                        horizon_days=horizon_days, decision_mode=DECISION_MODE_ACTING,
                        exit_counts=batch_exits[ticker],
                    ), False
                except Exception as exc:
                    log.warning("Oracle ticker {t} failed: {e}", t=ticker, e=str(exc))
                    return [], True

            items = list(enumerate(batch, start=offset + 1))
            if workers == 1 or len(items) == 1:
                results = [run_one(item) for item in items]
            else:
                # Submit only this batch; no whole-universe queue can outlive
                # its admission clock or delay an already complete decision.
                with concurrent.futures.ThreadPoolExecutor(max_workers=min(workers, len(items))) as ex:
                    results = list(ex.map(run_one, items))
            candidates = []
            for predictions, failed in results:
                candidates.extend(predictions)
                totals["failed_tickers"] += int(failed)
            candidates.sort(key=lambda p: -(p.confidence or 0.0))
            check_budget()
            before_guard = Counter(p.ticker for p in candidates)
            try:
                from oracle.hallucination_guard import verify_predictions
                candidates, verdicts = verify_predictions(
                    candidates, calibration_report=calibration_report, model_stats=model_stats,
                )
                self._last_guard_verdicts.extend(verdicts)
            except Exception as exc:
                self._last_store_counts = dict(totals)
                raise RuntimeError("Oracle verification guard unavailable; batch not published") from exc
            for name, dropped in (before_guard - Counter(p.ticker for p in candidates)).items():
                batch_exits.setdefault(name, {})[NO_VOTE_GUARD_REJECTED] = dropped
            check_budget()
            # The last input and guard precede this instant. Storage performs
            # the final source-age/session validation against this exact clock.
            decision_at = datetime.now(timezone.utc)
            candidates = [replace(p, timestamp=decision_at) for p in candidates]
            check_budget()
            self._last_store_detail = None
            self._last_store_not_admitted = None
            try:
                if should_continue is None:
                    committed = self._store_predictions(candidates)
                else:
                    committed = self._store_predictions(candidates, should_continue=should_continue)
            except Exception:
                self._last_store_counts = dict(totals)
                raise
            stored_detail = getattr(self, "_last_store_detail", None) or {}
            for reason, count in (stored_detail.get("abstention_reasons") or {}).items():
                forward_detail["abstention_reasons"][reason] = (
                    forward_detail["abstention_reasons"].get(reason, 0) + int(count))
            for name, outcome in (stored_detail.get("tickers") or {}).items():
                merged = forward_detail["tickers"].setdefault(name, {})
                for key, count in outcome.items():
                    merged[key] = merged.get(key, 0) + int(count)
            for name, count in (getattr(self, "_last_store_not_admitted", None) or {}).items():
                batch_exits.setdefault(name, {})[NO_VOTE_NOT_ADMITTED] = int(count)
            for name, exits in batch_exits.items():
                if not exits:
                    continue
                merged = forward_detail["no_vote_reasons"].setdefault(name, {})
                for key, count in exits.items():
                    merged[key] = merged.get(key, 0) + int(count)
            for key in totals:
                if key not in {"failed_tickers", "completed_batches"}:
                    totals[key] += int(self._last_store_counts.get(key, 0))
            totals["completed_batches"] += 1
            self._last_store_counts = dict(totals)
            # Abstentions are durable records, never advertised predictions.
            all_predictions.extend(p for p in committed if p.verdict == Verdict.PENDING)

        all_predictions.sort(key=lambda p: -(p.confidence or 0.0))
        log.info("Oracle generated {n} qualified predictions in {b} bounded batches; {f} tickers failed",
                 n=len(all_predictions), b=totals["completed_batches"], f=totals["failed_tickers"])
        return all_predictions

    # ── Scoring Loop ────────────────────────────────────────────────────

    def score_expired_predictions(self, *, now: datetime | None = None) -> dict[str, Any]:
        """Score all predictions that have reached their expiry date.

        This is the feedback loop. Every scored prediction adjusts model weights.
        """
        from scripts.score_oracle_trades import (
            _as_date,
            _score_note,
            classify_outcome,
            load_expiry_closes,
            load_split_book,
            resolve_expiry_close,
            split_adjusted_close,
        )

        now = now or datetime.now(timezone.utc)
        if now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("scoring clock must be timezone-aware")
        now = now.astimezone(timezone.utc)
        today = now.date()
        scored = 0
        results = {
            "hits": 0,
            "misses": 0,
            "partials": 0,
            "total": 0,
            "pending_price": 0,
            "no_data": 0,
            # Rows closed as 'no_data' because their entry price was NULL
            # AND the row is stamped as written under the honest-NULL policy
            # (null_write_policy == NULL_WRITE_POLICY). Reported, never
            # folded into misses and never left out of the tally altogether.
            "unscorable_entry_price": 0,
            # Legacy pending rows (non-null 0/negative entry_price, written
            # before the column was nullable) that the historical-write
            # hold left untouched this run.
            "held_legacy_entry_price": 0,
            # entry_price IS NULL but null_write_policy does NOT prove it --
            # unmarked provenance. The nullable schema alone does not
            # establish this is an honest-policy NULL (item (a)'s whole
            # point); held rather than closed, same as a legacy row. Should
            # be structurally impossible on today's writers (both stamp
            # every INSERT) -- a nonzero count here is itself a finding.
            "held_unmarked_null_entry_price": 0,
        }

        verdict_lessons: list[dict[str, Any]] = []
        with self.engine.begin() as conn:
            # Get pending predictions past expiry
            rows = conn.execute(text("""
                SELECT id, ticker, direction, target_price, entry_price, expiry,
                       confidence, expected_move_pct, model_name, null_write_policy,
                       created_at
                FROM oracle_predictions
                WHERE verdict = 'pending' AND expiry <= :today
                ORDER BY expiry, id
            """), {"today": today}).fetchall()

            # no_data rows are already final - exclude from scoring loop
            rows = [r for r in rows if r[2] != "NONE"]
            # The scheduled engine and manual scorer share the same settled,
            # raw-close policy. Load once per batch, preserving source/vintage
            # for split rebasing; never fall back to an intraday options spot
            # or an adjusted/stale close. Failed reads abort rather than grade
            # on an unknown share basis.
            priceable = [r for r in rows if r[2] in ("CALL", "PUT")
                         and entry_price_score_note(r[4]) is None]
            price_book, split_book = {}, {}
            if priceable:
                tickers = sorted({r[1] for r in priceable})
                start = min(_as_date(r[5]) for r in priceable) - timedelta(days=7)
                end = max(_as_date(r[5]) for r in priceable)
                price_book = load_expiry_closes(conn, tickers, start, end, as_of_ts=now)
                split_book = load_split_book(conn, tickers, as_of_ts=now)
            for r in rows:
                (pred_id, ticker, direction, target, entry, expiry, conf, expected,
                 model, policy, created_at) = r

                # An entry price that cannot be divided by is settled here,
                # BEFORE the division below. NULL is not a zero entry and a
                # zero entry is not a 0% move: `(actual - entry) / entry`
                # raises TypeError on the first and ZeroDivisionError on the
                # second. The price is never repaired or invented.
                #
                # Historical-write hold: a non-null invalid entry_price (0 or
                # negative) can only be a legacy row written before
                # oracle_pred_nullable_0918 made the column nullable -- the
                # new publish path writes NULL, never 0, when nothing was
                # measured. Historical rescoring/repair is on hold, so that
                # row is left exactly as it is: not updated, closed, rescored
                # or re-labelled. Only a NULL entry_price whose
                # null_write_policy PROVES it was written under the honest
                # policy (item (a)'s provenance boundary -- a bare NULL
                # entry_price is not enough on its own) is closed to
                # 'no_data' here, carrying the reason it could not be scored
                # so it stops sitting 'pending' forever and the reason
                # survives in score_notes. Same contract and same strings as
                # scripts/score_oracle_trades.py.
                entry_note = entry_price_score_note(entry)
                if entry_note is not None:
                    if entry is None and policy == NULL_WRITE_POLICY:
                        closed = conn.execute(text("""
                            UPDATE oracle_predictions
                            SET verdict = 'no_data',
                                score_notes = :notes,
                                scored_at = NOW()
                            WHERE id = :id AND verdict = 'pending'
                            RETURNING id
                        """), {"notes": entry_note, "id": pred_id}).fetchone()
                        if closed is not None:
                            results["unscorable_entry_price"] += 1
                            results["no_data"] += 1
                    elif entry is None:
                        log.warning(
                            "score_expired_predictions: pending row {id} has "
                            "entry_price IS NULL but null_write_policy={p!r} "
                            "does not prove the honest-NULL policy -- held, "
                            "not closed (should be structurally impossible; "
                            "investigate the writer that produced this row)",
                            id=pred_id, p=policy,
                        )
                        results["held_unmarked_null_entry_price"] += 1
                    else:
                        log.debug(
                            "score_expired_predictions: legacy pending row "
                            "{id} held (entry_price={e!r}, historical-write "
                            "hold — never updated/closed/rescored)",
                            id=pred_id, e=entry,
                        )
                        results["held_legacy_entry_price"] += 1
                    continue

                if direction not in ("CALL", "PUT"):
                    continue
                res = resolve_expiry_close(
                    price_book, ticker, expiry, created_at=created_at, now=now,
                )
                if res.status == "pending":
                    results["pending_price"] += 1
                    continue
                if res.status != "priced":
                    closed = conn.execute(text("""
                        UPDATE oracle_predictions
                        SET verdict = 'no_data', score_notes = :notes, scored_at = NOW()
                        WHERE id = :id AND verdict = 'pending'
                        RETURNING id
                    """), {"notes": res.note, "id": pred_id}).fetchone()
                    if closed is not None:
                        results["no_data"] += 1
                    continue

                actual, factor = split_adjusted_close(
                    split_book, ticker, res.price, res.session_date,
                    created_at=created_at, source=res.source,
                    pull_timestamp=res.pull_timestamp,
                )
                verdict, actual_move, pnl = classify_outcome(direction, entry, actual, expected)

                # Only the scorer that wins the pending transition may count
                # this verdict or emit a lesson. A concurrent scorer can have
                # selected the same row before this transaction commits.
                updated = conn.execute(text("""
                    UPDATE oracle_predictions
                    SET verdict = :v, actual_price = :ap, actual_move_pct = :am,
                        pnl_pct = :pnl, scored_at = NOW(),
                        score_notes = :notes
                    WHERE id = :id AND verdict = 'pending'
                    RETURNING id
                """), {
                    "v": verdict, "ap": actual, "am": round(actual_move, 2),
                    "pnl": round(pnl, 2), "id": pred_id,
                    "notes": _score_note(entry, res, actual_move, factor),
                }).fetchone()
                if updated is None:
                    continue
                results[{"hit": "hits", "partial": "partials", "miss": "misses"}[verdict]] += 1
                verdict_lessons.append({
                    "prediction_id": pred_id, "ticker": ticker, "direction": direction,
                    "verdict": verdict, "model": model, "created_at": created_at,
                    "expiry": expiry, "actual_move": actual_move, "pnl": pnl,
                })

                # Update model stats
                # verdict is from internal logic (hit/partial/miss) — map to safe column names
                _verdict_col_map = {
                    "hit": "hits",
                    "partial": "partials",
                    "miss": "misses",
                }
                verdict_col = _verdict_col_map.get(verdict)
                if verdict_col is None:
                    log.warning("Unknown verdict {v}, skipping model stats update", v=verdict)
                else:
                    conn.execute(text(
                        f"UPDATE oracle_models "
                        f"SET {verdict_col} = {verdict_col} + 1, "
                        "    predictions_made = predictions_made + 1, "
                        "    cumulative_pnl = cumulative_pnl + :pnl, "
                        "    last_updated = NOW() "
                        "WHERE name = :model"
                    ), {"pnl": pnl, "model": model})

                scored += 1

        results["total"] = scored
        log.info("Scored {n} predictions: {h}H/{p}P/{m}M",
                 n=scored, h=results["hits"], p=results["partials"], m=results["misses"])
        # After the commit: a lesson for a verdict that rolled back would be a lie.
        results["lessons_written"] = self._write_verdict_lessons(verdict_lessons)

        return results

    def _write_verdict_lessons(self, verdicts: list[dict[str, Any]]) -> int:
        """One ReasoningBank lesson per official verdict, both sides.

        hit or partial (the direction was right) is a ``success``, miss a
        ``failure`` (intelligence/reasoning_bank.py, "The rules"). Defensive:
        a failed write is logged and skipped, never raised.
        """
        if not verdicts:
            return 0
        try:
            from intelligence.reasoning_bank import (
                VERDICT_LESSON_SOURCE,
                ReasoningLesson,
                build_fingerprint_from_decision_data,
                write_reasoning_lesson,
            )
        except Exception as exc:  # noqa: BLE001 — defensive; pragma: no cover
            log.debug("verdict lessons: reasoning_bank import failed: {e}", e=str(exc))
            return 0
        written = 0
        for v in verdicts:
            created, expiry = v["created_at"], v["expiry"]
            start = created.date() if isinstance(created, datetime) else created
            horizon_days = (max(1, (expiry - start).days)
                            if isinstance(expiry, date) and isinstance(start, date) else None)
            outcome = "failure" if v["verdict"] == "miss" else "success"
            lesson = ReasoningLesson(
                title=f"{v['ticker']} {v['direction']} {v['verdict']}",
                description=(f"Oracle {v['model'] or '?'} called {v['direction']} on "
                             f"{v['ticker']}; official verdict {v['verdict']}"),
                content=(f"realized {v['actual_move']:+.2f}%, pnl {v['pnl']:+.2f}%"
                         + (f" over {horizon_days}d" if horizon_days else "")),
                outcome_class=outcome,
                condition_fingerprint=build_fingerprint_from_decision_data(
                    ticker=v["ticker"], direction=v["direction"],
                    data_at_decision=None, horizon_days=horizon_days,
                ),
                source_type=VERDICT_LESSON_SOURCE,
                source_id=str(v["prediction_id"]),
            )
            try:
                if write_reasoning_lesson(self.engine, lesson) is not None:
                    written += 1
            except Exception as exc:  # noqa: BLE001
                log.debug("verdict lesson for {p} failed: {e}", p=v["prediction_id"], e=str(exc))
        return written

    # ── Weight Evolution ────────────────────────────────────────────────

    def evolve_weights(self, *, event_driven: bool = True) -> dict[str, Any]:
        """Adjust model weights based on track record.

        Models that hit more get higher weight. Models that miss decay.
        Minimum weight floor prevents complete abandonment (they might
        work in different regimes).
        """
        if event_driven:
            result = self._reconcile_event_driven_weights()
            self.models = self._load_models()
            return result

        MIN_WEIGHT = 0.1
        MAX_WEIGHT = 3.0
        LEARNING_RATE = 0.1
        MIN_PREDICTIONS = 10  # Need at least 10 scored predictions to adjust

        changes = {}

        with self.engine.begin() as conn:
            rows = conn.execute(text(
                "SELECT name, weight, hits, misses, partials, predictions_made, cumulative_pnl "
                "FROM oracle_models"
            )).fetchall()

            best_model = None
            best_rate = 0
            worst_model = None
            worst_rate = 1.0

            for r in rows:
                name, weight, hits, misses, partials, total, pnl = r
                if total < MIN_PREDICTIONS:
                    continue

                hit_rate = hits / total if total > 0 else 0
                # Partial hits count as 0.5
                adj_rate = (hits + partials * 0.5) / total if total > 0 else 0

                # Bayesian update: move weight toward performance
                target_weight = 0.5 + adj_rate * 2.0  # 50% hit rate → weight 1.5
                new_weight = weight + LEARNING_RATE * (target_weight - weight)
                new_weight = max(MIN_WEIGHT, min(MAX_WEIGHT, new_weight))

                if new_weight != weight:
                    conn.execute(text(
                        "UPDATE oracle_models SET weight = :w, last_updated = NOW() WHERE name = :n"
                    ), {"w": round(new_weight, 4), "n": name})
                    changes[name] = {"old": round(weight, 4), "new": round(new_weight, 4),
                                     "hit_rate": round(hit_rate, 3), "adj_rate": round(adj_rate, 3)}

                if adj_rate > best_rate:
                    best_rate = adj_rate
                    best_model = name
                if adj_rate < worst_rate:
                    worst_rate = adj_rate
                    worst_model = name

            # Log iteration
            conn.execute(text("""
                INSERT INTO oracle_iterations
                (models_updated, predictions_scored, best_model, best_hit_rate,
                 worst_model, worst_hit_rate, weight_changes, notes)
                VALUES (:mu, :ps, :bm, :bhr, :wm, :whr, :wc, :notes)
            """), {
                "mu": len(changes), "ps": sum(r[5] for r in rows),
                "bm": best_model, "bhr": best_rate,
                "wm": worst_model, "whr": worst_rate,
                "wc": json.dumps(changes),
                "notes": f"Weight evolution: {len(changes)} models adjusted",
            })

        # Reload models
        self.models = self._load_models()

        log.info("Weight evolution: {n} models adjusted. Best: {b} ({br:.1%}), Worst: {w} ({wr:.1%})",
                 n=len(changes), b=best_model, br=best_rate, w=worst_model, wr=worst_rate)

        return {
            "changes": changes,
            "best_model": best_model, "best_rate": best_rate,
            "worst_model": worst_model, "worst_rate": worst_rate,
        }

    def _reconcile_event_driven_weights(self) -> dict[str, Any]:
        """Audit event-driven counters without mutating scalar weights."""
        drift: dict[str, Any] = {}
        bucket_drift: dict[str, Any] = {}
        rows = []

        with self.engine.begin() as conn:
            try:
                rows = conn.execute(
                    text(
                        "SELECT name, weight, hits, partials, misses, "
                        "predictions_made, predictions_made, horizon_buckets "
                        "FROM oracle_models"
                    )
                ).fetchall()
            except Exception:
                rows = []

        for row in rows:
            try:
                (
                    name,
                    weight,
                    hits,
                    partials,
                    misses,
                    predictions_made,
                    scored_count,
                    horizon_buckets,
                ) = row[:8]
            except Exception:
                continue

            batch_total = int(hits or 0) + int(partials or 0) + int(misses or 0)
            event_total = int(scored_count or 0)
            if batch_total != event_total:
                drift[str(name)] = {
                    "batch_total": batch_total,
                    "event_total": event_total,
                    "delta": event_total - batch_total,
                }

            parsed = _parse_horizon_buckets(horizon_buckets)
            legacy_weight = float(weight or 1.0)
            for bucket_key, bucket in parsed.items():
                try:
                    bucket_weight = float(bucket.get("weight", 1.0) or 1.0)
                except (TypeError, ValueError):
                    continue
                if legacy_weight == 0:
                    continue
                delta_pct = abs(bucket_weight - legacy_weight) / abs(legacy_weight) * 100
                if delta_pct > 2.0:
                    bucket_drift.setdefault(str(name), {})[bucket_key] = {
                        "legacy_weight": round(legacy_weight, 6),
                        "bucket_weight": round(bucket_weight, 6),
                        "delta_pct": round(delta_pct, 4),
                    }

        return {
            "mode": "event_driven",
            "changes": {},
            "drift": drift,
            "bucket_drift": bucket_drift,
        }

    # ── Full Cycle ──────────────────────────────────────────────────────

    def run_cycle(
        self,
        tickers: list[str] | None = None,
        horizon_days: int | None = None,
    ) -> dict[str, Any]:
        """Run one full oracle cycle: score → evolve → predict → report.

        ``horizon_days`` overrides the default monthly-expiry horizon for the
        predictions generated in this cycle (long-horizon sweeps pass 90+).
        """
        log.info("═══ Oracle Cycle Starting ═══")

        cycle_started_at = datetime.now(timezone.utc)
        self._last_store_counts = {}

        # 1. Score expired predictions
        score_result = self.score_expired_predictions()

        # 2. Evolve weights based on scores
        evolve_result = self.evolve_weights()

        # 2.5 Run model evolver (autonomous mutation/crossover/kill)
        model_evolve_result = {}
        try:
            from oracle.model_evolver import ModelEvolver
            evolver = ModelEvolver(self.engine)
            model_evolve_result = evolver.evolve_cycle()
            log.info("Model evolver: killed={k} spawned={s}",
                     k=len(model_evolve_result.get("killed", [])),
                     s=len(model_evolve_result.get("spawned", [])))
        except Exception as exc:
            log.debug("Model evolver failed: {e}", e=str(exc))

        # 2.6 Run trace-based evolver (targeted mutations from postmortem traces)
        trace_evolve_result = {}
        try:
            from oracle.trace_evolver import TraceEvolver
            trace_evolver = TraceEvolver(self.engine)
            trace_evolve_result = trace_evolver.evolve_cycle()
            log.info("Trace evolver: {a} applied, {p} patterns",
                     a=len(trace_evolve_result.get("mutations_applied", [])),
                     p=len(trace_evolve_result.get("patterns_found", [])))
        except Exception as exc:
            log.debug("Trace evolver failed: {e}", e=str(exc))

        # Both evolvers can retire or add models. Do not keep the startup roster.
        self.models = self._load_models()

        # 3. Generate new predictions
        predictions = self.generate_predictions(tickers, horizon_days=horizon_days)

        # 4. Get model leaderboard
        leaderboard = self._get_leaderboard()

        # Aggregate hallucination guard verdicts if available
        guard_result = {}
        try:
            from oracle.hallucination_guard import guard_summary
            verdicts = getattr(self, "_last_guard_verdicts", [])
            if verdicts:
                guard_result = guard_summary(verdicts)
        except Exception:
            pass

        _counts = getattr(self, "_last_store_counts", {}) or {}
        result = {
            "cycle_started_at": cycle_started_at.isoformat(),
            "cycle_completed_at": datetime.now(timezone.utc).isoformat(),
            "scoring": score_result,
            "evolution": evolve_result,
            "trace_evolution": trace_evolve_result,
            "new_predictions": len(predictions),
            "distinct_positions_written": _counts.get("qualified", _counts.get("inserted")),
            "new_abstentions": _counts.get("abstentions", 0),
            "new_record_rows": _counts.get("inserted"),
            "unchanged_forecasts": _counts.get("duplicates", 0),
            "rejected_models": _counts.get("rejected", 0),
            "positions_updated": _counts.get("updated"),
            "upsert_statements": _counts.get("upsert_statements"),
            "top_predictions": [p.to_dict() for p in predictions[:10]],
            "leaderboard": leaderboard,
            "hallucination_guard": guard_result,
        }

        log.info(
            "═══ Oracle Cycle Complete: {n} model votes → {d} new positions ═══",
            n=len(predictions), d=_counts.get("qualified", _counts.get("inserted", "?")),
        )
        return result

    # ── Helpers ──────────────────────────────────────────────────────────

    def _get_active_tickers(self) -> list[str]:
        """Get tickers with recent options + equity data."""
        with self.engine.connect() as conn:
            rows = conn.execute(text(ORACLE_ACTIVE_TICKERS_SQL)).fetchall()
        return [r[0] for r in rows]

    def _get_entry_price_reference(self, ticker: str) -> dict[str, Any]:
        """Freeze a source-dated observed reference, or a stated abstention."""
        from oracle.entry_price_policy import load_quote_reference

        as_of = datetime.now(timezone.utc)
        try:
            with self.engine.connect() as conn:
                return load_quote_reference(conn, ticker, as_of=as_of,
                                            include_schwab=oracle_reads_schwab())
        except Exception:
            log.warning("Oracle reference unavailable for {t}", t=ticker)
            return {"status": "unavailable", "ticker": ticker, "price": None,
                    "reason": "timestamped reference lookup failed"}

    def _schwab_private_inputs(
        self, ticker: str, reference: Any, options_read: OptionsSignalRead | None,
    ) -> bool:
        """True when this ticker's consumed inputs include a Schwab capture. Fails closed.

        Judged on the inputs the prediction actually used, never on a second
        read of "the latest". Two inputs can carry Schwab data:

        * the frozen entry receipt: Schwab when it names the Schwab provider,
          or when a non-admin reader cannot see its capture batch, whatever the
          receipt's status (an unqualified receipt still holds the price). A
          price with no capture batch is of unknown origin, so it is private;
        * the options-signal row (``options_read``), whose lineage was selected
          in the same statement as its values. No read (it failed) is private.

        If the batch check fails, the prediction is tagged.
        """
        if options_read is None or options_read.schwab_private:
            return True
        if not isinstance(reference, dict):
            return True
        if provider_is_schwab(reference.get("provider")):
            return True
        batch_id = reference.get("capture_batch_id")
        if not batch_id:
            return reference.get("price") is not None
        try:
            with self.engine.connect() as conn:
                public_batch = conn.execute(visible_sql(
                    "SELECT 1 FROM " + VISIBLE_CAPTURE_BATCHES
                    + " b WHERE b.capture_batch_id = :id"
                ), {"id": batch_id}).fetchone()
        except Exception as exc:  # noqa: BLE001 - fail closed: an unproven input is private
            log.warning("Oracle: Schwab-input check failed for {t}, tagging private: {e}",
                        t=ticker, e=str(exc))
            return True
        return public_batch is None

    def _get_spot_price(self, ticker: str) -> float | None:
        """Compatibility price-only view of the qualified reference receipt."""
        receipt = self._get_entry_price_reference(ticker)
        return receipt.get("price") if receipt.get("status") == "measured" else None

    def _load_split_book(self, tickers: list[str]) -> dict[str, list[Any]]:
        """Recorded splits per ticker; ``{}`` (no adjustment) if the read fails.

        Own read-only connection, so a failed read can never abort the
        scoring transaction.
        """
        from store.observations import read_splits

        book: dict[str, list[Any]] = {}
        if not tickers:
            return book
        try:
            with self.engine.connect() as sconn:
                for t in tickers:
                    events = read_splits(sconn, t)
                    if events:
                        book[t] = events
        except Exception as exc:  # noqa: BLE001 - degrade to unadjusted rather than block scoring
            log.warning("score_expired_predictions: split read failed: {e}", e=str(exc))
            return {}
        return book

    @staticmethod
    def _split_adjust_exit(
        split_book: dict[str, list[Any]], ticker: str, price: float,
        expiry: date, created_at: Any,
    ) -> float:
        """Put an as-traded expiry price on the share basis of the creation date.

        Only splits dated after the creation date and on/before ``expiry``
        apply. ``_get_price_at_date`` returns no provenance, so its price is
        treated as as-traded on ``expiry`` (spot / a vintage pulled at the
        session); a lookup that returns source + pull time should pass them
        to ``store.observations.price_in_basis`` instead.
        """
        from store.observations import price_in_basis

        events = split_book.get(ticker)
        if not events or created_at is None or not price or price <= 0:
            return price
        if isinstance(created_at, datetime):
            from zoneinfo import ZoneInfo

            created = (created_at.astimezone(ZoneInfo("America/New_York")).date()
                       if created_at.tzinfo is not None else created_at.date())
        else:
            created = created_at
        if not isinstance(created, date):
            try:
                created = date.fromisoformat(str(created_at)[:10])
            except ValueError:
                return price
        exit_day = expiry.date() if isinstance(expiry, datetime) else expiry
        return price_in_basis(price, exit_day, basis_date=created, splits=events)

    def _get_price_at_date(self, ticker: str, target_date: date) -> float | None:
        """Return the settled raw expiry close, with no stale/adjusted fallback.

        The scoring loop uses the batch resolver directly so it retains the
        source, vintage, creation boundary and split basis. This compatibility
        helper uses the same price-admission policy for price-only callers.
        """
        from scripts.score_oracle_trades import load_expiry_closes, resolve_expiry_close

        now = datetime.now(timezone.utc)
        with self.engine.connect() as conn:
            book = load_expiry_closes(
                conn, [ticker], target_date - timedelta(days=7), target_date,
                as_of_ts=now,
            )
        result = resolve_expiry_close(book, ticker, target_date, created_at=None, now=now)
        return result.price if result.status == "priced" else None

    def _next_monthly_expiry(self) -> date:
        """Get the next monthly options expiry (3rd Friday)."""
        today = date.today()
        # Find 3rd Friday of this month
        first_day = today.replace(day=1)
        # Days until first Friday
        days_to_friday = (4 - first_day.weekday()) % 7
        first_friday = first_day + timedelta(days=days_to_friday)
        third_friday = first_friday + timedelta(weeks=2)

        if third_friday <= today:
            # Move to next month
            if today.month == 12:
                first_day = today.replace(year=today.year + 1, month=1, day=1)
            else:
                first_day = today.replace(month=today.month + 1, day=1)
            days_to_friday = (4 - first_day.weekday()) % 7
            first_friday = first_day + timedelta(days=days_to_friday)
            third_friday = first_friday + timedelta(weeks=2)

        return third_friday

    def _store_predictions(
        self, predictions: list[OraclePrediction], *, should_continue: Any = None,
    ) -> list[OraclePrediction]:
        """Commit only admitted models' first daily forecast; return new rows.

        All forecast inputs/evidence are immutable on retry, including after
        scoring. Context is frozen from generation; storage performs no fresh
        feature lookups after the decision timestamp. A duplicate or rejected
        candidate is never advertised as a newly committed prediction.

        A supplied deadline is checked inside the transaction and immediately
        before commit. Expiry rolls back the whole batch; local database wait
        limits bound individual statements. This cooperative guard cannot
        cancel an already-issued COMMIT/WAL wait.
        """
        from oracle.dedup_index import FORWARD_RECORDING_POLICY, forecast_identity
        from oracle.entry_price_policy import validate_quote_reference
        from oracle.prediction_context import (
            SIGNAL_CONTRIBUTIONS_BASIS, aggregate_signal_weights,
            enrich_signals_payload, extract_signal_contributions,
        )

        self._last_store_counts = {key: 0 for key in (
            "upsert_statements", "inserted", "updated", "duplicates", "rejected",
            "abstentions", "qualified", "predictions",
        )}

        def check_publication_budget():
            if should_continue is not None and not should_continue():
                raise TimeoutError("Oracle publication deadline elapsed; batch rolled back")

        check_publication_budget()
        for prediction in predictions:
            ts = prediction.timestamp
            if not isinstance(ts, datetime) or ts.tzinfo is None or ts.utcoffset() is None:
                raise ValueError("prediction decision timestamp must be timezone-aware")
        accepted: list[OraclePrediction] = []
        duplicates = rejected = abstentions = 0
        # What each ticker ended this call with, and why candidates abstained.
        # Beside ``_last_store_counts`` (whose shape callers sum), so a pass
        # that abstained everywhere can be told from one that only repeated
        # this morning's forecasts.
        detail: dict[str, Any] = {"abstention_reasons": {}, "tickers": {}}
        self._last_store_detail = detail
        # Candidates per ticker whose model was not admitted (reporting only).
        not_admitted: dict[str, int] = {}
        self._last_store_not_admitted = not_admitted
        with self.engine.begin() as conn:
            check_publication_budget()
            if should_continue is not None:
                conn.execute(text("SET LOCAL lock_timeout = '3s'"))
                conn.execute(text("SET LOCAL statement_timeout = '10s'"))
            from oracle.model_factory import ModelFactory
            admitted = ModelFactory.active_model_names(
                conn, [p.model_name for p in predictions], lock=True,
            )
            check_publication_budget()
            for p in predictions:
                if p.model_name not in admitted:
                    rejected += 1
                    not_admitted[p.ticker] = not_admitted.get(p.ticker, 0) + 1
                    continue
                receipt = p.flow_context.get("entry_price_basis")
                receipt_error = validate_quote_reference(receipt, as_of=p.timestamp, ticker=p.ticker)
                if receipt_error is None and p.current_price != receipt.get("price"):
                    receipt_error = "entry_price_does_not_match_frozen_receipt"
                if p.verdict == Verdict.NO_DATA or receipt_error is not None:
                    abstention_context = dict(p.flow_context)
                    if receipt_error is not None:
                        # No qualified quote at the decision. An abstention for
                        # another reason keeps the kind its writer gave it.
                        abstention_context.setdefault(ABSTENTION_KIND_KEY, ABSTENTION_NO_QUALIFIED_QUOTE)
                    if p.direction != "NONE":
                        abstention_context["candidate_direction"] = p.direction
                    p = replace(p, direction="NONE", verdict=Verdict.NO_DATA,
                                current_price=None, target_price=None, confidence=None,
                                flow_context=abstention_context,
                                score_notes=p.score_notes or str(receipt_error or "entry_unavailable"))
                model_votes = aggregate_signal_weights(p.signals)
                contributions = extract_signal_contributions(
                    model_weights=p.model_weights, model_votes=model_votes,
                )
                context = {
                    key: p.flow_context.get(key)
                    for key in ("regime", "fci_regime", "vix_level")
                }
                context["signal_contributions"] = contributions
                context["context_basis"] = "frozen_at_decision; missing values unobserved"
                if model_votes and contributions == model_votes:
                    context["signal_contributions_basis"] = SIGNAL_CONTRIBUTIONS_BASIS
                # Freeze the actor receipt with the signals it describes.
                if "actor_evidence" in p.flow_context:
                    context["actor_evidence"] = p.flow_context["actor_evidence"]
                context["forecast_contract"] = {
                    "recording_policy": FORWARD_RECORDING_POLICY,
                    "confidence_event": "strict_hit",
                    "strict_hit": "correct direction and move >= 0.5 * abs(stated_expected_move_pct)",
                    "partial": "correct direction below strict_hit threshold",
                    "miss": "otherwise",
                    "probability_status": "unvalidated",
                    "target_price_role": "descriptive",
                    "entry_basis": "raw_unadjusted",
                    "evidence_class": ("unavailable" if p.verdict == Verdict.NO_DATA
                                       else "prospective_observed_reference"),
                    "executable": False,
                    "exit_basis": "settled_raw_close_split_rebased_to_entry",
                }
                enriched_signals = enrich_signals_payload([asdict(s) for s in p.signals], context)
                prediction_id = forecast_identity(
                    ticker=p.ticker, direction=p.direction, expiry=p.expiry,
                    prediction_type=p.prediction_type.value, model_name=p.model_name,
                    model_version=p.model_version, timestamp=p.timestamp,
                )
                check_publication_budget()
                row = conn.execute(text("""
                    INSERT INTO oracle_predictions
                    (id, created_at, ticker, prediction_type, direction, target_price, entry_price,
                     expiry, confidence, expected_move_pct, signal_strength, coherence,
                     model_name, model_version, signals, anti_signals, flow_context, model_weights,
                     horizon_days, null_write_policy, recording_policy, verdict, score_notes)
                    VALUES (:id, :created_at, :t, :pt, :d, :tp, :ep, :exp, :conf, :em, :ss, :coh,
                            :mn, :mv, :sig, :anti, :fc, :mw, :hd, :nwp, :rp, :verdict, :score_notes)
                    ON CONFLICT (
                        ticker, direction, expiry, prediction_type, model_name,
                        (COALESCE(model_version, '')),
                        ((created_at AT TIME ZONE 'UTC')::date),
                        (COALESCE(recording_policy, 'legacy'))
                    ) WHERE dedup_keep = TRUE
                    DO NOTHING RETURNING id
                """), {
                    "id": prediction_id, "created_at": p.timestamp.astimezone(timezone.utc),
                    "t": p.ticker, "pt": p.prediction_type.value, "d": p.direction,
                    "tp": float(p.target_price) if p.target_price is not None else None,
                    "ep": float(p.current_price) if p.current_price is not None else None,
                    "exp": p.expiry, "conf": float(p.confidence) if p.confidence is not None else None,
                    "em": float(p.expected_move_pct) if p.expected_move_pct is not None else None,
                    "ss": float(p.signal_strength) if p.signal_strength is not None else None,
                    "coh": float(p.coherence) if p.coherence is not None else None,
                    "mn": p.model_name, "mv": p.model_version,
                    "sig": json.dumps(enriched_signals, default=str),
                    "anti": json.dumps([asdict(a) for a in p.anti_signals], default=str),
                    "fc": json.dumps({k: v for k, v in p.flow_context.items() if k != "actor_evidence"}, default=str),
                    "mw": json.dumps(p.model_weights, default=str),
                    "hd": int(p.horizon_days) if p.horizon_days is not None else None,
                    "nwp": NULL_WRITE_POLICY, "rp": FORWARD_RECORDING_POLICY,
                    "verdict": p.verdict.value, "score_notes": p.score_notes,
                }).fetchone()
                if row is None:
                    duplicates += 1
                else:
                    accepted.append(replace(p, id=row[0], recording_policy=FORWARD_RECORDING_POLICY))
                    abstentions += int(p.verdict == Verdict.NO_DATA)
                abstained = p.verdict == Verdict.NO_DATA
                outcome = detail["tickers"].setdefault(p.ticker, {
                    "qualified": 0, "abstained": 0,
                    "duplicate_forecasts": 0, "duplicate_abstentions": 0,
                    # Abstentions of this pass, new or repeated, that lacked a
                    # qualified quote: what a fresh capture could change.
                    "without_quote": 0,
                })
                if abstained and p.flow_context.get(ABSTENTION_KIND_KEY) == ABSTENTION_NO_QUALIFIED_QUOTE:
                    outcome["without_quote"] += 1
                outcome[("duplicate_abstentions" if abstained else "duplicate_forecasts") if row is None
                        else ("abstained" if abstained else "qualified")] += 1
                if abstained:
                    reason = p.score_notes or "entry_unavailable"
                    detail["abstention_reasons"][reason] = detail["abstention_reasons"].get(reason, 0) + 1
            check_publication_budget()
        self._last_store_counts = {
            "upsert_statements": len(predictions) - rejected,
            "inserted": len(accepted), "updated": 0,
            "duplicates": duplicates, "rejected": rejected, "abstentions": abstentions,
            "qualified": len(accepted) - abstentions,
            "predictions": len(predictions),
        }
        log.info("_store_predictions: {i} new, {d} unchanged, {r} rejected",
                 i=len(accepted), d=duplicates, r=rejected)
        return accepted

    def _get_leaderboard(self) -> list[dict]:
        """Get model performance leaderboard."""
        with self.engine.connect() as conn:
            rows = conn.execute(text("""
                SELECT name, weight, predictions_made, hits, misses, partials,
                       cumulative_pnl, sharpe
                FROM oracle_models ORDER BY weight DESC
            """)).fetchall()
        return [
            {
                "name": r[0], "weight": r[1], "total": r[2],
                "hits": r[3], "misses": r[4], "partials": r[5],
                "hit_rate": round(r[3] / r[2], 3) if r[2] > 0 else 0,
                "pnl": round(r[6], 2), "sharpe": round(r[7], 2),
            }
            for r in rows
        ]


# ── Lightweight Ensemble API ───────────────────────────────────────────────


@dataclass(frozen=True)
class EnsemblePrediction:
    ticker: str
    direction: str
    score: int
    confidence: float
    strength: float
    coherence: float
    model_count: int
    level: str
    model_votes: list[dict[str, Any]]
    as_of: datetime | None
    horizon: int = 7
    catalyst_proximity: float = 0.0
    catalyst_type: str | None = None
    disagreement_score: float = 0.0
    directional_entropy: float = 0.0
    liquidity_state: str = ""
    liquidity_level_percentile: float = 50.0
    confidence_lower: float = 0.0
    confidence_upper: float = 0.0
    regime: str = ""
    regime_router_weights: dict[str, float] = field(default_factory=dict)
    fci_score: float = 0.0
    fci_regime: str = ""
    fragility_multiplier: float = 1.0
    shapley_top_contributor: str = ""
    shapley_top_share: float = 0.0
    crowdedness_score: float = 0.0
    crowd_direction: str = ""
    crowd_aligned: bool = False
    market_implied_prob: float = 0.0
    market_divergence_severity: str = ""
    # Why the options-implied adjustment was not applied ("" = not reached).
    market_adjustment_withheld: str = ""


# The only options-implied probability GRID computes today
# (intelligence.market_implied_prob.options_implied_probability) prices
# P(spot crosses a +/-k sigma strike) from the latest options snapshot, with no
# as_of. The ensemble calls P(up/down) at the horizon as of the decision clock.
# Different event, not point-in-time: the adjustment is withheld for every call.
_MARKET_ADJUSTMENT_WITHHELD = "event_mismatch;not_point_in_time"


class EnsemblePredictor:
    """Meta-predictor that combines active oracle model heads."""

    _HIT_RATE_PRIOR_HITS: float = 5.0
    _HIT_RATE_PRIOR_N: float = 10.0

    def __init__(self, engine: Engine):
        from oracle.model_factory import ModelFactory
        from oracle.signal_aggregator import SignalAggregator

        self.engine = engine
        self.factory = ModelFactory(engine)
        self.aggregator = SignalAggregator()

    @staticmethod
    def _vote_p_up(direction: str, confidence: float) -> float:
        """Map a head's (direction, confidence) into signed P(up) in [0, 1]."""
        c = max(0.0, min(1.0, float(confidence)))
        d = (direction or "").strip().lower()
        if d == "bullish":
            return c
        if d == "bearish":
            return 1.0 - c
        return 0.5

    @staticmethod
    def _damp_edge(confidence: float, multiplier: float) -> float:
        """Scale the edge of a max-side probability around 0.5.

        ``confidence`` is P(called side), in [0.5, 1]. Dampers scale the edge
        ``confidence - 0.5``, never the whole probability, so a 60% call
        damped by 0.5 is 55% and can never cross 0.5 or flip the side. A
        multiplier above 1 widens the edge, capped at 1.0. Non-finite inputs or
        a negative multiplier fail closed to 0.5 (no edge).
        """
        c = float(confidence)
        k = float(multiplier)
        if not math.isfinite(c):
            return 0.5
        if not math.isfinite(k) or k < 0.0:
            k = 0.0
        edge = max(0.0, min(0.5, c - 0.5))
        return round(min(1.0, 0.5 + k * edge), 4)

    def predict(
        self,
        ticker: str,
        as_of: datetime | None = None,
        regime: str | None = None,
        *,
        horizon: int = 7,
    ) -> EnsemblePrediction:
        if as_of is None:
            as_of = datetime.now(timezone.utc)

        regime_obj: Any = None
        regime_state_for_routing = (regime or "NEUTRAL").upper()
        try:
            from intelligence.liquidity_regime import classify_current_regime

            regime_obj = classify_current_regime(self.engine)
            raw_state = getattr(regime_obj, "state", None)
            if raw_state:
                regime_state_for_routing = str(raw_state).upper()
        except Exception as exc:
            log.debug(
                "predict: liquidity_regime classify failed for {t}: {e}",
                t=ticker,
                e=str(exc),
            )

        try:
            from oracle.regime_router import RegimeRouter

            router = RegimeRouter(self.engine)
        except Exception:
            router = None

        votes: list[dict[str, Any]] = []
        regime_router_weights: dict[str, float] = {}

        for model in self.factory.list_active_models():
            try:
                signals = self.factory.get_signals_for_model(model.name, as_of, ticker=ticker)
                if len(signals) < getattr(model, "min_signals", 0):
                    continue
                agg = self.aggregator.aggregate(
                    signals,
                    getattr(model, "weight_config", None),
                    as_of,
                )
                hit_rate = self._get_hit_rate(model.name, horizon=horizon)
                bucket_weight = self._get_bucket_weight(model.name, horizon=horizon)
                regime_weight = 1.0
                if router is not None:
                    try:
                        regime_weight = float(
                            router.model_regime_weight(
                                model.name,
                                regime_state_for_routing,
                            )
                        )
                    except Exception:
                        regime_weight = 1.0
                regime_router_weights[model.name] = round(regime_weight, 4)
                # vote_weight uses the Beta-shrunk hit_rate ONCE. bucket_weight
                # and regime_weight are both updated via 0.5 + 2*adj_rate from
                # the same oracle_models hit/miss history (_nudge_single_model),
                # so multiplying them here would triple-count one track record.
                # They remain attached to each vote dict for diagnostics only.
                vote_weight = round(max(0.0, float(hit_rate)), 4)
                head_p_up = self._vote_p_up(agg.direction, float(agg.confidence))
                votes.append(
                    {
                        "model_name": model.name,
                        "direction": agg.direction,
                        "strength": agg.strength,
                        "confidence": agg.confidence,
                        "p_up": round(head_p_up, 4),
                        "coherence": agg.coherence,
                        "signal_count": agg.signal_count,
                        "hit_rate": hit_rate,
                        "horizon": horizon,
                        "bucket_weight": bucket_weight,
                        "regime": regime_state_for_routing,
                        "regime_weight": round(regime_weight, 4),
                        "vote_weight": vote_weight,
                    }
                )
            except Exception as exc:
                log.debug("Ensemble: {m} failed: {e}", m=model.name, e=str(exc))

        # Signal collection can outlive a model retirement. The response admits
        # votes against the registry at this final read, never a stale roster.
        from oracle.model_factory import ModelFactory

        with self.engine.connect() as conn:
            admitted = ModelFactory.active_model_names(
                conn, [vote["model_name"] for vote in votes],
            )
        votes = [vote for vote in votes if vote["model_name"] in admitted]
        regime_router_weights = {
            name: weight for name, weight in regime_router_weights.items()
            if name in admitted
        }

        if not votes:
            return EnsemblePrediction(
                ticker=ticker,
                direction="neutral",
                score=50,
                confidence=0.0,
                strength=0.0,
                coherence=0.0,
                model_count=0,
                level="meta",
                model_votes=[],
                as_of=as_of,
                horizon=horizon,
                regime=regime_state_for_routing if regime_obj is not None else "",
                regime_router_weights=regime_router_weights,
                market_adjustment_withheld=_MARKET_ADJUSTMENT_WITHHELD,
            )

        raw_weights = [max(0.0, float(v["vote_weight"])) for v in votes]
        total_weight = sum(raw_weights)
        if total_weight <= 0.0:
            raw_weights = [1.0] * len(votes)
            total_weight = float(len(votes))

        ensemble_p_up = (
            sum(
                w * self._vote_p_up(v["direction"], float(v["confidence"]))
                for w, v in zip(raw_weights, votes)
            )
            / total_weight
        )
        ensemble_p_up = max(0.0, min(1.0, ensemble_p_up))

        if ensemble_p_up > 0.5 + 1e-9:
            direction = "bullish"
        elif ensemble_p_up < 0.5 - 1e-9:
            direction = "bearish"
        else:
            direction = "neutral"

        signed_edge = 2.0 * ensemble_p_up - 1.0
        strength = round(abs(signed_edge), 4)
        confidence = round(max(ensemble_p_up, 1.0 - ensemble_p_up), 4)

        directional_votes = [v for v in votes if v["direction"] != "neutral"]
        if directional_votes:
            coherence = round(
                max(
                    sum(1 for v in directional_votes if v["direction"] == "bullish"),
                    sum(1 for v in directional_votes if v["direction"] == "bearish"),
                )
                / len(directional_votes),
                4,
            )
        else:
            coherence = 0.0

        disagreement_score_val = 0.0
        directional_entropy_val = 0.0
        try:
            from oracle.disagreement import compute_metrics

            disagreement = compute_metrics(votes)
            disagreement_score_val = float(disagreement.disagreement_score)
            directional_entropy_val = float(disagreement.directional_entropy)
        except Exception as exc:
            log.debug("disagreement metrics failed for {t}: {e}", t=ticker, e=str(exc))
        # Every damper below scales the edge over 0.5 (Codex HOLD 6011902881):
        # confidence stays a probability of the called side, never < 0.5.
        if disagreement_score_val > 0 and confidence > 0.5:
            confidence = self._damp_edge(
                confidence, 1.0 - 0.4 * disagreement_score_val,
            )

        catalyst_proximity = 0.0
        catalyst_type: str | None = None
        try:
            from intelligence.catalyst_aggregator import proximity_score

            catalyst = proximity_score(
                self.engine,
                ticker,
                as_of=as_of.date(),
                horizon_days=horizon,
            )
            catalyst_proximity = float(catalyst.get("score") or 0.0)
            catalyst_type = catalyst.get("catalyst_type")
        except Exception as exc:
            log.debug(
                "catalyst_aggregator unavailable for {t}: {e}",
                t=ticker,
                e=str(exc),
            )
        if catalyst_proximity > 0:
            confidence = self._damp_edge(confidence, 1.0 - 0.5 * catalyst_proximity)

        liquidity_state_val = ""
        liquidity_level_pct = 50.0
        if regime_obj is not None:
            try:
                from intelligence.liquidity_regime import STATE_CONFIDENCE_MULTIPLIER

                liquidity_state_val = str(getattr(regime_obj, "state", ""))
                liquidity_level_pct = float(
                    getattr(regime_obj, "level_percentile", 50.0)
                )
                confidence = self._damp_edge(
                    confidence,
                    STATE_CONFIDENCE_MULTIPLIER.get(liquidity_state_val, 1.0),
                )
            except Exception as exc:
                log.debug(
                    "liquidity_regime dampen failed for {t}: {e}",
                    t=ticker,
                    e=str(exc),
                )

        fci_score_val = 0.0
        fci_regime_val = ""
        try:
            from intelligence.financial_conditions_index import compute_fci

            fci_result = compute_fci(self.engine)
            fci_score_val = float(fci_result.score)
            fci_regime_val = str(fci_result.regime)
            clamped_fci = max(-3.0, min(3.0, fci_score_val))
            # Positive FCI = easier / risk-on conditions: supports bullish,
            # opposes bearish, and does not alter neutral calls.
            fci_dir_sign = (
                1.0 if direction == "bullish"
                else (-1.0 if direction == "bearish" else 0.0)
            )
            confidence = self._damp_edge(
                confidence, 1.0 + 0.05 * fci_dir_sign * clamped_fci,
            )
        except Exception as exc:
            log.debug("FCI unavailable for {t}: {e}", t=ticker, e=str(exc))

        fragility_mult = 1.0
        shap_top = ""
        shap_top_share = 0.0
        try:
            from intelligence.shapley_attribution import attribute_votes

            attr = attribute_votes(votes)
            fragility_mult = float(attr.fragility_multiplier)
            shap_top = str(attr.top_contributor)
            shap_top_share = float(attr.top_share)
            confidence = self._damp_edge(confidence, fragility_mult)
        except Exception as exc:
            log.debug("shapley unavailable for {t}: {e}", t=ticker, e=str(exc))

        crowd_score_val = 0.0
        crowd_dir = ""
        crowd_aligned_flag = False
        try:
            from intelligence.consensus_crowdedness import (
                compute_crowdedness,
                compute_penalty,
            )

            crowd = compute_crowdedness(self.engine, ticker)
            crowd_score_val = float(crowd.score)
            crowd_dir = crowd.crowd_direction or ""
            penalty = compute_penalty(crowd, direction)
            crowd_aligned_flag = bool(penalty.aligned)
            confidence = self._damp_edge(confidence, float(penalty.multiplier))
        except Exception as exc:
            log.debug("crowdedness unavailable for {t}: {e}", t=ticker, e=str(exc))

        # Options-implied adjustment withheld (see _MARKET_ADJUSTMENT_WITHHELD):
        # no point-in-time, matching-event market probability exists, so the
        # options table is not read and nothing from it reaches the output.
        market_prob_val = 0.0
        market_sev = ""

        confidence = max(0.0, min(1.0, confidence))

        conf_lower = confidence
        conf_upper = confidence
        try:
            from oracle.uncertainty import compute_confidence_interval

            interval = compute_confidence_interval(votes, confidence, alpha=0.10)
            conf_lower = round(interval.lower, 4)
            conf_upper = round(interval.upper, 4)
        except Exception as exc:
            log.debug("uncertainty CI failed for {t}: {e}", t=ticker, e=str(exc))

        raw_score = 50 + signed_edge * 50 * confidence
        score = max(0, min(100, round(raw_score)))

        # Contrast-distillation (ReasoningBank-style): runs only when models
        # disagree. Failure here must NEVER break the live prediction path.
        try:
            from oracle.contrast_distillation import (
                compute_divergence,
                distill_contrast,
            )

            rollout_dicts: list[dict[str, Any]] = []
            for v in votes:
                v_dir = v.get("direction", "neutral")
                v_strength = float(v.get("strength", 0.0) or 0.0)
                v_conf = float(v.get("confidence", 0.0) or 0.0)
                # Map (direction, strength, confidence) → prob_up in [0, 1].
                if v_dir == "bullish":
                    v_prob_up = 0.5 + 0.5 * v_strength * v_conf
                elif v_dir == "bearish":
                    v_prob_up = 0.5 - 0.5 * v_strength * v_conf
                else:
                    v_prob_up = 0.5
                rollout_dicts.append(
                    {
                        "model_name": v.get("model_name"),
                        "verdict": v_dir,
                        "prob_up": max(0.0, min(1.0, v_prob_up)),
                        "confidence": v_conf,
                        "top_contributions": v.get("top_contributions", []),
                    }
                )

            divergence = compute_divergence(rollout_dicts)
            if divergence >= 0.25:
                # REASON-tier wrapper: adapt get_llm(Tier.REASON) to the
                # Callable[[str], str] contract distill_contrast expects.
                from llm.router import Tier, get_llm

                def _reason_caller(prompt: str) -> str:
                    client = get_llm(Tier.REASON)
                    if client is None or not getattr(client, "is_available", False):
                        return ""
                    out = client.generate(prompt, temperature=0.2, num_predict=512)
                    return out or ""

                regime_label = (
                    regime_state_for_routing if regime_obj is not None else None
                )
                horizon_key = _horizon_key(horizon)
                result = distill_contrast(
                    rollout_dicts,
                    ticker=ticker,
                    horizon=horizon_key,
                    regime=regime_label,
                    llm_caller=_reason_caller,
                )
                if result is not None:
                    from intelligence.reasoning_bank import (
                        ReasoningLesson,
                        write_reasoning_lesson,
                    )

                    source_id = (
                        f"{ticker}:{horizon_key}:"
                        f"{as_of.isoformat() if as_of else 'unknown'}"
                    )
                    write_reasoning_lesson(
                        self.engine,
                        ReasoningLesson(
                            title=result.title,
                            description=result.description,
                            content=result.content,
                            outcome_class="neutral",
                            condition_fingerprint={
                                "ticker": ticker,
                                "regime": regime_label,
                                "horizon_bucket": horizon_key,
                                "divergence_score": result.divergence_score,
                            },
                            source_type="oracle_contrast",
                            source_id=source_id,
                        ),
                    )
        except Exception as exc:  # noqa: BLE001 — defensive boundary
            log.debug("contrast-distillation skipped: {}", exc)

        return EnsemblePrediction(
            ticker=ticker,
            direction=direction,
            score=score,
            confidence=confidence,
            strength=strength,
            coherence=coherence,
            model_count=len(votes),
            level="meta",
            model_votes=sorted(votes, key=lambda x: -x["vote_weight"])[:10],
            as_of=as_of,
            horizon=horizon,
            catalyst_proximity=catalyst_proximity,
            catalyst_type=catalyst_type,
            disagreement_score=disagreement_score_val,
            directional_entropy=directional_entropy_val,
            liquidity_state=liquidity_state_val,
            liquidity_level_percentile=liquidity_level_pct,
            confidence_lower=conf_lower,
            confidence_upper=conf_upper,
            regime=regime_state_for_routing if regime_obj is not None else "",
            regime_router_weights=regime_router_weights,
            fci_score=fci_score_val,
            fci_regime=fci_regime_val,
            fragility_multiplier=fragility_mult,
            shapley_top_contributor=shap_top,
            shapley_top_share=shap_top_share,
            crowdedness_score=crowd_score_val,
            crowd_direction=crowd_dir,
            crowd_aligned=crowd_aligned_flag,
            market_implied_prob=market_prob_val,
            market_divergence_severity=market_sev,
            market_adjustment_withheld=_MARKET_ADJUSTMENT_WITHHELD,
        )

    def predict_batch(
        self,
        tickers: list[str],
        as_of: datetime | None = None,
        *,
        horizon: int = 7,
    ) -> dict[str, EnsemblePrediction]:
        return {ticker: self.predict(ticker, as_of, horizon=horizon) for ticker in tickers}

    def score_ensemble(
        self,
        prediction: EnsemblePrediction,
        actual_direction: str,
    ) -> dict[str, Any]:
        return {
            "correct": prediction.direction == actual_direction,
            "predicted": prediction.direction,
            "actual": actual_direction,
            "confidence": prediction.confidence,
            "model_count": prediction.model_count,
            "attribution": [
                {
                    "model": vote["model_name"],
                    "voted": vote["direction"],
                    "correct": vote["direction"] == actual_direction,
                    "weight": vote["vote_weight"],
                }
                for vote in prediction.model_votes
            ],
        }

    def _get_hit_rate(
        self,
        model_name: str,
        *,
        horizon: int | str | None = None,
    ) -> float:
        prior_hits = self._HIT_RATE_PRIOR_HITS
        prior_n = self._HIT_RATE_PRIOR_N
        default_rate = prior_hits / prior_n
        try:
            with self.engine.connect() as conn:
                if horizon is not None:
                    try:
                        bucket_row = conn.execute(
                            text(
                                "SELECT horizon_buckets FROM oracle_models "
                                "WHERE name = :n"
                            ),
                            {"n": model_name},
                        ).fetchone()
                        if bucket_row and bucket_row[0] is not None:
                            parsed = _parse_horizon_buckets(bucket_row[0])
                            bucket = parsed.get(_horizon_key(horizon), {})
                            hits = int(bucket.get("hits", 0) or 0)
                            misses = int(bucket.get("misses", 0) or 0)
                            partials = int(bucket.get("partials", 0) or 0)
                            total = hits + misses + partials
                            if total >= 5:
                                return (hits + partials * 0.5 + prior_hits) / (total + prior_n)
                    except Exception as exc:
                        log.debug(
                            "_get_hit_rate bucket lookup failed {m}: {e}",
                            m=model_name,
                            e=str(exc),
                        )
                row = conn.execute(
                    text(
                        "SELECT hits, misses, partials "
                        "FROM oracle_models WHERE name=:n"
                    ),
                    {"n": model_name},
                ).fetchone()
            if not row:
                return default_rate
            hits = int(row[0] or 0)
            misses = int(row[1] or 0)
            partials = int(row[2] or 0)
            total = hits + misses + partials
            if total <= 0:
                return default_rate
            return (hits + partials * 0.5 + prior_hits) / (total + prior_n)
        except Exception as exc:
            log.warning("Hit rate lookup failed for {m}: {e}", m=model_name, e=str(exc))
            return default_rate

    def _get_bucket_weight(
        self,
        model_name: str,
        *,
        horizon: int | str | None = None,
    ) -> float:
        try:
            with self.engine.connect() as conn:
                row = conn.execute(
                    text(
                        "SELECT horizon_buckets, weight "
                        "FROM oracle_models WHERE name = :n"
                    ),
                    {"n": model_name},
                ).fetchone()
        except Exception as exc:
            log.debug(
                "_get_bucket_weight SELECT failed {m}: {e}",
                m=model_name,
                e=str(exc),
            )
            return 1.0
        if not row:
            return 1.0
        legacy_weight = float(row[1] or 1.0) if len(row) > 1 else 1.0
        if horizon is None:
            return legacy_weight
        try:
            parsed = _parse_horizon_buckets(row[0])
            bucket = parsed.get(_horizon_key(horizon), {})
            bucket_weight = float(bucket.get("weight", 0.0) or 0.0)
            return bucket_weight if bucket_weight > 0.0 else legacy_weight
        except Exception:
            return legacy_weight
