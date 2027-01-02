"""
GRID Intelligence — Hypothesis Discovery Engine.

PhD-level intelligence: the system generates hypotheses nobody has thought of,
tests them against data, and scores the results.  This is not pattern matching
on expected relationships — it scans ALL signal pairs in the database, surfaces
statistically significant temporal patterns, detects anomalies across every
dimension, and auto-generates testable hypotheses with clear invalidation
criteria.

Pipeline:
  1. TemporalPatternDetector  — scan every signal-pair for lead-lag relationships
  2. AnomalyHunter            — volume spikes, actor behaviour shifts, convergence
  3. HypothesisGenerator      — create testable hypotheses from patterns + anomalies
  4. score_hypothesis          — test hypotheses against incoming data
  5. auto_discover             — generator v2: the baseline of every Sleuth
                                 intersection lead (steps 1-3 are CLI scans only)

Storage: discovered_hypotheses table (see ensure_tables).

CLI:
  python intelligence/hypothesis_engine.py [discover | scan-patterns | scan-anomalies | score-all | stats]
"""

from __future__ import annotations

import hashlib
import json
import sys
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any

import numpy as np
from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import ProgrammingError as SAProgrammingError
from store.options_provenance import VISIBLE_ORACLE_PREDICTIONS


# ── Constants ────────────────────────────────────────────────────────────────

MIN_OBSERVATIONS = 5          # Minimum co-occurrences to consider a pattern real
SIGNIFICANCE_THRESHOLD = 0.05 # p-value cutoff
ANOMALY_SIGMA = 3.0           # Standard deviations for anomaly detection
CONVERGENCE_MIN_SOURCES = 3   # Minimum independent sources for convergence
CONFIDENCE_PRIOR = 0.5        # Bayesian prior for new hypotheses
SCORING_WINDOW_DAYS = 90      # How long to wait before scoring a hypothesis

# ── Kill Taxonomy ────────────────────────────────────────────────────────────

KILL_REASONS = {
    # Universal kills (all hypothesis types)
    "ANTITHESIS_CONFIRMED":   "The inverse hypothesis was confirmed",
    "CONFIDENCE_COLLAPSED":   "Bayesian confidence dropped below 0.10 after 3+ tests",
    "EXPIRED":                "Exceeded 2x test window with no resolution",
    # lead_lag
    "PATTERN_BROKEN":         "Signal A fired 3+ times, signal B never followed",
    "CORRELATION_COLLAPSED":  "Re-scan shows correlation lost significance (p > 0.05)",
    # convergence
    "WRONG_DIRECTION":        "Ticker moved opposite to predicted direction",
    "NO_MOVE":                "Window expired, ticker stayed flat",
    # volume_anomaly
    "NO_FOLLOW_THROUGH":      "No follow-on activity or price impact in window",
    "FALSE_SPIKE":            "Volume normalized with zero impact",
    # actor_shift
    "ACTOR_RETREATED":        "No further signals in new category within window",
    "NO_CATALYST":            "No related market event within window",
    # intelligence-informed kills
    "LEVER_DIVERGED":         "Lever pullers shifted direction opposite to hypothesis",
    "TRUST_COLLAPSED":        "Signal sources underlying hypothesis lost credibility",
    "CAUSATION_INVALIDATED":  "Root cause of hypothesis no longer holds",
    # v2 one-look trials (intelligence.hypothesis_trials)
    "NOT_SIGNIFICANT":        "Holdout test not significant after BH over its batch, or effect too small",
    "SELF_TELEMETRY":         "Outcome or leading signal is GRID's own output (snap:*, llm_task_*, oracle...)",
    "NO_MARKET_OUTCOME":      "Declares no market outcome that can be tested",
    "NO_DIRECTION":           "Declared direction cannot be evaluated",
    "UNSUPPORTED_INSTRUMENT": "No completed NYSE-session closes for the ticker",
    "NO_DATA":                "Holdout data never arrived within twice the window",
    "INSUFFICIENT_HISTORY":   "Too little pre-creation history for the null distribution",
}

CONFIDENCE_KILL_THRESHOLD = 0.10  # Below this after 3+ tests → dead
MIN_TESTS_FOR_CONFIDENCE_KILL = 3

# Owner-approved hold (2026-09-26). The v1 scorer flipped discovered_hypotheses
# to confirmed/invalidated from Hermes' 30-minute batch, the goal_worker
# ``score_active_hypothesis`` handler (Hermes DISPATCH_SUBAGENT:hypothesis_scorer,
# seed_goals_hypo_scoring.py) and HypothesisGenerator's own batch scorer. It had
# no trial ledger, FDR or holdout, and 86% of confirmed rows correlate GRID's
# own snap:* telemetry with the market. Re-enabling is its own reviewed change,
# not a runtime flag.
#
# Since 2026-11-06 every one of those callers reaches only the v2 scorer
# (intelligence.hypothesis_trials): one-look point-in-time holdout tests, GRID
# telemetry ineligible, BH over each batch, every batch appended to the S11
# trial ledger before any row changes. Single-row callers defer to the batch.
# Lifting this hold also needs HYPOTHESIS_TRIAL_LEDGER_PATH/_ANCHOR_PATH set;
# without them the batch scorer writes nothing.
ACTIVE_HYPOTHESIS_SCORING_HELD = False  # lifted on owner approval: v2 ledgered scorer (PR #1008)


# ── Data Classes ─────────────────────────────────────────────────────────────

@dataclass
class DiscoveredPattern:
    signal_a: str
    signal_b: str
    lag_days: int
    correlation: float
    p_value: float
    n_observations: int
    direction: str  # "positive" or "negative"

    @property
    def is_significant(self) -> bool:
        return (
            self.p_value < SIGNIFICANCE_THRESHOLD
            and self.n_observations >= MIN_OBSERVATIONS
        )


@dataclass
class Anomaly:
    anomaly_type: str       # "volume_spike", "actor_shift", "convergence"
    entity: str             # ticker, actor name, or category
    description: str
    magnitude: float        # how many sigma above normal, or convergence count
    signal_date: date
    details: dict = field(default_factory=dict)


@dataclass
class Hypothesis:
    id: str
    thesis: str
    pattern_type: str       # "lead_lag", "anomaly_convergence", "actor_shift"
    evidence: list[dict]
    test_criteria: dict     # what to watch for to validate
    invalidation: str       # what would disprove it
    confidence: float
    status: str = "active"  # active, confirmed, invalidated, expired, dead


# ── Schema ───────────────────────────────────────────────────────────────────

_SCHEMA_SQL = text("""
    CREATE TABLE IF NOT EXISTS discovered_hypotheses (
        id               TEXT PRIMARY KEY,
        thesis           TEXT NOT NULL,
        pattern_type     TEXT,
        evidence         JSONB,
        test_criteria    JSONB,
        invalidation     TEXT,
        confidence       DOUBLE PRECISION DEFAULT 0.5,
        status           TEXT DEFAULT 'active',
        times_tested     INTEGER DEFAULT 0,
        times_correct    INTEGER DEFAULT 0,
        created_at       TIMESTAMPTZ DEFAULT NOW(),
        last_tested      TIMESTAMPTZ,
        role             TEXT DEFAULT 'thesis',
        pair_id          TEXT,
        kill_reason      TEXT,
        killed_at        TIMESTAMPTZ
    )
""")

_IDX_STATUS = text("""
    CREATE INDEX IF NOT EXISTS idx_discovered_hypotheses_status
        ON discovered_hypotheses (status)
""")

_IDX_CONFIDENCE = text("""
    CREATE INDEX IF NOT EXISTS idx_discovered_hypotheses_confidence
        ON discovered_hypotheses (confidence DESC)
""")

_IDX_CREATED = text("""
    CREATE INDEX IF NOT EXISTS idx_discovered_hypotheses_created
        ON discovered_hypotheses (created_at DESC)
""")

# ── Migration: new columns on existing tables ───────────────────────────────

_ADD_ROLE = text("ALTER TABLE discovered_hypotheses ADD COLUMN IF NOT EXISTS role TEXT DEFAULT 'thesis'")
_ADD_PAIR_ID = text("ALTER TABLE discovered_hypotheses ADD COLUMN IF NOT EXISTS pair_id TEXT")
_ADD_KILL_REASON = text("ALTER TABLE discovered_hypotheses ADD COLUMN IF NOT EXISTS kill_reason TEXT")
_ADD_KILLED_AT = text("ALTER TABLE discovered_hypotheses ADD COLUMN IF NOT EXISTS killed_at TIMESTAMPTZ")
# v2 verdict columns (intelligence.hypothesis_trials; migration
# hyp_registry_labels_20261107). NULL scoring_version = a v1 verdict.
_ADD_SCORING_VERSION = text("ALTER TABLE discovered_hypotheses ADD COLUMN IF NOT EXISTS scoring_version TEXT")
_ADD_TRIAL_P = text("ALTER TABLE discovered_hypotheses ADD COLUMN IF NOT EXISTS trial_p_value DOUBLE PRECISION")
_ADD_TRIAL_Q = text("ALTER TABLE discovered_hypotheses ADD COLUMN IF NOT EXISTS trial_q_value DOUBLE PRECISION")
_ADD_TRIAL_SHA = text("ALTER TABLE discovered_hypotheses ADD COLUMN IF NOT EXISTS trial_ledger_sha256 TEXT")

_IDX_PAIR = text("CREATE INDEX IF NOT EXISTS idx_discovered_hypotheses_pair ON discovered_hypotheses (pair_id)")
_IDX_ROLE = text("CREATE INDEX IF NOT EXISTS idx_discovered_hypotheses_role ON discovered_hypotheses (role)")

# ── Postmortem table ────────────────────────────────────────────────────────

_POSTMORTEM_SCHEMA = text("""
    CREATE TABLE IF NOT EXISTS hypothesis_postmortems (
        id               SERIAL PRIMARY KEY,
        hypothesis_id    TEXT NOT NULL,
        kill_reason      TEXT NOT NULL,
        evidence         JSONB,
        thesis_text      TEXT,
        antithesis_text  TEXT,
        confidence_at_death DOUBLE PRECISION,
        times_tested     INTEGER DEFAULT 0,
        times_correct    INTEGER DEFAULT 0,
        lifespan_days    INTEGER,
        created_at       TIMESTAMPTZ DEFAULT NOW()
    )
""")
_IDX_PM_HYP = text("CREATE INDEX IF NOT EXISTS idx_hyp_postmortem_hypothesis ON hypothesis_postmortems (hypothesis_id)")
_IDX_PM_KILL = text("CREATE INDEX IF NOT EXISTS idx_hyp_postmortem_kill ON hypothesis_postmortems (kill_reason)")

# ── Boost calibration table ────────────────────────────────────────────────

_BOOST_LOG_SCHEMA = text("""
    CREATE TABLE IF NOT EXISTS hypothesis_boost_log (
        id               SERIAL PRIMARY KEY,
        hypothesis_id    TEXT NOT NULL,
        pattern_type     TEXT,
        boost_source     TEXT NOT NULL,
        boost_value      DOUBLE PRECISION NOT NULL,
        outcome          TEXT,
        created_at       TIMESTAMPTZ DEFAULT NOW()
    )
""")
_IDX_BOOST_SRC = text("CREATE INDEX IF NOT EXISTS idx_boost_log_source ON hypothesis_boost_log (boost_source)")
_IDX_BOOST_OUTCOME = text("CREATE INDEX IF NOT EXISTS idx_boost_log_outcome ON hypothesis_boost_log (outcome)")


def ensure_tables(engine: Engine) -> None:
    """Create/migrate the discovered_hypotheses and hypothesis_postmortems tables."""
    with engine.begin() as conn:
        conn.execute(_SCHEMA_SQL)
        # Migrate existing tables
        conn.execute(_ADD_ROLE)
        conn.execute(_ADD_PAIR_ID)
        conn.execute(_ADD_KILL_REASON)
        conn.execute(_ADD_KILLED_AT)
        conn.execute(_ADD_SCORING_VERSION)
        conn.execute(_ADD_TRIAL_P)
        conn.execute(_ADD_TRIAL_Q)
        conn.execute(_ADD_TRIAL_SHA)
        # Indexes
        conn.execute(_IDX_STATUS)
        conn.execute(_IDX_CONFIDENCE)
        conn.execute(_IDX_CREATED)
        conn.execute(_IDX_PAIR)
        conn.execute(_IDX_ROLE)
        # Postmortem table
        conn.execute(_POSTMORTEM_SCHEMA)
        conn.execute(_IDX_PM_HYP)
        conn.execute(_IDX_PM_KILL)
        # Boost calibration log
        conn.execute(_BOOST_LOG_SCHEMA)
        conn.execute(_IDX_BOOST_SRC)
        conn.execute(_IDX_BOOST_OUTCOME)
    log.info("hypothesis_engine: tables ensured")


# ── Temporal Pattern Detector ────────────────────────────────────────────────

class TemporalPatternDetector:
    """Discovers temporal patterns across data sources.

    Core question: 'Every time X happens, Y follows within N days.'
    Uses cross-correlation at varying lags to find lead-lag relationships
    between signal categories in analytical_snapshots and signal_data.
    """

    def __init__(self, engine: Engine):
        self.engine = engine

    # ── public ───────────────────────────────────────────────────────────

    def scan_lead_lag(
        self,
        signal_a: str,
        signal_b: str,
        max_lag_days: int = 30,
    ) -> dict:
        """Test if *signal_a* leads *signal_b*.

        Queries both signal types from analytical_snapshots and signal_data,
        aligns them on date, and computes cross-correlation at each lag
        from 1 to *max_lag_days*.

        Returns dict with: best_lag, correlation, p_value, n_observations,
        direction, all_lags (list of {lag, corr, p}).
        """
        ts_a = self._load_daily_counts(signal_a)
        ts_b = self._load_daily_counts(signal_b)

        if len(ts_a) < MIN_OBSERVATIONS or len(ts_b) < MIN_OBSERVATIONS:
            return {
                "signal_a": signal_a,
                "signal_b": signal_b,
                "best_lag": None,
                "correlation": 0.0,
                "p_value": 1.0,
                "n_observations": 0,
                "direction": "none",
                "all_lags": [],
            }

        # Align to common date range
        all_dates = sorted(set(ts_a.keys()) | set(ts_b.keys()))
        arr_a = np.array([ts_a.get(d, 0.0) for d in all_dates], dtype=float)
        arr_b = np.array([ts_b.get(d, 0.0) for d in all_dates], dtype=float)

        # Normalise
        arr_a = self._zscore(arr_a)
        arr_b = self._zscore(arr_b)

        best_lag = 0
        best_corr = 0.0
        best_p = 1.0
        lag_results = []

        for lag in range(1, max_lag_days + 1):
            if lag >= len(arr_a):
                break
            a_shifted = arr_a[: len(arr_a) - lag]
            b_lagged = arr_b[lag:]
            n = len(a_shifted)
            if n < MIN_OBSERVATIONS:
                continue

            corr = float(np.corrcoef(a_shifted, b_lagged)[0, 1])
            if np.isnan(corr):
                corr = 0.0

            # Two-tailed t-test for correlation significance
            p_value = self._correlation_p_value(corr, n)

            lag_results.append({"lag": lag, "corr": round(corr, 4), "p": round(p_value, 6)})

            if abs(corr) > abs(best_corr):
                best_corr = corr
                best_lag = lag
                best_p = p_value

        return {
            "signal_a": signal_a,
            "signal_b": signal_b,
            "best_lag": best_lag,
            "correlation": round(best_corr, 4),
            "p_value": round(best_p, 6),
            "n_observations": len(all_dates),
            "direction": "positive" if best_corr > 0 else "negative",
            "all_lags": lag_results,
        }

    def discover_patterns(self, min_occurrences: int = MIN_OBSERVATIONS) -> list[dict]:
        """Scan ALL signal pairs for temporal lead-lag patterns.

        Fetches every distinct category from analytical_snapshots and
        signal_type from signal_data, then tests every ordered pair.
        Filters by statistical significance and occurrence count.

        Returns discovered patterns sorted by absolute correlation strength.
        """
        categories = self._get_all_signal_types()
        log.info(
            "hypothesis_engine: scanning {} signal types for lead-lag patterns",
            len(categories),
        )

        patterns: list[dict] = []
        tested = 0

        for i, cat_a in enumerate(categories):
            for cat_b in categories[i + 1 :]:
                # Test A → B
                result_ab = self.scan_lead_lag(cat_a, cat_b)
                tested += 1
                if (
                    result_ab["p_value"] < SIGNIFICANCE_THRESHOLD
                    and result_ab["n_observations"] >= min_occurrences
                    and result_ab["best_lag"] is not None
                ):
                    result_ab["pattern"] = f"{cat_a} → {cat_b}"
                    patterns.append(result_ab)

                # Test B → A
                result_ba = self.scan_lead_lag(cat_b, cat_a)
                tested += 1
                if (
                    result_ba["p_value"] < SIGNIFICANCE_THRESHOLD
                    and result_ba["n_observations"] >= min_occurrences
                    and result_ba["best_lag"] is not None
                ):
                    result_ba["pattern"] = f"{cat_b} → {cat_a}"
                    patterns.append(result_ba)

        # Sort by absolute correlation, strongest first
        patterns.sort(key=lambda p: abs(p["correlation"]), reverse=True)
        log.info(
            "hypothesis_engine: tested {} pairs, found {} significant patterns",
            tested,
            len(patterns),
        )
        return patterns

    # ── private ──────────────────────────────────────────────────────────

    def _get_all_signal_types(self) -> list[str]:
        """Collect distinct signal types from both snapshots and signal_data."""
        q_snap = text("""
            SELECT DISTINCT category FROM analytical_snapshots
            ORDER BY category
        """)
        q_sig = text("""
            SELECT DISTINCT signal_type FROM signal_data
            ORDER BY signal_type
        """)
        from intelligence.hypothesis_trials import is_self_generated

        types: set[str] = set()
        with self.engine.connect() as conn:
            for row in conn.execute(q_snap):
                types.add(f"snap:{row[0]}")
            for row in conn.execute(q_sig):
                types.add(f"sig:{row[0]}")
        # GRID's own outputs (every snap:* category, llm_task_*, oracle...) can
        # never confirm a hypothesis, so pairs built on them are not scanned.
        return sorted(t for t in types if not is_self_generated(t))

    def _load_daily_counts(self, signal_key: str) -> dict[date, float]:
        """Load daily event counts or metric values for a signal type.

        signal_key format: 'snap:<category>' or 'sig:<signal_type>'
        Returns {date: count_or_magnitude}.
        """
        prefix, name = signal_key.split(":", 1)

        if prefix == "snap":
            q = text("""
                SELECT snapshot_date, COUNT(*) AS cnt
                FROM analytical_snapshots
                WHERE category = :cat
                GROUP BY snapshot_date
                ORDER BY snapshot_date
            """)
            with self.engine.connect() as conn:
                rows = conn.execute(q, {"cat": name}).fetchall()
            return {row[0]: float(row[1]) for row in rows}

        elif prefix == "sig":
            # Use magnitude if available, otherwise count
            q = text("""
                SELECT signal_date,
                       COALESCE(SUM(magnitude), COUNT(*)) AS val
                FROM signal_data
                WHERE signal_type = :stype
                GROUP BY signal_date
                ORDER BY signal_date
            """)
            with self.engine.connect() as conn:
                rows = conn.execute(q, {"stype": name}).fetchall()
            return {row[0]: float(row[1]) for row in rows}

        return {}

    @staticmethod
    def _zscore(arr: np.ndarray) -> np.ndarray:
        """Z-score normalise, handling zero-variance gracefully."""
        std = arr.std()
        if std == 0 or np.isnan(std):
            return np.zeros_like(arr)
        return (arr - arr.mean()) / std

    @staticmethod
    def _correlation_p_value(r: float, n: int) -> float:
        """Two-tailed p-value for Pearson correlation using t-distribution.

        Falls back to a normal approximation for large n.
        """
        if n < 3 or abs(r) >= 1.0:
            return 0.0 if abs(r) >= 1.0 else 1.0

        t_stat = r * np.sqrt((n - 2) / (1 - r * r))

        # Use scipy if available, otherwise a conservative normal approx
        try:
            from scipy.stats import t as t_dist
            p = float(2 * t_dist.sf(abs(t_stat), df=n - 2))
        except ImportError:
            # Normal approximation (conservative for small n)
            from math import erfc, sqrt
            p = erfc(abs(t_stat) / sqrt(2))
        return p


# ── Anomaly Hunter ───────────────────────────────────────────────────────────

class AnomalyHunter:
    """Finds statistical anomalies across all data.

    Three scan modes:
      1. volume_anomalies  — categories with unusual activity spikes
      2. actor_anomalies   — actors behaving differently than historical pattern
      3. convergence       — multiple independent signals pointing same direction
    """

    def __init__(self, engine: Engine):
        self.engine = engine

    def scan_volume_anomalies(self, lookback_days: int = 180) -> list[Anomaly]:
        """Find categories with unusual activity spikes.

        For each snapshot category and signal type: compute rolling mean + stddev
        over *lookback_days*.  Flag any day with volume > ANOMALY_SIGMA above mean.
        """
        anomalies: list[Anomaly] = []

        # --- analytical_snapshots ---
        q = text("""
            SELECT category, snapshot_date, COUNT(*) AS cnt
            FROM analytical_snapshots
            WHERE snapshot_date >= (CURRENT_DATE - :lb * INTERVAL '1 day')
            GROUP BY category, snapshot_date
            ORDER BY category, snapshot_date
        """)
        with self.engine.connect() as conn:
            rows = conn.execute(q, {"lb": lookback_days}).fetchall()

        anomalies.extend(self._detect_spikes(rows, source="analytical_snapshots"))

        # --- signal_data ---
        q2 = text("""
            SELECT signal_type, signal_date, COUNT(*) AS cnt
            FROM signal_data
            WHERE signal_date >= (CURRENT_DATE - :lb * INTERVAL '1 day')
            GROUP BY signal_type, signal_date
            ORDER BY signal_type, signal_date
        """)
        with self.engine.connect() as conn:
            rows2 = conn.execute(q2, {"lb": lookback_days}).fetchall()

        anomalies.extend(self._detect_spikes(rows2, source="signal_data"))

        anomalies.sort(key=lambda a: a.magnitude, reverse=True)
        log.info("hypothesis_engine: found {} volume anomalies", len(anomalies))
        return anomalies

    def scan_actor_anomalies(self, lookback_days: int = 180) -> list[Anomaly]:
        """Find actors behaving differently than their historical pattern.

        Detects:
          - Actors who suddenly appear in new signal categories
          - Actors whose activity volume changed dramatically
        """
        anomalies: list[Anomaly] = []

        # --- new-category appearances ---
        q_new_cats = text("""
            WITH actor_history AS (
                SELECT actor, signal_type,
                       MIN(signal_date) AS first_seen,
                       MAX(signal_date) AS last_seen,
                       COUNT(*) AS total
                FROM signal_data
                WHERE actor IS NOT NULL
                GROUP BY actor, signal_type
            )
            SELECT actor, signal_type, first_seen, total
            FROM actor_history
            WHERE first_seen >= (CURRENT_DATE - :recent * INTERVAL '1 day')
              AND actor IN (
                  SELECT actor FROM signal_data
                  WHERE actor IS NOT NULL
                  GROUP BY actor
                  HAVING MIN(signal_date) < (CURRENT_DATE - :recent * INTERVAL '1 day')
              )
            ORDER BY first_seen DESC
        """)
        with self.engine.connect() as conn:
            for row in conn.execute(q_new_cats, {"recent": 30}):
                anomalies.append(Anomaly(
                    anomaly_type="actor_new_category",
                    entity=row[0],
                    description=(
                        f"Actor '{row[0]}' appeared in signal type '{row[1]}' "
                        f"for the first time on {row[2]} (previously unseen in this category)"
                    ),
                    magnitude=2.0,  # inherently interesting
                    signal_date=row[2],
                    details={
                        "actor": row[0],
                        "new_signal_type": row[1],
                        "first_seen": str(row[2]),
                        "total_in_category": row[3],
                    },
                ))

        # --- volume shift per actor ---
        q_vol = text("""
            WITH monthly AS (
                SELECT actor,
                       DATE_TRUNC('month', signal_date) AS month,
                       COUNT(*) AS cnt
                FROM signal_data
                WHERE actor IS NOT NULL
                  AND signal_date >= (CURRENT_DATE - :lb * INTERVAL '1 day')
                GROUP BY actor, DATE_TRUNC('month', signal_date)
            ),
            stats AS (
                SELECT actor,
                       AVG(cnt) AS avg_cnt,
                       STDDEV_POP(cnt) AS std_cnt
                FROM monthly
                GROUP BY actor
                HAVING COUNT(*) >= 3
            )
            SELECT m.actor, m.month, m.cnt, s.avg_cnt, s.std_cnt
            FROM monthly m
            JOIN stats s ON m.actor = s.actor
            WHERE s.std_cnt > 0
              AND (m.cnt - s.avg_cnt) / s.std_cnt > :sigma
            ORDER BY (m.cnt - s.avg_cnt) / s.std_cnt DESC
        """)
        with self.engine.connect() as conn:
            for row in conn.execute(q_vol, {"lb": lookback_days, "sigma": ANOMALY_SIGMA}):
                sigma_val = (row[2] - row[3]) / row[4] if row[4] > 0 else 0
                anomalies.append(Anomaly(
                    anomaly_type="actor_volume_spike",
                    entity=row[0],
                    description=(
                        f"Actor '{row[0]}' had {row[2]} signals in {row[1].strftime('%Y-%m')}, "
                        f"vs average {row[3]:.1f} ({sigma_val:.1f} sigma)"
                    ),
                    magnitude=round(sigma_val, 2),
                    signal_date=row[1].date() if hasattr(row[1], "date") else row[1],
                    details={
                        "actor": row[0],
                        "month": str(row[1]),
                        "count": row[2],
                        "avg": round(float(row[3]), 2),
                        "std": round(float(row[4]), 2),
                    },
                ))

        anomalies.sort(key=lambda a: a.magnitude, reverse=True)
        log.info("hypothesis_engine: found {} actor anomalies", len(anomalies))
        return anomalies

    def scan_convergence(self, window_days: int = 7) -> list[Anomaly]:
        """Find multiple independent signals pointing in the same direction.

        Groups signals by ticker/entity within a rolling window.
        When CONVERGENCE_MIN_SOURCES or more independent signal types agree
        on direction, that is a convergence event.
        """
        anomalies: list[Anomaly] = []

        q = text("""
            SELECT ticker,
                   direction,
                   COUNT(DISTINCT signal_type) AS n_sources,
                   ARRAY_AGG(DISTINCT signal_type) AS sources,
                   MAX(signal_date) AS latest_date,
                   AVG(magnitude) AS avg_magnitude
            FROM signal_data
            WHERE ticker IS NOT NULL
              AND direction IS NOT NULL
              AND signal_date >= (CURRENT_DATE - :window * INTERVAL '1 day')
            GROUP BY ticker, direction
            HAVING COUNT(DISTINCT signal_type) >= :min_src
            ORDER BY COUNT(DISTINCT signal_type) DESC
        """)

        with self.engine.connect() as conn:
            for row in conn.execute(
                q, {"window": window_days, "min_src": CONVERGENCE_MIN_SOURCES}
            ):
                ticker, direction, n_src, sources, latest, avg_mag = row
                anomalies.append(Anomaly(
                    anomaly_type="convergence",
                    entity=ticker,
                    description=(
                        f"{n_src} independent sources agree: {ticker} → {direction} "
                        f"(sources: {', '.join(sources)})"
                    ),
                    magnitude=float(n_src),
                    signal_date=latest,
                    details={
                        "ticker": ticker,
                        "direction": direction,
                        "n_sources": int(n_src),
                        "sources": list(sources),
                        "avg_magnitude": round(float(avg_mag), 4) if avg_mag else None,
                    },
                ))

        # Also check oracle prediction convergence
        q_oracle = text("""
            SELECT ticker, direction,
                   COUNT(DISTINCT model_name) AS n_models,
                   ARRAY_AGG(DISTINCT model_name) AS models,
                   AVG(confidence) AS avg_conf,
                   MAX(created_at) AS latest
            FROM """ + VISIBLE_ORACLE_PREDICTIONS + """ oracle_predictions
            WHERE created_at >= (NOW() - :window * INTERVAL '1 day')
              AND verdict = 'pending'
              -- Its models repeat one answer per company: not independent sources.
              AND COALESCE(recording_policy, 'legacy') <> 'oracle_breadth_v1'
            GROUP BY ticker, direction
            HAVING COUNT(DISTINCT model_name) >= :min_src
            ORDER BY COUNT(DISTINCT model_name) DESC
        """)
        with self.engine.connect() as conn:
            for row in conn.execute(
                q_oracle, {"window": window_days, "min_src": CONVERGENCE_MIN_SOURCES}
            ):
                ticker, direction, n_models, models, avg_conf, latest = row
                # AVG() over a group in which no model stated a confidence is
                # NULL. `f"{None:.2f}"` and `float(None)` both raise; the
                # convergence is still real, its average confidence is not
                # a number and says so.
                conf_str = (
                    "unstated" if avg_conf is None else f"{float(avg_conf):.2f}"
                )
                anomalies.append(Anomaly(
                    anomaly_type="oracle_convergence",
                    entity=ticker,
                    description=(
                        f"{n_models} prediction models agree: {ticker} → {direction} "
                        f"(avg confidence: {conf_str}, models: {', '.join(models)})"
                    ),
                    magnitude=float(n_models),
                    signal_date=latest.date() if hasattr(latest, "date") else latest,
                    details={
                        "ticker": ticker,
                        "direction": direction,
                        "n_models": int(n_models),
                        "models": list(models),
                        "avg_confidence": (
                            None if avg_conf is None else round(float(avg_conf), 4)
                        ),
                    },
                ))

        anomalies.sort(key=lambda a: a.magnitude, reverse=True)
        log.info("hypothesis_engine: found {} convergence events", len(anomalies))
        return anomalies

    # ── private ──────────────────────────────────────────────────────────

    @staticmethod
    def _detect_spikes(
        rows: list, source: str
    ) -> list[Anomaly]:
        """Given (category, date, count) rows, detect sigma spikes per category."""
        from collections import defaultdict

        by_cat: dict[str, list[tuple[date, float]]] = defaultdict(list)
        for row in rows:
            by_cat[row[0]].append((row[1], float(row[2])))

        anomalies: list[Anomaly] = []
        for cat, series in by_cat.items():
            if len(series) < 5:
                continue
            vals = np.array([v for _, v in series])
            mean = vals.mean()
            std = vals.std()
            if std == 0:
                continue

            for dt, val in series:
                sigma = (val - mean) / std
                if sigma > ANOMALY_SIGMA:
                    anomalies.append(Anomaly(
                        anomaly_type="volume_spike",
                        entity=cat,
                        description=(
                            f"{source} category '{cat}' had {val:.0f} events on {dt}, "
                            f"{sigma:.1f} sigma above mean ({mean:.1f})"
                        ),
                        magnitude=round(sigma, 2),
                        signal_date=dt,
                        details={
                            "category": cat,
                            "source": source,
                            "value": val,
                            "mean": round(float(mean), 2),
                            "std": round(float(std), 2),
                            "sigma": round(sigma, 2),
                        },
                    ))
        return anomalies


# ── Hypothesis Generator ─────────────────────────────────────────────────────

class HypothesisGenerator:
    """Generates testable hypotheses from discovered patterns and anomalies.

    Each hypothesis follows the GRID causation standard:
      - LEVER:        who did what affecting which valve
      - CONDITION:    environmental factor amplifying the lever
      - THESIS:       expected direction, magnitude, timeframe
      - INVALIDATION: what would disprove it
    """

    def __init__(self, engine: Engine):
        self.engine = engine
        self.detector = TemporalPatternDetector(engine)
        self.hunter = AnomalyHunter(engine)

    def generate(
        self,
        patterns: list[dict] | None = None,
        anomalies: list[Anomaly] | None = None,
    ) -> list[Hypothesis]:
        """Create hypotheses from patterns and anomalies.

        If *patterns* or *anomalies* are None, runs the respective scanners.
        """
        if patterns is None:
            patterns = self.detector.discover_patterns()
        if anomalies is None:
            vol_anom = self.hunter.scan_volume_anomalies()
            actor_anom = self.hunter.scan_actor_anomalies()
            convergence = self.hunter.scan_convergence()
            anomalies = vol_anom + actor_anom + convergence

        hypotheses: list[Hypothesis] = []

        # --- From lead-lag patterns ---
        for pat in patterns:
            hyp = self._hypothesis_from_pattern(pat)
            if hyp:
                hypotheses.append(hyp)

        # --- From convergence anomalies ---
        for anom in anomalies:
            if anom.anomaly_type in ("convergence", "oracle_convergence"):
                hyp = self._hypothesis_from_convergence(anom)
                if hyp:
                    hypotheses.append(hyp)

        # --- From volume spikes ---
        for anom in anomalies:
            if anom.anomaly_type == "volume_spike":
                hyp = self._hypothesis_from_volume_spike(anom)
                if hyp:
                    hypotheses.append(hyp)

        # --- From actor shifts ---
        for anom in anomalies:
            if anom.anomaly_type in ("actor_new_category", "actor_volume_spike"):
                hyp = self._hypothesis_from_actor_shift(anom)
                if hyp:
                    hypotheses.append(hyp)

        log.info("hypothesis_engine: generated {} hypotheses", len(hypotheses))
        return hypotheses

    def score_hypothesis(self, hypothesis_id: str) -> dict:
        """Single-row entry point (goal_worker): never issues a verdict.

        A verdict is a declared trial whose FDR is controlled over its batch
        and recorded in the S11 ledger; one row scored alone would be its own
        batch of one. The row is left for :func:`score_due_active_hypotheses`.
        """
        if ACTIVE_HYPOTHESIS_SCORING_HELD:
            return {
                "hypothesis_id": hypothesis_id,
                "outcome": "held",
                "held": True,
                "message": "active hypothesis scoring is held (ACTIVE_HYPOTHESIS_SCORING_HELD)",
            }
        return {
            "hypothesis_id": hypothesis_id,
            "outcome": "deferred",
            "deferred": True,
            "message": "verdicts are issued only by the ledgered batch scorer "
                       "(score_due_active_hypotheses)",
        }

    # ── Kill system ──────────────────────────────────────────────────────

    def _check_kills(
        self,
        h_id: str,
        ptype: str,
        criteria: dict,
        created_at: datetime,
        confidence: float,
        times_tested: int,
        outcome: str,
    ) -> str | None:
        """Check if any kill condition fires. Returns kill reason or None."""
        now = datetime.now(timezone.utc)
        window_days = criteria.get("window_days") or criteria.get("lag_days") or 7

        # Universal: antithesis confirmed?
        with self.engine.connect() as conn:
            pair_id = conn.execute(text(
                "SELECT pair_id FROM discovered_hypotheses WHERE id = :id"
            ), {"id": h_id}).scalar()
            if pair_id:
                anti_status = conn.execute(text(
                    "SELECT status FROM discovered_hypotheses "
                    "WHERE pair_id = :pid AND id != :id"
                ), {"pid": pair_id, "id": h_id}).scalar()
                if anti_status == "confirmed":
                    return "ANTITHESIS_CONFIRMED"

        # Universal: confidence collapsed?
        if times_tested >= MIN_TESTS_FOR_CONFIDENCE_KILL and confidence < CONFIDENCE_KILL_THRESHOLD:
            return "CONFIDENCE_COLLAPSED"

        # Universal: expired? (past 2x window with no resolution)
        if (now - created_at).days > window_days * 2 and outcome == "inconclusive":
            return "EXPIRED"

        # Type-specific kills
        if ptype == "lead_lag" and outcome == "invalidated":
            return "PATTERN_BROKEN"

        if ptype == "convergence":
            if outcome == "invalidated":
                return "WRONG_DIRECTION"
            if (now - created_at).days > window_days and outcome == "inconclusive":
                return "NO_MOVE"

        if ptype == "volume_anomaly":
            if (now - created_at).days > window_days and outcome == "inconclusive":
                return "NO_FOLLOW_THROUGH"

        if ptype == "actor_shift":
            if (now - created_at).days > window_days and outcome == "inconclusive":
                return "ACTOR_RETREATED"

        # Intelligence-informed kills (WHO and WHY awareness)
        try:
            intel_kill = self._check_intelligence_kills(
                h_id, ptype, criteria, created_at, confidence,
            )
            if intel_kill:
                return intel_kill
        except Exception:
            pass

        return None

    def _kill_hypothesis(self, h_id: str, kill_reason: str) -> None:
        """Mark a hypothesis as invalidated with a named kill reason."""
        update = text("""
            UPDATE discovered_hypotheses
            SET status = 'invalidated',
                kill_reason = :reason,
                killed_at = NOW()
            WHERE id = :id
        """)
        with self.engine.begin() as conn:
            conn.execute(update, {"reason": kill_reason, "id": h_id})
        log.info("hypothesis killed: {} — reason: {}", h_id, kill_reason)

    def _write_postmortem(self, h_id: str, kill_reason: str) -> None:
        """Write a postmortem record for a killed hypothesis."""
        q = text("""
            SELECT thesis, confidence, times_tested, times_correct,
                   created_at, pair_id, evidence
            FROM discovered_hypotheses WHERE id = :id
        """)
        with self.engine.connect() as conn:
            row = conn.execute(q, {"id": h_id}).fetchone()

        if row is None:
            return

        thesis_text, conf, tested, correct, created, pair_id, evidence = row
        lifespan = (datetime.now(timezone.utc) - created).days if created else 0

        # Get antithesis text if it exists
        anti_text = None
        if pair_id:
            with self.engine.connect() as conn:
                anti_text = conn.execute(text(
                    "SELECT thesis FROM discovered_hypotheses "
                    "WHERE pair_id = :pid AND id != :id"
                ), {"pid": pair_id, "id": h_id}).scalar()

        insert = text("""
            INSERT INTO hypothesis_postmortems
                (hypothesis_id, kill_reason, evidence, thesis_text,
                 antithesis_text, confidence_at_death, times_tested,
                 times_correct, lifespan_days)
            VALUES
                (:hid, :reason, :evidence, :thesis, :anti,
                 :conf, :tested, :correct, :lifespan)
        """)
        with self.engine.begin() as conn:
            conn.execute(insert, {
                "hid": h_id,
                "reason": kill_reason,
                "evidence": json.dumps(evidence) if not isinstance(evidence, str) else evidence,
                "thesis": thesis_text,
                "anti": anti_text,
                "conf": float(conf) if conf else 0.0,
                "tested": tested or 0,
                "correct": correct or 0,
                "lifespan": lifespan,
            })
        log.info("postmortem written: {} — {}", h_id, kill_reason)

    def _kill_counterpart(self, confirmed_id: str) -> None:
        """When a thesis/antithesis is confirmed, kill its counterpart."""
        with self.engine.connect() as conn:
            row = conn.execute(text(
                "SELECT pair_id, role FROM discovered_hypotheses WHERE id = :id"
            ), {"id": confirmed_id}).fetchone()
        if not row or not row[0]:
            return

        pair_id = row[0]
        with self.engine.connect() as conn:
            counterpart = conn.execute(text(
                "SELECT id, status FROM discovered_hypotheses "
                "WHERE pair_id = :pid AND id != :id AND status = 'active'"
            ), {"pid": pair_id, "id": confirmed_id}).fetchone()

        if counterpart:
            self._kill_hypothesis(counterpart[0], "ANTITHESIS_CONFIRMED")
            self._write_postmortem(counterpart[0], "ANTITHESIS_CONFIRMED")

    def score_all(self) -> dict:
        """Score every matured active hypothesis as one ledgered batch."""
        result = score_due_active_hypotheses(self.engine, batch_size=10000, max_runtime_s=3600)
        log.info("hypothesis_engine: score_all {}", result.get("verdicts") or result)
        return result

    def auto_discover(self) -> list[dict]:
        """Generator v2: declare the baseline hypothesis of every recent Sleuth
        intersection lead that has none (``intersection_baseline``).

        The v1 pipeline (detect -> hunt -> generate -> store, then a full
        scoring batch) is retired from this path. Of its 3,624 ledgered trials
        (2026-11-07), 2,988 were GRID telemetry (``snap:*`` lead-lags, volume
        watches on ``analytical_snapshots``), 42 untestable, and all 594 tested
        convergence trials failed; convergence counted signal types and oracle
        model clones as independent sources. Lead-lag on ``sig:*`` activity
        counts names no market outcome, so v2 writes only ticker-move tests,
        scored by the crowd-ranked trial scorer. Scoring is Hermes' 30-minute
        tick, not this call. The v1 detectors stay for the CLI scans.
        """
        from intelligence.sleuth_intersections import (
            BASELINE_CATCHUP_DAYS,
            declare_missing_baselines,
        )

        ensure_tables(self.engine)
        since = datetime.now(timezone.utc) - timedelta(days=BASELINE_CATCHUP_DAYS)
        ids = declare_missing_baselines(self.engine, since=since)
        log.info("hypothesis_engine: generator v2 declared {} baselines", len(ids))
        return [{"id": i, "pattern_type": "intersection_baseline"} for i in ids]

    # ── private: hypothesis builders ─────────────────────────────────────

    def _hypothesis_from_pattern(self, pat: dict) -> Hypothesis | None:
        """Build a hypothesis from a lead-lag pattern."""
        sig_a = pat.get("signal_a", "")
        sig_b = pat.get("signal_b", "")
        lag = pat.get("best_lag", 0)
        corr = pat.get("correlation", 0)
        direction = "increases" if corr > 0 else "decreases"

        thesis = (
            f"When {sig_a} activity spikes, {sig_b} activity {direction} "
            f"within {lag} days (r={corr:.3f}, p={pat.get('p_value', 1):.4f})"
        )

        return Hypothesis(
            id=self._make_id(thesis),
            thesis=thesis,
            pattern_type="lead_lag",
            evidence=[{
                "signal_a": sig_a,
                "signal_b": sig_b,
                "lag_days": lag,
                "correlation": corr,
                "p_value": pat.get("p_value"),
                "n_observations": pat.get("n_observations"),
            }],
            test_criteria={
                "watch_signal": sig_a,
                "expect_signal": sig_b,
                "lag_days": lag,
                "expected_direction": direction,
            },
            invalidation=(
                f"If {sig_a} spikes 3+ times and {sig_b} does NOT {direction} "
                f"within {lag} days on any occasion, the pattern is broken"
            ),
            confidence=min(0.3 + abs(corr) * 0.4, 0.8),  # Corr-scaled prior
        )

    def _hypothesis_from_convergence(self, anom: Anomaly) -> Hypothesis | None:
        """Build a hypothesis from a convergence anomaly."""
        d = anom.details
        ticker = d.get("ticker", anom.entity)
        direction = d.get("direction", "unknown")
        n_src = d.get("n_sources") or d.get("n_models", 0)
        sources = d.get("sources") or d.get("models", [])

        thesis = (
            f"CONVERGENCE: {n_src} independent sources agree {ticker} is heading "
            f"{direction}. Sources: {', '.join(sources[:5])}. "
            f"Multi-source agreement historically precedes significant moves."
        )

        return Hypothesis(
            id=self._make_id(thesis),
            thesis=thesis,
            pattern_type="convergence",
            evidence=[{
                "type": anom.anomaly_type,
                "ticker": ticker,
                "direction": direction,
                "n_sources": n_src,
                "sources": sources,
                "date": str(anom.signal_date),
            }],
            test_criteria={
                "ticker": ticker,
                "expected_direction": direction,
                "window_days": 14,
                "min_move_pct": 2.0,
            },
            invalidation=(
                f"If {ticker} moves opposite to {direction} by >2% within 14 days, "
                f"the convergence signal failed"
            ),
            confidence=min(0.4 + n_src * 0.08, 0.85),
        )

    def _hypothesis_from_volume_spike(self, anom: Anomaly) -> Hypothesis | None:
        """Build a hypothesis from a volume spike anomaly."""
        d = anom.details
        cat = d.get("category", anom.entity)
        sigma = d.get("sigma", anom.magnitude)

        if sigma < ANOMALY_SIGMA:
            return None

        thesis = (
            f"VOLUME ANOMALY: {cat} activity spiked to {sigma:.1f} sigma above "
            f"historical mean on {anom.signal_date}. Unusual {cat} activity "
            f"may precede a significant move in related instruments."
        )

        return Hypothesis(
            id=self._make_id(thesis),
            thesis=thesis,
            pattern_type="volume_anomaly",
            evidence=[{
                "category": cat,
                "date": str(anom.signal_date),
                "sigma": sigma,
                "value": d.get("value"),
                "mean": d.get("mean"),
            }],
            test_criteria={
                "watch_category": cat,
                "window_days": 30,
                "look_for": "price_move_or_follow_on_activity",
            },
            invalidation=(
                f"If the {cat} spike was noise (no follow-on activity or price "
                f"impact within 30 days), downgrade"
            ),
            confidence=min(0.2 + sigma * 0.05, 0.6),
        )

    def _hypothesis_from_actor_shift(self, anom: Anomaly) -> Hypothesis | None:
        """Build a hypothesis from an actor behaviour change."""
        d = anom.details
        actor = d.get("actor", anom.entity)

        if anom.anomaly_type == "actor_new_category":
            new_type = d.get("new_signal_type", "unknown")
            thesis = (
                f"ACTOR SHIFT: '{actor}' appeared in signal category '{new_type}' "
                f"for the first time. When established actors enter new domains, "
                f"it often signals strategic repositioning ahead of a catalyst."
            )
            invalidation = (
                f"If '{actor}' does not persist in '{new_type}' (no further "
                f"signals within 60 days), this was noise"
            )
        else:
            thesis = (
                f"ACTOR VOLUME SHIFT: '{actor}' dramatically increased activity "
                f"({anom.magnitude:.1f} sigma above normal). Sudden changes in "
                f"actor behaviour may indicate awareness of upcoming events."
            )
            invalidation = (
                f"If '{actor}' activity normalises without any related market "
                f"event within 45 days, this was noise"
            )

        return Hypothesis(
            id=self._make_id(thesis),
            thesis=thesis,
            pattern_type="actor_shift",
            evidence=[{
                "actor": actor,
                "anomaly_type": anom.anomaly_type,
                "date": str(anom.signal_date),
                "magnitude": anom.magnitude,
                "details": d,
            }],
            test_criteria={
                "watch_actor": actor,
                "window_days": 45,
                "look_for": "follow_on_activity_or_market_move",
            },
            invalidation=invalidation,
            confidence=min(0.2 + anom.magnitude * 0.05, 0.55),
        )

    # ── private: scoring evaluation ──────────────────────────────────────

    def _evaluate_criteria(self, criteria: dict, created_at: datetime) -> str:
        """Evaluate test criteria against actual data.

        Returns 'confirmed', 'invalidated', or 'inconclusive'.
        """
        try:
            # --- convergence / ticker-based criteria ---
            ticker = criteria.get("ticker")
            if ticker and criteria.get("expected_direction"):
                return self._check_ticker_move(
                    ticker,
                    criteria["expected_direction"],
                    created_at,
                    criteria.get("window_days", 14),
                    criteria.get("min_move_pct", 2.0),
                )

            # --- lead-lag pattern criteria ---
            watch = criteria.get("watch_signal")
            expect = criteria.get("expect_signal")
            if watch and expect:
                return self._check_lead_lag_recurrence(
                    watch, expect,
                    criteria.get("lag_days", 7),
                    criteria.get("expected_direction", "increases"),
                    created_at,
                )

            # --- actor / category watch ---
            if criteria.get("watch_actor") or criteria.get("watch_category"):
                return self._check_follow_on_activity(criteria, created_at)
        except SAProgrammingError as e:
            log.warning("hypothesis scoring: evaluate_criteria failed (missing table?): {}", e)

        return "inconclusive"

    @staticmethod
    def _normalize_direction(direction: str) -> str:
        """Map the various direction vocabularies produced across the pipeline
        to a canonical {"up", "down", "neutral", "ambiguous"} space.

        The producer side writes direction labels in several dialects:
        - ``_hypothesis_from_convergence`` reads ``anomaly.direction`` which is
          typically ``"CALL"``/``"PUT"``/``"opposite"``/``"neutral"`` from the
          options/convergence detector.
        - ``_hypothesis_from_lead_lag`` writes ``"increases"``/``"decreases"``.
        - Some upstream callers also pass ``"bullish"``/``"bearish"``/``"long"``/``"short"``.

        Before this normalization, ``_check_ticker_move`` only matched
        ``("bullish","up")`` and ``("bearish","down")``, so every convergence
        hypothesis (~4,000 in the last 14 days) silently fell through the
        if-ladder and returned ``"inconclusive"`` regardless of how big the
        actual move was. The boost calibration log, the lever_pullers_density
        eval, and the auto_improve STAR/NET-MISLEADING advisory all degenerated
        into all-INCONCLUSIVE noise as a result.
        """
        d = (direction or "").strip().lower()
        if d in ("up", "bullish", "long", "call", "increase", "increases", "rising"):
            return "up"
        if d in ("down", "bearish", "short", "put", "decrease", "decreases", "falling"):
            return "down"
        if d in ("neutral", "flat", "sideways"):
            return "neutral"
        # "opposite", "unknown", "" and anything else we don't recognize
        return "ambiguous"

    def _check_ticker_move(
        self,
        ticker: str,
        direction: str,
        since: datetime,
        window_days: int,
        min_move_pct: float,
    ) -> str:
        """Check if a ticker moved in the expected direction since hypothesis creation."""
        norm = self._normalize_direction(direction)
        if norm in ("neutral", "ambiguous"):
            # No directional bet to evaluate — record the boost but don't
            # pretend we have a signal. Calibration ignores these by design.
            return "inconclusive"

        q = text("""
            SELECT actual_move_pct, direction AS pred_dir
            FROM """ + VISIBLE_ORACLE_PREDICTIONS + """ oracle_predictions
            WHERE ticker = :ticker
              AND scored_at IS NOT NULL
              AND created_at >= :since
              AND created_at <= :until
            ORDER BY scored_at DESC
            LIMIT 5
        """)
        until = since + timedelta(days=window_days)
        try:
            with self.engine.connect() as conn:
                rows = conn.execute(q, {
                    "ticker": ticker,
                    "since": since,
                    "until": until,
                }).fetchall()
        except SAProgrammingError:
            # Table may not exist yet — graceful degradation
            return "inconclusive"

        if not rows:
            return "inconclusive"

        for row in rows:
            move = row[0]
            if move is None:
                continue
            if norm == "up" and move > min_move_pct:
                return "confirmed"
            if norm == "down" and move < -min_move_pct:
                return "confirmed"
            if norm == "up" and move < -min_move_pct:
                return "invalidated"
            if norm == "down" and move > min_move_pct:
                return "invalidated"

        return "inconclusive"

    def _check_lead_lag_recurrence(
        self,
        watch_signal: str,
        expect_signal: str,
        lag_days: int,
        direction: str,
        since: datetime,
    ) -> str:
        """Re-check a lead-lag pattern since hypothesis creation."""
        result = self.detector.scan_lead_lag(watch_signal, expect_signal, max_lag_days=lag_days + 5)
        if result["best_lag"] is None:
            return "inconclusive"

        if result["p_value"] < SIGNIFICANCE_THRESHOLD:
            actual_dir = "increases" if result["correlation"] > 0 else "decreases"
            if actual_dir == direction:
                return "confirmed"
            return "invalidated"
        return "inconclusive"

    def _check_follow_on_activity(self, criteria: dict, since: datetime) -> str:
        """Check if follow-on activity occurred for actor/category watches."""
        actor = criteria.get("watch_actor")
        category = criteria.get("watch_category")
        window = criteria.get("window_days", 45)

        if actor:
            q = text("""
                SELECT COUNT(*) FROM signal_data
                WHERE actor = :actor
                  AND signal_date >= CAST(:since AS date)
                  AND signal_date <= (CAST(:since AS date) + :window * INTERVAL '1 day')
            """)
            with self.engine.connect() as conn:
                cnt = conn.execute(q, {
                    "actor": actor, "since": since, "window": window
                }).scalar()
            return "confirmed" if cnt and cnt > 3 else "inconclusive"

        if category:
            q = text("""
                SELECT COUNT(*) FROM analytical_snapshots
                WHERE category = :cat
                  AND snapshot_date >= CAST(:since AS date)
                  AND snapshot_date <= (CAST(:since AS date) + :window * INTERVAL '1 day')
            """)
            with self.engine.connect() as conn:
                cnt = conn.execute(q, {
                    "cat": category, "since": since, "window": window
                }).scalar()
            return "confirmed" if cnt and cnt > 5 else "inconclusive"

        return "inconclusive"

    # ── private: intelligence-informed scoring ───────────────────────────

    def _get_calibrated_multiplier(self, source: str, ptype: str, direction: str) -> tuple[float, float]:
        """Get calibrated boost/penalty multipliers from historical scoring data.

        Returns (boost_when_aligned, penalty_when_opposed).
        Falls back to defaults if insufficient data (<10 scored events).

        The calibration logic: for each boost_source × pattern_type, compute
        the hit rate (outcome=confirmed) when boost was applied. If the hit rate
        is higher than baseline, increase the multiplier. If lower, decrease it.
        """
        defaults = {
            "lever_pullers":     (1.15, 0.75),
            "trust_scorer":      (1.10, 0.95),
            "causation":         (1.20, 1.00),
            "forensics":         (1.10, 0.85),
            "cross_reference":   (1.10, 0.90),
        }
        default_boost, default_penalty = defaults.get(source, (1.0, 1.0))

        try:
            with self.engine.connect() as conn:
                rows = conn.execute(text("""
                    SELECT outcome, boost_value, COUNT(*) as cnt
                    FROM hypothesis_boost_log
                    WHERE boost_source = :src AND pattern_type = :ptype
                    GROUP BY outcome, boost_value
                """), {"src": source, "ptype": ptype}).fetchall()

            if not rows:
                return default_boost, default_penalty

            total = sum(r.cnt for r in rows)
            if total < 10:
                return default_boost, default_penalty

            # Compute hit rate for boosts (>1.0) vs penalties (<1.0)
            boost_hits = sum(r.cnt for r in rows if r.boost_value > 1.0 and r.outcome == "confirmed")
            boost_total = sum(r.cnt for r in rows if r.boost_value > 1.0)
            penalty_hits = sum(r.cnt for r in rows if r.boost_value < 1.0 and r.outcome == "invalidated")
            penalty_total = sum(r.cnt for r in rows if r.boost_value < 1.0)

            # Baseline: overall hit rate
            confirmed_total = sum(r.cnt for r in rows if r.outcome == "confirmed")
            baseline = confirmed_total / total if total > 0 else 0.5

            # Calibrate boost: scale default by (actual_hit_rate / baseline)
            if boost_total >= 5 and baseline > 0:
                boost_hit_rate = boost_hits / boost_total
                calibration = boost_hit_rate / baseline
                calibrated_boost = 1.0 + (default_boost - 1.0) * min(calibration, 2.0)
                calibrated_boost = max(1.01, min(calibrated_boost, 1.5))
            else:
                calibrated_boost = default_boost

            # Calibrate penalty: scale default by (actual_correct_kill_rate)
            if penalty_total >= 5:
                penalty_correct_rate = penalty_hits / penalty_total
                # If penalties are correctly identifying failures, strengthen them
                calibrated_penalty = 1.0 - (1.0 - default_penalty) * min(penalty_correct_rate * 2, 2.0)
                calibrated_penalty = max(0.5, min(calibrated_penalty, 0.99))
            else:
                calibrated_penalty = default_penalty

            log.debug(
                "calibrated multipliers for {}/{}: boost={:.3f} (default={:.3f}), "
                "penalty={:.3f} (default={:.3f}), n={}",
                source, ptype, calibrated_boost, default_boost,
                calibrated_penalty, default_penalty, total,
            )
            return calibrated_boost, calibrated_penalty

        except Exception:
            return default_boost, default_penalty

    def _log_boost(self, h_id: str, ptype: str, source: str, value: float) -> None:
        """Log a boost event for later calibration. Outcome filled in when scored."""
        try:
            with self.engine.begin() as conn:
                conn.execute(text("""
                    INSERT INTO hypothesis_boost_log
                        (hypothesis_id, pattern_type, boost_source, boost_value)
                    VALUES (:hid, :ptype, :src, :val)
                """), {"hid": h_id, "ptype": ptype, "src": source, "val": value})
        except Exception:
            pass

    def _update_boost_outcomes(self, h_id: str, outcome: str) -> None:
        """Backfill outcome on all boost log entries for this hypothesis."""
        try:
            with self.engine.begin() as conn:
                conn.execute(text("""
                    UPDATE hypothesis_boost_log
                    SET outcome = :outcome
                    WHERE hypothesis_id = :hid AND outcome IS NULL
                """), {"outcome": outcome, "hid": h_id})
        except Exception:
            pass

    def _get_intelligence_boost(
        self,
        h_id: str,
        criteria: dict,
        ptype: str,
        outcome: str,
    ) -> float:
        """Return a confidence multiplier based on intelligence module context.

        Uses calibrated multipliers when sufficient historical data exists,
        falls back to defaults otherwise. Logs every boost for future calibration.

        > 1.0 means intelligence supports the hypothesis (boost confidence)
        < 1.0 means intelligence contradicts it (penalize confidence)
        = 1.0 means no intelligence signal (neutral)
        """
        boost = 1.0
        ticker = criteria.get("ticker")
        actor = criteria.get("watch_actor")

        # 1. Lever puller alignment (convergence / ticker hypotheses)
        if ticker:
            try:
                from intelligence.lever_pullers import get_lever_context_for_ticker
                cal_boost, cal_penalty = self._get_calibrated_multiplier("lever_pullers", ptype, criteria.get("expected_direction", ""))
                ctx = get_lever_context_for_ticker(self.engine, ticker)
                active = ctx.get("active_pullers", [])
                if active:
                    expected = criteria.get("expected_direction", "")
                    aligned = sum(
                        1 for p in active
                        if p.get("direction", "").lower() in (expected.lower(),)
                    )
                    opposed = sum(
                        1 for p in active
                        if p.get("direction", "")
                        and p.get("direction", "").lower() not in (expected.lower(), "neutral")
                    )
                    if aligned > opposed:
                        boost *= cal_boost
                        self._log_boost(h_id, ptype, "lever_pullers", cal_boost)
                    elif opposed > aligned and opposed >= 2:
                        boost *= cal_penalty
                        self._log_boost(h_id, ptype, "lever_pullers", cal_penalty)
            except Exception as exc:
                log.debug("intelligence boost: lever_pullers failed: {}", exc)

        # 2. Trust score of underlying signals
        if actor:
            try:
                from intelligence.trust_scorer import get_trusted_sources
                cal_boost, cal_penalty = self._get_calibrated_multiplier("trust_scorer", ptype, "")
                trusted = get_trusted_sources(self.engine, min_signals=3, min_trust=0.5)
                trusted_ids = {s.source_id for s in trusted}
                if actor in trusted_ids:
                    boost *= cal_boost
                    self._log_boost(h_id, ptype, "trust_scorer", cal_boost)
                elif trusted:
                    boost *= cal_penalty
                    self._log_boost(h_id, ptype, "trust_scorer", cal_penalty)
            except Exception as exc:
                log.debug("intelligence boost: trust_scorer failed: {}", exc)

        # 3. Causation backing (does the hypothesis have a known root cause?)
        if ticker and actor:
            try:
                from intelligence.causation_scoring import find_causes
                cal_boost, _ = self._get_calibrated_multiplier("causation", ptype, "")
                causes = find_causes(
                    self.engine, actor, "SIGNAL", ticker,
                    criteria.get("action_date", datetime.now(timezone.utc).date().isoformat()),
                )
                if causes and causes[0].probability > 0.5:
                    # Scale boost by causation probability (granular, not binary)
                    scaled = 1.0 + (cal_boost - 1.0) * causes[0].probability
                    boost *= scaled
                    self._log_boost(h_id, ptype, "causation", scaled)
                elif causes and causes[0].probability > 0.3:
                    scaled = 1.0 + (cal_boost - 1.0) * causes[0].probability * 0.5
                    boost *= scaled
                    self._log_boost(h_id, ptype, "causation", scaled)
            except Exception as exc:
                log.debug("intelligence boost: causation_scoring failed: {}", exc)

        # 4. Forensic validation (do past price moves align with hypothesis?)
        if ticker and ptype == "convergence":
            try:
                from intelligence.forensics import find_significant_moves
                cal_boost, cal_penalty = self._get_calibrated_multiplier("forensics", ptype, "")
                expected_dir = criteria.get("expected_direction", "")
                moves = find_significant_moves(self.engine, ticker, days=30, threshold=0.02)
                if moves:
                    aligned_moves = sum(
                        1 for m in moves
                        if (expected_dir in ("bullish", "up") and m.get("change_pct", 0) > 0)
                        or (expected_dir in ("bearish", "down") and m.get("change_pct", 0) < 0)
                    )
                    opposed_moves = len(moves) - aligned_moves
                    total_moves = len(moves)
                    if aligned_moves > opposed_moves * 2:
                        # Scale by conviction: how dominant is the alignment?
                        ratio = aligned_moves / total_moves if total_moves else 0
                        scaled = 1.0 + (cal_boost - 1.0) * ratio
                        boost *= scaled
                        self._log_boost(h_id, ptype, "forensics", scaled)
                    elif opposed_moves > aligned_moves * 2:
                        ratio = opposed_moves / total_moves if total_moves else 0
                        scaled = 1.0 - (1.0 - cal_penalty) * ratio
                        boost *= scaled
                        self._log_boost(h_id, ptype, "forensics", scaled)
            except Exception as exc:
                log.debug("intelligence boost: forensics failed: {}", exc)

        # 5. Cross-reference reality check (macro hypotheses)
        if ptype in ("convergence", "volume_anomaly"):
            try:
                from intelligence.cross_reference import run_all_checks
                cal_boost, cal_penalty = self._get_calibrated_multiplier("cross_reference", ptype, "")
                report = run_all_checks(self.engine, skip_narrative=True)
                if report and report.red_flags:
                    expected_dir = criteria.get("expected_direction", "")
                    n_flags = len(report.red_flags)
                    # Scale by severity: more flags = stronger signal
                    severity = min(n_flags / 5.0, 1.0)  # normalize to 0-1
                    if n_flags >= 2:
                        if expected_dir in ("bearish", "down"):
                            scaled = 1.0 + (cal_boost - 1.0) * severity
                            boost *= scaled
                            self._log_boost(h_id, ptype, "cross_reference", scaled)
                        elif expected_dir in ("bullish", "up"):
                            scaled = 1.0 - (1.0 - cal_penalty) * severity
                            boost *= scaled
                            self._log_boost(h_id, ptype, "cross_reference", scaled)
            except Exception as exc:
                log.debug("intelligence boost: cross_reference failed: {}", exc)

        return round(boost, 3)

    def _check_intelligence_kills(
        self,
        h_id: str,
        ptype: str,
        criteria: dict,
        created_at: datetime,
        confidence: float,
    ) -> str | None:
        """Check intelligence-informed kill conditions.

        These kills require awareness of WHO (lever pullers) and WHY (causation),
        not just statistical pattern data.
        """
        ticker = criteria.get("ticker")

        # 1. LEVER_DIVERGED: For convergence hypotheses, check if lever pullers
        #    have shifted direction opposite to hypothesis
        if ptype == "convergence" and ticker:
            try:
                from intelligence.lever_pullers import get_lever_context_for_ticker
                ctx = get_lever_context_for_ticker(self.engine, ticker)
                active = ctx.get("active_pullers", [])
                if len(active) >= 2:
                    expected = criteria.get("expected_direction", "")
                    opposed = sum(
                        1 for p in active
                        if p.get("direction", "")
                        and p.get("direction", "").lower() not in (expected.lower(), "neutral", "")
                    )
                    if opposed >= 3:
                        return "LEVER_DIVERGED"
            except Exception as exc:
                log.debug(
                    "hypothesis_engine: LEVER_DIVERGED check failed for "
                    "ticker={t}: {e}",
                    t=ticker, e=exc,
                )

        # 2. FORENSIC_CONTRADICTION: Price moved hard opposite to hypothesis
        if ptype == "convergence" and ticker:
            try:
                from intelligence.forensics import find_significant_moves
                expected_dir = criteria.get("expected_direction", "")
                moves = find_significant_moves(self.engine, ticker, days=14, threshold=0.03)
                if moves:
                    opposed_big = [
                        m for m in moves
                        if (expected_dir in ("bullish", "up") and m.get("change_pct", 0) < -0.05)
                        or (expected_dir in ("bearish", "down") and m.get("change_pct", 0) > 0.05)
                    ]
                    if len(opposed_big) >= 2:
                        return "WRONG_DIRECTION"  # Use existing kill, backed by forensic evidence
            except Exception as exc:
                log.debug(
                    "hypothesis_engine: FORENSIC_CONTRADICTION check failed "
                    "for ticker={t}: {e}",
                    t=ticker, e=exc,
                )

        # 3. TRUST_COLLAPSED: Signal sources that generated this hypothesis
        #    have lost credibility
        actor = criteria.get("watch_actor")
        if actor:
            try:
                from intelligence.trust_scorer import get_trusted_sources
                trusted = get_trusted_sources(self.engine, min_signals=3, min_trust=0.3)
                {s.source_id for s in trusted}
                # Check all sources — if none are trusted anymore, kill
                all_sources = get_trusted_sources(self.engine, min_signals=1, min_trust=0.0)
                actor_source = next(
                    (s for s in all_sources if s.source_id == actor), None
                )
                if actor_source and actor_source.trust_score < 0.15:
                    return "TRUST_COLLAPSED"
            except Exception as exc:
                log.debug(
                    "hypothesis_engine: TRUST_COLLAPSED check failed for "
                    "actor={a}: {e}",
                    a=actor, e=exc,
                )

        return None

    # ── private: storage ─────────────────────────────────────────────────

    def _store_hypothesis(self, hyp: Hypothesis) -> bool:
        """Upsert a hypothesis into discovered_hypotheses. Returns True if inserted."""
        import re

        # Sanitize numpy repr artifacts (e.g. "np.float64(0.85)") from generated text
        def _clean(s: str) -> str:
            return re.sub(r"np\.float64\(([^)]+)\)", r"\1", s) if s else s

        role = getattr(hyp, "_role", "thesis")
        pair_id = getattr(hyp, "_pair_id", hyp.id if role == "thesis" else None)

        upsert = text("""
            INSERT INTO discovered_hypotheses
                (id, thesis, pattern_type, evidence, test_criteria,
                 invalidation, confidence, status, role, pair_id)
            VALUES
                (:id, :thesis, :ptype, :evidence, :criteria,
                 :inv, :conf, :status, :role, :pair_id)
            ON CONFLICT (id) DO NOTHING
        """)
        with self.engine.begin() as conn:
            result = conn.execute(upsert, {
                "id": hyp.id,
                "thesis": _clean(hyp.thesis),
                "ptype": hyp.pattern_type,
                "evidence": json.dumps(hyp.evidence),
                "criteria": json.dumps(hyp.test_criteria),
                "inv": _clean(hyp.invalidation),
                "conf": float(hyp.confidence),
                "status": hyp.status,
                "role": role,
                "pair_id": pair_id,
            })
        inserted = result.rowcount > 0

        # Auto-generate antithesis for new theses
        if inserted and role == "thesis":
            anti = self._make_antithesis(hyp)
            if anti:
                anti._role = "antithesis"
                anti._pair_id = hyp.id
                self._store_hypothesis(anti)

        return inserted

    @staticmethod
    def _make_id(thesis: str) -> str:
        """Deterministic ID from thesis text (deduplicates identical hypotheses)."""
        return "hyp_" + hashlib.sha256(thesis.encode()).hexdigest()[:16]

    def _make_antithesis(self, hyp: Hypothesis) -> Hypothesis | None:
        """Generate the inverse hypothesis for a given thesis."""
        anti_id = hyp.id + "_anti"
        ptype = hyp.pattern_type
        criteria = dict(hyp.test_criteria)

        if ptype == "lead_lag":
            direction = criteria.get("expected_direction", "increases")
            anti_dir = "decreases" if direction == "increases" else "increases"
            sig_a = criteria.get("watch_signal", "?")
            sig_b = criteria.get("expect_signal", "?")
            lag = criteria.get("lag_days", 7)
            anti_thesis = (
                f"ANTITHESIS: When {sig_a} spikes, {sig_b} does NOT {direction} "
                f"within {lag} days — the lead-lag pattern is noise"
            )
            criteria["expected_direction"] = anti_dir

        elif ptype == "convergence":
            ticker = criteria.get("ticker", "?")
            direction = criteria.get("expected_direction", "unknown")
            flip = {"bullish": "bearish", "bearish": "bullish",
                    "up": "down", "down": "up"}.get(direction, "opposite")
            anti_thesis = (
                f"ANTITHESIS: Despite source convergence, {ticker} moves {flip} "
                f"— convergence signal was misleading"
            )
            criteria["expected_direction"] = flip

        elif ptype == "volume_anomaly":
            cat = criteria.get("watch_category", "?")
            anti_thesis = (
                f"ANTITHESIS: {cat} volume spike was noise — no follow-on "
                f"activity or price impact materialised"
            )
            criteria["expect_no_activity"] = True

        elif ptype == "actor_shift":
            actor = criteria.get("watch_actor", "?")
            anti_thesis = (
                f"ANTITHESIS: '{actor}' new domain appearance was transient "
                f"noise — no persistence or market impact"
            )
            criteria["expect_no_activity"] = True

        else:
            return None

        return Hypothesis(
            id=anti_id,
            thesis=anti_thesis,
            pattern_type=ptype,
            evidence=hyp.evidence,
            test_criteria=criteria,
            invalidation=f"Original thesis confirmed: {hyp.thesis[:120]}",
            confidence=1.0 - hyp.confidence,
            status="active",
        )


# ── Retained-trial report (no pruning) ────────────────────────────────────────

def cleanup_hypotheses(engine: Engine, dry_run: bool = False) -> dict:
    """Report the dead hypotheses the old weekly prune would have deleted.

    Nothing is deleted. Until 2026-11-06 this removed expired/invalidated
    ``discovered_hypotheses`` older than 90 days and FAILED/KILLED
    ``hypothesis_registry`` rows older than 180 days. A dead hypothesis is
    still a trial: deleting it shrinks the trial count the overfitting gate
    (CPCV/PBO/deflated Sharpe) deflates by, so whatever survived looks more
    significant than it is. Dead rows keep their terminal status and stay.

    ``dry_run`` is accepted for the existing callers and changes nothing.
    Returns the counts of dead rows past the old age cut-offs, retained.
    """
    with engine.connect() as conn:
        expired = conn.execute(text(
            "SELECT count(*) FROM discovered_hypotheses "
            "WHERE status IN ('expired', 'invalidated') "
            "AND created_at < now() - INTERVAL '90 days'"
        )).scalar() or 0

        failed = conn.execute(text(
            "SELECT count(*) FROM hypothesis_registry "
            "WHERE state IN ('FAILED', 'KILLED') "
            "AND created_at < now() - INTERVAL '180 days'"
        )).scalar() or 0

    results = {"discovered_expired": int(expired), "registry_failed": int(failed)}
    log.info("Hypothesis trial ledger retained (nothing deleted): {r}", r=results)
    return results


# ── Periodic batch scoring of overdue active hypotheses ─────────────────────


def score_due_active_hypotheses(
    engine: Engine,
    batch_size: int = 200,
    max_runtime_s: int = 600,
) -> dict:
    """Score every matured active hypothesis as one ledgered batch (v2).

    Delegates to :func:`intelligence.hypothesis_trials.score_batch` under the
    S11 trial ledger's file lock: each matured hypothesis gets one point-in-time
    holdout look, GRID telemetry is ineligible, BH runs over the batch, and the
    batch is appended to the ledger before any row changes. ``batch_size``
    caps the trials declared; every active row is scanned oldest first, so rows
    still pending (they stay active) never use up the batch. ``max_runtime_s``
    stops the scan early, and the trials planned so far still form the batch.

    Wired into the hermes operator at a 30-minute cadence (see
    ``scripts/hermes_operator.py``). Writes nothing while
    ``ACTIVE_HYPOTHESIS_SCORING_HELD`` is set or the ledger is not configured.
    """
    if batch_size <= 0:
        raise ValueError(f"batch_size must be positive, got {batch_size}")
    if max_runtime_s <= 0:
        raise ValueError(f"max_runtime_s must be positive, got {max_runtime_s}")

    counts: dict[str, Any] = {
        "scanned": 0,
        "scored": 0,
        "confirmed": 0,
        "invalidated": 0,
        "expired": 0,
        "pending": 0,
        "errors": 0,
        "timed_out": False,
        "batch_size": batch_size,
        "max_runtime_s": max_runtime_s,
    }
    if ACTIVE_HYPOTHESIS_SCORING_HELD:
        counts["held"] = True
        log.info("score_due_active_hypotheses: held (ACTIVE_HYPOTHESIS_SCORING_HELD)")
        return counts

    from intelligence import hypothesis_trials

    start = time.monotonic()
    try:
        with hypothesis_trials.open_trial_ledger() as ledger:
            result = hypothesis_trials.score_batch(
                engine, ledger=ledger, max_trials=batch_size, max_runtime_s=max_runtime_s,
            )
    except hypothesis_trials.TrialLedgerNotConfigured as exc:
        counts["errors"] += 1
        counts["error"] = str(exc)
        log.warning("score_due_active_hypotheses: {e}", e=str(exc))
        return counts
    except Exception as exc:
        counts["errors"] += 1
        counts["error"] = str(exc)
        log.warning("score_due_active_hypotheses: batch failed: {e}", e=str(exc))
        return counts

    verdicts = result.get("verdicts") or {}
    counts.update({
        "scanned": result.get("scanned", 0),
        "scored": result.get("declared", 0),
        "confirmed": verdicts.get("confirmed", 0),
        "invalidated": verdicts.get("invalidated", 0),
        "expired": verdicts.get("expired", 0),
        "pending": result.get("pending", 0),
        "timed_out": bool(result.get("timed_out")),
        "capped": bool(result.get("capped")),
        "scorer_version": result.get("scorer_version"),
        "record_sha256": result.get("record_sha256"),
        "applied": result.get("applied"),
        "replayed": result.get("replayed"),
        "ledger": result.get("ledger"),
        "runtime_s": round(time.monotonic() - start, 2),
    })
    log.info(
        "score_due_active_hypotheses: declared={s} confirmed={c} invalidated={i} "
        "expired={x} pending={p} runtime={r}s",
        s=counts["scored"], c=counts["confirmed"], i=counts["invalidated"],
        x=counts["expired"], p=counts["pending"], r=counts["runtime_s"],
    )
    return counts


# ── Stats ────────────────────────────────────────────────────────────────────

def get_stats(engine: Engine) -> dict:
    """Return summary statistics for the hypothesis engine.

    ``confirmed`` / ``invalidated`` and the test totals count only ledgered v2
    trial verdicts (``scoring_version IS NOT NULL``). v1 verdicts (no trial
    ledger, FDR or holdout) are reported separately as ``legacy_v1_unsound``.
    """
    q = text("""
        SELECT
            COUNT(*) AS total,
            COUNT(*) FILTER (WHERE status = 'active') AS active,
            COUNT(*) FILTER (WHERE status = 'confirmed' AND scoring_version IS NOT NULL) AS confirmed,
            COUNT(*) FILTER (WHERE status = 'invalidated' AND scoring_version IS NOT NULL) AS invalidated,
            COUNT(*) FILTER (WHERE status = 'expired') AS expired,
            AVG(confidence) AS avg_confidence,
            AVG(confidence) FILTER (WHERE status = 'active') AS avg_active_confidence,
            SUM(times_tested) FILTER (WHERE scoring_version IS NOT NULL) AS total_tests,
            SUM(times_correct) FILTER (WHERE scoring_version IS NOT NULL) AS total_correct,
            MAX(created_at) AS latest_created,
            MAX(last_tested) AS latest_tested,
            COUNT(*) FILTER (WHERE status = 'confirmed' AND scoring_version IS NULL) AS legacy_confirmed,
            COUNT(*) FILTER (WHERE status = 'invalidated' AND scoring_version IS NULL) AS legacy_invalidated
        FROM discovered_hypotheses
    """)
    with engine.connect() as conn:
        row = conn.execute(q).fetchone()

    if row is None or row[0] == 0:
        return {"total": 0, "message": "no hypotheses yet"}

    total_tests = row[7] or 0
    total_correct = row[8] or 0
    accuracy = total_correct / total_tests if total_tests > 0 else 0

    # Top hypotheses by confidence
    q_top = text("""
        SELECT id, thesis, confidence, times_tested, times_correct, status
        FROM discovered_hypotheses
        WHERE status = 'active'
        ORDER BY confidence DESC
        LIMIT 10
    """)
    with engine.connect() as conn:
        top = [
            {
                "id": r[0],
                "thesis": r[1][:120],
                "confidence": round(float(r[2]), 3),
                "tested": r[3],
                "correct": r[4],
                "status": r[5],
            }
            for r in conn.execute(q_top)
        ]

    # Pattern type breakdown
    q_types = text("""
        SELECT pattern_type, COUNT(*), AVG(confidence)
        FROM discovered_hypotheses
        GROUP BY pattern_type
        ORDER BY COUNT(*) DESC
    """)
    with engine.connect() as conn:
        by_type = {
            r[0]: {"count": r[1], "avg_confidence": round(float(r[2]), 3)}
            for r in conn.execute(q_types)
        }

    # Kill reason breakdown
    q_kills = text("""
        SELECT kill_reason, COUNT(*)
        FROM discovered_hypotheses
        WHERE kill_reason IS NOT NULL
        GROUP BY kill_reason
        ORDER BY COUNT(*) DESC
    """)
    with engine.connect() as conn:
        by_kill = {
            r[0]: r[1]
            for r in conn.execute(q_kills)
        }

    # Postmortem count
    q_pm = text("SELECT COUNT(*) FROM hypothesis_postmortems")
    with engine.connect() as conn:
        pm_count = conn.execute(q_pm).scalar() or 0

    # Thesis/antithesis breakdown
    q_roles = text("""
        SELECT role, COUNT(*) FROM discovered_hypotheses
        GROUP BY role ORDER BY role
    """)
    with engine.connect() as conn:
        by_role = {r[0]: r[1] for r in conn.execute(q_roles)}

    return {
        "total": row[0],
        "active": row[1],
        "confirmed": row[2],
        "invalidated": row[3],
        "expired": row[4],
        "legacy_v1_unsound": {"confirmed": row[11] or 0, "invalidated": row[12] or 0},
        "avg_confidence": round(float(row[5] or 0), 3),
        "avg_active_confidence": round(float(row[6] or 0), 3),
        "total_tests": total_tests,
        "total_correct": total_correct,
        "accuracy": round(accuracy, 3),
        "latest_created": str(row[9]) if row[9] else None,
        "latest_tested": str(row[10]) if row[10] else None,
        "top_hypotheses": top,
        "by_pattern_type": by_type,
        "by_kill_reason": by_kill,
        "postmortem_count": pm_count,
        "by_role": by_role,
    }


# ── CLI ──────────────────────────────────────────────────────────────────────

def _print_json(obj: Any) -> None:
    """Pretty-print a JSON-serialisable object."""
    def _default(o: Any) -> Any:
        if isinstance(o, (date, datetime)):
            return o.isoformat()
        if isinstance(o, np.floating):
            return float(o)
        if isinstance(o, np.integer):
            return int(o)
        return str(o)

    print(json.dumps(obj, indent=2, default=_default))


def main() -> None:
    """CLI entrypoint."""
    from db import get_engine

    engine = get_engine()
    ensure_tables(engine)

    cmd = sys.argv[1] if len(sys.argv) > 1 else "stats"

    if cmd == "discover":
        gen = HypothesisGenerator(engine)
        results = gen.auto_discover()
        print("\n=== Auto-Discovery Complete ===")
        print(f"Generated {len(results)} hypotheses\n")
        for h in results[:10]:
            print(f"  [{h['pattern_type']}] {h['id']}")

    elif cmd == "scan-patterns":
        detector = TemporalPatternDetector(engine)
        patterns = detector.discover_patterns()
        print(f"\n=== Temporal Patterns Found: {len(patterns)} ===\n")
        for p in patterns[:20]:
            print(
                f"  {p['pattern']}: lag={p['best_lag']}d, "
                f"r={p['correlation']:.3f}, p={p['p_value']:.4f}, "
                f"n={p['n_observations']}"
            )
        print()

    elif cmd == "scan-anomalies":
        hunter = AnomalyHunter(engine)
        vol = hunter.scan_volume_anomalies()
        act = hunter.scan_actor_anomalies()
        conv = hunter.scan_convergence()
        print("\n=== Anomalies Found ===")
        print(f"  Volume spikes:  {len(vol)}")
        print(f"  Actor shifts:   {len(act)}")
        print(f"  Convergence:    {len(conv)}")
        print()
        for a in (vol + act + conv)[:15]:
            print(f"  [{a.anomaly_type}] {a.description[:100]}")
        print()

    elif cmd == "score-all":
        gen = HypothesisGenerator(engine)
        _print_json(gen.score_all())

    elif cmd == "cleanup":
        dry = "--dry-run" in sys.argv
        result = cleanup_hypotheses(engine, dry_run=dry)
        print("\n=== Hypothesis trial ledger (retained, nothing deleted) ===\n")
        print(f"  discovered_hypotheses (expired/invalidated >90d): {result['discovered_expired']}")
        print(f"  hypothesis_registry   (FAILED/KILLED >180d):      {result['registry_failed']}")
        print()

    elif cmd == "stats":
        stats = get_stats(engine)
        print("\n=== Hypothesis Engine Stats ===\n")
        _print_json(stats)
        print()

    elif cmd == "postmortems":
        q = text("""
            SELECT hypothesis_id, kill_reason, thesis_text, antithesis_text,
                   confidence_at_death, lifespan_days, created_at
            FROM hypothesis_postmortems
            ORDER BY created_at DESC
            LIMIT 20
        """)
        with engine.connect() as conn:
            rows = conn.execute(q).fetchall()
        pms = [
            {
                "hypothesis_id": r[0],
                "kill_reason": r[1],
                "thesis": (r[2] or "")[:120],
                "antithesis": (r[3] or "")[:120],
                "confidence_at_death": round(float(r[4]), 4) if r[4] else None,
                "lifespan_days": r[5],
                "killed_at": str(r[6]),
            }
            for r in rows
        ]
        _print_json(pms)

    else:
        print("Usage: python intelligence/hypothesis_engine.py "
              "[discover | scan-patterns | scan-anomalies | score-all | cleanup | stats | postmortems]")
        sys.exit(1)


if __name__ == "__main__":
    main()
