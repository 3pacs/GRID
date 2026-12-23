"""
GRID feature importance tracking module.

Records, queries, and monitors feature importance scores across model
versions and time.  Computes three complementary importance measures:

- Permutation importance: how much accuracy drops when a feature is shuffled.
- Regime correlation: how each feature correlates with regime transitions.
- Rolling stability: does the feature matter consistently across time?

All analytical data access is PIT-correct via the PITStore.

-- DDL (also in schema.sql) -----------------------------------------------
-- CREATE TABLE IF NOT EXISTS feature_importance_log (
--     id BIGSERIAL PRIMARY KEY,
--     model_version_id INTEGER REFERENCES model_registry(id),
--     feature_id INTEGER NOT NULL REFERENCES feature_registry(id),
--     importance_score DOUBLE PRECISION NOT NULL,
--     importance_method TEXT NOT NULL DEFAULT 'permutation',
--     as_of_date DATE NOT NULL,
--     created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
-- );
-- CREATE INDEX IF NOT EXISTS idx_feature_importance_feature
--     ON feature_importance_log (feature_id, as_of_date DESC);
-- CREATE INDEX IF NOT EXISTS idx_feature_importance_model
--     ON feature_importance_log (model_version_id);
"""

from __future__ import annotations

import warnings
from datetime import date, timedelta
from typing import Any

import numpy as np
import pandas as pd
from loguru import logger as log
from scipy import stats
from sqlalchemy import text
from sqlalchemy.engine import Engine

from store.pit import PITStore

# Below this many effectively independent observations per window, a level is too
# persistent for a two-window comparison: its first differences are tested instead.
MIN_EFFECTIVE_LEVEL_OBS = 8.0


def _within_window_acf1(recent: np.ndarray, prior: np.ndarray) -> float:
    """Pooled lag-1 autocorrelation around each window's own mean, in [0, 0.999].

    Each window is centred separately, so a level shift between the windows is
    not mistaken for persistence. The small-sample downward bias of the estimate
    is corrected (Kendall 1954). A constant pair of windows returns 0.
    """
    r, p = recent - recent.mean(), prior - prior.mean()
    lagged = np.concatenate([r[:-1], p[:-1]])
    denom = float((lagged * lagged).sum())
    if denom <= 0.0:
        return 0.0
    phi = float((np.concatenate([r[1:], p[1:]]) * lagged).sum()) / denom
    return float(np.clip(phi + (1.0 + 3.0 * phi) / len(recent), 0.0, 0.999))


def _dependence_adjusted_ks(recent: np.ndarray, prior: np.ndarray) -> tuple[float, float, float]:
    """Two-sample KS with the sample size deflated for serial dependence.

    ``ks_2samp`` assumes independent draws. Consecutive market observations are
    not, and on slow series it rejects almost always. The KS distance is kept
    and its p-value is taken at ``n * (1 - phi) / (1 + phi)`` observations per
    window. Returns ``(statistic, p_value, effective observations per window)``.
    """
    phi = _within_window_acf1(recent, prior)
    n_eff = len(recent) * (1.0 - phi) / (1.0 + phi)
    statistic = float(stats.ks_2samp(recent, prior).statistic)
    p_value = float(stats.kstwobign.sf(statistic * np.sqrt(n_eff / 2.0)))
    return statistic, p_value, n_eff


class FeatureImportanceTracker:
    """Track, compute, and analyse feature importance scores over time.

    Computes and stores feature importance metrics:
    - Permutation importance (how much accuracy drops when feature is shuffled)
    - Correlation with regime transitions
    - Rolling contribution stability (does feature matter consistently?)

    Attributes:
        engine: SQLAlchemy engine for database access.
        pit_store: PITStore instance for point-in-time queries.
    """

    def __init__(self, db_engine: Engine, pit_store: PITStore) -> None:
        """Initialise the feature importance tracker.

        Parameters:
            db_engine: SQLAlchemy engine connected to the GRID database.
            pit_store: PITStore instance for point-in-time data access.
        """
        self.engine = db_engine
        self.pit_store = pit_store
        log.info("FeatureImportanceTracker initialised")

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _feature_id_for_name(self, name: str) -> int | None:
        """Look up a feature_registry ID by name."""
        with self.engine.connect() as conn:
            row = conn.execute(
                text("SELECT id FROM feature_registry WHERE name = :name"),
                {"name": name},
            ).fetchone()
        return row[0] if row else None

    def _feature_name_for_id(self, feature_id: int) -> str | None:
        """Look up a feature name by ID."""
        with self.engine.connect() as conn:
            row = conn.execute(
                text("SELECT name FROM feature_registry WHERE id = :id"),
                {"id": feature_id},
            ).fetchone()
        return row[0] if row else None

    def _get_feature_names(self, feature_ids: list[int]) -> dict[int, str]:
        """Map feature IDs to their names.

        Parameters:
            feature_ids: List of feature_registry IDs.

        Returns:
            dict mapping feature_id -> feature name.
        """
        if not feature_ids:
            return {}

        with self.engine.connect() as conn:
            rows = conn.execute(
                text("SELECT id, name FROM feature_registry WHERE id = ANY(:fids)"),
                {"fids": feature_ids},
            ).fetchall()

        return {row[0]: row[1] for row in rows}

    def _get_model_info(self, model_id: int) -> dict[str, Any] | None:
        """Look up model details from the registry.

        Parameters:
            model_id: Model registry ID.

        Returns:
            dict with model fields, or None if not found.
        """
        with self.engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT id, name, layer, version, feature_set, "
                    "parameter_snapshot, hypothesis_id "
                    "FROM model_registry WHERE id = :mid"
                ),
                {"mid": model_id},
            ).fetchone()

        if row is None:
            return None

        return {
            "id": row[0],
            "name": row[1],
            "layer": row[2],
            "version": row[3],
            "feature_set": row[4],
            "parameter_snapshot": row[5],
            "hypothesis_id": row[6],
        }

    def _build_feature_matrix(
        self,
        feature_ids: list[int],
        as_of_date: date,
        lookback_days: int = 756,
    ) -> pd.DataFrame:
        """Build a PIT-correct feature matrix for the lookback window.

        Parameters:
            feature_ids: List of feature_registry IDs.
            as_of_date: Decision date for PIT filtering.
            lookback_days: Calendar days of history to include.

        Returns:
            pd.DataFrame: Wide-format matrix indexed by obs_date, columns
            are feature IDs.
        """
        start_date = as_of_date - timedelta(days=lookback_days)
        matrix = self.pit_store.get_feature_matrix(
            feature_ids=feature_ids,
            start_date=start_date,
            end_date=as_of_date,
            as_of_date=as_of_date,
            vintage_policy="LATEST_AS_OF",
        )
        return matrix

    def _score_model(
        self,
        feature_matrix: pd.DataFrame,
        parameter_snapshot: dict[str, Any],
        feature_names: dict[int, str],
    ) -> pd.Series:
        """Score a feature matrix using the model's parameter snapshot.

        Applies the weighted threshold scoring from the model parameters
        to produce a score series.  Uses the same logic as
        ``LiveInference._generate_recommendation``.

        Parameters:
            feature_matrix: Wide DataFrame with feature_id columns.
            parameter_snapshot: Model parameters (thresholds, weights).
            feature_names: Mapping of feature_id -> feature name.

        Returns:
            pd.Series: Score per observation date (higher = stronger signal).
        """
        thresholds = parameter_snapshot.get("state_thresholds", {})
        if not thresholds:
            # Fallback: simple mean across features
            return feature_matrix.mean(axis=1)

        # Aggregate absolute weighted score across all states
        scores = pd.Series(0.0, index=feature_matrix.index)
        name_to_id = {v: k for k, v in feature_names.items()}

        for _state, state_config in thresholds.items():
            weights = state_config.get("weights", {})
            for fname, weight in weights.items():
                fid = name_to_id.get(fname)
                if fid is not None and fid in feature_matrix.columns:
                    scores += abs(weight) * feature_matrix[fid].fillna(0)

        return scores

    @staticmethod
    def _resolve_feature_id(conn: Any, name: str) -> int | None:
        """Resolve feature name to ID within an existing connection."""
        row = conn.execute(
            text("SELECT id FROM feature_registry WHERE name = :name"),
            {"name": name},
        ).fetchone()
        return row[0] if row else None

    # ------------------------------------------------------------------
    # Record / query (existing functionality)
    # ------------------------------------------------------------------

    def record_importance(
        self,
        model_version_id: int,
        feature_importances: dict[str, float],
        as_of_date: date,
        method: str = "permutation",
        horizon_days: int | None = None,
    ) -> int:
        """Persist importance scores for a set of features.

        Parameters:
            model_version_id: FK into model_registry.
            feature_importances: Mapping of feature name -> importance score.
            as_of_date: Date the scores were computed for.
            method: Importance method (e.g. 'permutation', 'shap', 'gain').
            horizon_days: ALPHA-6 — prediction horizon this importance applies to
                          (1 / 7 / 30 / 90 typically). ``None`` means horizon-less
                          (legacy callers) and writes NULL for backward compat.

        Returns:
            int: Number of rows inserted.
        """
        rows_inserted = 0
        with self.engine.begin() as conn:
            for fname, score in feature_importances.items():
                fid = self._resolve_feature_id(conn, fname)
                if fid is None:
                    log.warning("Feature '{f}' not in registry -- skipped", f=fname)
                    continue
                conn.execute(
                    text(
                        "INSERT INTO feature_importance_log "
                        "(model_version_id, feature_id, importance_score, "
                        " importance_method, as_of_date, horizon_days) "
                        "VALUES (:mid, :fid, :score, :method, :aod, :h)"
                    ),
                    {
                        "mid": model_version_id,
                        "fid": fid,
                        "score": score,
                        "method": method,
                        "aod": as_of_date,
                        "h": horizon_days,
                    },
                )
                rows_inserted += 1

        log.info(
            "Recorded {n} importance scores for model_version={m}, as_of={d}, horizon={h}",
            n=rows_inserted, m=model_version_id, d=as_of_date, h=horizon_days,
        )
        return rows_inserted

    # ── ALPHA-6 / task #109 — horizon-aware read helpers ───────────────────

    def get_rankings_by_horizon(
        self,
        horizon_days: int,
        days_back: int = 30,
        top_n: int | None = None,
    ) -> pd.DataFrame:
        """Rank features by average importance for ONE horizon bucket.

        Returns a DataFrame with columns [feature_name, avg_score, n_samples]
        ordered by avg_score DESC. Feeds the ALPHA-3 horizon-conditional
        model-selection pipeline — the oracle uses this to pick a different
        feature set for 1d vs 30d predictions.

        Parameters:
            horizon_days: 1 / 7 / 30 / 90 — the horizon to rank for.
            days_back: Rolling window in calendar days.
            top_n: Optional truncation (returns the top-N ranked features).
        """
        cutoff = date.today() - timedelta(days=days_back)
        with self.engine.connect() as conn:
            rows = conn.execute(
                text(
                    """
                    SELECT fr.feature_name,
                           AVG(fil.importance_score) AS avg_score,
                           COUNT(*) AS n_samples
                    FROM feature_importance_log fil
                    JOIN feature_registry fr ON fr.id = fil.feature_id
                    WHERE fil.horizon_days = :h
                      AND fil.as_of_date >= :cutoff
                    GROUP BY fr.feature_name
                    ORDER BY avg_score DESC
                    """
                ),
                {"h": int(horizon_days), "cutoff": cutoff},
            ).fetchall()

        if not rows:
            return pd.DataFrame(
                columns=["feature_name", "avg_score", "n_samples"],
            )

        df = pd.DataFrame(
            rows,
            columns=["feature_name", "avg_score", "n_samples"],
        )
        if top_n is not None and top_n > 0:
            df = df.head(top_n)
        return df

    def get_horizon_profile(
        self,
        feature_name: str,
        horizons: list[int] | None = None,
        days_back: int = 60,
    ) -> dict[int, float]:
        """Return average importance for ONE feature across multiple horizons.

        Used to detect "leading" vs "lagging" features — a feature whose
        importance rises with horizon is a trend signal; one whose importance
        falls with horizon is a micro-structure signal.

        Returns {horizon_days: avg_score}. Missing horizon buckets omitted.
        """
        if horizons is None:
            horizons = [1, 7, 30, 90]

        fid = self._feature_id_for_name(feature_name)
        if fid is None:
            return {}

        cutoff = date.today() - timedelta(days=days_back)
        out: dict[int, float] = {}
        with self.engine.connect() as conn:
            for h in horizons:
                row = conn.execute(
                    text(
                        "SELECT AVG(importance_score) "
                        "FROM feature_importance_log "
                        "WHERE feature_id = :fid "
                        "  AND horizon_days = :h "
                        "  AND as_of_date >= :cutoff"
                    ),
                    {"fid": fid, "h": int(h), "cutoff": cutoff},
                ).fetchone()
                if row and row[0] is not None:
                    out[int(h)] = float(row[0])
        return out

    def get_importance_history(
        self,
        feature_name: str,
        days_back: int = 90,
    ) -> pd.DataFrame:
        """Return a time series of importance scores for one feature.

        Parameters:
            feature_name: Name in the feature registry.
            days_back: How many calendar days of history to fetch.

        Returns:
            DataFrame with columns [as_of_date, importance_score,
            importance_method, model_version_id].
        """
        fid = self._feature_id_for_name(feature_name)
        if fid is None:
            log.warning("Feature '{f}' not found", f=feature_name)
            return pd.DataFrame()

        cutoff = date.today() - timedelta(days=days_back)
        with self.engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT as_of_date, importance_score, importance_method, "
                    "       model_version_id "
                    "FROM feature_importance_log "
                    "WHERE feature_id = :fid AND as_of_date >= :cutoff "
                    "ORDER BY as_of_date"
                ),
                {"fid": fid, "cutoff": cutoff},
            ).fetchall()

        if not rows:
            return pd.DataFrame()

        return pd.DataFrame(
            rows,
            columns=["as_of_date", "importance_score",
                      "importance_method", "model_version_id"],
        )

    def get_current_rankings(self, days_back: int = 30) -> pd.DataFrame:
        """Rank features by average recent importance.

        Parameters:
            days_back: Window (calendar days) for computing the average.

        Returns:
            DataFrame with columns [feature_name, avg_importance, n_obs]
            sorted descending by avg_importance.
        """
        cutoff = date.today() - timedelta(days=days_back)
        with self.engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT fr.name, "
                    "       AVG(fil.importance_score) AS avg_importance, "
                    "       COUNT(*) AS n_obs "
                    "FROM feature_importance_log fil "
                    "JOIN feature_registry fr ON fr.id = fil.feature_id "
                    "WHERE fil.as_of_date >= :cutoff "
                    "GROUP BY fr.name "
                    "ORDER BY avg_importance DESC"
                ),
                {"cutoff": cutoff},
            ).fetchall()

        if not rows:
            return pd.DataFrame()

        return pd.DataFrame(
            rows,
            columns=["feature_name", "avg_importance", "n_obs"],
        )

    def detect_importance_drift(
        self,
        feature_name: str,
        window: int = 30,
        threshold: float = 2.0,
    ) -> dict[str, Any]:
        """Flag a feature whose importance shifted significantly.

        Compares the mean importance in the most recent *window* days
        against the preceding *window* days.  A z-score above *threshold*
        (in absolute value) is flagged as drift.

        Parameters:
            feature_name: Feature to check.
            window: Number of calendar days per half-window.
            threshold: Z-score threshold for flagging drift.

        Returns:
            dict with keys: drifted (bool), z_score, recent_mean,
            prior_mean, prior_std.
        """
        fid = self._feature_id_for_name(feature_name)
        if fid is None:
            log.warning("Feature '{f}' not found", f=feature_name)
            return {"drifted": False, "error": "feature_not_found"}

        today = date.today()
        recent_start = today - timedelta(days=window)
        prior_start = recent_start - timedelta(days=window)

        with self.engine.connect() as conn:
            recent = conn.execute(
                text(
                    "SELECT importance_score FROM feature_importance_log "
                    "WHERE feature_id = :fid "
                    "  AND as_of_date >= :rs AND as_of_date < :today"
                ),
                {"fid": fid, "rs": recent_start, "today": today},
            ).fetchall()

            prior = conn.execute(
                text(
                    "SELECT importance_score FROM feature_importance_log "
                    "WHERE feature_id = :fid "
                    "  AND as_of_date >= :ps AND as_of_date < :rs"
                ),
                {"fid": fid, "ps": prior_start, "rs": recent_start},
            ).fetchall()

        if len(recent) < 2 or len(prior) < 2:
            return {
                "drifted": False,
                "error": "insufficient_data",
                "recent_n": len(recent),
                "prior_n": len(prior),
            }

        recent_vals = pd.Series([r[0] for r in recent])
        prior_vals = pd.Series([r[0] for r in prior])

        recent_mean = float(recent_vals.mean())
        prior_mean = float(prior_vals.mean())
        prior_std = float(prior_vals.std())

        if prior_std < 1e-12:
            z_score = 0.0
        else:
            z_score = (recent_mean - prior_mean) / prior_std

        drifted = abs(z_score) > threshold

        if drifted:
            log.warning(
                "Importance drift detected for '{f}': z={z:.2f} "
                "(recent_mean={rm:.4f}, prior_mean={pm:.4f})",
                f=feature_name, z=z_score, rm=recent_mean, pm=prior_mean,
            )

        return {
            "drifted": drifted,
            "z_score": round(z_score, 4),
            "recent_mean": round(recent_mean, 6),
            "prior_mean": round(prior_mean, 6),
            "prior_std": round(prior_std, 6),
        }

    # ------------------------------------------------------------------
    # Analytical importance computation
    # ------------------------------------------------------------------

    def compute_permutation_importance(
        self,
        model_id: int,
        as_of_date: date,
        n_repeats: int = 10,
        persist: bool = True,
    ) -> dict[str, float]:
        """Compute permutation importance for all features in a model.

        For each feature, shuffle its values and measure how much the
        model's recommendation changes.  Features that cause large changes
        when shuffled are more important.

        Parameters:
            model_id: Model registry ID.
            as_of_date: Decision date for PIT-correct data access.
            n_repeats: Number of shuffle repetitions (default 10).
            persist: Append the scores to ``feature_importance_log``. The
                scheduled analytics job passes False (it only publishes a
                snapshot; the log is a learning-loop table).

        Returns:
            dict of feature_name -> importance_score (0-1 normalised).
            Empty when importance cannot be measured (no model, no data,
            or a constant model score).
        """
        log.info(
            "Computing permutation importance -- model={m}, as_of={d}, repeats={r}",
            m=model_id, d=as_of_date, r=n_repeats,
        )

        model = self._get_model_info(model_id)
        if model is None:
            log.warning("Model {m} not found", m=model_id)
            return {}

        feature_ids: list[int] = model["feature_set"] or []
        if not feature_ids:
            log.warning("Model {m} has empty feature set", m=model_id)
            return {}

        feature_names = self._get_feature_names(feature_ids)
        matrix = self._build_feature_matrix(feature_ids, as_of_date)

        if matrix.empty or matrix.shape[0] < 10:
            log.warning(
                "Insufficient data for permutation importance ({n} rows)",
                n=matrix.shape[0],
            )
            return {}

        # Forward-fill up to 5 days (weekends/holidays), then drop remaining NaN
        matrix = matrix.ffill(limit=5).dropna()
        if matrix.empty:
            return {}

        params = model["parameter_snapshot"] or {}
        baseline_scores = self._score_model(matrix, params, feature_names)
        baseline_var = baseline_scores.var()

        if baseline_var == 0 or np.isnan(baseline_var):
            # A constant score means importance is unmeasurable, not zero:
            # report nothing rather than a row of fabricated 0.0 scores.
            log.warning("Baseline score variance is zero; cannot measure importance")
            return {}

        importance_raw: dict[str, float] = {}
        rng = np.random.default_rng(seed=42)

        for fid in feature_ids:
            if fid not in matrix.columns:
                continue
            fname = feature_names.get(fid, f"feature_{fid}")
            drops: list[float] = []

            for _ in range(n_repeats):
                shuffled = matrix.copy()
                shuffled[fid] = rng.permutation(shuffled[fid].values)
                shuffled_scores = self._score_model(shuffled, params, feature_names)

                # Measure the change in score (drop = importance)
                score_diff = (baseline_scores - shuffled_scores).abs().mean()
                drops.append(float(score_diff))

            importance_raw[fname] = float(np.mean(drops))

        # Normalise to 0-1 range
        max_imp = max(importance_raw.values()) if importance_raw else 1.0
        if max_imp == 0:
            max_imp = 1.0

        importance: dict[str, float] = {
            fname: round(score / max_imp, 6)
            for fname, score in importance_raw.items()
        }

        # Persist to feature_importance_log
        if persist:
            self._persist_importance(model_id, feature_names, importance, as_of_date, "permutation")

        log.info(
            "Permutation importance computed -- {n} features, top={t}",
            n=len(importance),
            t=max(importance, key=importance.get) if importance else "none",
        )
        return importance

    def compute_regime_correlation(
        self,
        feature_ids: list[int],
        as_of_date: date,
        lookback_days: int = 756,
    ) -> dict[str, dict[str, float]]:
        """Compute how each feature correlates with regime transitions.

        Looks for lead/lag relationships between feature changes and
        regime label changes from the decision journal.

        Parameters:
            feature_ids: List of feature_registry IDs.
            as_of_date: Decision date for PIT-correct data access.
            lookback_days: Calendar days of history to analyse.

        Returns:
            dict of feature_name -> {correlation, p_value, lead_days}.
        """
        log.info(
            "Computing regime correlation -- {n} features, as_of={d}",
            n=len(feature_ids), d=as_of_date,
        )

        feature_names = self._get_feature_names(feature_ids)
        matrix = self._build_feature_matrix(feature_ids, as_of_date, lookback_days)

        if matrix.empty:
            log.warning("Empty feature matrix for regime correlation")
            return {}

        # Get regime transitions from the decision journal
        start_date = as_of_date - timedelta(days=lookback_days)
        with self.engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT DATE(decision_timestamp) AS dt, inferred_state "
                    "FROM decision_journal "
                    "WHERE decision_timestamp >= :start "
                    "  AND decision_timestamp <= :end "
                    "ORDER BY decision_timestamp"
                ),
                {"start": start_date, "end": as_of_date},
            ).fetchall()

        if len(rows) < 5:
            log.warning(
                "Too few journal entries ({n}) for regime correlation",
                n=len(rows),
            )
            return {}

        # Build a regime change indicator series
        regime_df = pd.DataFrame(rows, columns=["dt", "state"])
        regime_df["dt"] = pd.to_datetime(regime_df["dt"])
        regime_df = regime_df.drop_duplicates(subset="dt", keep="last")
        regime_df = regime_df.set_index("dt").sort_index()

        # Encode regime as integer for correlation
        states = regime_df["state"].unique()
        state_map = {s: i for i, s in enumerate(states)}
        regime_df["regime_code"] = regime_df["state"].map(state_map)
        regime_df["transition"] = (
            regime_df["regime_code"].diff().abs() > 0
        ).astype(float)

        results: dict[str, dict[str, float]] = {}
        matrix.index = pd.to_datetime(matrix.index)

        for fid in feature_ids:
            fname = feature_names.get(fid, f"feature_{fid}")
            if fid not in matrix.columns:
                continue

            feat_series = matrix[fid].dropna()
            feat_changes = feat_series.diff().dropna()

            # Find the lead with the strongest correlation
            best_corr = 0.0
            best_pval = 1.0
            best_lead = 0

            for lead in range(0, 22):  # 0 to 21 trading days
                shifted_feat = feat_changes.shift(lead).dropna()
                common = shifted_feat.index.intersection(regime_df.index)
                if len(common) < 10:
                    continue

                corr, pval = stats.pearsonr(
                    shifted_feat.loc[common].values,
                    regime_df.loc[common, "transition"].values,
                )
                if abs(corr) > abs(best_corr):
                    best_corr = corr
                    best_pval = pval
                    best_lead = lead

            results[fname] = {
                "correlation": round(float(best_corr), 6),
                "p_value": round(float(best_pval), 6),
                "lead_days": best_lead,
            }

        log.info("Regime correlation computed for {n} features", n=len(results))
        return results

    def compute_rolling_stability(
        self,
        feature_ids: list[int],
        as_of_date: date,
        window: int = 63,
    ) -> dict[str, dict[str, float]]:
        """Compute rolling importance stability for each feature.

        Measures how consistently important a feature is over time by
        looking at the variance of its rolling absolute z-score.

        Parameters:
            feature_ids: List of feature_registry IDs.
            as_of_date: Decision date for PIT-correct data access.
            window: Rolling window size in trading days (default 63 = 3 months).

        Returns:
            dict of feature_name -> {mean_importance, std_importance, stability_score}.
            A feature with high mean importance and low std is reliably important.
        """
        log.info(
            "Computing rolling stability -- {n} features, window={w}, as_of={d}",
            n=len(feature_ids), w=window, d=as_of_date,
        )

        feature_names = self._get_feature_names(feature_ids)
        matrix = self._build_feature_matrix(feature_ids, as_of_date)

        if matrix.empty:
            log.warning("Empty feature matrix for stability computation")
            return {}

        results: dict[str, dict[str, float]] = {}

        for fid in feature_ids:
            fname = feature_names.get(fid, f"feature_{fid}")
            if fid not in matrix.columns:
                continue

            series = matrix[fid].dropna()
            if len(series) < window:
                # Not enough history to measure: unknown, not "unstable".
                results[fname] = {
                    "mean_importance": None,
                    "std_importance": None,
                    "stability_score": None,
                }
                continue

            # Rolling absolute z-score as a proxy for feature "activity"
            rolling_mean = series.rolling(
                window=window, min_periods=window // 2
            ).mean()
            rolling_std = series.rolling(
                window=window, min_periods=window // 2
            ).std()
            rolling_std = rolling_std.replace(0, np.nan)
            rolling_zscore = ((series - rolling_mean) / rolling_std).abs().dropna()

            if rolling_zscore.empty:
                results[fname] = {
                    "mean_importance": None,
                    "std_importance": None,
                    "stability_score": None,
                }
                continue

            mean_imp = float(rolling_zscore.mean())
            std_imp = float(rolling_zscore.std())

            # Stability = mean / (mean + std) -- higher is more stable
            stability = (
                mean_imp / (mean_imp + std_imp)
                if (mean_imp + std_imp) > 0
                else 0.0
            )

            results[fname] = {
                "mean_importance": round(mean_imp, 6),
                "std_importance": round(std_imp, 6),
                "stability_score": round(stability, 6),
            }

        log.info("Rolling stability computed for {n} features", n=len(results))
        return results

    def get_importance_report(
        self,
        model_id: int,
        as_of_date: date | None = None,
        persist: bool = True,
    ) -> dict[str, Any]:
        """Generate a complete feature importance report.

        Combines permutation importance, regime correlation, and rolling
        stability into a single report with a composite ranking.

        Parameters:
            model_id: Model registry ID.
            as_of_date: Decision date (default: today).
            persist: Forwarded to ``compute_permutation_importance``.

        Returns:
            dict with keys: model_id, as_of_date, permutation_importance,
            regime_correlation, rolling_stability, summary.

            A component that could not be measured for a feature is None in
            its summary row (never 0.0 / p=1.0), and ``composite_score`` is
            the weighted mean of the components that were measured
            (weights 0.5 permutation, 0.3 |regime corr|, 0.2 stability,
            renormalised); it is None when none were.
        """
        if as_of_date is None:
            as_of_date = date.today()

        log.info(
            "Generating feature importance report -- model={m}, as_of={d}",
            m=model_id, d=as_of_date,
        )

        model = self._get_model_info(model_id)
        if model is None:
            return {"error": f"Model {model_id} not found"}

        feature_ids: list[int] = model["feature_set"] or []
        if not feature_ids:
            return {"error": f"Model {model_id} has no features"}

        perm_importance = self.compute_permutation_importance(
            model_id, as_of_date, persist=persist,
        )
        regime_corr = self.compute_regime_correlation(
            feature_ids, as_of_date
        )
        stability = self.compute_rolling_stability(
            feature_ids, as_of_date
        )

        # Build a summary ranking
        feature_names = self._get_feature_names(feature_ids)
        summary: list[dict[str, Any]] = []

        for fid in feature_ids:
            fname = feature_names.get(fid, f"feature_{fid}")
            perm_score = perm_importance.get(fname)
            corr_info = regime_corr.get(fname) or {}
            stab_info = stability.get(fname) or {}

            corr_val = corr_info.get("correlation")
            stab_score = stab_info.get("stability_score")
            components = [
                (0.5, perm_score),
                (0.3, abs(corr_val) if corr_val is not None else None),
                (0.2, stab_score),
            ]
            measured = [(w, v) for w, v in components if v is not None]
            if measured:
                total_w = sum(w for w, _ in measured)
                composite = round(sum(w * v for w, v in measured) / total_w, 6)
            else:
                composite = None

            summary.append({
                "feature_name": fname,
                "feature_id": fid,
                "permutation_importance": perm_score,
                "regime_correlation": corr_val,
                "regime_p_value": corr_info.get("p_value"),
                "regime_lead_days": corr_info.get("lead_days"),
                "stability_score": stab_score,
                "composite_score": composite,
                "components_measured": len(measured),
            })

        # Sort by composite score descending; unmeasured rows last
        summary.sort(
            key=lambda x: (x["composite_score"] is not None, x["composite_score"] or 0.0),
            reverse=True,
        )

        report: dict[str, Any] = {
            "model_id": model_id,
            "model_name": model["name"],
            "as_of_date": as_of_date.isoformat(),
            "n_features": len(feature_ids),
            "permutation_importance": perm_importance,
            "regime_correlation": regime_corr,
            "rolling_stability": stability,
            "summary": summary,
        }

        log.info(
            "Feature importance report complete -- {n} features ranked",
            n=len(summary),
        )
        return report

    # ------------------------------------------------------------------
    # Persistence helper
    # ------------------------------------------------------------------

    def _persist_importance(
        self,
        model_id: int,
        feature_names: dict[int, str],
        importance: dict[str, float],
        as_of_date: date,
        method: str,
    ) -> None:
        """Write importance scores to the feature_importance_log table.

        Parameters:
            model_id: Model registry ID.
            feature_names: Mapping of feature_id -> name.
            importance: Mapping of feature_name -> score.
            as_of_date: Date the importance was computed for.
            method: Importance method label (e.g. 'permutation').
        """
        name_to_id = {v: k for k, v in feature_names.items()}

        rows_to_insert = []
        for fname, score in importance.items():
            fid = name_to_id.get(fname)
            if fid is None:
                continue
            rows_to_insert.append({
                "mid": model_id,
                "fid": fid,
                "score": score,
                "method": method,
                "aod": as_of_date,
            })

        if not rows_to_insert:
            return

        with self.engine.begin() as conn:
            for row in rows_to_insert:
                conn.execute(
                    text(
                        "INSERT INTO feature_importance_log "
                        "(model_version_id, feature_id, importance_score, "
                        "importance_method, as_of_date) "
                        "VALUES (:mid, :fid, :score, :method, :aod)"
                    ),
                    row,
                )

        log.debug(
            "Persisted {n} importance scores (method={m})",
            n=len(rows_to_insert), m=method,
        )

    # ------------------------------------------------------------------
    # Enhanced drift detection
    # ------------------------------------------------------------------

    def detect_data_distribution_drift(
        self,
        feature_ids: list[int],
        window: int = 63,
        threshold: float = 0.05,
    ) -> dict[str, dict[str, Any]]:
        """Compare each feature's recent distribution with the window before it.

        The recent ``window`` observations are tested against the preceding
        ``window`` with a KS test whose sample size is deflated for serial
        dependence. A feature too persistent for its level to be compared this
        way (fewer than ``MIN_EFFECTIVE_LEVEL_OBS`` independent observations per
        window) is tested on its first differences instead, reported as
        ``basis = "changes"``: that sees a change in volatility or shape, not a
        slow move of the level.

        Every requested feature is in the result. One with too little history
        carries ``skipped`` and no ``drifted`` key, so it is never counted as
        evidence of stability. Reads are point-in-time as of today.
        """
        if not feature_ids:
            return {}

        df = self._build_feature_matrix(list(feature_ids), date.today())

        results: dict[str, dict[str, Any]] = {}
        for fid in feature_ids:
            series = df[fid].dropna() if fid in df.columns else pd.Series(dtype=float)
            values = series.to_numpy(dtype=float)
            values = values[np.isfinite(values)]
            if len(values) < window * 2:
                results[str(fid)] = {"skipped": "insufficient_history", "n_obs": len(values)}
                continue

            tail = values[-window * 2:]
            prior, recent = tail[:window], tail[window:]
            basis = "levels"
            stat, p_value, n_eff = _dependence_adjusted_ks(recent, prior)
            if n_eff < MIN_EFFECTIVE_LEVEL_OBS:
                basis = "changes"
                changes = np.diff(tail)
                # 2 * window - 1 changes; drop the oldest so both windows match.
                stat, p_value, n_eff = _dependence_adjusted_ks(
                    changes[window:], changes[1:window]
                )
            results[str(fid)] = {
                "ks_statistic": round(stat, 4),
                "p_value": round(p_value, 4),
                "drifted": bool(p_value < threshold),
                "basis": basis,
                "effective_n": round(n_eff, 1),
                "recent_mean": round(float(recent.mean()), 4),
                "prior_mean": round(float(prior.mean()), 4),
            }
        return results

    def detect_prediction_confidence_drift(
        self,
        model_id: int,
        window: int = 30,
    ) -> dict[str, Any]:
        """Detect declining model confidence over time via Welch's t-test."""
        with self.engine.connect() as conn:
            rows = conn.execute(text(
                "SELECT state_confidence FROM decision_journal "
                "WHERE model_version_id = :mid "
                "ORDER BY decision_timestamp DESC LIMIT :lim"
            ), {"mid": model_id, "lim": window * 2}).fetchall()

        if len(rows) < window:
            return {"sufficient_data": False}

        # A NULL or non-finite confidence is not evidence; drop it before the
        # windows are formed (still newest first).
        confidences = [
            c for c in (float(r[0]) if r[0] is not None else float("nan") for r in rows)
            if np.isfinite(c)
        ]
        if len(confidences) < window:
            return {"sufficient_data": False, "reason": "fewer finite confidences than one window"}
        recent = confidences[:window]
        prior = confidences[window:window * 2] if len(confidences) >= window * 2 else confidences[window:]

        if len(prior) < 5:
            return {"sufficient_data": False}

        with np.errstate(all="ignore"), warnings.catch_warnings():
            warnings.simplefilter("ignore", RuntimeWarning)
            t_stat, p_value = stats.ttest_ind(recent, prior, equal_var=False)
        recent_mean = round(float(np.mean(recent)), 4)
        prior_mean = round(float(np.mean(prior)), 4)
        constant = bool(np.allclose(recent, recent[0]) and np.allclose(prior, prior[0]))
        if constant or not (np.isfinite(t_stat) and np.isfinite(p_value)):
            # Two constant windows give an undefined statistic: the test did not
            # run, so it is not evidence of stability either.
            return {
                "sufficient_data": False,
                "reason": "welch test undefined (constant windows)",
                "recent_mean_confidence": recent_mean,
                "prior_mean_confidence": prior_mean,
            }
        return {
            "sufficient_data": True,
            "recent_mean_confidence": recent_mean,
            "prior_mean_confidence": prior_mean,
            "t_statistic": round(float(t_stat), 4),
            "p_value": round(float(p_value), 4),
            "declining": bool(np.mean(recent) < np.mean(prior) and p_value < 0.05),
        }

    def get_comprehensive_drift_report(
        self,
        model_id: int,
    ) -> dict[str, Any]:
        """Combine all drift types into a single report with recommended action."""
        # Get model's feature set
        with self.engine.connect() as conn:
            row = conn.execute(text(
                "SELECT feature_set FROM model_registry WHERE id = :mid"
            ), {"mid": model_id}).fetchone()

        feature_ids = list(row[0]) if row and row[0] else []

        # Run all drift checks
        importance_drift = {
            name: self.detect_importance_drift(name)
            for name in self._get_feature_names(feature_ids).values()
        }
        data_drift = self.detect_data_distribution_drift(feature_ids)
        confidence_drift = self.detect_prediction_confidence_drift(model_id)

        # Compute composite drift score (0-1)
        scores = []

        # Share of drifted features, over the features that were actually tested:
        # one without enough data is not evidence of stability.
        imp_tested = [v for v in importance_drift.values() if not v.get("error")]
        if imp_tested:
            scores.append(sum(1 for v in imp_tested if v["drifted"]) / len(imp_tested))

        data_tested = [v for v in data_drift.values() if "drifted" in v]
        if data_tested:
            scores.append(sum(1 for v in data_tested if v["drifted"]) / len(data_tested))

        # Confidence drift contribution
        if confidence_drift.get("declining"):
            scores.append(0.8)
        elif confidence_drift.get("sufficient_data"):
            scores.append(0.1)

        overall_score = float(np.mean(scores)) if scores else 0.0

        # Determine action
        if overall_score > 0.8:
            action = "FLAG"
        elif overall_score > 0.5:
            action = "RETRAIN"
        elif overall_score > 0.2:
            action = "MONITOR"
        else:
            action = "OK"

        return {
            "model_id": model_id,
            "importance_drift": importance_drift,
            "data_distribution_drift": data_drift,
            "prediction_confidence_drift": confidence_drift,
            "features_total": len(feature_ids),
            "features_tested": len(data_tested),
            "importance_features_total": len(importance_drift),
            "importance_features_tested": len(imp_tested),
            "coverage_complete": bool(feature_ids) and len(data_tested) == len(feature_ids),
            "overall_drift_score": round(overall_score, 4),
            "recommended_action": action,
        }
