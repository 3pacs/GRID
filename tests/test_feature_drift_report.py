"""
Tests for the model drift report and its use by the SHADOW -> STAGING gate.

The report raised on every call: it read ``self.db_engine``, which the tracker
never sets, and it called ``PITStore.get_feature_matrix`` without its required
dates. The gate fails closed, so it refused every model. The PIT store here is
an autospec, so a call that the real store would refuse fails the test too.
"""

from __future__ import annotations

import json
from datetime import date, timedelta
from unittest.mock import create_autospec

import numpy as np
import pandas as pd
import pytest

from features.importance import FeatureImportanceTracker
from store.pit import PITStore
from validation.gates import GateChecker

WINDOW = 63


def _ar1(rng: np.random.Generator, phi: float, n: int = 2 * WINDOW) -> np.ndarray:
    noise = rng.standard_normal(n + 300) * np.sqrt(1.0 - phi**2)
    out = np.zeros(n + 300)
    for i in range(1, n + 300):
        out[i] = phi * out[i - 1] + noise[i]
    return out[300:]


def _matrix(columns: dict[int, np.ndarray]) -> pd.DataFrame:
    n = max(len(v) for v in columns.values())
    index = pd.bdate_range(end=date.today(), periods=n, name="obs_date")
    # Shorter columns are left-padded with NaN, as a sparse feature would be.
    return pd.DataFrame(
        {k: np.concatenate([np.full(n - len(v), np.nan), v]) for k, v in columns.items()},
        index=index,
    )


class _Result:
    def __init__(self, rows):
        self._rows = rows

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)


class _Engine:
    """Answers the report's and the gate's reads by the table they name."""

    def __init__(self, features: dict[int, str], confidences=(), importance=None):
        self.features = features
        self.confidences = list(confidences)
        self.importance = importance or {}

    def connect(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False

    def execute(self, stmt, params=None):
        sql, params = str(stmt), params or {}
        if "feature_set" in sql:
            return _Result([(list(self.features),)])
        if "SELECT id, name FROM feature_registry" in sql:
            return _Result([(i, self.features[i]) for i in params["fids"]])
        if "SELECT id FROM feature_registry" in sql:
            return _Result([(i,) for i, n in self.features.items() if n == params["name"]])
        if "feature_importance_log" in sql:
            recent, prior = self.importance.get(params["fid"], ([], []))
            return _Result([(v,) for v in (recent if "today" in params else prior)])
        if "FROM decision_journal" in sql:
            return _Result([(c,) for c in self.confidences])
        if "model_type" in sql:
            return _Result([("xgboost",)])
        if "shadow_scores" in sql:
            return _Result([(20,)])
        if "overall_verdict" in sql:
            return _Result([("PASS",)])
        return _Result([(1,)])


def _tracker(columns: dict[int, np.ndarray], **engine_kw) -> FeatureImportanceTracker:
    pit = create_autospec(PITStore, instance=True)
    pit.get_feature_matrix.return_value = _matrix(columns)
    engine = _Engine({fid: f"feat_{fid}" for fid in columns}, **engine_kw)
    return FeatureImportanceTracker(db_engine=engine, pit_store=pit)


# ── the report runs ─────────────────────────────────────────────────────────


def test_report_runs_and_is_json_safe():
    rng = np.random.default_rng(0)
    confidences = list(np.random.default_rng(1).uniform(0.55, 0.65, 60))
    tracker = _tracker({1: _ar1(rng, 0.0), 2: _ar1(rng, 0.0)}, confidences=confidences)
    report = tracker.get_comprehensive_drift_report(7)
    json.dumps(report, allow_nan=False)  # numpy bools and NaN both fail here
    assert report["features_total"] == report["features_tested"] == 2
    assert report["coverage_complete"] is True
    assert report["prediction_confidence_drift"]["declining"] is False
    assert report["recommended_action"] == "OK"


def test_feature_read_is_point_in_time_as_of_today():
    tracker = _tracker({1: _ar1(np.random.default_rng(0), 0.0)})
    tracker.detect_data_distribution_drift([1])
    kwargs = tracker.pit_store.get_feature_matrix.call_args.kwargs
    assert kwargs["as_of_date"] == kwargs["end_date"] == date.today()
    assert kwargs["start_date"] < date.today() - timedelta(days=2 * WINDOW)


def test_importance_drift_is_checked_per_feature_by_name():
    rng = np.random.default_rng(0)
    tracker = _tracker(
        {1: _ar1(rng, 0.0), 2: _ar1(rng, 0.0)},
        importance={1: ([0.9, 0.9, 0.9], [0.10, 0.11, 0.12])},
    )
    drift = tracker.get_comprehensive_drift_report(7)["importance_drift"]
    assert drift["feat_1"]["drifted"]
    assert drift["feat_2"]["error"] == "insufficient_data"


# ── false alarms and detection ──────────────────────────────────────────────


@pytest.mark.parametrize("kind", ["iid", "ar0.5", "ar0.8", "ar0.95", "random_walk"])
def test_false_alarm_rate_stays_near_the_threshold(kind):
    """The plain KS test flagged 86% of AR(0.97) and 92% of random-walk series."""
    rng = np.random.default_rng(11)
    n_series = 300
    if kind == "random_walk":
        cols = {i: np.cumsum(rng.standard_normal(2 * WINDOW)) for i in range(n_series)}
    else:
        phi = 0.0 if kind == "iid" else float(kind[2:])
        cols = {i: _ar1(rng, phi) for i in range(n_series)}
    out = _tracker(cols).detect_data_distribution_drift(list(cols))
    assert len(out) == n_series
    assert np.mean([v["drifted"] for v in out.values()]) <= 0.08


def test_detects_a_level_shift_and_a_volatility_change():
    rng = np.random.default_rng(5)
    shifted = _ar1(rng, 0.0)
    shifted[WINDOW:] += 2.0
    steps = rng.standard_normal(2 * WINDOW)
    steps[WINDOW:] *= 5.0
    out = _tracker({1: shifted, 2: np.cumsum(steps)}).detect_data_distribution_drift([1, 2])
    assert out["1"]["drifted"] is True and out["1"]["basis"] == "levels"
    assert out["2"]["drifted"] is True and out["2"]["basis"] == "changes"


def test_constant_feature_is_not_drift():
    out = _tracker({1: np.full(2 * WINDOW, 3.0)}).detect_data_distribution_drift([1])
    assert out["1"]["drifted"] is False


def test_untested_features_are_reported_and_not_counted_as_stable():
    rng = np.random.default_rng(5)
    shifted = _ar1(rng, 0.0)
    shifted[WINDOW:] += 3.0
    tracker = _tracker({1: shifted, 2: rng.standard_normal(20)})
    report = tracker.get_comprehensive_drift_report(7)
    assert report["data_distribution_drift"]["2"] == {
        "skipped": "insufficient_history", "n_obs": 20,
    }
    assert (report["features_tested"], report["features_total"]) == (1, 2)
    assert report["overall_drift_score"] == 1.0 and report["recommended_action"] == "FLAG"


# ── the gate, with its default checker ──────────────────────────────────────


def _gate(monkeypatch, columns: dict[int, np.ndarray]) -> GateChecker:
    engine = _Engine({fid: f"feat_{fid}" for fid in columns})
    pit = create_autospec(PITStore, instance=True)
    pit.get_feature_matrix.return_value = _matrix(columns)
    monkeypatch.setattr("store.pit.PITStore", lambda _engine: pit)
    return GateChecker(engine)


def test_gate_reaches_a_verdict_on_a_stable_model(monkeypatch):
    rng = np.random.default_rng(3)
    drift = _gate(monkeypatch, {1: _ar1(rng, 0.0), 2: _ar1(rng, 0.95)})._check_critical_drift(7)
    assert drift == {"available": True, "critical": False, "action": "OK", "score": 0.0}


def test_gate_still_refuses_a_drifted_model(monkeypatch):
    shifted = _ar1(np.random.default_rng(3), 0.0)
    shifted[WINDOW:] += 3.0
    res = _gate(monkeypatch, {1: shifted}).check_shadow_to_staging(7)
    assert res["passed"] is False
    assert any("critical_drift_detected" in d for d in res["details"])


def test_gate_still_fails_closed_without_testable_data(monkeypatch):
    drift = _gate(monkeypatch, {1: np.arange(20.0)})._check_critical_drift(7)
    assert drift["available"] is False


# ── review 2026-12-22: undefined confidence tests and partial coverage ─────


@pytest.mark.parametrize("value", [0.5, 0.6, 0.7])
def test_constant_confidence_windows_are_not_a_test(value):
    """Two constant windows give NaN (0.5) or a float-noise p = 1.0 (0.6, 0.7):
    neither is evidence of stability, so neither may add the 0.1 'tested' credit."""
    tracker = _tracker({1: _ar1(np.random.default_rng(0), 0.0)}, confidences=[value] * 60)
    cd = tracker.detect_prediction_confidence_drift(7)
    assert cd["sufficient_data"] is False
    assert "declining" not in cd and "p_value" not in cd
    json.dumps(cd, allow_nan=False)


def test_non_finite_confidences_are_dropped_before_the_windows():
    good = list(np.random.default_rng(2).uniform(0.4, 0.8, 60))
    tracker = _tracker({1: _ar1(np.random.default_rng(0), 0.0)},
                       confidences=good[:30] + [float("nan"), None, float("inf")] + good[30:])
    cd = tracker.detect_prediction_confidence_drift(7)
    assert cd["sufficient_data"] is True and np.isfinite(cd["p_value"])
    json.dumps(cd, allow_nan=False)


def test_gate_is_unavailable_when_features_are_untested_and_welch_is_undefined(monkeypatch):
    engine = _Engine({1: "feat_1"}, confidences=[0.5] * 60)
    pit = create_autospec(PITStore, instance=True)
    pit.get_feature_matrix.return_value = _matrix({1: np.arange(20.0)})
    monkeypatch.setattr("store.pit.PITStore", lambda _engine: pit)
    drift = GateChecker(engine)._check_critical_drift(7)
    assert drift["available"] is False


def test_gate_refuses_one_stable_feature_among_skipped_ones(monkeypatch):
    rng = np.random.default_rng(3)
    drift = _gate(
        monkeypatch, {1: _ar1(rng, 0.0), 2: rng.standard_normal(20), 3: rng.standard_normal(20)}
    )._check_critical_drift(7)
    assert drift == {"available": False, "reason": "drift report covers 1 of 3 features"}


def test_gate_partial_coverage_still_flags_genuine_drift(monkeypatch):
    shifted = _ar1(np.random.default_rng(3), 0.0)
    shifted[WINDOW:] += 3.0
    drift = _gate(monkeypatch, {1: shifted, 2: np.arange(20.0)})._check_critical_drift(7)
    assert drift["available"] is True and drift["critical"] is True


def test_gate_counts_only_a_confidence_test_that_ran():
    gate = GateChecker(_Engine({}))
    gate.drift_checker = lambda _mid: {
        "recommended_action": "OK", "overall_drift_score": 0.1,
        "importance_drift": {}, "data_distribution_drift": {},
        "prediction_confidence_drift": {"sufficient_data": True, "p_value": None},
    }
    assert gate._check_critical_drift(7)["available"] is False
