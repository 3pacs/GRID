"""scripts/correction_off_impact.py: the rebuild, the day walk and the decision bars."""

from __future__ import annotations

import json
import math
from datetime import date, datetime, timedelta, timezone

import pytest

from features import regime_conditional_brier as regime_card
from intelligence import confidence_calibration as cc
from scripts import bootstrap_per_signal_brier as flat_card
from scripts import correction_off_impact as coi
from store.options_provenance import VISIBLE_ORACLE_PREDICTIONS

T0 = datetime(2026, 11, 23, 15, tzinfo=timezone.utc)


def row(i: int = 0, **changes):
    base = {
        "id": f"p{i}", "ticker": "AAA", "direction": "CALL", "created_at": T0, "expiry": date(2026, 11, 24),
        "confidence": 0.7, "verdict": "hit", "model_name": "m",
        "signals": json.dumps({"items": [{"family": "a", "freshness_hours": 1}, {"family": "b", "freshness_hours": 1}],
                               "signal_contributions": {"a": 0.5, "b": 0.5}, "regime": "NEUTRAL"}),
        "signal_contributions": None, "scored_at": datetime(2026, 11, 25, tzinfo=timezone.utc),
        "signal_strength": 3.0, "coherence": 1.0, "expected_move_pct": 2.0, "anti_signals": "[]",
        "model_weights": {"m": 1.0},
    }
    return {**base, **changes}


def test_raw_uses_the_formula_in_force():
    assert coi.rebuild_raw(row()) == pytest.approx(0.5 + 0.45 * math.tanh(1.0))
    old = T0 - timedelta(days=30)
    assert coi.rebuild_raw(row(created_at=old)) == pytest.approx(0.6)
    assert coi.rebuild_raw(row(created_at=old, signal_strength=50.0)) == 1.0
    assert coi.rebuild_raw(row(coherence=0.2)) == 0.5


@pytest.mark.parametrize("changes", [
    {"model_weights": {}}, {"model_weights": None}, {"signal_strength": None}, {"coherence": float("nan")},
    {"direction": "NONE"}, {"id": "astrogrid:1"}, {"model_name": "timeseries_enhanced", "model_weights": {"timeseries_enhanced": 1}},
    {"signals": [{"family": "convergence"}]},
])
def test_a_row_that_cannot_be_rebuilt_is_refused(changes):
    assert coi.rebuild_raw(row(**changes)) is None


def test_curve_matches_the_live_lookup(monkeypatch):
    seen = [("m", 0.65, i < 10) for i in range(30)] + [("m", 0.85, True)] * 4 + [("thin", 0.65, True)] * 29
    curve = coi.Curve(seen)
    for model in ("m", "thin", "none"):
        cells = {k: (n, h, h / n) for k, (n, h) in curve.cells.get(model, {}).items()}
        live = cc.CalibrationCurve(model, sum(c[0] for c in cells.values()), cells) if cells else None
        monkeypatch.setattr(cc, "_CURVE_CACHE", {model: live})
        for raw in (0.05, 0.6, 0.65, 0.7, 0.85, 1.0):
            assert curve(model, raw)[0] == cc.calibrate_confidence(raw, model, None)


def test_the_walk_never_learns_from_a_later_grade():
    past = [row(i, verdict="miss", signal_strength=1.0) for i in range(40)]
    before = row(100, signal_strength=1.0, created_at=datetime(2026, 11, 25, 20, tzinfo=timezone.utc))
    after = row(101, signal_strength=1.0, created_at=datetime(2026, 11, 26, 1, tzinfo=timezone.utc))
    rows = [{**r, "raw": coi.rebuild_raw(r)} for r in [*past, before, after]]
    on, off = coi.walk(rows, True), coi.walk(rows, False)
    assert not on["p100"]["corrected"] and on["p101"]["corrected"]
    assert on["p101"]["final"] == 0.05 and off["p101"]["stated"] == round(rows[-1]["raw"], 4)


def test_only_public_rows_are_read():
    assert VISIBLE_ORACLE_PREDICTIONS in coi.rows_sql()
    out = coi.measure([row(i) for i in range(5)], coi.Curve(()), None, {}, {})
    assert out["guard_today"]["rebuilt"] == 5 and out["brier"]["all"]["n"] == 5


class _Capture:
    """Hands the live scorecard builders their rows and records what they would insert."""

    def __init__(self, rows):
        self.rows, self.inserted = rows, []

    def connect(self):
        return self

    begin = connect

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, sql, params=None):
        if "INSERT" in str(sql):
            self.inserted.append(params)
        self.out = self.rows if str(sql).lstrip().startswith("SELECT id") else []
        return self

    def fetchall(self):
        return self.out


def test_scorecards_match_the_live_builders():
    rows = [row(i, confidence=0.5 + (i % 5) / 10, verdict=("hit", "miss", "partial")[i % 3]) for i in range(60)]
    mine = coi.scorecards(rows, lambda r: r["confidence"], {})
    flat = _Capture([tuple(r.get(c) for c in flat_card._ORACLE_COLUMNS) for r in rows])
    flat_card.replay_predictions(flat)
    blobs = [{**r, "signal_contributions": json.loads(r["signals"])["signal_contributions"], "regime": "NEUTRAL"} for r in rows]
    regime = _Capture([tuple(r.get(c) for c in regime_card._BOOTSTRAP_COLUMNS) for r in blobs])
    regime_card.bootstrap_from_oracle_predictions(regime)
    assert flat.inserted and regime.inserted
    assert {(p["s"], p["h"]): p["b"] for p in flat.inserted} == pytest.approx({k: c["brier"] for k, c in mine["flat"].items()})
    assert {(p["s"], p["h"], p["r"]): p["b"] for p in regime.inserted} == pytest.approx({k: c["brier"] for k, c in mine["regime"].items()})


def test_a_bar_that_cannot_be_measured_is_not_passed():
    out = coi.measure([row(i) for i in range(5)], coi.Curve(()), None, {}, {})
    assert out["brier"]["fairly_graded"]["off_minus_on"]["upper95"] is None
    assert out["decision"]["bars"]["brier_not_worse"] is False
    assert out["decision"]["supports_switching_off"] is False


def test_an_empty_record_reports_and_does_not_crash():
    assert coi.measure([], coi.Curve(()), None, {}, {})["decision"]["supports_switching_off"] is False
