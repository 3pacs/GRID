"""The regime reading never fills a gap from a later value.

``df.ffill().bfill()`` copied an input's first observation into every row dated
before it. The rows stay empty now, and the stress index leaves an input out of
the rows before it starts, weight included.
"""

from __future__ import annotations

import ast
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest

from scripts import auto_regime

ROOT = Path(__file__).resolve().parents[1]
AS_OF = date(2026, 6, 30)
NAMES = {1: "vix", 2: "hy_spread", 3: "sp500"}
WEIGHTS = {"vix": 0.2, "hy_spread": 0.15, "sp500": -0.1}


def _regime_frame(late_by: int, n: int = 500) -> pd.DataFrame:
    index = pd.date_range(end=AS_OF, periods=n, name="obs_date")
    rng = np.random.default_rng(11)
    frame = pd.DataFrame(
        {fid: 20 + fid + rng.normal(size=n).cumsum() for fid in NAMES}, index=index,
    )
    frame.iloc[:late_by, 0] = np.nan
    return frame


def _reading(monkeypatch, frame: pd.DataFrame) -> dict:
    monkeypatch.setattr(auto_regime, "_pit_feature_frame", lambda *a, **k: frame.copy())
    monkeypatch.setattr(auto_regime, "PITStore", MagicMock())
    return auto_regime.compute_regime_at(
        MagicMock(), AS_OF, weights=WEIGHTS, fid_to_name=dict(NAMES),
    )


def test_a_late_starting_input_is_scored_on_its_real_observations_only(monkeypatch):
    frame = _regime_frame(late_by=440)  # 60 real rows
    real = frame[1].dropna()

    result = _reading(monkeypatch, frame)

    expected = (real.iloc[-1] - real.mean()) / real.std()
    assert result["contributions"]["vix"]["z"] == pytest.approx(expected, abs=1e-3)
    assert np.isfinite(result["stress_index"]) and np.isfinite(result["stress_derivative"])


def test_an_input_scores_zero_before_it_exists():
    frame = _regime_frame(late_by=100)
    stress, _ = auto_regime._compute_stress_index(frame.ffill(), NAMES, {"vix": 1.0})

    assert np.isfinite(stress).all()
    assert (stress[:100] == 0).all()


def test_an_input_that_starts_later_does_not_change_the_rows_before_it():
    names = {1: "vix", 2: "hy_spread", 3: "sp500", 4: "real_vol"}
    weights = {name: 1.0 for name in names.values()}
    rising = np.arange(300, dtype=float)
    frame = pd.DataFrame({fid: rising for fid in names})
    frame.loc[:39, [2, 3, 4]] = np.nan

    known_then = frame.loc[:35].dropna(axis=1, how="all")
    then, _ = auto_regime._compute_stress_index(known_then, names, weights)
    now, _ = auto_regime._compute_stress_index(frame, names, weights)

    assert then[35] > 1.5
    np.testing.assert_allclose(now[:36], then)
    assert auto_regime._classify_regime(now[35], 0.0) == auto_regime._classify_regime(then[35], 0.0)
    # Every input has a value on the last row, so all four weights count there.
    alone, _ = auto_regime._compute_stress_index(frame[[1]], names, weights)
    assert now[-1] == pytest.approx(alone[-1], abs=0.05)


def test_no_available_input_scores_zero():
    frame = pd.DataFrame({1: [np.nan] * 5, 2: [np.nan] * 5})
    stress, _ = auto_regime._compute_stress_index(frame, NAMES, WEIGHTS)

    assert (stress == 0).all()


def test_todays_reading_is_unchanged_once_every_input_has_a_full_window(monkeypatch):
    """The gap has to reach the trailing window (252 rows plus the 5-row
    derivative) to matter; before that the label is the one bfill gave."""
    frame = _regime_frame(late_by=500 - 252 - auto_regime.DERIVATIVE_WINDOW)

    now = _reading(monkeypatch, frame)
    before = _reading(monkeypatch, frame.ffill().bfill())

    for key in ("regime", "confidence", "stress_index", "stress_derivative", "contributions"):
        assert now[key] == before[key]


def test_auto_regime_never_calls_bfill():
    tree = ast.parse((ROOT / "scripts" / "auto_regime.py").read_text(encoding="utf8"))
    called = {
        node.func.attr for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
    }
    assert not called & {"bfill", "backfill"}
