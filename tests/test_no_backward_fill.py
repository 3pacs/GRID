"""Compute jobs never fill a gap from a later value.

``df.ffill().bfill()`` copied a feature's first observation into every row
dated before it, so a model trained on (and a walk-forward split was scored
on) values nobody had on those dates. The rows before the latest-starting
feature's first observation are dropped instead.
"""

from __future__ import annotations

import ast
import sys
from datetime import date
from pathlib import Path
from types import ModuleType
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest

from scripts import worker

ROOT = Path(__file__).resolve().parents[1]
OLD, NEW = 1, 2  # feature ids: one with full history, one that started late


def _matrix(n: int = 400, late_by: int = 100) -> pd.DataFrame:
    """Daily matrix ending 2026-06-30; NEW has no value for its first ``late_by`` rows."""
    index = pd.date_range(end="2026-06-30", periods=n, name="obs_date")
    rng = np.random.default_rng(7)
    frame = pd.DataFrame(
        {OLD: 100 + rng.normal(size=n).cumsum(), NEW: 50 + rng.normal(size=n).cumsum()},
        index=index,
    )
    frame.iloc[:late_by, 1] = np.nan
    frame.iloc[late_by + 20, 0] = np.nan  # an ordinary gap, to carry forward
    return frame


@pytest.fixture
def pit_matrix(monkeypatch):
    """Serve one feature matrix to whichever job asks the PIT store."""
    def _install(matrix: pd.DataFrame) -> None:
        engine = MagicMock()
        engine.connect.return_value.__enter__.return_value.execute.return_value.fetchone.return_value = (
            [OLD, NEW], {},
        )
        db = ModuleType("db")
        db.get_engine = lambda: engine
        db.execute_sql = lambda *a, **k: []
        pit = ModuleType("store.pit")
        pit.PITStore = lambda _engine: MagicMock(
            get_feature_matrix=MagicMock(return_value=matrix.copy())
        )
        monkeypatch.setitem(sys.modules, "db", db)
        monkeypatch.setitem(sys.modules, "store.pit", pit)
    return _install


def test_worker_never_calls_bfill():
    tree = ast.parse((ROOT / "scripts" / "worker.py").read_text(encoding="utf8"))
    called = {
        node.func.attr for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
    }
    assert not called & {"bfill", "backfill"}


def test_fill_carries_forward_and_drops_rows_before_the_last_feature_starts():
    matrix = _matrix(n=400, late_by=100)
    matrix[3] = np.nan  # never observed: the column goes, not the rows

    filled = worker._forward_fill_known(matrix)

    assert list(filled.columns) == [OLD, NEW]
    assert filled.index[0] == matrix.index[100] and len(filled) == 300
    assert not filled.isna().any().any()
    assert filled[OLD].iloc[20] == matrix[OLD].iloc[119], "the gap carries the earlier value"


def test_walkforward_starts_at_the_first_date_every_feature_was_known(pit_matrix):
    matrix = _matrix(n=400, late_by=100)
    pit_matrix(matrix)

    output = worker._run_model_walkforward({"model_id": 5})["output"]

    assert output["total_observations"] == 300
    assert output["splits"][0]["train_dates"][0] == str(matrix.index[100].date())


def test_walkforward_refuses_when_the_shared_history_is_too_short(pit_matrix):
    pit_matrix(_matrix(n=400, late_by=350))

    assert "50 rows" in worker._run_model_walkforward({"model_id": 5})["error"]


def test_feature_compute_keeps_each_features_own_history(pit_matrix):
    """A late feature gets no invented history and does not cost the others theirs."""
    pit_matrix(_matrix(n=400, late_by=300))

    features = worker.run_feature_compute({"feature_ids": [OLD, NEW]})["output"]["features"]

    assert f"{OLD}_zscore" in features
    assert f"{NEW}_zscore" not in features, "100 real rows cannot support a 252-day z-score"
    assert f"{NEW}_slope" in features


def test_model_jobs_report_too_little_shared_history_instead_of_fitting(pit_matrix):
    pytest.importorskip("sklearn")
    pit_matrix(_matrix(n=400, late_by=375))
    assert "25 rows" in worker.run_regime_detect({"feature_ids": [OLD, NEW]})["error"]

    pit_matrix(_matrix() * np.nan)
    assert "error" in worker.run_hypothesis_test({"feature_ids": [OLD, NEW]})
