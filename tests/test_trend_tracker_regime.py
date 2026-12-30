"""The trend tracker's regime category reads ``regime_history`` as schema.sql declares it, and says when it can't."""

from __future__ import annotations

import re
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest

from intelligence import trend_tracker as T


def _engine(rows):
    engine = MagicMock()
    engine.connect.return_value.__enter__.return_value.execute.return_value.fetchall.return_value = rows
    return engine


def _broken_engine():
    engine = MagicMock()
    engine.connect.side_effect = RuntimeError('column "regime_label" does not exist')
    return engine


@pytest.fixture(autouse=True)
def _no_feature_series(monkeypatch):
    monkeypatch.setattr(T, "_query_feature_series", lambda *a, **k: pd.Series(dtype=float))


def test_query_names_only_columns_regime_history_has():
    engine = _engine([])
    assert T._query_latest_regime(engine) == {"current": "UNKNOWN", "history": []}
    sql = str(engine.connect.return_value.__enter__.return_value.execute.call_args[0][0])
    named = re.search(r"SELECT\s+(.*?)\s+FROM\s+regime_history\s+ORDER BY\s+(\w+)", sql, re.S)
    schema = (Path(__file__).resolve().parents[1] / "schema.sql").read_text(encoding="utf-8")
    body = re.search(r"CREATE TABLE IF NOT EXISTS regime_history \((.*?)\n\);", schema, re.S).group(1)
    columns = set(re.findall(r"^    (\w+)\s+(?:DATE|TEXT|DOUBLE|TIMESTAMPTZ)", body, re.M))
    assert {c.strip() for c in named.group(1).split(",")} | {named.group(2)} <= columns


def test_a_regime_change_is_reported_with_the_date_of_its_data():
    engine = _engine([
        ("FRAGILE", 0.8, date(2026, 12, 18), date(2026, 12, 17)),
        ("GROWTH", 0.7, date(2026, 12, 17), date(2026, 12, 16)),
    ])
    [trend] = T._analyze_regime(engine, 90)
    assert trend.name == "Regime Shift: GROWTH -> FRAGILE"
    assert (trend.started, trend.confidence) == ("2026-12-18", 0.8)
    assert trend.supporting_evidence[0] == "Label for 2026-12-18, computed from data through 2026-12-17"


def test_a_held_regime_says_when_the_data_date_is_unknown():
    engine = _engine([
        ("NEUTRAL", 0.6, date(2026, 12, 18), None),
        ("neutral", 0.6, date(2026, 12, 17), None),
    ])
    [trend] = T._analyze_regime(engine, 90)
    assert trend.name == "Regime: NEUTRAL (Holding)"
    assert "Label for 2026-12-18, computed from data through an unrecorded date" in trend.supporting_evidence


def test_a_failed_regime_read_is_not_reported_as_no_trend():
    with pytest.raises(RuntimeError):
        T._query_latest_regime(_broken_engine())
    report = T.analyze_trends(_broken_engine())
    assert report["category_summaries"]["regime"]["headline"] == "Unavailable: analysis failed"
    assert report["category_summaries"]["momentum"]["headline"] == "No significant trends detected"
    assert "Not analysed (the analysis failed): regime." in report["narrative"]


def test_an_empty_table_is_no_trend_not_a_failure():
    report = T.analyze_trends(_engine([]))
    assert report["category_summaries"]["regime"]["headline"] == "No significant trends detected"
    assert "Not analysed" not in report["narrative"]
