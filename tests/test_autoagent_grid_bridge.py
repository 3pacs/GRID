"""The AutoAgent bridge binds the values of its energy-news query."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from unittest.mock import MagicMock

import pytest

_BRIDGE = (
    Path(__file__).resolve().parent.parent
    / "autoagent" / "tasks" / "grid-signal-eog" / "files" / "grid_bridge.py"
)


@pytest.mark.unit
def test_energy_news_query_binds_the_window_and_the_keywords(monkeypatch):
    spec = importlib.util.spec_from_file_location("grid_bridge_under_test", _BRIDGE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    conn = MagicMock()
    conn.__enter__.return_value = conn
    cursor = conn.cursor.return_value
    cursor.fetchall.return_value = [{"title": "OPEC cuts"}]
    monkeypatch.setattr(module.GridBridge, "_connect", lambda self: conn)

    assert module.GridBridge().get_energy_news_context(days=3) == [{"title": "OPEC cuts"}]

    sql, params = cursor.execute.call_args.args
    assert "make_interval(days => %(days)s)" in sql
    assert "LOWER(title) LIKE ANY(%(patterns)s)" in sql
    assert params["days"] == 3
    assert {"%opec%", "%natural gas%"} <= set(params["patterns"])
    assert "opec" not in sql
