"""The flow timeline's FOMC and CPI dates come from the shared release calendar, not a 2026 list."""
from __future__ import annotations

import sys
from datetime import date
from types import SimpleNamespace

from api.routers import derivatives


def test_macro_catalysts_cross_the_year_end(monkeypatch):
    monkeypatch.setitem(sys.modules, "yfinance", SimpleNamespace(Ticker=lambda _t: SimpleNamespace(calendar=None)))
    out = derivatives._generate_catalysts(date(2026, 12, 1), date(2027, 2, 28), "SPY")
    assert [(c["date"], c["type"], c["label"]) for c in out] == [
        ("2026-12-09", "fomc", "FOMC Decision"),
        ("2026-12-10", "cpi", "CPI Release"),
        ("2027-01-13", "cpi", "CPI Release"),
        ("2027-01-27", "fomc", "FOMC Decision"),
        ("2027-02-11", "cpi", "CPI Release"),
    ]
