"""A ticket priced on the default IV says so (#1583 decision 2).

Owner's ruling, 2026-12-11: "flag the no-IV tickets instead of refusing them".
When the latest ``options_daily_signals`` row has no ``iv_atm`` the ticket
still issues, priced at the unchanged 0.30 default, and carries
``iv_basis = "default_0.30"``; a measured IV gives ``iv_basis = "measured"``.
The field reaches the API response and the journal metadata.
"""

from __future__ import annotations

import json
import sys
import types
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from api.routers import trade_tickets as tt_router
from api.routers.trade_tickets import MAX_TICKET_IV, _validated_ticket
from tests.test_contagion_tickets import (
    _make_engine,
    _signal_row_for,
    _synthetic_prediction_row,
)
from trading import contagion_to_ticket as ctt
from trading.options_recommender import estimate_premium


def _signal_row(ticker: str, iv: Any) -> tuple:
    row = list(_signal_row_for(ticker))
    row[6] = iv
    return tuple(row)


def _engine(aapl_iv: Any, nvda_iv: Any = 0.45):
    return _make_engine(
        prediction_row=_synthetic_prediction_row(),
        signals={"AAPL": _signal_row("AAPL", aapl_iv), "NVDA": _signal_row("NVDA", nvda_iv)},
        accuracy=(0.6, 10),
    )


def _tickets(engine) -> dict[str, dict]:
    with patch.object(ctt, "_load_dealer_context", return_value=None):
        tickets = ctt.generate_tickets_for_prediction(engine, prediction_id=12, journal=False)
    return {t["ticker"]: t for t in tickets}


def test_constants_are_the_ruling_and_the_unchanged_default():
    assert ctt.DEFAULT_IV_ATM == 0.30
    assert (ctt.IV_BASIS_MEASURED, ctt.IV_BASIS_DEFAULT) == ("measured", "default_0.30")


def test_a_null_iv_row_loads_as_missing_not_as_the_default():
    engine = _engine(None)
    signal = ctt._load_options_signal(engine, "AAPL")
    assert signal is not None and signal["iv_atm"] is None
    assert ctt._load_options_signal(engine, "NVDA")["iv_atm"] == 0.45


def test_a_measured_iv_prices_on_itself_and_says_measured():
    t = _tickets(_engine(0.45, 0.45))["aapl"]
    assert t["iv_basis"] == "measured" and t["iv_atm"] == 0.45
    assert (t["entry_premium"], t["target_premium"], t["stop_premium"]) == estimate_premium(
        180.0, 0.45, t["dte"])


def test_a_null_iv_still_issues_priced_at_the_default_and_flagged():
    tickets = _tickets(_engine(None))
    assert set(tickets) == {"aapl", "nvda"}              # issued, not refused
    t = tickets["aapl"]
    assert t["iv_basis"] == "default_0.30" and t["iv_atm"] == 0.30
    # The pricing is the default's, exactly as before this change.
    assert (t["entry_premium"], t["target_premium"], t["stop_premium"]) == estimate_premium(
        180.0, 0.30, t["dte"])
    # The other ticket in the same run keeps its measured basis.
    assert tickets["nvda"]["iv_basis"] == "measured"


def test_default_and_a_measured_030_price_the_same_but_read_differently():
    default = _tickets(_engine(None))["aapl"]
    measured = _tickets(_engine(0.30))["aapl"]
    for k in ("strike", "entry_premium", "target_premium", "stop_premium", "kelly_size", "dte"):
        assert default[k] == measured[k]
    assert (default["iv_basis"], measured["iv_basis"]) == ("default_0.30", "measured")


@pytest.mark.parametrize("iv", [float("nan"), float("inf"), 0.0, -0.2])
def test_a_stored_iv_that_cannot_price_is_still_refused(iv: float):
    assert "aapl" not in _tickets(_engine(iv))


def test_the_basis_reaches_the_api_response():
    engine = _engine(None)
    with patch.object(tt_router, "get_db_engine", return_value=engine), \
         patch.object(ctt, "_load_dealer_context", return_value=None):
        result = tt_router.tickets_for_prediction(prediction_id=12, write_journal=False, _token="tok")
    json.dumps(result, allow_nan=False)
    by_ticker = {t["ticker"]: t for t in result["tickets"]}
    assert by_ticker["aapl"]["iv_basis"] == "default_0.30" and by_ticker["aapl"]["iv_atm"] == 0.30
    assert by_ticker["nvda"]["iv_basis"] == "measured" and by_ticker["nvda"]["iv_atm"] == 0.45


def test_the_recent_route_keeps_the_basis():
    t = _tickets(_engine(None))["aapl"]
    with patch.object(tt_router, "generate_tickets_for_recent_predictions", return_value=[t]):
        result = tt_router.recent_tickets(since_hours=24, limit=None, write_journal=False, _token="tok")
    assert result["tickets"][0]["iv_basis"] == "default_0.30"


@pytest.mark.parametrize("value, expected", [
    ("measured", "measured"), ("default_0.30", "default_0.30"),
    ("guessed", None), ("", None), (None, None), (0.3, None), (["measured"], None),
])
def test_route_validates_the_basis(value: Any, expected: Any):
    assert _validated_ticket({"iv_basis": value})["iv_basis"] == expected


@pytest.mark.parametrize("value, expected", [
    (0.3, 0.3), (MAX_TICKET_IV, MAX_TICKET_IV), (0.0, None), (-0.1, None),
    (MAX_TICKET_IV + 0.1, None), (float("nan"), None), (float("inf"), None), ("0.3", None), (True, None),
])
def test_route_bounds_the_iv(value: Any, expected: Any):
    assert _validated_ticket({"iv_atm": value})["iv_atm"] == expected


def test_a_ticket_without_the_fields_keeps_its_shape():
    t = {"ticker": "aapl"}
    assert _validated_ticket(t) == t


def _journal_flags(ticket: dict) -> dict:
    captured: dict = {}

    class _FakeJournal:
        def __init__(self, db_engine=None):
            pass

        def log_decision(self, **kw):
            captured.update(kw)
            return 7

    fake_mod = types.ModuleType("journal.log")
    fake_mod.DecisionJournal = _FakeJournal
    with patch.dict(sys.modules, {"journal.log": fake_mod}):
        assert ctt.write_ticket_to_journal(MagicMock(), ticket, model_version_id=1) == 7
    return captured["contradiction_flags"]


def test_the_journal_records_the_basis_and_an_older_ticket_reads_unknown():
    t = _tickets(_engine(None))["aapl"]
    flags = _journal_flags(t)
    assert (flags["iv_basis"], flags["iv_atm"]) == ("default_0.30", 0.30)
    assert ctt.journal_ticket_basis(flags, "iv_basis") == "default_0.30"
    assert ctt.journal_ticket_basis(json.dumps(flags), "iv_basis") == "default_0.30"
    measured = _journal_flags(_tickets(_engine(0.45))["aapl"])
    assert ctt.journal_ticket_basis(measured, "iv_basis") == "measured"
    legacy = {k: v for k, v in t.items() if k not in ("iv_basis", "iv_atm")}
    flags = _journal_flags(legacy)
    assert (flags["iv_basis"], flags["iv_atm"]) == ("unknown", None)
    # A row written before the key existed has none: unknown, never measured.
    assert ctt.journal_ticket_basis({"confidence_basis": "backtest_accuracy"}, "iv_basis") == "unknown"
    # The confidence reader is unchanged: an IV value is not a confidence basis.
    assert ctt.journal_ticket_basis({"confidence_basis": "measured"}) == "unknown"
