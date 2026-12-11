"""Trade-ticket field bounds (#1583).

Domain (``trading/contagion_to_ticket._build_single_ticket``): a ticket whose
margin, spot, IV, strike or premium is not a finite usable number is refused
with a reason, never built with a direction read off NaN or a $0.00 price;
non-finite dealer levels and max pain are dropped to None. The signal and
dealer loaders are stubbed here. API (``api/routers/trade_tickets._validated_ticket``): every numeric
field leaves the route in range or as None, so the response is valid JSON and
no out-of-range number reaches the page.
"""

from __future__ import annotations

import json
import math
from datetime import datetime, timezone
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from api.routers.trade_tickets import MAX_TICKET_PRICE, _validated_ticket
from trading import contagion_to_ticket as ctt


def _prediction() -> Any:
    p = MagicMock()
    p.id = 12
    p.shock_node = "tsmc"
    p.shock_type = "supply_disruption"
    p.magnitude = 0.3
    p.simulated_at = datetime(2026, 4, 11, 2, 0, tzinfo=timezone.utc)
    return p


def _signal(**over: Any) -> dict[str, Any]:
    s = {"ticker": "AAPL", "signal_date": None, "put_call_ratio": 0.9, "max_pain": 178.0,
         "iv_skew": 0.05, "spot_price": 180.0, "iv_atm": 0.30, "near_expiry": None}
    s.update(over)
    return s


def _build(margin: Any = -0.023, **signal_over: Any) -> tuple[dict | None, str | None]:
    victim = {"id": "aapl", "tier": 1, "margin_impact_pct": margin, "path": ["tsmc", "aapl"]}
    with patch.object(ctt, "_load_options_signal", return_value=_signal(**signal_over)), \
         patch.object(ctt, "_load_dealer_context", return_value=None):
        return ctt._build_single_ticket(MagicMock(), _prediction(), victim, 0.6, 10)


def test_a_clean_ticket_is_built() -> None:
    ticket, why = _build()
    assert why is None and ticket is not None
    assert ticket["direction"] == "short"
    for k in ("strike", "entry_premium", "target_premium", "stop_premium"):
        assert math.isfinite(ticket[k]) and ticket[k] > 0
    json.dumps(ticket, allow_nan=False)


@pytest.mark.parametrize("margin", [float("nan"), float("inf"), None, "abc"])
def test_a_margin_that_is_not_a_number_is_refused_not_a_direction(margin: Any) -> None:
    ticket, why = _build(margin=margin)
    assert ticket is None and why == "margin_impact not a finite number"


@pytest.mark.parametrize("spot", [float("nan"), float("inf"), 0.0, -1.0, None])
def test_a_spot_that_is_not_a_price_is_refused(spot: Any) -> None:
    ticket, why = _build(spot_price=spot)
    assert ticket is None and why == "spot price not a finite positive number"


@pytest.mark.parametrize("iv", [float("nan"), float("inf"), 0.0, -0.2])
def test_an_iv_that_cannot_price_is_refused_by_name(iv: float) -> None:
    # A stored IV of 0 was priced at the 0.30 default before #1583 (``iv or 0.30``); it is now refused.
    ticket, why = _build(iv_atm=iv)
    assert ticket is None and why == "iv_atm not a finite positive number"


@pytest.mark.parametrize("margin", [1e300, -1e300, 10.5])
def test_a_huge_margin_is_refused_not_a_500(margin: float) -> None:
    ticket, why = _build(margin=margin)
    assert ticket is None and why.startswith("margin_impact out of range")


def _build_with_ctx(ctx: dict, margin: float = 0.03) -> tuple[dict | None, str | None]:
    victim = {"id": "aapl", "tier": 1, "margin_impact_pct": margin, "path": ["tsmc", "aapl"]}
    with patch.object(ctt, "_load_options_signal", return_value=_signal()), \
         patch.object(ctt, "_load_dealer_context", return_value=ctx):
        return ctt._build_single_ticket(MagicMock(), _prediction(), victim, 0.6, 10)


def test_non_finite_dealer_levels_are_dropped_and_the_ticket_is_strict_json() -> None:
    nan = float("nan")
    ticket, why = _build_with_ctx({"gamma_wall": nan, "put_wall": nan, "call_wall": float("inf"),
                                   "flip_level": float("-inf"), "regime": "SHORT_GAMMA", "spot": nan})
    assert why is None
    ctx = ticket["dealer_gamma_context"]
    assert [ctx[k] for k in ("gamma_wall", "put_wall", "call_wall", "flip_level")] == [None] * 4
    assert ctx["regime"] == "SHORT_GAMMA"
    # An infinite call wall is absent: the long ticket falls back to the next level (max pain 178),
    # not to strike 0 and a refused ticket.
    assert ticket["direction"] == "long" and ticket["strike"] == pytest.approx(178.0)
    json.dumps(ticket, allow_nan=False)


def test_a_non_finite_magnitude_reads_na_in_the_thesis() -> None:
    victim = {"id": "aapl", "tier": 1, "margin_impact_pct": -0.023, "path": ["tsmc", "aapl"]}
    pred = _prediction()
    pred.magnitude = float("nan")
    with patch.object(ctt, "_load_options_signal", return_value=_signal()), \
         patch.object(ctt, "_load_dealer_context", return_value=None):
        ticket, why = ctt._build_single_ticket(MagicMock(), pred, victim, 0.6, 10)
    assert why is None and "magnitude n/a" in ticket["thesis"] and "nan" not in ticket["thesis"]


def test_a_non_finite_max_pain_is_dropped_not_used() -> None:
    ticket, why = _build(max_pain=float("nan"))
    assert why is None
    assert ticket["dealer_gamma_context"]["max_pain"] is None
    json.dumps(ticket, allow_nan=False)


# ── API boundary ───────────────────────────────────────────────────────────

@pytest.mark.parametrize("value,expected", [
    (1.5, 1.5), (180, 180.0), (MAX_TICKET_PRICE, MAX_TICKET_PRICE),
    (0, None), (0.0, None), (-1.0, None), (float("nan"), None), (float("inf"), None),
    (1e308, None), (10**400, None), ("1.5", None), (True, None), (None, None),
])
@pytest.mark.parametrize("field", ["strike", "entry_premium", "target_premium", "stop_premium",
                                   "invalidation_price", "underlying_price"])
def test_prices_are_finite_positive_and_bounded_or_none(field: str, value: Any, expected: Any) -> None:
    assert _validated_ticket({field: value})[field] == expected


@pytest.mark.parametrize("value,expected", [
    (-0.023, -0.023), (0.0, 0.0), (float("nan"), None), (float("-inf"), None), (10**400, None), ("x", None),
])
def test_margin_is_finite_or_none(value: Any, expected: Any) -> None:
    assert _validated_ticket({"margin_impact_pct": value})["margin_impact_pct"] == expected


@pytest.mark.parametrize("value,expected", [
    (7, 7), (0, 0), (-1, None), (7.5, None), (True, None), (None, None), (10**9, None),
])
def test_dte_is_whole_days_or_none(value: Any, expected: Any) -> None:
    assert _validated_ticket({"dte": value})["dte"] == expected


def test_dealer_levels_are_prices_or_none_and_other_keys_kept() -> None:
    t = {"dealer_gamma_context": {"gamma_wall": float("nan"), "max_pain": 178.0, "flip_level": 0.0,
                                  "put_wall": 1e308, "call_wall": None, "regime": "SHORT_GAMMA"}}
    out = _validated_ticket(t)["dealer_gamma_context"]
    assert out == {"gamma_wall": None, "max_pain": 178.0, "flip_level": None, "put_wall": None,
                   "call_wall": None, "regime": "SHORT_GAMMA"}
    assert t["dealer_gamma_context"]["gamma_wall"] != t["dealer_gamma_context"]["gamma_wall"]  # input untouched


def test_a_fully_bad_ticket_serializes_as_strict_json() -> None:
    bad = {"ticker": "aapl", "strike": float("nan"), "entry_premium": float("inf"), "kelly_size": 1e308,
           "confidence": -0.1, "margin_impact_pct": float("nan"), "dte": 3.0,
           "dealer_gamma_context": {"gamma_wall": float("-inf")}}
    json.dumps(_validated_ticket(bad), allow_nan=False)
