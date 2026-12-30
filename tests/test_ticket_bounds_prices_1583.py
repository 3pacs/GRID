"""#1583 small review items 4 and 6: the margin bound is a horizon bound; sub-cent prices are flagged.

* Item 4: ``MAX_ABS_MARGIN_IMPACT`` is 1.0 (was 10). The expiry is |margin| x 180 days out, so a
  ticket is at most ~186 days out; the largest stored margin measured on 2026-12-11 was 0.079.
  The route bounds ``margin_impact_pct`` by the same constant.
* Item 6: a price below one cent is kept and named in ``data_issues`` by the route (the page shows
  "<$0.01" with a note); the producer cannot make one (premiums are rounded to cents, 0 refused).
"""

from __future__ import annotations

from datetime import date
from typing import Any

import pytest

from api.routers.trade_tickets import SUB_CENT_PRICE, _validated_ticket
from tests.test_ticket_field_bounds_1583 import _build, _prediction
from trading import contagion_to_ticket as ctt
from trading.options_recommender import DTE_SCALE_BY_IMPACT, MIN_DTE, pick_expiry


def test_the_bound_is_one_and_gives_a_real_horizon() -> None:
    assert ctt.MAX_ABS_MARGIN_IMPACT == 1.0
    _iso, dte = pick_expiry(_prediction().simulated_at, ctt.MAX_ABS_MARGIN_IMPACT)
    assert dte <= int(ctt.MAX_ABS_MARGIN_IMPACT * DTE_SCALE_BY_IMPACT) + 6 <= 186
    # The measured stored maximum (0.079) still picks the 14-day floor.
    assert pick_expiry(_prediction().simulated_at, 0.079)[1] < MIN_DTE + 7


@pytest.mark.parametrize("margin", [1.0, -1.0, 0.99, -0.079])
def test_margins_within_the_bound_issue(margin: float) -> None:
    ticket, why = _build(margin=margin)
    assert why is None and ticket is not None
    assert (date.fromisoformat(ticket["expiry"]) - _prediction().simulated_at.date()).days <= 186


@pytest.mark.parametrize("margin", [1.0001, -1.5, 9.9, -9.9])
def test_margins_beyond_the_bound_are_refused(margin: float) -> None:
    # 9.9 used to give an expiry about 1,780 days out.
    ticket, why = _build(margin=margin)
    assert ticket is None and why.startswith("margin_impact out of range")


@pytest.mark.parametrize(("value", "expected"), [
    (0.5, 0.5), (1.0, 1.0), (-1.0, -1.0), (1.5, None), (-9.9, None), (1e6, None),
])
def test_route_bounds_the_margin_by_the_same_constant(value: float, expected: Any) -> None:
    assert _validated_ticket({"margin_impact_pct": value})["margin_impact_pct"] == expected


def test_a_sub_cent_price_is_kept_and_flagged() -> None:
    out = _validated_ticket({"strike": 180.0, "entry_premium": 1e-7, "stop_premium": 0.001,
                             "target_premium": 2.5})
    assert out["entry_premium"] == 1e-7 and out["stop_premium"] == 0.001      # not hidden
    assert out["data_issues"] == ["sub_cent_price:entry_premium", "sub_cent_price:stop_premium"]


def test_a_clean_ticket_has_no_data_issues_key() -> None:
    out = _validated_ticket({"strike": 180.0, "entry_premium": SUB_CENT_PRICE, "target_premium": 2.0})
    assert "data_issues" not in out


def test_the_producer_cannot_make_a_sub_cent_premium() -> None:
    ticket, why = _build(spot_price=0.5, iv_atm=0.05)       # the cheapest premium it can price
    assert why is None and ticket is not None
    for k in ("entry_premium", "target_premium", "stop_premium"):
        assert ticket[k] >= SUB_CENT_PRICE
