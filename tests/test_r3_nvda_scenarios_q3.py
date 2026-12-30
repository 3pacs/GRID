"""R3 (#1085) scenarios on the Q3 basis: pinned inputs, cash arithmetic, timing counted once."""

import copy
import gzip
import json
import math

import pytest

from analysis import r3_nvda_bridge as base
from analysis import r3_nvda_bridge_q3 as q3
from analysis import r3_nvda_scenarios_q3 as s
from analysis.r3_nvda_ledger import REPO


def inputs():
    return [
        gzip.decompress((REPO / q3.FILING_PATH).read_bytes()),
        gzip.decompress((REPO / base.FILING_PATH).read_bytes()),
        (REPO / q3.COMPANION_PATH).read_bytes(),
        (REPO / s.REPORT_PATH).read_bytes(),
        (REPO / s.FROZEN_PATH).read_bytes(),
    ]


@pytest.fixture(scope="module")
def built():
    return s.build(*inputs())


@pytest.fixture(scope="module")
def start():
    return s.starting_point(*inputs()[:4])


@pytest.fixture(scope="module")
def cases(start):
    return s.assumptions(start, json.loads(inputs()[4]))


def test_companion_reproduces(built):
    assert (REPO / s.COMPANION_PATH).read_text(encoding="utf-8") == base.render(built)


@pytest.mark.parametrize("index", range(5))
def test_changed_input_is_refused(index):
    raws = inputs()
    raws[index] += b" "
    with pytest.raises(ValueError):
        s.build(*raws)


def test_commitment_rows_match_the_filing(start):
    supply = start["commitments"]["supply_and_capacity"]
    assert list(supply["by_year"].values()) == [69000, 203000, 92000, 10000, 8000, 8000]
    assert supply["total"] == 390000
    assert start["commitments"]["capital_expenditures"]["by_year"]["2028"] == 0


def test_commitment_row_that_does_not_add_up_is_refused():
    head = "Remainder of 2027 2028 2029 2030 2031 2032 and thereafter Total"
    rows = [
        head,
        "Supply and capacity $ 69 $ 203 $ 92 $ 10 $ 8 $ 8 $ 391",
        "Cloud service agreements 2 7 7 6 4 2 28",
        "Equity investments 5 11 2 2 \u2014 \u2014 20",
        "Capital expenditures 6 \u2014 \u2014 \u2014 \u2014 \u2014 6",
        head,
        "Neocloud cloud service agreements (1) $ \u2014 $ 6 $ 7 $ 6 $ 5 $ 8 $ 32",
    ]
    with pytest.raises(ValueError, match="does not add up"):
        s.commitment_table(rows)


def test_observed_basis(start):
    assert start["purchases"]["value"] == 29168 + 39724 - 31575
    assert start["receivable_days"]["value"] == pytest.approx(81033 / 115844 * 91)
    assert round(start["receivable_days"]["value"]) == 64  # NVIDIA reports 64
    assert start["share_of_commitments_taken"]["value"] == pytest.approx(37317 / 46000)


def test_every_assumption_has_a_reason(cases):
    for case in cases.values():
        for item in case.values():
            assert item["kind"] == "assumed" and item["why"].strip()
    with pytest.raises(ValueError, match="reason"):
        s.assume(1, " ")


def test_scenarios_differ_in_margin_commitments_and_timing(cases):
    assert cases["bear"]["gross_margin"]["value"] != cases["base"]["gross_margin"]["value"]
    assert cases["bear"]["commitments_taken"]["value"] == 1.0
    days = [cases[name]["receivable_days"]["value"][-1] for name in s.NAMES]
    assert days[0] > days[1] > days[2]


@pytest.mark.parametrize("name", s.NAMES)
def test_balances_roll_forward(start, cases, name):
    path = s.cash_path(start, cases[name])
    totals = {key: sum(step["timing"][key] for step in path) for key in path[0]["timing"]}
    assert totals["inventory"] == pytest.approx(start["inventory"]["value"] - path[-1]["closing_inventory"])
    assert totals["receivables"] == pytest.approx(start["receivables"]["value"] - path[-1]["closing_receivables"])
    bought = sum(step["purchases"] for step in path)
    cost = sum(step["revenue"] - step["gross_profit"] for step in path)
    assert path[-1]["closing_inventory"] == pytest.approx(start["inventory"]["value"] + bought - cost)
    for step in path:
        assert step["free_cash_flow"] == pytest.approx(
            step["free_cash_flow_before_timing"] + sum(step["timing"].values())
        )


def test_guided_quarter_has_fourteen_weeks(start, cases):
    path = s.cash_path(start, cases["base"])
    assert [step["weeks"] for step in path] == [14, 13, 13, 13]
    assert path[0]["revenue"] == pytest.approx(130000)
    assert path[1]["revenue"] == pytest.approx(130000 / 14 * 1.06 * 13)


def test_multiple_never_touches_timing(start, cases):
    case = cases["base"]
    one, two = (s.outcome(start, s._with(case, multiple=m)) for m in (10.0, 20.0))
    shares = start["diluted_shares"]["value"]
    yearly = one["free_cash_flow_before_timing"] * 52 / 53
    assert two["conditional_value_per_share"] - one["conditional_value_per_share"] == pytest.approx(yearly * 10 / shares)
    assert one["conditional_value_per_share"] == pytest.approx(
        (yearly * 10 + one["timing_total"] + start["net_cash"]["value"]) / shares
    )


def test_slower_collection_costs_cash_once(start, cases):
    case = cases["base"]
    later = s._with(case, receivable_days=[d + 10 for d in case["receivable_days"]["value"]])
    a, b = s.outcome(start, case), s.outcome(start, later)
    last = a["path"][-1]
    assert a["free_cash_flow"] - b["free_cash_flow"] == pytest.approx(last["revenue"] / 91 * 10)
    assert a["free_cash_flow_before_timing"] == pytest.approx(b["free_cash_flow_before_timing"])


def test_more_commitments_taken_never_raise_cash(start, cases):
    flows = [
        s.outcome(start, s._with(cases["base"], commitments_taken=x))["free_cash_flow"] for x in (0.6, 0.8, 1.0)
    ]
    assert flows == sorted(flows, reverse=True)


def test_buying_beyond_commitments_is_shown_not_hidden(start, cases):
    path = s.cash_path(start, s._with(cases["base"], commitments_taken=0.1))
    assert all(step["bought_beyond_commitments"] > 0 for step in path)
    assert path[-1]["closing_inventory"] == pytest.approx(start["inventory"]["value"])


@pytest.mark.parametrize(
    "change",
    [
        {"commitments_taken": 1.2},
        {"supply_slip": -0.1},
        {"gross_margin": [0.7, 0.7, 0.7]},
        {"gross_margin": [0.7, 0.7, 0.7, 1.0]},
        {"gross_margin": [0.7, 0.7, 0.7, math.nan]},
        {"receivable_days": [60, 60, 60, -1]},
        {"receivable_days": [60, 60, 60, math.nan]},
        {"commitments_taken": math.nan},
        {"weekly_growth": [0.1, math.nan, 0.1]},
        {"weekly_growth": [0.1]},
        {"weekly_growth": [0.1, -1.0, 0.1]},
        {"prepayments_not_replaced": -1.0},
        {"prepayments_not_replaced": 2739.0},
        {"q4_revenue": 0.0},
        {"q4_revenue": math.inf},
        {"multiple": 0.0},
    ],
)
def test_bad_assumptions_are_refused(start, cases, change):
    with pytest.raises((ValueError, TypeError)):
        s.outcome(start, s._with(cases["base"], **change))


def test_missing_observation_is_refused(start, cases):
    broken = copy.deepcopy(start)
    broken["receivables"] = base.unavailable("a balance")
    with pytest.raises((ValueError, TypeError)):
        s.outcome(broken, cases["base"])


def test_unknowns_stay_unknown(built):
    customer = built["conversion"]["customer_side"]
    assert customer["customer_orders"]["value"] is None
    assert customer["ledger_commitments_tied_to_revenue"]["value"] is None
    assert built["valuation"]["against_the_market_price"]["value"] is None
    assert all(share < 0.02 for share in customer["share_of_revenue_covered_at_most"].values())


def test_result_is_labelled_and_finite(built):
    assert "not forecasts" in built["label"]
    json.dumps(built, allow_nan=False)
    values = [built["scenarios"][name]["conditional_value_per_share"] for name in s.NAMES]
    assert values == sorted(values)


@pytest.mark.parametrize(
    "name,value",
    [("tax_rate", 1.0), ("tax_rate", -0.1), ("revenue", 0), ("purchases", 0), ("payable_days", 0), ("diluted_shares", 0)],
)
def test_bad_opening_figures_are_refused(start, cases, name, value):
    broken = copy.deepcopy(start)
    broken[name]["value"] = value
    with pytest.raises(ValueError):
        s.outcome(broken, cases["base"])


def synthetic():
    """Round numbers, so the expected results below can be worked out by hand."""

    def seen(value):
        return {"value": value, "kind": "observed"}

    start = {
        "revenue": seen(1300),
        "tax_rate": seen(0.2),
        "depreciation": seen(13),
        "stock_compensation": seen(26),
        "capex": seen(130),
        "inventory": seen(500),
        "payables": seen(300),
        "receivables": seen(700),
        "diluted_shares": seen(100),
        "net_cash": seen(1000),
        "deferred_revenue_current": seen(40),
        "purchases": seen(600),
        "payable_days": seen(49),
        "outlook_q4": {"operating_expenses": 0.0},
        "commitments": {
            "supply_and_capacity": {"by_year": {"2027_remainder": 1000, "2028": 2600}},
            "capital_expenditures": {"by_year": {"2027_remainder": 100}},
            "equity_investments": {"by_year": {"2027_remainder": 10, "2028": 40}},
        },
    }
    case = {
        "q4_revenue": 1400.0,
        "weekly_growth": [0.0, 0.0, 0.0],
        "gross_margin": [0.5] * 4,
        "commitments_taken": 1.0,
        "receivable_days": [49.0] * 4,
        "prepayments_not_replaced": 40.0,
        "multiple": 10.0,
        "supply_slip": 0.0,
    }
    return start, {name: s.assume(value, "synthetic") for name, value in case.items()}


def test_hand_worked_example():
    got = s.outcome(*synthetic())
    first, second = got["path"][:2]
    # 1400 revenue, 700 cost, 700 profit, 560 after tax, + 14 depreciation + 28 stock pay = 602; - 100 capital.
    assert first["operating_cash_flow_before_timing"] == pytest.approx(602)
    assert first["free_cash_flow_before_timing"] == pytest.approx(502)
    # Receivables stay at 100 a week x 7 = 700. 1000 bought against 700 used. Payables 1000 / 98 x 49 = 500.
    assert first["timing"] == pytest.approx(
        {"receivables": 0, "inventory": -300, "payables": 200, "customer_prepayments": -10}
    )
    assert first["free_cash_flow"] == pytest.approx(392)
    # 13 weeks: 520 after tax + 13 + 26 = 559, less 130 capital; buys the 650 it uses; payables fall to 350.
    assert second["free_cash_flow_before_timing"] == pytest.approx(429)
    assert second["timing"] == pytest.approx(
        {"receivables": 0, "inventory": 0, "payables": -150, "customer_prepayments": -10}
    )
    before, timing = 502 + 3 * 429, -300 + 50 - 40
    assert got["free_cash_flow"] == pytest.approx(before + timing)
    assert got["conditional_value_per_share"] == pytest.approx((before * 52 / 53 * 10 + timing + 1000) / 100)
    assert got["conditional_value_per_share_after_stock_compensation"] == pytest.approx(
        ((before - 28 - 3 * 26) * 52 / 53 * 10 + timing + 1000) / 100
    )
    assert got["cash_after_equity_commitments"]["closing_net_cash"] == pytest.approx(1000 + before + timing - 40)


def test_late_purchases_show_what_moved_and_what_filled_the_gap():
    start, case = synthetic()
    got = s.outcome(start, s._with(case, supply_slip=0.5))
    # 500 arrives against 700 used, so 200 is bought beyond the commitments. Then 325 + 500, then 650, 650.
    assert [step["bought_beyond_commitments"] for step in got["path"]] == pytest.approx([200, 0, 0, 0])
    assert got["commitments_moved_past_the_window"] == pytest.approx(325)
    assert got["revenue"] == pytest.approx(s.outcome(start, case)["revenue"])


def test_equity_commitments_use_cash_but_not_value(start, cases):
    more = copy.deepcopy(start)
    more["commitments"]["equity_investments"]["by_year"]["2027_remainder"] += 1000
    a, b = s.outcome(start, cases["base"]), s.outcome(more, cases["base"])
    assert a["conditional_value_per_share"] == b["conditional_value_per_share"]
    closing = [x["cash_after_equity_commitments"]["closing_net_cash"] for x in (a, b)]
    assert closing[0] - closing[1] == pytest.approx(1000)


def test_reading_for_an_earlier_decision_is_refused(built, capsys):
    with pytest.raises(ValueError, match="did not exist"):
        s.load(as_of="2026-12-09T00:00:00Z")
    with pytest.raises(ValueError):
        s.load(as_of="2027-01-01")  # no time zone
    with pytest.raises(TypeError):
        s.load()
    with pytest.raises(SystemExit):
        s.main([])
    assert s.load(as_of=s.BUILT_AT)["scenarios"] == built["scenarios"]
    capsys.readouterr()
    assert s.main(["--as-of", s.CURRENT_REVIEW]) == 0
    shown = json.loads(capsys.readouterr().out)
    assert shown["built_at"] == s.BUILT_AT and shown["as_of"] == s.CURRENT_REVIEW
    assert shown["review"]["person_reviewed"] is False
    assert all(shown["scenarios"][name]["review"]["person_reviewed"] is False for name in s.NAMES)
