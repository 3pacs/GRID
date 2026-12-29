"""R3 (#1432) revenue -> cash bridge: pinned companion plus fail-closed rules."""

import copy
import gzip
import hashlib
import json

import pytest

from analysis import r3_nvda_bridge as b
from analysis.r3_nvda_ledger import FROZEN_FILES, REPO


def inputs():
    return [
        gzip.decompress((REPO / b.FACTS_PATH).read_bytes()),
        gzip.decompress((REPO / b.FILING_PATH).read_bytes()),
        (REPO / b.CASH_PATH).read_bytes(),
        (REPO / b.LEDGER_PATH).read_bytes(),
    ]


@pytest.fixture(scope="module")
def companion():
    return b.build(*inputs())


def timing(companion, period):
    return {k: v["value"] for k, v in companion["periods"][period]["cash_timing"]["parts"].items()}


def test_committed_companion_reproduces_and_frozen_files_are_untouched(companion):
    assert (REPO / b.COMPANION_PATH).read_text(encoding="utf-8") == b.render(companion)
    for path, digest in FROZEN_FILES.items():
        assert hashlib.sha256((REPO / path).read_bytes()).hexdigest() == digest


@pytest.mark.parametrize("index", range(4))
def test_changed_input_bytes_are_refused(index):
    changed = inputs()
    changed[index] += b" "
    with pytest.raises(ValueError, match="hash mismatch"):
        b.build(*changed)


# criterion 3


def test_operating_bridge_matches_the_filed_statement(companion):
    q2 = companion["periods"]["Q2"]["operating_bridge"]
    assert q2["lines"]["revenue"]["value"] == 96221
    assert q2["lines"]["gross_profit"]["value"] == 72142
    assert q2["lines"]["operating_income"]["value"] == 63734
    assert q2["lines"]["net_income"]["value"] == 59688
    assert {line["kind"] for line in q2["lines"].values()} == {"observed"}
    assert q2["gross_margin_by_product"]["value"] is None


def test_missing_line_is_unavailable_and_a_broken_statement_is_refused(companion):
    lines = copy.deepcopy(companion["periods"]["Q2"]["operating_bridge"]["lines"])
    lines["cost_of_revenue"]["value"] += 50
    with pytest.raises(ValueError, match="does not add up"):
        b.operating_bridge(lines)
    lines["cost_of_revenue"] = b.unavailable("CostOfRevenue")
    result = b.operating_bridge(lines)
    assert result["status"] == "UNAVAILABLE" and result["missing"] == ["cost_of_revenue"]
    assert "derived" not in result


def test_absent_and_ambiguous_facts():
    row = {"start": None, "end": "2026-07-26", "accn": "a", "filed": "2026-08-26", "val": 5_000_000}
    facts = {"facts": {"us-gaap": {"X": {"units": {"USD": [row, {**row, "val": 6_000_000}]}}}}}
    missing = b.read_fact(facts, "Y", None, "2026-07-26", "a")
    assert missing["value"] is None and missing["missing"]
    with pytest.raises(ValueError, match="ambiguous"):
        b.read_fact(facts, "X", None, "2026-07-26", "a")


# criteria 4 and 6


@pytest.mark.parametrize("period,cfo", [("Q1", 50344), ("Q2", 24077), ("H1", 74421)])
def test_cash_parts_add_to_reported_operating_cash_flow(companion, period, cfo):
    assert sum(timing(companion, period).values()) == cfo


def test_second_quarter_cash_drop_is_split_into_named_parts(companion):
    swing = companion["q1_to_q2_operating_cash_flow_swing"]
    assert swing["total"] == 24077 - 50344 == sum(swing["parts"].values())
    assert swing["parts"]["income_tax_accrued_not_yet_paid"] == (5206 - 10638) - (10638 - 2669)
    assert swing["parts"]["receivables_residual"] == -20435
    taxes = [companion["periods"][p]["cash_timing"]["cash_taxes_implied"]["value"] for p in ("Q1", "Q2", "H1")]
    assert taxes[0] + taxes[1] == pytest.approx(taxes[2], abs=b.ROUNDING)


def test_only_dated_items_are_called_temporary_and_nothing_is_called_persistent(companion):
    parts = companion["periods"]["Q2"]["cash_timing"]["parts"]
    assert {k for k, v in parts.items() if v["persistence"] == b.TEMPORARY} == {
        "income_tax_accrued_not_yet_paid",
        "customer_prepayments_and_deferred_revenue",
    }
    assert not [k for k, v in parts.items() if v["persistence"] == b.PERSISTENT]
    for part in parts.values():
        with pytest.raises(ValueError, match="only a persistent"):
            b.capitalise(part, 28)


def test_temporary_delay_is_a_dated_path_that_conserves_cash():
    path = b.shock_path({"2027Q1": 19075.0}, {"2027Q2": 10000.0, "2027Q3": 9075.0}, why="illustration")
    assert [s["still_outstanding"] for s in path["path"]] == [19075.0, 9075.0, 0.0]
    assert path["net_cash_effect"] == path["not_recovered"] == 0
    partial = b.shock_path({"2027Q1": 100.0}, {"2027Q2": 60.0}, why="illustration")
    assert partial["not_recovered"] == 40 and partial["net_cash_effect"] == -40
    with pytest.raises(ValueError, match="more cash recovered"):
        b.shock_path({"2027Q2": 10.0}, {"2027Q1": 10.0}, why="illustration")
    with pytest.raises(ValueError, match="written reason"):
        b.shock_path({"2027Q1": 1.0}, {}, why=" ")
    with pytest.raises(ValueError, match="at least one"):
        b.shock_path({}, {}, why="illustration")


# criterion 5


def test_cash_flow_conventions(companion):
    h1 = companion["periods"]["H1"]["conventions"]
    assert h1["issuer_free_cash_flow"]["value"] == 69895
    rate = h1["interest_tax_rate"]["value"]
    assert h1["fcff"]["value"] == round(74421 - 4434 + (329 - 1037) * (1 - rate))
    assert h1["fcfe"]["value"] == 74421 - 4434 - 92 + 24896
    assert h1["interest_tax_rate"]["kind"] == "assumed"
    for quarter in ("Q1", "Q2"):
        fcfe = companion["periods"][quarter]["conventions"]["fcfe"]
        assert fcfe["value"] is None and fcfe["missing"]
    assert companion["valuation_convention"]["net_cash"]["value"] == 22443 + 34143 - 33366
    assert companion["valuation_convention"]["value_per_share"]["value"] is None


def test_net_borrowing_subtracts_repayments_and_must_match_the_balance_sheet(companion):
    borrowed = companion["periods"]["H1"]["conventions"]["fcfe"]["net_borrowing"]
    assert borrowed["value"] == 24896 and borrowed["repayments"] == {}
    assert borrowed["debt_change_not_from_cash"] == (33366 - 8468) - 24896
    lines = {"Proceeds related to issuance of debt, net of costs": 500, "Repayment of debt": -200, "Dividends paid": -9}
    debt = {"value": 1000}, {"value": 1300}
    result = b.net_borrowing(lines, *debt)
    assert result["value"] == 300 and result["repayments"] == {"Repayment of debt": -200}
    del lines["Repayment of debt"]
    assert b.net_borrowing(lines, *debt)["value"] is None


def test_financing_section_adds_to_the_reported_total():
    lines = b.financing_section(inputs()[1])
    assert sum(lines.values()) == -27459
    changed = inputs()[1].replace(b"24,896", b"24,000")
    assert changed != inputs()[1]
    with pytest.raises(ValueError, match="do not add"):
        b.financing_section(changed)


def test_net_cash_is_added_once_and_only_to_fcff():
    flow = {"value": 100.0, "persistence": b.PERSISTENT, "evidence": "synthetic"}
    common = {"multiple": 10, "shares": 10}
    fcff, fcfe = {**flow, "convention": "FCFF"}, {**flow, "convention": "FCFE"}
    assert b.equity_value_per_share(convention="FCFF", cash_flow=fcff, net_cash=50, **common) == 105
    assert b.equity_value_per_share(convention="FCFE", cash_flow=fcfe, net_cash=None, **common) == 100
    for convention, cash_flow, net_cash in (
        ("FCFE", fcfe, 50),
        ("FCFF", fcff, None),
        ("FCFF", fcfe, 50),
        ("ISSUER", flow, 50),
    ):
        with pytest.raises(ValueError):
            b.equity_value_per_share(convention=convention, cash_flow=cash_flow, net_cash=net_cash, **common)


# criterion 2


def usd(value, unit="millions"):
    return {"value": value, "currency": "USD", "unit": unit}


def lot(**changes):
    base = {
        "ledger_ids": ["synthetic"],
        "lot_id": "lot-1",
        "view": "direct",
        "period_start": "2026-07-27",
        "period_end": "2026-10-25",
        "nvidia_consideration": usd(100),
        "milestone": "delivered",
        "milestone_date": "2026-09-01",
        "recognition_rule": "on_delivery",
        "cancellation_rights": "none_after_delivery",
        "scenario_assumption": "none, observed",
    }
    return {**base, **changes}


def test_direct_and_channel_views_of_one_lot_count_once():
    assert b.recognised_revenue([lot(), lot(view="channel")])["value"] == 100
    assert b.recognised_revenue([lot(), lot(lot_id="lot-2")])["value"] == 200
    conflict = b.recognised_revenue([lot(), lot(view="channel", nvidia_consideration=usd(120))])
    assert conflict["value"] is None and "disagree" in conflict["missing"][0]


@pytest.mark.parametrize("field", b.DRIVER_REQUIRED)
def test_each_missing_term_makes_the_total_unavailable(field):
    result = b.recognised_revenue([lot(), lot(**{"lot_id": "lot-2", field: None})])
    assert result["value"] is None and field in result["missing"][0]


def test_units_are_normalized_and_an_amount_without_them_is_refused():
    assert b.recognise_driver(lot(nvidia_consideration=usd(100, "ones")))["value"] == 0.0001
    assert b.recognise_driver(lot(nvidia_consideration=usd(0.1, "billions")))["value"] == 100
    same = [lot(), lot(view="channel", nvidia_consideration=usd(0.1, "billions"))]
    assert b.recognised_revenue(same)["value"] == 100
    differs = [lot(), lot(view="channel", nvidia_consideration=usd(100, "ones"))]
    assert b.recognised_revenue(differs)["value"] is None
    for bad in (100, {"value": 100, "currency": "USD"}, {**usd(100), "currency": "EUR"}, usd(-1), usd(True)):
        assert b.recognise_driver(lot(nvidia_consideration=bad))["value"] is None


@pytest.mark.parametrize(
    "changes",
    [
        {"recognition_rule": "on_acceptance"},
        {"cancellation_rights": "none_after_acceptance"},
        {"cancellation_rights": "cancellable"},
        {"recognition_rule": "as agreed"},
        {"view": "press"},
        {"period_end": "2026-13-45"},
        {"period_start": "2026-7-27"},
        {"period_start": "2026-10-25", "period_end": "2026-07-27"},
        {"milestone_date": "2026-11-01"},
    ],
)
def test_unmet_or_unknown_terms_are_unavailable(changes):
    result = b.recognise_driver(lot(**changes))
    assert result["value"] is None and result["missing"]


def test_acceptance_terms_are_met_by_acceptance_and_conflicting_terms_are_refused():
    strict = {"recognition_rule": "on_acceptance", "cancellation_rights": "none_after_acceptance"}
    assert b.recognise_driver(lot(milestone="accepted", **strict))["value"] == 100
    accepted = lot(milestone="accepted")
    for field, term in strict.items():
        conflict = b.recognised_revenue([accepted, {**accepted, "view": "channel", field: term}])
        assert conflict["value"] is None and "disagree" in conflict["missing"][0]


def test_undelivered_lots_and_nvidia_obligations_are_not_revenue():
    assert b.recognise_driver(lot(milestone="ordered"))["value"] is None
    with pytest.raises(ValueError, match="never be NVIDIA revenue"):
        b.recognise_driver(lot(nvidia_obligation=True))


def test_no_ledger_commitment_is_turned_into_nvidia_revenue(companion):
    drivers = companion["recognition"]["drivers"]
    assert len(drivers) == 26
    for driver in drivers:
        assert driver["nvidia_revenue"]["value"] is None
        assert "nvidia_consideration" in driver["nvidia_revenue"]["missing"]


def test_revenue_total_ties_to_the_deferred_revenue_roll(companion):
    total = companion["recognition"]["issuer_total"]
    roll = total["deferred_revenue_roll"]
    assert roll["opening"]["value"] + roll["additions"]["value"] + roll["recognized"]["value"] == 6412
    parts = total["from_customer_prepayments_and_deferred_revenue"]["value"]
    assert parts + total["not_through_deferred_revenue"]["value"] == total["revenue"]["value"] == 177837


# criterion 7


def walk(node, path=""):
    if isinstance(node, dict):
        yield path, node
        for key, value in node.items():
            yield from walk(value, f"{path}/{key}")
    elif isinstance(node, list):
        for index, value in enumerate(node):
            yield from walk(value, f"{path}/{index}")


def test_every_missing_value_names_its_gap(companion):
    gaps = [(p, n) for p, n in walk(companion) if n.get("status") == "UNAVAILABLE"]
    assert gaps
    for path, node in gaps:
        assert node["missing"] and node.get("value") is None, path


def test_coverage_counts_unmatched_drivers(companion):
    unknown = companion["coverage"]["unknown"]
    assert unknown["ledger_drivers_without_nvidia_dollars"] == unknown["ledger_drivers"] == 26
    assert unknown["order_book_of_one_year_or_less"]["value"] is None


def test_third_quarter_uses_only_transcribed_figures(companion):
    text = (REPO / "docs/research/r3-nvda/post-report-q3fy27.md").read_text(encoding="utf-8")
    q3 = companion["q3_partial"]
    for fact in q3["reported"].values():
        assert fact["quote"] in text and fact["source_sha256"] in text
    moved = q3["receivables_at_constant_days"]["value"] + q3["receivables_residual"]["value"]
    assert moved == -(81033 - 63059)
    assert q3["operating_bridge"]["value"] is None


def test_check_mode_reports_a_stale_companion(tmp_path, monkeypatch, capsys):
    assert b.main(["--check"]) == 0
    stale = tmp_path / "stale.json"
    stale.write_text(json.dumps({}), encoding="utf-8")
    monkeypatch.setattr(b, "COMPANION_PATH", stale)
    assert b.main(["--check"]) == 1
    assert "differs" in capsys.readouterr().out
