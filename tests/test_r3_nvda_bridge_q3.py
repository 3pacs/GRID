"""R3 (#1432) Q3 FY2027 bridge: pinned 10-Q, nine months less first half, fail-closed rules."""

import copy
import gzip
import hashlib
import json

import pytest

from analysis import r3_nvda_bridge as base
from analysis import r3_nvda_bridge_q3 as b
from analysis.r3_nvda_cash_source import Rows
from analysis.r3_nvda_ledger import REPO


def inputs():
    return [
        gzip.decompress((REPO / b.FILING_PATH).read_bytes()),
        gzip.decompress((REPO / base.FILING_PATH).read_bytes()),
        (REPO / base.CASH_PATH).read_bytes(),
        (REPO / base.COMPANION_PATH).read_bytes(),
    ]


@pytest.fixture(scope="module")
def built():
    return b.build(*inputs())


@pytest.fixture(scope="module")
def rows():
    parser = Rows()
    parser.feed(inputs()[0].decode("utf-8"))
    return parser.rows


def test_committed_companion_reproduces(built):
    assert (REPO / b.COMPANION_PATH).read_text(encoding="utf-8") == base.render(built)


def test_first_half_companion_is_unchanged():
    path = REPO / base.COMPANION_PATH
    assert path.read_text(encoding="utf-8") == base.render(base.build_from_repo(REPO))


@pytest.mark.parametrize("index", range(4))
def test_changed_input_bytes_are_refused(index):
    changed = inputs()
    changed[index] += b" "
    with pytest.raises(ValueError, match="hash mismatch"):
        b.build(*changed)


@pytest.mark.parametrize(
    "path",
    [
        ("balances", "Q2", "taxes_payable_current"),
        ("valuation_convention", "net_cash", "parts", "total_debt"),
        ("periods", "Q2", "cash_timing", "parts", "receivables_residual"),
    ],
)
def test_altered_first_half_values_are_refused(path):
    changed = inputs()
    bridge = json.loads(changed[3])
    node = bridge
    for key in path:
        node = node[key]
    node["value"] += 1
    changed[3] = base.render(bridge).encode("utf-8")
    with pytest.raises(ValueError, match="first-half bridge"):
        b.build(*changed)


def test_fixture_is_the_filing_without_the_web_servers_scripts():
    raw = inputs()[0]
    facts = json.loads((REPO / base.FIXTURES / "nvda-20261025.provenance.json").read_text(encoding="utf-8"))
    assert hashlib.sha256(raw).hexdigest() == facts["sha256"] == b.FILING_SHA256
    assert len(raw) == facts["bytes"]
    assert facts["downloaded_bytes"] - facts["bytes"] == 473
    assert b"<script" not in raw and b"<noscript" not in raw


def test_operating_bridge_matches_the_filed_statement(built):
    lines = {k: v["value"] for k, v in built["operating_bridge"]["lines"].items()}
    assert lines["revenue"] == 115844
    assert lines["gross_profit"] == 86676
    assert lines["operating_income"] == 77520
    assert lines["net_income"] == 65287
    assert set(built["operating_bridge"]["rounding_gaps"].values()) == {0}


def test_quarter_is_nine_months_less_first_half_and_adds_to_cash_flow(built):
    cash = built["cash_lines"]
    for line in cash.values():
        assert line["value"] == line["nine_months"] - line["first_half"]
    assert cash["cfo"]["value"] == 122675 - 74421 == 48254
    assert sum(cash[name]["value"] for name in b.CASH) == 48254
    assert sum(part["value"] for part in built["cash_timing"]["parts"].values()) == 48254


def test_swing_from_second_quarter_adds_up(built):
    swing = built["q2_to_q3_operating_cash_flow_swing"]
    assert swing["total"] == sum(swing["parts"].values()) == 48254 - 24077
    assert swing["parts"]["income_tax_accrued_not_yet_paid"] == 1454 - (-5432)


def test_tax_item_is_the_change_in_the_payable_balance(built):
    parts = built["cash_timing"]["parts"]
    assert parts["income_tax_accrued_not_yet_paid"]["value"] == 6660 - 5206
    assert "does not report the amount" in parts["income_tax_accrued_not_yet_paid"]["meaning"]


def test_free_cash_flow_on_each_basis(built):
    found = built["conventions"]
    assert found["issuer_free_cash_flow"]["value"] == 43777
    assert found["fcff"]["value"] == 43682
    assert found["fcfe"]["value"] == 43777 - 1000
    assert found["fcfe"]["net_borrowing"]["repayments"] == {"Repayment of debt": -1000}
    assert built["net_cash"]["value"] == 29089 + 24423 - 32371


def test_recognition_ties_to_the_deferred_revenue_roll(built):
    found = built["recognition"]
    roll = {k: v["value"] for k, v in found["deferred_revenue_roll"]["nine_months"].items()}
    assert roll["opening"] + roll["additions"] + roll["recognized"] == roll["closing"] == 2738 + 2174
    assert found["from_customer_prepayments_and_deferred_revenue"]["value"] == 29911 - 13869
    assert found["remaining_performance_obligations_contracts_over_one_year"]["value"] == 3900
    assert found["linked_to_ledger"]["value"] is None


def test_missing_or_repeated_row_is_refused(rows):
    with pytest.raises(ValueError, match="missing or ambiguous"):
        b.observe(["Revenue $ 1 $ 2", "Revenue $ 3 $ 4"], "Revenue")
    with pytest.raises(ValueError, match="missing or ambiguous"):
        b.observe(["Revenue \u2014 $ 2"], "Revenue")
    with pytest.raises(ValueError, match="section not found"):
        b.section(rows, "No such statement", "Net income")


def test_cash_flow_that_does_not_add_up_is_refused(rows):
    changed = copy.copy(rows)
    at = next(i for i, row in enumerate(rows) if row.startswith("Losses from derivatives, net"))
    changed[at] = "Losses from derivatives, net 830 \u2014"
    with pytest.raises(ValueError, match="do not add"):
        b.nine_months(changed)


def test_control_statements_are_quoted_from_the_filing(built):
    text = b.page_text(inputs()[0])
    assert all(quote in text for quote in built["source_quality"]["quotes"])


def test_check_mode_reports_a_stale_companion(tmp_path, monkeypatch, capsys):
    stale = tmp_path / "stale.json"
    stale.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(b, "COMPANION_PATH", stale)
    assert b.main(["--check"]) == 1
    assert "differs" in capsys.readouterr().out
