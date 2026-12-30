"""R3 (#1432): NVIDIA's Q3 FY2027 added to the revenue -> cash bridge, from its pinned 10-Q.

The 10-Q reports income for three months but cash flow for nine, so Q3 cash lines are nine months
less the first half already in ``r3_nvda_bridge``. That companion is not changed. Same rules:
offline, pinned bytes only, no forecast or valuation, and a missing input is never zero.
Units are USD millions.
"""

from __future__ import annotations

import argparse
import gzip
import json
from pathlib import Path
import re
import sys
from typing import Any

from analysis import r3_nvda_bridge as base
from analysis.r3_nvda_cash_source import Rows, first_value

SCHEMA = "r3-nvda-bridge-q3/1"
#: First build. A replay of any earlier decision must not read this companion.
BUILT_AT = "2026-12-29T23:07:30Z"
FILING_PATH = base.FIXTURES / "nvda-20261025.htm.gz"
FILING_SHA256 = "09d9f5be348132d9ace40504a0b98f7f3258fa8725159a838fce4b42af80e2d4"
FILING_URL = "https://www.sec.gov/Archives/edgar/data/1045810/000104581026000101/nvda-20261025.htm"
ACCESSION, FILED = "0001045810-26-000101", "2026-12-09"
#: The committed first-half companion, pinned by its exact bytes.
FIRST_HALF_SHA256 = "fd68531b596e7e90d10c4b304ca5b4e65be1915b977f7bc36f82aa08903c47cf"
COMPANION_PATH = Path("docs/research/r3-nvda/revenue-cash-bridge-q3-companion-v1.json")
START, END = "2026-07-27", "2026-10-25"

INCOME = {
    "revenue": "Revenue",
    "cost_of_revenue": "Cost of revenue",
    "gross_profit": "Gross profit",
    "research_and_development": "Research and development",
    "sales_general_admin": "Sales, general and administrative",
    "operating_expenses": "Total operating expenses",
    "operating_income": "Operating income",
    "other_income_net": "Other income, net",
    "pretax_income": "Income before income tax",
    "income_tax_expense": "Income tax expense",
    "net_income": "Net income",
}
OTHER_INCOME = {
    "interest_income": "Interest income",
    "interest_expense": "Interest expense",
    "equity_gains": "Gains from equity securities, net",
}
#: Nine-month cash-flow lines. "other" also takes the derivative losses the first half did not list.
CASH = {
    "net_income": ("Net income",),
    "sbc": ("Stock-based compensation expense",),
    "da": ("Depreciation and amortization",),
    "deferred_tax": ("Deferred income taxes",),
    "equity_gains": ("Gains from equity securities, net",),
    "other": ("Losses from derivatives, net", "Other"),
    "ar": ("Accounts receivable",),
    "inventory": ("Inventories",),
    "prepaid_other_assets": ("Prepaid expenses and other assets",),
    "ap": ("Accounts payable",),
    "accrued_current": ("Accrued and other current liabilities",),
    "other_longterm": ("Other long-term liabilities",),
}
CFO = "Net cash provided by operating activities"
CAPEX = "Purchases related to property and equipment and intangible assets"
PRINCIPAL = "Principal payments on property and equipment and intangible assets"
CONTROL_QUOTES = (
    "These material weaknesses did not result in a misstatement of our previously issued historical "
    "consolidated financial statements or the Condensed Consolidated Financial Statements for the fiscal "
    "quarter ended October 25, 2026.",
    "Management\u2019s conclusions related to the effectiveness of our disclosure controls and procedures included "
    "in Item 9A of such Form 10-K and Item 4 of our Quarterly Reports on Form 10-Q for the quarterly periods ended "
    "April 26, 2026 and July 26, 2026, should no longer be relied upon.",
)
RPO_QUOTE = re.compile(
    r"As of October 25, 2026, revenue related to remaining performance obligations from contracts greater than "
    r"one year in length was \$ ?([\d.]+) ?billion"
)


def section(rows: list[str], first: str, last: str) -> list[str]:
    """Rows from the first one starting with ``first`` to the next one starting with ``last``."""
    start = next((i for i, row in enumerate(rows) if row.startswith(first)), None)
    if start is None:
        raise ValueError(f"section not found: {first}")
    end = next((i for i in range(start, len(rows)) if rows[i].startswith(last)), None)
    if end is None:
        raise ValueError(f"section end not found: {last}")
    return rows[start : end + 1]


def observe(rows: list[str], label: str, end: str = END, start: str | None = START) -> dict[str, Any]:
    """The current-period value of the one row with this label."""
    found = [row for row in rows if re.match(re.escape(label) + r"\s+\$?\s*(?:\(\s*)?[\d,]+", row)]
    if len(found) != 1:
        raise ValueError(f"missing or ambiguous row: {label}")
    return {
        "value": first_value(found[0], label),
        "kind": "observed",
        "row_text": found[0],
        "period_start": start,
        "period_end": end,
        "accession": ACCESSION,
        "filed": FILED,
    }


def page_text(filing_html: bytes) -> str:
    text = re.sub(r"<[^>]+>", " ", filing_html.decode("utf-8"))
    text = text.replace("&#8217;", "\u2019").replace("&#160;", " ")
    return " ".join(text.split())


def nine_months(rows: list[str]) -> dict[str, dict[str, Any]]:
    """Nine-month cash-flow lines; they must add to reported operating cash flow."""
    operating = section(rows, "Cash flows from operating activities:", CFO)
    out: dict[str, dict[str, Any]] = {}
    for name, labels in CASH.items():
        found = [observe(operating, label, start="2026-01-26") for label in labels]
        out[name] = {"value": sum(row["value"] for row in found), "rows": [row["row_text"] for row in found]}
    out["cfo"] = observe(operating, CFO, start="2026-01-26")
    if sum(out[name]["value"] for name in CASH) != out["cfo"]["value"]:
        raise ValueError("nine-month lines do not add to operating cash flow")
    investing = section(rows, "Cash flows from investing activities:", "Net cash used in investing")
    out["capex"] = observe(investing, CAPEX, start="2026-01-26")
    financing = section(rows, "Cash flows from financing activities:", "Net cash used in financing")
    out["principal"] = observe(financing, PRINCIPAL, start="2026-01-26")
    return out


def build(filing_raw: bytes, prior_filing_raw: bytes, cash_raw: bytes, bridge_raw: bytes) -> dict[str, Any]:
    """Q3 from the pinned 10-Q and the first-half bridge."""
    base._pinned(filing_raw, FILING_SHA256, "Q3 10-Q")
    base._pinned(prior_filing_raw, base.FILING_SHA256, "Q2 10-Q")
    first_half = json.loads(base._pinned(cash_raw, base.DESK_CASH_SHA256, "cash reconciliation"))["facts"]["H1"]
    bridge = json.loads(base._pinned(bridge_raw, FIRST_HALF_SHA256, "first-half bridge"))
    parser = Rows()
    parser.feed(filing_raw.decode("utf-8"))
    rows = parser.rows

    statement = section(rows, "Revenue $", "Net income $")
    detail = section(rows, "Interest income $", "Other income, net $")
    income = {name: observe(statement, label) for name, label in INCOME.items()}
    income |= {name: observe(detail, label) for name, label in OTHER_INCOME.items()}
    income["interest_expense"]["value"] *= -1  # shown in brackets; the bridge holds it as a cost
    operating = base.operating_bridge(income)

    year_to_date = nine_months(rows)
    cash = {
        name: {
            **base.derived(year_to_date[name]["value"] - first_half[name]["value"], "nine months less first half"),
            "nine_months": year_to_date[name]["value"],
            "first_half": first_half[name]["value"],
        }
        for name in (*CASH, "cfo", "capex", "principal")
    }
    if abs(cash["net_income"]["value"] - income["net_income"]["value"]) > base.ROUNDING:
        raise ValueError("Q3 net income differs between the income and cash-flow statements")

    sheet = section(rows, "Cash and cash equivalents $", "Total liabilities")
    accrued = section(rows, "Taxes payable", "Total accrued and other current liabilities")
    long_term = section(rows, "Income tax payable (1)", "Total other long-term liabilities")
    closing = {
        "accounts_receivable": observe(sheet, "Accounts receivable, net", start=None),
        "taxes_payable_current": observe(accrued, "Taxes payable", start=None),
        "income_tax_payable_long_term": observe(long_term, "Income tax payable (1)", start=None),
        "deferred_revenue_current": observe(accrued, "Deferred revenue (2)", start=None),
        "deferred_revenue_long_term": observe(long_term, "Deferred revenue (2)", start=None),
    }
    timing = base.cash_timing(
        income,
        bridge["balances"]["Q2"],
        closing,
        cash,
        bridge["periods"]["Q2"]["operating_bridge"]["lines"]["revenue"],
    )

    short_term_debt = [row for row in sheet if row.startswith("Short-term debt")]
    if len(short_term_debt) != 1 or not short_term_debt[0].startswith("Short-term debt \u2014"):
        raise ValueError("expected a nil short-term debt row")
    debt = observe(sheet, "Long-term debt", start=None)
    financing, earlier = base.financing_section(filing_raw), base.financing_section(prior_filing_raw)
    quarter = {label: financing.get(label, 0) - earlier.get(label, 0) for label in {*financing, *earlier}}
    borrowed = base.net_borrowing(quarter, bridge["valuation_convention"]["net_cash"]["parts"]["total_debt"], debt)

    q2 = bridge["periods"]["Q2"]["cash_timing"]
    swing = {name: part["value"] - q2["parts"][name]["value"] for name, part in timing["parts"].items()}
    total = cash["cfo"]["value"] - q2["operating_cash_flow"]["value"]
    if sum(swing.values()) != total:
        raise ValueError("Q2 to Q3 swing does not add up")

    roll = {
        "nine_months": base.contract_liability_roll(filing_raw),
        "first_half": bridge["recognition"]["issuer_total"]["deferred_revenue_roll"],
    }
    for row in roll["nine_months"].values():
        row["accession"] = ACCESSION
    prepaid = roll["first_half"]["recognized"]["value"] - roll["nine_months"]["recognized"]["value"]
    text = page_text(filing_raw)
    obligations = RPO_QUOTE.findall(text)
    if len(obligations) != 1:
        raise ValueError("remaining performance obligation sentence not found")
    for quote in CONTROL_QUOTES:
        if quote not in text:
            raise ValueError(f"control statement not found: {quote[:60]}")
    cash_held = observe(sheet, "Cash and cash equivalents", start=None)
    securities = observe(sheet, "Marketable debt securities", start=None)

    timing["parts"]["income_tax_accrued_not_yet_paid"]["meaning"] = (
        "change in the current taxes payable balance; the 10-Q does not report the amount of income taxes paid"
    )

    return {
        "schema": SCHEMA,
        "built_at": BUILT_AT,
        "unit": "USD millions",
        "label": "Historical accounting bridge. Not a forecast, valuation or trade signal.",
        "period_start": START,
        "period_end": END,
        "inputs": {
            "q3_10q": {"sha256": FILING_SHA256, "url": FILING_URL, "accession": ACCESSION, "filed": FILED},
            "q2_10q": {"sha256": base.FILING_SHA256},
            "cash_reconciliation": {"sha256": base.DESK_CASH_SHA256},
            "first_half_bridge": {
                "sha256": FIRST_HALF_SHA256,
                "schema": bridge["schema"],
                "built_at": bridge["built_at"],
            },
        },
        "operating_bridge": operating,
        "closing_balances": closing,
        "cash_lines": cash,
        "cash_timing": timing,
        "q2_to_q3_operating_cash_flow_swing": {"total": total, "parts": swing, "kind": "derived"},
        "conventions": base.cash_flow_conventions(
            income,
            cash,
            base.assumed(
                operating["derived"]["effective_tax_rate"]["value"],
                "interest taxed at the period's effective rate; the true marginal rate is not disclosed",
            ),
            borrowed,
        ),
        "net_cash": {
            **base.derived(
                cash_held["value"] + securities["value"] - debt["value"],
                "cash + marketable debt securities - total debt",
            ),
            "as_of": END,
            "parts": {"cash": cash_held, "marketable_debt_securities": securities, "total_debt": debt},
        },
        "recognition": {
            "from_customer_prepayments_and_deferred_revenue": base.derived(prepaid, "nine months less first half"),
            "not_through_deferred_revenue": base.derived(
                income["revenue"]["value"] - prepaid, "revenue less the deferred revenue part"
            ),
            "deferred_revenue_roll": roll,
            "remaining_performance_obligations_contracts_over_one_year": {
                "value": round(float(obligations[0]) * 1000),
                "scope": "contracts longer than one year only; not all orders",
                "kind": "observed",
                "accession": ACCESSION,
            },
            "linked_to_ledger": base.recognised_revenue([]),
        },
        "source_quality": {
            "controls": "NVIDIA reports material weaknesses in internal control and no misstatement.",
            "quotes": list(CONTROL_QUOTES),
        },
    }


def build_from_repo(root: Path = base.REPO) -> dict[str, Any]:
    return build(
        gzip.decompress((root / FILING_PATH).read_bytes()),
        gzip.decompress((root / base.FILING_PATH).read_bytes()),
        (root / base.CASH_PATH).read_bytes(),
        (root / base.COMPANION_PATH).read_bytes(),
    )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--check", action="store_true", help="compare with the committed companion instead of printing")
    args = ap.parse_args(argv)
    text = base.render(build_from_repo())
    if args.check:
        same = (base.REPO / COMPANION_PATH).read_text(encoding="utf-8") == text
        print("companion reproduces" if same else "companion differs from a fresh build")
        return 0 if same else 1
    sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
