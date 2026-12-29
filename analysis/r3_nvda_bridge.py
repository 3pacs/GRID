"""R3 (#1432): NVIDIA revenue -> earnings -> cash bridge, a versioned companion to frozen ledger v2.

Offline research artifact. No network, database, price input, forecast or trade signal. It reads
only bytes that are already pinned in the repository: the SEC company-facts snapshot and Q2 10-Q
used by the SEC period tests, the #1206 cash reconciliation and ledger v2.

Every number is ``observed`` (copied from a filing), ``derived`` (arithmetic on observed numbers),
or ``assumed`` (with a written reason). Anything else is ``UNAVAILABLE`` with the missing inputs
named; a missing input is never zero.

Units are USD millions unless a field says otherwise.
"""

from __future__ import annotations

import argparse
from datetime import date
import gzip
import hashlib
import json
import math
from pathlib import Path
import re
import sys
from typing import Any, Iterable

from analysis.r3_nvda_cash_source import Rows, first_value
from analysis.r3_nvda_ledger import (
    DESK_CASH_SHA256,
    FROZEN_LEDGER_SHA256,
    LEDGER_PATH,
    REPO,
)

SCHEMA = "r3-nvda-bridge/1"
#: First build of this companion. A replay of any earlier decision must not read it.
BUILT_AT = "2026-12-29T22:26:54Z"
FIXTURES = Path("tests/fixtures/sec_financial_periods")
FACTS_PATH = FIXTURES / "nvda.companyfacts.json.gz"
FILING_PATH = FIXTURES / "nvda-20260726.htm.gz"
CASH_PATH = Path("docs/research/r3-nvda/cash-reconciliation-companion-v1.json")
COMPANION_PATH = Path("docs/research/r3-nvda/revenue-cash-bridge-companion-v1.json")
FACTS_SHA256 = "19ef503a5770f5660964b3c3aea6937579d9b359da344afe6a9adf59c63d26ff"
FACTS_RETRIEVED_AT = "2026-11-07T21:07:18.747877+00:00"
FILING_SHA256 = "318cab6d5d4180917258f9678db08e618ad37c233902ba9a3330fc2d05b63b82"
FILING_URL = "https://www.sec.gov/Archives/edgar/data/1045810/000104581026000075/nvda-20260726.htm"

FY26_10K, Q1_10Q, Q2_10Q = ("0001045810-26-000021", "0001045810-26-000052", "0001045810-26-000075")
PERIODS = {
    "Q1": ("2026-01-26", "2026-04-26", Q1_10Q),
    "Q2": ("2026-04-27", "2026-07-26", Q2_10Q),
    "H1": ("2026-01-26", "2026-07-26", Q2_10Q),
}
OPENING = {"Q1": "FY26", "Q2": "Q1", "H1": "FY26"}
BALANCE_DATES = {
    "FY26": ("2026-01-25", FY26_10K),
    "Q1": ("2026-04-26", Q1_10Q),
    "Q2": ("2026-07-26", Q2_10Q),
    "H1": ("2026-07-26", Q2_10Q),
}
INCOME = {
    "revenue": "Revenues",
    "cost_of_revenue": "CostOfRevenue",
    "gross_profit": "GrossProfit",
    "research_and_development": "ResearchAndDevelopmentExpense",
    "sales_general_admin": "SellingGeneralAndAdministrativeExpense",
    "operating_expenses": "OperatingExpenses",
    "operating_income": "OperatingIncomeLoss",
    "interest_income": "InvestmentIncomeInterest",
    "interest_expense": "InterestExpenseNonoperating",
    "equity_gains": "GainLossOnInvestments",
    "other_income_net": "NonoperatingIncomeExpense",
    "pretax_income": "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
    "income_tax_expense": "IncomeTaxExpenseBenefit",
    "net_income": "NetIncomeLoss",
}
BALANCES = {
    "accounts_receivable": "AccountsReceivableNetCurrent",
    "taxes_payable_current": "TaxesPayableCurrent",
    "income_tax_payable_long_term": "AccruedIncomeTaxesNoncurrent",
    "deferred_revenue_current": "ContractWithCustomerLiabilityCurrent",
    "deferred_revenue_long_term": "ContractWithCustomerLiabilityNoncurrent",
}
NET_CASH = {
    "cash": "CashAndCashEquivalentsAtCarryingValue",
    "marketable_debt_securities": "DebtSecuritiesCurrent",
    "total_debt": "LongTermDebt",
}
#: The statements round each line to a million, so sums may miss by one or two.
ROUNDING = 2

#: Q3 figures already transcribed, with their quotes and file hashes, in
#: post-report-q3fy27.md. The release itself is not pinned in this repository.
Q3_RELEASE_SHA256 = "699e2bf368f8a57fd056d7edb7d9d97f8abf4e57ec086fe988fd4933a169ef35"
Q3_COMMENTARY_SHA256 = "1d1e1fc9c2500058535956bacecb8718cb305c565b97b5716c86e8506572b75a"
Q3_REPORTED = {
    "revenue": (115844, 'income statement "Revenue \\| $ \\| 115,844"', Q3_RELEASE_SHA256),
    "cfo": (48253, "Q3 OCF $48,253M", Q3_RELEASE_SHA256),
    "issuer_fcf": (43777, '"Free cash flow \\| \\| $ \\| 43,777', Q3_RELEASE_SHA256),
    "accounts_receivable": (81033, '"Accounts receivable, net \\| 81,033"', Q3_RELEASE_SHA256),
    "ar_cash_flow": (-18052, '"Accounts receivable \\| (18,052)" for Q3', Q3_RELEASE_SHA256),
}

#: What a dollar of cash movement may be used for.
TEMPORARY, PERSISTENT, UNKNOWN = "temporary", "persistent", "unknown"
DRIVER_REQUIRED = (
    "ledger_ids",
    "lot_id",
    "view",
    "period_start",
    "period_end",
    "nvidia_consideration",
    "milestone",
    "milestone_date",
    "recognition_rule",
    "cancellation_rights",
    "scenario_assumption",
)
VIEWS = ("direct", "channel", "end_customer")
#: Milestones that satisfy each supported term. Any other wording is refused, not guessed.
RECOGNITION_RULES = {"on_delivery": ("delivered", "accepted"), "on_acceptance": ("accepted",)}
CANCELLATION_ENDS = {"none_after_delivery": ("delivered", "accepted"), "none_after_acceptance": ("accepted",)}
USD_MILLIONS_PER = {"ones": 1e-6, "thousands": 1e-3, "millions": 1.0, "billions": 1e3}
#: Debt can drift from cash borrowed by discount accretion; more than this is unexplained.
DEBT_TOLERANCE = 10
RECEIVABLES_RESIDUAL_LABEL = (
    "receivables residual (constant AR/revenue assumption; includes shipment timing and payment terms)"
)


def unavailable(*missing: str) -> dict[str, Any]:
    """A value that cannot be stated, with the reason. Never zero."""
    if not missing:
        raise ValueError("an unavailable value must name what is missing")
    return {"status": "UNAVAILABLE", "value": None, "kind": "unknown", "missing": list(missing)}


def derived(value: float, formula: str) -> dict[str, Any]:
    return {"value": value, "kind": "derived", "formula": formula}


def assumed(value: float, why: str) -> dict[str, Any]:
    if not why.strip():
        raise ValueError("an assumption needs a written reason")
    return {"value": value, "kind": "assumed", "why": why}


def _number(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError(f"{name} must be a finite number")
    return value


def _pinned(raw: bytes, sha256: str, name: str) -> bytes:
    if hashlib.sha256(raw).hexdigest() != sha256:
        raise ValueError(f"{name} hash mismatch")
    return raw


# ---------------------------------------------------------------- observed inputs


def read_fact(facts: dict, concept: str, start: str | None, end: str, accession: str) -> dict[str, Any]:
    """One company-facts value for an exact period and filing, or UNAVAILABLE."""
    units = facts["facts"]["us-gaap"].get(concept, {}).get("units", {})
    rows = {
        (row["val"], row["filed"])
        for row in units.get("USD", [])
        if row.get("start") == start and row["end"] == end and row["accn"] == accession
    }
    if not rows:
        return unavailable(f"{concept} for {start or 'balance'}..{end} in {accession}")
    if len(rows) != 1:
        raise ValueError(f"ambiguous {concept} for {end} in {accession}")
    value, filed = rows.pop()
    if value % 1_000_000:
        raise ValueError(f"{concept} is not in whole millions")
    return {
        "value": value // 1_000_000,
        "kind": "observed",
        "concept": concept,
        "period_start": start,
        "period_end": end,
        "accession": accession,
        "filed": filed,
    }


def contract_liability_roll(filing_html: bytes) -> dict[str, Any]:
    """H1 FY27 customer-prepayment and deferred-revenue roll, from the pinned Q2 10-Q."""
    parser = Rows()
    parser.feed(filing_html.decode("utf-8"))
    rows = parser.rows
    anchors = [i for i, row in enumerate(rows) if row.startswith("Deferred revenue additions (1) ")]
    if len(anchors) != 1:
        raise ValueError("ambiguous deferred revenue roll")
    at = anchors[0]
    labels = {
        "opening": (at - 1, "Balance at beginning of period"),
        "additions": (at, "Deferred revenue additions (1)"),
        "recognized": (at + 1, "Revenue recognized (2)"),
        "closing": (at + 2, "Balance at end of period"),
    }
    out = {
        key: {
            "value": first_value(rows[index], label),
            "kind": "observed",
            "row_text": rows[index],
            "accession": Q2_10Q,
        }
        for key, (index, label) in labels.items()
    }
    if out["opening"]["value"] + out["additions"]["value"] + out["recognized"]["value"] != out["closing"]["value"]:
        raise ValueError("deferred revenue roll does not add up")
    return out


# ---------------------------------------------------------------- criterion 3


def operating_bridge(line: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """Revenue -> gross profit -> operating earnings -> net income, checked against the filing."""
    missing = [name for name in INCOME if line.get(name, {}).get("value") is None]
    if missing:
        return {"status": "UNAVAILABLE", "lines": line, "missing": missing}
    v = {name: _number(line[name]["value"], name) for name in INCOME}
    checks = {
        "gross_profit": v["revenue"] - v["cost_of_revenue"] - v["gross_profit"],
        "operating_expenses": v["research_and_development"] + v["sales_general_admin"] - v["operating_expenses"],
        "operating_income": v["gross_profit"] - v["operating_expenses"] - v["operating_income"],
        "pretax_income": v["operating_income"] + v["other_income_net"] - v["pretax_income"],
        "net_income": v["pretax_income"] - v["income_tax_expense"] - v["net_income"],
    }
    broken = {name: gap for name, gap in checks.items() if abs(gap) > ROUNDING}
    if broken:
        raise ValueError(f"income statement does not add up: {broken}")
    return {
        "status": "AVAILABLE",
        "lines": line,
        "derived": {
            "gross_margin": derived(round(v["gross_profit"] / v["revenue"], 6), "gross_profit / revenue"),
            "operating_margin": derived(round(v["operating_income"] / v["revenue"], 6), "operating_income / revenue"),
            "effective_tax_rate": derived(
                round(v["income_tax_expense"] / v["pretax_income"], 6), "income_tax_expense / pretax_income"
            ),
            "non_operating_share_of_pretax": derived(
                round(v["other_income_net"] / v["pretax_income"], 6), "other_income_net / pretax_income"
            ),
        },
        "gross_margin_by_product": unavailable("NVIDIA does not disclose gross margin by product"),
        "rounding_gaps": checks,
    }


# ---------------------------------------------------------------- criteria 4 and 6


def cash_timing(
    income: dict[str, dict[str, Any]],
    opening: dict[str, dict[str, Any]],
    closing: dict[str, dict[str, Any]],
    cash: dict[str, dict[str, Any]],
    prior_revenue: dict[str, Any] | None,
) -> dict[str, Any]:
    """Split operating cash flow into earnings and dated working-capital movements.

    The parts add to the reported operating cash flow exactly. ``persistence`` says whether a part
    may feed a multiple; see :func:`capitalise`.
    """
    names = [*BALANCES]
    gaps = [f"opening {n}" for n in names if opening[n]["value"] is None]
    gaps += [f"closing {n}" for n in names if closing[n]["value"] is None]
    if gaps:
        return unavailable(*gaps)
    change = {n: closing[n]["value"] - opening[n]["value"] for n in names}
    c = {name: row["value"] for name, row in cash.items()}
    deferred_revenue = change["deferred_revenue_current"] + change["deferred_revenue_long_term"]
    parts: dict[str, dict[str, Any]] = {
        "earnings_before_working_capital": {
            **derived(
                sum(c[k] for k in ("net_income", "sbc", "deferred_tax", "da", "equity_gains", "other")),
                "net income plus noncash adjustments",
            ),
            "persistence": UNKNOWN,
        }
    }
    if prior_revenue is None or prior_revenue["value"] is None:
        parts["receivables"] = {"value": c["ar"], "kind": "observed", "persistence": UNKNOWN}
    else:
        at_same_days = opening["accounts_receivable"]["value"] * income["revenue"]["value"] / prior_revenue["value"]
        growth = -round(at_same_days - opening["accounts_receivable"]["value"])
        days = -(change["accounts_receivable"]) - growth
        parts["receivables_at_constant_days"] = {
            **derived(growth, "opening receivables x (revenue / prior-quarter revenue - 1), sign reversed"),
            "persistence": UNKNOWN,
        }
        parts["receivables_residual"] = {
            **derived(days, "balance change less the constant-days part, sign reversed"),
            "label": RECEIVABLES_RESIDUAL_LABEL,
            "persistence": UNKNOWN,
        }
        parts["receivables_balance_vs_cash_flow_line"] = {
            **derived(c["ar"] - growth - days, "cash-flow line less balance-sheet change"),
            "persistence": UNKNOWN,
        }
    parts["inventory"] = {"value": c["inventory"], "kind": cash["inventory"]["kind"], "persistence": UNKNOWN}
    parts["supplier_prepayments_and_other_assets"] = {
        "value": c["prepaid_other_assets"],
        "kind": cash["prepaid_other_assets"]["kind"],
        "persistence": UNKNOWN,
    }
    parts["accounts_payable"] = {"value": c["ap"], "kind": cash["ap"]["kind"], "persistence": UNKNOWN}
    parts["income_tax_accrued_not_yet_paid"] = {
        **derived(change["taxes_payable_current"], "change in current taxes payable"),
        "persistence": TEMPORARY,
    }
    parts["long_term_income_tax_payable"] = {
        **derived(change["income_tax_payable_long_term"], "change in long-term income tax payable"),
        "persistence": UNKNOWN,
    }
    parts["customer_prepayments_and_deferred_revenue"] = {
        **derived(deferred_revenue, "change in current and long-term deferred revenue"),
        "persistence": TEMPORARY,
    }
    parts["other_accrued_liabilities"] = {
        **derived(
            c["accrued_current"]
            + c["other_longterm"]
            - change["taxes_payable_current"]
            - change["income_tax_payable_long_term"]
            - deferred_revenue,
            "accrued and long-term liability lines less the tax and deferred revenue parts",
        ),
        "persistence": UNKNOWN,
    }
    if sum(part["value"] for part in parts.values()) != c["cfo"]:
        raise ValueError("cash timing parts do not add to operating cash flow")
    return {
        "status": "AVAILABLE",
        "parts": parts,
        "operating_cash_flow": {"value": c["cfo"], "kind": cash["cfo"]["kind"]},
        "cash_taxes_implied": {
            **derived(
                income["income_tax_expense"]["value"]
                - c["deferred_tax"]
                - change["taxes_payable_current"]
                - change["income_tax_payable_long_term"],
                "tax expense - deferred tax - change in current and long-term tax payable",
            ),
            "caveat": "An estimate. The 10-Q does not report income taxes paid; interest and "
            "penalties sit inside the payable and tax booked directly in equity is not removed.",
        },
    }


def shock_path(absorbed: dict[str, float], recovered: dict[str, float], *, why: str) -> dict[str, Any]:
    """A temporary cash delay as a dated path. What is not recovered is shown, not dropped."""
    if not why.strip():
        raise ValueError("a shock path is a scenario and needs a written reason")
    if not absorbed:
        raise ValueError("a shock path needs at least one dated absorption")
    for name, flows in (("absorbed", absorbed), ("recovered", recovered)):
        for period, amount in flows.items():
            if _number(amount, f"{name} {period}") < 0:
                raise ValueError(f"{name} amounts must not be negative")
    path, outstanding = [], 0.0
    for period in sorted({*absorbed, *recovered}):
        net = recovered.get(period, 0.0) - absorbed.get(period, 0.0)
        outstanding -= net
        if outstanding < -1e-9:
            raise ValueError(f"more cash recovered than absorbed by {period}")
        path.append({"period": period, "cash_effect": net, "still_outstanding": outstanding})
    return {
        "kind": "assumed",
        "why": why,
        "persistence": TEMPORARY,
        "path": path,
        "not_recovered": outstanding,
        "net_cash_effect": sum(step["cash_effect"] for step in path),
    }


def capitalise(flow: dict[str, Any], multiple: float) -> float:
    """Apply a multiple to a cash flow, only when it is shown to be persistent."""
    if flow.get("persistence") != PERSISTENT:
        raise ValueError("only a persistent cash flow may be multiplied; show a temporary one as a dated path")
    if not str(flow.get("evidence", "")).strip():
        raise ValueError("a persistent cash flow needs its evidence")
    return _number(flow["value"], "flow") * _number(multiple, "multiple")


# ---------------------------------------------------------------- criterion 5


def financing_section(filing_html: bytes) -> dict[str, int]:
    """Every current-period financing line of the pinned 10-Q; it must add to the reported total."""
    parser = Rows()
    parser.feed(filing_html.decode("utf-8"))
    starts = [i for i, row in enumerate(parser.rows) if row.startswith("Cash flows from financing activities:")]
    if len(starts) != 1:
        raise ValueError("ambiguous financing section")
    lines: dict[str, int] = {}
    for row in parser.rows[starts[0] + 1 :]:
        match = re.match(r"^(.+?)\s+\$?\s*(\(\s*[\d,]+\s*\)|[\d,]+|\u2014)(?=\s|$)", row)
        if not match:
            raise ValueError(f"unreadable financing line: {row!r}")
        label, text = match[1], match[2]
        digits = re.sub(r"\D", "", text)
        value = int(digits or 0) * (-1 if text.startswith("(") else 1)
        if label.startswith("Net cash used in financing activities"):
            if sum(lines.values()) != value:
                raise ValueError("financing lines do not add to the reported total")
            return lines
        if label in lines:
            raise ValueError(f"repeated financing line: {label}")
        lines[label] = value
    raise ValueError("financing total not found")


def net_borrowing(lines: dict[str, int], opening_debt: dict[str, Any], closing_debt: dict[str, Any]) -> dict[str, Any]:
    """Cash borrowed less cash repaid, checked against the change in debt on the balance sheet."""
    proceeds = {k: v for k, v in lines.items() if re.search(r"issuance of (debt|notes)|borrowing", k, re.I) and v > 0}
    repaid = {k: v for k, v in lines.items() if re.search(r"\b(debt|notes|borrowings?)\b", k, re.I) and v < 0}
    if opening_debt["value"] is None or closing_debt["value"] is None:
        return unavailable("opening and closing debt")
    net = sum(proceeds.values()) + sum(repaid.values())
    unexplained = closing_debt["value"] - opening_debt["value"] - net
    if abs(unexplained) > DEBT_TOLERANCE:
        return unavailable(f"an explanation for USD {unexplained}M of debt change outside the financing lines")
    return {
        **derived(net, "debt proceeds, net of costs, less debt repayments"),
        "proceeds": proceeds,
        "repayments": repaid,
        "repayment_evidence": "listed financing lines add to the reported total; debt change matches the net",
        "debt_change_not_from_cash": unexplained,
    }


def cash_flow_conventions(
    income: dict[str, dict[str, Any]],
    cash: dict[str, dict[str, Any]],
    tax_rate: dict[str, Any],
    net_borrowing: dict[str, Any],
) -> dict[str, Any]:
    """NVIDIA's own free cash flow next to FCFF (before financing) and FCFE (after it)."""
    c = {name: row["value"] for name, row in cash.items()}
    after_tax = 1 - _number(tax_rate["value"], "tax rate")
    interest_out = income["interest_expense"]["value"]
    interest_in = income["interest_income"]["value"]
    if interest_out is None or interest_in is None:
        fcff: dict[str, Any] = unavailable("interest income and interest expense")
    else:
        fcff = derived(
            round(c["cfo"] + c["capex"] + (interest_out - interest_in) * after_tax),
            "operating cash flow - capex + after-tax interest expense - after-tax interest income",
        )
    if net_borrowing["value"] is None:
        fcfe = unavailable(*net_borrowing["missing"])
    else:
        fcfe = derived(
            c["cfo"] + c["capex"] + c["principal"] + net_borrowing["value"],
            "operating cash flow - capex - principal payments on property and equipment + net borrowing",
        )
        fcfe["net_borrowing"] = net_borrowing
        fcfe["principal_payments"] = "financing of property and equipment; not debt repayment, deducted once"
    return {
        "issuer_free_cash_flow": derived(
            c["cfo"] + c["capex"] + c["principal"],
            "operating cash flow - capex - principal payments (NVIDIA's definition; neither FCFF nor FCFE)",
        ),
        "fcff": fcff,
        "fcfe": fcfe,
        "interest_tax_rate": tax_rate,
        "stock_compensation_added_back": {"value": c["sbc"], "kind": cash["sbc"]["kind"]},
    }


def equity_value_per_share(
    *, convention: str, cash_flow: dict[str, Any], multiple: float, net_cash: float | None, shares: float
) -> float:
    """Equity value per share on one declared convention.

    FCFF is before financing, so net cash is added. FCFE is already after it, so adding net cash
    would count it twice. NVIDIA's own free cash flow is neither and is refused.
    """
    if convention not in ("FCFF", "FCFE"):
        raise ValueError("declare FCFF or FCFE; issuer free cash flow is neither")
    if cash_flow.get("convention") != convention:
        raise ValueError("cash flow was not built on the declared convention")
    if convention == "FCFF" and net_cash is None:
        raise ValueError("FCFF needs net cash")
    if convention == "FCFE" and net_cash is not None:
        raise ValueError("FCFE already includes financing; do not add net cash")
    if _number(shares, "shares") <= 0:
        raise ValueError("shares must be positive")
    value = capitalise(cash_flow, multiple)
    if net_cash is not None:
        value += _number(net_cash, "net cash")
    return value / shares


# ---------------------------------------------------------------- criterion 2


def _iso_date(value: Any) -> date | None:
    if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        return None
    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


def _usd_millions(amount: Any) -> float | None:
    """A stated USD amount in millions. No currency or no unit means no amount."""
    if not isinstance(amount, dict) or amount.get("currency") != "USD":
        return None
    value, unit = amount.get("value"), amount.get("unit")
    if unit not in USD_MILLIONS_PER or isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if not math.isfinite(value) or value < 0:
        return None
    return round(value * USD_MILLIONS_PER[unit], 6)


def recognise_driver(driver: dict[str, Any]) -> dict[str, Any]:
    """Revenue from one delivery lot in USD millions, or UNAVAILABLE with every problem named."""
    if driver.get("nvidia_obligation"):
        raise ValueError("NVIDIA's own purchase obligation can never be NVIDIA revenue")
    missing = [name for name in DRIVER_REQUIRED if driver.get(name) in (None, "", [])]
    if missing:
        return unavailable(*missing)
    problems = []
    if driver["view"] not in VIEWS:
        problems.append("a supported view")
    amount = _usd_millions(driver["nvidia_consideration"])
    if amount is None:
        problems.append("nvidia_consideration as a non-negative USD value with its unit")
    start, end, reached = (_iso_date(driver[k]) for k in ("period_start", "period_end", "milestone_date"))
    if start is None or end is None or reached is None:
        problems.append("valid ISO dates")
    elif start > end:
        problems.append("a period that starts before it ends")
    elif not start <= reached <= end:
        problems.append("a milestone reached inside the period")
    for field, terms in (("recognition_rule", RECOGNITION_RULES), ("cancellation_rights", CANCELLATION_ENDS)):
        if driver[field] not in terms:
            problems.append(f"a supported {field}")
        elif driver["milestone"] not in terms[driver[field]]:
            problems.append(f"a milestone that satisfies {field} {driver[field]}")
    if problems:
        return unavailable(*problems)
    return {**derived(amount, "NVIDIA consideration for a lot that met its recognition terms"), "unit": "USD millions"}


def recognised_revenue(drivers: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """Total over distinct lots. One lot seen by several parties counts once, if every term agrees."""
    terms = ("period_start", "period_end", "milestone", "milestone_date", "recognition_rule", "cancellation_rights")
    lots: dict[str, tuple] = {}
    missing: list[str] = []
    for index, driver in enumerate(drivers):
        result = recognise_driver(driver)
        name = driver.get("lot_id") or f"driver {index}"
        if result["value"] is None:
            missing.append(f"{name}: {', '.join(result['missing'])}")
            continue
        seen = (result["value"], *(driver[term] for term in terms))
        if lots.setdefault(name, seen) != seen:
            missing.append(f"{name}: views disagree on amount, period or recognition terms")
    if missing or not lots:
        return unavailable(*(missing or ["a delivery lot with NVIDIA dollars"]))
    return derived(sum(lot[0] for lot in lots.values()), "sum over distinct lots, USD millions")


def ledger_drivers(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Every demand-side ledger record as a possible revenue driver, with what it lacks."""
    out = []
    for record in records:
        if record["direction"] != "demand" or record["issuer"].upper().startswith("NVIDIA"):
            continue
        if record["stage"] not in (
            "announced_intention",
            "capacity_plan",
            "purchase_commitment",
            "order_backlog",
            "delivery",
            "cancellation",
        ):
            continue
        driver = {
            "ledger_ids": [record["id"]],
            "lot_id": None,
            "view": "end_customer",
            "period_start": record["timing"]["start"],
            "period_end": record["timing"]["end"],
            "nvidia_consideration": None,
            "milestone": "delivered" if record["stage"] == "delivery" else None,
            "milestone_date": None,
            "recognition_rule": None,
            "cancellation_rights": None,
            "scenario_assumption": None,
        }
        out.append(
            {
                "ledger_id": record["id"],
                "issuer": record["issuer"],
                "stage": record["stage"],
                "stated_amount": record["amount"],
                "stated_conditions": record["conditions"],
                "dedup_group": record["dedup_group"],
                "nvidia_revenue": recognise_driver(driver),
            }
        )
    return sorted(out, key=lambda row: row["ledger_id"])


# ---------------------------------------------------------------- build


def build(facts_raw: bytes, filing_raw: bytes, cash_raw: bytes, ledger_raw: bytes) -> dict[str, Any]:
    facts = json.loads(_pinned(facts_raw, FACTS_SHA256, "company facts"))
    _pinned(filing_raw, FILING_SHA256, "Q2 10-Q")
    cash_facts = json.loads(_pinned(cash_raw, DESK_CASH_SHA256, "cash reconciliation"))["facts"]
    _pinned(ledger_raw, FROZEN_LEDGER_SHA256, "ledger v2")
    records = [json.loads(line) for line in ledger_raw.decode("utf-8").splitlines() if line.strip()]
    by_id = {record["id"]: record for record in records}

    income = {
        period: {name: read_fact(facts, tag, start, end, accn) for name, tag in INCOME.items()}
        for period, (start, end, accn) in PERIODS.items()
    }
    balances = {
        name: {field: read_fact(facts, tag, None, end, accn) for field, tag in BALANCES.items()}
        for name, (end, accn) in BALANCE_DATES.items()
    }
    prior = by_id["nvda-pr-q4fy26-revenue"]["amount"]
    if prior["units"] != "millions":
        raise ValueError("prior-quarter revenue must be in millions")
    prior_revenue = {"Q1": {"value": prior["value"]}, "Q2": income["Q1"]["revenue"], "H1": None}

    debt = [
        read_fact(facts, NET_CASH["total_debt"], None, *BALANCE_DATES[name]) for name in (OPENING["H1"], "H1")
    ]
    periods: dict[str, Any] = {}
    for period, (start, end, accn) in PERIODS.items():
        cash = cash_facts[period]
        # Net income is in both sources, read from different files; they must agree.
        if abs(cash["net_income"]["value"] - income[period]["net_income"]["value"]) > ROUNDING:
            raise ValueError(f"{period} net income differs between the two sources")
        operating = operating_bridge(income[period])
        if period == "H1":
            borrowed = net_borrowing(financing_section(filing_raw), *debt)
        else:
            borrowed = unavailable("a pinned three-month financing section")
        periods[period] = {
            "period_start": start,
            "period_end": end,
            "operating_bridge": operating,
            "cash_timing": cash_timing(
                income[period], balances[OPENING[period]], balances[period], cash, prior_revenue[period]
            ),
            "conventions": cash_flow_conventions(
                income[period],
                cash,
                assumed(
                    operating["derived"]["effective_tax_rate"]["value"],
                    "interest taxed at the period's effective rate; the true marginal rate is not disclosed",
                ),
                borrowed,
            ),
        }

    q1, q2 = (periods[p]["cash_timing"] for p in ("Q1", "Q2"))
    swing = {name: q2["parts"][name]["value"] - q1["parts"][name]["value"] for name in q1["parts"]}
    if sum(swing.values()) != q2["operating_cash_flow"]["value"] - q1["operating_cash_flow"]["value"]:
        raise ValueError("Q1 to Q2 swing does not add up")

    q3 = {
        name: {
            "value": value,
            "kind": "observed",
            "quote": quote,
            "source_sha256": sha,
            "verification": "transcribed in post-report-q3fy27.md; source bytes are not pinned here",
        }
        for name, (value, quote, sha) in Q3_REPORTED.items()
    }
    ar_open = balances["Q2"]["accounts_receivable"]["value"]
    growth = -round(ar_open * q3["revenue"]["value"] / income["Q2"]["revenue"]["value"] - ar_open)
    days = -(q3["accounts_receivable"]["value"] - ar_open) - growth

    roll = contract_liability_roll(filing_raw)
    h1_revenue = income["H1"]["revenue"]["value"]
    prepaid = -roll["recognized"]["value"]
    drivers = ledger_drivers(records)
    end, accn = BALANCE_DATES["Q2"]
    cash_parts = {name: read_fact(facts, tag, None, end, accn) for name, tag in NET_CASH.items()}
    net_cash = cash_parts["cash"]["value"] + cash_parts["marketable_debt_securities"]["value"]
    net_cash -= cash_parts["total_debt"]["value"]
    rpo = read_fact(facts, "RevenueRemainingPerformanceObligation", None, end, accn)

    return {
        "schema": SCHEMA,
        "built_at": BUILT_AT,
        "unit": "USD millions",
        "label": "Historical accounting bridge. Not a forecast, valuation or trade signal.",
        "inputs": {
            "company_facts": {"sha256": FACTS_SHA256, "retrieved_at": FACTS_RETRIEVED_AT},
            "q2_10q": {"sha256": FILING_SHA256, "url": FILING_URL},
            "cash_reconciliation": {"sha256": DESK_CASH_SHA256},
            "ledger_v2": {"sha256": FROZEN_LEDGER_SHA256},
        },
        "balances": balances,
        "periods": periods,
        "q1_to_q2_operating_cash_flow_swing": {
            "total": sum(swing.values()),
            "parts": swing,
            "kind": "derived",
        },
        "q3_partial": {
            "period_start": "2026-07-27",
            "period_end": "2026-10-25",
            "reported": q3,
            "receivables_at_constant_days": derived(growth, "as in cash_timing, against Q2"),
            "receivables_residual": {
                **derived(days, "as in cash_timing, against Q2"),
                "label": RECEIVABLES_RESIDUAL_LABEL,
                "persistence": UNKNOWN,
            },
            "operating_bridge": unavailable("pinned Q3 income statement"),
            "tax_and_other_timing": unavailable("pinned Q3 balance sheet and cash flow statement"),
        },
        "valuation_convention": {
            "convention": "FCFF",
            "rule": "Multiply FCFF only, then add net cash once. FCFE is shown for reference and never "
            "combined with net cash.",
            "net_cash": {
                **derived(net_cash, "cash + marketable debt securities - total debt"),
                "as_of": end,
                "parts": cash_parts,
                "left_out": "equity stakes, operating leases and guarantees",
            },
            "frozen_v2_note": "Frozen v2 multiplies NVIDIA's own free cash flow, which already includes "
            "interest income, and then adds the cash that earns it. This companion does not change v2.",
            "value_per_share": unavailable(
                "a forward FCFF with evidence that it persists",
                "a multiple with evidence",
                "a qualified dated price",
                "a share count at the valuation date",
            ),
        },
        "recognition": {
            "issuer_total": {
                "period": "H1",
                "revenue": income["H1"]["revenue"],
                "from_customer_prepayments_and_deferred_revenue": derived(
                    prepaid, "revenue recognized in the deferred revenue roll"
                ),
                "not_through_deferred_revenue": derived(
                    h1_revenue - prepaid, "revenue less the deferred revenue part"
                ),
                "deferred_revenue_roll": roll,
            },
            "drivers": drivers,
            "linked_to_ledger": recognised_revenue([]),
        },
        "coverage": {
            "known": {
                "h1_revenue": h1_revenue,
                "share_paid_or_billed_before_recognition": round(prepaid / h1_revenue, 6),
                "orders_over_one_year_not_yet_recognized": rpo,
                "customer_prepayments_and_deferred_revenue_held": roll["closing"],
            },
            "assumed": ["tax rate on interest", "receivable days held constant when splitting receivables growth"],
            "unknown": {
                "order_book_of_one_year_or_less": unavailable("NVIDIA does not disclose it"),
                "h1_revenue_traced_to_a_named_commitment": recognised_revenue([]),
                "ledger_drivers_without_nvidia_dollars": sum(
                    row["nvidia_revenue"]["value"] is None for row in drivers
                ),
                "ledger_drivers": len(drivers),
                "gross_margin_by_product": unavailable("NVIDIA does not disclose it"),
                "what_is_in_the_receivables_residual": unavailable(
                    "receivables by payment term", "shipment dates within each quarter"
                ),
            },
        },
    }


def render(companion: dict[str, Any]) -> str:
    return json.dumps(companion, indent=1, sort_keys=True, ensure_ascii=False, allow_nan=False) + "\n"


def build_from_repo(root: Path = REPO) -> dict[str, Any]:
    return build(
        gzip.decompress((root / FACTS_PATH).read_bytes()),
        gzip.decompress((root / FILING_PATH).read_bytes()),
        (root / CASH_PATH).read_bytes(),
        (root / LEDGER_PATH).read_bytes(),
    )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--check", action="store_true", help="compare with the committed companion instead of printing")
    args = ap.parse_args(argv)
    text = render(build_from_repo())
    if args.check:
        same = (REPO / COMPANION_PATH).read_text(encoding="utf-8") == text
        print("companion reproduces" if same else "companion differs from a fresh build")
        return 0 if same else 1
    sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
