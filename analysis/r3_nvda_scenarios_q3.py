"""R3 (#1085): bear, base and bull scenarios that use margins, commitments and cash timing.

The frozen v2 scenarios go from revenue straight to a free cash flow margin. This companion starts
from NVIDIA's Q3 FY2027 10-Q and walks each of the next four quarters through:

    revenue -> gross margin -> operating profit -> tax -> operating cash flow -> capital spending
    supply commitments due -> share taken -> purchases -> inventory and payables
    revenue -> days outstanding -> receivables

The result before working capital is an unlevered free cash flow (FCFF) proxy: before interest and other
financing, so net cash is added separately, and it is not FCFE. A multiple is applied to that proxy only.
Working-capital movements are dated and count once.
These are conditional calculations, not forecasts. Observed inputs come from pinned files; everything
else is an assumption with its reason. Offline: nothing is fetched and no database is read.
Units are USD millions unless a name says otherwise.
"""

from __future__ import annotations

import argparse
import copy
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
import re
import sys
from typing import Any

from analysis import r3_nvda_bridge as base
from analysis import r3_nvda_bridge_q3 as q3
from analysis.r3_nvda_cash_source import Rows
from analysis.r3_nvda_ledger import FROZEN_FILES, REPO

SCHEMA = "r3-nvda-scenarios-q3/1"
#: First build. A replay of any earlier decision must not read this companion.
BUILT_AT = "2026-12-30T01:52:27Z"
#: Ask for this to read the companion as it stands now, for review.
CURRENT_REVIEW = "current_review"
REVIEW = {"person_reviewed": False, "statement": "No person has reviewed these assumptions or results."}
COMPANION_PATH = Path("docs/research/r3-nvda/scenarios-q3-companion-v1.json")
Q3_SHA256 = "3f01a8fc1f295c112bae47a708fa177def972e273f07b1832a10909847ab1fbb"
REPORT_PATH = Path("docs/research/r3-nvda/post-report-q3fy27.md")
REPORT_SHA256 = "c136475266b09adfdef2fc0b04468b7e62c5eba606915dd9c9d7fdfc6eddbd84"
FROZEN_PATH = Path("docs/research/r3-nvda/scenarios-v2.json")

QUARTERS = ("Q4 FY2027", "Q1 FY2028", "Q2 FY2028", "Q3 FY2028")
#: Fiscal 2027 has 53 weeks, so its fourth quarter has 14.
WEEKS = (14, 13, 13, 13)
YEARS = ("2027_remainder", "2028", "2029", "2030", "2031", "2032_and_after")
NAMES = ("bear", "base", "bull")

#: Text that must be in the pinned files, so a transcribed figure can't drift from its source.
GUIDANCE_QUOTES = (
    "Revenue is expected to be $130.0 billion, plus or minus 3%.",
    "GAAP and non-GAAP gross margins are expected to be between 71.0% and 72.0%.",
    "opex \u2248$11.0B GAAP",
)
FILING_QUOTES = (
    "The fourth quarter of fiscal year 2027 will be a 14-week quarter.",
    "in certain instances, these agreements may be cancelable, rescheduled, or adjustable for our business needs "
    "prior to placing firm orders.",
    "we may be unable to reduce these commitments.",
)
OBLIGATIONS = re.compile(
    r"Approximately (\d+) ?% of revenue from contracts greater than one year in length will be recognized over the "
    r"next 12 months"
)


def assume(value: Any, why: str) -> dict[str, Any]:
    if not why.strip():
        raise ValueError("an assumption needs a written reason")
    return {"value": value, "kind": "assumed", "why": why}


# ------------------------------------------------------------------------ inputs


def commitment_table(rows: list[str]) -> dict[str, dict[str, Any]]:
    """NVIDIA's commitments by fiscal year, in USD millions. Each line must add to its total."""
    header = [i for i, row in enumerate(rows) if row.startswith("Remainder of 2027 2028 2029 2030 2031 2032")]
    if len(header) != 2:
        raise ValueError("commitment tables not found")
    labels = {
        "supply_and_capacity": ("Supply and capacity", header[0], header[1]),
        "cloud_services": ("Cloud service agreements", header[0], header[1]),
        "equity_investments": ("Equity investments", header[0], header[1]),
        "capital_expenditures": ("Capital expenditures", header[0], header[1]),
        "neocloud_services": ("Neocloud cloud service agreements (1)", header[1], len(rows)),
    }
    out = {}
    for name, (label, start, end) in labels.items():
        found = [row for row in rows[start:end] if row.startswith(label + " ")]
        if len(found) != 1:
            raise ValueError(f"missing or ambiguous commitment row: {label}")
        cells = found[0][len(label) :].replace("$", " ").split()
        if len(cells) != len(YEARS) + 1 or any(not re.fullmatch(r"\d+|\u2014", cell) for cell in cells):
            raise ValueError(f"unexpected commitment row: {found[0]}")
        amounts = [0 if cell == "\u2014" else int(cell) * 1000 for cell in cells]
        if sum(amounts[:-1]) != amounts[-1]:
            raise ValueError(f"commitment row does not add up: {label}")
        out[name] = {
            "kind": "observed",
            "by_year": dict(zip(YEARS, amounts)),
            "total": amounts[-1],
            "row_text": found[0],
            "accession": q3.ACCESSION,
        }
    return out


def _value(node: dict[str, Any]) -> float:
    return base._number(node["value"], "input")


def starting_point(filing_raw: bytes, prior_raw: bytes, q3_raw: bytes, report_raw: bytes) -> dict[str, Any]:
    """Observed Q3 inputs, NVIDIA's outlook and what they imply for days and purchases."""
    base._pinned(filing_raw, q3.FILING_SHA256, "Q3 10-Q")
    base._pinned(prior_raw, base.FILING_SHA256, "Q2 10-Q")
    bridge = json.loads(base._pinned(q3_raw, Q3_SHA256, "Q3 bridge"))
    report = base._pinned(report_raw, REPORT_SHA256, "Q3 report comparison").decode("utf-8")
    text = q3.page_text(filing_raw)
    for quote, where in [(x, report) for x in GUIDANCE_QUOTES] + [(x, text) for x in FILING_QUOTES]:
        if quote not in where:
            raise ValueError(f"quote not found: {quote[:60]}")
    parser, prior = Rows(), Rows()
    parser.feed(filing_raw.decode("utf-8"))
    prior.feed(prior_raw.decode("utf-8"))

    sheet = q3.section(parser.rows, "Cash and cash equivalents $", "Total liabilities")
    inventory = q3.observe(sheet, "Inventories", start=None)
    payables = q3.observe(sheet, "Accounts payable", start=None)
    earlier = q3.section(prior.rows, "Cash and cash equivalents $", "Total liabilities")
    opening = {**q3.observe(earlier, "Inventories", start=None), "accession": "0001045810-26-000075"}
    opening.update(period_end="2026-07-26", filed="2026-08-26")
    shares = q3.observe(q3.section(parser.rows, "Weighted average shares used", "Diluted"), "Diluted")

    lines, cash = bridge["operating_bridge"]["lines"], bridge["cash_lines"]
    revenue, cost = _value(lines["revenue"]), _value(lines["cost_of_revenue"])
    receivables = bridge["closing_balances"]["accounts_receivable"]
    purchases = cost + _value(inventory) - _value(opening)
    due = [row for row in prior.rows if row.startswith("Supply and capacity $ 92 $ 87 ")]
    share = OBLIGATIONS.findall(text)
    if len(due) != 1 or len(share) != 1:
        raise ValueError("prior commitment row or obligation share not found")
    obligations = bridge["recognition"]["remaining_performance_obligations_contracts_over_one_year"]
    return {
        "as_of": q3.END,
        "revenue": lines["revenue"],
        "gross_margin": bridge["operating_bridge"]["derived"]["gross_margin"],
        "tax_rate": bridge["operating_bridge"]["derived"]["effective_tax_rate"],
        "depreciation": cash["da"],
        "stock_compensation": cash["sbc"],
        "capex": base.derived(-_value(cash["capex"]), "capital spending in the quarter"),
        "inventory": inventory,
        "payables": payables,
        "receivables": receivables,
        "diluted_shares": shares,
        "net_cash": bridge["net_cash"],
        "deferred_revenue_current": bridge["closing_balances"]["deferred_revenue_current"],
        "obligations_due_in_12_months": base.derived(
            _value(obligations) * int(share[0]) / 100, f"{share[0]}% of remaining obligations on contracts over a year"
        ),
        "purchases": base.derived(purchases, "cost of revenue + rise in inventory"),
        "receivable_days": base.derived(_value(receivables) / revenue * 91, "receivables / revenue x 91 days"),
        "payable_days": base.derived(_value(payables) / purchases * 91, "accounts payable / purchases x 91 days"),
        "share_of_commitments_taken": {
            **base.derived(purchases / (92000 / 2), "Q3 purchases / half of what was due in the second half of FY2027"),
            "row_text": due[0],
            "limit": "cost of revenue includes costs that are not supply purchases, and the split between the two "
            "quarters is assumed even",
        },
        "commitments": commitment_table(parser.rows),
        "outlook_q4": {
            "revenue": 130000.0,
            "revenue_range": 0.03,
            "gross_margin_range": [0.71, 0.72],
            "operating_expenses": 11000.0,
            "quotes": list(GUIDANCE_QUOTES),
            "source_file_sha256": REPORT_SHA256,
        },
    }


def assumptions(start: dict[str, Any], frozen: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Every assumption of each scenario with its reason."""
    outlook, taken = start["outlook_q4"], round(_value(start["share_of_commitments_taken"]), 2)
    low, high = outlook["gross_margin_range"]
    middle, days = (low + high) / 2, _value(start["receivable_days"])
    actual = _value(start["gross_margin"])
    revenue = {
        "bear": (1 - outlook["revenue_range"], "low end of NVIDIA's outlook"),
        "base": (1.0, "midpoint of NVIDIA's outlook"),
        "bull": (1 + outlook["revenue_range"], "high end of NVIDIA's outlook"),
    }
    margin = {
        "bear": ([low, 0.70, 0.69, 0.68], "low end of the outlook, then one point lower each quarter; assumption"),
        "base": ([middle] * 4, "midpoint of the outlook, held"),
        "bull": ([high, 0.73, 0.74, round(actual, 3)], "high end of the outlook, then back to Q3's level"),
    }
    supply = {
        "bear": (1.0, "nothing can be cut: the 10-Q says NVIDIA 'may be unable to reduce these commitments'"),
        "base": (taken, "the share Q3's purchases imply (share_of_commitments_taken)"),
        "bull": (taken, "as in base; higher revenue uses more of it"),
    }
    collection = {
        "bear": ([days + 4 * n for n in range(1, 5)], "four more days each quarter, the rise NVIDIA reported for Q3"),
        "base": ([days] * 4, "Q3's days, held"),
        "bull": ([days - 1 * n for n in range(1, 5)], "back to Q2's 60 days over four quarters"),
    }
    released = {
        "bear": (_value(start["deferred_revenue_current"]), "current deferred revenue is earned and not replaced"),
        "base": (0.0, "new customer prepayments replace what is earned"),
        "bull": (0.0, "as in base"),
    }
    out = {}
    for name in NAMES:
        source = frozen["scenarios"][name]
        growth = [item["assumption"] for item in source["qoq_growth"][1:]]
        out[name] = {
            "q4_revenue": assume(outlook["revenue"] * revenue[name][0], revenue[name][1]),
            "weekly_growth": assume(growth, "frozen v2's growth after its guided quarter, applied per week"),
            "gross_margin": assume(*margin[name]),
            "commitments_taken": assume(*supply[name]),
            "receivable_days": assume(*collection[name]),
            "prepayments_not_replaced": assume(*released[name]),
            "multiple": assume(source["fcf_multiple"]["assumption"], "frozen v2's multiple; not measured"),
            "supply_slip": assume(0.0, "purchases arrive in the quarter they are due"),
        }
    return out


COMMON_ASSUMPTIONS = {
    "operating_expenses": "Q4 outlook, then 3% more per week each quarter",
    "tax": "Q3's effective rate, paid in the quarter it is expensed; a repeat of the Q2 timing swing is left out",
    "capital_spending": "Q4: capital commitments due in FY2027. After that, Q3's share of revenue",
    "shares": "Q3's diluted weighted average, held. No dilution path is assumed; "
    "after_stock_compensation shows the value with that pay counted as a cost",
    "non_cash_costs": "Q3's depreciation and stock compensation per week, held. Stock compensation is added back "
    "as in the cash bridge, although it dilutes holders",
    "supply_timing": "FY2028 commitments fall due evenly over its four quarters; the 10-Q gives years only",
    "supply_use": "all cost of revenue is met from purchases under these commitments. That makes the inventory build "
    "smaller than if some costs came on top",
    "inventory": "never drawn below its Q3 level, so purchases are at least the cost of revenue",
    "payables": "Q3's days of purchases, held",
}


# ----------------------------------------------------------------------- the path


def cash_path(start: dict[str, Any], case: dict[str, Any]) -> list[dict[str, float]]:
    """Four quarters from revenue to cash. Pure arithmetic on the given inputs."""
    pick = {name: item["value"] for name, item in case.items()}
    for name in ("gross_margin", "receivable_days"):
        if len(pick[name]) != 4:
            raise ValueError(f"{name} needs four quarters")
    if len(pick["weekly_growth"]) != 3:
        raise ValueError("weekly_growth needs the three quarters after the guided one")
    if not 0 <= pick["commitments_taken"] <= 1 or not 0 <= pick["supply_slip"] <= 1:
        raise ValueError("shares of commitments must be between 0 and 1")
    if not all(0 < margin < 1 for margin in pick["gross_margin"]):
        raise ValueError("gross margin must be between 0 and 1")
    if min(base._number(growth, "weekly_growth") for growth in pick["weekly_growth"]) <= -1:
        raise ValueError("revenue growth must be above -100%")
    released = base._number(pick["prepayments_not_replaced"], "prepayments_not_replaced")
    if not 0 <= released <= _value(start["deferred_revenue_current"]):
        raise ValueError("released prepayments must be between zero and current deferred revenue")
    if base._number(pick["q4_revenue"], "q4_revenue") <= 0:
        raise ValueError("revenue must be positive")
    if not 0 <= _value(start["tax_rate"]) < 1:
        raise ValueError("tax rate must be between 0 and 1")
    if min(_value(start[name]) for name in ("revenue", "purchases", "payable_days", "diluted_shares")) <= 0:
        raise ValueError("an opening denominator must be positive")
    if min(base._number(days, "receivable_days") for days in pick["receivable_days"]) < 0:
        raise ValueError("receivable days must not be negative")

    revenue_q3, tax = _value(start["revenue"]), _value(start["tax_rate"])
    supply, spending = start["commitments"]["supply_and_capacity"], start["commitments"]["capital_expenditures"]
    due = [supply["by_year"]["2027_remainder"], *[supply["by_year"]["2028"] / 4] * 3]
    receivables, inventory, payables = (_value(start[k]) for k in ("receivables", "inventory", "payables"))
    weekly = base._number(pick["q4_revenue"], "q4_revenue") / WEEKS[0]
    expenses = start["outlook_q4"]["operating_expenses"] / WEEKS[0]
    path, slipped = [], 0.0
    for n, quarter in enumerate(QUARTERS):
        if n:
            weekly *= 1 + base._number(pick["weekly_growth"][n - 1], "weekly_growth")
            expenses *= 1.03
        days = WEEKS[n] * 7
        revenue = weekly * WEEKS[n]
        cost = revenue * (1 - pick["gross_margin"][n])
        profit = revenue - cost - expenses * WEEKS[n]
        capex = spending["by_year"]["2027_remainder"] if n == 0 else revenue * _value(start["capex"]) / revenue_q3
        stock_pay = _value(start["stock_compensation"]) / 13 * WEEKS[n]
        operating = profit * (1 - tax) + _value(start["depreciation"]) / 13 * WEEKS[n] + stock_pay

        wanted = due[n] * pick["commitments_taken"]
        arriving = wanted * (1 - pick["supply_slip"]) + slipped
        slipped = wanted * pick["supply_slip"]
        purchases = max(arriving, cost)
        closing = {
            "receivables": revenue / days * pick["receivable_days"][n],
            "inventory": inventory + purchases - cost,
            "payables": purchases / days * _value(start["payable_days"]),
        }
        moves = {
            "receivables": receivables - closing["receivables"],
            "inventory": inventory - closing["inventory"],
            "payables": closing["payables"] - payables,
            "customer_prepayments": -pick["prepayments_not_replaced"] / 4,
        }
        receivables, inventory, payables = closing["receivables"], closing["inventory"], closing["payables"]
        path.append(
            {
                "quarter": quarter,
                "weeks": WEEKS[n],
                "revenue": revenue,
                "gross_profit": revenue - cost,
                "operating_profit": profit,
                "operating_cash_flow_before_timing": operating,
                "stock_compensation_added_back": stock_pay,
                "capital_spending": capex,
                "free_cash_flow_before_timing": operating - capex,
                "commitments_due": due[n],
                "purchases": purchases,
                "bought_beyond_commitments": purchases - arriving,
                "commitments_moved_to_next_quarter": slipped,
                "timing": moves,
                "timing_total": sum(moves.values()),
                "free_cash_flow": operating - capex + sum(moves.values()),
                "closing_inventory": inventory,
                "closing_receivables": receivables,
                "closing_payables": payables,
            }
        )
    return path


def outcome(start: dict[str, Any], case: dict[str, Any]) -> dict[str, Any]:
    """Four-quarter totals and value per share, with timing counted once."""
    path = cash_path(start, case)
    multiple = base._number(case["multiple"]["value"], "multiple")
    shares, net_cash = _value(start["diluted_shares"]), _value(start["net_cash"])
    if shares <= 0 or multiple <= 0:
        raise ValueError("shares and multiple must be positive")
    before = sum(step["free_cash_flow_before_timing"] for step in path)
    stock_pay = sum(step["stock_compensation_added_back"] for step in path)
    timing = {name: sum(step["timing"][name] for step in path) for name in path[0]["timing"]}
    # The four quarters hold 53 weeks; a multiple belongs on a 52-week year.
    to_year = 52 / sum(WEEKS)
    revenue = sum(step["revenue"] for step in path)
    total = sum(timing.values())
    return {
        "kind": "conditional calculation, not a forecast",
        "path": path,
        "revenue": revenue,
        "gross_margin": sum(step["gross_profit"] for step in path) / revenue,
        "operating_cash_flow_before_timing": sum(step["operating_cash_flow_before_timing"] for step in path),
        "capital_spending": sum(step["capital_spending"] for step in path),
        "stock_compensation_added_back": stock_pay,
        "free_cash_flow_before_timing": before,
        "timing": timing,
        "timing_total": total,
        "free_cash_flow": before + total,
        "free_cash_flow_margin": (before + total) / revenue,
        "inventory_at_end": path[-1]["closing_inventory"],
        "bought_beyond_commitments": sum(step["bought_beyond_commitments"] for step in path),
        "commitments_moved_past_the_window": path[-1]["commitments_moved_to_next_quarter"],
        "payables_at_end": path[-1]["closing_payables"],
        "cash_after_equity_commitments": cash_after_calls(start, before + total),
        "value_basis": "fixed Q3 FY2027 diluted weighted average shares; multiple on cash flow with stock "
        "compensation added back; not a price target",
        "conditional_value_per_share": (before * to_year * multiple + total + net_cash) / shares,
        "conditional_value_per_share_after_stock_compensation": (
            (before - stock_pay) * to_year * multiple + total + net_cash
        )
        / shares,
        "conditional_value_per_share_if_timing_repeats_every_year": (
            (before + total) * to_year * multiple + net_cash
        )
        / shares,
        "review": REVIEW,
    }


def equity_calls(start: dict[str, Any]) -> float:
    equity = start["commitments"]["equity_investments"]["by_year"]
    return equity["2027_remainder"] + equity["2028"] * 3 / 4


def cash_after_calls(start: dict[str, Any], free_cash_flow: float) -> dict[str, Any]:
    """Liquidity only. The stakes bought get no value here, and nothing here enters the value per share."""
    calls = equity_calls(start)
    return {
        "opening_net_cash": _value(start["net_cash"]),
        "free_cash_flow": free_cash_flow,
        "equity_investment_commitments": -calls,
        "closing_net_cash": _value(start["net_cash"]) + free_cash_flow - calls,
        "left_out": "interest, dividends, share buybacks, guarantees and any value of the stakes bought",
    }


def _with(case: dict[str, Any], **changes: Any) -> dict[str, Any]:
    out = copy.deepcopy(case)
    for name, value in changes.items():
        out[name] = assume(value, "sensitivity")
    return out


def sensitivities(start: dict[str, Any], case: dict[str, Any]) -> dict[str, Any]:
    """One or two inputs of the base case moved at a time."""
    base_margin, days = case["gross_margin"]["value"], case["receivable_days"]["value"]
    growth = case["weekly_growth"]["value"]
    margins, taken = (-0.04, -0.02, 0.0, 0.02), (0.6, 0.8, 1.0)
    late = [0.0, *growth[:2]]

    def short(changed: dict[str, Any]) -> dict[str, float]:
        result = outcome(start, changed)
        keys = ("free_cash_flow", "timing_total", "conditional_value_per_share", "bought_beyond_commitments")
        return {key: result[key] for key in (*keys, "commitments_moved_past_the_window", "payables_at_end")}

    return {
        "conditional_value_per_share_by_gross_margin_and_multiple": [
            {
                "gross_margin": round(base_margin[0] + shift, 4),
                **{
                    f"{multiple}x": outcome(
                        start, _with(case, gross_margin=[m + shift for m in base_margin], multiple=float(multiple))
                    )["conditional_value_per_share"]
                    for multiple in (20, 28, 35)
                },
            }
            for shift in margins
        ],
        "free_cash_flow_by_commitments_taken_and_receivable_days": [
            {
                "commitments_taken": share,
                **{
                    f"days_{shift:+d}": outcome(
                        start, _with(case, commitments_taken=share, receivable_days=[d + shift for d in days])
                    )["free_cash_flow"]
                    for shift in (-10, 0, 10)
                },
            }
            for share in taken
        ],
        "timing": {
            "as_base": short(case),
            "note": "Assumed growth and assumed purchase dates are moved. No order or shipment is modelled, and a "
            "late supply quarter never limits revenue: any gap is bought beyond the commitments and shown.",
            "revenue_growth_one_quarter_later": short(_with(case, weekly_growth=late)),
            "a_quarter_of_purchases_one_quarter_later": short(_with(case, supply_slip=0.25)),
            "all_commitments_taken_and_growth_later": short(
                _with(case, weekly_growth=late, commitments_taken=1.0)
            ),
        },
    }


def conversion(start: dict[str, Any], results: dict[str, Any]) -> dict[str, Any]:
    """How much of each revenue path a disclosed customer contract covers, and what supply implies."""
    contracted = _value(start["obligations_due_in_12_months"]) + _value(start["deferred_revenue_current"])
    supply = start["commitments"]["supply_and_capacity"]["by_year"]
    due = supply["2027_remainder"] + supply["2028"] * 3 / 4
    return {
        "customer_side": {
            "at_most_covered_by_disclosed_contracts": {
                **base.derived(contracted, "12-month share of long contracts + current deferred revenue"),
                "limit": "an upper bound, because the two overlap",
            },
            "share_of_revenue_covered_at_most": {n: contracted / results[n]["revenue"] for n in NAMES},
            "customer_orders": base.unavailable("NVIDIA does not disclose its order book"),
            "ledger_commitments_tied_to_revenue": base.recognised_revenue([]),
        },
        "supply_side": {
            "due_in_four_quarters": base.derived(due, "rest of FY2027 + three quarters of FY2028"),
            "cost_of_revenue_in_four_quarters": {
                n: sum(s["revenue"] - s["gross_profit"] for s in results[n]["path"]) for n in NAMES
            },
            "revenue_that_would_use_it_all": {
                n: due / (1 - results[n]["gross_margin"]) for n in NAMES
            },
        },
        "cash_calls_outside_free_cash_flow": {
            "equity_investments": base.derived(equity_calls(start), "rest of FY2027 + three quarters of FY2028"),
            "note": "They use cash (cash_after_equity_commitments) but are not deducted from value: they buy stakes, "
            "and stakes are left out of net cash too. Guarantees of up to $118.0B are contingent and left out.",
        },
    }


def _round(node: Any) -> Any:
    if isinstance(node, dict):
        return {key: _round(value) for key, value in node.items()}
    if isinstance(node, list):
        return [_round(value) for value in node]
    return round(node, 6 if abs(node) < 10 else 2) if isinstance(node, float) else node


def build(
    filing_raw: bytes, prior_raw: bytes, q3_raw: bytes, report_raw: bytes, frozen_raw: bytes
) -> dict[str, Any]:
    frozen = json.loads(base._pinned(frozen_raw, FROZEN_FILES[FROZEN_PATH.as_posix()], "frozen v2 scenarios"))
    start = starting_point(filing_raw, prior_raw, q3_raw, report_raw)
    cases = assumptions(start, frozen)
    results = {name: outcome(start, cases[name]) for name in NAMES}
    return _round(
        {
            "schema": SCHEMA,
            "built_at": BUILT_AT,
            "review": REVIEW,
            "unit": "USD millions; value per share in USD",
            "label": "Conditional calculations, not forecasts. No recommendation or trade signal.",
            "inputs": {
                "q3_10q": q3.FILING_SHA256,
                "q2_10q": base.FILING_SHA256,
                "q3_bridge": Q3_SHA256,
                "q3_report_comparison": REPORT_SHA256,
                "frozen_v2_scenarios": FROZEN_FILES[FROZEN_PATH.as_posix()],
            },
            "observed": start,
            "assumed": {"by_scenario": cases, "in_every_scenario": COMMON_ASSUMPTIONS},
            "scenarios": results,
            "conversion": conversion(start, results),
            "sensitivities_on_base": sensitivities(start, cases["base"]),
            "valuation": {
                "rule": "multiple x free cash flow before timing for 52 weeks + working-capital timing once + net "
                "cash. The cash flow is before interest (an FCFF proxy, not FCFE), so net cash is added once. That "
                "it persists is an assumption of each scenario, not a finding.",
                "against_the_market_price": base.unavailable("a dated price that passed the R1 checks"),
            },
        }
    )


def build_from_repo(root: Path = REPO) -> dict[str, Any]:
    return build(
        gzip.decompress((root / q3.FILING_PATH).read_bytes()),
        gzip.decompress((root / base.FILING_PATH).read_bytes()),
        (root / q3.COMPANION_PATH).read_bytes(),
        (root / REPORT_PATH).read_bytes(),
        (root / FROZEN_PATH).read_bytes(),
    )


def _instant(text: str) -> datetime:
    when = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if when.tzinfo is None:
        raise ValueError("as_of needs a time zone")
    return when.astimezone(timezone.utc)


def load(*, as_of: str, root: Path = REPO) -> dict[str, Any]:
    """The committed companion. Refused for an instant before it existed; read the frozen v2 set for that."""
    if as_of != CURRENT_REVIEW and _instant(as_of) < _instant(BUILT_AT):
        raise ValueError(f"these scenarios did not exist at {as_of} (built {BUILT_AT}); read the frozen v2 set")
    companion = json.loads((root / COMPANION_PATH).read_text(encoding="utf-8"))
    if companion != build_from_repo(root):
        raise ValueError("companion differs from a fresh build")
    return {**companion, "as_of": as_of}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--build", action="store_true", help="print a fresh companion")
    mode.add_argument("--check", action="store_true", help="compare the committed companion with a fresh build")
    mode.add_argument("--as-of", help=f"print the companion for '{CURRENT_REVIEW}' or an instant with time zone")
    args = ap.parse_args(argv)
    if args.as_of:
        sys.stdout.write(base.render(load(as_of=args.as_of)))
        return 0
    text = base.render(build_from_repo())
    if args.check:
        same = (REPO / COMPANION_PATH).read_text(encoding="utf-8") == text
        print("companion reproduces" if same else "companion differs from a fresh build")
        return 0 if same else 1
    sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
