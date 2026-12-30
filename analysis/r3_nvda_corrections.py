"""R3 (#1085): apply the second critic's corrections to the frozen NVIDIA ledger, on read.

Ledger v2 is frozen and stays unchanged. ``critic-pass2-20261125.md`` lists 171 flags on its 455
records in prose. This module turns them into one machine-readable file and a reader that returns
the ledger with the safe corrections applied.

A correction is applied only when the flag was re-checked, the re-check agreed, and the finding gives
one clear replacement. Every other flag stays attached to its record as a note, with its status.
No person has reviewed the ledger, the flags or these replacements, and the output says so.

Offline: it reads pinned repository files only.
"""

from __future__ import annotations

import argparse
from collections import Counter
import copy
import hashlib
import json
from pathlib import Path
import re
import sys
from typing import Any

from analysis.r3_nvda_ledger import (
    FREEZE_CUTOFF,
    FROZEN_LEDGER_SHA256,
    LEDGER_BUILT_AT,
    LEDGER_PATH,
    REPO,
    commitment_stack,
    validate_ledger,
)

SCHEMA = "r3-nvda-ledger-corrections/1"
#: First build. A replay of any earlier decision must read the frozen ledger instead.
BUILT_AT = "2026-12-30T01:44:26Z"
CRITIC_PATH = Path("docs/research/r3-nvda/critic-pass2-20261125.md")
CRITIC_SHA256 = "676dcd305f674109e0741a91a4f3ce2b9b0351e7b379aedb0735c6026662653b"
CORRECTIONS_PATH = Path("docs/research/r3-nvda/ledger-corrections-v1.json")

APPLIED = "applied"
NOTED = "rechecked_not_applied"
COUNTED = "counted_line_not_applied"
NOT_RECHECKED = "not_rechecked"
DISPUTED = "recheck_disagrees"
UNVERIFIABLE = "unverifiable"
MEANING = {
    APPLIED: "Re-checked, the re-check agreed, and the finding names a clear replacement. The reader applies "
    "the listed changes; the finding may raise further points that are not applied.",
    NOTED: "Re-checked and agreed, but the finding names no single replacement value. Shown as a note.",
    COUNTED: "A line in the counted total. Checked one by one, but the outcome was not recorded per line. "
    "Shown as a note; no value is disputed.",
    NOT_RECHECKED: "Raised by the second critic and not re-checked by anyone. Shown as a note.",
    DISPUTED: "The re-check disagreed with the critic. Shown as a note.",
    UNVERIFIABLE: "The record cannot be checked against a kept primary source.",
}
REVIEW = {
    "person_reviewed": False,
    "statement": "No person has reviewed the ledger, the flags or these replacements. Both critics are AI models.",
}

#: Fields a correction may change. The amounts of counted lines can never change here.
FIELDS = ("record_kind", "fiscal_period", "circularity", "conditions", "currency", "basis", "value")
_NO_CURRENCY = {"currency": None}
_NOT_CASH_OR_BALANCE = {"basis": "unknown"}
_FACT = {"record_kind": "financial_fact"}

#: Replacements stated by a re-checked finding. "conditions" adds to the record's own list.
REPLACEMENTS: dict[str, dict[str, Any]] = {
    # A percentage or a gigawatt figure carries no currency.
    "health-nebius-q3-customer-concentration": _NO_CURRENCY,
    "health-nscale-customer-concentration": _NO_CURRENCY,
    "health-coreweave-q3-customer-concentration": _NO_CURRENCY,
    "health-softbank-ltv-sep2026": _NO_CURRENCY,
    "health-openai-msft-24pct-funding": _NO_CURRENCY,
    "health-spacex-customer-b-concentration": _NO_CURRENCY,
    "health-spacex-nameplate-1.7gw": _NO_CURRENCY,
    "health-softbank-financial-policy": {**_NO_CURRENCY, "basis": "unknown"},
    # Accrual figures, face values, targets and undrawn capacity are neither cash flow nor balance sheet.
    # The schema has no label for them, so they take its neutral one.
    "health-anthropic-amazon-notes-6.2b": _NOT_CASH_OR_BALANCE,
    "health-oracle-10k-fy26-revolver-cp": _NOT_CASH_OR_BALANCE,
    "health-nebius-citi-364-day-facility": _NOT_CASH_OR_BALANCE,
    "health-nscale-capital-raised-to-date": _NOT_CASH_OR_BALANCE,
    "health-nscale-h1-net-loss-interest": _NOT_CASH_OR_BALANCE,
    "health-oracle-8k-20261104-equity": {**_NOT_CASH_OR_BALANCE, "fiscal_period": "2026-11-04"},
    "health-oracle-8k-20261104-notes": _NOT_CASH_OR_BALANCE,
    "health-oracle-424b2-undrawn-capacity": _NOT_CASH_OR_BALANCE,
    "health-coreweave-fy26-capex-guide": _NOT_CASH_OR_BALANCE,
    "health-coreweave-q3-adjusted-operating-income": _NOT_CASH_OR_BALANCE,
    "health-coreweave-q3-interest-expense": _NOT_CASH_OR_BALANCE,
    "health-coreweave-q3-revenue": _NOT_CASH_OR_BALANCE,
    "health-coreweave-q3-total-liquidity": _NOT_CASH_OR_BALANCE,
    "health-coreweave-2033-convertible-notes": _NOT_CASH_OR_BALANCE,
    "health-googl-8k-20261105-eur-notes": _NOT_CASH_OR_BALANCE,
    "health-googl-10q-2026-notes": _NOT_CASH_OR_BALANCE,
    "health-nebius-q3-adjusted-ebitda": _NOT_CASH_OR_BALANCE,
    "health-nebius-q3-operating-income-vs-interest": _NOT_CASH_OR_BALANCE,
    "health-nebius-q3-revenue": _NOT_CASH_OR_BALANCE,
    "health-oracle-10q-q1fy27-interest-expense": _NOT_CASH_OR_BALANCE,
    "health-oracle-10q-q1fy27-operating-income": _NOT_CASH_OR_BALANCE,
    "health-softbank-loan-using-openai-shares": {"basis": "cash_flow"},
    # Holdings and money already spent or received are facts, not commitments.
    "nvda-10q-q2fy27-h1-equity-purchases": _FACT,
    "nvda-13f-20260630-coreweave": _FACT,
    "nvda-13f-20260630-intel": _FACT,
    "nvda-13f-20260630-spacex": _FACT,
    "nvda-13g-20260713-nebius-9.3pct": _FACT,
    "oracle-q1fy27-customer-prepayments-11.4b": {**_FACT, "basis": "cash_flow"},
    # Periods the finding states.
    "health-amzn-10q-openai-aws-commitment": {"fiscal_period": "Q1 2026"},
    "health-googl-10q-equity-raise": {"fiscal_period": "Q2 2026"},
    "health-oracle-investorday-fcf-timeline": {"fiscal_period": "FY2029 (ended 2029-05-31)"},
    "health-oracle-investorday-funding-cap": {"fiscal_period": "FY2027-FY2030", "basis": "unknown"},
    "health-oracle-investorday-net-debt-target": {"fiscal_period": "FY2029"},
    "health-nebius-nvidia-prefunded-warrants": {"fiscal_period": "Q1 2026"},
    "health-nscale-anthropic-financing-not-committed": {"fiscal_period": None},
    "health-nscale-microsoft-sow-terminated": {"fiscal_period": None},
    "health-nscale-use-of-proceeds": {"fiscal_period": None},
    "health-nscale-convertible-loan-notes": {"fiscal_period": "Q3 2026"},
    "health-coreweave-q4-interest-guide": {"fiscal_period": "Q4 2026 (ending 2026-12-31)"},
    "health-coreweave-2026-high-yield-pricing": {"fiscal_period": "Q2 2026", "basis": "unknown"},
    "health-coreweave-nvidia-private-placement-2026": {"fiscal_period": "Q1 2026 (ended 2026-03-31)"},
    "health-softbank-sb7-loss": {"fiscal_period": "H1 FY2026 (six-month period ended 2026-09-30)"},
    "health-softbank-openai-cumulative": {"fiscal_period": "Q3 FY2026 (as of 2026-10-01)", "basis": "unknown"},
    # Conditions the source states and the record left out.
    "health-amzn-10q-supplier-loan-facility": {
        "basis": "unknown",
        "conditions": ["undrawn at the balance date; discretionary, variable cap of up to $80.0B, secured on assets"],
    },
    "googl-q3-2026-tpu-repurchase-guarantees": {"conditions": ["contingent maximum repurchase guarantee"]},
    "anthropic-s1a-nvda-private-placement": {
        "conditions": ["contingent on IPO completion and closing conditions, including stockholder approval"]
    },
    "anthropic-s1a-spacexai-120.5b": {
        "conditions": [
            "'up to' ceiling; each agreement is cancellable by either party on 90 days' notice after Jan/Mar 2027"
        ]
    },
    "health-anthropic-commitments-900.9b": {
        "conditions": ["about $186.2B is subject to exercisable termination rights or contingent pre-commencement terms"]
    },
    "health-anthropic-nscale-lambda-nvidia": {
        "conditions": ["about $34.9B of the Lambda total is currently terminable by either party"]
    },
    "sbenergy-s1a-nvda-3.0b": {
        "conditions": ["$1.5B private placement is contingent on the IPO closing; $1.5B already prepaid settles at the IPO"]
    },
    # Labels and one value the finding replaces outright.
    "nvda-10q-q2fy27-public-warrants-received": {"circularity": "unknown"},
    "health-openai-crwv-credit-risk": {"value": None},
}


def _table(text: str, columns: int) -> list[list[str]]:
    """Rows of the one flag table in a section, without its header."""
    rows = [
        [cell.strip() for cell in re.split(r"(?<!\\)\|", line)][1:-1]
        for line in text.splitlines()
        if line.startswith("| ")
    ][1:]
    if not rows or any(len(row) != columns for row in rows):
        raise ValueError("critic table has an unexpected shape")
    return rows


def parse_flags(critic: str) -> list[dict[str, Any]]:
    """The 171 flags of the second critic pass, with how far each one was re-checked."""
    start, middle = critic.index("## A. "), critic.index("## B. ")
    flags = []
    for rid, verdict, checks, finding, recheck in _table(critic[start:middle], 5):
        if verdict == "UNVERIFIABLE":
            status = UNVERIFIABLE
        elif recheck.startswith("AGREE"):
            status = NOTED
        elif recheck.startswith("DISAGREE"):
            status = DISPUTED
        else:
            status = NOT_RECHECKED
        flags.append({"id": rid, "status": status, "checks": checks, "finding": finding, "recheck": recheck})
    for rid, counted, _first, verdict, checks, finding in _table(critic[middle:], 6):
        if verdict == "UNVERIFIABLE":
            status = UNVERIFIABLE
        else:
            status = COUNTED if counted == "YES" else NOT_RECHECKED
        flags.append({"id": rid, "status": status, "checks": checks, "finding": finding, "recheck": None})
    return flags


def _holder(record: dict[str, Any], field: str) -> dict[str, Any]:
    if field not in FIELDS:
        raise ValueError(f"field cannot be corrected: {field}")
    return record["amount"] if field in ("currency", "basis", "value") else record


def _pinned(raw: bytes, sha256: str | None, name: str) -> bytes:
    if sha256 is None or hashlib.sha256(raw).hexdigest() != sha256:
        raise ValueError(f"{name} hash mismatch")
    return raw


def _records(ledger_raw: bytes) -> list[dict[str, Any]]:
    text = _pinned(ledger_raw, FROZEN_LEDGER_SHA256, "frozen v2 ledger").decode("utf-8")
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def build(ledger_raw: bytes, critic_raw: bytes) -> dict[str, Any]:
    """The corrections file, from the frozen ledger and the critic's report."""
    by_id = {record["id"]: record for record in _records(ledger_raw)}
    flags = parse_flags(_pinned(critic_raw, CRITIC_SHA256, "critic pass 2").decode("utf-8"))
    ids = [flag["id"] for flag in flags]
    if len(set(ids)) != len(ids) or not set(ids) <= set(by_id):
        raise ValueError("flags must name distinct ledger records")
    if not set(REPLACEMENTS) <= set(ids):
        raise ValueError("a replacement has no flag behind it")
    for flag in flags:
        flag["changes"] = []
        wanted = REPLACEMENTS.get(flag["id"])
        if wanted is None:
            continue
        if flag["status"] != NOTED:
            raise ValueError(f"{flag['id']}: only a flag whose re-check agreed may be applied")
        record = by_id[flag["id"]]
        for field, value in wanted.items():
            before = _holder(record, field)[field]
            after = [*before, *value] if field == "conditions" else value
            if before == after:
                raise ValueError(f"{flag['id']}: {field} already has this value")
            flag["changes"].append({"field": field, "before": before, "after": after})
        flag["status"] = APPLIED
    count = Counter(flag["status"] for flag in flags)
    return {
        "schema": SCHEMA,
        "built_at": BUILT_AT,
        "review": REVIEW,
        "inputs": {
            LEDGER_PATH.as_posix(): FROZEN_LEDGER_SHA256,
            CRITIC_PATH.as_posix(): CRITIC_SHA256,
        },
        "records": len(by_id),
        "records_without_a_flag": len(by_id) - len(flags),
        "status_meaning": MEANING,
        "status_counts": {status: count[status] for status in MEANING},
        "flags": flags,
    }


def apply(records: list[dict[str, Any]], corrections: dict[str, Any]) -> list[dict[str, Any]]:
    """Copies of the records with applied corrections made and every flag attached as ``correction``."""
    if corrections.get("schema") != SCHEMA:
        raise ValueError("unsupported corrections schema")
    out = copy.deepcopy(records)
    by_id = {record["id"]: record for record in out}
    seen: set[str] = set()
    for flag in corrections["flags"]:
        rid, status, changes = flag["id"], flag["status"], flag["changes"]
        if rid not in by_id or rid in seen:
            raise ValueError(f"{rid}: unknown or repeated record")
        seen.add(rid)
        if status not in MEANING or bool(changes) != (status == APPLIED):
            raise ValueError(f"{rid}: only applied flags may carry changes")
        record = by_id[rid]
        if changes and record["counted"]:
            raise ValueError(f"{rid}: a counted line cannot be changed here")
        for change in changes:
            holder = _holder(record, change["field"])
            if holder[change["field"]] != change["before"]:
                raise ValueError(f"{rid}: {change['field']} is not what the correction expects")
            holder[change["field"]] = copy.deepcopy(change["after"])
        record["correction"] = {key: flag[key] for key in ("status", "checks", "finding", "recheck", "changes")}
    return out


def load_corrected(root: Path = REPO) -> dict[str, Any]:
    """The frozen ledger with its corrections, revalidated, plus what is still open."""
    corrections = json.loads((root / CORRECTIONS_PATH).read_text(encoding="utf-8"))
    ledger_raw, critic_raw = (root / LEDGER_PATH).read_bytes(), (root / CRITIC_PATH).read_bytes()
    if corrections != build(ledger_raw, critic_raw):
        raise ValueError("corrections file differs from a fresh build")
    frozen = _records(ledger_raw)
    records = apply(frozen, corrections)
    problems = validate_ledger(records, FREEZE_CUTOFF, LEDGER_BUILT_AT)
    if problems:
        raise ValueError(f"corrected ledger is not valid: {problems[:3]}")
    before, after = commitment_stack(frozen), commitment_stack(records)
    for key in ("stack_usd_bn", "counted_by_circularity_usd_bn", "counted_by_firmness_usd_bn", "counted_total_usd_bn"):
        if before[key] != after[key]:
            raise ValueError("a correction moved the counted total")
    return {
        "records": records,
        "review": corrections["review"],
        "status_counts": corrections["status_counts"],
        "counted_total_usd_bn": after["counted_total_usd_bn"],
    }


def render(corrections: dict[str, Any]) -> str:
    return json.dumps(corrections, indent=1, ensure_ascii=False, sort_keys=True) + "\n"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--build", action="store_true", help="print a fresh corrections file")
    mode.add_argument("--records", action="store_true", help="print the corrected records as JSON Lines")
    args = ap.parse_args(argv)
    if args.build:
        sys.stdout.write(render(build((REPO / LEDGER_PATH).read_bytes(), (REPO / CRITIC_PATH).read_bytes())))
        return 0
    result = load_corrected()
    if args.records:
        for record in result["records"]:
            print(json.dumps(record, ensure_ascii=False, sort_keys=True))
        return 0
    print(json.dumps({key: value for key, value in result.items() if key != "records"}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
