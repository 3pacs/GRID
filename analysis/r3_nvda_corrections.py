"""R3 (#1085): apply the second critic's corrections to the frozen NVIDIA ledger, on read.

Ledger v2 is frozen and stays unchanged. ``critic-pass2-20261125.md`` lists 171 flags on its 455
records in prose. This module turns them into one machine-readable file and a reader that returns
the ledger with the safe corrections applied.

A correction is applied only when the flag was re-checked, the re-check agreed, and the finding gives
one clear replacement. If the finding raises more than was changed, the record is only partially applied
and names the fields still in dispute. Every other flag stays attached as a note, with its status.
No person has reviewed the ledger, the flags or these replacements, and every exported record says so.
This checks the ledger against the critic's report, not against the filings again.

Offline: it reads pinned repository files only.
"""

from __future__ import annotations

import argparse
from collections import Counter
import copy
from datetime import datetime, timezone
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
BUILT_AT = "2026-12-30T01:50:33Z"
CRITIC_PATH = Path("docs/research/r3-nvda/critic-pass2-20261125.md")
CRITIC_SHA256 = "676dcd305f674109e0741a91a4f3ce2b9b0351e7b379aedb0735c6026662653b"
CORRECTIONS_PATH = Path("docs/research/r3-nvda/ledger-corrections-v1.json")

APPLIED = "applied"
PARTIAL = "partially_applied"
NOTED = "rechecked_not_applied"
COUNTED = "counted_line_not_applied"
NOT_RECHECKED = "not_rechecked"
DISPUTED = "recheck_disagrees"
UNVERIFIABLE = "unverifiable"
MEANING = {
    APPLIED: "Re-checked, the re-check agreed, and every point of the finding is covered by the listed changes.",
    PARTIAL: "Re-checked and agreed, and the listed changes are made, but the finding disputes more. "
    "unresolved_fields names what is still wrong or missing.",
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

NO_FLAG = "no_flag"
#: Ask for this to read the corrections as they stand now, for review.
CURRENT_REVIEW = "current_review"

#: Fields a correction may change. The amounts of counted lines can never change here.
FIELDS = ("record_kind", "fiscal_period", "circularity", "conditions", "currency", "units", "basis", "value")
_NO_CURRENCY = {"currency": None}
_NOT_CASH_OR_BALANCE = {"basis": "unknown"}
_FACT = {"record_kind": "financial_fact"}


def _target(condition: str) -> dict[str, Any]:
    """A target or guidance: something the company announced, not an amount it realized."""
    return {"record_kind": "event", "basis": "unknown", "conditions": [condition]}


def _holding(value: float) -> dict[str, Any]:
    """A 13F market value: whole dollars in the filing, stated here in millions, the schema's unit."""
    return {**_FACT, "value": value, "units": "millions"}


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
    "health-softbank-financial-policy": {
        **_target("policy ceiling: below 25% in normal times, 35% in extraordinary ones; actual figure 15.9%"),
        **_NO_CURRENCY,
    },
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
    "health-coreweave-fy26-capex-guide": _target("non-binding guidance; low end of $37-39B"),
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
    "nvda-10q-q2fy27-h1-equity-purchases": {**_FACT, "value": -42404},
    "nvda-13f-20260630-coreweave": {**_holding(4699.617158), "circularity": "unknown"},
    "nvda-13f-20260630-intel": {**_holding(29989.261126), "basis": "unknown"},
    "nvda-13f-20260630-spacex": {**_holding(20975.594582), "basis": "unknown"},
    "nvda-13g-20260713-nebius-9.3pct": {**_FACT, "circularity": "unknown"},
    "oracle-q1fy27-customer-prepayments-11.4b": {**_FACT, "basis": "cash_flow"},
    # Periods the finding states.
    "health-amzn-10q-openai-aws-commitment": {"fiscal_period": "Q1 2026"},
    "health-googl-10q-equity-raise": {"fiscal_period": "Q2 2026"},
    "health-oracle-investorday-fcf-timeline": {
        **_target("company target of $30B or more, non-GAAP and forward-looking; not realized cash flow"),
        "fiscal_period": "FY2029 (ended 2029-05-31)",
    },
    "health-oracle-investorday-funding-cap": {
        **_target("forward-looking cap on capital raising, excluding refinancing; not realized cash flow"),
        "fiscal_period": "FY2027-FY2030",
    },
    "health-oracle-investorday-net-debt-target": {
        "record_kind": "event",
        "fiscal_period": "FY2029",
        "conditions": ["forward-looking target: net debt below 3.5 times adjusted EBITDA; not a measured ratio"],
        "value": None,
    },
    "health-nebius-nvidia-prefunded-warrants": {"fiscal_period": "Q1 2026"},
    "health-nscale-anthropic-financing-not-committed": {"fiscal_period": None},
    "health-nscale-microsoft-sow-terminated": {"fiscal_period": None},
    "health-nscale-use-of-proceeds": {"fiscal_period": None},
    "health-nscale-convertible-loan-notes": {"fiscal_period": "Q3 2026", "basis": "unknown"},
    "health-coreweave-q4-interest-guide": {
        "record_kind": "event",
        "fiscal_period": "Q4 2026 (ending 2026-12-31)",
        "conditions": ["guidance; low end of $1.05-1.15B"],
    },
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
        "circularity": "unknown",
        "conditions": ["$1.5B private placement is contingent on the IPO closing; $1.5B already prepaid settles at the IPO"],
    },
    # Labels and one value the finding replaces outright.
    "nvda-10q-q2fy27-public-warrants-received": {"circularity": "unknown"},
    "health-openai-crwv-credit-risk": {"value": None},
}

_13F_OPEN = ("source.quote", "source.published_at", "fiscal_period", "issuer")
#: What the finding still disputes after the changes above, by ledger field.
UNRESOLVED: dict[str, tuple[str, ...]] = {
    "health-amzn-10q-openai-aws-commitment": ("timing",),
    "googl-q3-2026-tpu-repurchase-guarantees": ("source.quote",),
    "health-googl-10q-2026-notes": ("conditions",),
    "health-oracle-10k-fy26-revolver-cp": ("conditions",),
    "health-oracle-investorday-net-debt-target": ("amount.value", "amount.units", "source.quote"),
    "health-nebius-citi-364-day-facility": ("fiscal_period", "source.published_at"),
    "health-nebius-nvidia-prefunded-warrants": ("source.published_at",),
    "health-nebius-q3-customer-concentration": ("conditions", "source.published_at"),
    "health-nscale-convertible-loan-notes": ("conditions",),
    "health-nscale-use-of-proceeds": ("conditions",),
    "health-oracle-424b2-undrawn-capacity": ("source.published_at",),
    "nvda-13f-20260630-coreweave": _13F_OPEN,
    "nvda-13f-20260630-intel": _13F_OPEN,
    "nvda-13f-20260630-spacex": _13F_OPEN,
    "health-softbank-loan-using-openai-shares": ("conditions",),
    "health-spacex-nameplate-1.7gw": ("source.published_at",),
    "nvda-13g-20260713-nebius-9.3pct": ("source.quote",),
    "health-softbank-sb7-loss": ("conditions",),
    "health-coreweave-2026-high-yield-pricing": ("conditions",),
    "health-coreweave-q3-customer-concentration": ("conditions",),
    "health-nebius-q3-operating-income-vs-interest": ("unknowns",),
    "anthropic-s1a-nvda-private-placement": ("amount.value",),
    "health-anthropic-amazon-notes-6.2b": ("unknowns",),
    "sbenergy-s1a-nvda-3.0b": ("issuer", "source.doc_type"),
    "oracle-q1fy27-customer-prepayments-11.4b": ("dedup_group", "source.quote"),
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
    return record["amount"] if field in ("currency", "units", "basis", "value") else record


def _pinned(raw: bytes, sha256: str | None, name: str) -> bytes:
    if sha256 is None or hashlib.sha256(raw).hexdigest() != sha256:
        raise ValueError(f"{name} hash mismatch")
    return raw


def _records(ledger_raw: bytes) -> list[dict[str, Any]]:
    text = _pinned(ledger_raw, FROZEN_LEDGER_SHA256, "frozen v2 ledger").decode("utf-8")
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def _open_fields(record: dict[str, Any], fields: tuple[str, ...], wanted: dict[str, Any]) -> list[str]:
    """Check the names of disputed fields. A disputed number must have been withheld, not left standing."""
    for name in fields:
        node: Any = record
        for part in name.split("."):
            if part not in node:
                raise ValueError(f"{record['id']}: no field {name}")
            node = node[part]
    if "amount.value" in fields and wanted.get("value", record["amount"]["value"]) is not None:
        raise ValueError(f"{record['id']}: a disputed amount must be withheld")
    return list(fields)


def build(ledger_raw: bytes, critic_raw: bytes) -> dict[str, Any]:
    """The corrections file, from the frozen ledger and the critic's report."""
    by_id = {record["id"]: record for record in _records(ledger_raw)}
    flags = parse_flags(_pinned(critic_raw, CRITIC_SHA256, "critic pass 2").decode("utf-8"))
    ids = [flag["id"] for flag in flags]
    if len(set(ids)) != len(ids) or not set(ids) <= set(by_id):
        raise ValueError("flags must name distinct ledger records")
    if not set(REPLACEMENTS) <= set(ids):
        raise ValueError("a replacement has no flag behind it")
    if not set(UNRESOLVED) <= set(REPLACEMENTS):
        raise ValueError("only a changed record can be partially applied")
    for flag in flags:
        flag["changes"], flag["unresolved_fields"] = [], []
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
        flag["unresolved_fields"] = _open_fields(record, UNRESOLVED.get(flag["id"], ()), wanted)
        flag["status"] = PARTIAL if flag["unresolved_fields"] else APPLIED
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


def _apply(records: list[dict[str, Any]], corrections: dict[str, Any]) -> list[dict[str, Any]]:
    """Copies of the records with corrections made. Each says where it stands in ``correction``, also without a flag."""
    if corrections.get("schema") != SCHEMA:
        raise ValueError("unsupported corrections schema")
    out = copy.deepcopy(records)
    by_id = {record["id"]: record for record in out}
    # On every record, so a single exported line can't pass for a reviewed fact.
    overlay = {key: corrections[key] for key in ("schema", "built_at", "inputs")}
    overlay.update(person_reviewed=False, reviewers="AI models only", verified_fact=False)
    for record in out:
        record["correction"] = {**overlay, "status": NO_FLAG, "unresolved_fields": []}
    seen: set[str] = set()
    for flag in corrections["flags"]:
        rid, status, changes = flag["id"], flag["status"], flag["changes"]
        if rid not in by_id or rid in seen:
            raise ValueError(f"{rid}: unknown or repeated record")
        seen.add(rid)
        if status not in MEANING or bool(changes) != (status in (APPLIED, PARTIAL)):
            raise ValueError(f"{rid}: only applied flags may carry changes")
        record = by_id[rid]
        if bool(flag["unresolved_fields"]) != (status == PARTIAL):
            raise ValueError(f"{rid}: only a partially applied flag names unresolved fields")
        if changes and record["counted"]:
            raise ValueError(f"{rid}: a counted line cannot be changed here")
        for change in changes:
            holder = _holder(record, change["field"])
            if holder[change["field"]] != change["before"]:
                raise ValueError(f"{rid}: {change['field']} is not what the correction expects")
            holder[change["field"]] = copy.deepcopy(change["after"])
        record["correction"].update({key: value for key, value in flag.items() if key != "id"})
    return out


def _instant(text: str) -> datetime:
    when = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if when.tzinfo is None:
        raise ValueError("as_of needs a time zone")
    return when.astimezone(timezone.utc)


def load_corrected(*, as_of: str, root: Path = REPO) -> dict[str, Any]:
    """The frozen ledger with its corrections, revalidated, plus what is still open.

    ``as_of`` is CURRENT_REVIEW or the instant of the decision being served. The corrections did not
    exist before BUILT_AT, so an earlier instant is refused: read the frozen ledger for that.
    """
    if as_of != CURRENT_REVIEW and _instant(as_of) < _instant(BUILT_AT):
        raise ValueError(f"corrections did not exist at {as_of} (built {BUILT_AT}); read the frozen ledger")
    corrections = json.loads((root / CORRECTIONS_PATH).read_text(encoding="utf-8"))
    ledger_raw, critic_raw = (root / LEDGER_PATH).read_bytes(), (root / CRITIC_PATH).read_bytes()
    if corrections != build(ledger_raw, critic_raw):
        raise ValueError("corrections file differs from a fresh build")
    frozen = _records(ledger_raw)
    records = _apply(frozen, corrections)
    problems = validate_ledger(records, FREEZE_CUTOFF, LEDGER_BUILT_AT)
    if problems:
        raise ValueError(f"corrected ledger is not valid: {problems[:3]}")
    before, after = commitment_stack(frozen), commitment_stack(records)
    for key in ("stack_usd_bn", "counted_by_circularity_usd_bn", "counted_by_firmness_usd_bn", "counted_total_usd_bn"):
        if before[key] != after[key]:
            raise ValueError("a correction moved the counted total")
    return {
        "schema": corrections["schema"],
        "built_at": corrections["built_at"],
        "inputs": corrections["inputs"],
        "as_of": as_of,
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
    ap.add_argument("--as-of", help=f"'{CURRENT_REVIEW}' or an instant with time zone; needed except with --build")
    args = ap.parse_args(argv)
    if args.build:
        sys.stdout.write(render(build((REPO / LEDGER_PATH).read_bytes(), (REPO / CRITIC_PATH).read_bytes())))
        return 0
    if args.as_of is None:
        ap.error("--as-of is required")
    result = load_corrected(as_of=args.as_of)
    if args.records:
        for record in result["records"]:
            print(json.dumps(record, ensure_ascii=False, sort_keys=True))
        return 0
    print(json.dumps({key: value for key, value in result.items() if key != "records"}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
