"""The sealed G3 refusal run's receipt (docs/research/d0-receipts/g3_refusals.result.json, #1129): it ran the
merged, pinned measurer on the pinned inputs, its counts add up, and every cell's §5.4 rule 1 rate is the one
reported, so the HOLD it records follows from its own numbers."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from analysis import d1_listing_venue as V
from analysis import d1_universe_refusals as R

ROOT = Path(__file__).resolve().parents[1]
RECEIPT = json.loads((ROOT / "docs/research/d0-receipts/g3_refusals.result.json").read_text())
VENUE = json.loads((ROOT / "docs/research/d0-receipts/g15_venue.result.json").read_text())
FIRST_RUN_MODULE_SHA256 = "2054ea67124aae752b2070d6614326ace51ae8dd562229c70d5e9df2dd8376d1"
#: The venue evidence both sealed runs read (#1672's). The units fix (the second review of #1674) re-pinned the
#: measurer to the evidence read after it; the sealed receipts stay on record unchanged.
SEALED_VENUE_EVIDENCE_SHA256 = "33f0ee858fee94c808e9cb9a82f3fd371fa46251fe839755b7e6922f69706066"
UNITS_FIX = json.loads((ROOT / "docs/research/d0-receipts/g15_venue_units_fix.result.json").read_text())


def test_the_run_used_the_pinned_inputs_and_the_reviewed_measurer() -> None:
    assert RECEIPT["schema"] == "d1-universe-refusals/1" != R.SCHEMA
    assert RECEIPT["inputs"] == {
        "identifiers_sha256": R.IDENTIFIERS_SHA256,
        "meta_sha256": R.META_SHA256,
        "universe_sha256": R.G3_UNIVERSE_SHA256,
        "venue_evidence_sha256": SEALED_VENUE_EVIDENCE_SHA256,
    }
    # the units fix read the same filings again: its receipt compares the sealed evidence with the pinned one
    assert UNITS_FIX["inputs"]["old_evidence_sha256"] == SEALED_VENUE_EVIDENCE_SHA256
    assert UNITS_FIX["inputs"]["new_evidence_sha256"] == VENUE["venue_evidence"]["sha256"] == R.VENUE_EVIDENCE_SHA256
    assert RECEIPT["rule"]["venue_rule"] == V.RULE_VERSION
    # The first run's measurer, as reviewed in #1671. The module has changed since: ruling C (contested ticker
    # rows, operator 2026-12-12) arrived after this run's counts were read, so a second run measures it. This
    # receipt stays on record unchanged.
    assert RECEIPT["code"]["module_sha256"] == FIRST_RUN_MODULE_SHA256
    module = hashlib.sha256((ROOT / "analysis/d1_universe_refusals.py").read_bytes()).hexdigest()
    assert module != FIRST_RUN_MODULE_SHA256
    assert RECEIPT["code"]["revision"] == "2b2b4d503dcbc5fffdcba68336dd49a74e2ba4a9"


def test_every_cell_adds_up_and_is_hold_under_rule_1() -> None:
    total = 0
    for name, c in RECEIPT["cells"].items():
        assert c["READ"] + c["EXCLUDED"] == c["eligible"], name
        assert c["eligible"] + c["OUTSIDE_BELOW_FLOOR"] + c["OUTSIDE_NOT_LISTED"] == c["events"], name
        assert sum(c["excluded_by_reason"].values()) == c["EXCLUDED"], name
        assert sum(c["identity_look_ahead_by_g3_status"].values()) == c["excluded_by_reason"]["IDENTITY_LOOK_AHEAD"]
        assert c["rule1_exclusion_rate"] == round(c["EXCLUDED"] / c["eligible"], 6), name
        assert c["rule1_over_10_percent"] is True, name
        # ruling B on its own: identity look-ahead alone is over 10 % of the eligible events in every cell
        assert c["excluded_by_reason"]["IDENTITY_LOOK_AHEAD"] / c["eligible"] > 0.10, name
        total += c["events"]
    assert total == RECEIPT["events"] == VENUE["events"]["d1_events"]


def test_kind_b_is_exactly_the_venue_receipts_proven_events_and_only_in_the_holdout() -> None:
    # proven on the sealed evidence: the venue receipt's count now, less what the units fix proved, plus what it unproved
    proven = sum(r["n"] for r in VENUE["events"]["proven_not_listed_at_acceptance"])
    for c in UNITS_FIX["proof_not_listed_changes"]:
        assert c["window"] == "holdout"
        proven += -c["n"] if c["proven_after"] else c["n"]
    outside = {k: c["OUTSIDE_NOT_LISTED"] for k, c in RECEIPT["cells"].items()}
    assert sum(outside.values()) == proven == RECEIPT["by_class"]["OUTSIDE_NOT_LISTED"]
    assert outside["D1-F1/development"] == outside["D1-F2/development"] == 0


def test_the_receipt_names_no_price_input() -> None:
    text = json.dumps(RECEIPT).lower()
    assert "never the dollar volume" in text and "no price file, price, volume, return or outcome" in text
    assert "dollar_volume" not in text and "close" not in json.dumps(RECEIPT["inputs"]).lower()
