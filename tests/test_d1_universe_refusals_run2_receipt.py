"""The second G3 refusal run's receipt (docs/research/d0-receipts/g3_refusals_run2.result.json, #1129, ruling C).

It ran the measurer merged in #1676 on the first run's pinned inputs. Ruling C can only add (a) exclusions, so each
cell's counts must move only that way from the first run, and every cell stays HOLD. The receipt pins the measurer
file byte for byte: any later edit to it, a comment included, fails here until a reviewed note says why. The
units fix re-pinned the venue evidence; that one line is the only difference allowed."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from analysis import d1_universe_refusals as R

ROOT = Path(__file__).resolve().parents[1]
RUN1 = json.loads((ROOT / "docs/research/d0-receipts/g3_refusals.result.json").read_text())
RUN2 = json.loads((ROOT / "docs/research/d0-receipts/g3_refusals_run2.result.json").read_text())


def test_the_second_run_used_the_merged_measurer_and_the_first_runs_inputs() -> None:
    assert RUN2["schema"] == R.SCHEMA == "d1-universe-refusals/2"
    # The measurer has changed since the second run by one line only: the units fix (the second review of #1674)
    # re-pinned VENUE_EVIDENCE_SHA256 from the evidence this run read to the evidence read after the fix.
    current = (ROOT / "analysis/d1_universe_refusals.py").read_bytes()
    pin = R.VENUE_EVIDENCE_SHA256.encode()
    assert current.count(pin) == 1
    run2 = current.replace(pin, RUN1["inputs"]["venue_evidence_sha256"].encode())
    assert RUN2["code"]["module_sha256"] == hashlib.sha256(run2).hexdigest() != hashlib.sha256(current).hexdigest()
    assert RUN2["code"]["revision"] == "0cb67728bbc0a024a1d0814497ffe535cf477697"
    assert RUN2["inputs"] == RUN1["inputs"]
    assert "CONTESTED_TICKER_ROW" in RUN2["rule"]["look_ahead_checks"]
    assert "Yes, exclude them" in RUN2["ruling"]


def test_ruling_c_only_adds_kind_a_so_no_rate_falls_and_every_cell_stays_hold() -> None:
    assert RUN2["events"] == RUN1["events"]
    assert RUN2["cells"].keys() == RUN1["cells"].keys()
    for name, b in RUN2["cells"].items():
        a = RUN1["cells"][name]
        assert b["events"] == a["events"] and b["OUTSIDE_NOT_LISTED"] == a["OUTSIDE_NOT_LISTED"], name
        assert b["READ"] <= a["READ"] and b["OUTSIDE_BELOW_FLOOR"] <= a["OUTSIDE_BELOW_FLOOR"], name
        moved = (a["READ"] - b["READ"]) + (a["OUTSIDE_BELOW_FLOOR"] - b["OUTSIDE_BELOW_FLOOR"])
        assert b["EXCLUDED"] - a["EXCLUDED"] == moved, name
        assert b["READ"] + b["EXCLUDED"] == b["eligible"], name
        assert sum(b["excluded_by_reason"].values()) == b["EXCLUDED"], name
        assert b["rule1_exclusion_rate"] == round(b["EXCLUDED"] / b["eligible"], 6) >= a["rule1_exclusion_rate"], name
        assert b["rule1_over_10_percent"] is True, name
        assert b["identity_checks_failed"]["CONTESTED_TICKER_ROW"] > 0, name
        assert b["excluded_by_reason"]["IDENTITY_LOOK_AHEAD"] >= a["excluded_by_reason"]["IDENTITY_LOOK_AHEAD"], name
        for reason, n in b["excluded_by_reason"].items():  # only identity look-ahead can grow
            if reason != "IDENTITY_LOOK_AHEAD":
                assert n <= a["excluded_by_reason"].get(reason, 0), (name, reason)
        for check in ("LATER_TICKER", "OWNER_NOT_AT_A", "REUSED_TICKER", "OTHER_FILE_UNEXPLAINED_AT_A"):
            assert b["identity_checks_failed"][check] == a["identity_checks_failed"][check], (name, check)


def test_the_development_moves_the_receipt_doc_states() -> None:
    # d0-g3-refusals-run2-receipt.md: 4,479 from below the floor, 1,559 from read, 342 from another (a) reason.
    dev = [k for k in RUN2["cells"] if k.endswith("/development")]
    d = {f: sum(RUN1["cells"][k][f] - RUN2["cells"][k][f] for k in dev) for f in ("OUTSIDE_BELOW_FLOOR", "READ")}
    grew = sum(RUN2["cells"][k]["excluded_by_reason"]["IDENTITY_LOOK_AHEAD"]
               - RUN1["cells"][k]["excluded_by_reason"]["IDENTITY_LOOK_AHEAD"] for k in dev)
    assert (d["OUTSIDE_BELOW_FLOOR"], d["READ"], grew - d["OUTSIDE_BELOW_FLOOR"] - d["READ"]) == (4479, 1559, 342)


def test_the_receipt_names_no_price_input() -> None:
    text = json.dumps(RUN2).lower()
    assert "never the dollar volume" in text and "no price file, price, volume, return or outcome" in text
    assert "dollar_volume" not in text and "close" not in json.dumps(RUN2["inputs"]).lower()
