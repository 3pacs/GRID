"""The second G3 refusal run's receipt (docs/research/d0-receipts/g3_refusals_run2.result.json, #1129, ruling C).

It ran the measurer merged in #1676 on the first run's pinned inputs. Ruling C can only add (a) exclusions, so each
cell's counts must move only that way from the first run, and every cell stays HOLD."""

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
    module = hashlib.sha256((ROOT / "analysis/d1_universe_refusals.py").read_bytes()).hexdigest()
    assert RUN2["code"]["module_sha256"] == module  # the measurer has not changed since the second run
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


def test_the_receipt_names_no_price_input() -> None:
    text = json.dumps(RUN2).lower()
    assert "never the dollar volume" in text and "no price file, price, volume, return or outcome" in text
    assert "dollar_volume" not in text and "close" not in json.dumps(RUN2["inputs"]).lower()
