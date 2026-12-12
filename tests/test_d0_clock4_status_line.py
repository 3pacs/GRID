"""Owner ruling of 2026-12-11 on #1129: clock 4 for inputs retrieved after the fact is a status line, not a gap.

The ruling ("make clock 4 a status line") picks option B of the G13 design, section 8.1. These tests hold it on
the committed manifest: each after-the-fact input reports clock 4 as a status line, the status line is absent
from the gap list, the gap count and every hypothesis's blocking gaps are unchanged by it, and a status line
qualifies nothing.
"""

from __future__ import annotations

import copy
import json

import pytest

from analysis import d0_admission as A
from analysis import d0_manifest as M

#: The gap list as it stood when the owner ruled. The ruling adds no gap and removes none.
GAP_IDS_AT_RULING = [f"G{i}" for i in range(1, 16)]


def _manifest() -> dict:
    return json.loads((M.REPO / M.MANIFEST_PATH).read_text(encoding="utf-8"))


def _vis(manifest: dict, iid: str) -> dict:
    return next(i for i in manifest["inputs"] if i["id"] == iid)["clocks"]["durable_visibility"]


def test_clock4_is_a_status_line_on_each_after_the_fact_input():
    m = _manifest()
    lines = M.clock4_status_lines(m)
    assert set(lines) == set(M.CLOCK4_AFTER_THE_FACT_INPUTS)
    for iid, line in lines.items():
        assert line.startswith("clock 4: no receipt shows"), iid
        assert "unmeasured" not in line.lower() and "not measured" not in line.lower(), iid
        assert "not a gap" in line, iid
        assert _vis(m, iid)["state"] == "applicable", iid  # the status line leaves the clock unqualified
    assert M.clock4_status_line_errors(m) == []
    assert M.validate(m) == []


def test_clock4_is_absent_from_the_gap_list():
    m = _manifest()
    for gap in m["gaps"]:
        text = gap["text"].lower()
        assert "after the fact" not in text and "retrieved after" not in text, gap["id"]
        assert "status line" not in text, gap["id"]
    for hyp in m["hypotheses"]:
        assert not set(hyp.get("blocking_gaps") or []) - set(GAP_IDS_AT_RULING), hyp["id"]


def test_the_gap_count_is_unchanged_by_the_status_line():
    m = _manifest()
    assert [g["id"] for g in m["gaps"]] == GAP_IDS_AT_RULING
    stripped = copy.deepcopy(m)
    for iid in M.CLOCK4_AFTER_THE_FACT_INPUTS:
        del _vis(stripped, iid)["status_line"]
    assert [g["id"] for g in stripped["gaps"]] == [g["id"] for g in m["gaps"]]
    for hid in ("D1-F1", "D1-F2"):
        assert A.FROZEN_SPEC["hypotheses"][hid]["blocking_gaps"] == ["G15", "G2", "G3"]


def test_g13_status_does_not_count_clock4_as_open():
    g13 = next(g for g in _manifest()["gaps"] if g["id"] == "G13")
    status = g13["status"]
    assert "make clock 4 a status line" in status
    assert "not a gap and not one of G13's open items" in status
    assert "owner question" not in status
    assert status.endswith("not closed")
    assert "closure" not in g13  # G13 stays open


def test_a_status_line_qualifies_nothing():
    m = _manifest()
    for iid in M.CLOCK4_AFTER_THE_FACT_INPUTS:
        inp = next(i for i in m["inputs"] if i["id"] == iid)
        errs = A.input_errors(inp, M.REPO)
        assert any("durable visibility applies but is not qualified" in e for e in errs), iid


@pytest.mark.parametrize("mutate, expected", [
    (lambda m: _vis(m, "tiingo.eod_incl_delisted").pop("status_line"), "needs a status line"),
    (lambda m: _vis(m, "sec.edgar.8k_acceptance").update(status_line="clock 4 unproven"), "must begin"),
    (lambda m: _vis(m, "sec.edgar.8k_acceptance").update(status_line=None), "must begin"),
    (lambda m: _vis(m, "universe.liquid_us_equity_pit").update(
        status_line="clock 4: no receipt shows it; visibility unmeasured"), "never 'unmeasured'"),
    (lambda m: _vis(m, "universe.liquid_us_equity_pit").update(state="qualified"), "only accompanies"),
    (lambda m: m["gaps"].append({"id": "G16", "text": "clock 4 for inputs retrieved after the fact",
                                 "status": "open"}), "is a status line, not a gap"),
])
def test_the_ruling_is_enforced_by_the_validator(mutate, expected):
    m = _manifest()
    mutate(m)
    errs = M.clock4_status_line_errors(m)
    assert any(expected in e for e in errs), errs
    assert any(expected in e for e in M.validate(m))
