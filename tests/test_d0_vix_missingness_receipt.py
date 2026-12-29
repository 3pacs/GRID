"""The VIX9D/VIX3M missing-day receipt: its counting on synthetic rows, and its pins to the manifest."""

from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
STEM = ROOT / "docs/research/d0-receipts/vix9d_vix3m_missingness"
spec = importlib.util.spec_from_file_location("vix_missingness", STEM.with_suffix(".py"))
V = importlib.util.module_from_spec(spec)
spec.loader.exec_module(V)

SESSIONS = {"2026-12-21", "2026-12-22", "2026-12-23"}


def row(day, sid="CBOE:VIX9D", source="5", status="SUCCESS", n="1", values="1", after="0", pull="2026-12-24"):
    return {"series_id": sid, "source_id": source, "source_name": "CBOE", "pull_status": status, "obs_date": day,
            "n_rows": n, "n_values": values, "n_dated_after_pull": after, "first_pull_utc_date": pull}


def run(rows):
    other = [row(d, sid="CBOE:VIX3M") for d in sorted(SESSIONS)]
    return V.summarise(rows + other, lambda a, b: {d for d in SESSIONS if a <= d <= b})["CBOE:VIX9D"]


def test_equal_counts_do_not_hide_a_missing_session_and_a_non_session_date():
    s = run([row("2026-12-20"), row("2026-12-21"), row("2026-12-23")])
    assert s["observed_dates"] == s["expected_sessions"] == 3
    assert s["missing_sessions"] == ["2026-12-22"] and s["non_session_dates"] == ["2026-12-20"]


def test_a_failed_pull_or_another_source_is_counted_but_never_fills_a_gap():
    s = run([row("2026-12-21"), row("2026-12-22", status="FAILED"), row("2026-12-22", source="9"), row("2026-12-23")])
    assert s["missing_sessions"] == ["2026-12-22"]
    assert s["all_rows_by_status"] == {"FAILED": 1, "SUCCESS": 3}
    assert s["all_rows_by_source"] == {"5 (CBOE)": 3, "9 (CBOE)": 1}


def test_duplicates_revisions_and_rows_dated_after_their_pull_are_counted():
    s = run([row("2026-12-21", n="2", values="2"), row("2026-12-22", n="2"), row("2026-12-23", after="1")])
    assert (s["dates_with_more_than_one_row"], s["dates_with_differing_values"],
            s["rows_dated_after_their_pull"]) == (2, 1, 1)


def test_a_series_with_no_accepted_row_is_an_error_not_a_clean_result():
    with pytest.raises(ValueError, match="no accepted rows"):
        run([row("2026-12-21", status="FAILED")])


def test_the_manifest_states_what_the_receipt_measured():
    sha = {ext: hashlib.sha256(Path(f"{STEM}{ext}").read_bytes()).hexdigest() for ext in (".sql", ".py", ".result.json")}
    res = json.loads(Path(f"{STEM}.result.json").read_text())
    assert (res["query_sha256"], res["code_sha256"]) == (sha[".sql"], sha[".py"])
    inputs = {i["id"]: i for i in json.loads(
        (ROOT / "docs/research/d0-coverage-manifest-v0.json").read_text())["inputs"]}
    for sid, s in res["series"].items():
        inp = inputs[f"grid.raw_series.{sid}"]
        assert inp["receipts"]["query_sha256"] == sha[".sql"]
        assert inp["receipts"]["receipt_sha256"] == sha[".result.json"]
        assert (inp["coverage"]["start"], inp["coverage"]["end"], inp["coverage"]["rows"]) == (
            s["first_date"], s["last_date"], s["observed_dates"])
        assert f"{len(s['missing_sessions'])} of {s['expected_sessions']} sessions missing" in inp["missingness"]
