"""The S&P 500 membership file is extended, never rewritten (scripts/build_sp500_membership.py)."""

from __future__ import annotations

import hashlib
import json
import sys
from datetime import date
from pathlib import Path

import pytest

from ingestion.altdata.finra_dix import Membership
from scripts import build_sp500_membership as B

CONFIG = Path(__file__).resolve().parents[1] / "config" / "sp500_membership.json"
AT = "2026-12-26T00:00:00+00:00"
DOC = {"version": "sp500-membership/1", "source": "old", "generated_at": "then", "base_date": "2020-01-02",
       "base_members": ["AAA", "BBB", "CCC"],
       "changes": [{"date": "2020-03-02", "add": ["DDD"], "remove": ["AAA"]}],
       "covers_to": "2020-03-02", "last_count": 3}
#: The source: a re-dated past (OLD for AAA before March), the same members on covers_to, then news.
ROWS = [("2020-01-02", {"OLD", "BBB", "CCC"}), ("2020-03-02", {"BBB", "CCC", "DDD"}),
        ("2020-06-01", {"BBB", "DDD", "EEE", "FFF"}), ("2020-07-01", {"BBB", "DDD", "EEE", "FFF"}),
        ("2020-08-03", {"BBB", "DDD", "EEE"})]


def test_new_changes_are_appended_and_the_past_is_kept():
    before = json.dumps(DOC)
    got = B.appended(DOC, ROWS[::-1], AT)
    assert got["changes"] == DOC["changes"] + [
        {"date": "2020-06-01", "add": ["EEE", "FFF"], "remove": ["CCC"]},
        {"date": "2020-08-03", "add": [], "remove": ["FFF"]}]
    assert (got["covers_to"], got["last_count"]) == ("2020-08-03", 3)
    assert got["appended"] == [{"after": "2020-03-02", "to": "2020-08-03", "source": B.URL, "at": AT}]
    kept = ("version", "source", "generated_at", "base_date", "base_members")
    assert {k: got[k] for k in kept} == {k: DOC[k] for k in kept} and json.dumps(DOC) == before
    assert Membership(got).on(date(2020, 1, 15)) == {"AAA", "BBB", "CCC"}      # not OLD
    assert Membership(got).on(date(2020, 9, 1)) == {"BBB", "DDD", "EEE"}


def test_nothing_new_leaves_the_file_as_it_is():
    once = B.appended(DOC, ROWS, AT)
    assert B.appended(once, ROWS, "later") is once
    assert B.appended(DOC, ROWS[:2], AT) is DOC


def test_a_second_append_adds_its_own_note():
    once = B.appended(DOC, ROWS[:3], AT)
    twice = B.appended(once, ROWS, "later")
    assert twice["changes"] == B.appended(DOC, ROWS, AT)["changes"]
    assert [(n["after"], n["to"], n["at"]) for n in twice["appended"]] == [
        ("2020-03-02", "2020-06-01", AT), ("2020-06-01", "2020-08-03", "later")]


def test_other_members_on_the_last_covered_day_are_refused():
    rows = [ROWS[0], ("2020-03-02", {"BBB", "CCC", "ZZZ"}), ROWS[2]]
    with pytest.raises(ValueError, match=r"stored only \['DDD'\], source only \['ZZZ'\]"):
        B.appended(DOC, rows, AT)


@pytest.mark.parametrize("rows", [ROWS[:1], [ROWS[2]]], ids=["ends before", "starts after"])
def test_a_source_that_does_not_reach_the_last_covered_day_is_refused(rows):
    with pytest.raises(ValueError, match="does not reach 2020-03-02"):
        B.appended(DOC, rows, AT)


def test_the_script_appends_by_default_and_rebuilds_only_when_asked(tmp_path, monkeypatch):
    src, out = tmp_path / "s.csv", tmp_path / "m.json"
    src.write_text("date,tickers\n" + "".join(f'{d},"{",".join(sorted(m))}"\n' for d, m in ROWS))

    def run(*args):
        out.write_text(json.dumps(DOC))
        monkeypatch.setattr(sys, "argv", ["build", "--csv", str(src), "--out", str(out), *args])
        B.main()
        return json.loads(out.read_text())

    got = run()
    assert got["base_members"] == ["AAA", "BBB", "CCC"] and got["source"] == "old" and len(got["changes"]) == 3
    got = run("--rebuild", "--since", "2020-01-02")
    assert got["base_members"] == ["BBB", "CCC", "OLD"] and got["source"] == B.URL and "appended" not in got


def test_the_shipped_history_up_to_2026_08_18_is_the_one_first_stored():
    doc = json.loads(CONFIG.read_text())
    past = [doc["base_date"], doc["base_members"], [c for c in doc["changes"] if c["date"] <= "2026-08-18"]]
    assert hashlib.sha256(json.dumps(past).encode()).hexdigest() == "edb03242f254b7af0a220b80727dbe06fdd00b18cbea098fb32560760f664c6f"


def test_the_shipped_file_is_consistent():
    doc = json.loads(CONFIG.read_text())
    dates = [c["date"] for c in doc["changes"]]
    assert dates == sorted(set(dates)) and dates[-1] == doc["covers_to"] >= "2026-12-21"
    cur = set(doc["base_members"])
    for c in doc["changes"]:
        assert set(c["remove"]) <= cur and not set(c["add"]) & cur, c["date"]
        cur = (cur - set(c["remove"])) | set(c["add"])
    assert len(cur) == doc["last_count"] and cur == B.members_after(doc)
    assert {"BE", "ILMN", "P", "VYLR", "SKYD", "TWLO", "OKTA", "SN", "RKT", "LNG", "ROIV"} <= cur
    assert not {"BLDR", "TAP", "TTD", "CTVA", "PSKY", "WBD", "KVUE", "AES", "TECH", "ARE", "MOS"} & cur
