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


CORE = {f"X{i:03d}" for i in range(500)}


@pytest.mark.parametrize(("rows", "why"), [
    ([], "no rows"),
    ([("2020-01-02", CORE), ("2020-02-03", set())], "2020-02-03: 0 members"),
    ([("2020-01-02", CORE), ("2020-02-03", set(sorted(CORE)[:489]))], "489 members"),
    ([("2020-01-02", CORE | {f"Y{i}" for i in range(21)})], "521 members"),
    ([("2020-01-02", CORE), ("2020-01-02", CORE | {"NEW"})], "two different member lists"),
    ([("2020-03-03", CORE)], "not a past date"),
    ([("20200102", CORE)], "not a past date"),
    ([("zzz", CORE)], "Invalid isoformat"),
])
def test_a_broken_source_is_refused_whole(rows, why):
    with pytest.raises(ValueError, match=why):
        B.checked(rows, today="2020-03-02")


def test_a_sound_source_is_sorted_and_repeats_are_one():
    edge = [("2020-03-02", set(sorted(CORE)[:490])), ("2020-01-02", CORE | {f"Y{i}" for i in range(20)})]
    assert B.checked([*edge, edge[0]], today="2020-03-02") == edge[::-1]


def test_the_script_appends_by_default_and_rebuilds_only_when_asked(tmp_path, monkeypatch):
    src, out = tmp_path / "s.csv", tmp_path / "m.json"
    stored = {**DOC, "base_members": sorted(CORE | set(DOC["base_members"])), "last_count": 503}

    def run(rows, *args):
        src.write_text("date,tickers\n" + "".join(f'{d},"{",".join(sorted(m | CORE))}"\n' for d, m in rows))
        out.write_text(json.dumps(stored))
        monkeypatch.setattr(sys, "argv", ["build", "--csv", str(src), "--out", str(out), *args])
        B.main()
        return json.loads(out.read_text())

    got = run(ROWS)
    assert got["base_members"] == stored["base_members"] and got["source"] == "old" and len(got["changes"]) == 3
    assert got["appended"][0]["source"] == "local file s.csv"
    got = run(ROWS, "--rebuild", "--since", "2020-01-02")
    assert "OLD" in got["base_members"] and got["source"] == "local file s.csv" and "appended" not in got
    with pytest.raises(ValueError, match="not a past date"):
        run([*ROWS, ("2999-01-04", ROWS[-1][1])])
    assert json.loads(out.read_text()) == stored                               # refused: the file is as it was


def test_a_check_moves_checked_through_forward_only():
    full = B.appended(DOC, ROWS, AT)
    got = B.confirmed(full, ROWS[::-1], "2020-09-10", "t1")
    assert (got["checked_through"], got["checked"]) == ("2020-09-10", {"at": "t1", "source": B.URL})
    assert {k: v for k, v in got.items() if k not in ("checked_through", "checked")} == full
    assert B.confirmed(got, ROWS, "2020-09-10", "t2") is got                   # the same day again
    with pytest.raises(ValueError, match="stored checked_through"):            # a check day before the stored one:
        B.confirmed(got, ROWS, "2020-09-01", "t2")                             # refused, never moved back
    later = B.confirmed(got, ROWS, "2020-09-11", "t3", "elsewhere")
    assert (later["checked_through"], later["checked"]) == ("2020-09-11", {"at": "t3", "source": "elsewhere"})
    assert B.confirmed(full, ROWS, "2020-08-03", "t")["checked_through"] == "2020-08-03"   # the change day itself
    same = [*ROWS, ("2020-09-05", ROWS[-1][1])]                                 # a later row that changes nothing
    assert B.appended(full, same, AT) is full
    assert B.confirmed(full, same, "2020-09-10", "t")["checked_through"] == "2020-09-10"


@pytest.mark.parametrize("held", ["2999-01-01", "2020-09-11", "20200901", 20200901, ""], ids=repr)
def test_a_stored_check_day_that_is_not_a_past_day_is_refused(held):
    full = {**B.appended(DOC, ROWS, AT), "checked_through": held}
    with pytest.raises(ValueError, match="stored checked_through"):
        B.confirmed(full, ROWS, "2020-09-10", "t")


@pytest.mark.parametrize("rows,today", [
    (ROWS, "2020-03-10"),                                                      # the source has news not yet appended
    ([*ROWS[:2], ("2020-03-05", {"BBB", "CCC", "ZZZ"})], "2020-03-10"),        # news, and nothing stored on its day
    (ROWS[:1], "2020-03-10"),                                                  # the source stops before covers_to
    ([ROWS[0], ("2020-03-02", {"BBB", "CCC", "ZZZ"})], "2020-03-10"),          # other members on covers_to
    ([], "2020-03-10"),
    (ROWS[:2], "2020-03-01"),                                                  # a check day before covers_to
    (ROWS[:2], "20200310"),
], ids=["news", "later-news", "short", "other-members", "empty", "early-day", "not-iso"])
def test_a_check_that_proves_nothing_is_refused(rows, today):
    with pytest.raises(ValueError):
        B.confirmed(DOC, rows, today, "t")
    assert "checked_through" not in DOC


def test_only_a_download_moves_checked_through(tmp_path, monkeypatch):
    out = tmp_path / "m.json"
    out.write_text(json.dumps({**DOC, "base_members": sorted(CORE | set(DOC["base_members"])), "last_count": 503}))
    text = "date,tickers\n" + "".join(f'{d},"{",".join(sorted(m | CORE))}"\n' for d, m in ROWS)
    src = tmp_path / "s.csv"
    src.write_text(text)
    monkeypatch.setattr(sys, "argv", ["build", "--csv", str(src), "--out", str(out)])
    B.main()
    assert "checked_through" not in json.loads(out.read_text())                # a local file has no download day

    class _Resp:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def read(self, n=-1): return text.encode()

    monkeypatch.setattr(B.urllib.request, "urlopen", lambda *a, **k: _Resp())
    monkeypatch.setattr(sys, "argv", ["build", "--out", str(out)])
    B.main()
    got = json.loads(out.read_text())
    today = B.datetime.now(B.ZoneInfo("America/New_York")).date().isoformat()
    assert got["checked_through"] == today and got["checked"]["source"] == B.URL
    assert got["covers_to"] == "2020-08-03" and Membership(got).checked_through == today


def test_a_local_append_past_the_check_leaves_a_file_breadth_reads(tmp_path, monkeypatch):
    from features.true_breadth import UnknownMembership, sp500_members_on

    out, src = tmp_path / "m.json", tmp_path / "s.csv"
    out.write_text(json.dumps({**DOC, "base_members": sorted(CORE | set(DOC["base_members"])), "last_count": 503,
                               "checked_through": "2020-04-01", "checked": {"at": "t", "source": "s"}}))
    src.write_text("date,tickers\n" + "".join(f'{d},"{",".join(sorted(m | CORE))}"\n' for d, m in ROWS))
    monkeypatch.setattr(sys, "argv", ["build", "--csv", str(src), "--out", str(out)])
    B.main()
    got = json.loads(out.read_text())
    assert (got["covers_to"], got["checked_through"]) == ("2020-08-03", "2020-04-01")
    members_on = sp500_members_on(out)
    assert "EEE" in members_on(date(2020, 8, 3)) and "FFF" not in members_on(date(2020, 8, 3))
    late = members_on(date(2020, 8, 4))
    assert isinstance(late, UnknownMembership) and late.reason == "after membership covers_to 2020-08-03"


def test_the_shipped_check_day_is_not_before_the_last_change():
    doc = json.loads(CONFIG.read_text())
    assert doc["covers_to"] <= doc["checked_through"] <= doc["checked"]["at"][:10]
    assert Membership(doc).checked_through == doc["checked_through"]


def test_the_shipped_history_up_to_2026_08_18_is_the_one_first_stored():
    """The history first stored, with one reviewed correction (2027-01-02): ``KORS`` left the start set and its
    2018-09-19 removal went with it, because the company was also listed as ``CPRI`` (first stored:
    ``edb03242…``). A change to this hash is a change to history and needs its own review."""
    doc = json.loads(CONFIG.read_text())
    past = [doc["base_date"], doc["base_members"], [c for c in doc["changes"] if c["date"] <= "2026-08-18"]]
    assert hashlib.sha256(json.dumps(past).encode()).hexdigest() == "0e4dff4fb18ebbde76c4f5adfe0cb1413e7a0d8318d9ebe77d4225009ed16458"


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
