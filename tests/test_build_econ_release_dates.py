"""scripts/build_econ_release_dates.py: the agency-schedule extension and the checked-in calendar (#1310).

No network: the parsers and the merge rule are pure and read synthetic text here.
"""

from __future__ import annotations

import importlib.util
import json
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("build_econ_release_dates", ROOT / "scripts" / "build_econ_release_dates.py")
b = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(b)

CENSUS = """
<html><head><style>.x{}</style><script>var d = "January 1, 2030";</script></head><body>
<a>Advance Monthly Retail Trade Report</a>
<h2>Release Dates for 2026/2027</h2>
<table><caption>Advance Monthly Retail Trade Report</caption>
<tr><th>Data Month</th><th>Release Date at 8:30 am</th></tr>
<tr><td>October 2026</td><td>November 17, 2026</td></tr>
<script>var note = "March 3, 2031";</script><style>.d:after{content:"April 4, 2031"}</style>
<tr><td>November 2026</td><td>December 16, 2026</td></tr>
<tr><td>December 2026</td><td>January 15,
   2027</td></tr>
<tr><td>December 2027</td><td>To be announced at a later date</td></tr>
</table><p>Historical Release Dates in Excel</p>
<table><caption>Monthly Retail Trade Report</caption>
<tr><th>Data Month</th><th>Release Date</th></tr>
<tr><td>October 2026</td><td>December 24, 2026</td></tr>
</table><p>Historical Release Dates in Excel</p></body></html>
"""


def test_census_reads_only_the_advance_table() -> None:
    assert b.census_advance_retail_dates(CENSUS) == ["2026-11-17", "2026-12-16", "2027-01-15"]


def test_census_fails_without_the_table_or_without_dates() -> None:
    with pytest.raises(ValueError, match="no 'Advance Monthly"):
        b.census_advance_retail_dates("<html>Monthly Retail Trade Report Data Month x Historical Release Dates</html>")
    empty = "Advance Monthly Retail Trade Report Data Month December 2027 To be announced Historical Release Dates"
    with pytest.raises(ValueError, match="holds no release date"):
        b.census_advance_retail_dates(empty)


def test_bea_dates_are_eastern_days() -> None:
    doc = {"Gross Domestic Product": {"release_dates": [
        "2027-01-28T13:30:00+00:00",    # 08:30 Eastern, same day
        "2027-03-02T03:00:00+00:00",    # 22:00 Eastern the day before
        "2027-01-28T13:30:00+00:00"]},  # a repeat
        "file_last_updated": "2026-12-10T11:53:17"}
    assert b.bea_dates(doc, "Gross Domestic Product") == ["2027-01-28", "2027-03-01"]
    with pytest.raises(ValueError, match="no release named"):
        b.bea_dates(doc, "Personal Income and Outlays")
    with pytest.raises(ValueError, match="no release named"):
        b.bea_dates(doc, "file_last_updated")
    for bare in ("2027-01-28T08:30:00", "2027-01-28"):   # no offset: the Eastern day cannot be known
        with pytest.raises(ValueError, match="no offset"):
            b.bea_dates({"Gross Domestic Product": {"release_dates": [bare]}}, "Gross Domestic Product")
    mixed = ["2027-01-28T13:30:00+00:00", "2027-02-26T08:30:00"]   # one bare time among offset ones
    with pytest.raises(ValueError, match="no offset"):
        b.bea_dates({"Gross Domestic Product": {"release_dates": mixed}}, "Gross Domestic Product")


FRED = ["2026-10-15", "2026-11-17", "2026-12-10", "2026-12-16"]   # 12-10 stands for a FRED-only revision date


def test_extend_adds_only_dates_after_freds_last() -> None:
    dates, info = b.extend_with_agency(FRED, ["2026-11-17", "2026-12-16", "2027-01-15", "2027-02-17"])
    assert dates == FRED + ["2027-01-15", "2027-02-17"]
    assert info == {"checked_in_fred_range": 2, "added": 2, "added_from": "2027-01-15", "added_to": "2027-02-17",
                    "fred_last": "2026-12-16"}


def test_extend_with_nothing_new_changes_nothing() -> None:
    dates, info = b.extend_with_agency(FRED, ["2026-12-16"])
    assert dates == FRED
    assert (info["added"], info["added_from"], info["added_to"]) == (0, None, None)


@pytest.mark.parametrize(("agency", "why"), [
    (["2026-11-18", "2027-01-15"], "not in FRED"),           # a date in FRED's range that FRED does not hold
    (["2026-12-15", "2026-12-16", "2027-01-15"], "not in FRED"),
    (["2027-01-15"], "nothing to check against"),            # no date to compare: the lists may be different releases
    ([], "empty list"),
])
def test_extend_refuses_an_unchecked_schedule(agency: list[str], why: str) -> None:
    with pytest.raises(ValueError, match=why):
        b.extend_with_agency(FRED, agency)


def test_extend_refuses_an_empty_fred_list() -> None:
    with pytest.raises(ValueError, match="empty list"):
        b.extend_with_agency([], ["2027-01-15"])


def test_agency_events_are_fred_releases() -> None:
    assert set(b.AGENCY) <= set(b.RELEASES)
    assert {a for a, _ in b.AGENCY.values()} == {"bea", "census", b.HAND}


# ── main(): the whole build, with every network read replaced ─────────────

NAMES = {10: "Consumer Price Index", 46: "Producer Price Index", 50: "Employment Situation",
         53: "Gross Domestic Product", 54: "Personal Income and Outlays", 9: "Advance Retail Sales: Retail Trade"}


def _offline(monkeypatch, names: dict[int, str] = NAMES) -> list[str]:
    """Replace FRED, the agency pages and the Fed pages; returns the list of agency events read."""
    read: list[str] = []
    monkeypatch.setenv("FRED_API_KEY", "test-key")
    monkeypatch.setattr(b, "_get", lambda path, params, key: {"releases": [
        {"name": names[int(params["release_id"])], "link": "https://example.test/r"}]})
    monkeypatch.setattr(b, "release_dates", lambda rid, start, key: list(FRED))

    def agency(event: str):
        read.append(event)
        return ["2026-12-16", "2027-01-15"], {"agency": "X", "url": "https://example.test/a", "name": event}
    monkeypatch.setattr(b, "agency_dates", agency)
    monkeypatch.setattr(b, "fomc_statement_days", lambda start: ["2026-12-09", "2027-01-27"])
    return read


def test_main_writes_the_file_with_agency_records(monkeypatch, tmp_path) -> None:
    read = _offline(monkeypatch)
    out = tmp_path / "cal.json"
    monkeypatch.setattr("sys.argv", ["build", "--out", str(out), "--start", "2026-01-01"])
    b.main()
    doc = json.loads(out.read_text())
    assert sorted(read) == sorted(b.AGENCY)
    assert doc["version"] == "econ-release-dates/1" and doc["start"] == "2026-01-01"
    assert set(doc["events"]) == set(b.RELEASES) | {"fomc"}
    for name in b.AGENCY:
        assert doc["events"][name] == FRED + ["2027-01-15"], name
        assert doc["sources"][name]["agency_schedule"]["added"] == 1, name
    for name in set(b.RELEASES) - set(b.AGENCY):
        assert doc["events"][name] == FRED and "agency_schedule" not in doc["sources"][name], name
    assert doc["events"]["fomc"] == ["2026-12-09", "2027-01-27"]
    assert not out.with_suffix(".tmp").exists()


def test_main_check_and_no_agency(monkeypatch, tmp_path) -> None:
    read = _offline(monkeypatch)
    out = tmp_path / "cal.json"
    monkeypatch.setattr("sys.argv", ["build", "--out", str(out), "--check"])
    b.main()
    assert not out.exists()                                      # --check writes nothing
    read.clear()
    monkeypatch.setattr("sys.argv", ["build", "--out", str(out), "--no-agency"])
    b.main()
    doc = json.loads(out.read_text())
    assert read == [] and doc["events"]["gdp"] == FRED
    assert all("agency_schedule" not in s for s in doc["sources"].values())


def test_main_refuses_a_wrong_release_name_or_an_unchecked_agency_list(monkeypatch, tmp_path) -> None:
    out = tmp_path / "cal.json"
    _offline(monkeypatch, {**NAMES, 46: "Something Else"})
    monkeypatch.setattr("sys.argv", ["build", "--out", str(out)])
    with pytest.raises(SystemExit, match="release 46 is 'Something Else'"):
        b.main()
    _offline(monkeypatch)
    monkeypatch.setattr(b, "agency_dates", lambda event: (["2026-11-18", "2027-01-15"], {}))   # 11-18 not in FRED
    with pytest.raises(SystemExit, match="cpi: agency schedule not used"):
        b.main()
    assert not out.exists()


def test_main_writes_through_a_temporary_file(monkeypatch, tmp_path) -> None:
    """A failed final rename leaves the previous calendar whole: the file is never written in place (#1811 note)."""
    _offline(monkeypatch)
    out = tmp_path / "cal.json"
    out.write_text('{"previous": true}\n')
    monkeypatch.setattr("sys.argv", ["build", "--out", str(out)])

    def refuse(src, dst):
        raise OSError("rename refused")
    monkeypatch.setattr(b.os, "replace", refuse)
    with pytest.raises(OSError, match="rename refused"):
        b.main()
    assert out.read_text() == '{"previous": true}\n'
    assert json.loads(out.with_suffix(".tmp").read_text())["version"] == "econ-release-dates/1"


# The agencies' own release names, written out here rather than read from AGENCY, so a wrong name there fails.
BEA_DOC = {"Gross Domestic Product": {"release_dates": ["2027-01-28T13:30:00+00:00"]},
           "Personal Income and Outlays": {"release_dates": ["2027-01-29T13:30:00+00:00"]},
           "file_last_updated": "2026-12-10T11:53:17"}


def test_agency_names_read_the_agencies_schedules(monkeypatch) -> None:
    """agency_dates() for every AGENCY event, over the agencies' own names; a wrong name is refused (#1811 note)."""
    pages = {b.BEA_SCHEDULE: json.dumps(BEA_DOC), b.CENSUS_RETAIL_SCHEDULE: CENSUS}
    monkeypatch.setattr(b, "_html", lambda url: pages[url])
    want = {"gdp": ["2027-01-28"], "pce": ["2027-01-29"], "retail_sales": ["2026-11-17", "2026-12-16", "2027-01-15"],
            **{event: [CHECK[event], *BLS_2027[event]] for event in BLS_2027}}   # the checked-in hand schedule
    assert set(want) == set(b.AGENCY)
    for event, dates in want.items():
        got, src = b.agency_dates(event)
        assert got == dates and src["name"] == b.AGENCY[event][1], event
    for event, (agency, name) in b.AGENCY.items():
        monkeypatch.setitem(b.AGENCY, event, (agency, name + "s"))
        with pytest.raises(ValueError, match="no release named|has no"):
            b.agency_dates(event)
        monkeypatch.setitem(b.AGENCY, event, (agency, name))


def test_agency_names_match_the_checked_in_record() -> None:
    """The names in AGENCY are the ones the checked-in calendar was built from (a real read of each schedule)."""
    label = {"bea": "BEA", "census": "Census Bureau", b.HAND: "BLS"}
    for event, (agency, name) in b.AGENCY.items():
        rec = CAL["sources"][event]["agency_schedule"]
        assert (rec["agency"], rec["name"]) == (label[agency], name), event


# ── the checked-in file ──────────────────────────────────────────────────────

CAL = json.loads((ROOT / "config" / "econ_release_dates.json").read_text())


def test_checked_in_lists_are_sorted_unique_iso_days() -> None:
    assert set(CAL["events"]) == set(b.RELEASES) | {"fomc"}
    for name, days in CAL["events"].items():
        assert days == sorted(set(days)), name
        assert all(len(d) == 10 and d[4] == d[7] == "-" for d in days), name


def test_checked_in_agency_dates_match_their_record() -> None:
    """Each list's agency record names exactly the dates the list holds after FRED's last one."""
    for name in b.AGENCY:
        rec = CAL["sources"][name].get("agency_schedule")
        assert rec, f"{name} has no agency_schedule record"
        later = [d for d in CAL["events"][name] if d > rec["fred_last"]]
        assert len(later) == rec["added"], name
        assert (later[0], later[-1]) == (rec["added_from"], rec["added_to"]), name
        assert rec["checked_in_fred_range"] >= 1, name
    for name in set(b.RELEASES) - set(b.AGENCY):
        assert "agency_schedule" not in CAL["sources"][name], name


# ── the hand-entered BLS schedule (#1310) ────────────────────────────────────

# Written out from BLS's 2027 release schedule (https://www.bls.gov/schedule/2027/home.htm, last modified
# 2026-11-09), not read from the file, so a mistyped date in either place fails.
BLS_2027 = {
    "cpi": ["2027-01-13", "2027-02-11", "2027-03-10", "2027-04-13", "2027-05-12", "2027-06-10",
            "2027-07-14", "2027-08-11", "2027-09-14", "2027-10-14", "2027-11-10", "2027-12-10"],
    "ppi": ["2027-01-14", "2027-02-12", "2027-03-12", "2027-04-14", "2027-05-13", "2027-06-11",
            "2027-07-15", "2027-08-10", "2027-09-10", "2027-10-15", "2027-11-12", "2027-12-15"],
    "nfp": ["2027-01-08", "2027-02-05", "2027-03-05", "2027-04-02", "2027-05-07", "2027-06-04",
            "2027-07-02", "2027-08-06", "2027-09-03", "2027-10-08", "2027-11-05", "2027-12-03"],
}
CHECK = {"cpi": "2026-12-10", "ppi": "2026-12-15", "nfp": "2026-12-04"}   # December 2026: BLS's and FRED's last date
HAND_FILE = json.loads(b.BLS_SCHEDULE_FILE.read_text())
HAND_EVENTS = sorted(e for e, (agency, _) in b.AGENCY.items() if agency == b.HAND)


def test_hand_events_are_the_three_bls_releases() -> None:
    assert HAND_EVENTS == sorted(BLS_2027)
    assert {name for e, (_, name) in b.AGENCY.items() if e in BLS_2027} == set(HAND_FILE["releases"])


def test_hand_schedule_2027_lists_equal_the_published_schedule() -> None:
    for event in HAND_EVENTS:
        entry = HAND_FILE["releases"][b.AGENCY[event][1]]
        assert entry["dates"] == BLS_2027[event], event
        assert entry["check_date"] == CHECK[event], event
        assert [d for d in CAL["events"][event] if d.startswith("2027-")] == BLS_2027[event], event


def test_hand_schedule_days_are_weekdays_and_payrolls_fall_on_fridays() -> None:
    for event, days in BLS_2027.items():
        assert all(date.fromisoformat(d).weekday() < 5 for d in days), event
    assert {date.fromisoformat(d).weekday() for d in BLS_2027["nfp"]} == {4}


def test_hand_schedule_provenance() -> None:
    want = {"agency": "BLS", "url": "https://www.bls.gov/schedule/2027/home.htm", "page_last_modified": "2026-11-09",
            "entered_by": "hand, from the published schedule", "entered_on": "2026-12-22",
            "release_time": "08:30", "timezone": "America/New_York"}
    assert {k: HAND_FILE[k] for k in want} == want
    assert HAND_FILE["version"] == "bls-release-schedule/1"
    for event in HAND_EVENTS:
        rec = CAL["sources"][event]["agency_schedule"]
        assert {k: rec[k] for k in want} == want, event
        assert rec["file"] == "config/bls_release_schedule.json" and rec["name"] == b.AGENCY[event][1], event
        assert rec["check_date"] == CHECK[event], event
    for event in set(b.AGENCY) - set(HAND_EVENTS):   # a fetched schedule's record says nothing about hand entry
        rec = CAL["sources"][event]["agency_schedule"]
        assert "entered_by" not in rec and "entered_on" not in rec, event


def test_check_dates_cite_bls_december_2026_schedule() -> None:
    """The check dates are cited to BLS's December 2026 schedule page (last modified 2026-12-07), all at 08:30 ET."""
    assert HAND_FILE["check_dates_url"] == "https://www.bls.gov/schedule/2026/12_sched_list.htm"
    assert HAND_FILE["check_dates_page_last_modified"] == "2026-12-07"
    assert HAND_FILE["release_time"] == "08:30" and HAND_FILE["timezone"] == "America/New_York"
    assert {e: HAND_FILE["releases"][b.AGENCY[e][1]]["check_date"] for e in HAND_EVENTS} == {
        "nfp": "2026-12-04", "cpi": "2026-12-10", "ppi": "2026-12-15"}
    assert all(d.startswith("2026-12-") for d in CHECK.values())


def test_hand_schedule_holds_no_date_before_freds_last() -> None:
    """Every hand date is on or after FRED's last date for its list; the only one on it is the check date."""
    for event in HAND_EVENTS:
        rec = CAL["sources"][event]["agency_schedule"]
        entry = HAND_FILE["releases"][b.AGENCY[event][1]]
        days = [entry["check_date"], *entry["dates"]]
        assert entry["check_date"] in CAL["events"][event], event   # FRED lists it, now and after it catches up
        if rec["added"]:
            assert min(days) == entry["check_date"] == rec["fred_last"], event
            assert all(d > rec["fred_last"] for d in entry["dates"]), event


def test_hand_schedule_goes_through_the_overlap_rule() -> None:
    """FRED wins where both list a date; hand dates only after FRED's last; a disagreement in FRED's range fails."""
    hand, _ = b.bls_hand_dates(HAND_FILE, "Consumer Price Index")
    fred = ["2026-10-14", "2026-11-10", "2026-12-10"]
    dates, info = b.extend_with_agency(fred, hand)
    assert dates == fred + BLS_2027["cpi"]
    assert (info["checked_in_fred_range"], info["added"], info["fred_last"]) == (1, 12, "2026-12-10")
    # FRED has caught up through April and agrees: only the later hand dates are added
    caught_up = fred + BLS_2027["cpi"][:4]
    dates, info = b.extend_with_agency(caught_up, hand)
    assert dates == fred + BLS_2027["cpi"]
    assert (info["checked_in_fred_range"], info["added"], info["added_from"]) == (5, 8, "2027-05-12")
    # FRED moved a 2027 release the hand file still lists: refused, loudly
    moved = fred + ["2027-01-14", "2027-02-11"]
    with pytest.raises(ValueError, match=r"not in FRED.*2027-01-13"):
        b.extend_with_agency(moved, hand)
    # FRED does not list the check date: refused
    with pytest.raises(ValueError, match=r"not in FRED.*2026-12-10"):
        b.extend_with_agency(["2026-10-14", "2026-11-10", "2026-12-11"], hand)


def _hand(**change) -> dict:
    doc = json.loads(json.dumps(HAND_FILE))
    doc.update(change)
    return doc


def test_hand_schedule_file_is_validated() -> None:
    name = "Consumer Price Index"
    for key in ("url", "page_last_modified", "entered_by", "entered_on", "release_time", "timezone",
                "check_dates_url", "check_dates_page_last_modified"):
        with pytest.raises(ValueError, match=f"has no '{key}'"):
            b.bls_hand_dates(_hand(**{key: ""}), name)
    with pytest.raises(ValueError, match="not an ISO day"):
        b.bls_hand_dates(_hand(check_dates_page_last_modified="December 07, 2026"), name)
    with pytest.raises(ValueError, match="not a bls-release-schedule/1 file"):
        b.bls_hand_dates(_hand(agency="BEA"), name)
    with pytest.raises(ValueError, match="not HH:MM"):
        b.bls_hand_dates(_hand(release_time="8:30am"), name)
    with pytest.raises(ValueError, match="no release named"):
        b.bls_hand_dates(HAND_FILE, "Consumer Price Indexes")
    bad = [
        ({"check_date": "2026-12-10", "dates": ["2027-02-11", "2027-01-13"]}, "in order and unique"),
        ({"check_date": "2026-12-10", "dates": ["2027-01-13", "2027-01-13"]}, "in order and unique"),
        ({"check_date": "2026-12-10", "dates": ["2026-12-09", "2027-01-13"]}, "later than the check date"),
        ({"check_date": "2026-12-10", "dates": ["2027-1-13"]}, "not an ISO day"),
        ({"check_date": "2026-12-10", "dates": ["2027-02-30"]}, "range"),
        ({"check_date": "2026-12-10", "dates": []}, "holds no date"),
        ({"dates": ["2027-01-13"]}, "not an ISO day: None"),
    ]
    for entry, why in bad:
        with pytest.raises(ValueError, match=why):
            b.bls_hand_dates(_hand(releases={name: entry}), name)


def _fred_only(doc: dict) -> dict:
    """``doc`` as a keyed run with no BLS schedule would have written it."""
    out = json.loads(json.dumps(doc))
    for event in HAND_EVENTS:
        rec = out["sources"][event].pop("agency_schedule")
        out["events"][event] = [d for d in out["events"][event] if d <= rec["fred_last"]]
    out["generated_at"] = out.pop("fred_read_at")
    return out


def test_apply_reproduces_the_checked_in_calendar() -> None:
    """The committed file is what --apply-hand-schedules makes from the FRED-only file; applying again changes nothing
    but generated_at."""
    at = CAL["generated_at"]
    assert b.apply_hand_schedules(_fred_only(CAL), at) == CAL
    assert b.apply_hand_schedules(CAL, at) == CAL
    later = b.apply_hand_schedules(CAL, "2026-12-30T00:00:00+00:00")
    assert later["generated_at"] == "2026-12-30T00:00:00+00:00" and later["fred_read_at"] == CAL["fred_read_at"]
    assert later["events"] == CAL["events"] and later["sources"] == CAL["sources"]
    assert list(CAL)[:4] == ["_comment", "version", "generated_at", "fred_read_at"]


def test_apply_touches_only_the_hand_lists_and_refuses_an_earlier_clock() -> None:
    base = _fred_only(CAL)
    out = b.apply_hand_schedules(base, "2026-12-22T12:00:00+00:00")
    for event in set(CAL["events"]) - set(HAND_EVENTS):
        assert out["events"][event] == base["events"][event], event
        assert out["sources"][event] == base["sources"][event], event
    with pytest.raises(ValueError, match="before FRED was read"):
        b.apply_hand_schedules(base, "2026-12-01T00:00:00+00:00")
    wrong = json.loads(json.dumps(base))
    wrong["events"]["cpi"] = [d for d in wrong["events"]["cpi"] if d != "2026-12-10"]   # FRED lacks the check date
    with pytest.raises(ValueError, match="nothing to check against"):
        b.apply_hand_schedules(wrong, "2026-12-22T12:00:00+00:00")


def test_main_apply_needs_no_key_and_no_network(monkeypatch, tmp_path) -> None:
    monkeypatch.delenv("FRED_API_KEY", raising=False)

    def offline(*a, **k):
        raise AssertionError("network read")
    for fn in ("_get", "_html", "release_dates", "fomc_statement_days"):
        monkeypatch.setattr(b, fn, offline)
    out = tmp_path / "cal.json"
    out.write_text(json.dumps(_fred_only(CAL), indent=1) + "\n")
    monkeypatch.setattr("sys.argv", ["build", "--out", str(out), "--apply-hand-schedules", "--check"])
    b.main()
    assert json.loads(out.read_text()) == _fred_only(CAL)                    # --check writes nothing
    monkeypatch.setattr("sys.argv", ["build", "--out", str(out), "--apply-hand-schedules"])
    b.main()
    doc = json.loads(out.read_text())
    assert doc["events"] == CAL["events"] and doc["sources"] == CAL["sources"]
    assert doc["fred_read_at"] == CAL["fred_read_at"] and doc["generated_at"] >= CAL["generated_at"]
    assert not out.with_suffix(".tmp").exists()
    bad = _fred_only(CAL)
    bad["events"]["nfp"] = bad["events"]["nfp"][:-1]                         # FRED's list without 2026-12-04
    out.write_text(json.dumps(bad))
    with pytest.raises(SystemExit, match="hand schedules not applied"):
        b.main()


def test_keyed_run_extends_the_bls_lists_from_the_hand_file(monkeypatch, tmp_path) -> None:
    """A keyed build reads the checked-in hand file through agency_dates and writes the committed BLS lists and records."""
    fetched = b.agency_dates                                          # before _offline replaces it
    _offline(monkeypatch)
    fred_only = _fred_only(CAL)["events"]
    fred = {rid: fred_only[event] for event, (rid, _) in b.RELEASES.items()}
    monkeypatch.setattr(b, "release_dates", lambda rid, start, key: list(fred[rid]))

    def agency(event: str):
        if b.AGENCY[event][0] == b.HAND:
            return fetched(event)                                     # the real, checked-in hand file
        return [fred_only[event][-1]], {"agency": "X"}                # bea/census: checked on one date, adds nothing
    monkeypatch.setattr(b, "agency_dates", agency)
    out = tmp_path / "cal.json"
    monkeypatch.setattr("sys.argv", ["build", "--out", str(out)])
    b.main()
    doc = json.loads(out.read_text())
    for event in HAND_EVENTS:
        assert doc["events"][event] == CAL["events"][event], event
        assert doc["sources"][event]["agency_schedule"] == CAL["sources"][event]["agency_schedule"], event
    assert doc["generated_at"] == doc["fred_read_at"]
