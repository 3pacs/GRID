"""scripts/build_econ_release_dates.py: the agency-schedule extension and the checked-in calendar (#1310).

No network: the parsers and the merge rule are pure and read synthetic text here.
"""

from __future__ import annotations

import importlib.util
import json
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
    assert {a for a, _ in b.AGENCY.values()} == {"bea", "census"}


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
    with pytest.raises(SystemExit, match="gdp: agency schedule not used"):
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
    want = {"gdp": ["2027-01-28"], "pce": ["2027-01-29"], "retail_sales": ["2026-11-17", "2026-12-16", "2027-01-15"]}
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
    label = {"bea": "BEA", "census": "Census Bureau"}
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
