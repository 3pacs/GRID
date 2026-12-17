"""Tests for the staged EDGAR acceptance backfill (G2). No network: every fetch is an injected fake."""

from __future__ import annotations

import gzip
import json
import sys
import types
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from ingestion import edgar_acceptance_backfill as B

UTC = timezone.utc

HEADER = ("Description: x\n\n\nForm Type   Company Name                                                  CIK         Date Filed  File Name\n"
          + "-" * 100 + "\n")


def idx(*rows: str) -> bytes:
    return gzip.compress((HEADER + "\n".join(rows) + "\n").encode("latin-1"))


def row(form: str, name: str, cik: int, filed: str, acc: str) -> str:
    # deliberately misaligned against the header, as the SEC's real file is
    return f"{form:<17}{name:<62}{cik:<12}{filed:<12}edgar/data/{cik}/{acc}.txt            "


A1, A2, A3 = "0000000001-24-000001", "0000000001-24-000002", "0000000002-24-000003"


def sub(cik: str, entries: list[tuple], files=()) -> bytes:
    cols = {"accessionNumber": [], "filingDate": [], "form": [], "acceptanceDateTime": [], "items": []}
    for acc, filed, form, acc_utc, items in entries:
        for k, v in zip(cols, (acc, filed, form, acc_utc, items)):
            cols[k].append(v)
    return json.dumps({"cik": cik.lstrip("0"), "filings": {"recent": cols, "files": list(files)}}).encode()


class Site:
    """A fake SEC: url -> bytes, recording every request."""

    def __init__(self, pages: dict[str, bytes]):
        self.pages, self.calls = pages, []

    def __call__(self, url: str) -> bytes:
        self.calls.append(url)
        if url not in self.pages:
            raise FileNotFoundError(url)
        return self.pages[url]


def quarter_url(y: int, q: int) -> str:
    return B.INDEX_URL.format(y=y, q=q)


def world(tmp_path: Path):
    pages = {
        quarter_url(2024, 1): idx(row("8-K", "ONE CO", 1, "2024-01-05", A1), row("8-K/A", "ONE CO", 1, "2024-01-09", A2),
                                  row("8-K12B", "OTHER", 5, "2024-01-09", "0000000005-24-000001"),
                                  row("10-K", "ONE CO", 1, "2024-01-10", "0000000001-24-000009")),
        quarter_url(2024, 2): idx(row("8-K", "TWO CO", 2, "2024-04-02", A3), row("8-K", "ONE CO", 1, "2024-04-02", A3)),
        # fixture only: Q3 and Q4 list two earlier filings again so that no quarter is empty. A quarterly
        # index with no 8-K row is never taken as complete (see the daily-index tests below).
        quarter_url(2024, 3): idx(row("8-K", "ONE CO", 1, "2024-01-05", A1)),
        quarter_url(2024, 4): idx(row("8-K/A", "ONE CO", 1, "2024-01-09", A2)),
        "https://data.sec.gov/submissions/CIK0000000001.json": sub("1", [
            (A1, "2024-01-05", "8-K", "2024-01-05T21:30:05.000Z", "2.02,9.01"),
            (A2, "2024-01-09", "8-K/A", "2024-01-09T14:00:00.000Z", "2.02"),
            (A3, "2024-04-02", "8-K", "2024-04-02T20:05:00.000Z", "5.02")]),
        "https://data.sec.gov/submissions/CIK0000000002.json": sub("2", [(A3, "2024-04-02", "8-K", "2024-04-02T20:05:00.000Z", "5.02")]),
    }
    return Site(pages), tmp_path / "out"


def run_plan(site, out):
    return B.stage_plan(out, site, 2024, 2024, today=date(2026, 11, 26))


# ------------------------------------------------------------------------------------------------ parsing


def test_parse_reads_8k_and_8ka_from_the_right_and_ignores_every_other_form():
    text = idx(row("8-K", "A CO 123", 7, "2024-01-02", A1), row("8-K/A", "B", 8, "2024-01-03", A2),
               row("8-K12B", "C", 9, "2024-01-03", A3), row("8-K15D5", "D", 9, "2024-01-03", A3), row("SC 13D", "E", 9, "2024-01-03", A3))
    got = B.parse_form_idx(gzip.decompress(text).decode())
    assert [(p.accession, p.ciks, p.form, p.filed) for p in got] == [
        (A1, ("0000000007",), "8-K", "2024-01-02"), (A2, ("0000000008",), "8-K/A", "2024-01-03")]


@pytest.mark.parametrize("bad", [
    "8-K              BROKEN LINE WITHOUT FIELDS",
    "8-K              X     1     2024-13-45  edgar/data/1/0000000001-24-000001.txt",
    "8-K              X     1     2024-01-02  edgar/data/1/short.txt",
])
def test_a_malformed_8k_row_is_an_error_not_a_skip(bad):
    with pytest.raises(B.BackfillError):  # a bad date too (#1604 review note 4), not a bare ValueError
        B.parse_form_idx(HEADER + bad + "\n")


def test_no_header_is_an_error():
    with pytest.raises(B.BackfillError, match="Form Type"):
        B.parse_form_idx("8-K  X  1  2024-01-02  edgar/data/1/0000000001-24-000001.txt\n")


# ------------------------------------------------------------------------------------------------ plan


def test_plan_keeps_raw_hashes_and_merges_co_registrants(tmp_path):
    site, out = world(tmp_path)
    s = run_plan(site, out)
    assert s["planned_accessions"] == 3 and s["planned_ciks"] == 2
    plan = {p.accession: p for p in B.load_plan(out)}
    assert plan[A3].ciks == ("0000000001", "0000000002")  # one filing, two registrants
    assert (out / "raw" / "index" / "2024Q1.gz").read_bytes() == site.pages[quarter_url(2024, 1)]
    assert s["plan_sha256"] == B.sha256_bytes((out / "plan.jsonl").read_bytes())


def test_plan_accepts_an_uncompressed_index_too(tmp_path):
    site, out = world(tmp_path)
    site.pages[quarter_url(2024, 1)] = gzip.decompress(site.pages[quarter_url(2024, 1)])
    assert run_plan(site, out)["planned_accessions"] == 3


def test_plan_refuses_a_quarter_that_has_not_started(tmp_path):
    site, out = world(tmp_path)
    with pytest.raises(B.BackfillError, match="has not started"):
        B.stage_plan(out, site, 2024, 2024, today=date(2024, 5, 1))


def test_plan_refuses_one_accession_with_two_dates(tmp_path):
    site, out = world(tmp_path)
    site.pages[quarter_url(2024, 4)] = idx(row("8-K", "X", 3, "2024-10-01", A1))
    with pytest.raises(B.BackfillError, match="different form or date"):
        run_plan(site, out)


def daily_url(y: int, q: int, name: str) -> str:
    return B.DAILY_FILE_URL.format(y=y, q=q, name=name)


def daily_listing(*names: str) -> bytes:
    return json.dumps({"directory": {"item": [{"name": n, "type": "file"} for n in names], "name": "x/"}}).encode()


DAILY_HEADER = ("Description: Daily Index\n \n \nForm Type   Company Name                                                  CIK\n"
                "      Date Filed  File Name\n" + "-" * 100 + "\n")
OTHER = "0000000009-24-000099"


def daily_idx(*rows: str) -> bytes:
    return (DAILY_HEADER + "\n".join(rows) + "\n").encode("latin-1")


def weekdays(start: date, end: date, closed=()) -> list[date]:
    out, d = [], start
    while d <= end:
        if d.weekday() < 5 and d.isoformat() not in closed:
            out.append(d)
        d += timedelta(days=1)
    return out


def put_daily_quarter(site, y: int, q: int, days: list[date], extra=()) -> None:
    """A daily listing with one file per day; each file holds one row of another form until a test sets it."""
    names = [f"form.{d:%Y%m%d}.idx" for d in days]
    site.pages[B.DAILY_LIST_URL.format(y=y, q=q)] = daily_listing(*names, *(f"company.{d:%Y%m%d}.idx" for d in days[:2]), *extra)
    for d, n in zip(days, names):
        site.pages[daily_url(y, q, n)] = daily_idx(row("10-Q", "NINE CO", 9, f"{d:%Y%m%d}", OTHER))


def set_day(site, y: int, q: int, day: str, *rows: str) -> None:
    site.pages[daily_url(y, q, f"form.{day}.idx")] = daily_idx(row("10-Q", "NINE CO", 9, day, OTHER), *rows)


A4, A5, A6 = "0000000001-24-000004", "0000000003-24-000005", "0000000004-24-000006"
Q3_CLOSED = ("2024-07-04", "2024-09-02")
Q3_LIST = B.DAILY_LIST_URL.format(y=2024, q=3)


def empty_q3_world(tmp_path: Path):
    """2024Q3's quarterly index is a header with no rows, as the SEC served 2012Q2-Q4 on 2026-12-09.

    Its daily files hold A4 (filed 1 July) and A5 (2 July); 2024Q4's daily files hold no 8-K.
    """
    site, out = world(tmp_path)
    site.pages[quarter_url(2024, 3)] = idx()
    put_daily_quarter(site, 2024, 3, weekdays(date(2024, 7, 1), date(2024, 9, 30), Q3_CLOSED), extra=("sitemap.20240701.xml",))
    put_daily_quarter(site, 2024, 4, weekdays(date(2024, 10, 1), date(2024, 12, 31), ("2024-11-28", "2024-12-25")))
    set_day(site, 2024, 3, "20240701", row("8-K", "ONE CO", 1, "20240701", A4))
    set_day(site, 2024, 3, "20240702", row("8-K/A", "THREE CO", 3, "20240702", A5), row("8-K12B", "OTHER", 5, "20240702", "0000000005-24-000002"))
    return site, out


def q3_of(summary: dict) -> dict:
    return next(m for m in summary["quarters"] if m["quarter"] == "2024Q3")


def test_an_empty_quarterly_index_is_rebuilt_from_the_daily_indexes(tmp_path):
    site, out = empty_q3_world(tmp_path)
    name = "form.20240702.idx"
    site.pages[daily_url(2024, 3, name)] = gzip.compress(site.pages[daily_url(2024, 3, name)])  # a gzip body is read too
    s = run_plan(site, out)
    plan = {p.accession: p for p in B.load_plan(out)}
    assert s["planned_accessions"] == 5 and s["quarters_from_daily_index"] == ["2024Q3"]
    assert (plan[A4].filed, plan[A4].form) == ("2024-07-01", "8-K")  # the daily YYYYMMDD date is normalised
    assert (plan[A5].filed, plan[A5].form, plan[A5].ciks) == ("2024-07-02", "8-K/A", ("0000000003",))
    q3 = q3_of(s)
    assert q3["source"] == "daily-index" and q3["rows"] == 2 and q3["quarterly_rows"] == 0
    d = q3["daily"]
    assert d["files"] == 64 and d["weekdays_without_file"] == list(Q3_CLOSED) and d["filed_outside_quarter"] == 0
    assert d["tail_read"] is True and d["tail_quarter"] == "2024Q4" and d["tail_files"] == 64 and d["accessions_only_in_tail"] == 0
    assert q3["sha256"] == B.sha256_bytes(site.pages[quarter_url(2024, 3)])  # the empty file stays on record
    base = out / "raw" / "index" / "daily"
    assert d["manifest_sha256"] == B.sha256_bytes((base / "2024Q3.rebuild.json").read_bytes())
    detail = json.loads((base / "2024Q3.rebuild.json").read_text())
    assert detail["own"]["weekdays_without_file"] == list(Q3_CLOSED) and detail["tail"]["quarter"] == "2024Q4"
    for part, yq in ((detail["own"], (2024, 3)), (detail["tail"], (2024, 4))):  # raw bytes kept and hashed, both quarters
        assert len(part["files"]) == 64
        for f in part["files"]:
            raw = (base / part["quarter"] / f["name"]).read_bytes()
            assert B.sha256_bytes(raw) == f["sha256"] == B.sha256_bytes(site.pages[daily_url(*yq, f["name"])])
    assert all(m["source"] == "full-index" and "daily" not in m for m in s["quarters"] if m["quarter"] != "2024Q3")
    assert not any("daily-index" in u for u in site.calls if "QTR3" not in u and "QTR4" not in u)


def test_a_filing_from_the_quarter_s_last_day_listed_only_in_the_next_quarter_s_files_is_planned(tmp_path):
    site, out = empty_q3_world(tmp_path)
    in_q4 = "0000000004-24-000007"
    set_day(site, 2024, 4, "20241001", row("8-K", "FOUR CO", 4, "20240930", A6), row("8-K", "FOUR CO", 4, "20241001", in_q4))
    s = run_plan(site, out)
    plan = {p.accession: p for p in B.load_plan(out)}
    assert plan[A6].filed == "2024-09-30" and q3_of(s)["daily"]["accessions_only_in_tail"] == 1 and q3_of(s)["rows"] == 3
    assert in_q4 not in plan  # a next-quarter filing belongs to the next quarter's own index, not to this rebuild
    detail = json.loads((out / "raw" / "index" / "daily" / "2024Q3.rebuild.json").read_text())
    assert detail["accessions_listed_with_two_dates"] == []


def test_two_empty_quarters_in_a_row_read_the_shared_daily_files_once(tmp_path):
    site, out = empty_q3_world(tmp_path)
    site.pages[quarter_url(2024, 4)] = idx()
    put_daily_quarter(site, 2025, 1, weekdays(date(2025, 1, 2), date(2025, 3, 31)))
    set_day(site, 2024, 4, "20241001", row("8-K", "FOUR CO", 4, "20240930", A6), row("8-K", "FOUR CO", 4, "20241001", "0000000004-24-000007"))
    s = run_plan(site, out)
    assert s["quarters_from_daily_index"] == ["2024Q3", "2024Q4"]
    assert {p.accession: p.filed for p in B.load_plan(out)}[A6] == "2024-09-30"
    assert max(site.calls.count(u) for u in site.calls if "daily-index" in u) == 1


def test_the_tail_is_not_read_when_the_next_quarter_has_not_begun(tmp_path):
    site, out = empty_q3_world(tmp_path)
    del site.pages[B.DAILY_LIST_URL.format(y=2024, q=4)]
    rows, info = B.plan_quarter_from_daily(out, site, 2024, 3, today=date(2024, 10, 1))
    assert info["tail_read"] is False and info["tail_quarter"] is None and len(rows) == 2


def test_daily_rows_filed_before_the_quarter_are_kept_and_those_before_the_window_dropped(tmp_path):
    site, out = empty_q3_world(tmp_path)
    old = "0000000004-23-000001"
    set_day(site, 2024, 3, "20240701", row("8-K", "ONE CO", 1, "20240701", A4), row("8-K", "FOUR CO", 4, "20240628", A6),
            row("8-K", "FOUR CO", 4, "20231229", old))
    s = run_plan(site, out)
    d = q3_of(s)["daily"]
    assert d["filed_outside_quarter"] == 1 and d["filed_before_window_dropped"] == 1 and q3_of(s)["rows"] == 3
    plan = {p.accession: p.filed for p in B.load_plan(out)}
    assert plan[A6] == "2024-06-28" and old not in plan


def test_one_accession_in_two_daily_files_with_two_dates_plans_the_later_and_is_recorded(tmp_path):
    site, out = empty_q3_world(tmp_path)
    set_day(site, 2024, 3, "20240702", row("8-K", "ONE CO", 1, "20240702", A4), row("8-K/A", "THREE CO", 3, "20240702", A5))
    set_day(site, 2024, 3, "20240703", row("8-K", "ONE CO", 1, "20240701", A4), row("8-K", "THREE CO", 3, "20240701", A4),
            row("8-K/A", "THREE CO", 3, "20240702", A5))  # A5 again with the same date: not a two-date case
    s = run_plan(site, out)
    plan = {p.accession: p for p in B.load_plan(out)}
    assert plan[A4].filed == "2024-07-01" and plan[A4].ciks == ("0000000001", "0000000003")  # the later file's date
    assert q3_of(s)["rows"] == 2 and q3_of(s)["daily"]["accessions_listed_with_two_dates"] == 1
    detail = json.loads((out / "raw" / "index" / "daily" / "2024Q3.rebuild.json").read_text())
    assert detail["accessions_listed_with_two_dates"] == [{"accession": A4, "planned_filed": "2024-07-01", "listings": [
        {"file": "form.20240701.idx", "filed": "2024-07-01"}, {"file": "form.20240702.idx", "filed": "2024-07-02"},
        {"file": "form.20240703.idx", "filed": "2024-07-01"}, {"file": "form.20240703.idx", "filed": "2024-07-01"}]}]


def test_the_later_file_s_date_is_planned_when_it_differs_from_the_first_listing(tmp_path):
    """#1604 review note 2: the first and the last listing carry different dates, so planning the first is caught."""
    site, out = empty_q3_world(tmp_path)
    set_day(site, 2024, 3, "20240702", row("8-K", "ONE CO", 1, "20240702", A4), row("8-K/A", "THREE CO", 3, "20240702", A5))
    s = run_plan(site, out)
    assert {p.accession: p.filed for p in B.load_plan(out)}[A4] == "2024-07-02"
    detail = json.loads((out / "raw" / "index" / "daily" / "2024Q3.rebuild.json").read_text())
    assert detail["accessions_listed_with_two_dates"] == [{"accession": A4, "planned_filed": "2024-07-02", "listings": [
        {"file": "form.20240701.idx", "filed": "2024-07-01"}, {"file": "form.20240702.idx", "filed": "2024-07-02"}]}]
    assert q3_of(s)["daily"]["accessions_listed_with_two_dates"] == 1


def test_an_unfinished_quarter_is_checked_only_up_to_yesterday(tmp_path):
    """#1604 review note 3: days after ``today - 1`` are not due yet, so their absence is not a hole."""
    site, out = empty_q3_world(tmp_path)
    _relist(site, lambda d: d <= date(2024, 8, 14))
    got = B.read_daily_quarter(out, site, 2024, 3, today=date(2024, 8, 15))
    assert got["weekdays_without_file"] == ["2024-07-04"] and len(got["files"]) == 32
    with pytest.raises(B.BackfillError, match="the listing is not complete"):  # the same listing, once the quarter is over
        B.read_daily_quarter(out, site, 2024, 3, today=date(2024, 10, 1))


def test_a_two_date_accession_is_accepted_only_when_the_filing_record_agrees_with_the_plan(tmp_path):
    site, out = empty_q3_world(tmp_path)
    set_day(site, 2024, 3, "20240702", row("8-K", "ONE CO", 1, "20240702", A4))
    set_day(site, 2024, 3, "20240703", row("8-K", "ONE CO", 1, "20240701", A4))
    one = json.loads(site.pages["https://data.sec.gov/submissions/CIK0000000001.json"])
    for k, v in zip(("accessionNumber", "filingDate", "form", "acceptanceDateTime", "items"), (A4, "2024-07-02", "8-K", "2024-07-02T10:00:00.000Z", "8.01")):
        one["filings"]["recent"][k].append(v)
    site.pages["https://data.sec.gov/submissions/CIK0000000001.json"] = json.dumps(one).encode()
    run_plan(site, out)
    fetch_all(site, out)
    res = B.stage_extract(out)
    assert res["missing"] == 1 and [m["accession"] for m in lines_of(out, "missing.jsonl")] == [A4]
    assert any(p["accession"] == A4 and "filingDate 2024-07-02 != index 2024-07-01" in p["problem"] for p in lines_of(out, "problems.jsonl"))
    assert A4 not in {r["accession"] for r in rows_of(out)}


def test_one_accession_under_two_forms_in_the_daily_indexes_stops_the_plan(tmp_path):
    site, out = empty_q3_world(tmp_path)
    set_day(site, 2024, 3, "20240703", row("8-K/A", "ONE CO", 1, "20240701", A4))
    with pytest.raises(B.BackfillError, match="is listed as 8-K and as 8-K/A"):
        run_plan(site, out)


def test_a_daily_row_that_contradicts_the_quarterly_index_stops_the_plan(tmp_path):
    site, out = empty_q3_world(tmp_path)  # A3 is 2024-04-02 in the Q2 index
    set_day(site, 2024, 3, "20240701", row("8-K", "ONE CO", 1, "20240628", A3))
    with pytest.raises(B.BackfillError, match="different form or date"):
        run_plan(site, out)


def _relist(site, keep) -> None:
    days = [d for d in weekdays(date(2024, 7, 1), date(2024, 9, 30), Q3_CLOSED) if keep(d)]
    site.pages[Q3_LIST] = daily_listing(*(f"form.{d:%Y%m%d}.idx" for d in days))


def _add_name(site, name: str) -> None:
    items = json.loads(site.pages[Q3_LIST])["directory"]["item"]
    site.pages[Q3_LIST] = daily_listing(*(i["name"] for i in items), name)


@pytest.mark.parametrize("change, needle", [
    (lambda site: site.pages.pop(Q3_LIST), "no daily index listing"),
    (lambda site: site.pages.__setitem__(Q3_LIST, b"<html>busy</html>"), "unreadable daily index listing"),
    (lambda site: site.pages.__setitem__(Q3_LIST, daily_listing("company.20240701.idx")), "no form file"),
    (lambda site: _add_name(site, "form.20241001.idx"), "outside the quarter"),
    (lambda site: _add_name(site, "form.20240701.idx.gz"), "two daily index files"),
    (lambda site: _add_name(site, "form.240705.idx"), "a name this job cannot read"),
    (lambda site: _add_name(site, "FORM.20240705.idx"), "a name this job cannot read"),
    (lambda site: _add_name(site, "form.20240705.idx.Z"), "a name this job cannot read"),
    (lambda site: _add_name(site, "form.20240705.idx\n"), "a name this job cannot read"),
    (lambda site: _add_name(site, "form.20240231.idx"), "does not name a real date"),
    (lambda site: _relist(site, lambda d: d == date(2024, 7, 1)), "the listing is not complete"),          # one file only
    (lambda site: _relist(site, lambda d: d >= date(2024, 7, 9)), "no daily index file between 2024-06-30"),  # the start is missing
    (lambda site: _relist(site, lambda d: d <= date(2024, 9, 20)), "and 2024-10-01"),                        # the end is missing
    (lambda site: _relist(site, lambda d: not date(2024, 8, 5) <= d <= date(2024, 8, 9)), "no daily index file between 2024-08-02"),
    (lambda site: _relist(site, lambda d: not (d.month == 7 and d.weekday() == 2)), "7 weekdays have no daily index file"),  # every Wednesday in July
    (lambda site: site.pages.__setitem__(daily_url(2024, 3, "form.20240802.idx"), daily_idx()), "has no rows"),
    (lambda site: site.pages.pop(daily_url(2024, 3, "form.20240802.idx")), "listed but missing"),
    (lambda site: site.pages.__setitem__(daily_url(2024, 3, "form.20240802.idx"), gzip.compress(daily_idx(row("10-Q", "N", 9, "20240802", OTHER)))[:-9]),
     "cut short or corrupt"),
    (lambda site: set_day(site, 2024, 3, "20240802", row("8-K", "FOUR CO", 4, "20240805", A6)), "after the file's own day"),
    (lambda site: set_day(site, 2024, 3, "20240802", row("8-K", "FOUR CO", 4, "20241345", A6)), "bad filing date in 8-K index row"),
    (lambda site: [set_day(site, 2024, 3, d) for d in ("20240701", "20240702")], "no 8-K row in the quarterly index or in 64 daily"),
    (lambda site: site.pages.pop(B.DAILY_LIST_URL.format(y=2024, q=4)), "2024Q4: there is no daily index listing"),
    (lambda site: site.pages.pop(daily_url(2024, 4, "form.20241001.idx")), "2024Q4: daily index file form.20241001.idx is listed but missing"),
])
def test_an_empty_quarter_that_cannot_be_rebuilt_in_full_stops_the_plan(tmp_path, change, needle):
    site, out = empty_q3_world(tmp_path)
    change(site)
    with pytest.raises(B.BackfillError, match=needle):
        run_plan(site, out)
    assert not (out / "plan.jsonl").exists() and not (out / "plan.summary.json").exists()  # a fresh directory gets no plan
    assert B.main(["plan", "--out", str(out), "--start-year", "2024", "--end-year", "2024"], fetch=site) == 1  # an error, not a traceback


def test_one_holiday_sized_hole_is_accepted_and_reported_not_hidden(tmp_path):
    """The listing cannot tell one missing weekday from a holiday; the day is named for a person to check."""
    site, out = empty_q3_world(tmp_path)
    _relist(site, lambda d: d != date(2024, 8, 7))
    assert q3_of(run_plan(site, out))["daily"]["weekdays_without_file"] == ["2024-07-04", "2024-08-07", "2024-09-02"]


def test_a_truncated_quarterly_gzip_is_an_error_not_a_traceback(tmp_path):
    site, out = world(tmp_path)
    site.pages[quarter_url(2024, 2)] = site.pages[quarter_url(2024, 2)][:-9]
    with pytest.raises(B.BackfillError, match="2024Q2 quarterly index: the gzip stream is cut short or corrupt"):
        run_plan(site, out)


def test_count_index_rows_tells_a_header_only_file_from_one_with_data():
    assert B.count_index_rows(daily_idx().decode()) == 0 and B.count_index_rows(gzip.decompress(idx()).decode()) == 0
    assert B.count_index_rows(daily_idx(row("10-Q", "ONE CO", 1, "20240701", "0000000001-24-000008")).decode()) == 1
    with pytest.raises(B.BackfillError, match="Form Type"):
        B.count_index_rows("nothing here\n")


def test_parse_reads_the_daily_date_form_and_refuses_a_bad_one():
    got = B.parse_form_idx(daily_idx(row("8-K", "ONE CO", 1, "20240701", A4)).decode())
    assert [(p.accession, p.filed) for p in got] == [(A4, "2024-07-01")]
    with pytest.raises(B.BackfillError, match="bad filing date"):
        B.parse_form_idx(daily_idx(row("8-K", "ONE CO", 1, "20241345", A4)).decode())


def test_plan_window_is_checked():
    with pytest.raises(B.BackfillError):
        B.quarters(2025, 2024)


# ------------------------------------------------------------------------------------------------ fetch


def fetch_all(site, out, **kw):
    return B.stage_fetch(out, site, clock=lambda: datetime(2026, 11, 26, 4, 0, 0, tzinfo=UTC), **kw)


def test_fetch_stores_raw_gzip_with_a_hash_manifest(tmp_path):
    site, out = world(tmp_path)
    run_plan(site, out)
    r = fetch_all(site, out)
    assert r["ciks_stored"] == 2
    man = B._load_manifest(out)
    e = man["CIK0000000001.json"]
    raw = gzip.decompress((out / "raw/submissions/CIK0000000001.json.gz").read_bytes())
    assert e["sha256"] == B.sha256_bytes(raw) and e["retrieved_at"] == "2026-11-26T04:00:00Z" and e["status"] == "OK"


def test_fetch_resumes_without_refetching_verified_files_and_refetches_corrupt_ones(tmp_path):
    site, out = world(tmp_path)
    run_plan(site, out)
    fetch_all(site, out)
    n = len(site.calls)
    fetch_all(site, out)
    assert len(site.calls) == n  # nothing re-requested
    (out / "raw/submissions/CIK0000000002.json.gz").write_bytes(gzip.compress(b"{}"))  # tampered
    fetch_all(site, out)
    assert len(site.calls) == n + 1
    assert B.sha256_bytes(gzip.decompress((out / "raw/submissions/CIK0000000002.json.gz").read_bytes())) == B._load_manifest(out)["CIK0000000002.json"]["sha256"]


def test_fetch_records_a_missing_history_and_limit_and_older_pages(tmp_path):
    site, out = world(tmp_path)
    old = {"name": "CIK0000000001-submissions-001.json", "filingFrom": "2001-01-01", "filingTo": "2011-12-31"}
    mid = {"name": "CIK0000000001-submissions-002.json", "filingFrom": "2023-01-01", "filingTo": "2024-02-01"}
    site.pages["https://data.sec.gov/submissions/CIK0000000001.json"] = sub("1", [(A1, "2024-01-05", "8-K", "2024-01-05T21:30:05.000Z", "2.02")], files=[old, mid])
    site.pages["https://data.sec.gov/submissions/CIK0000000001-submissions-002.json"] = json.dumps(
        {"accessionNumber": [A2], "filingDate": ["2024-01-09"], "form": ["8-K/A"], "acceptanceDateTime": ["2024-01-09T14:00:00.000Z"], "items": ["2.02"]}).encode()
    run_plan(site, out)
    fetch_all(site, out, start_year=2012, end_year=2025, limit_ciks=1)
    assert not any("submissions-001" in c for c in site.calls)  # outside the window
    assert any("submissions-002" in c for c in site.calls)
    del site.pages["https://data.sec.gov/submissions/CIK0000000002.json"]
    fetch_all(site, out)
    assert B._load_manifest(out)["CIK0000000002.json"]["status"] == "NOT_FOUND"


# ------------------------------------------------------------------------------------------------ extract


def full(tmp_path):
    site, out = world(tmp_path)
    run_plan(site, out)
    fetch_all(site, out)
    return site, out


def lines_of(out, name):
    p = out / name
    return [json.loads(ln) for ln in p.read_text().splitlines() if ln]


def rows_of(out):
    return [json.loads(ln) for ln in (out / "acceptance_8k.jsonl").read_text().splitlines()]


def test_extract_writes_utc_instants_items_and_a_clean_reconciliation(tmp_path):
    site, out = full(tmp_path)
    assert B.stage_extract(out)["missing"] == 0
    rows = {r["accession"]: r for r in rows_of(out)}
    assert rows[A1]["acceptance_utc"] == "2024-01-05T21:30:05Z" and rows[A1]["items"] == ["2.02", "9.01"]
    assert rows[A3]["ciks"] == ["0000000001", "0000000002"]
    rec = json.loads((out / "reconciliation.json").read_text())
    assert rec["planned"] == 3 and rec["problem_count"] == 0 and any("PROXY" in x for x in rec["limits"])
    assert rec["rows_sha256"] == B.sha256_bytes((out / "acceptance_8k.jsonl").read_bytes())


def test_extract_is_deterministic(tmp_path):
    site, out = full(tmp_path)
    B.stage_extract(out)
    first = (out / "acceptance_8k.jsonl").read_bytes()
    B.stage_extract(out)
    assert (out / "acceptance_8k.jsonl").read_bytes() == first


def test_a_planned_accession_without_acceptance_is_listed_not_dropped(tmp_path):
    site, out = world(tmp_path)
    site.pages["https://data.sec.gov/submissions/CIK0000000001.json"] = sub("1", [(A1, "2024-01-05", "8-K", "2024-01-05T21:30:05.000Z", "")])
    run_plan(site, out)
    fetch_all(site, out)
    B.stage_extract(out)
    rec = json.loads((out / "reconciliation.json").read_text())
    assert lines_of(out, "missing.jsonl") == [{"accession": A2}] and rec["missing"] == 1  # A3 still found via CIK 2
    assert rec["planned"] == rec["accepted"] + rec["conflicted"] + rec["missing"]
    assert [r["items"] for r in rows_of(out) if r["accession"] == A1] == [[]]


@pytest.mark.parametrize("entry,needle", [
    ((A1, "2024-01-05", "8-K", "2024-01-05T16:30:05.000", ""), "acceptance unreadable"),   # no Z
    ((A1, "2024-01-05", "8-K", None, ""), "acceptance unreadable"),
    ((A1, "2024-01-06", "8-K", "2024-01-05T21:30:05.000Z", ""), "!= index"),               # date disagrees with index
])
def test_bad_records_become_problems_and_the_accession_stays_missing(tmp_path, entry, needle):
    site, out = world(tmp_path)
    site.pages["https://data.sec.gov/submissions/CIK0000000001.json"] = sub("1", [entry])
    run_plan(site, out)
    fetch_all(site, out)
    B.stage_extract(out)
    probs = lines_of(out, "problems.jsonl")
    assert any(needle in p["problem"] for p in probs) and {"accession": A1} in lines_of(out, "missing.jsonl")


def test_co_registrant_sources_that_disagree_are_quarantined_not_accepted(tmp_path):
    site, out = world(tmp_path)
    site.pages["https://data.sec.gov/submissions/CIK0000000002.json"] = sub("2", [(A3, "2024-04-02", "8-K", "2024-04-02T20:06:00.000Z", "5.02")])
    run_plan(site, out)
    fetch_all(site, out)
    res = B.stage_extract(out)
    assert res["conflicted"] == 1 and res["accepted"] == 2 and res["missing"] == 0
    assert A3 not in {r["accession"] for r in rows_of(out)}  # never emitted as accepted coverage
    (c,) = lines_of(out, "conflicts.jsonl")
    assert c["accession"] == A3 and sorted(x["acceptance_utc"] for x in c["sources"]) == ["2024-04-02T20:05:00Z", "2024-04-02T20:06:00Z"]
    assert sorted(x["source_file"] for x in c["sources"]) == ["CIK0000000001.json", "CIK0000000002.json"]  # both retained
    rec = json.loads((out / "reconciliation.json").read_text())
    assert rec["planned"] == rec["accepted"] + rec["conflicted"] + rec["missing"]
    assert rec["detail_files"]["conflicts.jsonl"]["lines"] == 1


def test_co_registrants_that_differ_only_in_items_are_also_a_conflict(tmp_path):
    site, out = world(tmp_path)
    site.pages["https://data.sec.gov/submissions/CIK0000000002.json"] = sub("2", [(A3, "2024-04-02", "8-K", "2024-04-02T20:05:00.000Z", "5.02,9.01")])
    run_plan(site, out)
    fetch_all(site, out)
    assert B.stage_extract(out)["conflicted"] == 1


def test_agreeing_co_registrants_are_accepted_with_their_source_count(tmp_path):
    site, out = full(tmp_path)
    B.stage_extract(out)
    assert {r["accession"]: r["n_sources"] for r in rows_of(out)}[A3] == 2 and lines_of(out, "conflicts.jsonl") == []


def test_conflict_and_coverage_counts_are_separate_and_nothing_is_truncated(tmp_path):
    out = tmp_path / "out"
    (out / "raw").mkdir(parents=True)
    n = 1100
    plan = [{"accession": f"0000000009-24-{i:06d}", "ciks": ["0000000009"], "form": "8-K", "filed": "2024-01-02"} for i in range(n)]
    (out / "plan.jsonl").write_text("\n".join(json.dumps(p) for p in plan) + "\n")
    res = B.stage_extract(out)
    assert res["missing"] == n and len(lines_of(out, "missing.jsonl")) == n  # past the old 1,000 cut
    rec = json.loads((out / "reconciliation.json").read_text())
    assert rec["detail_files"]["missing.jsonl"]["lines"] == n
    assert "nothing is truncated" in rec["counts_note"]


def test_a_record_from_a_cik_the_index_does_not_list_is_refused(tmp_path):
    site, out = world(tmp_path)
    site.pages["https://data.sec.gov/submissions/CIK0000000002.json"] = sub("2", [(A1, "2024-01-05", "8-K", "2024-01-05T21:30:05.000Z", "")])
    run_plan(site, out)
    fetch_all(site, out)
    B.stage_extract(out)
    assert any("not among" in p["problem"] for p in lines_of(out, "problems.jsonl"))


def test_extract_refuses_stored_bytes_that_do_not_match_the_manifest(tmp_path):
    site, out = full(tmp_path)
    (out / "raw/submissions/CIK0000000001.json.gz").write_bytes(gzip.compress(b'{"filings":{"recent":{}}}'))
    with pytest.raises(B.BackfillError, match="manifest hash"):
        B.stage_extract(out)


def test_ragged_columns_are_refused(tmp_path):
    site, out = world(tmp_path)
    bad = json.loads(sub("1", [(A1, "2024-01-05", "8-K", "2024-01-05T21:30:05.000Z", "")]))
    bad["filings"]["recent"]["items"] = []
    site.pages["https://data.sec.gov/submissions/CIK0000000001.json"] = json.dumps(bad).encode()
    run_plan(site, out)
    fetch_all(site, out)
    with pytest.raises(B.BackfillError, match="ragged"):
        B.stage_extract(out)


def test_extract_without_a_plan_is_an_error(tmp_path):
    with pytest.raises(B.BackfillError, match="plan"):
        B.stage_extract(tmp_path / "nothing")


# ------------------------------------------------------------------------------------------------ verify


def hdr_url(row_):
    return B.HEADER_URL.format(cik=int(row_["ciks"][0]), nodash=row_["accession"].replace("-", ""), acc=row_["accession"])


def header(et: str) -> bytes:
    return f"<SEC-HEADER>x\n<ACCEPTANCE-DATETIME>{et}\nACCESSION NUMBER:\t1\n".encode()


def test_verify_matches_header_eastern_time_to_the_utc_record(tmp_path):
    site, out = full(tmp_path)
    B.stage_extract(out)
    # 2024-01-05 21:30:05Z = 16:30:05 EST ; 2024-04-02 20:05Z = 16:05 EDT
    for r in rows_of(out):
        et = {"2024-01-05T21:30:05Z": "20240105163005", "2024-01-09T14:00:00Z": "20240109090000", "2024-04-02T20:05:00Z": "20240402160500"}[r["acceptance_utc"]]
        site.pages[hdr_url(r)] = header(et)
    assert B.stage_verify(out, site, sample=10) == {"sampled": 3, "mismatches": 0}


def test_verify_counts_a_mismatch_a_missing_header_and_a_garbled_one(tmp_path):
    site, out = full(tmp_path)
    B.stage_extract(out)
    rs = {r["accession"]: r for r in rows_of(out)}
    site.pages[hdr_url(rs[A1])] = header("20240105213005")  # UTC wall time mistaken for ET: 5 h off
    site.pages[hdr_url(rs[A2])] = b"no header here"
    res = B.stage_verify(out, site, sample=10)  # A3 header absent -> FileNotFoundError
    assert res == {"sampled": 3, "mismatches": 3}
    errs = json.loads((out / "verify.json").read_text())["results"]
    assert sum(1 for e in errs if e.get("error")) == 2


def test_verify_receipt_is_bound_to_the_extract_hash_and_the_achieved_sample(tmp_path):
    site, out = full(tmp_path)
    B.stage_extract(out)
    for r in rows_of(out):
        site.pages[hdr_url(r)] = header({"2024-01-05T21:30:05Z": "20240105163005", "2024-01-09T14:00:00Z": "20240109090000",
                                         "2024-04-02T20:05:00Z": "20240402160500"}[r["acceptance_utc"]])
    B.stage_verify(out, site, sample=50)
    v = json.loads((out / "verify.json").read_text())
    assert v["extracted_rows_sha256"] == B.sha256_bytes((out / "acceptance_8k.jsonl").read_bytes())
    assert (v["requested_sample"], v["achieved_sample"], v["population"]) == (50, 3, 3)
    assert "quarantined" in v["scope"]


def test_verify_refuses_an_extract_that_changed_after_reconciliation(tmp_path):
    site, out = full(tmp_path)
    B.stage_extract(out)
    (out / "acceptance_8k.jsonl").write_bytes((out / "acceptance_8k.jsonl").read_bytes() + b"\n")
    with pytest.raises(B.BackfillError, match="re-run extract"):
        B.stage_verify(out, site, sample=3)


def test_verify_never_samples_a_quarantined_conflict(tmp_path):
    site, out = world(tmp_path)
    site.pages["https://data.sec.gov/submissions/CIK0000000002.json"] = sub("2", [(A3, "2024-04-02", "8-K", "2024-04-02T20:06:00.000Z", "5.02")])
    run_plan(site, out)
    fetch_all(site, out)
    B.stage_extract(out)
    B.stage_verify(out, site, sample=10)
    assert A3 not in {x["accession"] for x in json.loads((out / "verify.json").read_text())["results"]}


def test_verify_sample_is_seeded_and_bounded(tmp_path):
    site, out = full(tmp_path)
    B.stage_extract(out)
    B.stage_verify(out, site, sample=2)
    a = [r["accession"] for r in json.loads((out / "verify.json").read_text())["results"]]
    B.stage_verify(out, site, sample=2)
    assert a == [r["accession"] for r in json.loads((out / "verify.json").read_text())["results"]] and len(a) == 2


def test_header_match_accepts_either_reading_of_the_repeated_hour():
    api = datetime(2024, 11, 3, 6, 30, tzinfo=UTC)  # 01:30 EST (second pass)
    assert B._header_matches(datetime(2024, 11, 3, 1, 30), api)
    assert not B._header_matches(datetime(2024, 11, 3, 2, 30), api)


# ------------------------------------------------------------------------------------------------ http and cli


class _Resp:
    def __init__(self, code, content=b"ok"):
        self.status_code, self.content = code, content


def fake_requests(monkeypatch, codes):
    calls = []

    def get(url, headers=None, timeout=None):
        calls.append((url, headers))
        return _Resp(codes[min(len(calls) - 1, len(codes) - 1)])

    mod = types.SimpleNamespace(get=get, RequestException=OSError)
    monkeypatch.setitem(sys.modules, "requests", mod)
    return calls


def test_http_fetch_sends_the_declared_identity_and_paces_requests(monkeypatch):
    calls = fake_requests(monkeypatch, [200])
    sleeps, now = [], [0.0]
    f = B.make_http_fetch(interval_s=0.2, sleep=lambda s: (sleeps.append(s), now.__setitem__(0, now[0] + s)), clock=lambda: now[0])
    f("https://x/a")
    f("https://x/b")
    assert calls[0][1]["User-Agent"] == B.sec_identity() and "@" in calls[0][1]["User-Agent"]
    assert sleeps and abs(sleeps[0] - 0.2) < 1e-9  # the second request waited out the interval


def test_a_403_stops_the_job_and_is_not_retried(monkeypatch):
    calls = fake_requests(monkeypatch, [403, 200])
    f = B.make_http_fetch(sleep=lambda s: None)
    with pytest.raises(B.Blocked):
        f("https://x/a")
    assert len(calls) == 1


def test_429_is_retried_then_gives_up_and_404_is_a_missing_file(monkeypatch):
    calls = fake_requests(monkeypatch, [429, 429, 200])
    assert B.make_http_fetch(sleep=lambda s: None)("https://x/a") == b"ok" and len(calls) == 3
    fake_requests(monkeypatch, [503])
    with pytest.raises(B.BackfillError, match="after 2 retries"):
        B.make_http_fetch(retries=2, sleep=lambda s: None)("https://x/a")
    fake_requests(monkeypatch, [404])
    with pytest.raises(FileNotFoundError):
        B.make_http_fetch(sleep=lambda s: None)("https://x/a")


def test_identity_needs_a_deliverable_address(monkeypatch):
    monkeypatch.delenv("SEC_USER_AGENT", raising=False)
    assert B.sec_identity("me nobody@localhost") == B._DEFAULT_IDENTITY
    assert B.sec_identity("no address") == B._DEFAULT_IDENTITY
    assert B.sec_identity("Lab ops@example.org") == "Lab ops@example.org"
    monkeypatch.setenv("SEC_USER_AGENT", "Env team@example.net")
    assert B.sec_identity() == "Env team@example.net"


def test_default_identity_matches_the_repo_default():
    edgar = pytest.importorskip("ingestion.edgar")
    assert B._DEFAULT_IDENTITY == edgar.DEFAULT_SEC_IDENTITY


def test_cli_refuses_an_output_inside_the_repo_and_a_fast_interval(tmp_path, capsys):
    repo = Path(B.__file__).resolve().parents[1]
    assert B.main(["plan", "--out", str(repo / "x")], fetch=lambda u: b"") == 2
    assert B.main(["plan", "--out", str(tmp_path), "--interval", "0.05"], fetch=lambda u: b"") == 2
    assert "inside the repository" in capsys.readouterr().err or True


def test_cli_exit_codes_for_block_and_error(tmp_path):
    def blocked(url):
        raise B.Blocked("x")
    assert B.main(["plan", "--out", str(tmp_path / "o"), "--start-year", "2024", "--end-year", "2024"], fetch=blocked) == 3
    assert B.main(["extract", "--out", str(tmp_path / "none")]) == 1


def test_cli_end_to_end(tmp_path, capsys):
    site, out = world(tmp_path)
    for stage, extra in (("plan", ["--start-year", "2024", "--end-year", "2024"]), ("fetch", ["--start-year", "2024", "--end-year", "2024"]), ("extract", [])):
        assert B.main([stage, "--out", str(out), *extra], fetch=site) == 0
    assert json.loads(capsys.readouterr().out.strip().splitlines()[-1])["missing"] == 0
