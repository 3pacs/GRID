"""The venue-history load's pure parts (GRID #1129; ``ingestion/d1_forward/venue_history.py``): the submissions
parser, the choice of filings, and the version it writes under. No database and no network.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

from analysis import d1_forward_universe as FU
from analysis import d1_listing_venue as LV
from analysis import d1_visibility as V
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import venue_history as VH
from tests.d1_forward_support import FakeSEC, index_headers


def _f(acc: str, form: str, y: int, m: int, d: int, h: int = 15) -> dict:
    return {"accession": acc, "form": form, "accepted": datetime(y, m, d, h, tzinfo=UTC)}


HISTORY = [
    _f("a01", "8-A12B", 2009, 3, 2),
    _f("a02", "10-K", 2009, 3, 20),      # before ANNUAL_FROM: not read
    _f("a03", "10-K", 2010, 3, 22),      # the stretch's first 10-K
    _f("a04", "10-K/A", 2010, 4, 1),     # an amendment the rule never reads
    _f("a05", "10-K", 2011, 3, 21),
    _f("a06", "8-K", 2018, 5, 1),        # before COVER_FROM: not read
    _f("a07", "8-K", 2019, 6, 3),        # the stretch's first 8-K
    _f("a08", "8-K/A", 2019, 6, 10),
    _f("a09", "8-K", 2019, 8, 1),
    _f("a10", "25-NSE", 2021, 2, 1),     # opens a new stretch
    _f("a11", "8-K", 2021, 2, 5),        # its first 8-K
    _f("a12", "10-KT", 2021, 9, 1),      # its first annual
    _f("a13", "15-12B", 2022, 1, 3),
    _f("a14", "8-K", 2026, 12, 10),      # the collector's (after --until)
    _f("a15", "8-A12B", 2026, 12, 11),
]
UNTIL = date(2026, 12, 9)


def test_the_load_takes_every_listing_filing_and_each_stretchs_first_covers() -> None:
    got = [f["accession"] for f in VH.select(HISTORY, UNTIL)]
    assert got == ["a01", "a03", "a07", "a10", "a11", "a12", "a13"]


def test_the_choice_is_what_venue_evidence_reads_from_the_stored_rows() -> None:
    # the universe run reads covers by cover_candidates over the stored rows: the loaded rows must give the same
    picked = VH.select(HISTORY, UNTIL)
    stored = [{"form": f["form"], "acceptance_utc": f["accepted"], "accession": f["accession"],
               "cover_12b": {"rule": LV.RULE_VERSION, "kind": "NONE", "exchanges": [], "reason": ""}} for f in picked]
    read = {e.accession for e in FU.venue_evidence(stored)}
    assert read == {f["accession"] for f in picked}


@pytest.mark.parametrize("cut", [date(2010, 1, 1), date(2019, 6, 4), date(2021, 2, 2), date(2021, 3, 1),
                                 date(2026, 12, 12)])
def test_the_choice_is_prefix_stable_so_the_collector_continues_it(cut: date) -> None:
    whole = VH.select(HISTORY, date(2027, 1, 1))
    assert VH.select(HISTORY, cut) == [f for f in whole if f["accepted"] < VH.until_instant(cut)]


def test_the_cut_is_midnight_new_york_time() -> None:
    late = [_f("x1", "8-A12B", 2026, 12, 9, 4), _f("x2", "8-A12B", 2026, 12, 9, 5)]  # 23:00 and 00:00 ET
    assert [f["accession"] for f in VH.select(late, UNTIL)] == ["x1"]


def test_a_filing_listed_twice_is_chosen_once() -> None:
    assert len(VH.select([HISTORY[0], HISTORY[0]], UNTIL)) == 1


def _page(rows: list[tuple[str, str, str]]) -> dict:
    return {"accessionNumber": [r[0] for r in rows], "form": [r[1] for r in rows],
            "acceptanceDateTime": [r[2] for r in rows], "filingDate": ["x"] * len(rows)}


def test_the_submissions_history_reads_every_page() -> None:
    cik = "0000999001"
    top = {"cik": "999001", "filings": {"recent": _page([("0000999001-21-000002", "8-K", "2021-02-05T15:00:00.000Z")]),
                                        "files": [{"name": "CIK0000999001-submissions-001.json"}]}}
    old = _page([("0000999001-09-000001", "8-A12B", "2009-03-02T21:01:02.000Z")])
    sec = FakeSEC({VH.SUBMISSIONS_URL.format(name=f"CIK{cik}.json"): json.dumps(top).encode(),
                   VH.SUBMISSIONS_URL.format(name="CIK0000999001-submissions-001.json"): json.dumps(old).encode()})
    got = VH.submissions(sec, cik)
    assert [(f["accession"], f["form"], f["primary_document"]) for f in got] == [
        ("0000999001-21-000002", "8-K", ""), ("0000999001-09-000001", "8-A12B", "")]
    assert got[1]["accepted"] == datetime(2009, 3, 2, 21, 1, 2, tzinfo=UTC)
    assert all(u.startswith("https://data.sec.gov/submissions/") for u in sec.asked)


@pytest.mark.parametrize("page", [
    {"accessionNumber": ["a"], "form": [], "acceptanceDateTime": ["2021-02-05T15:00:00.000Z"]},
    {"accessionNumber": ["a"], "form": ["8-K"], "acceptanceDateTime": ["2021-02-05T15:00:00.000Z"],
     "primaryDocument": []},
    {"accessionNumber": ["a"], "form": ["8-K"], "acceptanceDateTime": ["2021-02-05 15:00:00"]},
])
def test_a_malformed_submissions_page_is_refused(page: dict) -> None:
    with pytest.raises(ValueError):
        VH._block(page)


def test_it_is_a_fourth_producer_never_the_collectors_version() -> None:
    assert VH.PRODUCER_VERSION == "d1-venue-history-v2" != EC.PRODUCER_VERSION
    assert VH.PRODUCER not in ("edgar_collector", "price_capture", "universe_run")
    assert VH.STORE == EC.STORE == "d1_edgar_filings"
    assert set(EC.CODE) <= set(VH.CODE)  # every row is the collector's code's row
    assert {"ingestion/d1_forward/venue_history.py", "ingestion/d1_forward/reader.py",
            "ingestion/d1_forward/price_capture.py", "intelligence/people_events_pipeline/rules.py"} <= set(VH.CODE)
    assert VH.COMPANY_LIST_WRITER == "d1-price-capture-v1"
    assert VH.LISTING_FORMS == frozenset((*LV.REG_FORMS, *LV.REM_FORMS, *LV.BREAK_FORMS))


@pytest.mark.parametrize(("v", "want"), [(999001, "0000999001"), ("999001", "0000999001"), ("0", None),
                                         ("abc", None), ("12345678901", None), (None, None)])
def test_a_cik_is_ten_digits(v, want) -> None:
    assert VH.cik10(v) == want


def test_the_command_refuses_a_limit_below_one(tmp_path) -> None:
    with pytest.raises(SystemExit):
        VH.main(["load", "--company-list", "2026-12-09", "--until", "2026-12-09", "--limit", "0"], root=tmp_path,
                engine=object(), read=object(), fetch=lambda u: b"")


def test_the_until_instant() -> None:
    assert VH.until_instant(date(2026, 7, 1)) == datetime(2026, 7, 1, 4, tzinfo=UTC)
    assert VH.until_instant(date(2026, 12, 1)) - VH.until_instant(date(2026, 11, 30)) == timedelta(days=1)


def test_same_instant_filings_order_by_accession_so_the_order_is_pinned() -> None:
    # two date-only filings of one CIK on one day: an 8-A12B and a Form 25. cover_candidates and the universe run
    # read them in (instant, accession) order, so the lower accession is first, whatever order EDGAR lists them in
    day = datetime(1998, 6, 30, 4, tzinfo=UTC)  # 00:00 New York time
    reg = {"accession": "0000000001-98-000001", "form": "8-A12B", "accepted": day}
    rem = {"accession": "0000000002-98-000002", "form": "25", "accepted": day}
    for history in ([reg, rem], [rem, reg]):
        assert [f["form"] for f in VH.select(history, UNTIL)] == ["8-A12B", "25"]
    rows = [{"form": f["form"], "acceptance_utc": f["accepted"], "accession": f["accession"],
             "cover_12b": {"rule": LV.RULE_VERSION, "kind": k, "exchanges": ["NYSE"], "reason": ""}}
            for f, k in ((rem, "REM"), (reg, "REG"))]
    got = sorted(rows, key=lambda r: r["accession"])  # the universe run reads rows in accession order
    assert [e.kind for e in FU.venue_evidence(got)] == ["REG", "REM"]


# --------------------------------------------------------------------------------- the header path, on real pages

FIX = Path(__file__).parent / "fixtures" / "d1_venue_history"
MANIFEST = json.loads((FIX / "manifest.json").read_text(encoding="utf-8"))
NOW = datetime(2026, 12, 15, tzinfo=UTC)


def _real_sec() -> FakeSEC:
    """The pages exactly as EDGAR served them on the manifest's date; a 404 is a page left out."""
    pages = {}
    for p in MANIFEST["pages"]:
        if p["status"] == 200:
            raw = (FIX / p["file"]).read_bytes()
            assert hashlib.sha256(raw).hexdigest() == p["sha256"]
            pages[p["url"]] = raw
    return FakeSEC(pages)


def _sub(acc: str) -> dict:
    return MANIFEST["submissions"][acc]


def test_the_fixtures_include_real_index_headers_404s() -> None:
    missing = [p["url"] for p in MANIFEST["pages"] if p["status"] == 404]
    assert len(missing) == 3 and all(u.endswith("-index-headers.html") for u in missing)
    sec = _real_sec()
    for u in missing:
        with pytest.raises(FileNotFoundError):
            sec(u)


def test_where_both_pages_exist_the_two_paths_write_the_same_row() -> None:
    # design §9: two versions never write one header differently. A real 2019 8-K with two filers.
    acc, cik = "0000354707-19-000066", "0000354707"
    a = EC.fetch_filing(_real_sec(), acc, cik, lambda: NOW).row
    g = VH.fetch_from_header(_real_sec(), acc, cik, _sub(acc)["primaryDocument"], lambda: NOW)
    b = g.fetched.row
    for k in V.CONTENT_COLUMNS["d1_edgar_filings"]:
        assert a[k] == b[k], k
    assert V.row_sha256("d1_edgar_filings", a) == V.row_sha256("d1_edgar_filings", b)
    assert b["filer_sic"] == {"0000046207": "4911", "0000354707": "4911"}
    # the basis is the page actually fetched
    assert a["source_url"].endswith("-index-headers.html") and b["source_url"].endswith(".hdr.sgml")
    hdr, doc = (FIX / f"{acc}.hdr.sgml").read_bytes(), (FIX / "heiheform8-k05x7x19.htm").read_bytes()
    assert b["body_sha256"] == hashlib.sha256(hdr + doc).hexdigest() and not g.date_only


def test_a_2003_filing_with_no_index_headers_page_is_read_from_its_header() -> None:
    acc, cik = "0001021408-03-007250", "0000354707"
    g = VH.fetch_venue_filing(_real_sec(), acc, cik, _sub(acc)["primaryDocument"], lambda: NOW)
    r = g.fetched.row
    assert (g.basis, g.date_only, r["form"]) == (VH.HEADER, False, "8-A12B/A")
    assert r["acceptance_utc"] == VH._accepted(_sub(acc)["acceptanceDateTime"])  # the submissions instant
    assert r["cover_12b"]["rule"] == LV.RULE_VERSION
    doc = (FIX / "d8a12ba.htm").read_bytes()
    assert r["cover_12b"] == EC.venue_reading("8-A12B/A", r["acceptance_utc"], doc, "OK")


def test_a_1997_filing_is_date_only_at_midnight_new_york_time_of_its_filing_date() -> None:
    acc, cik = "0000898430-97-000294", "0000354707"
    sec = _real_sec()
    g = VH.fetch_venue_filing(sec, acc, cik, _sub(acc)["primaryDocument"], lambda: NOW)
    r = g.fetched.row
    assert (g.basis, g.date_only) == (VH.HEADER, True)
    assert r["acceptance_utc"] == datetime(1997, 1, 31, 5, tzinfo=UTC)  # 00:00 EST, FILING-DATE 19970131
    assert r["acceptance_utc"] == VH._accepted(_sub(acc)["acceptanceDateTime"])  # what submissions gives
    assert r["filer_ciks"] == ["0000354707", "0001029528", "0001029534"]
    assert sec.asked[-1].endswith(f"{acc}.txt")  # no primary document named: the full submission is read
    assert r["cover_12b"] == EC.venue_reading("8-A12B", r["acceptance_utc"], (FIX / f"{acc}.txt").read_bytes(), "OK")


def test_the_2014_header_of_a_page_edgar_does_not_serve_parses() -> None:
    h = VH.parse_hdr_sgml((FIX / "0001193125-14-106388.hdr.sgml").read_bytes(), "0001193125-14-106388")
    assert not h.date_only and h.header.form == "10-K" and h.header.filer_sic == {"0000031235": "3861"}
    assert h.header.acceptance_utc == VH._accepted(_sub("0001193125-14-106388")["acceptanceDateTime"])


def _hdr(accession: str, *, accepted: str | None = "20030508151229", days: tuple[str, ...] = ("20030508",),
         blocks: str = "<FILER>\n<COMPANY-DATA>\n<CIK>0000999001\n<ASSIGNED-SIC>4911\n</COMPANY-DATA>\n</FILER>\n") -> bytes:
    lines = [f"<SEC-HEADER>{accession}.hdr.sgml : 20030508"]
    if accepted is not None:
        lines.append(f"<ACCEPTANCE-DATETIME>{accepted}")
    lines += [f"<ACCESSION-NUMBER>{accession}", "<TYPE>8-A12B", *(f"<FILING-DATE>{d}" for d in days)]
    return ("\n".join(lines) + "\n" + blocks + "</SEC-HEADER>\n").encode()


def test_only_a_header_without_an_acceptance_instant_is_date_only() -> None:
    acc = "0000999001-03-000001"
    assert VH.parse_hdr_sgml(_hdr(acc, accepted="20030508000000"), acc).date_only is False  # a timed midnight
    assert VH.parse_hdr_sgml(_hdr(acc, accepted=None), acc).date_only is True


def test_a_timed_filing_at_midnight_through_index_headers_is_never_date_only() -> None:
    acc, cik = "0000999001-26-000001", "0000999001"
    t = datetime(2026, 3, 2, 0, 0, 0)  # exactly 00:00:00 New York time, but a real acceptance instant
    base = f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc.replace('-', '')}/"
    sec = FakeSEC({base + f"{acc}-index-headers.html": index_headers(acc, "15-12B", t, filers=[(cik, "A", "[4911]")])})
    g = VH.fetch_venue_filing(sec, acc, cik, "", lambda: NOW)
    assert (g.basis, g.date_only) == (VH.INDEX_HEADERS, False)
    assert g.fetched.row["acceptance_utc"] == datetime(2026, 3, 2, 5, tzinfo=UTC)


@pytest.mark.parametrize(("page", "why"), [
    (_hdr("0000999001-03-000001", accepted=None, days=()), "FILING-DATE"),
    (_hdr("0000999001-03-000001", accepted=None, days=("20030508", "20030509")), "FILING-DATE"),
    (_hdr("0000999001-03-000001", accepted=None, days=("2003-05-08",)), "FILING-DATE"),
    (_hdr("0000999002-03-000001"), "not accession"),
    (_hdr("0000999001-03-000001", blocks=""), "no filer CIK"),
    (_hdr("0000999001-03-000001", blocks="<FILER>\n<CIK>0000999001\n<ASSIGNED-SIC>4911\n</FILER>\n"
                                         "<SUBJECT-COMPANY>\n<CIK>0000999001\n<ASSIGNED-SIC>2834\n</SUBJECT-COMPANY>\n"),
     "two SIC codes"),
    (b"<html>no header</html>", "no SGML header"),
])
def test_a_header_the_rule_cannot_read_is_refused(page: bytes, why: str) -> None:
    with pytest.raises(EC.HeaderError, match=why):
        VH.parse_hdr_sgml(page, "0000999001-03-000001")


@pytest.mark.parametrize(("assigned", "want"), [("<ASSIGNED-SIC>4911\n", "4911"), ("<ASSIGNED-SIC>100\n", "0100"),
                                                ("", None), ("<ASSIGNED-SIC>\n", None), ("<ASSIGNED-SIC>12345\n", None)])
def test_filer_sic_is_assigned_sic_read_by_the_collectors_rule(assigned: str, want: str | None) -> None:
    acc = "0000999001-03-000001"
    page = _hdr(acc, blocks=f"<FILER>\n<COMPANY-DATA>\n<CIK>0000999001\n{assigned}</COMPANY-DATA>\n</FILER>\n")
    got = VH.parse_hdr_sgml(page, acc).header.filer_sic
    assert got == {"0000999001": want}
    assert want == EC.sic_code(f"x [{assigned.removeprefix('<ASSIGNED-SIC>').strip()}]")  # the text line's rule


@pytest.mark.parametrize("doc", ["sub/dir.htm", "../x.htm", "a b.htm"])
def test_a_primary_document_that_is_not_a_plain_file_name_is_refused(doc: str) -> None:
    acc, cik = "0001021408-03-007250", "0000354707"
    with pytest.raises(EC.HeaderError, match="plain file name"):
        VH.fetch_from_header(_real_sec(), acc, cik, doc, lambda: NOW)


def test_a_paper_filing_is_read_as_paper_and_fetches_no_document() -> None:
    acc, cik = "0001021408-03-007250", "0000354707"
    sec = _real_sec()
    g = VH.fetch_from_header(sec, acc, cik, "0001021408-03-007250.paper", lambda: NOW)
    assert g.fetched.document_status == "PAPER" and sec.asked == [g.fetched.row["source_url"]]
