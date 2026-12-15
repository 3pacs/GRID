"""The forward EDGAR 8-K collector, pure parts (GRID #1129): feed, header, venue reading, daily index, run record,
and the counting rulings (a), (b) and (c) of ``analysis/d1_forward_rules.py``. No network, no database."""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timedelta
from types import SimpleNamespace

import pytest

from analysis import d1_forward_rules as R
from analysis import d1_selection as S
from analysis import d1_visibility as V
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import store as ST
from tests.d1_forward_support import (
    COVER_8K_NYSE,
    FORM25_NYSE,
    FakeSEC,
    daily_index,
    feed_entry,
    feed_page,
    index_headers,
    utc,
)

ACC = "0000999001-27-000010"
ACC2 = "0000999002-27-000020"


def _8k(acc: str = ACC, **kw) -> bytes:
    args = {"filers": [("0000999001", "ALPHA CORP", "[4412]"), ("0000999003", "ALPHA SUB LLC", None)],
            "items": ["2.02", "9.01"], "documents": [("8-K", 1, "alpha8k.htm"), ("EX-99.1", 2, "ex991.htm")]}
    args.update(kw)
    return index_headers(acc, "8-K", datetime(2027, 3, 1, 16, 5, 30), **args)


# ---------------------------------------------------------------------------------------------- the feed


def test_feed_entries_read_whole_and_a_broken_entry_refuses_the_page() -> None:
    page = feed_page([feed_entry(ACC, "8-K", "0000999001", "ALPHA &amp; CO", datetime(2027, 3, 1, 16, 5)),
                      feed_entry(ACC, "8-K", "0000999003", "ALPHA SUB", datetime(2027, 3, 1, 16, 5), "Filer"),
                      feed_entry(ACC2, "25-NSE", "0000999002", "BETA", datetime(2027, 3, 1, 9, 1), "Subject")])
    got = EC.parse_feed(page)
    assert [(e.accession, e.form, e.cik) for e in got] == [(ACC, "8-K", "0000999001"), (ACC, "8-K", "0000999003"),
                                                         (ACC2, "25-NSE", "0000999002")]
    assert got[0].updated == utc(2027, 3, 1, 21, 5)  # EST, UTC-5
    broken = page.replace(b"<updated>2027-03-01T16:05", b"<upd>2027-03-01T16:05", 1)
    with pytest.raises(EC.HeaderError):
        EC.parse_feed(broken)


def _pages(times: list[datetime], per: int = 3) -> FakeSEC:
    entries = [feed_entry(f"0000999{i:03d}-27-{i:06d}", "8-K", f"0000999{i:03d}", "X", t) for i, t in enumerate(times)]
    pages = {}
    for n in range(0, len(entries) + 1, per):
        pages[EC.FEED_URL.format(start=n, count=per)] = feed_page(entries[n:n + per])
    return FakeSEC(pages)


def test_a_poll_reads_back_past_the_mark_and_is_gap_free_only_if_it_reached_it() -> None:
    times = [datetime(2027, 3, 1, 17, 0) - timedelta(minutes=20 * i) for i in range(12)]  # newest first, ET
    sec = _pages(times)
    mark = datetime(2027, 3, 1, 14, 0, tzinfo=EC.ET)  # entry 9 is 14:00
    entries, cov = EC.read_feed(sec, mark, count=3)
    assert cov.continuous and cov.oldest <= mark and cov.pages == 5  # read to the feed's end: its floor is older
    # a recent mark: paging stops at the page that reaches the mark less OVERLAP (16:20 - 2 h = 14:20, page 3)
    sec = _pages(times)
    entries, cov = EC.read_feed(sec, datetime(2027, 3, 1, 16, 20, tzinfo=EC.ET), count=3)
    assert cov.continuous and cov.pages == 3 and len(sec.asked) == 3
    assert min(e.updated for e in entries) == datetime(2027, 3, 1, 14, 20, tzinfo=EC.ET)
    # a mark older than the whole feed: the feed ends first, a gap
    _, cov = EC.read_feed(_pages(times), datetime(2027, 2, 27, 12, 0, tzinfo=EC.ET), count=3)
    assert not cov.continuous and "ended" in cov.reason
    # a page limit before the mark: a gap
    _, cov = EC.read_feed(_pages(times), datetime(2027, 2, 27, 12, 0, tzinfo=EC.ET), count=3, max_pages=2)
    assert not cov.continuous and "2 pages" in cov.reason and cov.pages == 2
    # no earlier poll: coverage cannot be shown
    _, cov = EC.read_feed(_pages(times), None, count=3)
    assert not cov.continuous and "no earlier poll" in cov.reason


# ---------------------------------------------------------------------------------------------- the header


def test_header_reads_acceptance_items_filers_and_each_filers_own_sic() -> None:
    h = EC.parse_index_headers(_8k(), ACC)
    assert h.form == "8-K" and h.items == ("2.02", "9.01")
    assert h.acceptance_utc == utc(2027, 3, 1, 21, 5, 30)
    assert h.filer_ciks == ("0000999001", "0000999003")
    assert h.filer_sic == {"0000999001": "4412", "0000999003": None}  # no SIC line: null
    assert h.primary().filename == "alpha8k.htm"


def test_acceptance_is_new_york_wall_time_in_summer_too() -> None:
    raw = index_headers(ACC, "8-K", datetime(2027, 7, 1, 9, 30), filers=[("0000999001", "A", "[3571]")])
    assert EC.parse_index_headers(raw, ACC).acceptance_utc == utc(2027, 7, 1, 13, 30)


@pytest.mark.parametrize(("line", "code"), [("[4412]", "4412"), ("[123]", "0123"), ("[0000]", "0000"),
                                            ("[12345]", None), ("[]", None), ("NO CODE", None), (None, None)])
def test_sic_code_is_the_bracketed_one_to_four_digits_zero_padded(line, code) -> None:
    assert EC.sic_code(None if line is None else f"SERVICES-PREPACKAGED SOFTWARE {line}") == code


def test_subject_company_is_a_filer_and_filed_by_is_not() -> None:
    raw = index_headers(ACC2, "25-NSE", datetime(2027, 3, 1, 9, 1), subjects=[("0000999002", "BETA", "[2834]")],
                        filed_by=[("0000876543", "AN EXCHANGE", None)], documents=[("25-NSE", 1, "primary_doc.xml")])
    h = EC.parse_index_headers(raw, ACC2)
    assert h.filer_ciks == ("0000999002",) and h.filer_sic == {"0000999002": "2834"} and h.items is None


@pytest.mark.parametrize("break_it", ["accession", "item", "no_text_block", "no_filer", "two_sics"])
def test_a_header_that_does_not_read_whole_is_refused(break_it: str) -> None:
    raw = _8k()
    if break_it == "accession":
        with pytest.raises(EC.HeaderError, match="not accession"):
            EC.parse_index_headers(raw, ACC2)
        return
    if break_it == "item":
        raw = _8k(items=["Item 2.02"])
    elif break_it == "no_text_block":
        raw = raw.replace(b"\nFILER:\n", b"\nNOT A BLOCK:\n", 1)
    elif break_it == "no_filer":
        raw = index_headers(ACC, "8-K", datetime(2027, 3, 1, 10), items=["8.01"])
    elif break_it == "two_sics":
        raw = _8k(filers=[("0000999001", "A", "[4412]")], subjects=[("0000999001", "A", "[3571]")])
    with pytest.raises(EC.HeaderError):
        EC.parse_index_headers(raw, ACC)


# ---------------------------------------------------------------------------------------------- venue reading


def test_venue_reading_follows_the_historical_evidence_stage() -> None:
    at = utc(2027, 3, 1, 21)
    assert EC.venue_reading("8-K/A", at, None, "NONE") is None
    assert EC.venue_reading("10-K/A", at, None, "NONE") is None
    brk = EC.venue_reading("15-12B", at, None, "NONE")
    assert brk["kind"] == "BREAK" and brk["rule"] == EC.LV.RULE_VERSION
    assert EC.venue_reading("8-K", at, None, "NOT_FOUND")["kind"] == "NONE"
    assert EC.venue_reading("8-A12B", at, None, "PAPER")["kind"] == "BREAK"
    cover = EC.venue_reading("8-K", at, COVER_8K_NYSE, "OK")
    assert cover == {"rule": EC.LV.RULE_VERSION, "kind": "COVER", "exchanges": ["NYSE"], "reason": ""}
    assert EC.venue_reading("25-NSE", at, FORM25_NYSE, "OK")["kind"] in ("REM", "BREAK", "NONE")


def test_fetch_filing_builds_a_row_the_canonical_hash_accepts() -> None:
    base = "https://www.sec.gov/Archives/edgar/data/999001/000099900127000010/"
    sec = FakeSEC({base + f"{ACC}-index-headers.html": _8k(), base + "alpha8k.htm": COVER_8K_NYSE})
    f = EC.fetch_filing(sec, ACC, "0000999001", lambda: utc(2027, 3, 1, 21, 6))
    assert f.document_status == "OK" and f.row["cover_12b"]["exchanges"] == ["NYSE"]
    assert f.row["body_sha256"] == hashlib.sha256(_8k() + COVER_8K_NYSE).hexdigest()
    assert f.row["retrieved_at"] == utc(2027, 3, 1, 21, 6)
    V.row_sha256("d1_edgar_filings", f.row)  # canonical form holds: CIKs, Items, filer_sic cover every filer
    # a primary document that is not a plain file name is never requested
    sec = FakeSEC({base + f"{ACC}-index-headers.html": _8k(documents=[("8-K", 1, "../x.htm")])})
    with pytest.raises(EC.HeaderError, match="plain file name"):
        EC.fetch_filing(sec, ACC, "0000999001", lambda: utc(2027, 3, 1, 21, 6))
    assert sec.asked == [base + f"{ACC}-index-headers.html"]


def test_daily_index_rows_of_collected_forms_only() -> None:
    raw = daily_index([("8-K", "ALPHA CORP", "999001", ACC), ("4", "SOMEONE", "999009", "0000999009-27-000001"),
                       ("25-NSE", "BETA", "999002", ACC2), ("10-K/A", "GAMMA", "999004", "0000999004-27-000004")])
    assert EC.parse_daily_index(raw) == [(ACC, "8-K", "0000999001"), (ACC2, "25-NSE", "0000999002"),
                                         ("0000999004-27-000004", "10-K/A", "0000999004")]


def test_every_collected_form_is_a_form_the_venue_rule_or_d1_reads() -> None:
    assert {"8-K", "8-K/A", "8-A12B", "25", "25-NSE", "10-12B", "8-K12B", "15-12B", "10-K", "10-KT"} <= EC.FORMS
    assert "4" not in EC.FORMS and "6-K" not in EC.FORMS


# ---------------------------------------------------------------------------------------------- run record


def test_run_record_is_a_hash_chain_that_detects_an_edit_and_one_run_at_a_time(tmp_path) -> None:
    with ST.RunLog(tmp_path, "p", "v1", "r1") as log:
        log.write("run_start", started_db="x")
        log.write("failure", stage="fetch", reason="boom")
        with pytest.raises(ST.Busy):
            ST.RunLog(tmp_path, "p", "v1", "r2")
    with ST.RunLog(tmp_path, "p", "v1", "r3") as log:  # a later run continues the same day's chain
        log.write("run_end", status="OK")
    (path,) = list((tmp_path / "p").glob("runs-*.jsonl"))
    assert ST.verify_chain(path) == []
    lines = path.read_text().splitlines()
    assert [json.loads(x)["seq"] for x in lines] == [1, 2, 3]
    edited = lines[1].replace("boom", "fine")
    path.write_text("\n".join([lines[0], edited, lines[2]]) + "\n")
    assert any("does not hash" in e for e in ST.verify_chain(path))
    path.write_text("\n".join([lines[0], lines[2]]) + "\n")
    assert any("prev_sha256" in e for e in ST.verify_chain(path))


def test_writer_url_needs_the_password_and_never_shows_it() -> None:
    cfg = SimpleNamespace(GRID_D1_WRITER_PASSWORD="", DB_HOST="h", DB_PORT=5432, DB_NAME="d")
    with pytest.raises(ST.D1StoreError, match="GRID_D1_WRITER_PASSWORD"):
        ST.writer_url(cfg)
    cfg.GRID_D1_WRITER_PASSWORD = "s3cret-value"
    url = ST.writer_url(cfg)
    assert url.username == "grid_d1_writer" and "s3cret-value" not in str(url) and "s3cret-value" not in repr(url)
    with pytest.raises(ST.D1StoreError, match="GRID_D1_RUN_DIR"):
        ST.run_dir(SimpleNamespace(GRID_D1_RUN_DIR=""))


# ---------------------------------------------------------------------------------------------- ruling (a)


def test_a_the_8k_gate_comes_before_rule_9s_order() -> None:
    assert R.filing_gate(V.Visibility(V.NOT_VISIBLE)) == S.EXCLUDED_LATE_INPUT
    for st in (V.UNPROVEN, V.AMBIGUOUS, V.INCONSISTENT):
        assert R.filing_gate(V.Visibility(st)) == S.EXCLUDED_UNKNOWN_AVAILABILITY
    assert R.filing_gate(V.Visibility(V.VISIBLE, row_ids=(1, 2))) == S.EXCLUDED_REVISED_INPUT
    assert R.filing_gate(V.Visibility(V.VISIBLE, row_ids=(1,))) is None


def test_a_deadline_is_20_et_on_day_0() -> None:
    cal = S.RegularCalendar()
    assert R.deadline_for(utc(2027, 3, 1, 15, 0), cal) == (date(2027, 3, 1), utc(2027, 3, 2, 1, 0))
    # 15:56 ET is inside the 5-minute margin: day 0 is the next session
    assert R.deadline_for(utc(2027, 3, 1, 20, 56), cal)[0] == date(2027, 3, 2)


# ---------------------------------------------------------------------------------------------- ruling (c)


def _poll(run: str, start: tuple, end: tuple, status: str = "OK", cont: bool | None = True, mode: str = "poll"):
    et = lambda *a: datetime(*a, tzinfo=S.ET)
    return R.Poll(run, mode, et(*start), et(*end), status, cont)


DAY = date(2027, 3, 2)  # a Tuesday; the previous session is Monday 2027-03-01


def test_c_a_session_run_is_its_closing_poll_with_gap_free_coverage() -> None:
    ok = [_poll("a", (2027, 3, 1, 16, 0), (2027, 3, 1, 16, 1)), _poll("b", (2027, 3, 2, 12, 0), (2027, 3, 2, 12, 1)),
          _poll("z", (2027, 3, 2, 19, 45), (2027, 3, 2, 19, 47))]
    got = R.session_collector_status(ok, DAY)
    assert got.status == R.OK and got.closing_run_id == "z"
    assert R.session_collector_status(ok[:2], DAY).status == R.NOT_RUN
    late = ok[:2] + [_poll("z", (2027, 3, 2, 19, 58), (2027, 3, 2, 20, 1))]
    assert "after D" in R.session_collector_status(late, DAY).reason
    partial = ok[:2] + [_poll("z", (2027, 3, 2, 19, 45), (2027, 3, 2, 19, 47), status="PARTIAL")]
    assert R.session_collector_status(partial, DAY).status == R.FAILED
    # a gap after 15:55 ET of the previous session fails the session; one before it does not
    gap = [_poll("g", (2027, 3, 1, 16, 15), (2027, 3, 1, 16, 16), cont=False)] + ok
    assert R.session_collector_status(gap, DAY).status == R.FAILED
    early = [_poll("g", (2027, 3, 1, 15, 0), (2027, 3, 1, 15, 1), cont=False)] + ok
    assert R.session_collector_status(early, DAY).status == R.OK
    # a poll that stopped before it read the feed claims nothing and breaks nothing; reconcile runs never count
    crashed = [_poll("c", (2027, 3, 2, 11, 0), (2027, 3, 2, 11, 0), status="FAILED", cont=None),
               _poll("r", (2027, 3, 2, 19, 50), (2027, 3, 2, 19, 55), mode="reconcile", cont=None)] + ok
    assert R.session_collector_status(crashed, DAY).status == R.OK
    # a failed closing poll followed by a good one inside the window
    retry = ok[:2] + [_poll("y", (2027, 3, 2, 19, 45), (2027, 3, 2, 19, 46), status="FAILED", cont=None),
                      _poll("z", (2027, 3, 2, 19, 50), (2027, 3, 2, 19, 52))]
    assert R.session_collector_status(retry, DAY).closing_run_id == "z"


def test_c_the_window_starts_five_minutes_before_the_previous_close() -> None:
    ok = [_poll("b", (2027, 3, 2, 12, 0), (2027, 3, 2, 12, 1)), _poll("z", (2027, 3, 2, 19, 45), (2027, 3, 2, 19, 47))]
    inside = [_poll("g", (2027, 3, 1, 15, 56), (2027, 3, 1, 15, 57), cont=False)] + ok
    assert R.session_collector_status(inside, DAY).status == R.FAILED
    before = [_poll("g", (2027, 3, 1, 15, 54), (2027, 3, 1, 15, 55), cont=False)] + ok
    assert R.session_collector_status(before, DAY).status == R.OK


def _rec(kind: str, run: str, at: str, **kw) -> dict:
    return {"kind": kind, "run_id": run, "mode": "poll", "started_db": at, **kw}


def test_c_a_poll_stopped_after_a_gap_and_before_run_end_is_a_gap() -> None:
    # review note 1 of #1698: a poll that read the feed with a gap, moved its mark and was killed before run_end
    recs = [_rec("run_start", "a", "2027-03-02T17:00:00.000000Z"),
            _rec("run_end", "a", "2027-03-02T17:00:00.000000Z", ended_db="2027-03-02T17:01:00.000000Z", status="OK",
                 continuous=True),
            _rec("run_start", "k", "2027-03-02T18:00:00.000000Z"),
            {"kind": "coverage", "run_id": "k", "continuous": False},
            _rec("run_start", "z", "2027-03-03T00:45:00.000000Z"),
            _rec("run_end", "z", "2027-03-03T00:45:00.000000Z", ended_db="2027-03-03T00:47:00.000000Z", status="OK",
                 continuous=True)]
    polls = R.polls_from_records(recs)
    stopped = next(p for p in polls if p.run_id == "k")
    assert (stopped.status, stopped.continuous) == (R.STOPPED, False)
    got = R.session_collector_status(polls, DAY)
    assert got.status == R.FAILED and "k" in got.reason
    # stopped before it read the feed (no coverage line): it claims nothing and breaks nothing
    no_cov = [r for r in recs if r["kind"] != "coverage"]
    assert R.session_collector_status(R.polls_from_records(no_cov), DAY).status == R.OK
    # a closing poll that was stopped is not a good closing poll
    killed = recs[:4] + [_rec("run_start", "z", "2027-03-03T00:45:00.000000Z")]
    killed[3] = {"kind": "coverage", "run_id": "k", "continuous": True}
    assert R.session_collector_status(R.polls_from_records(killed), DAY).status == R.FAILED


def test_c_poll_reads_from_its_run_end_line() -> None:
    rec = {"run_id": "x", "mode": "poll", "started_db": "2027-03-02T00:45:00.000000Z",
           "ended_db": "2027-03-02T00:46:00.000000Z", "status": "OK", "continuous": True}
    assert R.Poll.from_record(rec).started == utc(2027, 3, 2, 0, 45)


def test_c_stored_by_counts_only_qualified_receipts_by_the_instant() -> None:
    rc = [V.Receipt(1, "d1_edgar_filings", ACC, "c-v1", utc(2027, 3, 1), utc(2027, 3, 1, 1), frozenset({1})),
          V.Receipt(2, "d1_edgar_filings", ACC2, "c-v1", utc(2027, 3, 2), utc(2027, 3, 2, 1), frozenset({2})),
          V.Receipt(3, "d1_edgar_filings", "0000999009-27-000009", "rogue", utc(2027, 3, 1), utc(2027, 3, 1, 1),
                    frozenset({3})),
          V.Receipt(4, "d1_price_bars", "0000999009-27-000008", "c-v1", utc(2027, 3, 1), utc(2027, 3, 1, 1),
                    frozenset({4}))]  # another store's key is never an 8-K
    assert R.stored_by(rc, utc(2027, 3, 1, 12), accepted_producers=["c-v1"]) == {ACC}


# ---------------------------------------------------------------------------------------------- ruling (b)


def test_b_the_receipt_is_sealed_at_the_first_ok_session_whose_own_span_meets() -> None:
    s = [date(2027, 6, d) for d in (1, 2, 3, 4)]
    # the span ending at 06-02 meets, but that session's collector run failed: not sealed there, nor later on that
    # span's strength; 06-03's own span must meet
    meets = {s[0]: False, s[1]: True, s[2]: False, s[3]: True}
    coll = {s[0]: R.OK, s[1]: R.FAILED, s[2]: R.OK, s[3]: R.OK}
    assert R.seal_session(s, meets, coll) == s[3]
    assert R.seal_session(s, {**meets, s[2]: True}, coll) == s[2]
    assert R.seal_session(s, meets, {d: R.NOT_RUN for d in s}) is None
