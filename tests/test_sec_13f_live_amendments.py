"""A 13F-HR/A replaces its quarter only when its cover page says RESTATEMENT.

``list_recent_13f_filings`` used to keep the last filing of each quarter, so a
NEW HOLDINGS amendment (it lists only the positions the original left out)
became the whole quarter in ``institutional_holdings``. The amendment rules
are the ETF-flows writer's (``tests/test_13f_new_holdings_supplements.py``);
these tests pin that this writer follows them. The network is the fake EDGAR
of ``tests/thirteenf_holdings_support.py``.
"""

from __future__ import annotations

from datetime import date, timedelta

import pytest
from sqlalchemy import text

from ingestion.altdata import institutional_flows as flows
from ingestion.altdata import sec_13f_live as live
from tests import thirteenf_holdings_support as s
from tests.test_replace_13f_holdings import sqlite_engine

FILER = live.Filer("fixture_alpha", s.CIK_ALPHA, s.ALPHA)
REPORT, FILED = s.quarter_dates(0)

PEER_A = {s.PEER_A_CUSIP: ("PEER A CORP", 50_000, 500)}
PEER_B = {s.PEER_B_CUSIP: ("PEER B INC", 30_000, 300)}
ROOT = {s.ROOT_CUSIP: ("ROOT HOLDINGS INC", 260_000, 2_000)}


@pytest.fixture()
def engine(monkeypatch):
    return sqlite_engine(monkeypatch)


@pytest.fixture()
def edgar(monkeypatch):
    """The original filing of the quarter holds PEER_A and PEER_B."""
    fake = s.FakeEdgar()
    fake.add(s.CIK_ALPHA, s.Filing("A-0", FILED, REPORT, {**PEER_A, **PEER_B}))
    monkeypatch.setattr(live.requests, "get", fake.get)
    monkeypatch.setattr(live.time, "sleep", lambda *_a: None)
    return fake


def _amend(edgar, accession: str, holdings: dict, kind: str, *, days: int = 2, **knobs) -> None:
    edgar.add(s.CIK_ALPHA, s.Filing(accession, FILED + timedelta(days=days), REPORT, dict(holdings),
                                    form="13F-HR/A", amendment_type=kind, **knobs))


def _run(engine) -> live.FilerResult:
    cusips = live.CusipTickerMap(data_dirs=[])
    cusips._map = dict(s.IDENTIFIERS)
    (result,) = live.SEC13FLiveIngestor(engine=engine, cusip_map=cusips).run(filers=[FILER])
    return result


def _stored(engine) -> dict[str, tuple[int, int, date]]:
    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT ticker, shares_held, value_usd, filed_date FROM institutional_holdings")).fetchall()
    return {r[0]: (r[1], r[2], date.fromisoformat(str(r[3])[:10])) for r in rows}


def test_new_holdings_are_added_to_the_original(engine, edgar):
    _amend(edgar, "A-0N", ROOT, "NEW HOLDINGS")
    result = _run(engine)
    later = FILED + timedelta(days=2)
    assert (result.status, result.withheld) == ("ok", [])
    assert _stored(engine) == {
        s.PEER_A: (500, 50_000, later), s.PEER_B: (300, 30_000, later), s.ROOT: (2_000, 260_000, later)}
    assert (result.filing.accession, result.filing.form) == ("A-0N", "13F-HR/A")


def test_a_restatement_still_replaces_the_original(engine, edgar):
    _amend(edgar, "A-0R", {**PEER_A, **ROOT}, "RESTATEMENT")
    assert _run(engine).status == "ok"
    assert set(_stored(engine)) == {s.PEER_A, s.ROOT}


def test_new_holdings_filed_before_a_restatement_are_part_of_it(engine, edgar):
    _amend(edgar, "A-0N", ROOT, "NEW HOLDINGS", days=1)
    _amend(edgar, "A-0R", PEER_A, "RESTATEMENT", days=2)
    assert _run(engine).status == "ok"
    assert set(_stored(engine)) == {s.PEER_A}


def test_a_position_listed_on_both_counts_once(engine, edgar):
    _amend(edgar, "A-0N", {**PEER_A, **ROOT}, "NEW HOLDINGS")
    _run(engine)
    assert _stored(engine)[s.PEER_A][:2] == (500, 50_000)


def test_one_filing_of_an_amended_quarter_can_have_values_and_the_other_not(engine, edgar):
    """The original's value per share contradicts its date. The supplement's does not."""
    book = {f"FXBOOK{i:03d}": (f"BOOK {i} CORP", 40 + i, 1_000) for i in range(12)}
    edgar.filings[s.CIK_ALPHA].clear()
    edgar.add(s.CIK_ALPHA, s.Filing("A-0", FILED, REPORT, book))
    _amend(edgar, "A-0N", {"FXMORE001": ("MORE CORP", 90_000, 1_000)}, "NEW HOLDINGS")

    cusips = live.CusipTickerMap(data_dirs=[])
    cusips._map = {c: c[2:] for c in (*book, "FXMORE001")}
    (result,) = live.SEC13FLiveIngestor(engine=engine, cusip_map=cusips).run(filers=[FILER])
    assert (result.status, result.withheld) == ("ok", [])
    assert result.unpriced == [f"{REPORT}: 12 of 13 rows (A-0N)"]
    stored = _stored(engine)
    assert stored.pop("MORE001")[:2] == (1_000, 90_000)
    assert {row[:2] for row in stored.values()} == {(1_000, None)}


def _contradicted_book(edgar) -> tuple[dict, live.CusipTickerMap]:
    """An original whose value per share contradicts its date, so its rows have no value."""
    book = {f"FXBOOK{i:03d}": (f"BOOK {i} CORP", 40 + i, 1_000) for i in range(12)}
    edgar.filings[s.CIK_ALPHA].clear()
    edgar.add(s.CIK_ALPHA, s.Filing("A-0", FILED, REPORT, book))
    cusips = live.CusipTickerMap(data_dirs=[])
    cusips._map = {c: c[2:] for c in (*book, "FXMORE001")}
    return book, cusips


@pytest.mark.parametrize("supplement", [
    {"FXBOOK000": ("BOOK 0 CORP", 40, 1_000)},                                              # as contradicted as the original
    {"FXBOOK000": ("BOOK 0 CORP", 40, 1_000), "FXMORE001": ("MORE CORP", 90_000, 1_000)},   # settled in dollars
])
def test_a_contradicted_position_listed_again_counts_once(engine, edgar, supplement):
    """There are no dollars to compare; the two filings print the same number for the same shares."""
    _book, cusips = _contradicted_book(edgar)
    _amend(edgar, "A-0N", supplement, "NEW HOLDINGS")
    (result,) = live.SEC13FLiveIngestor(engine=engine, cusip_map=cusips).run(filers=[FILER])
    assert (result.status, result.withheld) == ("ok", [])
    stored = _stored(engine)
    assert len(stored) == 12 + ("FXMORE001" in supplement)
    assert stored["BOOK000"][:2] == (1_000, None)


@pytest.mark.parametrize("again", [
    ("BOOK 0 CORP", 40_000, 1_000),     # 1,000 times the number: the same in another unit, or not
    ("BOOK 0 CORP", 40, 1_001),
])
def test_a_contradicted_position_listed_differently_withholds_the_quarter(engine, edgar, again):
    _book, cusips = _contradicted_book(edgar)
    _amend(edgar, "A-0N", {"FXBOOK000": again}, "NEW HOLDINGS")
    (result,) = live.SEC13FLiveIngestor(engine=engine, cusip_map=cusips).run(filers=[FILER])
    assert result.status == "withheld" and "listed differently" in result.withheld[0]


@pytest.mark.parametrize(("kind", "holdings", "knobs", "reason"), [
    ("NEW HOLDINGS", {s.PEER_A_CUSIP: ("PEER A CORP", 70_000, 700)}, {}, "listed differently"),
    ("NEW HOLDINGS", ROOT, {"infotable": "truncated"}, "missing_infotable"),
    ("SOMETHING ELSE", ROOT, {}, "unknown_amendment_type"),
    ("RESTATEMENT", ROOT, {"fail": "503", "fail_on": "cover"}, "fetch_failed:http_503"),
])
def test_an_unsettled_quarter_is_withheld_and_tried_again(engine, edgar, kind, holdings, knobs, reason):
    _amend(edgar, "A-0N", holdings, kind, **knobs)
    result = _run(engine)
    assert result.status == "withheld" and result.filings_processed == 0
    assert len(result.withheld) == 1 and reason in result.withheld[0]
    assert _stored(engine) == {}

    # Nothing was stored for the quarter, so a readable amendment settles it on the next run.
    edgar.filings[s.CIK_ALPHA].pop()
    _amend(edgar, "A-0N", ROOT, "NEW HOLDINGS")
    assert _run(engine).status == "ok"
    assert set(_stored(engine)) == {s.PEER_A, s.PEER_B, s.ROOT}


def test_an_amendment_without_its_original_is_not_the_quarter(engine, edgar):
    edgar.filings[s.CIK_ALPHA].clear()
    _amend(edgar, "A-0N", ROOT, "NEW HOLDINGS")
    assert _run(engine).status == "withheld"
    assert _stored(engine) == {}


@pytest.mark.parametrize(("kind", "stored"), [
    ("NEW HOLDINGS", {s.PEER_A, s.PEER_B, s.ROOT}), ("RESTATEMENT", {s.ROOT}),
])
def test_an_undated_amendment_takes_its_quarter_from_its_cover(engine, edgar, kind, stored):
    _amend(edgar, "A-0N", ROOT, kind, index_report_date=False)
    assert _run(engine).status == "ok"
    assert set(_stored(engine)) == stored
    with engine.connect() as conn:
        dates = {str(r[0])[:10] for r in conn.execute(text("SELECT report_date FROM institutional_holdings"))}
    assert dates == {REPORT.isoformat()}


def test_an_undated_amendment_that_names_no_quarter_withholds_the_newest_only(engine, edgar):
    older, older_filed = s.quarter_dates(1)
    edgar.add(s.CIK_ALPHA, s.Filing("A-1", older_filed, older, PEER_B))
    _amend(edgar, "A-0N", ROOT, "NEW HOLDINGS", index_report_date=False, fail="503", fail_on="cover")
    result = _run(engine)
    assert len(result.withheld) == 1 and result.withheld[0].startswith(REPORT.isoformat())
    with engine.connect() as conn:
        dates = {str(r[0])[:10] for r in conn.execute(text("SELECT report_date FROM institutional_holdings"))}
    assert dates == {older.isoformat()}


@pytest.mark.parametrize("beside", ["nothing", "a later quarter", "an earlier quarter"])
def test_an_undated_restatement_fills_a_quarter_nothing_else_lists(engine, edgar, beside):
    edgar.filings[s.CIK_ALPHA].clear()
    if beside == "a later quarter":
        edgar.add(s.CIK_ALPHA, s.Filing("A-9", FILED + timedelta(days=40), REPORT + timedelta(days=92), PEER_B))
    if beside == "an earlier quarter":
        older, older_filed = s.quarter_dates(1)
        edgar.add(s.CIK_ALPHA, s.Filing("A-1", older_filed, older, PEER_B))
    _amend(edgar, "A-0R", {**PEER_A, **ROOT}, "RESTATEMENT", index_report_date=False)
    result = _run(engine)
    assert (result.status, result.withheld) == ("ok", [])
    with engine.connect() as conn:
        tickers = {r[0] for r in conn.execute(
            text("SELECT ticker FROM institutional_holdings WHERE report_date = :d"), {"d": REPORT.isoformat()})}
    assert tickers == {s.PEER_A, s.ROOT}
    # The stored quarter is not written again while nothing newer is listed.
    assert _run(engine).rows_written == 0


@pytest.mark.parametrize(("kind", "knobs", "reason"), [
    ("NEW HOLDINGS", {}, "without the filing it supplements"),
    ("RESTATEMENT", {"fail": "503", "fail_on": "cover"}, "unknown quarter"),
])
def test_an_undated_amendment_alone_that_cannot_stand_is_withheld(engine, edgar, kind, knobs, reason):
    edgar.filings[s.CIK_ALPHA].clear()
    _amend(edgar, "A-0N", ROOT, kind, index_report_date=False, **knobs)
    result = _run(engine)
    assert result.status == "withheld" and len(result.withheld) == 1 and reason in result.withheld[0]
    assert _stored(engine) == {}


def test_a_restatement_that_reads_short_is_withheld(engine, edgar):
    _amend(edgar, "A-0R", {**PEER_A, **ROOT}, "RESTATEMENT", infotable="truncated")
    assert _run(engine).status == "withheld"
    assert _stored(engine) == {}


def test_an_option_listed_on_both_counts_once():
    """A repeated option line must not add up, whoever reads the merged quarter."""
    put = {"cusip": s.PEER_A_CUSIP, "put_call": "Put", "share_type": "SH", "shares": "100", "value_usd": 900}
    merged, relisted, disagreeing = flows._add_new_holdings([put], [dict(put)])
    assert (merged, relisted, disagreeing) == ([put], [s.PEER_A_CUSIP], [])


# ── An amendment filed after its quarter was stored ────────────────────────


@pytest.fixture()
def requested(edgar, monkeypatch):
    """Every URL asked of EDGAR, in order."""
    urls: list[str] = []
    real = edgar.get

    def get(url, **kwargs):
        urls.append(url)
        return real(url, **kwargs)

    monkeypatch.setattr(live.requests, "get", get)
    return urls


@pytest.mark.parametrize("dated", [True, False])
def test_a_late_new_holdings_amendment_is_added_to_the_stored_quarter(engine, edgar, dated):
    assert _run(engine).status == "ok"
    _amend(edgar, "A-0N", ROOT, "NEW HOLDINGS", index_report_date=dated)
    result = _run(engine)
    later = FILED + timedelta(days=2)
    assert (result.status, result.filings_processed) == ("ok", 1)
    assert _stored(engine) == {
        s.PEER_A: (500, 50_000, later), s.PEER_B: (300, 30_000, later), s.ROOT: (2_000, 260_000, later)}


def test_a_late_restatement_replaces_the_stored_numbers(engine, edgar):
    _run(engine)
    _amend(edgar, "A-0R", {s.PEER_A_CUSIP: ("PEER A CORP", 70_000, 700), **PEER_B}, "RESTATEMENT")
    assert _run(engine).status == "ok"
    assert _stored(engine)[s.PEER_A] == (700, 70_000, FILED + timedelta(days=2))


def test_an_amendment_filed_the_same_day_is_picked_up(engine, edgar):
    _run(engine)
    _amend(edgar, "A-0N", ROOT, "NEW HOLDINGS", days=0)
    assert _run(engine).status == "ok"
    assert set(_stored(engine)) == {s.PEER_A, s.PEER_B, s.ROOT}


def test_a_stored_quarter_with_nothing_new_costs_only_the_index(engine, edgar, requested):
    _run(engine)
    _amend(edgar, "A-0N", ROOT, "NEW HOLDINGS")
    _run(engine)
    requested.clear()
    assert _run(engine).status == "up_to_date"
    assert len(requested) == 1 and "/submissions/" in requested[0]


def test_an_undated_amendment_of_another_quarter_does_not_reread_this_one(engine, edgar, requested):
    """Its cover is read to learn the quarter; the stored original is not."""
    _run(engine)
    edgar.add(s.CIK_ALPHA, s.Filing("A-9R", FILED + timedelta(days=2), s.quarter_dates(9)[0], dict(ROOT),
                                    form="13F-HR/A", amendment_type="RESTATEMENT", index_report_date=False))
    before = _stored(engine)
    requested.clear()
    assert _run(engine).status == "ok"  # nothing else lists that quarter, so it is stored
    assert _stored(engine) == {**before, s.ROOT: (2_000, 260_000, FILED + timedelta(days=2))}
    assert [u for u in requested if "/A0/" in u] == []
    requested.clear()
    assert _run(engine).status == "up_to_date"
    assert [u for u in requested if "/A0/" in u] == [] and len(requested) == 3


@pytest.mark.parametrize(("kind", "holdings", "knobs", "reason"), [
    ("NEW HOLDINGS", ROOT, {"infotable": "truncated"}, "missing_infotable"),
    ("SOMETHING ELSE", ROOT, {}, "unknown_amendment_type"),
    ("RESTATEMENT", {**PEER_A, **PEER_B}, {"infotable": "truncated"}, "entry_count_mismatch"),
    # A restatement that drops some positions is in ``test_sec_13f_live_removals``.
    ("RESTATEMENT", {}, {}, "A-0N leaves out 2 stored ticker(s) (PEERA, PEERB)"),
])
def test_a_late_amendment_that_cannot_be_stored_leaves_the_rows_and_says_so(
        engine, edgar, kind, holdings, knobs, reason):
    _run(engine)
    before = _stored(engine)
    _amend(edgar, "A-0N", holdings, kind, **knobs)
    for _attempt in range(2):
        result = _run(engine)
        assert (result.status, result.filings_processed, result.rows_written) == ("withheld", 0, 0)
        assert len(result.withheld) == 1 and reason in result.withheld[0]
        assert _stored(engine) == before


def test_only_the_newest_quarters_are_checked_for_a_late_amendment(engine, edgar, requested):
    edgar.filings[s.CIK_ALPHA].clear()
    count = live._AMENDMENT_RECHECK_QUARTERS + 1
    for q in range(count):
        report, filed = s.quarter_dates(q)
        edgar.add(s.CIK_ALPHA, s.Filing(f"A-{q}", filed, report, dict(PEER_A)))
    _run(engine)
    for q in range(count):
        report, filed = s.quarter_dates(q)
        edgar.add(s.CIK_ALPHA, s.Filing(f"A-{q}N", filed + timedelta(days=2), report, dict(ROOT),
                                        form="13F-HR/A", amendment_type="NEW HOLDINGS"))
    requested.clear()
    assert _run(engine).filings_processed == live._AMENDMENT_RECHECK_QUARTERS
    # 1 index, then per quarter: 2 for the amendment's cover, 3 for each of its two filings.
    assert len(requested) == 1 + live._AMENDMENT_RECHECK_QUARTERS * 8
    with engine.connect() as conn:
        dates = {str(r[0])[:10] for r in conn.execute(text(
            "SELECT report_date FROM institutional_holdings WHERE ticker = :t"), {"t": s.ROOT})}
    assert dates == {s.quarter_dates(q)[0].isoformat() for q in range(live._AMENDMENT_RECHECK_QUARTERS)}


# ── Put and call lines ─────────────────────────────────────────────────────

OPTIONS = ((s.PEER_A_CUSIP, "PEER A CORP", 9_000_000, 90_000, "Put"),
           (s.PEER_A_CUSIP, "PEER A CORP", 8_000_000, 80_000, "Call"),
           (s.ROOT_CUSIP, "ROOT HOLDINGS INC", 7_000_000, 70_000, "Put"))


@pytest.mark.parametrize("amended", [False, True])
def test_option_lines_are_not_shares(engine, edgar, amended):
    """Alone or in an amended quarter: no option adds to a holding or makes one."""
    edgar.filings[s.CIK_ALPHA].clear()
    edgar.add(s.CIK_ALPHA, s.Filing("A-0", FILED, REPORT, dict(PEER_A), options=OPTIONS))
    if amended:
        _amend(edgar, "A-0N", PEER_B, "NEW HOLDINGS")
    result = _run(engine)
    assert (result.status, result.option_lines) == ("ok", 3)
    assert {t: r[:2] for t, r in _stored(engine).items()} == {
        s.PEER_A: (500, 50_000), **({s.PEER_B: (300, 30_000)} if amended else {})}
