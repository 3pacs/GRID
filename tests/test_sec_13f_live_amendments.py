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
from sqlalchemy import create_engine, text

from ingestion.altdata import institutional_flows as flows
from ingestion.altdata import sec_13f_live as live
from tests import thirteenf_holdings_support as s

FILER = live.Filer("fixture_alpha", s.CIK_ALPHA, s.ALPHA)
REPORT, FILED = s.quarter_dates(0)

PEER_A = {s.PEER_A_CUSIP: ("PEER A CORP", 50_000, 500)}
PEER_B = {s.PEER_B_CUSIP: ("PEER B INC", 30_000, 300)}
ROOT = {s.ROOT_CUSIP: ("ROOT HOLDINGS INC", 260_000, 2_000)}


@pytest.fixture()
def engine():
    eng = create_engine("sqlite:///:memory:")
    with eng.begin() as conn:
        conn.execute(text(
            "CREATE TABLE institutional_holdings (id INTEGER PRIMARY KEY AUTOINCREMENT, cik TEXT, "
            "holder_name TEXT, ticker TEXT, cusip TEXT, shares_held INTEGER, value_usd INTEGER, "
            "report_date DATE, filed_date DATE, source TEXT, UNIQUE (holder_name, ticker, report_date))"))
    return eng


@pytest.fixture()
def edgar(monkeypatch):
    """The original filing of the quarter holds PEER_A and PEER_B."""
    fake = s.FakeEdgar()
    fake.add(s.CIK_ALPHA, s.Filing("A-0", FILED, REPORT, {**PEER_A, **PEER_B}))
    monkeypatch.setattr(live.requests, "get", fake.get)
    monkeypatch.setattr(live.time, "sleep", lambda *_a: None)

    def unavailable(_filing):
        raise RuntimeError("edgartools is not used in this test")

    monkeypatch.setattr(live, "_fetch_infotable_edgartools", unavailable)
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


def test_a_restatement_that_reads_short_is_withheld(engine, edgar):
    _amend(edgar, "A-0R", {**PEER_A, **ROOT}, "RESTATEMENT", infotable="truncated")
    assert _run(engine).status == "withheld"
    assert _stored(engine) == {}


def test_an_option_listed_on_both_counts_once():
    """This writer sums option lines too, so a repeated one must not add up."""
    put = {"cusip": s.PEER_A_CUSIP, "put_call": "Put", "share_type": "SH", "shares": "100", "value_usd": 900}
    merged, relisted, disagreeing = flows._add_new_holdings([put], [dict(put)])
    assert (merged, relisted, disagreeing) == ([put], [s.PEER_A_CUSIP], [])
