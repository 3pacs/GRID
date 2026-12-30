"""Tests for ingestion.altdata.sec_13f_live: which quarters are read, what is stored for them.

EDGAR is ``thirteenf_holdings_support.FakeEdgar``. Amended quarters are in
``test_sec_13f_live_amendments``.
"""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import create_engine, text

from ingestion.altdata import sec_13f_live as m
from tests import thirteenf_holdings_support as s


_REPORT = date(2026, 6, 30)
_FILING = m.LatestFiling(
    accession="0001067983-25-000019",
    filing_date=date(2025, 2, 14),
    report_date=date(2024, 12, 31),
    form="13F-HR",
)


@pytest.fixture()
def edgar(monkeypatch):
    fake = s.FakeEdgar()
    monkeypatch.setattr(m.requests, "get", fake.get)
    monkeypatch.setattr(m.time, "sleep", lambda *_a: None)
    return fake


def _book(price: float) -> dict:
    """Twelve holdings that all state ``price`` as value per share."""
    return {f"FXBOOK{i:03d}": (f"BOOK {i} CORP", int(1_000 * price), 1_000) for i in range(12)}


def _ingest(engine, edgar, holdings: dict, *, filed: date = date(2026, 8, 14), **knobs) -> m.FilerResult:
    edgar.add(s.CIK_ALPHA, s.Filing("A-1", filed, _REPORT, holdings, **knobs))
    cusips = m.CusipTickerMap(data_dirs=[])
    cusips._map = {f"FXBOOK{i:03d}": f"T{i}" for i in range(12)}
    (result,) = m.SEC13FLiveIngestor(engine=engine, cusip_map=cusips).run(
        filers=[m.Filer("alpha", s.CIK_ALPHA, s.ALPHA)])
    return result


def _rows(engine) -> list[tuple]:
    with engine.connect() as conn:
        return [tuple(r) for r in conn.execute(text("SELECT shares_held, value_usd FROM institutional_holdings"))]


@pytest.mark.parametrize(("filed", "price", "value"), [
    (date(2023, 1, 2), 0.04, 40_000), (date(2023, 1, 3), 40.0, 40_000),
])
def test_value_unit_follows_the_filing_date(holdings_engine, edgar, filed, price, value):
    """The quarter is the same on both sides of the cut-over; only the filing date moves."""
    result = _ingest(holdings_engine, edgar, _book(price), filed=filed)
    assert _rows(holdings_engine) == [(1_000, value)] * 12
    assert (result.status, result.unpriced) == ("ok", [])


@pytest.mark.parametrize(("filed", "price"), [
    (date(2026, 8, 14), 0.40),      # a book of 40 cent stocks, or a $400 one in thousands
    (date(2022, 11, 14), 1.5),      # a book of $1,500 stocks in thousands, or a $1.50 one
])
def test_value_per_share_alone_never_changes_the_unit(holdings_engine, edgar, filed, price):
    """It objects, and then no dollars are stored: both readings fit the same numbers."""
    result = _ingest(holdings_engine, edgar, _book(price), filed=filed)
    assert _rows(holdings_engine) == [(1_000, None)] * 12
    assert (result.status, result.unpriced) == ("ok", [f"{_REPORT}: 12 of 12 rows (A-1)"])


@pytest.mark.parametrize(("knobs", "reason"), [
    ({"cover_entry_total": 13}, "entry_count_mismatch"),
    ({"cover_entry_total": 0}, "entry_count_mismatch"),
    ({"infotable": "truncated"}, "entry_count_mismatch"),
    ({"infotable": "missing"}, "missing_infotable"),
    ({"infotable": "malformed"}, "unparseable_infotable"),
    ({"cover": "missing"}, "missing_cover_page"),
    ({"cover": "malformed"}, "unparseable_cover_page"),
    ({"cover_report_date": date(2026, 3, 31)}, "report_date_mismatch"),
    ({"cover_form": "13F-NT"}, "form_mismatch"),
    ({"fail": "timeout", "fail_on": "infotable"}, "fetch_failed"),
])
def test_a_filing_not_read_in_full_is_withheld(holdings_engine, edgar, knobs, reason):
    result = _ingest(holdings_engine, edgar, _book(40.0), **knobs)
    assert _rows(holdings_engine) == []
    assert result.status == "withheld" and reason in result.withheld[0]


def test_an_empty_book_is_only_empty_when_its_cover_says_so(holdings_engine, edgar):
    assert _ingest(holdings_engine, edgar, {}).status == "no_positions"
    edgar.filings.clear()
    assert _ingest(holdings_engine, edgar, {}, cover_entry_total=2).status == "withheld"
    edgar.filings.clear()
    assert _ingest(holdings_engine, edgar, {}, cover="missing").status == "withheld"
    assert _rows(holdings_engine) == []


def test_option_lines_are_counted_and_not_stored(holdings_engine, edgar):
    result = _ingest(holdings_engine, edgar, _book(40.0),
                     options=(("FXBOOK000", "BOOK 0 CORP", 900_000, 5_000, "Put"),))
    assert _rows(holdings_engine) == [(1_000, 40_000)] * 12
    assert result.option_lines == 1


def test_a_position_with_an_unknown_part_has_no_value(holdings_engine):
    ingestor = m.SEC13FLiveIngestor(engine=holdings_engine, cusip_map=m.CusipTickerMap(data_dirs=[]))
    parts = [({"cusip": "1", "shares": 5, "value": v}, "AAA") for v in (None, 100, None)]
    ingestor._write_quarter(m.Filer("one", "42", "One LLC"), _FILING, [*parts, ({"cusip": "2", "shares": 5, "value": 100}, "BBB")])
    assert sorted(_rows(holdings_engine), key=str) == [(15, None), (5, 100)]


# ── CUSIP -> ticker map ────────────────────────────────────────────────────────


def test_cusip_map_lookup_and_check_digit_fallback():
    cm = m.CusipTickerMap(data_dirs=[])
    cm._map = {"037833100": "AAPL"}
    assert cm.lookup("037833100") == "AAPL"
    assert cm.lookup("") is None
    assert cm.lookup("000000000") is None
    # 9-char miss retries the 8-char-prefix + check-digit variant.
    cm._map = {"03783310X": "AAPL"}
    # exact miss, but prefix[:8] + last char == "03783310" + "0" -> not present
    assert cm.lookup("037833100") is None


# ── aggregation + upsert ───────────────────────────────────────────────────────


@pytest.fixture
def holdings_engine():
    eng = create_engine("sqlite:///:memory:")
    with eng.begin() as conn:
        conn.execute(
            text(
                """
                CREATE TABLE institutional_holdings (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    cik TEXT,
                    holder_name TEXT,
                    ticker TEXT,
                    cusip TEXT,
                    shares_held INTEGER,
                    value_usd INTEGER,
                    report_date DATE,
                    filed_date DATE,
                    source TEXT,
                    created_at TEXT,
                    UNIQUE (holder_name, ticker, report_date)
                )
                """
            )
        )
    return eng


def test_upsert_aggregates_share_classes(holdings_engine):
    ingestor = m.SEC13FLiveIngestor(
        engine=holdings_engine, cusip_map=m.CusipTickerMap(data_dirs=[])
    )
    filer = m.Filer("berkshire_hathaway", "1067983", "Berkshire Hathaway")
    # Two rows for the same ticker (e.g. share classes) must aggregate.
    matched = [
        ({"cusip": "037833100", "shares": 100, "value": 1000}, "AAPL"),
        ({"cusip": "037833100", "shares": 50, "value": 500}, "AAPL"),
    ]
    rows_written = ingestor._write_quarter(filer, _FILING, matched).rows
    assert rows_written == 1
    with holdings_engine.connect() as conn:
        row = conn.execute(
            text(
                "SELECT shares_held, value_usd, source FROM institutional_holdings "
                "WHERE ticker = 'AAPL'"
            )
        ).one()
    assert row[0] == 150
    assert row[1] == 1500
    assert row[2] == "sec_13f_live"


# ── list_recent_13f_filings / find_latest_13f (bounded catch-up) ──────────────


def _submissions_payload(rows: list[tuple[str, str, str]]) -> dict:
    """Build a fake ``CIK{...}.json`` payload from (form, filingDate, reportDate)."""
    return {
        "filings": {
            "recent": {
                "form": [r[0] for r in rows],
                "accessionNumber": [f"ACC-{i}" for i in range(len(rows))],
                "filingDate": [r[1] for r in rows],
                "reportDate": [r[2] for r in rows],
            }
        }
    }


def test_list_recent_13f_filings_returns_all_report_dates_newest_first():
    payload = _submissions_payload(
        [
            ("13F-HR", "2026-05-15", "2026-03-31"),
            ("10-K", "2026-03-01", "2026-01-01"),  # not a 13F — ignored
            ("13F-HR", "2026-02-14", "2025-12-31"),
            ("13F-HR", "2026-08-14", "2026-06-30"),
        ]
    )
    with patch.object(m, "_get_json", return_value=payload):
        filings = m.list_recent_13f_filings("1067983")

    assert [f.report_date for f in filings] == [
        date(2026, 6, 30),
        date(2026, 3, 31),
        date(2025, 12, 31),
    ]


def test_list_recent_13f_filings_amendment_supersedes_original_same_quarter():
    payload = _submissions_payload(
        [
            ("13F-HR", "2026-05-15", "2026-03-31"),
            ("13F-HR/A", "2026-06-01", "2026-03-31"),  # amends the same quarter
        ]
    )
    with patch.object(m, "_get_json", return_value=payload):
        filings = m.list_recent_13f_filings("1067983")

    assert len(filings) == 1
    assert filings[0].form == "13F-HR/A"
    assert filings[0].filing_date == date(2026, 6, 1)


def test_list_recent_13f_filings_empty_when_no_13f_forms():
    payload = _submissions_payload([("10-K", "2026-03-01", "2026-01-01")])
    with patch.object(m, "_get_json", return_value=payload):
        assert m.list_recent_13f_filings("1067983") == []


def test_find_latest_13f_returns_newest_report_date():
    payload = _submissions_payload(
        [
            ("13F-HR", "2026-02-14", "2025-12-31"),
            ("13F-HR", "2026-08-14", "2026-06-30"),
        ]
    )
    with patch.object(m, "_get_json", return_value=payload):
        filing = m.find_latest_13f("1067983")

    assert filing is not None
    assert filing.report_date == date(2026, 6, 30)


def test_find_latest_13f_returns_none_when_no_filings():
    with patch.object(m, "_get_json", return_value=_submissions_payload([])):
        assert m.find_latest_13f("1067983") is None


# ── _process_filer catch-up (backfill bounded by EDGAR's recent window) ───────


_FILER = m.Filer("berkshire_hathaway", "1067983", "Berkshire Hathaway")


def _seed_known_report_date(
    engine, holder: str, ticker: str, report_date: date, cik: str = "1067983",
) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO institutional_holdings
                    (cik, holder_name, ticker, report_date, source)
                VALUES (:cik, :holder, :ticker, :report_date, 'sec_13f_live')
                """
            ),
            {"cik": cik, "holder": holder, "ticker": ticker, "report_date": report_date},
        )


def test_known_report_dates_scoped_to_sec_13f_live_source(holdings_engine):
    _seed_known_report_date(
        holdings_engine, "Berkshire Hathaway", "AAPL", date(2025, 12, 31)
    )
    # A curated/bootstrap row for the same holder+quarter must NOT count as
    # "already ingested" by the live writer — different provenance.
    with holdings_engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO institutional_holdings
                    (holder_name, ticker, report_date, source)
                VALUES ('Berkshire Hathaway', 'MSFT', :report_date, 'sec_13f_curated')
                """
            ),
            {"report_date": date(2024, 12, 31)},
        )
    ingestor = m.SEC13FLiveIngestor(
        engine=holdings_engine, cusip_map=m.CusipTickerMap(data_dirs=[])
    )
    known = ingestor._known_report_dates(_FILER)
    assert known == {date(2025, 12, 31)}


def test_process_filer_backfills_every_missed_quarter(holdings_engine, monkeypatch):
    """A gap of several quarters must not be collapsed to just the latest one."""
    _seed_known_report_date(
        holdings_engine, "Berkshire Hathaway", "AAPL", date(2025, 12, 31)
    )
    q1 = m.LatestFiling(
        accession="ACC-Q1", filing_date=date(2026, 5, 15),
        report_date=date(2026, 3, 31), form="13F-HR",
    )
    q2 = m.LatestFiling(
        accession="ACC-Q2", filing_date=date(2026, 8, 14),
        report_date=date(2026, 6, 30), form="13F-HR",
    )
    monkeypatch.setattr(m, "list_recent_13f_filings", lambda cik: [q2, q1])
    monkeypatch.setattr(m.time, "sleep", lambda *_a, **_k: None)

    def fake_fetch(_reader, _cik, _entry):
        return [{"cusip": "037833100", "value": 10, "shares": 1}]

    monkeypatch.setattr(m._FilingReader, "read_in_full", fake_fetch)

    ingestor = m.SEC13FLiveIngestor(
        engine=holdings_engine, cusip_map=m.CusipTickerMap(data_dirs=[])
    )
    ingestor._cusip_map._map = {"037833100": "AAPL"}

    result = ingestor._process_filer(_FILER)

    assert result.status == "ok"
    assert result.filings_processed == 2
    assert result.rows_written == 2  # one upsert per newly-seen quarter
    assert result.filing.report_date == date(2026, 6, 30)  # newest processed

    with holdings_engine.connect() as conn:
        # sqlite's raw text() DATE column hands back ISO strings, not
        # `date` objects (there is no real DATE type to coerce through) —
        # normalize before comparing, same as production code must for
        # Postgres-vs-sqlite portability.
        report_dates = {
            date.fromisoformat(str(row[0])[:10])
            for row in conn.execute(
                text(
                    "SELECT report_date FROM institutional_holdings "
                    "WHERE holder_name = 'Berkshire Hathaway' AND ticker = 'AAPL'"
                )
            )
        }
    # The pre-seeded 2025-12-31 row (simulating the quarter already on file
    # before this run) must survive untouched alongside the two new ones —
    # the backfill only adds rows for previously-missing report_dates.
    assert report_dates == {date(2025, 12, 31), date(2026, 3, 31), date(2026, 6, 30)}


def test_process_filer_sleeps_before_every_infotable_fetch(holdings_engine, monkeypatch):
    """A sleep must precede *every* filing read, including the first.

    Regression test: the loop used to only sleep when i > 0, so the first
    read per filer fired immediately after the submissions
    request list_recent_13f_filings() just made — no delay between them.
    """
    q1 = m.LatestFiling(
        accession="ACC-Q1", filing_date=date(2026, 5, 15),
        report_date=date(2026, 3, 31), form="13F-HR",
    )
    q2 = m.LatestFiling(
        accession="ACC-Q2", filing_date=date(2026, 8, 14),
        report_date=date(2026, 6, 30), form="13F-HR",
    )
    monkeypatch.setattr(m, "list_recent_13f_filings", lambda cik: [q2, q1])

    calls: list[str] = []
    monkeypatch.setattr(
        m.time, "sleep", lambda *_a, **_k: calls.append("sleep")
    )

    def fake_fetch(_reader, _cik, _entry):
        calls.append("fetch")
        return [{"cusip": "037833100", "value": 10, "shares": 1}]

    monkeypatch.setattr(m._FilingReader, "read_in_full", fake_fetch)

    ingestor = m.SEC13FLiveIngestor(
        engine=holdings_engine, cusip_map=m.CusipTickerMap(data_dirs=[])
    )
    ingestor._cusip_map._map = {"037833100": "AAPL"}

    result = ingestor._process_filer(_FILER)

    assert result.filings_processed == 2
    # Every "fetch" must be immediately preceded by a "sleep" — including
    # the very first one in the loop.
    assert calls == ["sleep", "fetch", "sleep", "fetch"]


def test_process_filer_up_to_date_skips_fetch_entirely(holdings_engine, monkeypatch):
    only_known = m.LatestFiling(
        accession="ACC-KNOWN", filing_date=date(2026, 2, 14),
        report_date=date(2025, 12, 31), form="13F-HR",
    )
    _seed_known_report_date(
        holdings_engine, "Berkshire Hathaway", "AAPL", date(2025, 12, 31)
    )
    monkeypatch.setattr(m, "list_recent_13f_filings", lambda cik: [only_known])
    fetch_mock = MagicMock()
    monkeypatch.setattr(m._FilingReader, "read_in_full", fetch_mock)

    ingestor = m.SEC13FLiveIngestor(
        engine=holdings_engine, cusip_map=m.CusipTickerMap(data_dirs=[])
    )
    result = ingestor._process_filer(_FILER)

    assert result.status == "up_to_date"
    assert result.rows_written == 0
    fetch_mock.assert_not_called()


def test_process_filer_no_filing_when_edgar_has_no_13f(holdings_engine, monkeypatch):
    monkeypatch.setattr(m, "list_recent_13f_filings", lambda cik: [])

    ingestor = m.SEC13FLiveIngestor(
        engine=holdings_engine, cusip_map=m.CusipTickerMap(data_dirs=[])
    )
    result = ingestor._process_filer(_FILER)

    assert result.status == "no_filing"
    assert result.rows_written == 0


# ── GD0 §6 item 4 coordinator fix: continuity/upserts must key on cik,  ───────
# ── not the (correctable) display_name -- regression tests, 2026-09-28  ───────


def test_known_report_dates_recognizes_a_renamed_filer_by_cik(holdings_engine):
    # Historical rows were written under the OLD display_name (pre-fix).
    _seed_known_report_date(
        holdings_engine, "Citadel Advisors", "AAPL", date(2025, 12, 31),
        cik="1423053",
    )
    renamed_filer = m.Filer("citadel", "1423053", "Citadel Advisors LLC")
    ingestor = m.SEC13FLiveIngestor(
        engine=holdings_engine, cusip_map=m.CusipTickerMap(data_dirs=[])
    )
    # Continuity must be recognized by cik even though display_name changed.
    known = ingestor._known_report_dates(renamed_filer)
    assert known == {date(2025, 12, 31)}


def test_renamed_filer_rerun_inserts_zero_rows(holdings_engine, monkeypatch):
    """The exact scenario the coordinator flagged: a filer whose
    display_name changed must still be recognized as up to date by cik, and
    a re-run must insert zero rows -- not re-pull and duplicate the whole
    history under the new name."""
    _seed_known_report_date(
        holdings_engine, "Citadel Advisors", "AAPL", date(2025, 12, 31),
        cik="1423053",
    )
    only_known = m.LatestFiling(
        accession="ACC-KNOWN", filing_date=date(2026, 2, 14),
        report_date=date(2025, 12, 31), form="13F-HR",
    )
    renamed_filer = m.Filer("citadel", "1423053", "Citadel Advisors LLC")
    monkeypatch.setattr(m, "list_recent_13f_filings", lambda cik: [only_known])
    fetch_mock = MagicMock()
    monkeypatch.setattr(m._FilingReader, "read_in_full", fetch_mock)

    ingestor = m.SEC13FLiveIngestor(
        engine=holdings_engine, cusip_map=m.CusipTickerMap(data_dirs=[])
    )
    result = ingestor._process_filer(renamed_filer)

    assert result.status == "up_to_date"
    assert result.rows_written == 0
    fetch_mock.assert_not_called()

    with holdings_engine.connect() as conn:
        count = conn.execute(
            text("SELECT count(*) FROM institutional_holdings WHERE cik = '1423053'")
        ).scalar()
    # Still exactly the one pre-seeded row -- no duplicate under the new name.
    assert count == 1


def test_upsert_refuses_to_write_under_a_new_name_when_old_name_exists_same_quarter(
    holdings_engine,
):
    """Write-side backstop: even if something bypasses the cik-scoped
    continuity check (e.g. an explicit ``filers=`` override reprocessing an
    already-known quarter), the upsert itself must refuse to create a
    second holder_name key for the same (cik, report_date) instead of
    silently duplicating the underlying 13F fact."""
    _seed_known_report_date(
        holdings_engine, "Citadel Advisors", "AAPL", date(2025, 12, 31),
        cik="1423053",
    )
    renamed_filer = m.Filer("citadel", "1423053", "Citadel Advisors LLC")
    filing = m.LatestFiling(
        accession="ACC-X", filing_date=date(2026, 2, 14),
        report_date=date(2025, 12, 31), form="13F-HR",
    )
    matched = [({"cusip": "037833100", "shares": 100, "value": 1000}, "AAPL")]

    ingestor = m.SEC13FLiveIngestor(
        engine=holdings_engine, cusip_map=m.CusipTickerMap(data_dirs=[])
    )
    rows_written = ingestor._write_quarter(renamed_filer, filing, matched).rows

    assert rows_written == 0
    with holdings_engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT holder_name FROM institutional_holdings "
                "WHERE cik = '1423053' AND report_date = '2025-12-31'"
            )
        ).fetchall()
    # Still exactly the one row, still under the OLD name -- no duplicate,
    # no silent overwrite under the new name either.
    assert [r[0] for r in rows] == ["Citadel Advisors"]


def test_upsert_writes_normally_for_a_new_report_date_despite_old_rows_elsewhere(
    holdings_engine,
):
    """The guard is scoped to (cik, report_date), not the filer as a whole
    -- a brand-new quarter must write under the corrected name immediately,
    even though older quarters for the same cik are still under the old
    name (and awaiting the one-time relabel)."""
    _seed_known_report_date(
        holdings_engine, "Citadel Advisors", "MSFT", date(2025, 9, 30),
        cik="1423053",
    )
    renamed_filer = m.Filer("citadel", "1423053", "Citadel Advisors LLC")
    filing = m.LatestFiling(
        accession="ACC-NEW", filing_date=date(2026, 5, 15),
        report_date=date(2026, 3, 31), form="13F-HR",
    )
    matched = [({"cusip": "037833100", "shares": 100, "value": 1000}, "AAPL")]

    ingestor = m.SEC13FLiveIngestor(
        engine=holdings_engine, cusip_map=m.CusipTickerMap(data_dirs=[])
    )
    rows_written = ingestor._write_quarter(renamed_filer, filing, matched).rows

    assert rows_written == 1
    with holdings_engine.connect() as conn:
        row = conn.execute(
            text(
                "SELECT holder_name FROM institutional_holdings "
                "WHERE cik = '1423053' AND report_date = '2026-03-31'"
            )
        ).one()
    assert row[0] == "Citadel Advisors LLC"


def test_upsert_no_collision_when_no_existing_rows_for_this_cik(holdings_engine):
    """A brand-new filer with no prior rows at all must never be blocked."""
    filer = m.Filer("some_new_filer", "9999999", "Some New Filer LLC")
    filing = m.LatestFiling(
        accession="ACC-BRANDNEW", filing_date=date(2026, 5, 15),
        report_date=date(2026, 3, 31), form="13F-HR",
    )
    matched = [({"cusip": "037833100", "shares": 100, "value": 1000}, "AAPL")]

    ingestor = m.SEC13FLiveIngestor(
        engine=holdings_engine, cusip_map=m.CusipTickerMap(data_dirs=[])
    )
    rows_written = ingestor._write_quarter(filer, filing, matched).rows
    assert rows_written == 1
