"""#1051 follow-up: pre-#1051 AV transcript rows that a verified fiscal row supersedes.

Readers that place a call in time drop every legacy row, because its date is a guess
(AV_TRANSCRIPT_DATED_SQL). Calendar readers drop the period-end copies the old mirror made
(EARNINGS_CALENDAR_REAL_ROW_SQL). The reconciliation script reports them and, with --apply, only appends supersession records.
The SQL runs for real on SQLite (>= 3.38 has ``->>``), with JSON text payloads.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import date, datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine, event, text

from ingestion import av_transcript_plan as plan
from scripts import reconcile_av_transcripts as recon

sqlite3.register_adapter(date, lambda d: d.isoformat())

LONG = "Operator: welcome to the call. " * 20

DDL = """
CREATE TABLE earnings_events (
    id INTEGER PRIMARY KEY, ticker TEXT NOT NULL, cik TEXT, event_type TEXT NOT NULL,
    filing_date DATE NOT NULL, period_end DATE, fiscal_quarter TEXT, accession TEXT,
    url TEXT, title TEXT, summary TEXT, full_text TEXT, sentiment TEXT, confidence REAL,
    raw_payload TEXT, source TEXT NOT NULL DEFAULT 'SEC_EDGAR',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (ticker, event_type, filing_date, fiscal_quarter))
"""


def _legacy(quarter: str) -> str:
    return json.dumps({"symbol": "AAPL", "quarter": quarter, "entry_count": 40,
                       "sentiment_source": "alphavantage_average"})


def _verified(quarter: str, **over) -> str:
    p = {"symbol": "AAPL", "quarter": quarter, "entry_count": 40,
         "fiscal_period_source": "SEC_EDGAR_Fundamentals",
         "fiscal_period_accession": "0000320193-26-000077",
         "filing_date_basis": "matched_sec_filing_not_call_date",
         "observed_at": "2026-11-09T05:00:00+00:00", "sentiment_source": "alphavantage_average"}
    p.update(over)
    return json.dumps({k: v for k, v in p.items() if v is not None})


# id, ticker, event_type, filing_date, period_end, fiscal_quarter, full_text, sentiment, raw_payload, source
ROWS = [
    # AAPL fiscal 2026Q3: legacy (calendar end 09-30) + verified twin (fiscal end 06-27)
    (1, "AAPL", "EARNINGS_CALL", "2026-09-30", "2026-09-30", "2026Q3", LONG, "BULL", _legacy("2026Q3"), "ALPHAVANTAGE"),
    (2, "AAPL", "EARNINGS_CALL", "2026-08-01", "2026-06-27", "2026Q3", LONG, "BULL", _verified("2026Q3"), "ALPHAVANTAGE"),
    # AAPL 2026Q4: legacy only -> kept (still the only copy)
    (3, "AAPL", "EARNINGS_CALL", "2026-12-31", "2026-12-31", "2026Q4", LONG, "BULL", _legacy("2026Q4"), "ALPHAVANTAGE"),
    # AAPL 10-Q for fiscal Q3
    (4, "AAPL", "10-Q", "2026-08-01", "2026-06-27", "2026Q2", None, None, None, "SEC_EDGAR"),
    # MSFT 2026Q1: legacy + a twin WITHOUT accession -> not verified, legacy kept
    (5, "MSFT", "EARNINGS_CALL", "2026-09-30", "2026-09-30", "2026Q1", LONG, "BEAR", _legacy("2026Q1"), "ALPHAVANTAGE"),
    (6, "MSFT", "EARNINGS_CALL", "2026-10-29", "2026-09-30", "2026Q1", LONG, "BEAR",
     _verified("2026Q1", fiscal_period_accession=None), "ALPHAVANTAGE"),
    # NVDA 2026Q3: legacy + verified twin, but a different (EDGAR) source on the legacy -> not AV, kept
    (7, "NVDA", "EARNINGS_CALL", "2026-09-30", "2026-09-30", "2026Q3", LONG, None, _legacy("2026Q3"), "SEC_EDGAR"),
    (8, "NVDA", "EARNINGS_CALL", "2026-08-27", "2026-07-27", "2026Q3", LONG, None, _verified("2026Q3"), "ALPHAVANTAGE"),
]


def _postgres_functions(connection, _record):
    """The PostgreSQL functions the reader filter uses."""
    connection.create_function("convert_to", 2, lambda s, _: None if s is None else s.encode("utf-8"))
    connection.create_function("sha256", 1, lambda b: None if b is None else hashlib.sha256(b).digest())
    connection.create_function("encode", 2, lambda b, _: None if b is None else b.hex())


@pytest.fixture
def engine():
    eng = create_engine("sqlite://")
    event.listen(eng, "connect", _postgres_functions)
    with eng.begin() as conn:
        conn.execute(text(DDL))
        for r in ROWS:
            conn.execute(text(
                "INSERT INTO earnings_events (id, ticker, event_type, filing_date, period_end, fiscal_quarter, "
                "full_text, sentiment, raw_payload, source, confidence) "
                "VALUES (:id, :t, :et, :fd, :pe, :fq, :ft, :s, :rp, :src, 0.8)"),
                dict(zip(("id", "t", "et", "fd", "pe", "fq", "ft", "s", "rp", "src"), r)))
    yield eng
    eng.dispose()


def _snapshot(eng):
    with eng.connect() as conn:
        return conn.execute(text("SELECT * FROM earnings_events ORDER BY id")).fetchall()


def test_fragments_are_fixed_sql_text():
    for frag in (plan.AV_VERIFIED_PROVENANCE_SQL, plan.AV_LEGACY_ROW_SQL, plan.AV_TWIN_JOIN_SQL, plan.AV_KNOWN_WRONG_CALL_SQL,
                 plan.AV_TRANSCRIPT_DATED_SQL, plan.AV_TRANSCRIPT_DATED_BEFORE_SQL,
                 plan.EARNINGS_CALENDAR_REAL_ROW_SQL):
        assert "%" not in frag and "{" not in frag and ":" not in frag   # safe in psycopg %s and text() queries


def test_reader_predicate_drops_every_row_with_a_guessed_date(engine):
    with engine.connect() as conn:
        kept = [r[0] for r in conn.execute(text(
            "SELECT e.id FROM earnings_events e WHERE 1 = 1" + plan.AV_TRANSCRIPT_DATED_SQL + "ORDER BY e.id"))]
    assert kept == [2, 4, 6, 7, 8]                # legacy AV rows 1, 3 and 5 go


class _PsycopgLikeCursor:
    """sqlite3 cursor that accepts psycopg's %s placeholders."""

    def __init__(self, eng):
        self.raw = eng.raw_connection()
        self.cur = self.raw.cursor()
        self.sql: list[str] = []

    def execute(self, sql, params=()):
        self.sql.append(sql)
        self.cur.execute(sql.replace("%s", "?"), tuple(params))

    def fetchall(self):
        return self.cur.fetchall()


def _filings(engine, ticker, known_at):
    from gem_hunter import cross_class as cc
    return cc._score_filings(_PsycopgLikeCursor(engine), ticker, datetime(2026, 7, 1, tzinfo=timezone.utc),
                             datetime(2026, 12, 31, tzinfo=timezone.utc), known_at)


def _receive(engine, event_id, at):
    with engine.begin() as conn:
        conn.execute(text("UPDATE earnings_events SET created_at = :at WHERE id = :id"), {"at": at, "id": event_id})


def test_cross_class_filings_lane_leaves_out_calls_with_a_guessed_date(engine):
    _, found = _filings(engine, "AAPL", datetime.now(timezone.utc))
    assert (found["n_call"], found["n_10kq"]) == (1, 1)      # the verified call and the 10-Q


def test_a_filing_counts_only_once_it_was_received(engine):
    """Filed in August, received in November: an August replay must not see it."""
    _receive(engine, 2, "2026-08-02T00:00:00+00:00")         # the row's answer dates from 2026-11-09 05:00 UTC
    _receive(engine, 4, "2026-11-09T00:00:00+00:00")
    assert _filings(engine, "AAPL", datetime(2026, 8, 5, tzinfo=timezone.utc)) == (
        0.0, {"n": 0, "n_received_later": 2})
    score, found = _filings(engine, "AAPL", datetime(2026, 11, 9, 4, 59, tzinfo=timezone.utc))
    assert (score, found["n_10kq"], found["n_call"], found["n_received_later"]) == (0.4, 1, 0, 1)
    score, found = _filings(engine, "AAPL", datetime(2026, 11, 9, 5, 0, tzinfo=timezone.utc))
    assert (score, found["n_call"], found["n_received_later"]) == (pytest.approx(0.6), 1, 0)


def test_a_receipt_time_that_cannot_be_read_is_not_a_receipt(engine):
    with engine.begin() as conn:
        conn.execute(text("UPDATE earnings_events SET raw_payload = :p WHERE id = 2"),
                     {"p": _verified("2026Q3", observed_at="malformed")})
    _, found = _filings(engine, "AAPL", datetime.now(timezone.utc))
    assert (found["n_10kq"], found["n_call"], found["n_received_later"]) == (1, 0, 1)


def test_a_replay_cuts_off_at_its_own_date_and_the_live_gate_at_now(monkeypatch):
    from gem_hunter import cross_class as cc
    seen = []
    for name in ("_score_insider", "_score_congress", "_score_news", "_score_technical"):
        monkeypatch.setattr(cc, name, lambda *a: (0.0, {}))
    monkeypatch.setattr(cc, "_score_filings", lambda *a: (seen.append(a[4]), (0.0, {}))[1])
    monkeypatch.setattr(cc, "extract_tickers_from_gem", lambda cur, g: ["AAPL"])
    cc.cross_class_score(None, "AAPL", asof_ts="2026-08-05")
    before = datetime.now(timezone.utc)
    cc.validate_cross_class(None, {"evidence": {"date": "2026-08-05"}})
    assert seen[0] == datetime(2026, 8, 5, tzinfo=timezone.utc)
    assert before <= seen[1] <= datetime.now(timezone.utc)


# ── earnings_calendar: the copies the old mirror made of fiscal period ends ─────────────────

CALENDAR_DDL = """
CREATE TABLE earnings_calendar (
    ticker TEXT NOT NULL, earnings_date DATE NOT NULL, fiscal_quarter TEXT, eps_estimate REAL, eps_actual REAL,
    eps_surprise_pct REAL, revenue_estimate REAL, revenue_actual REAL, revenue_surprise_pct REAL,
    classification TEXT, reported BOOLEAN DEFAULT FALSE, raw_payload TEXT, pull_timestamp TEXT)
"""


def _calendar(engine, ticker, **values):
    row = {"ticker": ticker, "earnings_date": date(2026, 12, 31), "eps_estimate": None, "eps_actual": None,
           "revenue_estimate": None, "reported": True, "raw_payload": None, **values}
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO earnings_calendar (ticker, earnings_date, eps_estimate, eps_actual, revenue_estimate, "
            "reported, raw_payload) VALUES (:ticker, :earnings_date, :eps_estimate, :eps_actual, "
            ":revenue_estimate, :reported, :raw_payload)"), row)


def test_a_fiscal_period_end_is_not_an_upcoming_earnings_date(engine):
    """2026-12-30: NVDA was scored as one day from earnings because its quarter label ended 12-31."""
    from intelligence import catalyst_aggregator as ca
    with engine.begin() as conn:
        conn.execute(text(CALENDAR_DDL))
    _calendar(engine, "NVDA")                                       # the mirror's copy
    _calendar(engine, "EST", eps_estimate=1.5)                      # a real date that landed on a copy
    _calendar(engine, "REV", revenue_estimate=2e9)
    _calendar(engine, "OUT", eps_estimate=1.5, eps_actual=1.6)      # reported that day
    _calendar(engine, "SET", reported=False)                        # scheduled, no estimate yet
    _calendar(engine, "ASK", raw_payload='{"eps_estimate": null}')  # the provider listed the date
    events = ca._read_earnings_events(engine, start=date(2026, 6, 1), end=date(2026, 12, 31))
    assert sorted(e.ticker for e in events) == ["ASK", "EST", "OUT", "REV", "SET"]
    # and nothing from earnings_events, whose AAPL rows have period ends in the window


def test_every_calendar_reader_leaves_the_copies_out(monkeypatch):
    """The copy is the next and the latest "reported" date NVDA has; no reader may show it."""
    from ingestion.altdata import earnings_calendar as cal
    from intelligence import causation_graph as graph
    from intelligence import earnings_intel as ei
    from intelligence.adapters.earnings_adapter import EarningsAdapter

    sqlite3.register_converter("DATE", lambda b: date.fromisoformat(b.decode()))
    eng = create_engine("sqlite://", connect_args={"detect_types": sqlite3.PARSE_DECLTYPES})
    # SQLite's CURRENT_DATE is the UTC day, so the days around today are UTC days too.
    now = datetime.now(timezone.utc)

    def day(n):
        return now.date() + timedelta(days=n)

    with eng.begin() as conn:
        conn.execute(text(CALENDAR_DDL))
        conn.execute(text("CREATE TABLE earnings_predictions (id TEXT, ticker TEXT, earnings_date DATE, "
                          "predicted_direction TEXT, predicted_move_pct REAL, confidence REAL, verdict TEXT)"))
    for n in (2, -3, -90):
        _calendar(eng, "NVDA", earnings_date=day(n))
    _calendar(eng, "NVDA", earnings_date=day(10), eps_estimate=2.0, reported=False)
    _calendar(eng, "NVDA", earnings_date=day(-20), eps_estimate=1.0, eps_actual=1.2)
    with eng.begin() as conn:
        conn.execute(text("UPDATE earnings_calendar SET classification = 'beat', eps_surprise_pct = 20 "
                          "WHERE eps_actual IS NOT NULL"))
    real_next, real_last = day(10).isoformat(), day(-20).isoformat()

    assert [r["earnings_date"] for r in cal.get_upcoming_earnings(eng)] == [real_next]
    assert [r["earnings_date"] for r in cal.get_recent_earnings(eng, days_back=120)] == [real_last]
    assert [r["earnings_date"] for r in cal.get_earnings_history(eng, "NVDA")] == [real_next, real_last]

    monkeypatch.setattr(ei, "_ensure_tables", lambda engine: None)
    monkeypatch.setattr(ei, "_earnings_move_pct", lambda *a: None)
    assert [r["earnings_date"] for r in ei.get_earnings_calendar(eng)] == [real_next]
    surprise = ei.analyze_earnings_surprise(eng, "NVDA")
    assert surprise["earnings_date"] == real_last
    assert (surprise["historical"]["beat_rate"], surprise["historical"]["total_quarters"]) == (1.0, 1)

    for name in ("_get_iv_data", "_get_sector_momentum", "_get_insider_signal", "_get_congressional_signal",
                 "_store_prediction"):
        monkeypatch.setattr(ei, name, lambda *a: None)
    predicted = ei.predict_earnings_reaction(eng, "NVDA")
    assert (predicted["earnings_date"], predicted["historical_beat_rate"]) == (real_next, 1.0)

    with eng.begin() as conn:                      # a prediction made for a copy's day is never graded on it
        conn.execute(text("DELETE FROM earnings_predictions"))
        conn.execute(text("INSERT INTO earnings_predictions (id, ticker, earnings_date, predicted_direction, "
                          "verdict) VALUES ('copy', 'NVDA', :copy, 'up', 'pending'), "
                          "('real', 'NVDA', :real, 'up', 'pending')"), {"copy": day(-3), "real": day(-20)})
    graded = []
    monkeypatch.setattr(ei, "_earnings_move_pct", lambda *a: 1.0)
    monkeypatch.setattr(ei, "_score_prediction", lambda engine, pred_id, *a: graded.append(pred_id))
    assert ei._score_pending_predictions(eng) == 1 and graded == ["real"]

    upcoming = [s for s in EarningsAdapter()._build_signals(eng, now) if "upcoming" in s.provenance]
    assert [s.metadata["report_date"] for s in upcoming] == [real_next]
    links = graph._search_upstream_by_type(eng, "NVDA", "earnings", day(0), 30)
    assert [link.action_date for link in links] == [real_last]
    eng.dispose()


def test_gem_rules_recent_filings_carries_the_predicate():
    from gem_hunter import gem_rules as gr

    class Cur:
        def __init__(self):
            self.sql = []

        def execute(self, sql, params=None):
            self.sql.append(sql)

        def fetchall(self):
            return []

    cur = Cur()
    assert gr.earnings_proximity_gems(cur) == []
    recent = cur.sql[0].split("insider_window AS")[0]
    assert "FROM earnings_events e" in recent and plan.AV_TRANSCRIPT_DATED_SQL in recent
    assert recent.index(plan.AV_TRANSCRIPT_DATED_SQL) < recent.index("GROUP BY ticker")
    assert "filing_date <= CURRENT_DATE" in recent              # a future date is not a recent filing


def test_dry_run_reports_and_writes_nothing(engine):
    before = _snapshot(engine)
    report = recon.reconcile(engine)
    assert report["mode"] == "dry_run" and report["written"] == 0 and report["count"] == 1
    [entry] = report["superseded"]
    assert entry["legacy_event_id"] == 1 and entry["superseded_by_event_id"] == 2
    assert entry["legacy_period_end"] == "2026-09-30" and entry["verified_period_end"] == "2026-06-27"
    assert entry["same_text"] is True and entry["fiscal_period_accession"] == "0000320193-26-000077"
    assert _snapshot(engine) == before
    with engine.connect() as conn:
        assert conn.execute(text(
            "SELECT count(*) FROM sqlite_master WHERE name = 'earnings_event_supersessions'")).scalar() == 0


def test_apply_only_appends_supersession_records_and_is_idempotent(engine):
    before = _snapshot(engine)
    first = recon.reconcile(engine, apply=True, run_tag="av-recon-20261121")
    assert first["written"] == 1 and first["already_recorded"] == 0
    again = recon.reconcile(engine, apply=True, run_tag="av-recon-rerun")
    assert again["written"] == 0 and again["already_recorded"] == 1
    assert _snapshot(engine) == before                 # earnings_events untouched
    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT legacy_event_id, superseded_by_event_id, ticker, fiscal_quarter, run_tag "
            "FROM earnings_event_supersessions")).fetchall()
    assert rows == [(1, 2, "AAPL", "2026Q3", "av-recon-20261121")]   # first record kept, never rewritten


def test_ticker_filter_and_input_validation(engine):
    assert recon.reconcile(engine, ticker="MSFT")["count"] == 0
    assert recon.reconcile(engine, ticker="AAPL")["count"] == 1
    with pytest.raises(ValueError):
        recon.reconcile(engine, ticker="aapl; drop table x")
    with pytest.raises(ValueError):
        recon.reconcile(engine, apply=True)               # no run tag
    with pytest.raises(ValueError):
        recon.reconcile(engine, apply=True, run_tag="bad tag with spaces")


def test_two_verified_twins_pick_the_earliest_and_count_both(engine):
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO earnings_events (id, ticker, event_type, filing_date, period_end, fiscal_quarter, "
            "full_text, raw_payload, source) VALUES (9, 'AAPL', 'EARNINGS_CALL', '2026-08-15', '2026-06-27', "
            "'2026Q3', :ft, :rp, 'ALPHAVANTAGE')"), {"ft": LONG + "amended", "rp": _verified("2026Q3")})
    [entry] = recon.reconcile(engine)["superseded"]
    assert entry["superseded_by_event_id"] == 2 and entry["verified_twins"] == 2
