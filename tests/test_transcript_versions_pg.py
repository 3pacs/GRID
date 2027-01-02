"""Every received version of a transcript is kept, with its own receipt (GRID #1960), on PostgreSQL.

The real puller write path, the migration's own SQL and the real as-of reader. Skips without
GRID_TEST_DB_URL (the "PostgreSQL tests" workflow sets it and fails on a skip).
"""

from __future__ import annotations

import json
import os
import threading
from datetime import date, datetime, timedelta, timezone
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError

from ingestion import av_transcript_plan as plan
from ingestion.av_transcript_plan import TranscriptPeriod
from ingestion.earnings_events_puller import EarningsEventsPuller
from ingestion.transcript_versions import sha256_text
from intelligence.earnings_transcript_analyzer import EarningsTranscriptAnalyzer
from tests.transcript_versions_support import create_versions_table

pytestmark = pytest.mark.xdist_group("postgres")

PERIOD = TranscriptPeriod("2026Q3", date(2026, 6, 27), date(2026, 7, 31), "0000000001-26-000001")
GOOD = "We delivered strong record growth and we are confident in our outlook. " * 8
CORRECTED = "We saw weak demand, a decline in margin and a challenging quarter ahead. " * 8
OLD = datetime(2026, 11, 21, 6, 4, 20, tzinfo=timezone.utc)


@pytest.fixture
def engine():
    url = os.environ.get("GRID_TEST_DB_URL")
    if not url:
        pytest.skip("GRID_TEST_DB_URL is required for disposable PostgreSQL proof")
    parsed = make_url(url)
    if parsed.host not in {"localhost", "127.0.0.1"} or "test" not in (parsed.database or ""):
        pytest.fail("needs a local disposable test database")
    schema = "transcripts_" + uuid4().hex[:12]
    admin = create_engine(url)
    with admin.begin() as conn:
        conn.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
    eng = create_engine(url, connect_args={"options": f"-csearch_path={schema}"})
    with eng.begin() as conn:
        # Columns and unique key as on the production table, read 2026-12-29.
        conn.execute(text("""
            CREATE TABLE source_catalog (id serial PRIMARY KEY, name text NOT NULL UNIQUE,
                                         active boolean NOT NULL DEFAULT true, last_pull_at timestamptz);
            INSERT INTO source_catalog (name) VALUES ('earnings_events');
            CREATE TABLE earnings_events (
                id bigserial PRIMARY KEY, ticker text NOT NULL, cik text, event_type text NOT NULL,
                filing_date date NOT NULL, period_end date, fiscal_quarter text, accession text,
                url text, title text, summary text, full_text text, sentiment text, confidence real,
                raw_payload jsonb, source text NOT NULL DEFAULT 'SEC_EDGAR',
                created_at timestamptz NOT NULL DEFAULT now(),
                UNIQUE (ticker, event_type, filing_date, fiscal_quarter))
        """))
        create_versions_table(conn)
        create_versions_table(conn)                      # a second upgrade changes nothing
    yield eng
    eng.dispose()
    with admin.begin() as conn:
        conn.exec_driver_sql(f'DROP SCHEMA "{schema}" CASCADE')
    admin.dispose()


@pytest.fixture
def pull(engine, tmp_path, monkeypatch):
    """Receive one provider answer through the puller; returns (inserted, stop reason)."""
    monkeypatch.setattr("ingestion.earnings_events_puller.time.sleep", lambda _: None)

    def receive(body, *, period=PERIOD, speaker="CEO"):
        puller = EarningsEventsPuller(engine, av_api_key="synthetic", av_max_calls=1,
                                      av_state_path=tmp_path / f"{uuid4().hex}.db")
        monkeypatch.setattr(puller, "fetch_av_transcript", lambda t, q: {
            "symbol": t, "quarter": q, "transcript": [{"speaker": speaker, "content": body, "sentiment": "0.5"}]})
        counts = {"AAPL": {"transcripts_inserted": 0}}
        calls, inserted = puller._pull_planned_transcripts({"AAPL": ("AAPL", period)}, counts, {})
        assert calls == 1
        return inserted, puller._av_stop_reason
    return receive


def rows(engine, sql, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).fetchall()


def versions(engine):
    return rows(engine, "SELECT version_no, full_text, received_at, receipt_basis, response, response_sha256, "
                        "raw_payload FROM earnings_transcript_versions ORDER BY id")


def analyses(engine, as_of=None):
    result = EarningsTranscriptAnalyzer(engine).run_av_analysis(as_of=as_of, days_back=3650)
    assert result["status"] == "ok"
    return result["analyses"]


def store_old_row(engine, body=GOOD, created=OLD, **payload):
    """A row as the puller wrote it before the versions table existed."""
    raw = {"symbol": "AAPL", "quarter": PERIOD.quarter, "observed_at": OLD.isoformat(),
           "filing_date_basis": "matched_sec_filing_not_call_date",
           "fiscal_period_source": "SEC_EDGAR_Fundamentals",
           "fiscal_period_accession": PERIOD.accession, **payload}
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO earnings_events (ticker, event_type, filing_date, period_end, fiscal_quarter, full_text, "
            "raw_payload, source, created_at) VALUES ('AAPL', 'EARNINGS_CALL', :filed, :end, :quarter, :body, "
            "CAST(:raw AS jsonb), 'ALPHAVANTAGE', :created)"),
            {"filed": PERIOD.filed, "end": PERIOD.period_end, "quarter": PERIOD.quarter, "body": body,
             "raw": json.dumps(raw), "created": created})


def test_a_corrected_transcript_leaves_an_earlier_as_of_read_unchanged(engine, pull):
    assert pull(GOOD) == (1, None)
    [first] = versions(engine)
    before = analyses(engine, as_of=first.received_at)

    assert pull(CORRECTED) == (0, None)
    one, two = versions(engine)
    assert one == first and two.version_no == 2 and two.received_at > one.received_at
    assert (one.full_text, two.full_text) == (GOOD.strip(), CORRECTED.strip())

    again = analyses(engine, as_of=first.received_at)
    drop = {"computed_at"}
    assert [{k: v for k, v in a.items() if k not in drop} for a in again] == \
           [{k: v for k, v in a.items() if k not in drop} for a in before]
    assert again[0]["transcript_version"] == 1 and again[0]["overall_tone"] > 0

    just_before = analyses(engine, as_of=two.received_at - timedelta(microseconds=1))
    assert [a["transcript_version"] for a in just_before] == [1]
    [now] = analyses(engine)                                    # one analysis, not one per version
    assert now["transcript_version"] == 2 and now["overall_tone"] < 0
    assert now["known_at"] == two.received_at.isoformat()
    assert analyses(engine, as_of=first.received_at - timedelta(microseconds=1)) == []


def test_the_same_answer_read_again_adds_nothing_and_moves_no_receipt(engine, pull):
    pull(GOOD)
    held = versions(engine), rows(engine, "SELECT * FROM earnings_events")
    assert pull(GOOD) == (0, None)
    assert (versions(engine), rows(engine, "SELECT * FROM earnings_events")) == held


def test_an_answer_that_goes_back_to_an_earlier_text_is_a_third_version(engine, pull):
    for body in (GOOD, CORRECTED, GOOD):
        pull(body)
    assert [v.version_no for v in versions(engine)] == [1, 2, 3]
    assert analyses(engine)[0]["overall_tone"] > 0


def test_a_change_outside_the_text_is_a_version_too(engine, pull):
    pull(GOOD)
    pull(GOOD, speaker="CFO")
    one, two = versions(engine)
    assert one.full_text == two.full_text and one.response_sha256 != two.response_sha256
    assert json.loads(two.response)["transcript"][0]["speaker"] == "CFO"
    assert sha256_text(two.response) == two.response_sha256       # the stored answer proves its hash


@pytest.mark.parametrize("speaker", ["C\x00EO", "C\ud800EO", float("nan"), 1e22, -0.0])
def test_an_answer_jsonb_would_refuse_or_rewrite_is_kept_exactly(engine, pull, speaker):
    assert pull(GOOD, speaker=speaker) == (1, None)
    [only] = versions(engine)
    assert repr(json.loads(only.response)["transcript"][0]["speaker"]) == repr(speaker)
    assert pull(GOOD, speaker=speaker) == (0, None) and versions(engine) == [only]


def test_a_changed_period_end_does_not_count_the_call_twice(engine, pull):
    pull(GOOD)
    pull(GOOD, period=TranscriptPeriod("2026Q3", date(2026, 6, 30), PERIOD.filed, PERIOD.accession))
    assert [a["period_end"] for a in analyses(engine)] == ["2026-06-30"]


def test_a_row_stored_before_the_table_keeps_its_receipt_when_it_is_replaced(engine, pull):
    store_old_row(engine)
    [alone] = analyses(engine, as_of=OLD)
    assert alone["transcript_version"] is None

    assert pull(CORRECTED) == (0, None)
    one, two = versions(engine)
    assert (one.receipt_basis, one.received_at, one.full_text, one.response) == ("stored_row", OLD, GOOD, None)
    assert one.raw_payload["observed_at"] == OLD.isoformat() and two.receipt_basis == "provider_response"
    [then] = analyses(engine, as_of=OLD)
    assert (then["overall_tone"], then["known_at"]) == (alone["overall_tone"], alone["known_at"])
    assert analyses(engine)[0]["overall_tone"] < 0


@pytest.mark.parametrize("created, observed", [(0, 60), (60, 0)])
def test_an_older_rows_receipt_is_the_later_of_its_two_clocks(engine, pull, created, observed):
    """A row overwritten before this table existed has an old created_at and a newer observed_at."""
    at = {"created": OLD + timedelta(minutes=created), "observed": OLD + timedelta(minutes=observed)}
    store_old_row(engine, created=at["created"], observed_at=at["observed"].isoformat())
    pull(CORRECTED)
    assert versions(engine)[0].received_at == OLD + timedelta(minutes=60)
    assert analyses(engine, as_of=OLD + timedelta(minutes=59)) == []


def test_the_first_answer_for_an_older_stored_row_is_kept_but_the_transcript_is_not_newer(engine, pull):
    store_old_row(engine, body=GOOD.strip())
    assert pull(GOOD) == (0, None)
    one, two = versions(engine)
    assert (one.receipt_basis, one.received_at, two.receipt_basis) == ("stored_row", OLD, "provider_response")
    assert one.full_text == two.full_text and two.response is not None
    [now] = analyses(engine)
    assert (now["transcript_version"], now["known_at"]) == (2, OLD.isoformat())
    pull(GOOD)
    assert versions(engine) == [one, two]


@pytest.mark.parametrize("change", ["period_end = NULL", "full_text = '  '"])
def test_an_unusable_row_without_a_version_does_not_hide_the_held_one(engine, pull, change):
    pull(GOOD)
    with engine.begin() as conn:
        conn.execute(text("UPDATE earnings_events SET " + change + ", raw_payload = jsonb_set(raw_payload, "
                          "'{observed_at}', to_jsonb(CAST(:at AS text)))"),
                     {"at": datetime.now(timezone.utc).isoformat()})
    assert [a["transcript_version"] for a in analyses(engine)] == [1]


@pytest.mark.parametrize("payload", [
    {"filing_date_basis": None}, {"observed_at": None}, {"observed_at": "2026-11-21T06:04:20"},
    {"fiscal_period_accession": " "},
])
def test_an_answer_is_kept_beside_a_stored_row_without_a_verified_receipt(engine, pull, payload):
    store_old_row(engine, **payload)
    held = rows(engine, "SELECT * FROM earnings_events")
    assert pull(CORRECTED) == (1, None) and pull(CORRECTED) == (0, None)
    [one] = versions(engine)
    assert (one.version_no, one.receipt_basis, one.full_text) == (1, "provider_response", CORRECTED.strip())
    assert pull(GOOD) == (0, None) and [v.version_no for v in versions(engine)] == [1, 2]
    assert rows(engine, "SELECT * FROM earnings_events") == held
    assert [a["transcript_version"] for a in analyses(engine)] == [2]


def test_a_transcript_kept_beside_an_unverified_row_is_not_asked_for_again(engine, pull):
    """A row from before verified periods sits on the same key: filed on its calendar quarter's end."""
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO earnings_events (ticker, event_type, filing_date, period_end, fiscal_quarter, full_text, "
            "raw_payload, source) VALUES ('AAPL', 'EARNINGS_CALL', :filed, :filed, :quarter, :body, '{}', "
            "'ALPHAVANTAGE')"), {"filed": PERIOD.filed, "quarter": PERIOD.quarter, "body": GOOD})
    puller = EarningsEventsPuller(engine, av_api_key="synthetic")
    mine, old = (PERIOD.quarter, PERIOD.period_end), (PERIOD.quarter, PERIOD.filed)
    assert puller._stored_transcript_periods("AAPL", [PERIOD]) == (set(), {old})
    assert pull(GOOD) == (1, None)
    assert puller._stored_transcript_periods("AAPL", [PERIOD]) == ({mine}, {old})
    refiled = TranscriptPeriod(PERIOD.quarter, PERIOD.period_end, PERIOD.filed, "0000000001-26-000009")
    assert puller._stored_transcript_periods("AAPL", [refiled]) == (set(), {old})   # a new filing is asked for


def test_a_row_overwritten_by_older_code_is_read_and_then_saved(engine, pull):
    """A rollback runs the old writer again: it replaces the row and adds no version."""
    pull(GOOD)
    late = datetime.now(timezone.utc)
    with engine.begin() as conn:
        conn.execute(text("UPDATE earnings_events SET full_text = :body, raw_payload = jsonb_set(raw_payload, "
                          "'{observed_at}', to_jsonb(CAST(:at AS text)))"), {"body": CORRECTED, "at": late.isoformat()})
    [now] = analyses(engine)
    assert (now["transcript_version"], now["known_at"]) == (None, late.isoformat()) and now["overall_tone"] < 0
    pull(GOOD)
    assert [(v.version_no, v.receipt_basis) for v in versions(engine)] == [
        (1, "provider_response"), (2, "stored_row"), (3, "provider_response")]
    assert versions(engine)[1].received_at == late
    assert analyses(engine, as_of=late)[0]["transcript_version"] == 2


def test_a_version_the_reader_cannot_use_yet_leaves_the_held_one(engine, pull, monkeypatch):
    """The puller's clock runs ahead of the database's: the new version waits, the old one still counts."""
    pull(GOOD)
    ahead = datetime.now(timezone.utc) + timedelta(hours=1)
    real = EarningsEventsPuller._upsert_event
    monkeypatch.setattr(EarningsEventsPuller, "_upsert_event", lambda self, **kw: real(
        self, **{**kw, "raw_payload": {**kw["raw_payload"], "observed_at": ahead.isoformat()}}))
    pull(CORRECTED)
    assert len(versions(engine)) == 2
    assert [a["transcript_version"] for a in analyses(engine)] == [1]


def test_a_fast_clock_on_the_first_version_does_not_bring_it_back_later(engine, pull, monkeypatch):
    real, ahead = EarningsEventsPuller._upsert_event, datetime.now(timezone.utc) + timedelta(seconds=1.5)
    with monkeypatch.context() as patch:
        patch.setattr(EarningsEventsPuller, "_upsert_event", lambda self, **kw: real(
            self, **{**kw, "raw_payload": {**kw["raw_payload"], "observed_at": ahead.isoformat()}}))
        pull(GOOD)
    pull(CORRECTED)
    assert [a["transcript_version"] for a in analyses(engine)] == [2]
    while datetime.now(timezone.utc) <= ahead:
        threading.Event().wait(0.1)
    assert [a["transcript_version"] for a in analyses(engine)] == [2]


def test_a_newer_unusable_text_does_not_bring_the_old_one_back(engine, pull):
    pull(GOOD)
    pull("Withdrawn.")
    assert len(versions(engine)) == 2 and analyses(engine) == []


def test_two_workers_with_the_same_answer_store_one_version(engine):
    start, errors = threading.Barrier(2), []

    def work():
        try:
            puller = EarningsEventsPuller(engine, av_api_key="synthetic")
            start.wait(10)
            puller._upsert_event(
                ticker="AAPL", cik=None, event_type="EARNINGS_CALL", filing_date=PERIOD.filed,
                period_end=PERIOD.period_end, fiscal_quarter=PERIOD.quarter, accession=None, url=None, title=None,
                summary=None, full_text=GOOD, sentiment=None, confidence=0.8, source="ALPHAVANTAGE",
                raw_payload={"fiscal_period_accession": PERIOD.accession}, response={"transcript": [GOOD]})
        except Exception as exc:  # noqa: BLE001 - reported below
            errors.append(exc)

    threads = [threading.Thread(target=work) for _ in range(2)]
    [t.start() for t in threads]
    [t.join(30) for t in threads]
    assert errors == [] and [v.version_no for v in versions(engine)] == [1]


@pytest.mark.parametrize("statement", [
    "UPDATE earnings_transcript_versions SET received_at = received_at - interval '1 day'",
    "DELETE FROM earnings_transcript_versions",
    "TRUNCATE earnings_transcript_versions",
])
def test_the_database_refuses_to_rewrite_a_version(engine, pull, statement):
    pull(GOOD)
    held = versions(engine)
    with pytest.raises(DBAPIError, match="append-only"), engine.begin() as conn:
        conn.execute(text(statement))
    assert versions(engine) == held


def test_a_failure_between_the_two_writes_keeps_neither(engine, pull, monkeypatch):
    pull(GOOD)
    held = versions(engine), rows(engine, "SELECT * FROM earnings_events")
    def refuse(*args, **kwargs):
        raise RuntimeError("no room")
    monkeypatch.setattr("ingestion.transcript_versions._add", refuse)
    assert pull(CORRECTED) == (0, "state_or_storage_error")
    assert (versions(engine), rows(engine, "SELECT * FROM earnings_events")) == held


@pytest.mark.parametrize("column", ["full_text", "response"])
def test_the_database_refuses_a_version_whose_hash_is_wrong(engine, pull, column):
    pull(GOOD)
    copy = ("INSERT INTO earnings_transcript_versions (event_id, version_no, source, ticker, fiscal_quarter, period_end, "
            "filing_date, fiscal_period_accession, received_at, receipt_basis, response, response_sha256, full_text, "
            "text_sha256, raw_payload) SELECT event_id, 2, source, ticker, fiscal_quarter, period_end, filing_date, "
            "fiscal_period_accession, received_at, receipt_basis, response || :r, response_sha256, full_text || :f, "
            "text_sha256, raw_payload FROM earnings_transcript_versions")
    with pytest.raises(DBAPIError, match="hash"), engine.begin() as conn:
        conn.execute(text(copy), {"r": "x" if column == "response" else "", "f": "x" if column == "full_text" else ""})


def test_a_filing_row_is_written_as_before(engine):
    puller = EarningsEventsPuller(engine, av_api_key="synthetic")
    args = dict(ticker="AAPL", cik="1", event_type="10-Q", filing_date=PERIOD.filed, period_end=PERIOD.period_end,
                fiscal_quarter="2026Q2", accession="a", url=None, title="10-Q", summary="s", full_text=None,
                sentiment=None, confidence=0.95, raw_payload={"form": "10-Q"})
    assert puller._upsert_event(**args) is True and puller._upsert_event(**args) is False
    assert versions(engine) == []


def test_text_hash_matches_the_database(engine):
    [(value,)] = rows(engine, "SELECT encode(sha256(convert_to(:t, 'UTF8')), 'hex')", t="Zoë — naïve")
    assert value == sha256_text("Zoë — naïve")


LAST_YEAR = "Greetings, and welcome to the Third Quarter 2025 Earnings Call. " + GOOD
THIS_YEAR = "Greetings, and welcome to the Third Quarter 2026 Earnings Call. " + CORRECTED


def test_last_years_call_is_not_stored_under_this_years_quarter(engine, pull):
    assert pull(LAST_YEAR) == (0, None)
    assert rows(engine, "SELECT 1 FROM earnings_events") == [] and versions(engine) == []
    assert pull(THIS_YEAR) == (1, None)


def test_a_stored_call_from_last_year_is_asked_for_again_and_replaced(engine, pull):
    """Home Depot 2026Q3, stored 2026-11-24, holds the 2025 call: it filled the slot for good."""
    store_old_row(engine, body=LAST_YEAR)
    puller = EarningsEventsPuller(engine, av_api_key="synthetic")
    assert puller._stored_transcript_periods("AAPL", [PERIOD]) == (set(), set())     # missing, not held or blocked
    assert analyses(engine) == []

    assert pull(THIS_YEAR) == (0, None)                          # a revision of the stored row
    assert puller._stored_transcript_periods("AAPL", [PERIOD]) == ({(PERIOD.quarter, PERIOD.period_end)}, set())
    one, two = versions(engine)
    assert (one.full_text, one.received_at, two.full_text) == (LAST_YEAR, OLD, THIS_YEAR.strip())
    [now] = analyses(engine)
    assert now["transcript_version"] == 2
    assert analyses(engine, as_of=OLD + timedelta(hours=1)) == []


HD_WRONG = "263462e84bea3073b76b2224970a0d629c1ec3d2de3a226d7061cd6f3b11d0ef"
AMSC_WRONG = "367c1c7b2a39666524481f3a3d9858c5517e80b7ce2ac53e8f43051285ffdd4a"


@pytest.mark.parametrize(("ticker", "quarter", "known"), [("HD", "2026Q3", HD_WRONG), ("AMSC", "2026Q2", AMSC_WRONG)])
def test_the_two_known_wrong_calls_are_named_by_their_exact_text(engine, monkeypatch, ticker, quarter, known):
    """The wrong text is not in the repository, so a synthetic one stands in for it by its own hash."""
    from gem_hunter import cross_class, gem_rules
    wrong = "Welcome to the Third Quarter 2025 \u2014 caf\u00e9 \u2014 Earnings Call. " * 10
    assert plan.AV_TRANSCRIPT_DATED_SQL.count(known) == 1
    rule = plan.AV_TRANSCRIPT_DATED_SQL.replace(known, sha256_text(wrong))
    monkeypatch.setattr(cross_class, "AV_TRANSCRIPT_DATED_SQL", rule)
    monkeypatch.setattr(gem_rules, "AV_TRANSCRIPT_DATED_SQL", rule)
    verified = json.dumps({"filing_date_basis": "matched_sec_filing_not_call_date"})
    today = datetime.now(timezone.utc)

    def readers(symbol, label, body, event_type="EARNINGS_CALL", source="ALPHAVANTAGE"):
        """(rows counted by cross_class, whether gem_rules has a filing to join) for one stored row."""
        with engine.begin() as conn:
            conn.execute(text("DELETE FROM earnings_events"))
            conn.execute(text(
                "INSERT INTO earnings_events (ticker, event_type, filing_date, fiscal_quarter, full_text, "
                "raw_payload, source) VALUES (:t, :e, CURRENT_DATE, :q, :b, CAST(:p AS jsonb), :s)"),
                {"t": symbol, "e": event_type, "q": label, "b": body, "p": verified, "s": source})
        raw = engine.raw_connection()
        try:
            cur = raw.cursor()
            _, found = cross_class._score_filings(cur, symbol, today - timedelta(days=3), today + timedelta(days=3),
                                                  today + timedelta(days=1))
            sent = []

            class Recent:                                # run only the rule's own recent_filings step
                def execute(self, sql, params=()):
                    sent.append(sql)

                def fetchall(self):
                    return []

            gem_rules.earnings_proximity_gems(Recent())
            cur.execute(sent[0].split("insider_window AS (")[0].rstrip().rstrip(",") + " SELECT ticker FROM recent_filings")
            return found["n"], len(cur.fetchall())
        finally:
            raw.close()

    other = {"HD": "AMSC", "AMSC": "HD"}[ticker]
    assert readers(ticker, quarter, wrong) == (0, 0)
    assert readers(ticker, quarter, wrong + ".") == (1, 1)              # the right call, once it arrives
    assert readers(ticker, quarter, None) == (1, 1)
    assert readers(ticker, "2026Q4", wrong) == (1, 1)
    assert readers(ticker, None, wrong) == (1, 1)
    assert readers(other, quarter, wrong) == (1, 1)
    assert readers(ticker, quarter, wrong, "10-Q", "SEC_EDGAR") == (1, 1)


def test_a_wrong_call_counts_in_a_replay_from_before_it_was_known_to_be_wrong(engine, monkeypatch):
    """Received 2026-11-24, recorded as wrong 2026-12-30 08:57:40 UTC: act on now, grade on then."""
    from gem_hunter import cross_class
    wrong, right = LAST_YEAR, THIS_YEAR
    monkeypatch.setattr(cross_class, "AV_TRANSCRIPT_DATED_SQL",
                        plan.AV_TRANSCRIPT_DATED_SQL.replace(HD_WRONG, sha256_text(wrong)))
    for name in ("_score_insider", "_score_congress", "_score_news", "_score_technical"):
        monkeypatch.setattr(cross_class, name, lambda *a: (0.0, {}))
    received = datetime(2026, 11, 24, 6, 4, 58, tzinfo=timezone.utc)
    verified = json.dumps({"filing_date_basis": "matched_sec_filing_not_call_date"})

    def store(ticker, event_type, quarter, body, payload, source, at):
        with engine.begin() as conn:
            conn.execute(text(
                "INSERT INTO earnings_events (ticker, event_type, filing_date, fiscal_quarter, full_text, sentiment, "
                "confidence, raw_payload, source, created_at) VALUES (:t, :e, '2026-11-20', :q, :b, 'BULL', 0.9, "
                "CAST(:p AS jsonb), :s, :at)"),
                {"t": ticker, "e": event_type, "q": quarter, "b": body, "p": payload, "s": source, "at": at})

    def calls(asof, ticker="HD", known_at=None):
        raw = engine.raw_connection()
        try:
            found = cross_class.cross_class_score(raw.cursor(), ticker, asof_ts=asof, window_days=60, known_at=known_at)
            return found["detail"]["filings"].get("n_call", 0), found["filings"]
        finally:
            raw.close()

    store("HD", "EARNINGS_CALL", "2026Q3", wrong, verified, "ALPHAVANTAGE", received)
    store("HD", "10-Q", "2026Q3", None, "{}", "SEC_EDGAR", received)
    store("LOW", "EARNINGS_CALL", "2026Q3", wrong, verified, "ALPHAVANTAGE", received)
    store("LOW", "EARNINGS_CALL", "2026Q2", "guessed date", "{}", "ALPHAVANTAGE", received)
    held = rows(engine, "SELECT * FROM earnings_events ORDER BY id")
    found_out = datetime(2026, 12, 30, 8, 57, 40, tzinfo=timezone.utc)
    just_before = found_out - timedelta(microseconds=1)

    assert calls(received - timedelta(seconds=1)) == (0, 0.0)                     # not received yet
    assert calls(just_before) == (1, pytest.approx(0.6))                          # what the live score said then
    assert calls(found_out) == (0, pytest.approx(0.4))                            # the 10-Q stays
    assert calls(just_before, known_at=found_out) == (0, pytest.approx(0.4))      # a live decision knows now
    assert calls("2026-12-30T08:57:39Z")[0] == 1 and calls("2026-12-30T00:57:40-08:00")[0] == 0
    for asof in (just_before, found_out):
        assert calls(asof, "LOW")[0] == 1                                         # another ticker; no guessed date
    assert rows(engine, "SELECT * FROM earnings_events ORDER BY id") == held

    with engine.begin() as conn:
        conn.execute(text("UPDATE earnings_events SET full_text = :b WHERE ticker = 'HD' AND event_type = 'EARNINGS_CALL'"),
                     {"b": right})
    assert calls(found_out)[0] == 1
