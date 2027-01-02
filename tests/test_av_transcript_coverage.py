"""Offline contract tests. Run with --noconftest; no provider/DB credentials."""
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from unittest.mock import MagicMock

import pytest
import requests

from ingestion.av_transcript_plan import TranscriptPeriod, TranscriptState, verified_periods
from ingestion.earnings_events_puller import EarningsEventsPuller


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("Network access forbidden in offline tests")
    monkeypatch.setattr("socket.socket.connect", denied)


def fact(year=2026, fp="Q3", end="2026-06-27", filed="2026-07-31", accession="a"):
    return dict(fiscal_year=year, fiscal_period=fp, period_end=end, filed=filed, accession=accession)


def filing(p, form="10-Q"):
    return dict(norm_form=form, accession=p["accession"],
                period=date.fromisoformat(p["period_end"]), filed=date.fromisoformat(p["filed"]))


@pytest.mark.parametrize("p,form,quarter", [
    (fact(), "10-Q", "2026Q3"),  # Apple June quarter, not calendar Q2.
    (fact(2027, "Q1", "2026-04-26", "2026-05-28"), "10-Q", "2027Q1"),
    (fact(2026, "FY", "2026-01-31", "2026-03-15"), "10-K", "2026Q4"),
    (fact(2026, "Q1", "2026-03-31", "2026-04-30"), "10-Q", "2026Q1"),
])
def test_fiscal_not_calendar(p, form, quarter):
    result = verified_periods([p], [filing(p, form)], date(2026, 11, 7))
    assert result[0].quarter == quarter
    assert result[0].period_end == date.fromisoformat(p["period_end"])


@pytest.mark.parametrize("change", [
    {"fiscal_year": None}, {"fiscal_year": True}, {"fiscal_year": "bad"},
    {"fiscal_year": 2099}, {"fiscal_period": "Q9"}, {"fiscal_period": "FY"},
    {"period_end": "2025-06-27"}, {"accession": "comparative"},
    {"filed": "2026-08-01"}, {"period_end": "bad"},
])
def test_unverified_metadata_is_not_requested(change):
    p = fact()
    assert verified_periods([{**p, **change}], [filing(p)], date(2026, 11, 7)) == []


def test_conflicting_labels_fail_closed():
    p = fact()
    assert verified_periods([p, {**p, "fiscal_period": "Q2"}], [filing(p)], date(2026, 11, 7)) == []


def test_future_filing_is_not_known():
    p = fact(filed="2026-12-01")
    assert verified_periods([p], [filing(p)], date(2026, 11, 7)) == []


def test_amendments_use_original_stable_date():
    p = fact()
    amended = {**p, "filed": "2026-08-01", "accession": "b"}
    result = verified_periods([amended, p], [filing(amended), filing(p)], date(2026, 11, 7))
    assert len(result) == 1 and result[0].filed == date(2026, 7, 31)


def test_persisted_rotation_including_empty_and_failed_attempts(tmp_path):
    path = tmp_path / "state.db"
    keys = ["AAA|7973|1", "AAA|7973|2", "ZZZ|7973|1"]
    attempted = []
    for n in range(7):
        # New process each time; reservation itself advances, regardless of response.
        state = TranscriptState(path, 5, None)
        attempted.append(state.reserve(keys, now=1000+n*20)[0])
    assert attempted == keys * 2 + keys[:1]


def test_changed_universe_resume_and_wrap(tmp_path):
    state = TranscriptState(tmp_path / "state.db", 5, None)
    assert state.reserve(["AAA", "BBB"], 1000)[0] == "AAA"
    assert state.reserve(["AAC", "CCC"], 1020)[0] == "AAC"
    assert state.reserve(["CCC"], 1040)[0] == "CCC"
    assert state.reserve(["AAA", "CCC"], 1060)[0] == "AAA"


def test_daily_budget_pacing_and_utc_rollover(tmp_path):
    state = TranscriptState(tmp_path / "state.db", 120, 2)
    assert state.reserve(["a", "b"], 1000) == ("a", 0)
    assert state.reserve(["a", "b"], 1000) == ("b", .5)
    assert TranscriptState(state.path, 120, 2).reserve(["a"], 1001) is None
    assert state.reserve(["a"], 86400) == ("a", 0)


def test_never_charge_tomorrow_slot_to_today(tmp_path):
    state = TranscriptState(tmp_path / "state.db", 5, None)
    assert state.reserve(["a"], 86399) == ("a", 0)
    assert state.reserve(["b"], 86399) is None


def test_concurrent_reservations_honor_shared_budget(tmp_path):
    path = tmp_path / "state.db"
    TranscriptState(path, 120, 7)
    def reserve(_):
        return TranscriptState(path, 120, 7).reserve(["a", "b", "c"], 1000)
    with ThreadPoolExecutor(max_workers=6) as pool:
        results = [r for r in pool.map(reserve, range(20)) if r]
    assert len(results) == 7
    assert sorted(r[1] for r in results) == [n*.5 for n in range(7)]


@pytest.mark.parametrize("rate", [0, -1, float("nan"), float("inf")])
def test_invalid_rate_fails_closed(tmp_path, rate):
    with pytest.raises(ValueError):
        TranscriptState(tmp_path / "state.db", rate, None)


FIXED_NOW = 1797940800.0  # 2026-12-22T12:00:00Z


@pytest.fixture
def puller(tmp_path, monkeypatch):
    monkeypatch.setattr("ingestion.base.BasePuller._resolve_source_id", lambda self: 1)
    monkeypatch.setattr("ingestion.earnings_events_puller.time.sleep", lambda _: None)
    # A fixed midday clock. With sleep stubbed, a run's next pacing slot is
    # `now + interval`; near 00:00 UTC that slot falls on the next day, and
    # `TranscriptState.reserve` rightly refuses it, so the test depended on the
    # time of day it ran (seen in CI on 2026-12-22 at 23:59Z).
    monkeypatch.setattr("ingestion.av_transcript_plan.time.time", lambda: FIXED_NOW)
    p = EarningsEventsPuller(MagicMock(), av_api_key="synthetic-secret", av_max_calls=2,
                             av_state_path=tmp_path / "state.db")
    return p


def response(monkeypatch, data=None, status=200):
    r = MagicMock(status_code=status)
    r.json.return_value = data
    monkeypatch.setattr("ingestion.earnings_events_puller.requests.get", lambda *a, **kw: r)
    return r


@pytest.mark.parametrize("status", [401, 403, 429])
def test_http_account_failure_stops(puller, monkeypatch, status):
    response(monkeypatch, status=status)
    assert puller.fetch_av_transcript("AAPL", "2026Q3") is None
    assert puller._av_stop_reason == f"http_{status}"


@pytest.mark.parametrize("data", [{"Note": "slow down"}, {"Information": "premium required"}])
def test_provider_notice_stops_without_assuming_quota(puller, monkeypatch, data):
    response(monkeypatch, data)
    assert puller.fetch_av_transcript("AAPL", "2026Q3") is None
    assert puller._av_stop_reason == "provider_notice"


@pytest.mark.parametrize("data", [None, [], {},
    {"symbol": "MSFT", "quarter": "2026Q3", "transcript": [{"content": "hello"}]},
    {"symbol": "AAPL", "quarter": "2026Q2", "transcript": [{"content": "hello"}]},
    {"symbol": "AAPL", "quarter": "2026Q3", "transcript": ["bad"]},
    {"symbol": "AAPL", "quarter": "2026Q3", "transcript": [{"content": " "}]},
])
def test_invalid_or_empty_payload_not_stored(puller, monkeypatch, data):
    response(monkeypatch, data)
    assert puller.fetch_av_transcript("AAPL", "2026Q3") is None


def test_http_exception_never_logs_key(puller, monkeypatch):
    from loguru import logger
    logs = []
    def failed(*a, **kw):
        raise requests.Timeout("https://example/?apikey=synthetic-secret")
    monkeypatch.setattr("ingestion.earnings_events_puller.requests.get", failed)
    sink = logger.add(logs.append)
    try:
        assert puller.fetch_av_transcript("AAPL", "2026Q3") is None
    finally:
        logger.remove(sink)
    assert "synthetic-secret" not in "".join(logs)


def setup_plans(puller, monkeypatch, tickers=("AAA", "ZZZ")):
    p = TranscriptPeriod("2026Q3", date(2026, 6, 27), date(2026, 7, 31), "a")
    plans = {ticker: (ticker, p) for ticker in tickers}
    counts = {ticker: {"transcripts_inserted": 0} for ticker in tickers}
    return plans, counts


def test_success_preserves_actual_period_and_declares_date_basis(puller, monkeypatch):
    plans, counts = setup_plans(puller, monkeypatch, ("AAPL",))
    response(monkeypatch, {"symbol": "AAPL", "quarter": "2026Q3", "transcript": [{"content": "hello"}]})
    upsert = MagicMock(return_value=True)
    monkeypatch.setattr(puller, "_upsert_event", upsert)
    assert puller._pull_planned_transcripts(plans, counts, {}) == (1, 1)
    kwargs = upsert.call_args.kwargs
    assert kwargs["period_end"] == date(2026, 6, 27)
    assert kwargs["filing_date"] == date(2026, 7, 31)
    assert kwargs["raw_payload"]["filing_date_basis"] == "matched_sec_filing_not_call_date"
    assert "synthetic-secret" not in str(kwargs)


def test_provider_failure_makes_only_one_call(puller, monkeypatch):
    plans, counts = setup_plans(puller, monkeypatch)
    r = response(monkeypatch, {"Information": "stop"})
    assert puller._pull_planned_transcripts(plans, counts, {}) == (1, 0)
    assert r.json.call_count == 1


def test_state_failure_never_falls_back_to_unbounded_run(puller, monkeypatch):
    plans, counts = setup_plans(puller, monkeypatch)
    puller.av_state_path = puller.av_state_path.parent  # directory, not a database
    fetch = MagicMock()
    monkeypatch.setattr(puller, "fetch_av_transcript", fetch)
    assert puller._pull_planned_transcripts(plans, counts, {}) == (0, 0)
    fetch.assert_not_called()
    assert puller._av_stop_reason == "state_or_storage_error"


def test_pull_keeps_sec_coverage_and_no_calendar_fallback(puller, monkeypatch):
    monkeypatch.setattr(puller, "_load_universe", lambda *a, **kw: ["AAPL", "ZZZ"])
    monkeypatch.setattr(puller, "load_cik_map", lambda: {"AAPL": "1", "ZZZ": "2"})
    sec = MagicMock(return_value={"filings": {"recent": {}}})
    monkeypatch.setattr(puller, "fetch_submissions", sec)
    monkeypatch.setattr(puller, "_load_verified_periods", lambda *a: [])
    monkeypatch.setattr(puller, "_stored_transcript_periods", lambda *a: (set(), set()))
    fetch = MagicMock()
    monkeypatch.setattr(puller, "fetch_av_transcript", fetch)
    result = puller.pull()
    assert sec.call_count == 2
    assert result["av_skipped_period_unknown"] == 2
    assert result["av_calls"] == 0
    fetch.assert_not_called()


def test_new_quarter_not_hidden_by_recent_transcript(puller, monkeypatch):
    p = TranscriptPeriod("2026Q3", date(2026, 6, 27), date(2026, 7, 31), "a")
    monkeypatch.setattr(puller, "_load_universe", lambda *a, **kw: ["AAPL"])
    monkeypatch.setattr(puller, "load_cik_map", lambda: {})
    monkeypatch.setattr(puller, "_load_verified_periods", lambda *a: [p])
    monkeypatch.setattr(puller, "_stored_transcript_periods", lambda *a: ({("2026Q2", date(2026, 3, 28))}, set()))
    fetch = MagicMock(return_value=None)
    monkeypatch.setattr(puller, "fetch_av_transcript", fetch)
    assert puller.pull()["av_calls"] == 1
    fetch.assert_called_once_with("AAPL", "2026Q3")


def test_a_refused_answer_is_in_the_run_result(puller, monkeypatch):
    p = TranscriptPeriod("2026Q3", date(2026, 6, 27), date(2026, 7, 31), "a")
    monkeypatch.setattr(puller, "_load_universe", lambda *a, **kw: ["AAPL"])
    monkeypatch.setattr(puller, "load_cik_map", lambda: {})
    monkeypatch.setattr(puller, "_load_verified_periods", lambda *a: [p])
    monkeypatch.setattr(puller, "_stored_transcript_periods", lambda *a: (set(), set()))
    monkeypatch.setattr(puller, "fetch_av_transcript", lambda t, q: {
        "symbol": t, "quarter": q, "transcript": [{"content": "Welcome to the Third Quarter 2025 Earnings Call."}]})
    result = puller.pull()
    assert (result["av_calls"], result["transcripts_inserted"], result["av_other_call_refused"]) == (1, 0, 1)


def test_existing_exact_period_skipped_even_full(puller, monkeypatch):
    p = TranscriptPeriod("2026Q3", date(2026, 6, 27), date(2026, 7, 31), "a")
    monkeypatch.setattr(puller, "_load_universe", lambda *a, **kw: ["AAPL"])
    monkeypatch.setattr(puller, "load_cik_map", lambda: {})
    monkeypatch.setattr(puller, "_load_verified_periods", lambda *a: [p])
    monkeypatch.setattr(puller, "_stored_transcript_periods", lambda *a: ({("2026Q3", p.period_end)}, set()))
    result = puller.pull(mode="full")
    assert result["av_calls"] == 0 and result["av_skipped_stored_periods"] == 1


@pytest.mark.parametrize("raw,verified", [
    ({}, False), (None, False), ("bad-json", False),
    ({"observed_at": "2026-08-01T00:00:00+00:00",
      "filing_date_basis": "matched_sec_filing_not_call_date", "fiscal_period_accession": "a"}, True),
    ({"observed_at": "2026-08-01T00:00:00+00:00",
      "filing_date_basis": "matched_sec_filing_not_call_date", "fiscal_period_accession": "wrong"}, False),
    ({"observed_at": "2026-08-01T00:00:00", "filing_date_basis": "matched_sec_filing_not_call_date",
      "fiscal_period_accession": "a"}, False),
])
def test_legacy_storage_not_verified_coverage(puller, raw, verified):
    p = TranscriptPeriod("2026Q3", date(2026, 6, 27), date(2026, 7, 31), "a")
    puller.engine.connect.return_value.__enter__.return_value.execute.return_value.fetchall.return_value = [
        (p.quarter, p.period_end, p.filed, raw, "Welcome to the call.")]
    good, legacy = puller._stored_transcript_periods("AAPL", [p])
    assert bool(good) is verified
    assert bool(legacy) is not verified


def test_legacy_date_requires_reconciliation_not_duplicate(puller, monkeypatch):
    p = TranscriptPeriod("2026Q3", date(2026, 6, 27), date(2026, 7, 31), "a")
    monkeypatch.setattr(puller, "_load_universe", lambda *a, **kw: ["AAPL"])
    monkeypatch.setattr(puller, "load_cik_map", lambda: {})
    monkeypatch.setattr(puller, "_load_verified_periods", lambda *a: [p])
    monkeypatch.setattr(puller, "_stored_transcript_periods", lambda *a: (set(), {(p.quarter, p.period_end)}))
    result = puller.pull(mode="full")
    assert result["av_calls"] == result["av_skipped_stored_periods"] == 0
    assert result["av_legacy_unverified_periods"] == 1
    assert result["per_ticker"]["AAPL"]["av_legacy_unverified"] == 1


def test_per_run_cap_advances_next_run(puller, monkeypatch):
    plans, counts = setup_plans(puller, monkeypatch)
    puller.av_max_calls = 1
    fetch = MagicMock(return_value=None)
    monkeypatch.setattr(puller, "fetch_av_transcript", fetch)
    assert puller._pull_planned_transcripts(plans, counts, {}) == (1, 0)
    assert puller._pull_planned_transcripts(plans, counts, {}) == (1, 0)
    assert [c.args[0] for c in fetch.call_args_list] == ["AAA", "ZZZ"]


def test_zero_budget_does_not_create_state_or_call_provider(puller, monkeypatch):
    plans, counts = setup_plans(puller, monkeypatch)
    puller.av_max_calls = 0
    fetch = MagicMock()
    monkeypatch.setattr(puller, "fetch_av_transcript", fetch)
    assert puller._pull_planned_transcripts(plans, counts, {}) == (0, 0)
    assert not puller.av_state_path.exists()
    fetch.assert_not_called()


def test_persisted_daily_cap_blocks_second_run(puller, monkeypatch):
    plans, counts = setup_plans(puller, monkeypatch)
    puller.av_daily_limit = 1
    fetch = MagicMock(return_value=None)
    monkeypatch.setattr(puller, "fetch_av_transcript", fetch)
    assert puller._pull_planned_transcripts(plans, counts, {}) == (1, 0)
    assert puller._pull_planned_transcripts(plans, counts, {}) == (0, 0)
    fetch.assert_called_once()


def test_verified_period_query_uses_existing_sources_and_parameters(puller):
    p = fact()
    execute = puller.engine.connect.return_value.__enter__.return_value.execute
    execute.return_value.fetchall.return_value = [(p,)]
    assert puller._load_verified_periods("BRK-B", [filing(p)])[0].quarter == "2026Q3"
    sql, params = execute.call_args.args
    assert "ANY(:series)" in str(sql)
    assert params["source"] == "SEC_EDGAR_Fundamentals"
    assert "sec_filed_fundamentals.BRK.B.total_assets" in params["series"]


COMPARED = " Sales rose from the third quarter of 2025, and we lapped Q3 2025."


@pytest.mark.parametrize("opening", [
    "Greetings, and welcome to The Home Depot Third Quarter 2025 Earnings Call.",
    "Good morning, everyone, and welcome to American Superconductor Corporation's Second Quarter of "
    "Fiscal Year 2025 Conference Call.",
    "Good day, and welcome, everyone, to the third quarter 2025 earnings call.",
    "Welcome back to the third quarter and full year 2025 earnings call.",
    "Good day. Welcome to the call. I would like to welcome you to the Q3 2025 earnings call.",
    "Welcome to our Q2 2026 results call.",                                         # same year, another quarter
    "Welcome to the First Quarter 2027 Earnings Call.",                             # a later one
    "Welcome to the fourth quarter and full year 2025 earnings call.",
    "Welcome to the Fiscal Year 2025 Third Quarter call.",
    "Welcome to the Q3 FY25 call.",
    "Welcome to the 3Q25 webcast.",
    "Welcome to the Q3 \u201925 call.",
    "Welcome to the Third\u00a0Quarter\u00a02025 Earnings Call.",                          # odd spaces
    "Welcome to the Second Quarter 2027 Earnings Call.",
    "Welcome to the Third Quarter 2025 Earnings Call. We expect fiscal 2026 to be better.",
])
def test_a_title_that_names_another_quarter(opening):
    from ingestion.transcript_versions import names_another_quarter
    assert names_another_quarter("2026Q3", opening)


@pytest.mark.parametrize("title", [
    "the Third Quarter 2026 Earnings Call", "the third fiscal quarter 2026 call", "the Q3 FY2026 call",
    "the Fiscal 2026 Third Quarter call", "the Q3 FY26 call", "the 3Q26 call", "the Q3 '26 call",
    "our third quarter earnings call",                                              # no fiscal year
    "the third quarter ended September 30, 2026 call", "the call for the quarter ended June 27, 2026",
    "the FY26Q3 call", "the FY2026Q3 call", "the 2026Q3 call", "the third calendar quarter of 2026 call",
    "the quarter three of fiscal 2026 call", "the quarter 3 2026 call", "the 3rd qtr 2026 call",
    "the third financial quarter 2026 call", "the third fiscal-quarter 2026 call", "the September quarter call",
    # Two years, two quarters or a comparison in the title itself
    "the third quarter 2025/2026 call", "the third quarter of fiscal year 2025-2026 call", "the Q3 FY25/26 call",
    "the Q3 2025\u201326 call", "the Fiscal 2026 third quarter and full year 2025 call",
    "the third quarter call, with the third quarter 2025 call for reference",
    "the replay of our second quarter 2026 call and to our third quarter call",
    "a review against the third quarter 2025 call", "a call on results compared with the Q3 2025 call",
    "the third quarter 2025 results",                                               # not called a call
    "the call on our third quarter 2025 results",
    # A year that is not the quarter's: the outlook, or a calendar quarter
    "the Third Quarter Earnings and 2027 Guidance Conference Call", "the third quarter and 2027 strategy call",
    "the third quarter earnings and fiscal 2027 outlook call", "the third quarter results and full year 2027 forecast call",
    "the calendar second quarter 2026 call",
    # The same quarter one year later: that call is still to come, so this is an outlook
    "the Third Quarter 2027 Earnings Call", "our third quarter and full year 2027 strategy call",
    "the third quarter and fiscal 2027 priorities call",
    # Each of these words alone keeps the call
    "the call since our second quarter 2026 call", "the call following our second quarter 2026 call",
    "the second quarter 2026 guidance call", "the second quarter 2026 target call",
    "the second quarter 2026 targets call", "the second quarter 2026 preview call",
])
@pytest.mark.parametrize("after", ["", COMPARED])
def test_an_opening_that_proves_nothing_is_kept(title, after):
    from ingestion.transcript_versions import names_another_quarter
    assert not names_another_quarter("2026Q3", f"Welcome to {title}.{after}")


@pytest.mark.parametrize("opening", [
    "",
    "Thank you all for joining." + COMPARED,                                        # no title
    "On our third quarter 2025 call we gave a target.",
    "I'd like to welcome our new CFO, who joined us after our second quarter 2026 earnings call.",
    "I'd like to welcome Jane, whom you met on our second quarter 2026 earnings call.",
    "Welcome to those who missed our call after the second quarter 2026 call.",
    "Welcome to the fir\u017ft quarter 2025 call.",                                      # an old letter: no error
    "Besides our 10-K for fiscal 2025, third quarter results are in today's release.",
    "Welcome to the Third Quarter 2025 Earnings Call. Today we discuss the third quarter of 2026.",  # conflicting
    "Welcome to the Third Quarter 2025 Earnings Call. Today: the third\u00a0quarter of\u00a02026.",      # odd spaces
    "Thank you all for joining. " * 60 + "Welcome to the Third Quarter 2025 Earnings Call.",         # far in
])
def test_an_opening_without_a_clear_title_is_kept(opening):
    from ingestion.transcript_versions import names_another_quarter
    assert not names_another_quarter("2026Q3", opening)


def test_a_refused_answer_is_counted_and_not_stored(puller, monkeypatch):
    plans, counts = setup_plans(puller, monkeypatch)
    upsert = MagicMock()
    monkeypatch.setattr(puller, "_upsert_event", upsert)
    monkeypatch.setattr(puller, "fetch_av_transcript", lambda t, q: {
        "symbol": t, "quarter": q, "transcript": [{"content": "Welcome to the Third Quarter 2019 Earnings Call."}]})
    puller._av_other_call = 5                                    # left by an earlier run
    calls, inserted = puller._pull_planned_transcripts(plans, counts, {})
    assert calls > 0 and inserted == 0 and puller._av_other_call == calls
    upsert.assert_not_called()
