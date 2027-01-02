"""The breadth cohort without a database: who, when, and that it teaches the other cohorts nothing."""
from __future__ import annotations

from datetime import UTC, date, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from sqlalchemy import create_engine, text

from evaluation import realized_outcomes as ro
from oracle import breadth
from oracle.dedup_index import BREADTH_RECORDING_POLICY, FORWARD_RECORDING_POLICY, forecast_identity
from oracle.engine import OracleEngine
from oracle.model_factory import ModelFactory
from scripts import hermes_operator as ho


def test_the_cohort_is_the_core_companies_without_the_index_funds() -> None:
    assert len(breadth.BREADTH_TICKERS) == 38 == len(set(breadth.BREADTH_TICKERS))
    assert not {"SPY", "QQQ", "IWM"} & set(breadth.BREADTH_TICKERS)
    assert set(ho.ORACLE_FORWARD_TICKERS) == {"SPY", "QQQ"}


@pytest.mark.parametrize("instant,is_open", [
    ("2026-12-31T14:29:59+00:00", False), ("2026-12-31T14:30:00+00:00", True),
    ("2026-12-31T19:29:59+00:00", True), ("2026-12-31T19:30:00+00:00", False),   # 90 min before 16:00
    ("2026-11-27T16:29:59+00:00", True), ("2026-11-27T16:30:00+00:00", False),   # early close at 13:00
    ("2027-01-01T16:00:00+00:00", False), ("2027-01-02T16:00:00+00:00", False),
])
def test_no_pass_starts_late_in_a_session(instant: str, is_open: bool) -> None:
    assert breadth.breadth_window_open(datetime.fromisoformat(instant)) is is_open


def test_oldest_usable_quote_goes_first() -> None:
    now = datetime(2026, 12, 31, 15, 0, tzinfo=UTC)
    at = {"A": "2026-12-31T14:58:00+00:00", "B": "2026-12-31T14:50:00+00:00", "C": "2026-12-31T14:44:59+00:00"}
    refs = {t: {"status": "measured", "market_at": v} for t, v in at.items()}
    refs |= {"D": {"status": "unavailable", "market_at": at["A"]}, "E": {"status": "measured", "market_at": None}}
    oracle = SimpleNamespace(_get_entry_price_reference=refs.get)
    assert breadth.quoted_tickers(oracle, list("ABCDE"), now) == ["B", "A"]


def test_the_cohort_is_part_of_the_forecast_identity() -> None:
    key = dict(ticker="AAPL", direction="CALL", expiry=date(2027, 1, 5), prediction_type="direction",
               model_name="m", model_version="1", timestamp=datetime(2027, 1, 4, 15, tzinfo=UTC))
    assert forecast_identity(**key) == forecast_identity(**key, recording_policy=FORWARD_RECORDING_POLICY)
    assert forecast_identity(**key) != forecast_identity(**key, recording_policy=BREADTH_RECORDING_POLICY)


def test_own_only_needs_a_ticker() -> None:
    with pytest.raises(ValueError, match="needs a ticker"):
        ModelFactory.__new__(ModelFactory).get_signals_for_model("m", datetime.now(UTC), own_only=True)


def test_an_unknown_evidence_scope_is_refused() -> None:
    with pytest.raises(ValueError, match="evidence scope"):
        OracleEngine.__new__(OracleEngine).generate_predictions(["AAPL"], evidence_scope="everything")


# ── Graded, but it teaches nothing ───────────────────────────────────────────

def _graded(policy: str | None) -> tuple[dict, str, list]:
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE oracle_predictions (id TEXT, verdict TEXT, actual_price REAL,"
                          " actual_move_pct REAL, pnl_pct REAL, scored_at TEXT, score_notes TEXT)"))
        conn.execute(text("INSERT INTO oracle_predictions (id, verdict) VALUES ('p', 'pending')"))
        conn.execute(text("CREATE TABLE oracle_models (name TEXT, hits INT, predictions_made INT,"
                          " cumulative_pnl REAL, last_updated TEXT)"))
        conn.execute(text("INSERT INTO oracle_models VALUES ('m', 0, 0, 0, NULL)"))
        conn.connection.create_function("NOW", 0, lambda: "now")
        now = datetime(2027, 1, 6, tzinfo=UTC)
        p = ro.Prediction("p", "AAPL", "CALL", 100.0, date(2027, 1, 5), now, 1.0, None, "m", 0.6, policy)
        outcome = ro.RealizedOutcome(ro.STATUS_VERDICT, "v3", now, verdict="hit", close_in_entry_basis=102.0,
                                     move_pct=2.0, pnl_pct=2.0)
        won: list = []
        ro._apply(conn, p, outcome, ro.GradingRun("v3", now), won)
        counters = dict(conn.execute(text("SELECT hits, predictions_made, cumulative_pnl FROM oracle_models"))
                        .mappings().one())
        verdict = conn.execute(text("SELECT verdict FROM oracle_predictions")).scalar_one()
    return counters, verdict, won


def test_a_breadth_outcome_is_graded_and_moves_no_model_counter() -> None:
    assert _graded(FORWARD_RECORDING_POLICY)[0] == {"hits": 1, "predictions_made": 1, "cumulative_pnl": 2.0}
    counters, verdict, won = _graded(BREADTH_RECORDING_POLICY)
    assert counters == {"hits": 0, "predictions_made": 0, "cumulative_pnl": 0} and verdict == "hit"
    oracle = OracleEngine.__new__(OracleEngine)
    oracle._write_verdict_lessons = len
    assert oracle._write_graded_lessons(won) == 0
    assert oracle._write_graded_lessons(_graded(FORWARD_RECORDING_POLICY)[2]) == 1


def test_the_learning_readers_leave_the_cohort_out() -> None:
    import inspect

    from intelligence import confidence_calibration
    from oracle import calibration, model_evolver, trace_evolver

    clause = f"<> '{BREADTH_RECORDING_POLICY}'"
    for module, reads in ((confidence_calibration, 1), (calibration, 3), (model_evolver, 1), (trace_evolver, 3)):
        assert inspect.getsource(module).count(clause) == reads, module.__name__


def test_the_shared_track_record_leaves_the_cohort_out() -> None:
    import inspect

    from alpha_research import realized_alpha
    from evaluation import edge_report
    from intelligence import hypothesis_engine, raw_confidence
    from oracle import evidence

    clause = f"<> '{BREADTH_RECORDING_POLICY}'"
    for module, reads in ((realized_alpha, 1), (edge_report, 2), (hypothesis_engine, 1), (raw_confidence, 1), (evidence, 1)):
        assert inspect.getsource(module).count(clause) == reads, module.__name__


# ── The Hermes step ──────────────────────────────────────────────────────────

def _step(monkeypatch, *, is_open=True, oracle=None, budget=4000.0, dry_run=False, worker=None):
    calls = []

    def run(name, work, timeout, state):
        calls.append((name, timeout))
        return worker

    monkeypatch.setattr(breadth, "breadth_window_open", lambda now: is_open)
    monkeypatch.setattr(ho, "_run_with_timeout", run)
    state = SimpleNamespace(current_step=None, cooldowns=MagicMock())
    result = {"oracle": oracle or {"status": "deferred"}}
    ho._run_oracle_breadth_step(object(), state, dry_run, result, ho.time.monotonic() + budget)
    return result["oracle_breadth"], calls


@pytest.mark.parametrize("kw,reason", [
    ({"is_open": False}, "outside_breadth_window"), ({"oracle": {"status": "failed"}}, "forward_pass_failed"),
    ({"budget": 479.0}, "insufficient_cycle_budget"), ({"dry_run": True}, "dry_run"),
])
def test_the_step_defers_without_starting_a_worker(monkeypatch, kw, reason) -> None:
    assert _step(monkeypatch, **kw) == ({"status": "deferred", "reason": reason}, [])


def test_the_step_reports_its_worker(monkeypatch) -> None:
    done = {"status": "completed"}
    assert _step(monkeypatch, worker=(done, True)) == (done, [("oracle_breadth", ho.ORACLE_BREADTH_TIMEOUT_SECONDS)])
    assert _step(monkeypatch, worker=(None, False))[0]["reason"] == "timeout_or_worker_failure"


def test_the_step_runs_right_after_the_spy_qqq_step_and_is_not_blacklisted() -> None:
    import inspect

    source = inspect.getsource(ho.run_cycle)
    assert source.index("_run_oracle_forward_step(") < source.index("_run_oracle_breadth_step(")
    assert source.index("_run_oracle_breadth_step(") < source.index("7d-ii. TimesFM")
    assert "oracle_breadth" not in ho.TIMEOUT_GATED_STEPS
