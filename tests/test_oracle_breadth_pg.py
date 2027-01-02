"""The breadth pass end to end on PostgreSQL: real registry read, batching, storage, notes and lock."""
from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.schema import CreateSchema, DropSchema

from oracle import breadth
from oracle import engine as oe
from oracle import hallucination_guard, model_factory, prediction_context
from oracle.dedup_index import BREADTH_RECORDING_POLICY, FORWARD_RECORDING_POLICY
from tests.test_oracle_count_signals_once import _REGISTRY_DDL
from tests.test_oracle_no_direction_abstention_pg import _TABLE_DDL, _receipt
from oracle.dedup_index import _DEDUP_INDEX_DDL

# Friday after Thanksgiving, 09:50 New York; that session closes at 13:00.
NOW = datetime(2026, 11, 27, 14, 50, tzinfo=UTC)
SOURCES = ["own:a", "own:b", "own:c"]


class _Clock(type(datetime)):
    def __instancecheck__(cls, obj):
        return isinstance(obj, datetime)


class _Now(datetime, metaclass=_Clock):
    at = NOW

    @classmethod
    def now(cls, tz=None):
        return cls.at.astimezone(tz)


@pytest.fixture
def pg(pg_engine: Engine, monkeypatch):
    if not (pg_engine.url.database or "").endswith("_test"):
        pytest.skip("Breadth PG proof requires a database name ending in _test")
    schema = "oracle_breadth_" + uuid4().hex
    with pg_engine.begin() as conn:
        conn.execute(CreateSchema(schema))
    engine = create_engine(pg_engine.url, connect_args={
        "options": f"-c search_path={schema} -c statement_timeout=5000"})
    try:
        with engine.begin() as conn:
            conn.execute(text(_TABLE_DDL))
            conn.execute(text(_DEDUP_INDEX_DDL))
            conn.execute(text(_REGISTRY_DDL))
            conn.execute(text(
                "CREATE TABLE oracle_models (name TEXT PRIMARY KEY, version TEXT, description TEXT,"
                " signal_sources JSONB, signal_filters JSONB, weight_config_json JSONB, prediction_type_col TEXT,"
                " target_horizon_days INT, min_signals INT, active BOOLEAN, created_by TEXT, parent_model TEXT)"))
            conn.execute(text("INSERT INTO oracle_models (name, version, signal_sources, active)"
                              " VALUES ('m', '1.0', CAST(:s AS JSONB), TRUE)"), {"s": json.dumps(SOURCES)})
            conn.execute(text("CREATE TABLE oracle_iterations (iteration_at TIMESTAMPTZ, models_updated INT,"
                              " predictions_scored INT, notes TEXT)"))
        _Now.at = NOW
        monkeypatch.setattr(oe, "datetime", _Now)
        monkeypatch.setattr(breadth, "datetime", _Now)
        # The note's clock is the database's; read notes of any day here.
        monkeypatch.setattr(breadth, "_NOTES_SQL", text(
            "SELECT notes FROM oracle_iterations WHERE notes LIKE :prefix AND iteration_at >= :since - INTERVAL '9 years'"))
        monkeypatch.setattr(oe, "_USE_SIGNAL_REGISTRY", True)
        monkeypatch.setattr(model_factory, "_signal_registry_enabled", lambda: True, raising=False)
        monkeypatch.setenv("GRID_SIGNAL_REGISTRY", "1")
        monkeypatch.setattr(breadth, "BREADTH_TICKERS", ("AAPL", "MSFT", "KO"))
        for name in ("fetch_liquidity_regime", "fetch_fci_regime"):
            monkeypatch.setattr(prediction_context, name, lambda *a: "NEUTRAL")
        monkeypatch.setattr(prediction_context, "fetch_vix_level", lambda *a: None)
        monkeypatch.setattr(hallucination_guard, "verify_predictions", lambda p, **kw: (p, []))
        cls = oe.OracleEngine
        monkeypatch.setattr(cls, "__init__", lambda self, db_engine: setattr(self, "engine", db_engine))
        monkeypatch.setattr(cls, "_load_models", lambda self: [oe.OracleModel("m", "1.0", "t", ["equity"])])
        monkeypatch.setattr(cls, "_get_flow_context", lambda self, t: {})
        monkeypatch.setattr(cls, "_get_journal_feedback", lambda self, t: {})
        monkeypatch.setattr(cls, "_get_convergence_for_ticker", lambda self, t: [])
        monkeypatch.setattr(cls, "_read_options_signal", lambda self, t: oe.OptionsSignalRead(None, False))
        monkeypatch.setattr(cls, "_get_realized_daily_vol", lambda self, t, as_of, window=20: 0.01)
        monkeypatch.setattr(cls, "_find_anti_signals", lambda self, *a, **kw: [])
        monkeypatch.setattr(cls, "_gather_signals", lambda *a, **kw: pytest.fail("the family fallback was read"))
        quotes: dict[str, int] = {}
        monkeypatch.setattr(cls, "_get_entry_price_reference", lambda self, t: (
            {**_receipt(_Now.at, age_minutes=quotes[t]), "ticker": t} if t in quotes
            else {"status": "unavailable", "ticker": t, "price": None, "reason": "none"}))
        engine.quotes = quotes
        yield engine
    finally:
        engine.dispose()
        with pg_engine.begin() as conn:
            conn.execute(DropSchema(schema, cascade=True))


def _signals(engine, ticker: str | None, direction: str, sources=SOURCES) -> None:
    with engine.begin() as conn:
        for source in sources:
            conn.execute(text(
                "INSERT INTO signal_registry (signal_id, source_module, signal_type, ticker, direction, value, z_score,"
                " confidence, valid_from, valid_until, metadata, provenance) VALUES (:i, :s, 'directional', :t, :d, 1,"
                " 1, 0.8, :f, :u, '{}', 'test')"), {
                    "i": uuid4().hex, "s": source, "t": ticker, "d": direction,
                    "f": NOW - timedelta(hours=1), "u": NOW + timedelta(hours=6)})


def _run(engine, go=lambda: True) -> dict:
    return breadth.run_breadth_pass(engine, should_continue=go)


def _rows(engine):
    with engine.connect() as conn:
        return conn.execute(text("SELECT ticker, direction, recording_policy, horizon_days,"
                                 " flow_context ->> 'evidence_scope' AS scope FROM oracle_predictions ORDER BY ticker")).all()


def test_each_company_is_judged_on_its_own_rows_once_a_day(pg) -> None:
    _signals(pg, None, "bullish")                       # market-wide: must reach no company
    _signals(pg, "AAPL", "bearish")
    _signals(pg, "MSFT", "bullish", SOURCES[:2])        # two of its own: one short of a vote
    pg.quotes.update(AAPL=3, MSFT=4)
    result = _run(pg)
    assert result["status"] == "completed" and result["outcomes"] == {"forecast": 1, "no_vote": 1}
    assert [tuple(r) for r in _rows(pg)] == [("AAPL", "PUT", BREADTH_RECORDING_POLICY, 1, "own_ticker")]
    # Later the same day AAPL's evidence has turned and KO has a quote: only KO is due.
    _signals(pg, "AAPL", "bullish")
    _signals(pg, "KO", "bullish")
    _Now.at = NOW + timedelta(hours=1)
    pg.quotes["KO"] = 2
    assert _run(pg)["outcomes"] == {"forecast": 1}
    assert [(r.ticker, r.direction) for r in _rows(pg)] == [("AAPL", "PUT"), ("KO", "CALL")]
    assert _run(pg)["reason"] == "every_company_decided_today"


def test_rows_without_a_note_still_count_as_decided(pg) -> None:
    _signals(pg, "AAPL", "bullish")
    pg.quotes["AAPL"] = 3
    _run(pg)
    with pg.begin() as conn:
        conn.execute(text("DELETE FROM oracle_iterations"))
    with pg.connect() as conn:
        assert breadth.pending_tickers(conn, NOW) == ["MSFT", "KO"]


def test_an_error_is_retried_up_to_the_cap_and_a_decision_is_not(pg) -> None:
    pg.quotes["AAPL"] = 3
    fail = pytest.MonkeyPatch()
    fail.setattr(oe.OracleEngine, "_get_flow_context", lambda self, t: 1 / 0)
    try:
        for _ in range(breadth.MAX_TRIES):
            assert _run(pg)["outcomes"] == {"failed": 1}
    finally:
        fail.undo()
    assert _run(pg)["reason"] == "no_fresh_quote"       # MSFT and KO remain; AAPL has used its tries
    assert _rows(pg) == []


def test_an_unread_registry_is_retried_and_an_empty_one_is_a_decision(pg) -> None:
    _signals(pg, "AAPL", "bullish")
    pg.quotes.update(AAPL=3, MSFT=4)
    with pg.begin() as conn:
        conn.execute(text("ALTER TABLE signal_registry RENAME TO signal_registry_away"))
    assert _run(pg)["outcomes"] == {"failed": 2}        # the query itself failed, for both
    assert _rows(pg) == []
    with pg.begin() as conn:
        conn.execute(text("ALTER TABLE signal_registry_away RENAME TO signal_registry"))
    _Now.at = NOW + timedelta(minutes=30)
    result = _run(pg)
    assert result["status"] == "completed" and result["outcomes"] == {"forecast": 1, "no_vote": 1}
    assert [(r.ticker, r.direction) for r in _rows(pg)] == [("AAPL", "CALL")]
    assert _run(pg)["reason"] == "no_fresh_quote"       # only KO is left: MSFT's empty registry was its answer


def test_one_failed_model_does_not_cost_another_models_forecast(pg, monkeypatch) -> None:
    """``broken`` is in the roster without a model row, so its registry read raises."""
    monkeypatch.setattr(oe.OracleEngine, "_load_models", lambda self: [
        oe.OracleModel("broken", "1.0", "t", []), oe.OracleModel("m", "1.0", "t", [])])
    _signals(pg, "AAPL", "bullish")
    pg.quotes.update(AAPL=3, MSFT=4)
    assert _run(pg)["outcomes"] == {"forecast": 1, "failed": 1}     # MSFT: one model empty, one unread
    assert [(r.ticker, r.direction) for r in _rows(pg)] == [("AAPL", "CALL")]
    with pg.connect() as conn:
        assert breadth.pending_tickers(conn, NOW) == ["MSFT", "KO"]


def test_the_normal_scope_still_reads_a_failed_registry_as_empty(pg) -> None:
    with pg.begin() as conn:
        conn.execute(text("ALTER TABLE signal_registry RENAME TO signal_registry_away"))
    oracle, model = oe.OracleEngine(db_engine=pg), oe.OracleModel("m", "1.0", "t", [])
    assert oracle._gather_signals_from_registry("SPY", model) == []
    with pytest.raises(Exception, match="signal_registry"):
        oracle._gather_signals_from_registry("SPY", model, own_only=True)


def test_the_price_series_model_sits_out(pg, monkeypatch) -> None:
    monkeypatch.setattr(oe.OracleEngine, "_load_models", lambda self: [
        oe.OracleModel("timeseries_enhanced", "1.0", "t", ["equity"])])
    monkeypatch.setattr(oe.OracleEngine, "_get_timesfm_forecast", lambda *a: pytest.fail("TimesFM was read"))
    pg.quotes["AAPL"] = 3
    assert _run(pg)["outcomes"] == {"no_vote": 1}


def test_a_stopped_pass_keeps_what_it_committed_and_the_rest_stays_due(pg) -> None:
    for t in ("AAPL", "MSFT", "KO"):
        _signals(pg, t, "bullish")
    pg.quotes.update(AAPL=5, MSFT=4, KO=3)              # oldest first: AAPL and MSFT share the first batch
    def go() -> bool:
        with pg.connect() as conn:
            return conn.execute(text("SELECT COUNT(*) FROM oracle_predictions")).scalar_one() < 2
    result = _run(pg, go)
    assert result["status"] == "partial" and result["outcomes"] == {"forecast": 2}
    assert _run(pg)["outcomes"] == {"forecast": 1}


def test_a_running_pass_and_an_old_quote_both_defer(pg) -> None:
    pg.quotes["AAPL"] = 16
    assert _run(pg)["reason"] == "no_fresh_quote"
    with pg.connect() as other:
        other.execute(text(breadth._LOCK_SQL))
        assert _run(pg)["reason"] == "breadth_pass_in_flight"
        other.execute(text(breadth._UNLOCK_SQL))
    assert _run(pg)["reason"] == "no_fresh_quote"


def test_a_forward_row_on_the_same_company_is_a_different_record(pg) -> None:
    """The cohort is part of the row's identity, so neither cohort can block or replace the other."""
    _signals(pg, "AAPL", "bullish")
    pg.quotes["AAPL"] = 3
    oe.OracleEngine(db_engine=pg).generate_predictions(["AAPL"], horizon_days=1)
    assert _run(pg)["outcomes"] == {"forecast": 1}
    assert sorted(r.recording_policy for r in _rows(pg)) == [BREADTH_RECORDING_POLICY, FORWARD_RECORDING_POLICY]
