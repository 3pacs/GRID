"""A no-direction abstention and a quote abstention through the real PG writer.

Both kinds are ``NONE`` rows under one ``oracle_predictions`` unique key, so
for one model on one UTC day the first stored row stays. These tests store the
two kinds in both orders through ``OracleEngine._store_predictions`` into a
real PostgreSQL table carrying the production dedup index
(``oracle.dedup_index._DEDUP_INDEX_DDL``), and check what the database keeps,
what the pass account says, and what the retry plan reads from it (Codex
reviews 6094014774 and 6094124408 asked for this beyond the in-memory
recorder in ``test_oracle_no_direction_abstention.py``).

Uses the shared pg_engine only when the database name ends in ``_test``; each
test owns a temporary schema. No live models, providers or production data.
"""

from __future__ import annotations

import sys
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.schema import CreateSchema, DropSchema

from intelligence import confidence_calibration
from oracle import engine as oe
from oracle import forward_health as fh
from oracle import prediction_context
from oracle.dedup_index import _DEDUP_INDEX_DDL
from oracle.entry_price_policy import QUOTE_REFERENCE_POLICY

# Friday after Thanksgiving, 10:40 New York: a regular (half-day) session.
NOW = datetime(2026, 11, 27, 15, 40, tzinfo=UTC)
LATER = NOW + timedelta(minutes=10)
CLOSES = datetime(2026, 11, 27, 18, 0, tzinfo=UTC)
SPOT = 731.175
MODEL = "test_model"

_TABLE_DDL = """
CREATE TABLE oracle_predictions (
    id TEXT PRIMARY KEY, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ticker TEXT, prediction_type TEXT, direction TEXT, target_price DOUBLE PRECISION,
    entry_price DOUBLE PRECISION, expiry DATE, confidence DOUBLE PRECISION,
    expected_move_pct DOUBLE PRECISION, signal_strength DOUBLE PRECISION,
    coherence DOUBLE PRECISION, model_name TEXT, model_version TEXT,
    signals JSONB, anti_signals JSONB, flow_context JSONB, model_weights JSONB,
    horizon_days INTEGER, null_write_policy TEXT, recording_policy TEXT, verdict TEXT DEFAULT 'pending',
    actual_price DOUBLE PRECISION, scored_at TIMESTAMPTZ, score_notes TEXT,
    dedup_keep BOOLEAN DEFAULT TRUE
)
"""


@pytest.fixture
def pg(pg_engine: Engine):
    """Reject non-test databases before DDL, then isolate all fixture writes."""
    if not (pg_engine.url.database or "").endswith("_test"):
        pytest.skip("Abstention PG proof requires a database name ending in _test")
    with pg_engine.connect() as conn:
        database = conn.execute(text("SELECT current_database()")).scalar_one()
        assert database.endswith("_test"), "Refusing DDL outside a test database"

    schema = "no_direction_pg_" + uuid4().hex
    with pg_engine.begin() as conn:
        conn.execute(CreateSchema(schema))
    engine = create_engine(
        pg_engine.url,
        connect_args={"options": "-c search_path=" + schema + " -c statement_timeout=5000"},
    )
    try:
        with engine.begin() as conn:
            conn.execute(text(_TABLE_DDL))
            conn.execute(text(_DEDUP_INDEX_DDL))
            conn.execute(text("CREATE TABLE oracle_models (name TEXT PRIMARY KEY, active BOOLEAN)"))
            conn.execute(text("INSERT INTO oracle_models VALUES (:name, TRUE)"), {"name": MODEL})
        yield engine
    finally:
        engine.dispose()
        with pg_engine.begin() as conn:
            conn.execute(DropSchema(schema, cascade=True))


@pytest.fixture(autouse=True)
def _isolate(monkeypatch):
    monkeypatch.setattr(oe, "_USE_SIGNAL_REGISTRY", False)
    monkeypatch.setitem(sys.modules, "intelligence.confidence_calibration",
                        SimpleNamespace(publish_confidence=lambda v, *a: (v, {}),
                                        calibrate_confidence_default=lambda v, m: v))
    monkeypatch.setattr(confidence_calibration, "calibrate_confidence_default", lambda v, m: v)
    import intelligence.signal_weight_overrides as swo
    monkeypatch.setattr(swo, "SIGNAL_OVERRIDES_ENABLED", False)
    monkeypatch.setattr(prediction_context, "fetch_liquidity_regime", lambda *a: "NEUTRAL")
    monkeypatch.setattr(prediction_context, "fetch_fci_regime", lambda *a: "NEUTRAL")
    monkeypatch.setattr(prediction_context, "fetch_vix_level", lambda *a: None)


def _receipt(at: datetime, *, age_minutes: int = 5) -> dict:
    market = at - timedelta(minutes=age_minutes)
    return {
        "policy": QUOTE_REFERENCE_POLICY, "status": "measured", "ticker": "SPY",
        "source": "options_capture_batches", "provider": "cboe", "basis": "raw_spot",
        "capture_batch_id": f"batch-{at:%H%M}", "capture_source": "oracle_forward", "backfilled": False,
        "price": SPOT, "observed_on": "2026-11-27",
        "market_at": market.isoformat(),
        "capture_started_at": (market + timedelta(seconds=10)).isoformat(),
        "capture_completed_at": (market + timedelta(seconds=20)).isoformat(),
        "available_at": (market + timedelta(seconds=30)).isoformat(),
        "read_observed_at": (market + timedelta(seconds=40)).isoformat(),
    }


def _signal(direction: str, name: str) -> oe.Signal:
    z = {"bullish": 0.9, "bearish": -0.9}.get(direction, 0.0)
    return oe.Signal(name, "equity", z, z or 0.4, direction, 1.0, 0)


def _pass(engine: Engine, at: datetime, receipt: dict, signals: list[oe.Signal]) -> oe.OracleEngine:
    """Run one ticker for the model at ``at`` and store it as generate_predictions does."""
    oracle = oe.OracleEngine.__new__(oe.OracleEngine)
    oracle.engine = engine
    oracle.models = [oe.OracleModel(MODEL, "1.0", "test", ["equity", "vol"])]
    oracle._get_flow_context = lambda ticker: {}
    oracle._get_entry_price_reference = lambda ticker: receipt
    oracle._get_journal_feedback = lambda ticker: {}
    oracle._get_convergence_for_ticker = lambda ticker: []
    oracle._read_options_signal = lambda ticker: oe.OptionsSignalRead(None, False)
    oracle._gather_signals = lambda ticker, families, options_read=None: list(signals)
    oracle._get_realized_daily_vol = lambda ticker, as_of, window=20: 0.01
    oracle._find_anti_signals = lambda sigs, direction, ticker=None, **kw: []
    candidates = oracle._oracle_one_ticker(1, "SPY", 1, at, {}, horizon_days=1)
    # generate_predictions restamps every candidate with its decision instant.
    oracle._store_predictions([replace(p, timestamp=at) for p in candidates])
    return oracle


def _neutral() -> list[oe.Signal]:
    return [_signal("neutral", n) for n in "abc"]


def _rows(engine: Engine) -> list:
    with engine.connect() as conn:
        return conn.execute(text("""
            SELECT direction, verdict, entry_price, confidence, score_notes,
                   flow_context->>'abstention_kind' AS kind, created_at
            FROM oracle_predictions ORDER BY created_at, id
        """)).all()


def _retry(outcome: dict, at: datetime) -> dict:
    """The retry plan as it reads this pass's stored account."""
    health = {"ticker_outcomes": outcome["ticker_outcomes"], "tickers": {"SPY": {}},
              "attempts": 1, "session_state": "open", "session_closes_at": CLOSES.isoformat()}
    return fh.retry_plan(health, at)


def test_quote_abstention_first_then_no_direction_keeps_the_quote_row(pg) -> None:
    """14:31-style pass: the quote is 25 min old. 10 min later: a fresh quote, no direction."""
    first = _pass(pg, NOW, _receipt(NOW, age_minutes=25), _neutral())
    first_outcome = fh.pass_outcome(["SPY"], first._last_store_detail)
    assert first_outcome["ticker_outcomes"] == {"SPY": fh.TICKER_NO_QUOTE}
    assert _retry(first_outcome, NOW)["reason"] == "waiting_for_a_qualified_quote"

    second = _pass(pg, LATER, _receipt(LATER), _neutral())

    rows = _rows(pg)
    assert len(rows) == 1
    assert (rows[0].direction, rows[0].verdict, rows[0].entry_price, rows[0].confidence) == (
        "NONE", "no_data", None, None)
    assert rows[0].kind == "no_qualified_quote"
    assert rows[0].created_at == NOW
    assert second._last_store_counts["duplicates"] == 1
    # The later pass had a qualified quote: a fresh capture would not help.
    second_outcome = fh.pass_outcome(["SPY"], second._last_store_detail)
    assert second_outcome["ticker_outcomes"] == {"SPY": fh.TICKER_ABSTAINED_OTHER}
    plan = _retry(second_outcome, LATER)
    assert (plan["quick"], plan["reason"], plan["waiting_tickers"]) == (False, "not_waiting", [])


def test_no_direction_first_then_quote_abstention_keeps_the_no_direction_row(pg) -> None:
    first = _pass(pg, NOW, _receipt(NOW), _neutral())
    first_outcome = fh.pass_outcome(["SPY"], first._last_store_detail)
    assert first_outcome["ticker_outcomes"] == {"SPY": fh.TICKER_ABSTAINED_OTHER}
    assert _retry(first_outcome, NOW)["reason"] == "not_waiting"

    second = _pass(pg, LATER, _receipt(LATER, age_minutes=25), _neutral())

    rows = _rows(pg)
    assert len(rows) == 1
    assert (rows[0].direction, rows[0].verdict, rows[0].kind) == ("NONE", "no_data", "no_direction")
    assert rows[0].score_notes == "No directional evidence at decision time"
    assert rows[0].created_at == NOW
    assert second._last_store_counts["duplicates"] == 1
    # This pass's own account still names its quote failure, so it may retry.
    second_outcome = fh.pass_outcome(["SPY"], second._last_store_detail)
    assert second_outcome["ticker_outcomes"] == {"SPY": fh.TICKER_NO_QUOTE}
    assert _retry(second_outcome, LATER)["reason"] == "waiting_for_a_qualified_quote"


def test_a_no_direction_row_never_blocks_a_later_directional_forecast(pg) -> None:
    _pass(pg, NOW, _receipt(NOW), _neutral())
    later = _pass(pg, LATER, _receipt(LATER), [_signal("bullish", "a"), _signal("neutral", "b"),
                                               _signal("neutral", "c")])

    rows = _rows(pg)
    assert [(r.direction, r.verdict, r.kind) for r in rows] == [
        ("NONE", "no_data", "no_direction"), ("CALL", "pending", None)]
    assert later._last_store_counts["qualified"] == 1
    assert fh.pass_outcome(["SPY"], later._last_store_detail)["ticker_outcomes"] == {
        "SPY": fh.TICKER_FORECAST}


def test_a_repeated_no_direction_row_is_one_row(pg) -> None:
    _pass(pg, NOW, _receipt(NOW), _neutral())
    again = _pass(pg, LATER, _receipt(LATER), _neutral())

    assert [(r.direction, r.kind) for r in _rows(pg)] == [("NONE", "no_direction")]
    assert again._last_store_counts["duplicates"] == 1
