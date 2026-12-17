"""``PostgresSettledMarket`` on real PostgreSQL (TIMESTAMPTZ receipts, JSONB payloads).

The adapter reads ``store.observations.read_completed_closes`` once per
source, so each vintage keeps its own source; splits come from
``read_splits`` under the ticker's ``YF`` symbol. The module re-checks
everything the adapter returns, so the adapter is tested for not returning
too little and for keeping the source and receipt instant of each vintage.
Runs in a private schema of a disposable ``*_test`` database.
"""

from __future__ import annotations

import json
from datetime import date, datetime, time, timedelta, timezone
from uuid import uuid4
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.schema import CreateSchema, DropSchema

import evaluation.realized_outcomes as ro

NY = ZoneInfo("America/New_York")
UTC = timezone.utc
MON, TUE = date(2026, 11, 2), date(2026, 11, 3)


def _ny(d: date, hh: int, mm: int = 0) -> datetime:
    return datetime.combine(d, time(hh, mm), NY)


@pytest.fixture
def schema_engine(pg_engine):
    if not (pg_engine.url.database or "").endswith("_test"):
        pytest.skip("PostgresSettledMarket proof requires a disposable _test database")
    schema = "realized_pg_" + uuid4().hex
    with pg_engine.begin() as c:
        c.execute(CreateSchema(schema))
    eng = create_engine(pg_engine.url, connect_args={
        "options": "-csearch_path=" + schema + " -cstatement_timeout=10000 -ctimezone=America/Los_Angeles",
    })
    try:
        with eng.begin() as c:
            c.execute(text("CREATE TABLE source_catalog (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"))
            c.execute(text(
                "CREATE TABLE raw_series (id BIGSERIAL PRIMARY KEY, series_id TEXT NOT NULL, "
                "source_id INTEGER NOT NULL REFERENCES source_catalog(id), obs_date DATE NOT NULL, "
                "value DOUBLE PRECISION, pull_timestamp TIMESTAMPTZ NOT NULL, "
                "pull_status TEXT NOT NULL, raw_payload JSONB)"
            ))
            c.execute(text("INSERT INTO source_catalog (id, name) VALUES (1, 'TIINGO'), (2, 'yfinance')"))
        yield eng
    finally:
        eng.dispose()
        with pg_engine.begin() as c:
            c.execute(DropSchema(schema, cascade=True))


def _raw(c, sid: str, src: int, d: date, value: float, pulled: datetime, *,
         status: str = "SUCCESS", payload: dict | None = None) -> None:
    c.execute(text(
        "INSERT INTO raw_series (series_id, source_id, obs_date, value, pull_timestamp, "
        "pull_status, raw_payload) VALUES (:s, :src, :d, :v, :p, :st, CAST(:pl AS JSONB))"
    ), {"s": sid, "src": src, "d": d, "v": value, "p": pulled, "st": status,
        "pl": json.dumps(payload) if payload is not None else None})


def test_close_vintages_keep_their_own_source_and_receipt(schema_engine):
    with schema_engine.begin() as c:
        _raw(c, "YF:SPY:close", 1, TUE, 101.00, _ny(TUE, 19))
        _raw(c, "YF:SPY:close", 2, TUE, 101.04, _ny(TUE, 23))          # disagrees: kept apart
        _raw(c, "YF:SPY:close", 1, TUE, 99.00, _ny(TUE, 11))           # intraday: not settled
        _raw(c, "YF:SPY:close", 1, TUE, 102.00, _ny(TUE, 18), status="FAILED")
        _raw(c, "YF:SPY:close", 1, MON, 98.00, _ny(MON, 19))
        _raw(c, "YF:SPY:close", 2, TUE, 1.0, _ny(TUE, 20),
             payload={"capture_state": "PROVISIONAL"})                 # labelled not a close
        _raw(c, "YF:SPY:adj_close", 1, TUE, 90.0, _ny(TUE, 19))
    with schema_engine.connect() as c:
        market = ro.PostgresSettledMarket(c)
        got = sorted(
            (v.obs_date, v.source, v.value, v.received_at)
            for v in market.close_vintages(
                "SPY", start=TUE, end=TUE, known_at=_ny(TUE, 23, 30).astimezone(UTC),
                settled_after=lambda d: ro.session_settled_utc("SPY", d),
            )
        )
    assert got == [
        (TUE, "TIINGO", 101.00, _ny(TUE, 19)),
        (TUE, "yfinance", 101.04, _ny(TUE, 23)),
    ]
    assert all(r[3].tzinfo is not None for r in got)


def test_close_vintages_stop_at_the_grading_instant(schema_engine):
    with schema_engine.begin() as c:
        _raw(c, "YF:SPY:close", 1, TUE, 101.0, _ny(TUE, 19))
        _raw(c, "YF:SPY:close", 1, TUE, 101.5, _ny(TUE, 22))
    with schema_engine.connect() as c:
        market = ro.PostgresSettledMarket(c)
        values = [v.value for v in market.close_vintages(
            "SPY", start=TUE, end=TUE, known_at=_ny(TUE, 20).astimezone(UTC),
            settled_after=lambda d: ro.session_settled_utc("SPY", d),
        )]
    assert values == [101.0]


def test_splits_use_the_yf_symbol_and_the_known_at_bound(schema_engine):
    with schema_engine.begin() as c:
        _raw(c, "YF:NVDA:split_factor", 1, date(2024, 6, 10), 10.0, datetime(2024, 6, 10, 23, tzinfo=UTC))
        _raw(c, "YF:NVDA:split_factor", 1, date(2025, 1, 2), 2.0, datetime(2025, 1, 3, tzinfo=UTC))
        _raw(c, "YF:DX-Y.NYB:close", 2, TUE, 99.5, _ny(TUE, 19))     # TIINGO has no DX-Y.NYB
        _raw(c, "YF:BTC-USD:split_factor", 1, date(2024, 1, 1), 2.0, datetime(2024, 1, 2, tzinfo=UTC))
    with schema_engine.connect() as c:
        market = ro.PostgresSettledMarket(c)
        splits = market.split_events("NVDA", known_at=datetime(2024, 12, 31, tzinfo=UTC))
        assert [(s.effective_date, s.ratio) for s in splits] == [(date(2024, 6, 10), 10.0)]
        assert market.split_events("BTC", known_at=datetime(2026, 1, 1, tzinfo=UTC)) == ()
        dxy = list(market.close_vintages(
            "DXY", start=TUE, end=TUE, known_at=_ny(TUE, 20).astimezone(UTC),
            settled_after=lambda d: ro.session_settled_utc("DXY", d)))
    assert [(v.ticker, v.value) for v in dxy] == [("DXY", 99.5)]


def test_realize_over_postgres_rebases_a_split_close(schema_engine):
    with schema_engine.begin() as c:
        _raw(c, "YF:NVDA:split_factor", 1, date(2024, 6, 10), 10.0, datetime(2024, 6, 10, 23, tzinfo=UTC))
        _raw(c, "YF:NVDA:close", 1, date(2024, 6, 12), 125.20, _ny(date(2024, 6, 12), 19, 30))
    pred = ro.Prediction(id="p", ticker="NVDA", direction="BEARISH", entry_price=1224.40,
                         expiry=date(2024, 6, 12), created_at=datetime(2024, 6, 5, 15, tzinfo=UTC),
                         expected_move_pct=2.0)
    with schema_engine.connect() as c:
        out = ro.realize(pred, ro.PostgresSettledMarket(c), now=datetime(2024, 6, 13, tzinfo=UTC))
    assert (out.status, out.verdict) == ("verdict", "miss")
    assert out.close_in_entry_basis == pytest.approx(1252.0)
    assert out.evidence[0].source == "TIINGO"
    assert out.evidence[0].received_at == _ny(date(2024, 6, 12), 19, 30)
    assert out.graded_at - datetime(2024, 6, 13, tzinfo=UTC) == timedelta(0)
