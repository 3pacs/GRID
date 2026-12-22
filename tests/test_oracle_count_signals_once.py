"""A model counts each registry signal once toward its ``min_signals``.

The adapters re-register every signal on each run (``signal_id`` unchanged, a
new ``valid_from``), and each copy stays valid for hours or days: a
``lever_pullers`` trade is re-registered every 6 h and valid for 7 to 30 days,
so on 2026-12-22 one trade had a median of 65 valid copies. Counting rows let
one insider's single filing meet a three-signal minimum on its own, and the
aggregator weighted each signal by how often it had been republished.

``oracle.model_factory.signal_identity`` names a signal; the unit tests pin the
rule per source, the PostgreSQL tests run the real adapters several times and
read back through ``ModelFactory.get_signals_for_model``.
"""

from __future__ import annotations

import uuid
from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.schema import CreateSchema, DropSchema

from oracle.model_factory import (
    DAY_KEYED_SOURCES,
    ModelFactory,
    ModelSpec,
    latest_session_only,
    one_row_per_signal,
    signal_identity,
)

T0 = datetime(2026, 12, 1, 14, 0, tzinfo=UTC)


def _row(rid: int, source: str, *, signal_id: str | None = None, ticker: str | None = "AAPL",
         hours: float = 0.0, provenance: str | None = None, metadata: dict | str | None = None,
         signal_type: str = "DIRECTIONAL", direction: str = "bullish") -> dict:
    """A registry row as ``get_signals_for_model`` reads it."""
    return {
        "id": rid, "signal_id": signal_id, "source_module": source, "signal_type": signal_type,
        "ticker": ticker, "direction": direction, "value": 0.5, "confidence": 0.6,
        "valid_from": T0 + timedelta(hours=hours), "metadata": metadata, "provenance": provenance,
    }


def _ids(rows: list[dict]) -> list[int]:
    return [r["id"] for r in rows]


# ── The rule, per source ────────────────────────────────────────────────


def test_copies_of_one_trade_count_once_and_the_newest_copy_is_kept() -> None:
    rows = [_row(i, "lever_pullers", signal_id="trade-a", hours=-6 * i) for i in range(65)]

    kept = one_row_per_signal(rows)

    assert _ids(kept) == [0]


def test_distinct_actors_and_one_actors_distinct_trades_stay_separate() -> None:
    """``lever_pullers`` keys ``signal_id`` on (ticker, actor, action, trade date)."""
    prov_a = "lever_pullers:insider:actor-a:AAPL"
    rows = [
        _row(1, "lever_pullers", signal_id="a-2026-11-20", provenance=prov_a),
        _row(2, "lever_pullers", signal_id="a-2026-11-20", provenance=prov_a, hours=-6),
        _row(3, "lever_pullers", signal_id="a-2026-11-24", provenance=prov_a),  # same actor, later trade
        _row(4, "lever_pullers", signal_id="b-2026-11-20", provenance="lever_pullers:insider:actor-b:AAPL"),
    ]

    assert _ids(one_row_per_signal(rows)) == [1, 3, 4]


def test_a_day_keyed_measurement_re_taken_the_next_day_counts_once() -> None:
    """``sector_network`` puts the publish day in the id, not in ``provenance``."""
    prov = "sector_network:Technology:share:AAPL"
    rows = [
        _row(1, "sector_network", signal_id="share-1201", provenance=prov, hours=1),
        _row(2, "sector_network", signal_id="share-1130", provenance=prov, hours=-20),
        _row(3, "sector_network", signal_id="power-1201", provenance="sector_network:Technology:power:AAPL"),
    ]

    assert _ids(one_row_per_signal(rows)) == [1, 3]


def test_news_catalysts_of_two_types_stay_two_signals() -> None:
    prov = "news_impact:catalyst:AAPL"
    rows = [
        _row(1, "news_intel", signal_id="c1", provenance=prov, metadata={"catalyst_type": "earnings"}),
        _row(2, "news_intel", signal_id="c2", provenance=prov, metadata='{"catalyst_type": "guidance"}'),
        _row(3, "news_intel", signal_id="c3", provenance=prov, metadata={"catalyst_type": "earnings"},
             hours=-24),
    ]

    assert _ids(one_row_per_signal(rows)) == [1, 2]


def test_one_ai_trader_agents_buy_and_sell_stay_two_signals() -> None:
    """``provenance`` names the agent and ticker; the action is only in the id and metadata."""
    prov = "ai_trader:agent-1:AAPL"
    rows = [
        _row(1, "ai_trader", signal_id="buy-1201", provenance=prov, metadata={"action": "buy"}),
        _row(2, "ai_trader", signal_id="sell-1201", provenance=prov, metadata={"action": "sell"},
             direction="bearish"),
        _row(3, "ai_trader", signal_id="buy-1130", provenance=prov, metadata={"action": "buy"},
             hours=-20),
    ]

    assert _ids(one_row_per_signal(rows)) == [1, 2]


def test_features_are_one_signal_each() -> None:
    """541 ``feature:sentiment`` rows on 2026-12-22 were 541 features, not copies."""
    rows = [
        _row(1, "feature:sentiment", signal_id="f1", ticker=None, provenance="feature_registry:f1",
             direction="neutral"),
        _row(2, "feature:sentiment", signal_id="f2", ticker=None, provenance="feature_registry:f2",
             direction="neutral"),
        _row(3, "feature:sentiment", signal_id="f1-prev-day", ticker=None,
             provenance="feature_registry:f1", hours=-1, direction="neutral"),
    ]

    assert _ids(one_row_per_signal(rows)) == [1, 2]


def test_a_regime_state_is_one_signal_across_states_and_days() -> None:
    src = "alpha_research:vix_exposure"
    rows = [
        _row(1, src, signal_id="regime:calm:2026-12-01", ticker=None, signal_type="REGIME"),
        _row(2, src, signal_id="regime:normal:2026-11-30", ticker=None, signal_type="REGIME", hours=-20),
    ]

    assert _ids(one_row_per_signal(rows)) == [1]


def test_a_factor_rank_is_one_signal_per_ticker() -> None:
    src = "alpha_research:unbounded_factor"
    rows = [
        _row(1, src, signal_id="AAPL:2026-12-01", provenance=f"{src} as_of 2026-12-01"),
        _row(2, src, signal_id="AAPL:2026-11-30", provenance=f"{src} as_of 2026-11-30", hours=-8),
        _row(3, src, signal_id="MSFT:2026-12-01", ticker="MSFT"),
    ]

    assert _ids(one_row_per_signal(rows)) == [1, 3]


def test_sources_tickers_and_signal_types_are_kept_apart() -> None:
    rows = [
        _row(1, "dollar_flows", signal_id="m", provenance="dollar_flows:insider:AAPL",
             signal_type="MAGNITUDE"),
        _row(2, "dollar_flows", signal_id="d", provenance="dollar_flows:insider:AAPL"),
        _row(3, "dollar_flows", signal_id="m2", ticker="MSFT", provenance="dollar_flows:insider:AAPL",
             signal_type="MAGNITUDE"),
        _row(4, "trust_scorer", signal_id="m", provenance="dollar_flows:insider:AAPL",
             signal_type="MAGNITUDE"),
    ]

    assert _ids(one_row_per_signal(rows)) == [1, 2, 3, 4]


def test_empty_ticker_and_null_ticker_are_the_same_market_wide_signal() -> None:
    """``get_signals_for_model`` reads both as market-wide."""
    rows = [
        _row(1, "flow_thesis", signal_id="unified", ticker=None),
        _row(2, "flow_thesis", signal_id="unified", ticker="", hours=-4),
    ]

    assert _ids(one_row_per_signal(rows)) == [1]


def test_unnamed_rows_are_never_merged() -> None:
    """No ``provenance`` on a day-keyed source falls back to the id; no id, its own signal."""
    rows = [
        _row(1, "sector_network", signal_id="s1"),
        _row(2, "sector_network", signal_id="s2"),
        _row(3, "sector_network", signal_id="s1", hours=-1),
        _row(4, "unknown_source"),
        _row(5, "unknown_source"),
    ]

    assert _ids(one_row_per_signal(rows)) == [1, 2, 4, 5]


def test_newest_wins_whatever_the_input_order_and_order_is_kept() -> None:
    rows = [
        _row(1, "earnings_intel", signal_id="e", hours=-12),
        _row(2, "lever_pullers", signal_id="t"),
        _row(3, "earnings_intel", signal_id="e", hours=0),
        _row(4, "earnings_intel", signal_id="e", hours=0),  # tie: the earlier row stays
    ]
    naive = _row(5, "x", signal_id="n")
    naive["valid_from"] = datetime(2026, 12, 2, 9, 0)  # naive reads as UTC
    aware = _row(6, "x", signal_id="n", hours=1)

    assert _ids(one_row_per_signal(rows)) == [2, 3]
    assert _ids(one_row_per_signal([aware, naive])) == [5]


def test_every_day_keyed_source_names_its_signal_by_provenance() -> None:
    for source, keys in DAY_KEYED_SOURCES.items():
        meta = {k: "v" for k in keys}
        a = _row(1, source, signal_id="day-1", provenance="p", metadata=meta)
        b = _row(2, source, signal_id="day-2", provenance="p", metadata=meta, hours=-24)
        assert signal_identity(a) == signal_identity(b), source


def test_a_session_bounded_factor_still_keeps_its_newest_session() -> None:
    src = "alpha_research:dual_horizon_equity"

    def factor(rid: int, session: str, hours: float) -> dict:
        return _row(rid, src, signal_id=f"AAPL:{session}", metadata={"session_date": session},
                    hours=hours)

    # A late re-publish of the older session must not displace the newer one.
    rows = [factor(1, "2026-11-27", 2), factor(2, "2026-11-28", 1), factor(3, "2026-11-28", 0)]

    assert _ids(one_row_per_signal(latest_session_only(rows))) == [2]


def test_min_signals_counts_evidence_not_copies() -> None:
    """One insider's filing, re-registered 40 times, no longer meets a minimum of three."""
    spec = ModelSpec(name="m", signal_sources=["lever_pullers"], min_signals=3)
    one_trade = [_row(i, "lever_pullers", signal_id="only-trade", hours=-6 * i) for i in range(40)]
    three_actors = [_row(100 + i, "lever_pullers", signal_id=f"actor-{i}") for i in range(3)]

    assert len(one_row_per_signal(one_trade)) < spec.min_signals
    assert len(one_row_per_signal(three_actors)) == spec.min_signals


# ── PostgreSQL: the real adapters, run several times ────────────────────

_REGISTRY_DDL = """
CREATE TABLE signal_registry (
    id              BIGSERIAL PRIMARY KEY,
    signal_id       TEXT NOT NULL,
    source_module   TEXT NOT NULL,
    signal_type     TEXT NOT NULL,
    ticker          TEXT,
    direction       TEXT NOT NULL,
    value           DOUBLE PRECISION NOT NULL,
    z_score         DOUBLE PRECISION,
    confidence      DOUBLE PRECISION NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    valid_from      TIMESTAMPTZ NOT NULL,
    valid_until     TIMESTAMPTZ,
    freshness_hours DOUBLE PRECISION,
    metadata        JSONB,
    provenance      TEXT,
    UNIQUE (signal_id, valid_from)
)
"""


@pytest.fixture
def registry_engine(pg_engine):
    """A private schema in a disposable ``*_test`` database."""
    if not (pg_engine.url.database or "").endswith("_test"):
        pytest.skip("The registry proof requires a database ending in _test")
    schema = "count_once_" + uuid.uuid4().hex
    with pg_engine.begin() as conn:
        conn.execute(CreateSchema(schema))
    engine = create_engine(pg_engine.url, connect_args={
        "options": "-c search_path=" + schema + " -c statement_timeout=5000",
    })
    try:
        with engine.begin() as conn:
            conn.execute(text("CREATE TABLE oracle_models (name TEXT PRIMARY KEY, active BOOLEAN)"))
            conn.execute(text("INSERT INTO oracle_models VALUES ('m', TRUE)"))
            conn.execute(text(_REGISTRY_DDL))
            conn.execute(text("""
                CREATE TABLE signal_sources (
                    ticker TEXT, source_type TEXT, source_id TEXT, signal_type TEXT,
                    signal_date DATE, trust_score DOUBLE PRECISION, outcome TEXT
                )
            """))
            conn.execute(text("""
                CREATE TABLE lever_pullers (
                    source_type TEXT, source_id TEXT, influence_rank DOUBLE PRECISION,
                    category TEXT, name TEXT
                )
            """))
            conn.execute(text("""
                CREATE TABLE dollar_flows (
                    ticker TEXT, source_type TEXT, direction TEXT, amount_usd DOUBLE PRECISION,
                    confidence TEXT, created_at TIMESTAMPTZ
                )
            """))
        yield engine
    finally:
        engine.dispose()
        with pg_engine.begin() as conn:
            conn.execute(DropSchema(schema, cascade=True))


def _factory(engine, sources: list[str]) -> ModelFactory:
    factory = ModelFactory.__new__(ModelFactory)
    factory.engine = engine
    factory.get_model_spec = lambda name: ModelSpec(name=name, signal_sources=sources)
    return factory


def _run(adapter, engine, now: datetime) -> int:
    from intelligence.signal_registry import SignalRegistry

    return SignalRegistry.register(adapter._build_signals(engine, now), engine)


def test_repeated_lever_puller_runs_count_once_and_distinct_actors_count_apart(
    registry_engine, monkeypatch,
) -> None:
    from intelligence.adapters.lever_pullers_adapter import LeverPullersAdapter

    monkeypatch.setenv("GRID_SIGNAL_REGISTRY", "1")
    trades = [
        # (ticker, actor, action, trade date)
        ("AAPL", "actor-a", "BUY", date(2026, 11, 20)),
        ("AAPL", "actor-a", "BUY", date(2026, 11, 24)),  # the same insider's second filing
        ("AAPL", "actor-b", "BUY", date(2026, 11, 20)),
        ("MSFT", "actor-c", "SELL", date(2026, 11, 21)),
    ]
    with registry_engine.begin() as conn:
        for ticker, actor, action, day in trades:
            conn.execute(text(
                "INSERT INTO signal_sources VALUES (:t, 'insider', :a, :act, :d, 0.7, 'PENDING')"
            ), {"t": ticker, "a": actor, "act": action, "d": day})
            conn.execute(text(
                "INSERT INTO lever_pullers VALUES ('insider', :a, 0.6, 'insider', :a)"
            ), {"a": actor})

    adapter = LeverPullersAdapter()
    for run in range(4):  # four 6-hourly runs, every copy still valid (7 days)
        assert _run(adapter, registry_engine, T0 + timedelta(hours=6 * run)) == len(trades)
    as_of = T0 + timedelta(hours=19)
    with registry_engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM signal_registry")).scalar_one() == 16

    rows = _factory(registry_engine, ["lever_pullers"]).get_signals_for_model("m", as_of, ticker="AAPL")

    assert len(rows) == 3  # three trades by two actors, not 12 copies
    assert {r["valid_from"] for r in rows} == {T0 + timedelta(hours=18)}
    assert sorted(r["metadata"]["puller_name"] for r in rows) == ["actor-a", "actor-a", "actor-b"]
    assert len(rows) >= ModelSpec(name="m").min_signals
    msft = _factory(registry_engine, ["lever_pullers"]).get_signals_for_model("m", as_of, ticker="MSFT")
    assert len(msft) == 1 < ModelSpec(name="m").min_signals  # was 4 copies, enough to vote


def test_a_dollar_flow_re_measured_after_midnight_counts_once(registry_engine, monkeypatch) -> None:
    """The adapter keys the id on the publish day; both runs are valid at 01:30."""
    from intelligence.adapters.dollar_flows_adapter import DollarFlowsAdapter

    monkeypatch.setenv("GRID_SIGNAL_REGISTRY", "1")
    with registry_engine.begin() as conn:
        for ticker, source_type in (("AAPL", "insider"), ("AAPL", "congress")):
            conn.execute(text(
                "INSERT INTO dollar_flows VALUES (:t, :s, 'inflow', 500000, 'high', :c)"
            ), {"t": ticker, "s": source_type, "c": T0 - timedelta(days=1)})

    late, early = datetime(2026, 12, 1, 23, 0, tzinfo=UTC), datetime(2026, 12, 2, 1, 0, tzinfo=UTC)
    assert _run(DollarFlowsAdapter(), registry_engine, late) == 2
    assert _run(DollarFlowsAdapter(), registry_engine, early) == 2
    with registry_engine.connect() as conn:
        assert conn.execute(text(
            "SELECT count(DISTINCT signal_id) FROM signal_registry"
        )).scalar_one() == 4

    rows = _factory(registry_engine, ["dollar_flows"]).get_signals_for_model(
        "m", early + timedelta(minutes=30), ticker="AAPL",
    )

    assert sorted(r["provenance"] for r in rows) == [
        "dollar_flows:congress:AAPL", "dollar_flows:insider:AAPL",
    ]
    assert {r["valid_from"] for r in rows} == {early}
