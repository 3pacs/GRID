"""PostgreSQL proof of ``trade_signal_trust_20261224``: the handler's rows, redelivery, and the view that adds them up."""
from __future__ import annotations

import importlib.util
import os
import uuid
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, text

import oracle.entry_price_policy as policy
from contracts.handlers import trust
from contracts.schemas import PostmortemCompleted, SignalGrades
from intelligence.postmortem import InMemoryEmit, PostMortem, _emit_trade_postmortem, _grade_losing_trade
from trading.options_recommender import OptionsRecommendation, OptionsRecommender

MIGRATION = Path(__file__).resolve().parents[1] / "migrations/versions/trade_signal_trust_20261224.py"
REFERENCE_MIGRATION = MIGRATION.with_name("opt_rec_entry_ref_20261229.py")


@pytest.fixture
def pg(monkeypatch):
    db_url = os.environ.get("GRID_TEST_DB_URL")
    if not db_url:
        pytest.skip("GRID_TEST_DB_URL is not configured")
    pytest.importorskip("alembic")
    spec = importlib.util.spec_from_file_location("trade_signal_trust_20261224", MIGRATION)
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    admin = create_engine(db_url)
    schema = f"trust_{uuid.uuid4().hex[:12]}"
    with admin.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(admin.url, connect_args={"options": f"-csearch_path={schema}"})
    try:
        for _ in range(2):  # a second run finds everything there and changes nothing
            with engine.begin() as conn:
                monkeypatch.setattr(migration, "op", SimpleNamespace(execute=lambda sql, c=conn: c.execute(text(sql))))
                migration.upgrade()
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()


def _loss(*wrong: str, right: tuple[str, ...] = ()) -> PostmortemCompleted:
    return PostmortemCompleted(
        producer_module="trading.options_recommender", correlation_id=uuid.uuid4(), prediction_id=uuid.uuid4(),
        ticker="XOM", verdict="MISS", realized_pnl=Decimal("-0.5"), signals_used=[], root_cause="moved down",
        contributing_signal_ids=[],
        signal_grades=SignalGrades(entry_basis="signal_time_quote", entry_at=datetime(2026, 11, 9, 14, 55, tzinfo=timezone.utc),
                                   entry_price=100.0, exit_session=date(2026, 11, 13),
                                   exit_price=94.0, right=list(right), wrong=list(wrong)),
    )


def _lower(evt: PostmortemCompleted, engine) -> None:
    # As the bus delivers it: through JSON and back.
    trust.on_postmortem_completed(PostmortemCompleted(**evt.model_dump(mode="json")), engine=engine)


def _trust(engine) -> dict[str, tuple[Decimal, int]]:
    with engine.connect() as conn:
        return {r[0]: (r[1], r[2]) for r in conn.execute(
            text("SELECT signal, trust_score, events FROM trade_signal_trust"))}


def test_losses_add_up_and_a_redelivery_counts_once(pg):
    first = _loss("pcr", "charm", right=("max_pain",))
    _lower(first, pg)
    _lower(first, pg)
    _lower(_loss("pcr", right=("charm",)), pg)

    assert _trust(pg) == {"pcr": (Decimal("0.44"), 2), "charm": (Decimal("0.47"), 1)}


def test_trust_stops_at_zero(pg):
    for _ in range(18):
        _lower(_loss("pcr"), pg)
    assert _trust(pg) == {"pcr": (Decimal(0), 18)}


DECISION = datetime(2026, 11, 9, 15, tzinfo=timezone.utc)
FRIDAY, EXPIRY = date(2026, 11, 6), date(2026, 11, 13)


class _AnyDatetime(type(datetime)):
    def __instancecheck__(cls, value):
        return isinstance(value, datetime)


def _clock_at(instant: datetime) -> type:
    """``datetime`` whose now() is ``instant``."""
    return _AnyDatetime("_Clock", (datetime,), {"now": classmethod(lambda _cls, tz=None: instant)})


def _market(pg, *, registered: datetime) -> None:
    """Friday 100, 90 at the signal on Monday, 94 at expiry: up since the signal."""
    with pg.begin() as conn:
        conn.execute(text("CREATE TABLE source_catalog (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"))
        conn.execute(text(
            "CREATE TABLE raw_series (id BIGSERIAL PRIMARY KEY, series_id TEXT NOT NULL, source_id INTEGER NOT NULL,"
            " obs_date DATE NOT NULL, value DOUBLE PRECISION, pull_timestamp TIMESTAMPTZ NOT NULL,"
            " pull_status TEXT NOT NULL, raw_payload JSONB)"))
        conn.execute(text("INSERT INTO source_catalog VALUES (1, 'TIINGO')"))
        conn.execute(text(
            "CREATE TABLE options_capture_batches (capture_ordinal BIGSERIAL, capture_batch_id TEXT, ticker TEXT,"
            " snap_date DATE, spot_price DOUBLE PRECISION, provider_regular_market_at TIMESTAMPTZ, spot_provider TEXT,"
            " capture_source TEXT, capture_started_at TIMESTAMPTZ, capture_completed_at TIMESTAMPTZ,"
            " registered_at TIMESTAMPTZ, backfilled BOOLEAN, clock_metadata JSONB)"))
        conn.execute(
            text("INSERT INTO options_capture_batches (capture_batch_id, ticker, snap_date, spot_price,"
                 " provider_regular_market_at, spot_provider, capture_source, capture_started_at,"
                 " capture_completed_at, registered_at, backfilled)"
                 " VALUES ('b1', 'SPY', '2026-11-09', 90, :q, 'cboe', 'options_puller', :q, :c, :r, FALSE)"),
            {"q": DECISION - timedelta(minutes=5), "c": DECISION - timedelta(minutes=4), "r": registered})
        for day, value in ((FRIDAY, 100.0), (EXPIRY, 94.0)):
            conn.execute(
                text("INSERT INTO raw_series (series_id, source_id, obs_date, value, pull_timestamp, pull_status)"
                     " VALUES ('YF:SPY:close', 1, :d, :v, :p, 'SUCCESS')"),
                {"d": day, "v": value, "p": datetime.combine(day, time(23, 30), timezone.utc)},
            )


def _recommend(pg, monkeypatch, *, read_at: datetime | None):
    """The recommender's own read and insert on a table the migration widened; returns what is stored."""
    spec = importlib.util.spec_from_file_location("opt_rec_entry_ref", REFERENCE_MIGRATION)
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    schema = (MIGRATION.parents[2] / "schema.sql").read_text()
    table = schema[schema.index("CREATE TABLE IF NOT EXISTS options_recommendations ("):]
    with pg.begin() as conn:
        conn.execute(text(table[:table.index(");") + 2]))
        conn.execute(text("ALTER TABLE options_recommendations DROP COLUMN entry_reference,"
                          " ADD COLUMN signals JSONB, ADD COLUMN opposing_signals JSONB"))
        monkeypatch.setattr(migration, "op", SimpleNamespace(execute=lambda sql: conn.execute(text(sql))))
        migration.upgrade()
    rec = OptionsRecommendation(ticker="SPY", direction="CALL", strike=105.0, expiry=EXPIRY.isoformat(),
                                entry_price=1.0, underlying_price=90.0, generated_at=DECISION.isoformat())
    if read_at is not None:
        with monkeypatch.context() as m:
            m.setattr(policy, "datetime", _clock_at(read_at))
            quotes = OptionsRecommender._read_entry_quotes(pg, None)
        rec.entry_reference = policy.entry_reference(quotes.get("SPY"), underlying_price=90.0, decided_at=DECISION)
    assert OptionsRecommender._persist_recommendations(None, pg, [rec]) == 1
    with pg.connect() as conn:
        return conn.execute(text("SELECT generated_at, entry_reference FROM options_recommendations")).one()


BEFORE = DECISION - timedelta(seconds=1)


@pytest.mark.parametrize("read_at,registered,basis,lowered", [
    (BEFORE, DECISION - timedelta(minutes=3), "signal_time_quote", {"max_pain": (Decimal("0.47"), 1)}),
    # Registered before the decision but seen only after it: it may have been committed in between.
    (DECISION + timedelta(seconds=1), DECISION - timedelta(minutes=3), "reconstructed_signal_reference", {}),
    (None, DECISION - timedelta(minutes=3), "reconstructed_signal_reference", {}),
    # The capture landed after the decision, so only Friday's close is left.
    (BEFORE, DECISION + timedelta(seconds=1), "prior_settled_close", {}),
], ids=["read-before", "read-after", "not-read", "quote-came-after"])
def test_a_losing_trade_is_graded_from_stored_prices_and_lowers_only_the_wrong_signal(
        pg, monkeypatch, read_at, registered, basis, lowered):
    """Recommender to ``trade_signal_trust``: a call expired worthless on a stock that rose since the signal."""
    _market(pg, registered=registered)
    decided_at, reference = _recommend(pg, monkeypatch, read_at=read_at)
    pm = PostMortem(
        trade_id=7, ticker="SPY", direction="CALL", outcome="EXPIRED", actual_return=-1.0,
        data_at_decision={"decision_signals": [{"name": "pcr", "direction": "CALL"}],
                          "decision_signals_opposing": [{"name": "max_pain", "direction": "PUT"}]},
        thesis_at_decision="", sanity_results_at_decision={}, what_actually_happened="", price_path=[],
        failure_category="", root_cause="", which_signals_were_wrong=[], which_signals_were_right=[],
        what_we_missed="", recommended_fix="", confidence_in_analysis=0.5, generated_at="",
    )
    pm.signal_grades = _grade_losing_trade(
        pg, pm, decision_at=decided_at, expiry=EXPIRY, entry_reference=reference,
        closed_at=datetime(2026, 11, 14, 7, tzinfo=timezone.utc), now=datetime(2026, 11, 14, 8, tzinfo=timezone.utc))
    sent = InMemoryEmit()
    _emit_trade_postmortem(pm=pm, trade_id=7, emit=sent)
    for _ in range(2):  # delivered twice
        _lower(sent.events[0], pg)

    assert _trust(pg) == lowered
    assert pm.signal_grades["entry_basis"] == basis
    # Friday's close alone would have blamed the call's backer.
    assert pm.signal_grades["wrong"] == (["pcr"] if basis == "prior_settled_close" else ["max_pain"])
    with pg.connect() as conn:
        notes = conn.execute(text("SELECT notes FROM trade_signal_trust_events")).scalars().all()
    assert [n.split(";")[0] for n in notes] == (
        ["stock 90 (2026-11-09 14:55+0000) -> 94 (2026-11-13)"] if lowered else [])


@pytest.mark.parametrize("stored", [True, False])
def test_the_column_is_not_dropped_while_a_reference_is_stored(pg, monkeypatch, stored):
    _market(pg, registered=DECISION - timedelta(minutes=3))
    _recommend(pg, monkeypatch, read_at=BEFORE if stored else None)
    spec = importlib.util.spec_from_file_location("opt_rec_entry_ref", REFERENCE_MIGRATION)
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    with pg.connect() as conn:
        monkeypatch.setattr(migration, "op", SimpleNamespace(
            execute=lambda sql: conn.execute(text(sql)), get_bind=lambda: conn))
        if stored:
            with pytest.raises(RuntimeError, match="1 options_recommendations rows"):
                migration.downgrade()
        else:
            migration.downgrade()
            conn.execute(text("SELECT id FROM options_recommendations"))
