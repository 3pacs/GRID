"""PostgreSQL proof of ``trade_signal_trust_20261224``: the writer's rows, redelivery, and the view that adds them up."""
from __future__ import annotations

import importlib.util
import os
import uuid
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, text

from contracts.schemas import PostmortemCompleted, SignalRef
from intelligence.trust_scorer import TrustScorer

MIGRATION = Path(__file__).resolve().parents[1] / "migrations/versions/trade_signal_trust_20261224.py"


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


def _loss(*sources: str) -> PostmortemCompleted:
    refs = [SignalRef(signal_id=uuid.uuid4(), source=s, trust_at_prediction=0.5, weight_at_prediction=1.0)
            for s in sources]
    return PostmortemCompleted(
        producer_module="trading.options_recommender", correlation_id=uuid.uuid4(), prediction_id=uuid.uuid4(),
        ticker="XOM", verdict="MISS", realized_pnl=Decimal("-0.5"), signals_used=refs, root_cause="moved down",
        contributing_signal_ids=[r.signal_id for r in refs],
    )


def _lower(evt: PostmortemCompleted, engine) -> None:
    TrustScorer(engine).lower_trust_after_losing_trade(prediction_id=evt.prediction_id, signals=evt.signals_used)


def _trust(engine) -> dict[str, tuple[Decimal, int]]:
    with engine.connect() as conn:
        return {r[0]: (r[1], r[2]) for r in conn.execute(
            text("SELECT signal, trust_score, events FROM trade_signal_trust"))}


def test_losses_add_up_and_a_redelivery_counts_once(pg):
    first = _loss("wrong:pcr", "wrong:charm", "right:max_pain")
    _lower(first, pg)
    _lower(first, pg)
    _lower(_loss("wrong:pcr", "right:charm"), pg)

    assert _trust(pg) == {"pcr": (Decimal("0.44"), 2), "charm": (Decimal("0.47"), 1)}


def test_trust_stops_at_zero(pg):
    for _ in range(18):
        _lower(_loss("wrong:pcr"), pg)
    assert _trust(pg) == {"pcr": (Decimal(0), 18)}
