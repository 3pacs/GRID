"""Optional disposable PostgreSQL DB only. Tests create session-local TEMP tables."""
import os

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

from oracle import roster_repair as rr
from oracle.model_families import FamilyReach


def test_roster_apply_transaction_restores_prior_write_and_audit_on_drift():
    url = os.environ.get("ROSTER_REPAIR_SYNTHETIC_PG_URL")
    if not url:
        pytest.skip("no disposable fixture configured")
    parsed = make_url(url)
    assert parsed.get_backend_name() == "postgresql" and parsed.host == "127.0.0.1"
    assert parsed.database == "roster_repair_synthetic" and not parsed.query
    engine = create_engine(url)
    try:
        with engine.connect() as conn:
            with conn.begin():
                conn.execute(text("CREATE TEMP TABLE oracle_models (name text PRIMARY KEY, version text, "
                                  "created_by text, active boolean, signal_families jsonb, signal_sources jsonb, "
                                  "last_updated timestamptz)"))
                conn.execute(text("CREATE TEMP TABLE oracle_iterations (models_updated int, predictions_scored int,"
                                  "weight_changes jsonb, notes text)"))
                conn.execute(text("""INSERT INTO oracle_models VALUES
                    ('a','v1','evolver:mutation',true, NULL,'["feature:equity"]',NULL),
                    ('b','v1','evolver:mutation',true,'[]','["feature:equity"]',NULL)"""))
                plans = rr.plan_backfill(rr.load_models(conn), {"equity": FamilyReach(4, 2)}, {}, {})
                assert [p.name for p in plans if p.action == "set_families"] == ["a", "b"]
                opts = dict(kind="backfill", actions={"set_families"}, max_changes=2)
                token = rr.plan_digest(plans, **opts)
            # A change committed AFTER the review. The first row matches and writes,
            # the second does not: the transaction must undo the first.
            with conn.begin():
                conn.execute(text("UPDATE oracle_models SET signal_sources='[]' WHERE name='b'"))
            with pytest.raises(rr.PlanDrift, match="b: set_families matched 0"):
                with conn.begin():
                    rr.apply_plans(conn, plans, approved_digest=token, **opts)
            with conn.begin():
                assert conn.scalar(text("SELECT signal_families IS NULL FROM oracle_models WHERE name='a'"))
                assert conn.scalar(text("SELECT count(*) FROM oracle_iterations")) == 0
                conn.execute(text("""UPDATE oracle_models SET signal_sources='["feature:equity"]' WHERE name='b'"""))
                assert rr.apply_plans(conn, plans, approved_digest=token, **opts) == {"set_families": 2}
                assert conn.scalar(text("SELECT weight_changes->>'plan_sha' FROM oracle_iterations")) == token
    finally:
        engine.dispose()
