"""Real-PostgreSQL proof that a roster repair writes the reviewed plan or nothing.

Codex hold 6138644952 on #1542 asked for a synthetic PostgreSQL drift and
rollback fixture before any operator run. Each test runs in a throwaway
schema (random name, dropped afterwards) holding ``oracle_models`` with the
columns ``ModelFactory`` adds and ``oracle_iterations`` as ``OracleEngine``
creates it. No production table is read or written.

* A row that changes after the dry run (a family-less model gains families,
  a hand-built model's subscription changes) refuses the apply: nothing is
  written and no audit row appears.
* A failure after the first UPDATE (the audit insert) rolls back every
  UPDATE in the transaction.
* Empty feature coverage never becomes a retirement, and the writer refuses a
  retirement whose recorded basis is missing, on a real transaction.
* Two models with identical inputs both get their families; a forged clone
  retirement is refused (hold 6166221787: confidence differs by model).
* The scripts end to end: dry run, digest, apply; over a cap exits 3 and the
  same apply after a drift exits 2, both with the roster unchanged.

Uses ``GRID_TEST_DB_URL``; the dedicated CI step sets
``REQUIRE_ROSTER_REPAIR_PG=1`` so a skip fails.
"""

from __future__ import annotations

import json
import os
import sys
import uuid
from typing import Any

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from oracle import roster_repair as rr
from oracle.model_families import FamilyReach, FeatureCoverage

READABLE = {"equity": FamilyReach(40, 30), "vol": FamilyReach(20, 12), "credit": FamilyReach(6, 4)}
COVERAGE = FeatureCoverage(reach=READABLE, eligible={f: r.features for f, r in READABLE.items()})
CAPS = {"set_families": 10, "retire": 10, "reactivate": 10}
BOTH = {"set_families", "retire"}


@pytest.fixture
def roster_pg():
    db_url = os.environ.get("GRID_TEST_DB_URL")
    if not db_url:
        if os.environ.get("REQUIRE_ROSTER_REPAIR_PG") == "1":
            pytest.fail("GRID_TEST_DB_URL is required for the roster repair PostgreSQL proof")
        pytest.skip("GRID_TEST_DB_URL is not configured")
    admin = create_engine(db_url, pool_pre_ping=True)
    schema = f"roster_{uuid.uuid4().hex[:12]}"
    with admin.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(admin.url, connect_args={"options": f"-csearch_path={schema}"})
    try:
        with engine.begin() as conn:
            # oracle/engine.py's table plus the columns ModelFactory._ensure_columns adds.
            conn.execute(text(
                "CREATE TABLE oracle_models (name TEXT PRIMARY KEY, version TEXT, description TEXT,"
                " signal_families JSONB, weight DOUBLE PRECISION DEFAULT 1.0, active BOOLEAN,"
                " predictions_made INTEGER DEFAULT 0, last_updated TIMESTAMPTZ,"
                " signal_sources JSONB, signal_filters JSONB, created_by TEXT DEFAULT 'human',"
                " parent_model TEXT)"))
            conn.execute(text(
                "CREATE TABLE oracle_iterations (id SERIAL PRIMARY KEY, iteration_at TIMESTAMPTZ DEFAULT NOW(),"
                " models_updated INTEGER, predictions_scored INTEGER, best_model TEXT,"
                " best_hit_rate DOUBLE PRECISION, worst_model TEXT, worst_hit_rate DOUBLE PRECISION,"
                " weight_changes JSONB, notes TEXT)"))
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        admin.dispose()


def _seed(engine: Engine, name: str, *, active: bool, created_by: str, families: Any,
          sources: list[str], filters: dict | None = None) -> None:
    fam = families if isinstance(families, str) else json.dumps(families)
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO oracle_models (name, active, created_by, signal_families, signal_sources, signal_filters)"
            " VALUES (:n, :a, :c, CAST(:f AS jsonb), CAST(:s AS jsonb), CAST(:fl AS jsonb))"
        ), {"n": name, "a": active, "c": created_by, "f": fam, "s": json.dumps(sources),
            "fl": None if filters is None else json.dumps(filters)})


def _seed_backfill(engine: Engine) -> None:
    _seed(engine, "hyp_a", active=True, created_by="evolver:hypothesis", families=[],
          sources=["alpha_research:dual_horizon_equity"])
    # Same engine inputs as hyp_a (still not retired: confidence differs by model); legacy "[]".
    _seed(engine, "hyp_a2", active=True, created_by="evolver:hypothesis", families='"[]"',
          sources=["alpha_research:dual_horizon_equity"])
    _seed(engine, "hyp_d", active=True, created_by="evolver:hypothesis", families=[],
          sources=["snap:llm_task_offshore_tier1"])
    _seed(engine, "flow_momentum", active=False, created_by="human", families=["equity", "vol"],
          sources=["feature:vol", "trust_scorer"])


def _snapshot(engine: Engine) -> list[tuple]:
    with engine.connect() as conn:
        models = conn.execute(text(
            "SELECT name, active, created_by, signal_families::text, signal_sources::text,"
            " signal_filters::text, last_updated FROM oracle_models ORDER BY name")).fetchall()
        audits = conn.execute(text("SELECT COUNT(*) FROM oracle_iterations")).scalar_one()
    return [tuple(r) for r in models] + [("audit_rows", audits)]


def _backfill_plan(engine: Engine, coverage: FeatureCoverage = COVERAGE) -> list[rr.ModelPlan]:
    with engine.connect() as conn:
        models = rr.load_models(conn)
    return rr.plan_backfill(models, coverage, {}, {"hyp_a": 5})


def test_the_reviewed_backfill_writes_exactly_its_plan(roster_pg: Engine) -> None:
    _seed_backfill(roster_pg)
    plans = _backfill_plan(roster_pg)
    assert {p.name: p.action for p in plans} == {
        "hyp_a": "set_families", "hyp_a2": "set_families", "hyp_d": "retire"}
    with roster_pg.begin() as conn:
        done = rr.apply_plans(conn, plans, kind="backfill", actions=BOTH, caps=CAPS, plan_sha="sha")
    assert done == {"retire": 1, "set_families": 2}
    with roster_pg.connect() as conn:
        rows = {r["name"]: r for r in conn.execute(text(
            "SELECT name, active, signal_families FROM oracle_models")).mappings()}
        audit = conn.execute(text("SELECT weight_changes, notes FROM oracle_iterations")).mappings().one()
    assert (rows["hyp_a"]["active"], rows["hyp_a"]["signal_families"]) == (True, ["equity"])
    assert (rows["hyp_a2"]["active"], rows["hyp_a2"]["signal_families"]) == (True, ["equity"])
    assert rows["hyp_d"]["active"] is False
    assert rows["flow_momentum"]["active"] is False                       # not in this plan
    assert audit["notes"] == "operator:roster_repair:backfill:retire,set_families"
    assert audit["weight_changes"]["plan_sha"] == "sha"


def test_a_model_that_gained_families_after_the_plan_is_not_retired(roster_pg: Engine) -> None:
    """The hold's case: retirement matched only name and active, so this row was deactivated."""
    _seed_backfill(roster_pg)
    plans = _backfill_plan(roster_pg)
    with roster_pg.begin() as conn:                                       # drift, committed elsewhere
        conn.execute(text("UPDATE oracle_models SET signal_families = '[\"equity\"]'::jsonb WHERE name = 'hyp_d'"))
    before = _snapshot(roster_pg)
    with pytest.raises(rr.PlanDrift, match="hyp_d"):
        with roster_pg.begin() as conn:
            rr.apply_plans(conn, plans, kind="backfill", actions=BOTH, caps=CAPS)
    assert _snapshot(roster_pg) == before


def test_a_failure_after_the_first_update_rolls_every_update_back(roster_pg: Engine) -> None:
    _seed_backfill(roster_pg)
    plans = _backfill_plan(roster_pg)
    before = _snapshot(roster_pg)
    with roster_pg.begin() as conn:                                       # the audit insert will fail
        conn.execute(text("ALTER TABLE oracle_iterations ADD CONSTRAINT no_audit CHECK (notes IS NULL)"))
    with pytest.raises(Exception, match="no_audit"):
        with roster_pg.begin() as conn:
            rr.apply_plans(conn, plans, kind="backfill", actions=BOTH, caps=CAPS)
    assert _snapshot(roster_pg) == before


def test_a_changed_prior_subscription_refuses_the_reactivation(roster_pg: Engine) -> None:
    """The hold's case: feature:vol planned, feature:equity live; both clear to []."""
    _seed_backfill(roster_pg)
    with roster_pg.connect() as conn:
        hand = [m for m in rr.load_models(conn) if m["created_by"] == "human"]
    plans = rr.plan_reactivation(hand, READABLE, {}, clear_sources=True)
    assert [p.action for p in plans] == ["reactivate"]
    with roster_pg.begin() as conn:
        conn.execute(text("UPDATE oracle_models SET signal_sources = '[\"feature:equity\"]'::jsonb"
                          " WHERE name = 'flow_momentum'"))
    before = _snapshot(roster_pg)
    with pytest.raises(rr.PlanDrift, match="flow_momentum"):
        with roster_pg.begin() as conn:
            rr.apply_plans(conn, plans, kind="reactivate", actions={"reactivate"}, caps=CAPS)
    assert _snapshot(roster_pg) == before


def test_no_coverage_never_retires_and_the_writer_refuses_a_retirement_without_basis(roster_pg: Engine) -> None:
    _seed_backfill(roster_pg)
    before = _snapshot(roster_pg)
    blocked = _backfill_plan(roster_pg, FeatureCoverage(reach={}, eligible={}))
    assert {p.action for p in blocked} == {"blocked"}
    with roster_pg.begin() as conn:
        assert rr.apply_plans(conn, blocked, kind="backfill", actions=BOTH, caps=CAPS) == {}
    # A retirement forged from that plan, without a basis or with incomplete coverage.
    hyp_a = next(p for p in blocked if p.name == "hyp_a")
    for extra in ({"basis": "unsupported"}, {"basis": None}):
        forged = rr.ModelPlan(**{**hyp_a.__dict__, "action": "retire", "active_after": False,
                                 "extra": {**hyp_a.extra, **extra}})
        with pytest.raises(rr.PlanRefused, match="hyp_a"):
            with roster_pg.begin() as conn:
                rr.apply_plans(conn, [forged], kind="backfill", actions={"retire"}, caps=CAPS)
    assert _snapshot(roster_pg) == before


def test_the_writer_refuses_a_clone_retirement_on_a_real_transaction(roster_pg: Engine) -> None:
    _seed_backfill(roster_pg)
    plans = _backfill_plan(roster_pg)
    hyp_a2 = next(p for p in plans if p.name == "hyp_a2")
    forged = rr.ModelPlan(**{**hyp_a2.__dict__, "action": "retire", "active_after": False, "families_after": [],
                             "extra": {**hyp_a2.extra, "basis": "clone", "keeper": "hyp_a", "derived": ["equity"]}})
    others = [p for p in plans if p.name != "hyp_a2"]
    before = _snapshot(roster_pg)
    with pytest.raises(rr.PlanRefused, match="hyp_a2"):
        with roster_pg.begin() as conn:
            rr.apply_plans(conn, others + [forged], kind="backfill", actions=BOTH, caps=CAPS)
    assert _snapshot(roster_pg) == before


def _run_script(monkeypatch, capsys, engine: Engine, argv: list[str]) -> tuple[int, str, str]:
    import importlib.util
    import pathlib

    root = pathlib.Path(__file__).resolve().parents[1]
    path = root / "scripts" / "oracle_backfill_model_families.py"
    spec = importlib.util.spec_from_file_location("oracle_backfill_model_families_pg", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "family_coverage", lambda _engine: COVERAGE)
    monkeypatch.setattr(rr, "registry_reach", lambda _conn: {})
    monkeypatch.setattr(rr, "scored_counts", lambda _conn: {"hyp_a": 5})
    fake_db = type(sys)("db")
    fake_db.get_engine = lambda: engine
    monkeypatch.setitem(sys.modules, "db", fake_db)
    code = module.main(argv)
    out = capsys.readouterr()
    return code, out.out, out.err


def test_the_script_dry_run_then_apply_and_refusal_after_drift(roster_pg: Engine, monkeypatch, capsys) -> None:
    _seed_backfill(roster_pg)
    select = ["--families", "--retire", "--max-set-families", "2", "--max-retire", "1"]
    code, out, _ = _run_script(monkeypatch, capsys, roster_pg, select + ["--json"])
    assert code == 0
    planned = json.loads(out)
    assert {p["name"]: p["action"] for p in planned["plan"]} == {
        "hyp_a": "set_families", "hyp_a2": "set_families", "hyp_d": "retire"}
    digest = planned["plan_sha"]
    # Over a cap: the same plan with a smaller cap is refused in the transaction (exit 3), nothing written.
    before = _snapshot(roster_pg)
    small = ["--families", "--retire", "--max-set-families", "1", "--max-retire", "1"]
    code, out, _ = _run_script(monkeypatch, capsys, roster_pg, small + ["--json"])
    small_sha = json.loads(out)["plan_sha"]
    code, _, err = _run_script(monkeypatch, capsys, roster_pg, small + ["--apply", "--plan-sha", small_sha])
    assert code == 3 and "exceed the cap" in err
    assert _snapshot(roster_pg) == before
    # Drift after the dry run: the apply re-plans, the digest no longer matches, nothing is written.
    with roster_pg.begin() as conn:
        conn.execute(text("UPDATE oracle_models SET signal_filters = '{\"min_confidence\": 0.9}'::jsonb"
                          " WHERE name = 'hyp_a2'"))
    before = _snapshot(roster_pg)
    code, _, err = _run_script(monkeypatch, capsys, roster_pg, select + ["--apply", "--plan-sha", digest])
    assert code == 2 and "refused" in err
    assert _snapshot(roster_pg) == before
    # A fresh dry run binds the new before-image; applying it writes it.
    code, out, _ = _run_script(monkeypatch, capsys, roster_pg, select + ["--json"])
    fresh = json.loads(out)
    assert fresh["plan_sha"] != digest
    code, out, _ = _run_script(monkeypatch, capsys, roster_pg, select + ["--apply", "--plan-sha", fresh["plan_sha"]])
    assert code == 0 and "applied" in out
    with roster_pg.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM oracle_iterations")).scalar_one() == 1
