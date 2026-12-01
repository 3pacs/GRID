"""Operator plans for the Oracle roster (oracle/roster_repair.py and its two scripts).

2026-12-01, Anik on the 303 active evolver models without families: "Both:
reactivate + fix". These pin what the dry runs propose and that an apply
writes exactly the reviewed plan or nothing.

Offline: plain dicts, a recording connection, no database.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from oracle import roster_repair as rr
from oracle.model_families import FamilyReach

READABLE = {
    "equity": FamilyReach(40, 30), "vol": FamilyReach(20, 12), "credit": FamilyReach(6, 4),
    "sentiment": FamilyReach(200, 50), "macro": FamilyReach(27, 9), "breadth": FamilyReach(1, 1),
    "rates": FamilyReach(18, 0), "fx": FamilyReach(14, 0), "commodity": FamilyReach(9, 0),
}
REGISTRY = {"trust_scorer": rr.RegistryReach(3060, 0), "flow_thesis": rr.RegistryReach(2, 2)}


def _hand(name: str, families: list[str], sources: list[str] | None = None, active: bool = False) -> dict:
    return {"name": name, "active": active, "created_by": "human",
            "signal_families": json.dumps(families), "signal_sources": json.dumps(sources or [])}


def _evolved(name: str, sources: list[str], families: list[str] | None = None, active: bool = True) -> dict:
    return {"name": name, "active": active, "created_by": "evolver:hypothesis",
            "signal_families": json.dumps(families or []), "signal_sources": json.dumps(sources)}


# ── Reactivation ─────────────────────────────────────────────────────


def test_only_inactive_hand_built_models_that_can_vote_are_reactivated() -> None:
    models = [
        _hand("flow_momentum", ["equity", "flows", "breadth", "vol"], ["feature:equity", "trust_scorer"]),
        _hand("cross_asset", ["rates", "fx", "commodity", "credit", "equity"], ["feature:rates"]),
        _hand("holder_overlap", ["insider", "flows"]),                  # no readable family
        _hand("timeseries_enhanced", ["timeseries_forecast"]),          # TimesFM path, no features
        _hand("fundamental", ["macro", "equity"], active=True),         # already active
        _evolved("hyp_x", ["feature:equity"], active=False),            # not hand-built
    ]
    plans = {p.name: p for p in rr.plan_reactivation(models, READABLE, REGISTRY)}
    assert {n for n, p in plans.items() if p.action == "reactivate"} == {"flow_momentum", "cross_asset"}
    assert plans["holder_overlap"].action == "skip" and "cannot vote" in plans["holder_overlap"].reason
    assert plans["timeseries_enhanced"].action == "skip"
    assert plans["fundamental"].reason == "already active"
    assert plans["hyp_x"].reason == "not hand-built"
    # Its sources reach 3,060 neutral registry rows: the engine would never read its families.
    assert plans["flow_momentum"].families_shadowed_by == rr.RegistryReach(3060, 0)
    assert plans["cross_asset"].families_shadowed_by is None


def test_clear_sources_makes_the_engine_read_the_families() -> None:
    models = [_hand("flow_momentum", ["equity", "vol"], ["feature:equity", "trust_scorer"])]
    plan, = rr.plan_reactivation(models, READABLE, REGISTRY, clear_sources=True)
    assert (plan.action, plan.sources_after, plan.families_shadowed_by) == ("reactivate", [], None)
    assert plan.sources_before == ["feature:equity", "trust_scorer"]


# ── Backfill ─────────────────────────────────────────────────────────


def test_backfill_sets_families_once_per_family_set_and_retires_the_rest() -> None:
    models = [
        _evolved("hyp_a", ["alpha_research:dual_horizon_equity", "trust_scorer"]),
        _evolved("hyp_b", ["alpha_research:vol_regime_equity"]),       # same set as hyp_a
        _evolved("hyp_c", ["sig:breaking_news", "alpha_research:vix_exposure"]),
        _evolved("hyp_d", ["snap:llm_task_offshore_tier1", "sig:darkpool"]),   # nothing readable
        _evolved("hyp_e", ["alpha_research:credit_cycle"]),             # set already taken
        _evolved("hyp_f", ["feature:equity"], families=["equity"]),     # has families: untouched
        _evolved("hyp_g", ["feature:vol"], active=False),               # inactive: untouched
    ]
    plans = {p.name: p for p in rr.plan_backfill(
        models, READABLE, REGISTRY, scored={"hyp_b": 40, "hyp_a": 12},
        taken_signatures=[("credit",)])}
    assert set(plans) == {"hyp_a", "hyp_b", "hyp_c", "hyp_d", "hyp_e"}
    assert (plans["hyp_b"].action, plans["hyp_b"].families_after) == ("set_families", ["equity"])  # more scored
    assert plans["hyp_a"].action == "retire" and "clone of hyp_b" in plans["hyp_a"].reason
    assert (plans["hyp_c"].action, plans["hyp_c"].families_after) == ("set_families", ["sentiment", "vol"])
    assert plans["hyp_d"].action == "retire" and plans["hyp_d"].extra["unmapped_sources"] == [
        "snap:llm_task_offshore_tier1"]
    assert plans["hyp_e"].action == "retire" and "existing model" in plans["hyp_e"].reason
    assert plans["hyp_a"].families_shadowed_by == rr.RegistryReach(3060, 0)
    assert rr.summarize(plans.values()) == {"retire": 3, "set_families": 2}


def test_parse_list_reads_double_encoded_json() -> None:
    assert rr.parse_list('"[\\"a\\", \\"b\\"]"') == ["a", "b"]
    assert rr.parse_list(None) == [] and rr.parse_list("not json") == [] and rr.parse_list(["x"]) == ["x"]


# ── Apply: the reviewed plan or nothing ──────────────────────────────


class _Conn:
    def __init__(self, rowcounts: dict[str, int] | None = None) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.rowcounts = rowcounts or {}

    def execute(self, stmt: Any, params: dict[str, Any] | None = None) -> Any:
        sql = " ".join(str(getattr(stmt, "text", stmt)).split())
        self.calls.append((sql, dict(params or {})))
        count = self.rowcounts.get((params or {}).get("n"), 1)

        class _R:
            rowcount = count

        return _R()


def _backfill_plans() -> list[rr.ModelPlan]:
    models = [_evolved("hyp_a", ["alpha_research:dual_horizon_equity"]),
              _evolved("hyp_d", ["snap:llm_task_offshore_tier1"])]
    return rr.plan_backfill(models, READABLE, {}, {})


def test_apply_writes_only_the_chosen_actions_with_their_preconditions_and_an_audit_row() -> None:
    conn = _Conn()
    done = rr.apply_plans(conn, _backfill_plans(), kind="backfill", actions={"set_families"})
    assert done == {"set_families": 1}
    (sql, params), (audit_sql, audit) = conn.calls
    assert sql.startswith("UPDATE oracle_models SET signal_families = :fam")
    assert "active IS TRUE" in sql and "signal_families IS NULL" in sql
    assert (params["n"], json.loads(params["fam"])) == ("hyp_a", ["equity"])
    assert audit_sql.startswith("INSERT INTO oracle_iterations")
    assert audit["note"] == "operator:roster_repair:backfill:set_families"
    assert json.loads(audit["wc"])["changed"][0]["families_before"] == []


def test_a_row_that_changed_since_the_plan_refuses_the_whole_write() -> None:
    conn = _Conn(rowcounts={"hyp_d": 0})
    with pytest.raises(rr.PlanDrift):
        rr.apply_plans(conn, _backfill_plans(), kind="backfill", actions={"set_families", "retire"})
    assert not any(sql.startswith("INSERT INTO oracle_iterations") for sql, _ in conn.calls)


def test_reactivation_writes_active_and_the_chosen_sources() -> None:
    plans = rr.plan_reactivation([_hand("flow_momentum", ["equity"], ["trust_scorer"])], READABLE, REGISTRY,
                                 clear_sources=True)
    conn = _Conn()
    rr.apply_plans(conn, plans, kind="reactivate", actions={"reactivate"})
    sql, params = conn.calls[0]
    assert "SET active = TRUE, signal_sources = :src" in sql and "created_by = 'human'" in sql
    assert json.loads(params["src"]) == []


def test_the_digest_changes_with_what_would_be_written() -> None:
    plans = _backfill_plans()
    same = rr.plan_digest(_backfill_plans())
    assert rr.plan_digest(plans) == same
    plans[0].families_after = ["vol"]
    assert rr.plan_digest(plans) != same


def test_the_scripts_refuse_an_apply_without_the_reviewed_digest(monkeypatch, capsys) -> None:
    import importlib.util
    import pathlib
    import sys

    root = pathlib.Path(__file__).resolve().parents[1]
    for script, flag in (("oracle_backfill_model_families.py", "--apply-retire"),
                         ("oracle_reactivate_hand_built_models.py", "--apply")):
        spec = importlib.util.spec_from_file_location(script[:-3], root / "scripts" / script)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        monkeypatch.setattr(module, "build_plan", lambda *a, **k: _backfill_plans())
        monkeypatch.setitem(sys.modules, "db", type(sys)("db"))
        engine_calls: list[str] = []
        sys.modules["db"].get_engine = lambda: type("E", (), {"begin": lambda self: engine_calls.append("w")})()
        assert module.main([flag, "--plan-sha", "0" * 64]) == 2
        assert engine_calls == []
        assert "refused" in capsys.readouterr().err
