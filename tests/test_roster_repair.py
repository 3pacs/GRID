"""Operator plans for the Oracle roster (oracle/roster_repair.py and its two scripts).

2026-12-01, Anik on the 303 active evolver models without families: "Both:
reactivate + fix". These pin what the dry runs propose and that an apply
writes exactly the reviewed plan or nothing. Codex hold 6138644952 added three
rules, each pinned here:

1. the digest binds every model's before-image, the selection and the caps,
   and the write compares the locked rows with that before-image;
2. missing or partial feature coverage blocks retirement (planner and writer);
3. duplicates are not retired (hold 6166221787): models with the same
   families, sources and filters still differ in confidence (``model.weight``,
   per-model calibration), and selection ranks by confidence. Every model whose
   families can vote gets them; the writer refuses a clone retirement.

Offline: plain dicts and a fake connection holding a small roster. The same
writes against real PostgreSQL are in tests/test_roster_repair_pg.py.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from oracle import roster_repair as rr
from oracle.model_families import FamilyReach, FeatureCoverage

READABLE = {
    "equity": FamilyReach(40, 30), "vol": FamilyReach(20, 12), "credit": FamilyReach(6, 4),
    "sentiment": FamilyReach(200, 50), "macro": FamilyReach(27, 9), "breadth": FamilyReach(1, 1),
    "rates": FamilyReach(18, 0), "fx": FamilyReach(14, 0), "commodity": FamilyReach(9, 0),
}
#: Every eligible feature readable, except where a test says otherwise. flows,
#: insider and crypto have no eligible features at all (unsupported).
ELIGIBLE = {f: r.features for f, r in READABLE.items()}
COVERAGE = FeatureCoverage(reach=READABLE, eligible=ELIGIBLE)
REGISTRY = {"trust_scorer": rr.RegistryReach(3060, 0), "flow_thesis": rr.RegistryReach(2, 2)}
BOTH = {"set_families", "retire"}
CAPS = {"set_families": 50, "retire": 50, "reactivate": 9}


def _hand(name: str, families: list[str], sources: list[str] | None = None, active: bool = False) -> dict:
    return {"name": name, "active": active, "created_by": "human", "signal_filters": None,
            "signal_families": json.dumps(families), "signal_sources": json.dumps(sources or [])}


def _evolved(name: str, sources: list[str], families: list[str] | None = None, active: bool = True,
             filters: dict | None = None) -> dict:
    return {"name": name, "active": active, "created_by": "evolver:hypothesis",
            "signal_filters": json.dumps(filters) if filters is not None else None,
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


def test_backfill_gives_every_model_its_families_and_retires_no_duplicates() -> None:
    models = [
        _evolved("hyp_a", ["alpha_research:dual_horizon_equity"]),
        _evolved("hyp_a2", ["alpha_research:dual_horizon_equity"]),      # same inputs as hyp_a
        # Same family set (equity) as hyp_a but other sources: registry-backed.
        _evolved("hyp_b", ["alpha_research:vol_regime_equity", "trust_scorer"]),
        _evolved("hyp_a_filtered", ["alpha_research:dual_horizon_equity"], filters={"min_confidence": 0.7}),
        _evolved("hyp_c", ["sig:breaking_news", "alpha_research:vix_exposure"]),
        _evolved("hyp_e", ["alpha_research:credit_cycle"]),              # same inputs as hyp_held
        _evolved("hyp_held", ["alpha_research:credit_cycle"], families=["credit"]),   # has families: untouched
        _evolved("hyp_g", ["feature:vol"], active=False),                # inactive: untouched
    ]
    plans = {p.name: p for p in rr.plan_backfill(
        models, COVERAGE, REGISTRY, scored={"hyp_a2": 40, "hyp_a": 12})}
    assert set(plans) == {"hyp_a", "hyp_a2", "hyp_b", "hyp_a_filtered", "hyp_c", "hyp_e"}
    # Identical engine inputs still differ in confidence, so each keeps its own families.
    for name in ("hyp_a", "hyp_a2", "hyp_b", "hyp_a_filtered"):
        assert (plans[name].action, plans[name].families_after) == ("set_families", ["equity"]), name
    assert (plans["hyp_e"].action, plans["hyp_e"].families_after) == ("set_families", ["credit"])
    assert plans["hyp_b"].extra["registry_backed"] is True
    assert plans["hyp_b"].families_shadowed_by == rr.RegistryReach(3060, 0)
    assert (plans["hyp_c"].action, plans["hyp_c"].families_after) == ("set_families", ["sentiment", "vol"])
    assert all("basis" not in p.extra and "keeper" not in p.extra for p in plans.values())
    assert rr.summarize(plans.values()) == {"set_families": 6}


def test_unsupported_sources_retire_but_unknown_availability_is_blocked() -> None:
    models = [
        _evolved("hyp_unmapped", ["snap:llm_task_offshore_tier1", "trust_scorer"]),   # measure nothing
        _evolved("hyp_flows", ["sig:darkpool"]),            # flows: no eligible feature registered
        _evolved("hyp_breadth", ["feature:breadth"]),       # breadth: 1 of 1 readable, < 3 signals
        _evolved("hyp_stale", ["feature:supply"]),          # supply: 12 eligible, 0 readable now
    ]
    coverage = FeatureCoverage(reach=READABLE, eligible={**ELIGIBLE, "supply": 12})
    plans = {p.name: p for p in rr.plan_backfill(models, coverage, REGISTRY, {})}
    assert plans["hyp_unmapped"].action == "retire"
    assert plans["hyp_unmapped"].extra["unmapped_sources"] == ["snap:llm_task_offshore_tier1", "trust_scorer"]
    assert plans["hyp_flows"].action == "retire"
    assert plans["hyp_flows"].extra["mapped_family_status"] == {"flows": "unsupported"}
    assert plans["hyp_breadth"].action == "retire"
    assert plans["hyp_breadth"].extra["mapped_family_status"] == {"breadth": "complete"}
    assert plans["hyp_stale"].action == "blocked" and "supply 0/12" in plans["hyp_stale"].reason


def test_empty_coverage_blocks_every_retirement() -> None:
    """Codex's case: no family reach and an otherwise valid family-less model. Before: retire."""
    models = [_evolved("hyp_valid", ["alpha_research:dual_horizon_equity"]),
              _evolved("hyp_unmapped", ["snap:llm_task_offshore_tier1"])]
    for coverage in (FeatureCoverage(reach={}, eligible={}), FeatureCoverage(reach={}, eligible=ELIGIBLE)):
        plans = rr.plan_backfill(models, coverage, REGISTRY, {})
        assert {p.action for p in plans} == {"blocked"}, coverage
        assert all("coverage unavailable" in p.reason for p in plans)


def test_parse_list_reads_double_encoded_json() -> None:
    assert rr.parse_list('"[\\"a\\", \\"b\\"]"') == ["a", "b"]
    assert rr.parse_list(None) == [] and rr.parse_list("not json") == [] and rr.parse_list(["x"]) == ["x"]


# ── The digest binds the before-image, the selection and the caps ────


def test_two_plans_with_different_prior_subscriptions_have_different_digests() -> None:
    """Codex's case: feature:vol vs feature:equity, both cleared. Before this fix the digests matched."""
    vol = rr.plan_reactivation([_hand("m", ["equity"], ["feature:vol"])], READABLE, {}, clear_sources=True)
    eq = rr.plan_reactivation([_hand("m", ["equity"], ["feature:equity"])], READABLE, {}, clear_sources=True)
    assert vol[0].sources_after == eq[0].sources_after == []
    kw = dict(kind="reactivate", actions={"reactivate"}, caps=CAPS)
    assert rr.plan_digest(vol, **kw) != rr.plan_digest(eq, **kw)


def test_the_digest_changes_with_selection_caps_and_any_value() -> None:
    plans = _backfill_plans()
    base = rr.plan_digest(plans, kind="backfill", actions=BOTH, caps=CAPS)
    assert rr.plan_digest(_backfill_plans(), kind="backfill", actions=BOTH, caps=CAPS) == base
    assert rr.plan_digest(plans, kind="backfill", actions={"set_families"}, caps=CAPS) != base
    assert rr.plan_digest(plans, kind="backfill", actions=BOTH, caps={**CAPS, "retire": 49}) != base
    plans[0].families_after = ["vol"]
    assert rr.plan_digest(plans, kind="backfill", actions=BOTH, caps=CAPS) != base


# ── Apply: the reviewed plan or nothing ──────────────────────────────


class _Conn:
    """A roster in memory: answers the FOR UPDATE read, applies UPDATEs, records everything."""

    def __init__(self, rows: list[dict]) -> None:
        self.rows = {r["name"]: dict(r) for r in rows}
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def execute(self, stmt: Any, params: dict[str, Any] | None = None) -> Any:
        sql = " ".join(str(getattr(stmt, "text", stmt)).split())
        params = dict(params or {})
        self.calls.append((sql, params))
        rows = self.rows

        class _R:
            rowcount = 0

            def mappings(self) -> "_R":
                return self

            def all(self) -> list[dict]:
                return [dict(rows[n]) for n in sorted(params["names"]) if n in rows]

        result = _R()
        if sql.startswith("UPDATE"):
            result.rowcount = 1 if params["n"] in rows else 0
        return result

    @property
    def writes(self) -> list[str]:
        return [sql for sql, _ in self.calls if not sql.startswith("SELECT")]


def _backfill_models() -> list[dict]:
    return [_evolved("hyp_a", ["alpha_research:dual_horizon_equity"]),
            _evolved("hyp_a2", ["alpha_research:dual_horizon_equity"]),
            _evolved("hyp_d", ["snap:llm_task_offshore_tier1"])]


def _backfill_plans(coverage: FeatureCoverage = COVERAGE) -> list[rr.ModelPlan]:
    return rr.plan_backfill(_backfill_models(), coverage, {}, {"hyp_a": 3})


def test_apply_locks_compares_and_writes_only_the_selection_with_an_audit_row() -> None:
    conn = _Conn(_backfill_models())
    done = rr.apply_plans(conn, _backfill_plans(), kind="backfill", actions=BOTH, caps=CAPS, plan_sha="abc")
    assert done == {"retire": 1, "set_families": 2}
    lock_sql, lock = conn.calls[0]
    assert lock_sql.endswith("FOR UPDATE") and lock["names"] == ["hyp_a", "hyp_a2", "hyp_d"]
    fams = [(p["n"], json.loads(p["fam"])) for s, p in conn.calls
            if s.startswith("UPDATE oracle_models SET signal_families")]
    assert fams == [("hyp_a", ["equity"]), ("hyp_a2", ["equity"])]
    audit_sql, audit = conn.calls[-1]
    assert audit_sql.startswith("INSERT INTO oracle_iterations")
    assert audit["note"] == "operator:roster_repair:backfill:retire,set_families"
    record = json.loads(audit["wc"])
    assert record["plan_sha"] == "abc"
    assert {c["name"]: c["basis"] for c in record["changed"]} == {
        "hyp_a": None, "hyp_a2": None, "hyp_d": "unsupported"}


@pytest.mark.parametrize("change", [
    {"signal_families": json.dumps(["equity"])},          # gained families after the plan
    {"signal_sources": json.dumps(["feature:vol"])},     # subscription changed
    {"signal_filters": json.dumps({"min_confidence": 0.9})},
    {"created_by": "human"},
    {"active": False},
])
def test_any_drift_from_the_before_image_refuses_before_any_write(change: dict) -> None:
    rows = _backfill_models()
    rows[2].update(change)                                # hyp_d, planned for retirement
    conn = _Conn(rows)
    with pytest.raises(rr.PlanDrift, match="hyp_d"):
        rr.apply_plans(conn, _backfill_plans(), kind="backfill", actions=BOTH, caps=CAPS)
    assert conn.writes == []


def test_a_missing_or_exceeded_cap_refuses() -> None:
    for caps in ({"set_families": 5}, {**CAPS, "retire": 0}, {**CAPS, "set_families": 1}):
        conn = _Conn(_backfill_models())
        with pytest.raises(rr.PlanRefused):
            rr.apply_plans(conn, _backfill_plans(), kind="backfill", actions=BOTH, caps=caps)
        assert conn.calls == []


def test_the_writer_refuses_a_retirement_without_complete_coverage() -> None:
    """A retire plan built against empty coverage (the hold's case) is refused by the writer itself."""
    plans = _backfill_plans()
    hyp_d = next(p for p in plans if p.name == "hyp_d")
    for extra in ({"coverage_complete": False}, {"mapped_family_status": {"equity": "partial"}}, {"basis": None}):
        forged = rr.ModelPlan(**{**hyp_d.__dict__, "extra": {**hyp_d.extra, **extra}})
        conn = _Conn(_backfill_models())
        with pytest.raises(rr.PlanRefused, match="hyp_d"):
            rr.apply_plans(conn, [forged], kind="backfill", actions={"retire"}, caps=CAPS)
        assert conn.calls == []


def test_the_writer_refuses_a_clone_retirement() -> None:
    """Hold 6166221787: a same-input duplicate is not behaviour-preserving to retire."""
    plans = _backfill_plans()
    hyp_a2 = next(p for p in plans if p.name == "hyp_a2")
    for extra in ({"basis": "clone", "keeper": "hyp_a", "derived": ["equity"]},
                  {"basis": "clone", "keeper": "hyp_a", "keeper_before": {"name": "hyp_a"}}):
        forged = rr.ModelPlan(**{**hyp_a2.__dict__, "action": "retire", "active_after": False,
                                 "families_after": [], "extra": {**hyp_a2.extra, **extra}})
        conn = _Conn(_backfill_models())
        with pytest.raises(rr.PlanRefused, match="hyp_a2"):
            rr.apply_plans(conn, [p for p in plans if p.name == "hyp_a"] + [forged], kind="backfill",
                           actions=BOTH, caps=CAPS)
        assert conn.calls == []


def test_blocked_plans_are_never_written() -> None:
    plans = _backfill_plans(FeatureCoverage(reach={}, eligible={}))
    assert {p.action for p in plans} == {"blocked"}
    conn = _Conn(_backfill_models())
    assert rr.apply_plans(conn, plans, kind="backfill", actions=BOTH, caps=CAPS) == {}
    assert conn.calls == []
    with pytest.raises(rr.PlanRefused):
        rr.apply_plans(conn, plans, kind="backfill", actions={"blocked"}, caps={"blocked": 9})


def test_reactivation_writes_active_and_the_chosen_sources() -> None:
    rows = [_hand("flow_momentum", ["equity"], ["trust_scorer"])]
    plans = rr.plan_reactivation(rows, READABLE, REGISTRY, clear_sources=True)
    conn = _Conn(rows)
    rr.apply_plans(conn, plans, kind="reactivate", actions={"reactivate"}, caps=CAPS)
    sql, params = conn.calls[1]
    assert "SET active = TRUE, signal_sources = CAST(:src AS jsonb)" in sql and "created_by = 'human'" in sql
    assert json.loads(params["src"]) == []


def test_reactivation_refuses_when_the_prior_subscription_changed() -> None:
    plans = rr.plan_reactivation([_hand("m", ["equity"], ["feature:vol"])], READABLE, {}, clear_sources=True)
    conn = _Conn([_hand("m", ["equity"], ["feature:equity"])])
    with pytest.raises(rr.PlanDrift):
        rr.apply_plans(conn, plans, kind="reactivate", actions={"reactivate"}, caps=CAPS)
    assert conn.writes == []


def test_deactivation_is_a_named_rollback_of_hand_built_models_only() -> None:
    rows = [_hand("flow_momentum", ["equity"], active=True), _evolved("hyp_a", ["feature:equity"])]
    plans = {p.name: p for p in rr.plan_deactivation(rows, ["flow_momentum", "hyp_a"])}
    assert plans["flow_momentum"].action == "retire" and plans["hyp_a"].action == "skip"
    conn = _Conn(rows)
    assert rr.apply_plans(conn, plans.values(), kind="deactivate", actions={"retire"},
                          caps={"retire": 1}) == {"retire": 1}
    with pytest.raises(rr.PlanRefused):                   # a backfill retirement is not a rollback
        rr.apply_plans(_Conn(_backfill_models()), _backfill_plans(), kind="deactivate",
                       actions={"retire"}, caps=CAPS)


# ── The scripts ──────────────────────────────────────────────────────


def _load_script(name: str):
    import importlib.util
    import pathlib

    root = pathlib.Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location(name[:-3], root / "scripts" / name)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("script, argv", [
    ("oracle_backfill_model_families.py", ["--retire", "--max-retire", "5", "--apply", "--plan-sha", "0" * 64]),
    ("oracle_backfill_model_families.py", ["--retire", "--apply", "--plan-sha", "0" * 64]),        # no cap
    ("oracle_backfill_model_families.py", ["--apply", "--plan-sha", "0" * 64]),                    # no selection
    ("oracle_reactivate_hand_built_models.py", ["--max-writes", "9", "--apply", "--plan-sha", "0" * 64]),
    ("oracle_reactivate_hand_built_models.py", ["--apply", "--plan-sha", "0" * 64]),               # no cap
])
def test_the_scripts_refuse_an_apply_without_the_reviewed_digest_cap_or_selection(
        monkeypatch, capsys, script: str, argv: list[str]) -> None:
    import sys

    module = _load_script(script)
    monkeypatch.setattr(module, "build_plan", lambda *a, **k: _backfill_plans())
    monkeypatch.setitem(sys.modules, "db", type(sys)("db"))
    engine_calls: list[str] = []
    sys.modules["db"].get_engine = lambda: type("E", (), {"begin": lambda self: engine_calls.append("w")})()
    assert module.main(argv) == 2
    assert engine_calls == []
    assert "refused" in capsys.readouterr().err
