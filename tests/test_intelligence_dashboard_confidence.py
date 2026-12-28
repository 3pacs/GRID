"""``/intelligence/dashboard`` has no confidence figure when nothing was measured.

``overall_confidence`` used to be the literal 0.5 when no subsystem had
anything to score and when the build failed, and an empty cross-reference
report or an audit that never ran counted as full marks, so an empty database
read "System confidence is HIGH". Now a subsystem contributes only what it
measured, and with no contribution the figure is null and says why.
"""

from __future__ import annotations

import asyncio
import os
import re
import sys
import types

import pytest

os.environ.setdefault("ENVIRONMENT", "development")
os.environ.setdefault("DB_PASSWORD", "testpass")

from api.routers import intelligence_risk as ir  # noqa: E402

NO_AUDIT = {
    "recent_accuracy": [], "recent_discrepancies": [],
    "redundancy_map_size": 3, "single_source_count": 2,
}


def _install(monkeypatch, *, sources=(), convergence=(), events=(), checks=(),
             red_flags=(), audit=None, fail=False):
    """Stand in for every subsystem the builder imports at call time."""
    def boom(*a, **k):
        raise RuntimeError("no database")

    def module(name, **functions):
        if fail:
            functions = dict.fromkeys(functions, boom)
        monkeypatch.setitem(sys.modules, name, types.SimpleNamespace(**functions))

    monkeypatch.setattr(ir, "get_db_engine", lambda: object())
    module(
        "intelligence.trust_scorer",
        load_trust_scores_cached=lambda e: {"sources": list(sources)},
        update_trust_scores=lambda e: {"sources": []},
        detect_convergence=lambda e: list(convergence),
    )
    module(
        "intelligence.lever_pullers",
        identify_lever_pullers=lambda e: [],
        get_active_lever_events=lambda e, days, pullers: list(events),
        find_lever_convergence=lambda e, pullers: [],
    )
    module(
        "intelligence.cross_reference",
        run_all_checks=lambda e, skip_narrative: types.SimpleNamespace(
            checks=list(checks), red_flags=list(red_flags), summary={}),
    )
    module(
        "intelligence.source_audit",
        get_latest_audit_summary=lambda e: {**NO_AUDIT, **(audit or {})},
    )
    module(
        "intelligence.postmortem",
        load_postmortems_top_n=lambda e, n, days: [],
        count_postmortems=lambda e, days: 0,
    )


@pytest.mark.unit
def test_an_empty_database_has_no_confidence_figure(monkeypatch):
    _install(monkeypatch)
    snapshot = ir._build_dashboard_snapshot()

    assert snapshot["errors"] == []
    assert snapshot["overall_confidence"] is None
    assert snapshot["overall_confidence_reason"]
    assert snapshot["narrative"].startswith("System confidence was not measured: ")
    assert not re.search(r"\d+%|HIGH|MODERATE|LOW", snapshot["narrative"])


@pytest.mark.unit
def test_failed_subsystems_are_named_in_the_reason(monkeypatch):
    _install(monkeypatch, fail=True)
    snapshot = ir._build_dashboard_snapshot()

    assert snapshot["overall_confidence"] is None
    assert "failed: trust, levers, cross_ref, source_audit, postmortems" in (
        snapshot["overall_confidence_reason"])


def _measured(score, hits=3, misses=1):
    return {"trust_score": score, "hit_count": hits, "miss_count": misses}


@pytest.mark.unit
@pytest.mark.parametrize("prior", [
    {"source_id": "p", "trust_score": 0.8, "hit_count": 0, "miss_count": 0},
    {"source_id": "p", "trust_score": 0.8},
    {"source_id": "p", "trust_score": 0.8, "hit_count": None, "miss_count": None},
])
def test_a_prior_only_trust_score_is_not_a_measurement(monkeypatch, prior):
    _install(monkeypatch, sources=[prior])
    snapshot = ir._build_dashboard_snapshot()

    assert snapshot["overall_confidence"] is None
    assert "80%" not in snapshot["narrative"]
    assert snapshot["trust"]["top_sources"] == [prior]


@pytest.mark.unit
def test_ranked_priors_do_not_push_out_a_measured_source(monkeypatch):
    priors = [{"source_id": f"p{i}", "trust_score": 0.9, "hit_count": 0, "miss_count": 0}
              for i in range(5)]
    _install(monkeypatch, sources=[*priors, {"source_id": "m", **_measured(0.4)}])

    assert ir._build_dashboard_snapshot()["overall_confidence"] == pytest.approx(0.4)


@pytest.mark.unit
def test_an_unscored_source_adds_no_midpoint(monkeypatch):
    _install(monkeypatch, sources=[{"source_id": "a"}, {"source_id": "b", "trust_score": None}])
    assert ir._build_dashboard_snapshot()["overall_confidence"] is None


@pytest.mark.unit
@pytest.mark.parametrize(("parts", "expected"), [
    ({"sources": [_measured(0.8), _measured(0.6), {"trust_score": None}]}, 0.7),
    ({"checks": [1, 2, 3, 4]}, 1.0),
    ({"audit": {"recent_accuracy": [{"feature_name": "x"}]}}, 0.85),
    ({"audit": {"recent_discrepancies": [{"feature_name": "x"}]}}, 0.7),
    ({"sources": [_measured(0.5)], "checks": [1]}, 0.75),
    ({"sources": [_measured(0.0), _measured(0.6)]}, 0.3),
])
def test_only_measured_subsystems_are_averaged(monkeypatch, parts, expected):
    _install(monkeypatch, **parts)
    snapshot = ir._build_dashboard_snapshot()

    assert snapshot["overall_confidence"] == pytest.approx(expected)
    assert snapshot["overall_confidence_reason"] is None
    assert f"{expected:.0%}" in snapshot["narrative"]


@pytest.mark.unit
def test_a_failed_build_has_no_confidence_figure(monkeypatch):
    def boom():
        raise RuntimeError("no database")

    ir._dashboard_cache.clear()
    monkeypatch.setattr(ir, "_build_dashboard_snapshot", boom)
    payload = asyncio.run(ir.get_intelligence_dashboard(_token="t"))

    assert payload["overall_confidence"] is None
    assert payload["overall_confidence_reason"] == "dashboard build failed"
    assert payload["error"] == "no database"


@pytest.mark.unit
def test_the_warm_loop_logs_not_measured():
    from api.main import _confidence_text as text

    assert text({"overall_confidence": None, "overall_confidence_reason": "nothing to score"}) == (
        "not measured (nothing to score)")
    assert text({"overall_confidence": 0.0}) == "0.0"
