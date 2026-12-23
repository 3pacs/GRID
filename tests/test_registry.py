"""
Tests for governance/registry.py ModelRegistry.

Verifies the guarded transition path (#1308) without a live database: edge
validation on the locked state, gates, demotion and rollback as logged edges,
the FLAGGED serving rule, and that a refused step changes nothing. The
in-memory database is ``tests/registry_fake.py``; the PostgreSQL proofs
(concurrency, triggers, backfill) are in ``tests/test_model_registry_transitions_pg.py``.
"""

from __future__ import annotations

import importlib
import json
import re

import pytest

from governance.registry import (
    _GATED_EDGES,
    _VALID_TRANSITIONS,
    FLAGGED_SERVES,
    STATES,
    TransitionConflict,
    layer_lock_key,
)
from tests.registry_fake import FakeRegistryDB, StubGates, make_registry


def _edges(entries):
    return [(e["model_id"], e["from_state"], e["to_state"], e["path"]) for e in entries]


# ---------------------------------------------------------------------------
# transition()
# ---------------------------------------------------------------------------


class TestTransition:

    def test_candidate_to_shadow_logs_one_row_with_the_gate_result(self):
        db = FakeRegistryDB([{"id": 1, "state": "CANDIDATE"}])
        gates = StubGates()
        registry = make_registry(db, gates)

        assert registry.transition(1, "SHADOW", "op-1", reason="validated") is True

        assert db.state(1) == "SHADOW"
        assert gates.calls == [(1, "SHADOW")]
        assert db.locks == [layer_lock_key("REGIME")]
        [entry] = db.log
        assert (entry["from_state"], entry["to_state"], entry["path"]) == ("CANDIDATE", "SHADOW", "transition")
        assert entry["operator"] == "op-1"
        assert entry["reason"] == "validated"
        gate = json.loads(entry["gate_result"])
        assert gate["passed"] is True and gate["gated"] is True

    def test_invalid_edge_is_refused_and_nothing_is_written(self):
        db = FakeRegistryDB([{"id": 1, "state": "CANDIDATE"}])
        registry = make_registry(db)

        with pytest.raises(ValueError, match="Invalid transition"):
            registry.transition(1, "PRODUCTION", "op-1")
        assert db.state(1) == "CANDIDATE"
        assert db.log == []

    def test_model_not_found(self):
        registry = make_registry(FakeRegistryDB())
        with pytest.raises(ValueError, match="not found"):
            registry.transition(99, "SHADOW", "op-1")

    def test_gate_failure_writes_nothing(self):
        db = FakeRegistryDB([{"id": 1, "state": "CANDIDATE"}])
        registry = make_registry(db, StubGates(passed=False))

        with pytest.raises(ValueError, match="Gate check failed"):
            registry.transition(1, "SHADOW", "op-1")
        assert db.state(1) == "CANDIDATE"
        assert db.log == []

    def test_ungated_edges_do_not_call_the_gate_checker(self):
        db = FakeRegistryDB([{"id": 1, "state": "SHADOW"}])
        gates = StubGates()
        registry = make_registry(db, gates)

        registry.transition(1, "RETIRED", "op-1", reason="Outdated")

        assert gates.calls == []
        assert db.models[1]["retire_reason"] == "Outdated"
        gate = json.loads(db.log[0]["gate_result"])
        assert gate == {"details": ["No gate on SHADOW -> RETIRED"], "gated": False, "passed": True}

    def test_retire_without_reason_records_the_default(self):
        db = FakeRegistryDB([{"id": 1, "state": "CANDIDATE"}])
        make_registry(db).transition(1, "RETIRED", "op-1")
        assert db.log[0]["reason"] == "Operator decision"
        assert db.models[1]["retire_reason"] == "Operator decision"

    def test_promotion_demotes_the_existing_production_model_as_a_logged_edge(self):
        db = FakeRegistryDB([{"id": 50, "state": "PRODUCTION"}, {"id": 10, "state": "STAGING"}])
        registry = make_registry(db)

        registry.transition(10, "PRODUCTION", "op-1")

        assert db.state(50) == "SHADOW"
        assert db.state(10) == "PRODUCTION"
        assert db.models[10]["promoted_by"] == "op-1"
        assert _edges(db.log) == [
            (50, "PRODUCTION", "SHADOW", "demotion"),
            (10, "STAGING", "PRODUCTION", "transition"),
        ]
        assert db.log[0]["related_model_id"] == 10
        assert "promoted to PRODUCTION" in db.log[0]["reason"]

    def test_promotion_in_another_layer_demotes_nothing(self):
        db = FakeRegistryDB([{"id": 50, "state": "PRODUCTION", "layer": "TACTICAL"},
                             {"id": 10, "state": "STAGING"}])
        make_registry(db).transition(10, "PRODUCTION", "op-1")
        assert db.state(50) == "PRODUCTION"
        assert _edges(db.log) == [(10, "STAGING", "PRODUCTION", "transition")]

    def test_demotion_edge_cannot_be_requested_directly(self):
        db = FakeRegistryDB([{"id": 1, "state": "PRODUCTION"}])
        with pytest.raises(ValueError, match="only as a demotion"):
            make_registry(db).transition(1, "SHADOW", "op-1")
        assert db.state(1) == "PRODUCTION"
        assert db.log == []

    def test_retired_is_terminal(self):
        db = FakeRegistryDB([{"id": 1, "state": "RETIRED"}])
        for target in STATES:
            with pytest.raises(ValueError, match="Invalid transition"):
                make_registry(db).transition(1, target, "op-1")
        assert db.log == []

    def test_a_state_change_between_lock_and_write_is_a_conflict(self):
        db = FakeRegistryDB([{"id": 1, "state": "CANDIDATE"}])

        def concurrent_writer(model_id: int) -> None:
            db.models[model_id]["state"] = "RETIRED"

        db.after_lock_hook = concurrent_writer
        with pytest.raises(TransitionConflict):
            make_registry(db).transition(1, "SHADOW", "op-1")
        assert db.log == []


# ---------------------------------------------------------------------------
# flag_model() and the FLAGGED serving rule
# ---------------------------------------------------------------------------


class TestFlagModel:

    def test_flag_production_model_goes_through_the_guarded_path(self):
        db = FakeRegistryDB([{"id": 1, "state": "PRODUCTION"}])
        gates = StubGates()
        registry = make_registry(db, gates)

        assert registry.flag_model(1, "Drift detected") is True

        assert db.state(1) == "FLAGGED"
        assert gates.calls == []
        [entry] = db.log
        assert (entry["from_state"], entry["to_state"], entry["path"]) == ("PRODUCTION", "FLAGGED", "flag")
        assert entry["operator"] == "monitoring"
        assert entry["reason"] == "Drift detected"

    def test_flag_non_production_raises(self):
        db = FakeRegistryDB([{"id": 1, "state": "SHADOW"}])
        with pytest.raises(ValueError, match="Can only flag PRODUCTION"):
            make_registry(db).flag_model(1, "Drift detected")
        assert db.log == []

    def test_flag_not_found_raises(self):
        with pytest.raises(ValueError, match="not found"):
            make_registry(FakeRegistryDB()).flag_model(99, "Drift detected")

    def test_nothing_serves_while_the_layer_model_is_flagged(self):
        db = FakeRegistryDB([{"id": 1, "state": "SHADOW"},
                             {"id": 2, "state": "PRODUCTION", "predecessor_id": 1}])
        registry = make_registry(db)
        assert registry.get_production_model("REGIME")["id"] == 2

        registry.flag_model(2, "Drift detected")

        assert FLAGGED_SERVES is None
        assert registry.get_production_model("REGIME") is None
        assert db.state(1) == "SHADOW"  # the predecessor is not promoted in its place

    def test_reinstating_a_flagged_model_takes_the_production_gate(self):
        db = FakeRegistryDB([{"id": 2, "state": "FLAGGED"}])
        gates = StubGates(passed={"PRODUCTION": False})
        registry = make_registry(db, gates)

        with pytest.raises(ValueError, match="Gate check failed"):
            registry.transition(2, "PRODUCTION", "op-1")
        assert gates.calls == [(2, "PRODUCTION")]
        assert registry.get_production_model("REGIME") is None


# ---------------------------------------------------------------------------
# get_production_model()
# ---------------------------------------------------------------------------


class TestGetProductionModel:

    def test_found(self):
        db = FakeRegistryDB([{"id": 1, "state": "PRODUCTION", "name": "regime-v3"}])
        model = make_registry(db).get_production_model("REGIME")
        assert model is not None and model["name"] == "regime-v3"

    def test_none(self):
        assert make_registry(FakeRegistryDB()).get_production_model("TACTICAL") is None


# ---------------------------------------------------------------------------
# rollback()
# ---------------------------------------------------------------------------


class TestRollback:

    def test_rollback_goes_through_the_guarded_path(self):
        db = FakeRegistryDB([{"id": 10, "state": "SHADOW"},
                             {"id": 5, "state": "PRODUCTION", "predecessor_id": 10}])
        gates = StubGates()
        registry = make_registry(db, gates)

        assert registry.rollback(5, "admin") is True

        assert db.state(5) == "RETIRED"
        assert db.state(10) == "PRODUCTION"
        assert _edges(db.log) == [
            (5, "PRODUCTION", "RETIRED", "rollback"),
            (10, "SHADOW", "STAGING", "rollback"),
            (10, "STAGING", "PRODUCTION", "rollback"),
        ]
        assert [e["related_model_id"] for e in db.log] == [10, 5, 5]
        assert gates.calls == [(10, "STAGING"), (10, "PRODUCTION")]
        assert len({e["txn"] for e in db.log}) == 1  # one transaction

    def test_rollback_of_a_flagged_model_from_a_staging_predecessor(self):
        db = FakeRegistryDB([{"id": 10, "state": "STAGING"},
                             {"id": 5, "state": "FLAGGED", "predecessor_id": 10}])
        make_registry(db).rollback(5, "admin")
        assert _edges(db.log) == [
            (5, "FLAGGED", "RETIRED", "rollback"),
            (10, "STAGING", "PRODUCTION", "rollback"),
        ]

    def test_a_refused_gate_leaves_the_rollback_undone(self):
        db = FakeRegistryDB([{"id": 10, "state": "SHADOW"},
                             {"id": 5, "state": "PRODUCTION", "predecessor_id": 10}])
        registry = make_registry(db, StubGates(passed={"PRODUCTION": False}))

        with pytest.raises(ValueError, match="Gate check failed"):
            registry.rollback(5, "admin")
        assert db.state(5) == "PRODUCTION"
        assert db.state(10) == "SHADOW"
        assert db.log == []

    def test_a_retired_predecessor_cannot_be_restored(self):
        db = FakeRegistryDB([{"id": 10, "state": "RETIRED"},
                             {"id": 5, "state": "PRODUCTION", "predecessor_id": 10}])
        with pytest.raises(ValueError, match="restores only a SHADOW or STAGING predecessor"):
            make_registry(db).rollback(5, "admin")
        assert db.log == []

    def test_only_a_serving_or_flagged_model_can_be_rolled_back(self):
        db = FakeRegistryDB([{"id": 10, "state": "SHADOW"},
                             {"id": 5, "state": "STAGING", "predecessor_id": 10}])
        with pytest.raises(ValueError, match="PRODUCTION or FLAGGED"):
            make_registry(db).rollback(5, "admin")

    def test_predecessor_in_another_layer_is_refused(self):
        db = FakeRegistryDB([{"id": 10, "state": "SHADOW", "layer": "TACTICAL"},
                             {"id": 5, "state": "PRODUCTION", "predecessor_id": 10}])
        with pytest.raises(ValueError, match="layer"):
            make_registry(db).rollback(5, "admin")
        assert db.log == []

    def test_no_predecessor(self):
        db = FakeRegistryDB([{"id": 5, "state": "FLAGGED"}])
        with pytest.raises(ValueError, match="no predecessor"):
            make_registry(db).rollback(5, "admin")

    def test_not_found(self):
        with pytest.raises(ValueError, match="not found"):
            make_registry(FakeRegistryDB()).rollback(999, "admin")


# ---------------------------------------------------------------------------
# The Python transition table and the database CHECK hold the same edges
# ---------------------------------------------------------------------------


def test_migration_check_holds_exactly_the_python_edges():
    m = importlib.import_module("migrations.versions.model_reg_transitions_20261222")
    check = m.TRANSITIONS_TABLE.split("model_registry_transitions_edge", 1)[1]
    check = check.split("model_registry_transitions_demotion", 1)[0]
    sql_edges = set(re.findall(r"\('([A-Z]+)', '([A-Z]+)'\)", check))
    py_edges = {(src, dst) for src, dsts in _VALID_TRANSITIONS.items() for dst in dsts}
    assert sql_edges == py_edges


def test_every_state_has_an_entry_and_gated_edges_are_valid():
    assert set(_VALID_TRANSITIONS) == set(STATES)
    for src, dst in _GATED_EDGES:
        assert dst in _VALID_TRANSITIONS[src]
