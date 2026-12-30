"""
Tests for the GRID governance registry and promotion gate modules.

Uses mocks and an in-memory registry to avoid real database connections. Tests cover the
ModelRegistry lifecycle state machine and GateChecker promotion requirements.
"""

from __future__ import annotations

from datetime import timedelta
from unittest.mock import MagicMock

import pytest

from governance.hypothesis_labels import LEGACY_CUTOFF
from tests.registry_fake import FakeRegistryDB, StubGates, make_registry

# Hypothesis rows are (state, created_at, label); validated = post-cutoff, unlabelled.
_POST_CUTOFF = LEGACY_CUTOFF + timedelta(days=1)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _mock_engine() -> MagicMock:
    """Return a MagicMock that behaves like a SQLAlchemy Engine.

    Supports both ``engine.connect()`` and ``engine.begin()`` as context
    managers, returning the same mock connection for inspection.
    """
    engine = MagicMock()
    conn = MagicMock()
    engine.connect.return_value.__enter__ = MagicMock(return_value=conn)
    engine.connect.return_value.__exit__ = MagicMock(return_value=False)
    engine.begin.return_value.__enter__ = MagicMock(return_value=conn)
    engine.begin.return_value.__exit__ = MagicMock(return_value=False)
    engine._mock_conn = conn  # stash for test assertions
    return engine


def _row(*values):
    """Create a mock database row that supports integer indexing and _mapping."""
    row = MagicMock()
    row.__getitem__ = lambda self, idx: values[idx]
    row._mapping = {f"col{i}": v for i, v in enumerate(values)}
    return row


# ===========================================================================
# GateChecker tests
# ===========================================================================


class TestGateCheckerCandidateToShadow:
    """Tests for the CANDIDATE -> SHADOW gate check."""

    def test_passes_when_validation_run_and_hypothesis_passed(self):
        """Gate passes when validation_run_id is set and hypothesis is PASSED."""
        engine = _mock_engine()
        conn = engine._mock_conn

        # First query: model row (validation_run_id=42, hypothesis_id=7)
        # Second query: hypothesis row (state='PASSED')
        conn.execute.return_value.fetchone.side_effect = [
            _row(42, 7),
            _row("PASSED", _POST_CUTOFF, None),
        ]

        from validation.gates import GateChecker

        gc = GateChecker(db_engine=engine)
        result = gc.check_candidate_to_shadow(model_id=1)

        assert result["passed"] is True
        assert any("validation_run_id is set" in d for d in result["details"])
        assert any("PASSED" in d for d in result["details"])

    def test_fails_when_validation_run_id_missing(self):
        """Gate fails when validation_run_id is None."""
        engine = _mock_engine()
        conn = engine._mock_conn

        # validation_run_id=None, hypothesis_id=7
        conn.execute.return_value.fetchone.side_effect = [
            _row(None, 7),
            _row("PASSED", _POST_CUTOFF, None),
        ]

        from validation.gates import GateChecker

        gc = GateChecker(db_engine=engine)
        result = gc.check_candidate_to_shadow(model_id=1)

        assert result["passed"] is False
        assert any("validation_run_id is not set" in d for d in result["details"])

    def test_fails_when_hypothesis_not_passed(self):
        """Gate fails when the associated hypothesis is not in PASSED state."""
        engine = _mock_engine()
        conn = engine._mock_conn

        conn.execute.return_value.fetchone.side_effect = [
            _row(42, 7),
            _row("FAILED", _POST_CUTOFF, None),
        ]

        from validation.gates import GateChecker

        gc = GateChecker(db_engine=engine)
        result = gc.check_candidate_to_shadow(model_id=1)

        assert result["passed"] is False
        assert any("FAILED" in d for d in result["details"])

    def test_fails_when_hypothesis_not_found(self):
        """Gate fails when hypothesis_registry row is missing."""
        engine = _mock_engine()
        conn = engine._mock_conn

        conn.execute.return_value.fetchone.side_effect = [
            _row(42, 7),
            None,
        ]

        from validation.gates import GateChecker

        gc = GateChecker(db_engine=engine)
        result = gc.check_candidate_to_shadow(model_id=1)

        assert result["passed"] is False
        assert any("hypothesis not found" in d for d in result["details"])

    def test_fails_when_model_not_found(self):
        """Gate fails when the model itself does not exist."""
        engine = _mock_engine()
        conn = engine._mock_conn

        conn.execute.return_value.fetchone.return_value = None

        from validation.gates import GateChecker

        gc = GateChecker(db_engine=engine)
        result = gc.check_candidate_to_shadow(model_id=999)

        assert result["passed"] is False
        assert any("not found" in d for d in result["details"])


def _ok_drift_checker(_model_id: int) -> dict:
    """Stub drift check returning evaluated non-critical drift."""
    return {
        "overall_drift_score": 0.05,
        "recommended_action": "OK",
        "data_distribution_drift": {"1": {"drifted": False}},
    }


def _passing_oos_row():
    """validation_results row with a typed OOS record; passes only under a registered reader."""
    from validation import gates

    record = {
        "schema": gates.OOS_EVIDENCE_SCHEMA,
        "version": 1,
        "n_scored": 40,
        "hit_rate": 0.75,
    }
    return _row("PASS", {}, {}, {gates.OOS_EVIDENCE_KEY: record})


@pytest.fixture
def stand_in_oos_reader(monkeypatch):
    """Register a stand-in v1 typed OOS reader (none ships; see validation.gates)."""
    from validation import gates

    monkeypatch.setitem(
        gates._OOS_EVIDENCE_READERS, 1, lambda record, _model_id: dict(record)
    )


class TestGateCheckerShadowToStaging:
    """Tests for the SHADOW -> STAGING gate check."""

    def test_rule_based_passes(self):
        """SHADOW -> STAGING passes for rule-based models when drift check is OK."""
        engine = _mock_engine()
        conn = engine._mock_conn

        # model_type query -> rule_based
        # validation query -> None (ok for rule_based)
        # shadow_scores count -> 0 (ok for rule_based)
        conn.execute.return_value.fetchone.side_effect = [
            _row("rule_based"),
            None,
            _row(0),
        ]

        from validation.gates import GateChecker

        gc = GateChecker(db_engine=engine, drift_checker=_ok_drift_checker)
        result = gc.check_shadow_to_staging(model_id=1)

        assert result["passed"] is True
        assert any("Operator approval" in d for d in result["details"])


@pytest.mark.usefixtures("stand_in_oos_reader")
class TestGateCheckerStagingToProduction:
    """Tests for the STAGING -> PRODUCTION gate check."""

    def test_passes_with_sufficient_journal_entries(self):
        """Gate passes when journal has >= 20 entries and passing OOS evidence."""
        engine = _mock_engine()
        conn = engine._mock_conn

        # model lookup -> layer='REGIME'
        # journal count -> 25
        # existing production -> None
        # OOS validation_results -> passing
        conn.execute.return_value.fetchone.side_effect = [
            _row("REGIME"),
            _row(25),
            None,
            _passing_oos_row(),
        ]

        from validation.gates import GateChecker

        gc = GateChecker(db_engine=engine)
        result = gc.check_staging_to_production(model_id=1)

        assert result["passed"] is True
        assert any("25 journal entries" in d for d in result["details"])

    def test_fails_with_insufficient_journal_entries(self):
        """Gate fails when journal has fewer than 20 entries."""
        engine = _mock_engine()
        conn = engine._mock_conn

        conn.execute.return_value.fetchone.side_effect = [
            _row("REGIME"),
            _row(5),
            None,
            _passing_oos_row(),
        ]

        from validation.gates import GateChecker

        gc = GateChecker(db_engine=engine)
        result = gc.check_staging_to_production(model_id=1)

        assert result["passed"] is False
        assert any("5/20" in d for d in result["details"])

    def test_passes_with_exactly_20_journal_entries(self):
        """Gate passes at the boundary of exactly 20 journal entries with passing OOS."""
        engine = _mock_engine()
        conn = engine._mock_conn

        conn.execute.return_value.fetchone.side_effect = [
            _row("TACTICAL"),
            _row(20),
            None,
            _passing_oos_row(),
        ]

        from validation.gates import GateChecker

        gc = GateChecker(db_engine=engine)
        result = gc.check_staging_to_production(model_id=1)

        assert result["passed"] is True

    def test_warns_about_existing_production_model(self):
        """Gate notes the existing PRODUCTION model that will be demoted."""
        engine = _mock_engine()
        conn = engine._mock_conn

        conn.execute.return_value.fetchone.side_effect = [
            _row("REGIME"),
            _row(30),
            _row(99, "old-model-v1"),  # existing production
            _passing_oos_row(),
        ]

        from validation.gates import GateChecker

        gc = GateChecker(db_engine=engine)
        result = gc.check_staging_to_production(model_id=1)

        # Still passes -- the existing model is a warning, not a blocker
        assert result["passed"] is True
        assert any("demoted" in d for d in result["details"])

    def test_fails_when_model_not_found(self):
        """Gate fails when the model does not exist."""
        engine = _mock_engine()
        conn = engine._mock_conn

        conn.execute.return_value.fetchone.return_value = None

        from validation.gates import GateChecker

        gc = GateChecker(db_engine=engine)
        result = gc.check_staging_to_production(model_id=999)

        assert result["passed"] is False
        assert any("not found" in d for d in result["details"])


class TestGateCheckerAllGates:
    """Tests for the check_all_gates dispatcher."""

    def test_dispatches_to_candidate_to_shadow(self):
        """check_all_gates('SHADOW') delegates to check_candidate_to_shadow."""
        engine = _mock_engine()

        from validation.gates import GateChecker

        gc = GateChecker(db_engine=engine)
        gc.check_candidate_to_shadow = MagicMock(
            return_value={"passed": True, "details": ["mock"]}
        )

        result = gc.check_all_gates(model_id=5, target_state="SHADOW")

        gc.check_candidate_to_shadow.assert_called_once_with(5)
        assert result["passed"] is True

    def test_dispatches_to_shadow_to_staging(self):
        """check_all_gates('STAGING') delegates to check_shadow_to_staging."""
        engine = _mock_engine()

        from validation.gates import GateChecker

        gc = GateChecker(db_engine=engine)
        gc.check_shadow_to_staging = MagicMock(
            return_value={"passed": True, "details": ["mock"]}
        )

        result = gc.check_all_gates(model_id=5, target_state="STAGING")

        gc.check_shadow_to_staging.assert_called_once_with(5)
        assert result["passed"] is True

    def test_dispatches_to_staging_to_production(self):
        """check_all_gates('PRODUCTION') delegates to check_staging_to_production."""
        engine = _mock_engine()

        from validation.gates import GateChecker

        gc = GateChecker(db_engine=engine)
        gc.check_staging_to_production = MagicMock(
            return_value={"passed": True, "details": ["mock"]}
        )

        result = gc.check_all_gates(model_id=5, target_state="PRODUCTION")

        gc.check_staging_to_production.assert_called_once_with(5)
        assert result["passed"] is True

    def test_no_gates_for_retired(self):
        """States like RETIRED have no gates and pass automatically."""
        engine = _mock_engine()

        from validation.gates import GateChecker

        gc = GateChecker(db_engine=engine)
        result = gc.check_all_gates(model_id=5, target_state="RETIRED")

        assert result["passed"] is True
        assert any("No gates defined" in d for d in result["details"])

    def test_no_gates_for_flagged(self):
        """FLAGGED state has no promotion gates and passes automatically."""
        engine = _mock_engine()

        from validation.gates import GateChecker

        gc = GateChecker(db_engine=engine)
        result = gc.check_all_gates(model_id=5, target_state="FLAGGED")

        assert result["passed"] is True
        assert any("No gates defined" in d for d in result["details"])


# ===========================================================================
# ModelRegistry tests (the guarded path, #1308; in-memory database in
# tests/registry_fake.py, PostgreSQL proofs in
# tests/test_model_registry_transitions_pg.py)
# ===========================================================================


class TestModelRegistryTransitionValid:
    """Tests for valid state transitions through the ModelRegistry."""

    def test_candidate_to_shadow(self):
        """CANDIDATE -> SHADOW succeeds when gates pass, and is logged."""
        db = FakeRegistryDB([{"id": 1, "state": "CANDIDATE"}])
        gates = StubGates()
        reg = make_registry(db, gates)

        assert reg.transition(model_id=1, new_state="SHADOW", operator_id="ops") is True
        assert gates.calls == [(1, "SHADOW")]
        assert [(e["from_state"], e["to_state"]) for e in db.log] == [("CANDIDATE", "SHADOW")]

    def test_shadow_to_staging(self):
        """SHADOW -> STAGING succeeds when gates pass."""
        db = FakeRegistryDB([{"id": 2, "state": "SHADOW", "layer": "TACTICAL"}])
        reg = make_registry(db)

        assert reg.transition(model_id=2, new_state="STAGING", operator_id="ops") is True
        assert db.state(2) == "STAGING"

    def test_staging_to_production_demotes_existing(self):
        """STAGING -> PRODUCTION demotes the existing PRODUCTION model through the log."""
        db = FakeRegistryDB([{"id": 77, "state": "PRODUCTION"}, {"id": 3, "state": "STAGING"}])
        reg = make_registry(db)

        assert reg.transition(model_id=3, new_state="PRODUCTION", operator_id="admin") is True
        assert db.state(77) == "SHADOW"
        assert db.state(3) == "PRODUCTION"
        assert [(e["model_id"], e["path"]) for e in db.log] == [(77, "demotion"), (3, "transition")]


class TestModelRegistryTransitionInvalid:
    """Tests for invalid state transitions."""

    @pytest.mark.parametrize("start,target", [
        ("CANDIDATE", "PRODUCTION"),
        ("CANDIDATE", "STAGING"),
        ("SHADOW", "PRODUCTION"),
        ("RETIRED", "CANDIDATE"),
        ("RETIRED", "PRODUCTION"),
        ("STAGING", "FLAGGED"),
    ])
    def test_invalid_edge_raises_and_writes_nothing(self, start, target):
        db = FakeRegistryDB([{"id": 1, "state": start}])
        with pytest.raises(ValueError, match="Invalid transition"):
            make_registry(db).transition(model_id=1, new_state=target, operator_id="ops")
        assert db.state(1) == start
        assert db.log == []

    def test_model_not_found_raises(self):
        """Transition on a nonexistent model raises ValueError."""
        with pytest.raises(ValueError, match="not found"):
            make_registry(FakeRegistryDB()).transition(model_id=999, new_state="SHADOW", operator_id="ops")

    def test_gate_failure_raises(self):
        """Transition raises ValueError when gate check fails."""
        db = FakeRegistryDB([{"id": 1, "state": "CANDIDATE"}])
        with pytest.raises(ValueError, match="Gate check failed"):
            make_registry(db, StubGates(passed=False)).transition(model_id=1, new_state="SHADOW", operator_id="ops")
        assert db.log == []


class TestModelRegistryGetProductionModel:
    """Tests for the get_production_model method."""

    def test_returns_none_when_no_production_model(self):
        assert make_registry(FakeRegistryDB()).get_production_model("REGIME") is None

    def test_returns_model_dict_when_found(self):
        db = FakeRegistryDB([{"id": 1, "state": "PRODUCTION", "name": "regime-v3"}])
        result = make_registry(db).get_production_model("REGIME")
        assert result is not None
        assert result["name"] == "regime-v3"
        assert result["state"] == "PRODUCTION"
        assert result["layer"] == "REGIME"

    def test_returns_none_while_the_layer_model_is_flagged(self):
        """FLAGGED serves nothing, and the predecessor is not served in its place."""
        db = FakeRegistryDB([{"id": 1, "state": "SHADOW"},
                             {"id": 2, "state": "FLAGGED", "predecessor_id": 1}])
        assert make_registry(db).get_production_model("REGIME") is None


class TestModelRegistryFlagModel:
    """Tests for the flag_model method."""

    def test_flag_production_model_succeeds(self):
        db = FakeRegistryDB([{"id": 1, "state": "PRODUCTION"}])
        assert make_registry(db).flag_model(model_id=1, reason="Performance degradation") is True
        assert db.state(1) == "FLAGGED"
        assert db.log[0]["path"] == "flag"

    @pytest.mark.parametrize("state", ["SHADOW", "CANDIDATE", "FLAGGED", "RETIRED"])
    def test_flag_non_production_model_raises(self, state):
        db = FakeRegistryDB([{"id": 1, "state": state}])
        with pytest.raises(ValueError, match="Can only flag PRODUCTION"):
            make_registry(db).flag_model(model_id=1, reason="Bad performance")
        assert db.log == []

    def test_flag_nonexistent_model_raises(self):
        with pytest.raises(ValueError, match="not found"):
            make_registry(FakeRegistryDB()).flag_model(model_id=999, reason="Gone")


class TestModelRegistryRollback:
    """Tests for the rollback method."""

    def test_rollback_retires_current_and_promotes_predecessor(self):
        """Rollback retires the current model and restores its predecessor, all logged."""
        db = FakeRegistryDB([{"id": 10, "state": "SHADOW"},
                             {"id": 5, "state": "FLAGGED", "predecessor_id": 10}])
        reg = make_registry(db)

        assert reg.rollback(model_id=5, operator_id="admin") is True
        assert db.state(5) == "RETIRED"
        assert db.state(10) == "PRODUCTION"
        assert [(e["model_id"], e["from_state"], e["to_state"]) for e in db.log] == [
            (5, "FLAGGED", "RETIRED"),
            (10, "SHADOW", "STAGING"),
            (10, "STAGING", "PRODUCTION"),
        ]
        assert {e["path"] for e in db.log} == {"rollback"}
        assert {e["operator"] for e in db.log} == {"admin"}

    def test_rollback_no_predecessor_raises(self):
        db = FakeRegistryDB([{"id": 5, "state": "FLAGGED"}])
        with pytest.raises(ValueError, match="no predecessor"):
            make_registry(db).rollback(model_id=5, operator_id="admin")

    def test_rollback_model_not_found_raises(self):
        with pytest.raises(ValueError, match="not found"):
            make_registry(FakeRegistryDB()).rollback(model_id=999, operator_id="admin")

# ===========================================================================
# Valid transition map coverage
# ===========================================================================


class TestValidTransitionMap:
    """Tests verifying the _VALID_TRANSITIONS map is correct."""

    def test_candidate_can_go_to_shadow_or_retired(self):
        """CANDIDATE can transition to SHADOW or RETIRED."""
        from governance.registry import _VALID_TRANSITIONS

        assert _VALID_TRANSITIONS["CANDIDATE"] == {"SHADOW", "RETIRED"}

    def test_shadow_can_go_to_staging_or_retired(self):
        """SHADOW can transition to STAGING or RETIRED."""
        from governance.registry import _VALID_TRANSITIONS

        assert _VALID_TRANSITIONS["SHADOW"] == {"STAGING", "RETIRED"}

    def test_staging_can_go_to_production_or_retired(self):
        """STAGING can transition to PRODUCTION or RETIRED."""
        from governance.registry import _VALID_TRANSITIONS

        assert _VALID_TRANSITIONS["STAGING"] == {"PRODUCTION", "RETIRED"}

    def test_production_can_go_to_flagged_retired_or_demoted(self):
        """PRODUCTION can transition to FLAGGED or RETIRED, or be demoted to SHADOW."""
        from governance.registry import _RESTRICTED_EDGES, _VALID_TRANSITIONS

        assert _VALID_TRANSITIONS["PRODUCTION"] == {"FLAGGED", "RETIRED", "SHADOW"}
        assert _RESTRICTED_EDGES[("PRODUCTION", "SHADOW")] == "demotion"

    def test_flagged_can_go_to_retired_or_production(self):
        """FLAGGED can transition to RETIRED or back to PRODUCTION."""
        from governance.registry import _VALID_TRANSITIONS

        assert _VALID_TRANSITIONS["FLAGGED"] == {"RETIRED", "PRODUCTION"}

    def test_retired_is_terminal(self):
        """RETIRED has no outgoing edges."""
        from governance.registry import _VALID_TRANSITIONS

        assert _VALID_TRANSITIONS["RETIRED"] == set()
