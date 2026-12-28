"""auto_regime's own bindings and confirmed label (#1307).

Two halves, matching ``REGIME_HYSTERESIS_RULE = "auto-regime-own-bindings-hysteresis-v1"``:

* **Own bindings.** The regime index binds the features ``REGIME_FEATURE_SOURCES`` declares, without reading
  ``feature_registry.model_eligible``. That flag is a global switch for the Oracle, inference and discovery;
  flipping it must not move the label that gates trial-signal BUYs. ``scripts/apply_eligibility_change.py``
  refuses ``--apply`` until every deployed tree carries the rule literal.
* **Confirmed label.** Exit bands wider than the entry thresholds, defensive moves at once, relaxing moves after
  ``RELAX_CONFIRM_SESSIONS`` consecutive sessions. regime_history stores the confirmed label; trial_signal reads
  regime_history, so it gates on the confirmed one.
"""

from __future__ import annotations

from datetime import date
from itertools import pairwise
from unittest.mock import patch

import numpy as np
import pytest

from scripts import apply_eligibility_change as eligibility
from scripts.auto_regime import (
    _REGIME_CANDIDATE_SQL,
    CRISIS_EXIT_S,
    DERIVATIVE_WINDOW,
    FRAGILE_EXIT_S,
    GROWTH_EXIT_S,
    HELD_CONFIDENCE,
    REGIME_FEATURE_SOURCES,
    REGIME_HYSTERESIS_RULE,
    RELAX_CONFIRM_SESSIONS,
    _classify_regime,
    _confirmed_reading,
    _regime_label_path,
    _resolve_regime_bindings,
    backfill_regime_history,
    compute_regime_at,
    main,
    replay_regime_labels,
)
from store.pit import PITStore
from tests.test_regime_history_writer import AS_OF, _engine_with_features, _pit_frame

# ── own bindings ───────────────────────────────────────────────────────────────────────────────────────────────


class TestOwnBindings:
    def test_the_rule_literal_is_the_one_the_eligibility_gate_requires(self) -> None:
        required = {(p.path, p.constant): p.expected for p in eligibility.PREREQUISITES}
        assert required[("scripts/auto_regime.py", "REGIME_HYSTERESIS_RULE")] == REGIME_HYSTERESIS_RULE

    def test_the_eligibility_gate_reads_the_literal_from_this_file(self) -> None:
        from pathlib import Path

        path = Path(__file__).resolve().parents[1] / "scripts" / "auto_regime.py"
        assert eligibility.read_string_constant(path, "REGIME_HYSTERESIS_RULE") == (REGIME_HYSTERESIS_RULE, None)

    def test_binding_never_reads_the_global_model_eligible_switch(self) -> None:
        sql = str(_REGIME_CANDIDATE_SQL)
        assert "model_eligible" not in sql
        assert "deprecated_at IS NULL" in sql

    @pytest.mark.parametrize(("concept", "feature"), [
        ("vix", "vix_spot"), ("yield_curve_10y2y", "yld_curve_2s10s"), ("dollar_index", "dxy_index"),
    ])
    def test_the_three_owner_approved_features_back_their_concepts_first(self, concept: str, feature: str) -> None:
        """Vault D-0260 (2026-12-22): restore VIX, the curve and the real dollar index to the regime."""
        assert REGIME_FEATURE_SOURCES[concept][0] == feature

    @pytest.mark.parametrize("frozen", ["hy_spread", "sp500", "gold", "dollar_index", "breakeven_10y"])
    def test_no_frozen_same_name_row_is_declared(self, frozen: str) -> None:
        """These rows stopped in March 2026. Only model_eligible = FALSE kept them out; that check is gone."""
        declared = {name for names in REGIME_FEATURE_SOURCES.values() for name in names}
        assert frozen not in declared

    def test_an_ineligible_but_fed_feature_binds(self) -> None:
        """The candidate query no longer filters on the flag, so what it returns binds (vix_spot was ineligible)."""
        engine, _ = _engine_with_features(((11, "vix_spot", 900, date(2026, 12, 22)),))
        bindings = _resolve_regime_bindings(engine, {"vix": 0.2})
        assert bindings["vix"]["feature"] == "vix_spot"


# ── the confirmation rule ──────────────────────────────────────────────────────────────────────────────────────


def _flat(value: float, n: int) -> list[float]:
    return [value] * n


def _switches(labels: tuple[str, ...]) -> int:
    return sum(1 for a, b in pairwise(labels) if a != b)


class TestConfirmationRule:
    def test_the_raw_path_is_the_fixed_threshold_read(self) -> None:
        stress = _flat(0.0, 10) + [0.7, 0.55, 0.7, 0.2]
        path = _regime_label_path(stress)
        for i, s in enumerate(stress):
            assert path.raw[i] == _classify_regime(s, path.stress_derivative[i])[0]

    def test_the_derivative_matches_the_daily_run(self) -> None:
        stress = list(np.linspace(0.0, 1.0, 12))
        path = _regime_label_path(stress)
        expected = (stress[-1] - stress[-1 - DERIVATIVE_WINDOW]) / DERIVATIVE_WINDOW
        assert path.stress_derivative[-1] == pytest.approx(expected)
        assert path.stress_derivative[:DERIVATIVE_WINDOW] == (0.0,) * DERIVATIVE_WINDOW

    def test_a_whipsaw_around_the_fragile_line_is_one_switch_not_five(self) -> None:
        """The 2026-11-12/13/17 shape: FRAGILE, a one-day dip, FRAGILE again."""
        stress = _flat(0.0, 10) + [0.7, 0.55, 0.7, 0.55, 0.7, 0.58]
        path = _regime_label_path(stress)
        assert path.raw[10:] == ("FRAGILE", "NEUTRAL", "FRAGILE", "NEUTRAL", "FRAGILE", "NEUTRAL")
        assert path.confirmed[10:] == ("FRAGILE",) * 6
        assert _switches(path.raw) == 6
        assert _switches(path.confirmed) == 1

    def test_a_defensive_move_takes_effect_the_session_it_is_read(self) -> None:
        path = _regime_label_path(_flat(0.0, 10) + [0.7])
        assert path.confirmed[-1] == "FRAGILE"

    def test_a_genuine_relax_needs_the_confirmation_sessions(self) -> None:
        stress = _flat(0.0, 10) + _flat(0.7, 6) + _flat(0.2, RELAX_CONFIRM_SESSIONS + 1)
        path = _regime_label_path(stress)
        relax = path.confirmed[16:]
        assert relax[:RELAX_CONFIRM_SESSIONS - 1] == ("FRAGILE",) * (RELAX_CONFIRM_SESSIONS - 1)
        assert relax[RELAX_CONFIRM_SESSIONS - 1:] == ("NEUTRAL", "NEUTRAL")
        assert _switches(path.confirmed) == 2

    def test_a_mixed_relax_goes_only_as_far_as_its_most_defensive_reading(self) -> None:
        """Codex's case on #1839: CRISIS, then FRAGILE, FRAGILE, NEUTRAL. Three relaxing reads, but only one
        favourable: the label relaxes to FRAGILE and the BUY gate stays shut."""
        stress = _flat(0.0, 10) + _flat(2.0, 6) + [0.8, 0.8, 0.0]
        path = _regime_label_path(stress)
        assert path.raw[-4:] == ("CRISIS", "FRAGILE", "FRAGILE", "NEUTRAL")
        assert path.confirmed[-4:] == ("CRISIS", "CRISIS", "CRISIS", "FRAGILE")
        assert path.relax_pending == 0

    def test_after_a_mixed_relax_three_favourable_reads_open_the_gate(self) -> None:
        stress = _flat(0.0, 10) + _flat(2.0, 6) + [0.8, 0.8, 0.0] + _flat(0.0, RELAX_CONFIRM_SESSIONS)
        path = _regime_label_path(stress)
        assert path.confirmed[-RELAX_CONFIRM_SESSIONS:] == ("FRAGILE",) * (RELAX_CONFIRM_SESSIONS - 1) + ("NEUTRAL",)

    def test_a_plain_fragile_to_neutral_relax_still_opens_on_the_third_read(self) -> None:
        stress = _flat(0.0, 10) + _flat(0.7, 6) + _flat(0.2, RELAX_CONFIRM_SESSIONS)
        path = _regime_label_path(stress)
        assert path.confirmed[-RELAX_CONFIRM_SESSIONS:] == ("FRAGILE",) * (RELAX_CONFIRM_SESSIONS - 1) + ("NEUTRAL",)

    def test_a_session_back_inside_the_band_restarts_the_count(self) -> None:
        stress = _flat(0.0, 10) + _flat(0.7, 6) + [0.2, 0.2, 0.7, 0.2, 0.2]
        path = _regime_label_path(stress)
        assert path.confirmed[-1] == "FRAGILE"
        assert path.relax_pending == 2

    def test_fragile_is_kept_inside_its_band_below_the_entry_line(self) -> None:
        stress = _flat(0.0, 10) + _flat(0.7, 6) + _flat(FRAGILE_EXIT_S + 0.04, 8)
        path = _regime_label_path(stress)
        assert path.raw[-1] == "NEUTRAL"
        assert path.confirmed[-1] == "FRAGILE"

    def test_growth_is_kept_inside_its_band_and_left_at_once_above_it(self) -> None:
        held = _flat(-0.5, 12) + _flat(GROWTH_EXIT_S - 0.03, 6)
        path = _regime_label_path(held)
        assert path.raw[-1] == "NEUTRAL"
        assert path.confirmed[-1] == "GROWTH"
        left = _regime_label_path(held + [GROWTH_EXIT_S + 0.05])
        assert left.confirmed[-1] == "NEUTRAL"

    def test_entering_crisis_wins_over_the_fragile_band(self) -> None:
        path = _regime_label_path(_flat(0.0, 10) + _flat(0.7, 6) + [1.0, 1.6])
        assert path.confirmed[-1] == "CRISIS"

    def test_crisis_is_kept_inside_its_band(self) -> None:
        stress = _flat(0.0, 10) + [0.5, 1.0, 1.4, 1.6, 1.7] + _flat(CRISIS_EXIT_S + 0.1, 4)
        path = _regime_label_path(stress)
        assert path.raw[-1] == "FRAGILE"
        assert path.confirmed[-1] == "CRISIS"

    def test_an_empty_series_reads_neutral(self) -> None:
        assert _confirmed_reading([])["regime"] == "NEUTRAL"

    def test_the_reading_carries_both_labels_and_the_rule(self) -> None:
        reading = _confirmed_reading(_flat(0.0, 10) + [0.7, 0.55])
        assert (reading["regime"], reading["raw_regime"]) == ("FRAGILE", "NEUTRAL")
        assert reading["confidence"] == HELD_CONFIDENCE
        assert reading["regime_rule"] == REGIME_HYSTERESIS_RULE

    def test_an_agreeing_reading_keeps_the_raw_confidence(self) -> None:
        stress = _flat(0.0, 10) + [0.7]
        reading = _confirmed_reading(stress)
        assert reading["regime"] == reading["raw_regime"] == "FRAGILE"
        assert reading["confidence"] == reading["raw_confidence"]


# ── what is stored and read ────────────────────────────────────────────────────────────────────────────────────

def _stress_ending_in_whipsaw(matrix, names, weights):
    n = len(matrix)
    series = np.zeros(n)
    series[-2:] = [0.7, 0.55]
    return series, {}


class TestStoredLabelIsConfirmed:
    def test_compute_regime_at_returns_the_confirmed_label_as_regime(self) -> None:
        engine, _ = _engine_with_features()
        with patch.object(PITStore, "get_pit", side_effect=lambda f, a, vintage_policy=None: _pit_frame(a)), \
             patch("scripts.auto_regime._compute_stress_index", side_effect=_stress_ending_in_whipsaw):
            result = compute_regime_at(engine, AS_OF)
        assert result["regime"] == "FRAGILE"
        assert result["raw_regime"] == "NEUTRAL"
        assert result["regime_rule"] == REGIME_HYSTERESIS_RULE

    def test_the_backfill_writes_the_confirmed_label(self) -> None:
        engine, _ = _engine_with_features()
        written: list[str] = []

        def capture(eng, obs_date, label, confidence, *, data_as_of=None, replace=None):
            written.append(label)
            return True

        with patch.object(PITStore, "get_pit", side_effect=lambda f, a, vintage_policy=None: _pit_frame(a)), \
             patch("scripts.auto_regime._compute_stress_index", side_effect=_stress_ending_in_whipsaw), \
             patch("scripts.auto_regime.persist_regime_history", side_effect=capture):
            backfill_regime_history(engine, AS_OF, AS_OF, overwrite=True, reason="test")
        assert written == ["FRAGILE"]

    def test_the_daily_run_writes_the_confirmed_label_everywhere(self) -> None:
        """run() is the scheduled writer of regime_history, the decision journal and the snapshot. On a held
        FRAGILE day (raw NEUTRAL) each of them gets FRAGILE; the raw label travels only as raw_regime."""
        import sys
        import types

        import scripts.auto_regime as auto_regime

        engine, _ = _engine_with_features()
        history: list[str] = []
        journal_states: list[str] = []
        snapshots: list[dict] = []

        def capture_history(eng, obs_date, label, confidence, *, data_as_of=None, replace=None):
            history.append(label)
            return True

        class _Journal:
            def __init__(self, db_engine):
                pass

            def log_decision(self, **kwargs):
                journal_states.append(kwargs["inferred_state"])

        class _Snapshots:
            def __init__(self, db_engine):
                pass

            def save_snapshot(self, *, category, payload, as_of_date, metrics):
                snapshots.append({"payload": payload, "metrics": metrics})
                return 1

        no_broadcast = types.ModuleType("api.main")
        no_broadcast.broadcast_event = lambda *args, **kwargs: None

        with patch.object(auto_regime, "FEATURE_WEIGHTS", dict(auto_regime.FEATURE_WEIGHTS)), \
             patch("scripts.auto_regime._load_effective_weights", return_value=dict(auto_regime.DEFAULT_FEATURE_WEIGHTS)), \
             patch("scripts.auto_regime.get_engine", return_value=engine), \
             patch.object(PITStore, "get_pit", side_effect=lambda f, a, vintage_policy=None: _pit_frame(a)), \
             patch("scripts.auto_regime._compute_stress_index",
                   side_effect=lambda frame, fid_to_name: _stress_ending_in_whipsaw(frame, None, None)), \
             patch("scripts.auto_regime._stored_snapshot_binding", return_value={}), \
             patch("scripts.auto_regime.persist_regime_history", side_effect=capture_history), \
             patch("journal.log.DecisionJournal", _Journal), \
             patch("store.snapshots.AnalyticalSnapshotStore", _Snapshots), \
             patch.dict(sys.modules, {"api.main": no_broadcast}):
            result = auto_regime.run()

        assert history == ["FRAGILE"]
        assert journal_states == ["FRAGILE"]
        assert [s["payload"]["regime"] for s in snapshots] == ["FRAGILE"]
        assert [s["payload"]["raw_regime"] for s in snapshots] == ["NEUTRAL"]
        assert [s["metrics"]["regime"] for s in snapshots] == ["FRAGILE"]
        assert result["regime"] == "FRAGILE" and result["raw_regime"] == "NEUTRAL"
        assert result["regime_history_written"] is True and result["regime_history_error"] is None

    def test_trial_signal_gates_on_the_stored_regime_history_label(self) -> None:
        """trial_signal reads regime_history.regime, which now holds the confirmed label: a held FRAGILE
        day (raw NEUTRAL) is not a BUY."""
        import grid.signals.trial_signal as ts

        class _Cur:
            def execute(self, sql, params=None):
                self.sql = sql

            def fetchone(self):
                return ("FRAGILE",) if "FROM regime_history" in self.sql else None

            def close(self):
                pass

        class _Conn:
            def cursor(self, **kwargs):
                return _Cur()

        sig = ts.TrialGemSignal(db_conn=_Conn(), engine="ENGINE")
        regime = sig._get_regime()
        assert regime == "FRAGILE"
        assert sig._determine_signal(0.9, regime) != "BUY"


class TestReplay:
    def test_replay_lists_raw_and_confirmed_and_writes_nothing(self) -> None:
        engine, _ = _engine_with_features()
        with patch.object(PITStore, "get_pit", side_effect=lambda f, a, vintage_policy=None: _pit_frame(a)), \
             patch("scripts.auto_regime._compute_stress_index", side_effect=_stress_ending_in_whipsaw), \
             patch("scripts.auto_regime.persist_regime_history") as persist:
            out = replay_regime_labels(engine, date(2026, 9, 8), AS_OF)
        persist.assert_not_called()
        engine.begin.assert_not_called()
        assert [d["confirmed"] for d in out["days"]] == ["FRAGILE"] * 3
        assert [d["raw"] for d in out["days"]] == ["NEUTRAL"] * 3
        assert out["regime_rule"] == REGIME_HYSTERESIS_RULE

    def test_replay_refuses_an_inverted_or_oversized_range(self) -> None:
        engine, _ = _engine_with_features()
        with pytest.raises(ValueError):
            replay_regime_labels(engine, AS_OF, date(2026, 9, 1))
        with pytest.raises(ValueError):
            replay_regime_labels(engine, date(2020, 1, 1), AS_OF, max_days=30)

    def test_the_replay_flag_cannot_be_combined_with_a_write(self) -> None:
        with pytest.raises(SystemExit):
            main(["--replay", "--backfill", "--start", "2026-09-01"])


class TestDeclaredListIsTheAllowlist:
    def test_an_undeclared_weight_key_never_reaches_the_query(self) -> None:
        """A weight key outside REGIME_FEATURE_SOURCES (regime_weights.json, PUT /api/v1/regime/weights) binds
        nothing, so it cannot pull an arbitrary registry row into the index now that the flag is not read."""
        engine, conn = _engine_with_features(((99, "some_other_feature", 900, date(2026, 12, 22)),))
        assert _resolve_regime_bindings(engine, {"some_other_feature": 0.3}) == {}
        assert conn.execute.call_count == 0

    def test_a_declared_and_an_undeclared_key_query_only_the_declared_names(self) -> None:
        engine, conn = _engine_with_features(((11, "vix_spot", 900, date(2026, 12, 22)),))
        _resolve_regime_bindings(engine, {"vix": 0.2, "some_other_feature": 0.3})
        params = conn.execute.call_args[0][1]
        assert params["names"] == ["vix_spot"]
