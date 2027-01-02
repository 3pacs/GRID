"""Tests for intelligence/decision_gateway.py.

Every test mocks the downstream modules via ``unittest.mock.patch`` so
the gateway is exercised in pure orchestration mode — no real oracle,
no LLM, no DB.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from features.per_signal_brier import SignalScorecard
from intelligence.decision_gateway import (
    DecisionResponse,
    _downgrade_verdict,
    combine_verdict,
    should_i_trade,
)
from intelligence import signal_provenance as sp
from intelligence.signal_provenance import (
    REPORT_BASIS_LIVE,
    SignalEvidence,
    SignedFamilyReceipt,
    SignedInput,
)


# ── combine_verdict (pure function) ──────────────────────────────────────


class TestCombineVerdict:
    def test_no_trade_passthrough(self):
        v, reasons = combine_verdict("no_trade", None, None, None, 0.0)
        assert v == "no_trade"
        assert any("no_trade" in r for r in reasons)

    def test_red_team_advisory_only_does_not_veto(self):
        # LLM red team is advisory only: high risk does not veto the verdict.
        v, _reasons = combine_verdict("high", 0.7, "robust", 0.95, red_team_risk=0.85)
        assert v == "high"

    def test_fragile_stress_downgrades_one_level(self):
        v, reasons = combine_verdict(
            "high", 0.7, "fragile", 0.3, red_team_risk=0.0
        )
        assert v == "medium"
        assert any("stress fragile" in r for r in reasons)

    def test_fragile_but_robust_score_no_downgrade(self):
        # Label fragile but score >= 0.5 → no downgrade
        v, _ = combine_verdict("high", 0.7, "fragile", 0.6, red_team_risk=0.0)
        assert v == "high"

    def test_pattern_disagreement_downgrades(self):
        # pattern_confidence 0.15 < 0.3 → downgrade
        v, reasons = combine_verdict(
            "medium", 0.15, "robust", 0.95, red_team_risk=0.0
        )
        assert v == "low"
        assert any("pattern library" in r for r in reasons)

    def test_pattern_zero_means_insufficient_no_downgrade(self):
        # pattern_confidence=0.0 means pattern library had insufficient
        # analogs — should NOT downgrade (can't use it as evidence)
        v, _ = combine_verdict("medium", 0.0, "robust", 0.95, red_team_risk=0.0)
        assert v == "medium"

    def test_pattern_none_no_downgrade(self):
        v, _ = combine_verdict("medium", None, "robust", 0.95, red_team_risk=0.0)
        assert v == "medium"

    def test_stacked_downgrades(self):
        # Fragile stress + weak pattern → 2 downgrades
        v, reasons = combine_verdict(
            "high", 0.15, "fragile", 0.3, red_team_risk=0.0
        )
        assert v == "low"  # high → medium → low
        assert len(reasons) >= 2

    def test_stacked_downgrades_below_floor(self):
        # Already low, two downgrades → no_trade
        v, _ = combine_verdict(
            "low", 0.15, "fragile", 0.3, red_team_risk=0.0
        )
        assert v == "no_trade"

    def test_all_layers_align_clean_reason(self):
        v, reasons = combine_verdict(
            "high", 0.85, "robust", 0.95, red_team_risk=0.1
        )
        assert v == "high"
        assert any("align" in r for r in reasons)

    def test_unknown_verdict_coerces_to_no_trade(self):
        v, _ = combine_verdict("alpha_beast_mode", 0.8, "robust", 0.95, 0.0)
        assert v == "no_trade"


@pytest.mark.parametrize("direction,returns_pct,verdict", [
    ("bullish", [2.0] * 35 + [-2.0] * 15, "medium"),   # 70% wins; was marked down to low
    ("bearish", [-2.0] * 45 + [2.0] * 5, "medium"),    # falls support a bearish call; was low
    ("bullish", [-2.0] * 45 + [2.0] * 5, "low"),       # history against the call still counts
    ("bearish", [2.0] * 45 + [-2.0] * 5, "low"),       # and for a bearish call; was not seen
    ("neutral", [-2.0] * 45 + [2.0] * 5, "medium"),    # nothing to check
], ids=["wins", "falls-for-bearish", "falls", "wins-against-bearish", "neutral"])
def test_the_pattern_check_reads_the_calls_own_direction_and_horizon(
    monkeypatch, direction, returns_pct, verdict
):
    """From the analogs' returns to the verdict, for a call over 14 days, once
    the check is off its trial. On trial, no verdict moves."""
    from datetime import date, timedelta

    from intelligence import decision_gateway as dg
    from intelligence import pattern_library as pl

    days = [date(2024, 1, 1) + timedelta(days=15 * i) for i in range(50)]   # windows don't meet
    vector = tuple([0.5] * pl.STATE_VECTOR_DIM)
    monkeypatch.setattr(pl, "build_state_vector", lambda inputs, d: pl.MarketStateVector(
        as_of=d, vector=vector, feature_names=(), coverage=1.0))
    monkeypatch.setattr(pl, "query_historical_states", lambda inputs, d: [(day, vector) for day in days])
    # Only the call's horizon carries the outcome; the others say the opposite.
    monkeypatch.setattr(pl, "read_forward_returns", lambda e, t, dates, horizons, *, as_of_ts: {
        d: {h: pl.ForwardWindow(r if h == 14 else -r, d + timedelta(days=h)) for h in horizons}
        for d, r in zip(days, returns_pct)})

    def decide():
        _report, confidence, error = dg._run_pattern_library(
            MagicMock(), "NVDA", direction=direction, horizon_days=14)
        assert error is None
        return combine_verdict("medium", confidence, "robust", 0.95)[0]

    assert decide() == "medium"
    monkeypatch.setattr(pl, "ESTIMATE_ON_HOLD", False)
    assert decide() == verdict


@pytest.mark.parametrize("engine", [None, MagicMock()], ids=["no-database", "unreadable"])
def test_past_patterns_without_data_leave_the_call_alone(engine):
    """Missing data is in the report. As a stage error it would force no_trade."""
    from intelligence import decision_gateway as dg

    report, confidence, error = dg._run_pattern_library(
        engine, "NVDA", direction="bullish", horizon_days=14)
    assert error is None
    assert report.no_estimate_reason == "only 0 of 4 market inputs have data"
    verdict, reasons = combine_verdict("medium", confidence, "robust", 0.95)
    assert verdict == "medium"
    assert "pattern evidence unavailable" in reasons[0]


def test_the_gateway_hands_the_call_to_the_pattern_check(monkeypatch):
    from intelligence import decision_gateway as dg

    seen = {}
    monkeypatch.setattr(dg, "_run_prediction", lambda e, t, h: (
        SimpleNamespace(ticker="NVDA", direction="bearish", confidence=0.7, horizon=30), None))
    monkeypatch.setattr(dg, "_run_red_team", lambda p, llm_client=None: (None, None, None))
    monkeypatch.setattr(dg, "_run_provenance", lambda e, p, r: (None, "off"))
    monkeypatch.setattr(dg, "_run_pattern_library",
                        lambda e, t, **call: seen.update(call) or (None, None, None))
    should_i_trade(MagicMock(), "NVDA", account_size_usd=1.0, horizon_days=30, record_decision=False)
    assert seen == {"direction": "bearish", "horizon_days": 30}


class TestDowngradeVerdict:
    def test_high_to_medium(self):
        assert _downgrade_verdict("high") == "medium"

    def test_medium_to_low(self):
        assert _downgrade_verdict("medium") == "low"

    def test_low_to_no_trade(self):
        assert _downgrade_verdict("low") == "no_trade"

    def test_no_trade_stays(self):
        assert _downgrade_verdict("no_trade") == "no_trade"

    def test_unknown_to_no_trade(self):
        assert _downgrade_verdict("quantum") == "no_trade"


# ── Full gateway orchestration ───────────────────────────────────────────


def _mock_prediction() -> SimpleNamespace:
    return SimpleNamespace(
        ticker="NVDA",
        direction="bullish",
        score=75,
        confidence=0.82,
        confidence_lower=0.72,
        confidence_upper=0.92,
        horizon=7,
        regime="EXPANSION",
        fci_regime="EASY",
        model_votes=[
            {"model_name": "flow_momentum", "weight": 2.0},
            {"model_name": "regime_contrarian", "weight": 3.0},
        ],
        shapley_top_contributor="regime_contrarian",
        shapley_top_share=0.6,
        fragility_multiplier=1.0,
        disagreement_score=0.0,
        crowd_aligned=False,
        market_implied_prob=0.78,
        catalyst_type="earnings",
        liquidity_state="EXPANSION",
    )


# The mocked live report's decision instant, after its card's stamp.
_PROVENANCE_CLOCK = datetime(2026, 11, 21, 15, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _issue_just_after_the_decision(monkeypatch: pytest.MonkeyPatch) -> None:
    # The ticket stage refuses a decision older than sp.ISSUANCE_MAX_AGE
    # (Codex HOLD 6033471347); these tests issue one minute after it.
    monkeypatch.setattr(sp, "_utc_now", lambda: _PROVENANCE_CLOCK + timedelta(minutes=1))


def _mock_provenance(verdict: str = "high") -> SimpleNamespace:
    obj = SimpleNamespace(
        ticker="NVDA",
        verdict=verdict,
        aggregate_conviction=1.3,
        direction="bullish",
        confidence=0.82,
        confidence_lower=0.72,
        confidence_upper=0.92,
        horizon_days=7,
        regime="EXPANSION",
        fci_regime="EASY",
        top_shapley_contributor="regime_contrarian",
        top_shapley_share=0.6,
        fragility_multiplier=1.0,
        disagreement_score=0.0,
        crowd_aligned=False,
        market_implied_prob=0.78,
        red_team_epistemic_risk=0.0,
        shipping_fudge_alerts=[],
        # A live report with one calibrated, stamped card and (contract) a
        # complete signed per-family receipt in the call's direction from
        # the same decision: the evidence floor passes, so these tests
        # exercise the stages after it. The head vote alone would not count
        # (Codex HOLD 6033471347).
        actionable=True,
        basis=REPORT_BASIS_LIVE,
        decision_clock=_PROVENANCE_CLOCK.isoformat(),
        signal_evidence=[
            SignalEvidence(
                signal_source="regime_contrarian",
                shapley_weight=1.0,
                scorecard=SignalScorecard(
                    signal_source="regime_contrarian",
                    horizon_days=7,
                    scored_count=50,
                    running_brier=0.08,
                    running_ece=0.06,
                    hit_rate=0.65,
                    last_updated=datetime(2026, 11, 20, tzinfo=timezone.utc),
                    is_calibrated=True,
                    conviction_weight=1.3,
                ),
                classification="strong",
                signed_input=SignedInput(
                    signal_source="regime_contrarian",
                    direction="bullish",
                    ticker="NVDA",
                    decision_clock=_PROVENANCE_CLOCK,
                    bullish_weight=1.0,
                    bearish_weight=0.0,
                    models=("regime_contrarian",),
                ),
                receipt=SignedFamilyReceipt(
                    signal_source="regime_contrarian",
                    direction="bullish",
                    ticker="NVDA",
                    decision_clock=_PROVENANCE_CLOCK,
                    consumed_signals=("regime_contrarian:obs-1",),
                    head_directions=(("regime_contrarian", "bullish"),),
                    complete_contributing_set=True,
                ),
            )
        ],
        causation=SimpleNamespace(
            lever="earnings",
            flow_direction="open",
            actor="regime_contrarian",
            complete=True,
            to_dict=lambda: {
                "lever": "earnings",
                "flow_direction": "open",
                "actor": "regime_contrarian",
                "complete": True,
            },
        ),
    )
    obj.to_dict = lambda: {"ticker": "NVDA", "verdict": verdict}
    return obj


class TestShouldITrade:
    def test_happy_path_high_verdict_produces_ticket(self):
        engine = MagicMock()
        pred = _mock_prediction()
        prov = _mock_provenance("high")
        pattern = SimpleNamespace(confidence_signal=0.75)
        stress = SimpleNamespace(robustness_label="robust", robustness_score=0.95)
        ticket = SimpleNamespace(ticker="NVDA", verdict="high")

        with patch(
            "oracle.engine.EnsemblePredictor"
        ) as MockPredictor, patch(
            "intelligence.llm_red_team.red_team_prediction",
            return_value=SimpleNamespace(counters=("fixture counterargument",), epistemic_risk_score=0.1),
        ), patch(
            "intelligence.signal_provenance.build_provenance_report",
            return_value=prov,
        ), patch(
            "intelligence.pattern_library.build_pattern_match_report",
            return_value=pattern,
        ), patch(
            "intelligence.counterfactual_stress.run_stress_test",
            return_value=stress,
        ), patch(
            "trading.trade_ticket_generator.generate_ticket",
            return_value=ticket,
        ):
            MockPredictor.return_value.predict.return_value = pred
            response = should_i_trade(
                engine,
                "nvda",
                account_size_usd=100000,
                current_price=500.0,
                vol_30d=0.35,
            )

        assert response.ticker == "NVDA"
        assert response.unified_verdict == "high"
        assert response.trade_ticket is ticket
        assert response.stage_errors == {}

    def test_red_team_high_risk_advisory_only_keeps_verdict(self):
        engine = MagicMock()
        pred = _mock_prediction()
        prov = _mock_provenance("high")
        pattern = SimpleNamespace(confidence_signal=0.75)
        stress = SimpleNamespace(robustness_label="robust", robustness_score=0.95)
        ticket = SimpleNamespace(ticker="NVDA", verdict="high")

        with patch(
            "oracle.engine.EnsemblePredictor"
        ) as MockPredictor, patch(
            "intelligence.llm_red_team.red_team_prediction",
            return_value=SimpleNamespace(counters=("fixture counterargument",), epistemic_risk_score=0.9),
        ), patch(
            "intelligence.signal_provenance.build_provenance_report",
            return_value=prov,
        ), patch(
            "intelligence.pattern_library.build_pattern_match_report",
            return_value=pattern,
        ), patch(
            "intelligence.counterfactual_stress.run_stress_test",
            return_value=stress,
        ), patch(
            "trading.trade_ticket_generator.generate_ticket",
            return_value=ticket,
        ):
            MockPredictor.return_value.predict.return_value = pred
            response = should_i_trade(
                engine,
                "NVDA",
                account_size_usd=100000,
                current_price=500.0,
                vol_30d=0.35,
            )

        assert response.unified_verdict == "high"
        assert response.trade_ticket is ticket
        assert response.red_team_report.epistemic_risk_score == 0.9

    def test_prediction_failure_partial_response(self):
        engine = MagicMock()
        with patch(
            "oracle.engine.EnsemblePredictor"
        ) as MockPredictor:
            MockPredictor.return_value.predict.side_effect = RuntimeError("db down")
            response = should_i_trade(
                engine,
                "NVDA",
                account_size_usd=100000,
                current_price=500.0,
            )

        assert response.prediction is None
        assert "prediction" in response.stage_errors
        assert response.unified_verdict == "no_trade"

    def test_pattern_disagrees_downgrades(self):
        engine = MagicMock()
        pred = _mock_prediction()
        prov = _mock_provenance("high")
        pattern = SimpleNamespace(confidence_signal=0.15)  # weak base rate
        stress = SimpleNamespace(robustness_label="robust", robustness_score=0.95)

        with patch(
            "oracle.engine.EnsemblePredictor"
        ) as MockPredictor, patch(
            "intelligence.llm_red_team.red_team_prediction",
            return_value=SimpleNamespace(counters=("fixture counterargument",), epistemic_risk_score=0.1),
        ), patch(
            "intelligence.signal_provenance.build_provenance_report",
            return_value=prov,
        ), patch(
            "intelligence.pattern_library.build_pattern_match_report",
            return_value=pattern,
        ), patch(
            "intelligence.counterfactual_stress.run_stress_test",
            return_value=stress,
        ), patch(
            "trading.trade_ticket_generator.generate_ticket",
            return_value=None,
        ):
            MockPredictor.return_value.predict.return_value = pred
            response = should_i_trade(
                engine,
                "NVDA",
                account_size_usd=100000,
                current_price=500.0,
                vol_30d=0.35,
            )

        assert response.unified_verdict == "medium"

    def test_fragile_stress_downgrades(self):
        engine = MagicMock()
        pred = _mock_prediction()
        prov = _mock_provenance("high")
        pattern = SimpleNamespace(confidence_signal=0.75)
        stress = SimpleNamespace(
            robustness_label="fragile", robustness_score=0.3
        )

        with patch(
            "oracle.engine.EnsemblePredictor"
        ) as MockPredictor, patch(
            "intelligence.llm_red_team.red_team_prediction",
            return_value=SimpleNamespace(counters=("fixture counterargument",), epistemic_risk_score=0.1),
        ), patch(
            "intelligence.signal_provenance.build_provenance_report",
            return_value=prov,
        ), patch(
            "intelligence.pattern_library.build_pattern_match_report",
            return_value=pattern,
        ), patch(
            "intelligence.counterfactual_stress.run_stress_test",
            return_value=stress,
        ), patch(
            "trading.trade_ticket_generator.generate_ticket",
            return_value=None,
        ):
            MockPredictor.return_value.predict.return_value = pred
            response = should_i_trade(
                engine,
                "NVDA",
                account_size_usd=100000,
                current_price=500.0,
                vol_30d=0.35,
            )

        assert response.unified_verdict == "medium"  # high → medium

    def test_pattern_library_failure_does_not_break_gateway(self):
        engine = MagicMock()
        pred = _mock_prediction()
        prov = _mock_provenance("high")
        stress = SimpleNamespace(robustness_label="robust", robustness_score=0.95)

        with patch(
            "oracle.engine.EnsemblePredictor"
        ) as MockPredictor, patch(
            "intelligence.llm_red_team.red_team_prediction",
            return_value=SimpleNamespace(counters=("fixture counterargument",), epistemic_risk_score=0.1),
        ), patch(
            "intelligence.signal_provenance.build_provenance_report",
            return_value=prov,
        ), patch(
            "intelligence.pattern_library.build_pattern_match_report",
            side_effect=RuntimeError("pattern library oops"),
        ), patch(
            "intelligence.counterfactual_stress.run_stress_test",
            return_value=stress,
        ), patch(
            "trading.trade_ticket_generator.generate_ticket",
            return_value=SimpleNamespace(ticker="NVDA"),
        ):
            MockPredictor.return_value.predict.return_value = pred
            response = should_i_trade(
                engine,
                "NVDA",
                account_size_usd=100000,
                current_price=500.0,
                vol_30d=0.35,
            )

        assert response.pattern_report is None
        assert "pattern_library" in response.stage_errors
        # A failed pattern stage is not genuine optional missing evidence.
        assert response.unified_verdict == "no_trade"  # Failed evidence check now fails closed.

    def test_missing_current_price_blocks_ticket(self):
        engine = MagicMock()
        pred = _mock_prediction()
        prov = _mock_provenance("high")
        pattern = SimpleNamespace(confidence_signal=0.75)
        stress = SimpleNamespace(robustness_label="robust", robustness_score=0.95)

        with patch(
            "oracle.engine.EnsemblePredictor"
        ) as MockPredictor, patch(
            "intelligence.llm_red_team.red_team_prediction",
            return_value=SimpleNamespace(counters=("fixture counterargument",), epistemic_risk_score=0.1),
        ), patch(
            "intelligence.signal_provenance.build_provenance_report",
            return_value=prov,
        ), patch(
            "intelligence.pattern_library.build_pattern_match_report",
            return_value=pattern,
        ), patch(
            "intelligence.counterfactual_stress.run_stress_test",
            return_value=stress,
        ):
            MockPredictor.return_value.predict.return_value = pred
            response = should_i_trade(
                engine,
                "NVDA",
                account_size_usd=100000,
                current_price=None,
            )

        assert response.unified_verdict == "high"
        assert response.trade_ticket is None
        assert "trade_ticket" in response.stage_errors

    def test_low_verdict_blocks_ticket(self):
        engine = MagicMock()
        pred = _mock_prediction()
        prov = _mock_provenance("low")
        pattern = SimpleNamespace(confidence_signal=0.75)
        stress = SimpleNamespace(robustness_label="robust", robustness_score=0.95)

        with patch(
            "oracle.engine.EnsemblePredictor"
        ) as MockPredictor, patch(
            "intelligence.llm_red_team.red_team_prediction",
            return_value=SimpleNamespace(counters=("fixture counterargument",), epistemic_risk_score=0.1),
        ), patch(
            "intelligence.signal_provenance.build_provenance_report",
            return_value=prov,
        ), patch(
            "intelligence.pattern_library.build_pattern_match_report",
            return_value=pattern,
        ), patch(
            "intelligence.counterfactual_stress.run_stress_test",
            return_value=stress,
        ):
            MockPredictor.return_value.predict.return_value = pred
            response = should_i_trade(
                engine,
                "NVDA",
                account_size_usd=100000,
                current_price=500.0,
                vol_30d=0.35,
            )

        assert response.unified_verdict == "low"
        assert response.trade_ticket is None
        assert "trade_ticket" in response.stage_errors

    def test_to_dict_serializes_all_stages(self):
        response = DecisionResponse(
            ticker="NVDA",
            generated_at="2026-04-14T00:00:00+00:00",
            horizon_days=7,
            prediction=None,
            red_team_report=None,
            provenance_report=None,
            pattern_report=None,
            stress_report=None,
            trade_ticket=None,
            unified_verdict="no_trade",
            verdict_reasons=["nothing to see here"],
            stage_errors={"prediction": "db down"},
        )
        d = response.to_dict()
        for k in (
            "ticker", "generated_at", "horizon_days", "unified_verdict",
            "verdict_reasons", "stage_errors",
            "prediction", "red_team_report", "provenance_report",
            "pattern_report", "stress_report", "trade_ticket",
        ):
            assert k in d
        assert d["unified_verdict"] == "no_trade"
        assert d["stage_errors"] == {"prediction": "db down"}

    def test_ticker_uppercased(self):
        engine = MagicMock()
        with patch(
            "oracle.engine.EnsemblePredictor"
        ) as MockPredictor:
            MockPredictor.return_value.predict.side_effect = RuntimeError("stub")
            response = should_i_trade(
                engine,
                "nvda",
                account_size_usd=100000,
            )
        assert response.ticker == "NVDA"


class TestMockProvenanceClearsTheFloor:
    def test_mock_report_clears_the_floor_so_refusals_here_are_the_stages(self) -> None:
        # Round 7 (Codex HOLD 6033471347): the mocked report's contract
        # receipt makes its row eligible and it issues inside
        # ISSUANCE_MAX_AGE; without the receipt, or later, it is refused.
        report = _mock_provenance()
        assert sp.actionable_refusal_reason(report) is None
        (row,) = report.signal_evidence
        report.signal_evidence = [
            SignalEvidence(row.signal_source, row.shapley_weight, row.scorecard,
                           row.classification, signed_input=row.signed_input)
        ]
        assert sp.actionable_refusal_reason(report).startswith(
            sp.NO_ELIGIBLE_DIRECTIONAL_EVIDENCE
        )
        late = _PROVENANCE_CLOCK + sp.ISSUANCE_MAX_AGE + timedelta(seconds=1)
        assert sp.actionable_refusal_reason(_mock_provenance(), now=late).startswith(
            sp.DECISION_EXPIRED
        )
