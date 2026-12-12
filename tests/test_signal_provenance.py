"""Tests for intelligence/signal_provenance.py."""
from __future__ import annotations

import inspect
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest


from features.per_signal_brier import (
    SignalScorecard,
)
from intelligence import signal_provenance as sp_module
from intelligence.signal_convergence_scanner import ConvergenceReport
from tests.test_provenance_stack_defects import _every_family_receipted
from intelligence.signal_provenance import (
    CONFIDENCE_SATURATED_BAND,
    CausationChain,
    SignalEvidence,
    TradeProvenanceReport,
    _classify_evidence,
    _extract_causation,
    _extract_signal_contributions,
    _verdict_from_aggregate,
    _verdict_reason,
    build_provenance_report,
    compute_aggregate_conviction,
)


def _card(
    source: str,
    horizon: int,
    count: int,
    brier: float,
    weight: float,
    calibrated: bool = True,
) -> SignalScorecard:
    return SignalScorecard(
        signal_source=source,
        horizon_days=horizon,
        scored_count=count,
        running_brier=brier,
        running_ece=brier,
        hit_rate=0.6,
        last_updated=datetime.now(timezone.utc) - timedelta(days=1),
        is_calibrated=calibrated,
        conviction_weight=weight,
    )


# ── _classify_evidence ───────────────────────────────────────────────────


class TestClassifyEvidence:
    def test_none_is_no_history(self):
        assert _classify_evidence(None) == "no_history"

    def test_uncalibrated_is_cold_start(self):
        card = _card("x", 7, 5, 0.1, 1.0, calibrated=False)
        assert _classify_evidence(card) == "cold_start"

    def test_strong(self):
        card = _card("x", 7, 50, 0.06, 1.35)
        assert _classify_evidence(card) == "strong"

    def test_neutral(self):
        card = _card("x", 7, 50, 0.13, 0.9)
        assert _classify_evidence(card) == "neutral"

    def test_weak(self):
        card = _card("x", 7, 50, 0.21, 0.3)
        assert _classify_evidence(card) == "weak"

    def test_anti_predictive(self):
        card = _card("x", 7, 50, 0.26, 0.0)
        assert _classify_evidence(card) == "anti_predictive"


# ── compute_aggregate_conviction ─────────────────────────────────────────


class TestAggregateConviction:
    def test_empty_evidence_returns_zero(self):
        assert compute_aggregate_conviction([]) == 0.0

    def test_no_history_defaults_to_neutral_weight(self):
        ev = [SignalEvidence("x", 1.0, None, "no_history")]
        # 1.0 weight * 1.0 neutral = 1.0
        assert compute_aggregate_conviction(ev) == 1.0

    def test_single_strong_signal(self):
        card = _card("jodi_oil", 7, 50, 0.06, 1.5)
        ev = [SignalEvidence("jodi_oil", 1.0, card, "strong")]
        # 1.0 * 1.5 = 1.5, no penalties → 1.5 (clamp)
        assert compute_aggregate_conviction(ev) == 1.5

    def test_two_opposing_signals_average(self):
        strong = _card("jodi_oil", 7, 50, 0.06, 1.5)
        weak = _card("reddit_options_pulse", 7, 50, 0.22, 0.3)
        ev = [
            SignalEvidence("jodi_oil", 0.5, strong, "strong"),
            SignalEvidence("reddit_options_pulse", 0.5, weak, "weak"),
        ]
        # 0.5*1.5 + 0.5*0.3 = 0.9
        base = compute_aggregate_conviction(ev)
        assert abs(base - 0.9) < 0.001

    def test_disagreement_not_double_counted_in_provenance(self):
        # Disagreement is already applied to confidence in EnsemblePredictor.predict.
        card = _card("jodi_oil", 7, 50, 0.06, 1.5)
        ev = [SignalEvidence("jodi_oil", 1.0, card, "strong")]
        clean = compute_aggregate_conviction(ev, disagreement_score=0.0)
        dampened = compute_aggregate_conviction(ev, disagreement_score=1.0)
        assert dampened == clean == 1.5

    def test_fragility_not_double_counted_in_provenance(self):
        # Fragility is already applied to confidence in EnsemblePredictor.predict.
        card = _card("jodi_oil", 7, 50, 0.06, 1.5)
        ev = [SignalEvidence("jodi_oil", 1.0, card, "strong")]
        clean = compute_aggregate_conviction(ev, fragility_multiplier=1.0)
        fragile = compute_aggregate_conviction(ev, fragility_multiplier=0.5)
        assert fragile == clean == 1.5

    def test_red_team_advisory_only_in_provenance(self):
        # LLM red team is advisory only: no numeric multiplier.
        card = _card("jodi_oil", 7, 50, 0.06, 1.5)
        ev = [SignalEvidence("jodi_oil", 1.0, card, "strong")]
        clean = compute_aggregate_conviction(ev, red_team_epistemic_risk=0.0)
        risky = compute_aggregate_conviction(ev, red_team_epistemic_risk=1.0)
        assert risky == clean == 1.5

    def test_fudge_alert_penalty(self):
        card = _card("jodi_oil", 7, 50, 0.06, 1.5)
        ev = [SignalEvidence("jodi_oil", 1.0, card, "strong")]
        clean = compute_aggregate_conviction(ev, fudge_alert_count=0)
        flagged = compute_aggregate_conviction(ev, fudge_alert_count=2)
        assert flagged < clean
        # 2 alerts → 1.0 - 2*0.15 = 0.7 → 1.5 * 0.7 = 1.05
        assert abs(flagged - 1.05) < 0.01

    def test_clamped_to_valid_range(self):
        card = _card("x", 7, 50, 0.06, 1.5)
        ev = [SignalEvidence("x", 2.0, card, "strong")]  # over-weighted
        result = compute_aggregate_conviction(ev)
        assert 0.0 <= result <= 1.5


# ── _verdict_from_aggregate ──────────────────────────────────────────────


class TestVerdict:
    def test_no_trade_at_low_conviction(self):
        assert _verdict_from_aggregate(0.1, 0.9) == "no_trade"
        assert _verdict_from_aggregate(0.29, 0.9) == "no_trade"

    def test_low_verdict(self):
        assert _verdict_from_aggregate(0.5, 0.8) == "low"
        assert _verdict_from_aggregate(0.9, 0.5) == "low"  # low confidence

    def test_high_verdict_calibrated_zone(self):
        # Post-2026-05-17b: HIGH gate is confidence in [0.55, 0.85] —
        # the calibrated zone. Excludes the saturated 0.9+ cluster
        # (612 of 677 trades at exactly 0.950, hit=16.8%, mean_pnl=-1.69%).
        assert _verdict_from_aggregate(1.2, 0.8) == "high"
        assert _verdict_from_aggregate(1.4, 0.75) == "high"
        assert _verdict_from_aggregate(1.0, 0.7) == "high"
        assert _verdict_from_aggregate(1.0, 0.55) == "high"
        assert _verdict_from_aggregate(1.0, 0.85) == "high"

    def test_saturated_confidence_is_low(self):
        # GRID #1421 (Anik, 2026-12-11, option A): confidence above 0.85 (the
        # saturated 0.95-cap cluster, 16.8 % strict hit on 678 scored rows)
        # is LOW, no longer a coverage-free MEDIUM.
        assert _verdict_from_aggregate(1.0, 0.90) == "low"
        assert _verdict_from_aggregate(1.0, 0.95) == "low"
        assert _verdict_from_aggregate(1.4, 0.99) == "low"
        assert _verdict_from_aggregate(0.8, 0.86) == "low"

    @pytest.mark.parametrize("conf,expected", [
        (0.85, "high"),           # the boundary is inside the calibrated band
        (0.8500001, "low"),
        (0.8501, "low"),
        (0.92, "low"),
        (1.0, "low"),
    ])
    def test_the_085_boundary(self, conf, expected):
        full = dict(layer_coverage_ratio=1.0, evidence_coverage=1.0, eligible_directional_evidence=1)
        assert _verdict_from_aggregate(1.0, conf, **full) == expected

    @pytest.mark.parametrize("conf", [0.8501, 0.9, 0.95, 0.99])
    def test_above_085_is_low_even_with_full_coverage_and_evidence(self, conf):
        assert _verdict_from_aggregate(
            1.4, conf, layer_coverage_ratio=1.0, evidence_coverage=1.0,
            eligible_directional_evidence=5,
        ) == "low"
        reason = _verdict_reason(
            "low", 1.4, conf, layer_coverage_ratio=1.0, evidence_coverage=1.0,
            eligible_directional_evidence=5,
        )
        assert reason.startswith(f"{CONFIDENCE_SATURATED_BAND}: confidence {conf:.2f}")

    def test_a_nan_confidence_is_low_with_the_band_reason(self):
        nan = float("nan")
        assert _verdict_from_aggregate(1.0, nan, layer_coverage_ratio=1.0, evidence_coverage=1.0) == "low"
        assert _verdict_reason(
            "low", 1.0, nan, layer_coverage_ratio=1.0, evidence_coverage=1.0,
        ).startswith(CONFIDENCE_SATURATED_BAND)

    @pytest.mark.parametrize("conf", [0.55, 0.6, 0.7, 0.8, 0.85])
    @pytest.mark.parametrize("layers,evidence,expected", [
        (1.0, 1.0, "high"),
        (0.6, 0.5, "high"),       # exactly at both coverage floors
        (0.59, 1.0, "low"),
        (1.0, 0.49, "low"),
    ])
    def test_the_calibrated_band_is_unchanged(self, conf, layers, evidence, expected):
        assert _verdict_from_aggregate(
            1.0, conf, layer_coverage_ratio=layers, evidence_coverage=evidence,
            eligible_directional_evidence=1,
        ) == expected

    def test_below_the_calibrated_band_is_unchanged(self):
        assert _verdict_from_aggregate(1.0, 0.55) == "high"
        assert _verdict_from_aggregate(1.0, 0.54) == "low"
        assert _verdict_from_aggregate(0.69, 0.7) == "low"
        assert _verdict_from_aggregate(0.29, 0.7) == "no_trade"
        assert _verdict_from_aggregate(1.0, 0.7, eligible_directional_evidence=0) == "low"


# ── _extract_signal_contributions ────────────────────────────────────────


class TestExtractContributions:
    def test_empty_prediction_returns_empty(self):
        pred = SimpleNamespace(model_votes=[], shapley_top_contributor="")
        assert _extract_signal_contributions(pred) == {}

    def test_model_votes_sum_to_one(self):
        pred = SimpleNamespace(
            model_votes=[
                {"model_name": "flow_momentum", "weight": 2.0},
                {"model_name": "regime_contrarian", "weight": 3.0},
            ],
            shapley_top_contributor="",
            shapley_top_share=0.0,
        )
        result = _extract_signal_contributions(pred)
        assert abs(sum(result.values()) - 1.0) < 1e-9
        assert abs(result["flow_momentum"] - 0.4) < 1e-9
        assert abs(result["regime_contrarian"] - 0.6) < 1e-9

    def test_fallback_to_top_shapley_plus_other(self):
        pred = SimpleNamespace(
            model_votes=[],
            shapley_top_contributor="jodi_oil",
            shapley_top_share=0.6,
        )
        result = _extract_signal_contributions(pred)
        assert abs(result["jodi_oil"] - 0.6) < 1e-9
        assert abs(result["other"] - 0.4) < 1e-9

    def test_ignores_zero_or_negative_weights(self):
        pred = SimpleNamespace(
            model_votes=[
                {"model_name": "good", "weight": 1.0},
                {"model_name": "dead", "weight": 0.0},
                {"model_name": "broken", "weight": -0.5},
            ],
            shapley_top_contributor="",
            shapley_top_share=0.0,
        )
        result = _extract_signal_contributions(pred)
        assert "dead" not in result
        assert "broken" not in result
        assert result["good"] == 1.0


# ── _extract_causation ───────────────────────────────────────────────────


class TestExtractCausation:
    def test_bullish_prediction_open_flow(self):
        pred = SimpleNamespace(
            direction="bullish",
            catalyst_type="earnings",
            shapley_top_contributor="flow_momentum",
            liquidity_state="",
            fci_regime="",
        )
        causation = _extract_causation(pred)
        assert causation.flow_direction == "open"
        assert causation.lever == "earnings"
        assert causation.actor == "flow_momentum"
        assert causation.complete is True

    def test_bearish_prediction_close_flow(self):
        pred = SimpleNamespace(
            direction="bearish",
            catalyst_type="",
            liquidity_state="CRISIS",
            shapley_top_contributor="regime_contrarian",
            fci_regime="",
        )
        causation = _extract_causation(pred)
        assert causation.flow_direction == "close"
        assert causation.lever == "CRISIS"
        assert causation.complete is True

    def test_neutral_prediction_incomplete_chain(self):
        pred = SimpleNamespace(
            direction="neutral",
            catalyst_type="earnings",
            liquidity_state="",
            shapley_top_contributor="x",
            fci_regime="",
        )
        causation = _extract_causation(pred)
        assert causation.flow_direction == "neutral"
        assert causation.complete is False

    def test_missing_lever_incomplete(self):
        pred = SimpleNamespace(
            direction="bullish",
            catalyst_type="",
            liquidity_state="",
            shapley_top_contributor="flow_momentum",
            fci_regime="",
        )
        causation = _extract_causation(pred)
        assert causation.complete is False


# ── build_provenance_report integration ──────────────────────────────────


class TestBuildReport:
    def test_high_verdict_end_to_end(self):
        engine = MagicMock()
        # Mock scorecards keyed by contributing signal families (matching
        # bootstrap_per_signal_brier / oracle_models.signal_families).
        family_cards = {
            "equity": _card("equity", 7, 50, 0.06, 1.5),
            "flows": _card("flows", 7, 50, 0.06, 1.5),
            "breadth": _card("breadth", 7, 50, 0.06, 1.5),
            "vol": _card("vol", 7, 50, 0.07, 1.42),
            "rates": _card("rates", 7, 50, 0.07, 1.42),
            "credit": _card("credit", 7, 50, 0.07, 1.42),
            "macro": _card("macro", 7, 50, 0.07, 1.42),
        }

        def fake_get(eng, source, h, regime=None, aliases=()):
            return family_cards.get(source), "regime"

        # Contract (round 7): receipts on every row, so the floor passes.
        with patch.object(
            # HIGH needs layer coverage; these layers are advisory in
            # production (CLOCK_FENCED_LAYERS), so fence them all here.
            sp_module, "CLOCK_FENCED_LAYERS", frozenset(sp_module.CONVICTION_LAYERS),
        ), _every_family_receipted(), patch(
            "intelligence.signal_provenance.get_scorecard_with_regime_source",
            side_effect=fake_get,
        ), patch(
            "intelligence.signal_provenance.get_lift_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.conviction_multiplier_for_bucket",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.scenario_conviction_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.null_hypothesis_penalty",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.get_aggregate_weight_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.contra_conviction_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.squeeze_conviction_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.arbitrage_conviction_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_convergence_scanner.scan_convergence",
            return_value=ConvergenceReport(
                ticker="TEST",
                as_of="2026-11-21",
                window_days=7,
                target_direction="bullish",
                stream_signals=(),
                n_active_streams=2,
                n_aligned=2,
                n_opposed=0,
                convergence_score=0.5,
                conviction_multiplier=1.0,
                evidence_chain=(),
                advisory="neutral",
                missing_stream_count=6,
            ),
        ), patch(
            "intelligence.signal_provenance.money_flow_conviction_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.memory_lesson_conviction_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance._recent_fudge_alerts",
            return_value=[],
        ):
            pred = SimpleNamespace(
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
                    {"model_name": "flow_momentum", "weight": 2.0, "direction": "bullish"},
                    {"model_name": "regime_contrarian", "weight": 3.0, "direction": "bullish"},
                ],
                shapley_top_contributor="regime_contrarian",
                shapley_top_share=0.6,
                fragility_multiplier=1.0,
                disagreement_score=0.0,
                crowd_aligned=False,
                market_implied_prob=0.78,
                catalyst_type="earnings",
                liquidity_state="EXPANSION",
                as_of=datetime.now(timezone.utc),
            )
            report = build_provenance_report(
                engine,
                prediction=pred,
                red_team_epistemic_risk=0.0,
            )
        assert report.ticker == "NVDA"
        assert report.verdict == "high"
        assert len(report.signal_evidence) == 7
        assert report.aggregate_conviction >= 1.2

    def test_red_team_high_stays_advisory_in_report(self):
        engine = MagicMock()
        strong_card = _card("equity", 7, 50, 0.06, 1.5)

        # Contract (round 7): receipts on every row, so the floor passes.
        with patch.object(
            sp_module, "CLOCK_FENCED_LAYERS", frozenset(sp_module.CONVICTION_LAYERS),
        ), _every_family_receipted(), patch(
            "intelligence.signal_provenance.get_scorecard_with_regime_source",
            return_value=(strong_card, "regime"),
        ), patch(
            "intelligence.signal_provenance.get_lift_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.conviction_multiplier_for_bucket",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.scenario_conviction_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.null_hypothesis_penalty",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.get_aggregate_weight_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.contra_conviction_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.squeeze_conviction_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.arbitrage_conviction_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_convergence_scanner.scan_convergence",
            return_value=ConvergenceReport(
                ticker="TEST",
                as_of="2026-11-21",
                window_days=7,
                target_direction="bullish",
                stream_signals=(),
                n_active_streams=2,
                n_aligned=2,
                n_opposed=0,
                convergence_score=0.5,
                conviction_multiplier=1.0,
                evidence_chain=(),
                advisory="neutral",
                missing_stream_count=6,
            ),
        ), patch(
            "intelligence.signal_provenance.money_flow_conviction_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.memory_lesson_conviction_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance._recent_fudge_alerts",
            return_value=[],
        ):
            pred = SimpleNamespace(
                ticker="AAPL",
                direction="bullish",
                score=70,
                confidence=0.6,
                confidence_lower=0.5,
                confidence_upper=0.7,
                horizon=7,
                regime="NEUTRAL",
                fci_regime="",
                model_votes=[
                    {"model_name": "flow_momentum", "weight": 1.0, "direction": "bullish"}
                ],
                shapley_top_contributor="flow_momentum",
                shapley_top_share=0.9,
                fragility_multiplier=0.5,  # displayed only (already in confidence)
                disagreement_score=0.8,    # displayed only (already in confidence)
                crowd_aligned=True,
                market_implied_prob=0.4,
                catalyst_type="",
                liquidity_state="",
                as_of=datetime.now(timezone.utc),
            )
            report = build_provenance_report(
                engine,
                prediction=pred,
                red_team_epistemic_risk=0.9,  # advisory only
            )
        # Red team / fragility / disagreement stay displayed without penalizing conviction.
        assert report.red_team_epistemic_risk == 0.9
        assert report.fragility_multiplier == 0.5
        assert report.disagreement_score == 0.8
        assert report.verdict == "high"

    def test_fudge_alerts_penalize_conviction(self):
        engine = MagicMock()
        strong_card = _card("flow_momentum", 7, 50, 0.06, 1.5)

        fake_alerts = [
            {
                "name": "shipping_qingdao_x",
                "assessment": "major_divergence",
                "implication": "reported higher than observed",
                "divergence_zscore": 2.5,
                "confidence": 0.8,
                "checked_at": datetime.now(timezone.utc),
            }
        ]

        with patch(
            "intelligence.signal_provenance.get_scorecard_with_regime_source",
            return_value=(strong_card, "regime"),
        ), patch(
            "intelligence.signal_provenance.get_lift_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.conviction_multiplier_for_bucket",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.scenario_conviction_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.null_hypothesis_penalty",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.get_aggregate_weight_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.contra_conviction_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.squeeze_conviction_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance.arbitrage_conviction_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_convergence_scanner.scan_convergence",
            return_value=ConvergenceReport(
                ticker="TEST",
                as_of="2026-11-21",
                window_days=7,
                target_direction="bullish",
                stream_signals=(),
                n_active_streams=2,
                n_aligned=2,
                n_opposed=0,
                convergence_score=0.5,
                conviction_multiplier=1.0,
                evidence_chain=(),
                advisory="neutral",
                missing_stream_count=6,
            ),
        ), patch(
            "intelligence.signal_provenance.money_flow_conviction_multiplier",
            return_value=1.0,
        ), patch(
            "intelligence.signal_provenance._recent_fudge_alerts",
            return_value=fake_alerts,
        ):
            pred = SimpleNamespace(
                ticker="BHP",
                direction="bullish",
                score=65,
                confidence=0.7,
                confidence_lower=0.6,
                confidence_upper=0.8,
                horizon=7,
                regime="NEUTRAL",
                fci_regime="",
                model_votes=[
                    {"model_name": "flow_momentum", "weight": 1.0, "direction": "bullish"}
                ],
                shapley_top_contributor="flow_momentum",
                shapley_top_share=0.9,
                fragility_multiplier=1.0,
                disagreement_score=0.0,
                crowd_aligned=False,
                market_implied_prob=0.6,
                catalyst_type="commodity_cycle",
                liquidity_state="",
                as_of=datetime.now(timezone.utc),
            )
            report = build_provenance_report(
                engine,
                prediction=pred,
                red_team_epistemic_risk=0.0,
            )
        assert len(report.shipping_fudge_alerts) == 1
        # The fudge alert penalty should show in aggregate conviction
        assert report.aggregate_conviction < 1.5

    def test_serialization_roundtrip(self):
        card = _card("flow_momentum", 7, 50, 0.06, 1.5)
        ev = SignalEvidence("flow_momentum", 1.0, card, "strong")
        causation = CausationChain(
            lever="earnings", flow_direction="open",
            actor="flow_momentum", complete=True,
        )
        report = TradeProvenanceReport(
            ticker="NVDA",
            generated_at=datetime.now(timezone.utc).isoformat(),
            direction="bullish",
            score=75,
            confidence=0.82,
            confidence_lower=0.72,
            confidence_upper=0.92,
            horizon_days=7,
            regime="EXPANSION",
            fci_regime="EASY",
            signal_evidence=[ev],
            top_shapley_contributor="flow_momentum",
            top_shapley_share=0.9,
            fragility_multiplier=1.0,
            disagreement_score=0.0,
            crowd_aligned=False,
            market_implied_prob=0.78,
            red_team_epistemic_risk=0.0,
            shipping_fudge_alerts=[],
            causation=causation,
            cooccurrence_lift=1.0,
            regime_calibrated_signal_count=0,
            confidence_bucket_multiplier=1.0,
            scenario_multiplier=1.0,
            null_hypothesis_penalty=1.0,
            meta_learning_multiplier=1.0,
            contra_indicator_multiplier=1.0,
            squeeze_multiplier=1.0,
            arbitrage_multiplier=1.0,
            convergence_multiplier=1.0,
            money_flow_multiplier=1.0,
            memory_lesson_multiplier=1.0,
            aggregate_conviction=1.3,
            verdict="high",
        )
        d = report.to_dict()
        for k in (
            "ticker", "direction", "verdict", "aggregate_conviction",
            "signal_evidence", "causation", "shipping_fudge_alerts",
        ):
            assert k in d
        assert d["verdict"] == "high"
        assert d["causation"]["complete"] is True
        assert len(d["signal_evidence"]) == 1

    def test_trade_provenance_report_init_stays_py39_compatible(self):
        params = inspect.signature(TradeProvenanceReport).parameters.values()
        assert all(param.kind is not inspect.Parameter.KEYWORD_ONLY for param in params)
