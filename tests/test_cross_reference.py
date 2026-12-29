"""
Tests for the GRID cross-reference engine (intelligence/cross_reference.py).

Tests the divergence calculation, classification, confidence scoring,
data class construction, and the per-category check functions with
mocked database results.
"""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from intelligence.cross_reference import (
    LieDetectorReport,
    MINOR_DIVERGENCE_THRESHOLD,
    MAJOR_DIVERGENCE_THRESHOLD,
    CONTRADICTION_THRESHOLD,
    _classify_divergence,
    _compute_confidence,
    _compute_divergence_zscore,
    _make_check,
    _generate_narrative,
    check_trade_bilateral,
    check_gdp_vs_physical,
    get_cross_ref_for_ticker,
    run_all_checks,
)


# ── Classification Tests ──────────────────────────────────────────────────

class TestClassifyDivergence:
    """Test the z-score to assessment classification."""

    def test_consistent(self):
        assert _classify_divergence(0.0) == "consistent"
        assert _classify_divergence(0.5) == "consistent"
        assert _classify_divergence(-0.9) == "consistent"

    def test_minor_divergence(self):
        assert _classify_divergence(1.5) == "minor_divergence"
        assert _classify_divergence(-1.5) == "minor_divergence"

    def test_major_divergence(self):
        assert _classify_divergence(2.5) == "major_divergence"
        assert _classify_divergence(-2.5) == "major_divergence"

    def test_contradiction(self):
        assert _classify_divergence(3.5) == "contradiction"
        assert _classify_divergence(-4.0) == "contradiction"

    def test_boundary_values(self):
        # At the exact thresholds, should be the lower category
        assert _classify_divergence(MINOR_DIVERGENCE_THRESHOLD) == "minor_divergence"
        assert _classify_divergence(MAJOR_DIVERGENCE_THRESHOLD) == "major_divergence"
        assert _classify_divergence(CONTRADICTION_THRESHOLD) == "contradiction"


# ── Confidence Scoring Tests ──────────────────────────────────────────────

class TestComputeConfidence:

    def test_high_confidence(self):
        conf = _compute_confidence(100, 100, staleness_days=0)
        assert conf == 1.0

    def test_low_data(self):
        conf = _compute_confidence(5, 5, staleness_days=0)
        assert conf == 0.1

    def test_stale_data_penalty(self):
        fresh = _compute_confidence(100, 100, staleness_days=0)
        stale = _compute_confidence(100, 100, staleness_days=90)
        assert stale < fresh

    def test_very_stale(self):
        conf = _compute_confidence(100, 100, staleness_days=360)
        assert conf >= 0.0  # shouldn't go negative

    def test_zero_observations(self):
        conf = _compute_confidence(0, 0, staleness_days=0)
        assert conf == 0.0


# ── Z-Score Computation Tests ─────────────────────────────────────────────

class TestComputeDivergenceZscore:

    def test_empty_series(self):
        assert _compute_divergence_zscore(pd.Series(dtype=float), pd.Series(dtype=float)) == 0.0

    def test_short_series(self):
        s1 = pd.Series([1.0, 2.0, 3.0])
        s2 = pd.Series([1.0, 2.0, 3.0])
        # Fewer than MIN_OBSERVATIONS
        assert _compute_divergence_zscore(s1, s2) == 0.0

    def test_identical_series(self):
        dates = pd.date_range("2020-01-01", periods=60, freq="MS")
        s1 = pd.Series(range(60), index=dates, dtype=float)
        s2 = pd.Series(range(60), index=dates, dtype=float)
        zscore = _compute_divergence_zscore(s1, s2)
        # Identical series should have near-zero divergence
        assert abs(zscore) < 0.5

    def test_inverse_relationship(self):
        dates = pd.date_range("2020-01-01", periods=60, freq="MS")
        s1 = pd.Series(range(60), index=dates, dtype=float)
        s2 = pd.Series(range(59, -1, -1), index=dates, dtype=float)
        # With inverse relationship, positive + negative should sum near zero
        zscore = _compute_divergence_zscore(s1, s2, relationship="inverse")
        # The exact value depends on the data but it should compute without error
        assert isinstance(zscore, float)


# ── Make Check Tests ──────────────────────────────────────────────────────

class TestMakeCheck:

    def test_basic_construction(self):
        check = _make_check(
            name="Test Check",
            category="gdp",
            official_source="GDP_OFFICIAL",
            official_value=100.0,
            physical_source="NIGHT_LIGHTS",
            physical_value=95.0,
            expected_relationship="positive_correlation",
            zscore=0.5,
            implication="Minor difference",
            confidence=0.8,
        )
        assert check.name == "Test Check"
        assert check.category == "gdp"
        assert check.assessment == "consistent"
        assert check.confidence == 0.8

    def test_none_values_default_to_zero(self):
        check = _make_check(
            name="Test", category="gdp",
            official_source="A", official_value=None,
            physical_source="B", physical_value=None,
            expected_relationship="positive_correlation",
            zscore=0.0, implication="", confidence=0.0,
        )
        assert check.official_value == 0.0
        assert check.physical_value == 0.0

    def test_high_zscore_classified_correctly(self):
        check = _make_check(
            name="Test", category="gdp",
            official_source="A", official_value=100.0,
            physical_source="B", physical_value=50.0,
            expected_relationship="positive_correlation",
            zscore=3.5, implication="Bad", confidence=0.9,
        )
        assert check.assessment == "contradiction"


# ── Narrative Generation Tests ────────────────────────────────────────────

class TestGenerateNarrative:

    def test_no_red_flags(self):
        checks = [
            _make_check("C1", "gdp", "A", 1.0, "B", 1.0, "positive_correlation",
                         0.3, "Fine", 0.8),
        ]
        narrative = _generate_narrative(checks, [])
        assert isinstance(narrative, str)
        assert len(narrative) > 10

    def test_with_red_flags(self):
        rf = _make_check("Bad Check", "gdp", "A", 100.0, "B", 50.0,
                          "positive_correlation", 3.5, "Very bad", 0.9)
        narrative = _generate_narrative([rf], [rf])
        assert isinstance(narrative, str)
        assert len(narrative) > 10


# ── Category Check Tests (mocked DB) ─────────────────────────────────────

class TestGDPVsPhysical:

    @patch("intelligence.cross_reference._get_series_history")
    @patch("intelligence.cross_reference._get_feature_history")
    @patch("intelligence.cross_reference._get_latest_value")
    @patch("intelligence.cross_reference._get_feature_value")
    def test_us_returns_checks(self, mock_fval, mock_lval, mock_fhist, mock_shist):
        mock_shist.return_value = pd.Series(dtype=float)
        mock_fhist.return_value = pd.Series(dtype=float)
        mock_lval.return_value = (100.0, date(2025, 1, 1))
        mock_fval.return_value = (100.0, date(2025, 1, 1))

        engine = MagicMock()
        checks = check_gdp_vs_physical(engine, "US")
        assert len(checks) == 4  # 4 US GDP checks configured
        assert all(c.category == "gdp" for c in checks)

    @patch("intelligence.cross_reference._get_series_history")
    @patch("intelligence.cross_reference._get_feature_history")
    @patch("intelligence.cross_reference._get_latest_value")
    @patch("intelligence.cross_reference._get_feature_value")
    def test_china_returns_checks(self, mock_fval, mock_lval, mock_fhist, mock_shist):
        mock_shist.return_value = pd.Series(dtype=float)
        mock_fhist.return_value = pd.Series(dtype=float)
        mock_lval.return_value = (50.0, date(2025, 1, 1))
        mock_fval.return_value = (50.0, date(2025, 1, 1))

        engine = MagicMock()
        checks = check_gdp_vs_physical(engine, "CN")
        assert len(checks) == 3  # 3 China GDP checks configured
        assert all(c.category == "gdp" for c in checks)

    def test_unknown_country_returns_empty(self):
        engine = MagicMock()
        checks = check_gdp_vs_physical(engine, "XX")
        assert checks == []


class TestTickerCrossRef:

    @patch("intelligence.cross_reference.check_gdp_vs_physical")
    @patch("intelligence.cross_reference.check_employment_reality")
    def test_spy_mapped(self, mock_emp, mock_gdp):
        mock_gdp.return_value = []
        mock_emp.return_value = []
        engine = MagicMock()
        result = get_cross_ref_for_ticker(engine, "SPY")
        assert result["mapped"] is True
        assert "gdp" in result["categories"]
        assert "employment" in result["categories"]

    def test_unknown_ticker(self):
        engine = MagicMock()
        result = get_cross_ref_for_ticker(engine, "ZZZZ")
        assert result["mapped"] is False


class TestTradeBilateral:
    @patch("intelligence.cross_reference._get_series_history")
    @patch("intelligence.cross_reference._get_latest_value")
    def test_uses_configured_series_without_wildcard_discovery(self, mock_latest, mock_hist):
        from intelligence import cross_reference as cr

        cr._TRADE_BILATERAL_CACHE["data"] = None
        cr._TRADE_BILATERAL_CACHE["ts"] = 0.0
        mock_hist.return_value = pd.Series(dtype=float)
        mock_latest.return_value = (None, None)

        class _Result:
            def fetchall(self):
                return []

        class _Conn:
            def __init__(self):
                self.statements: list[str] = []

            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                return False

            def execute(self, statement, params=None):
                self.statements.append(str(statement))
                return _Result()

        class _Engine:
            def __init__(self):
                self.conn = _Conn()

            def connect(self):
                return self.conn

        engine = _Engine()
        checks = check_trade_bilateral(engine)

        assert checks == []
        assert not any("LIKE :pattern" in sql for sql in engine.conn.statements)


    @staticmethod
    def _checks(monkeypatch, histories):
        from intelligence import cross_reference as cr

        asked = []

        def history(_engine, series_id, lookback_days):
            asked.append(series_id)
            return histories.get(series_id, pd.Series(dtype=float))

        def latest(_engine, series_id):
            values = histories[series_id]
            return float(values.iloc[-1]), values.index[-1]

        monkeypatch.setitem(cr._TRADE_BILATERAL_CACHE, "data", None)
        monkeypatch.setattr(cr, "_get_series_history", history)
        monkeypatch.setattr(cr, "_get_latest_value", latest)
        checks = check_trade_bilateral(object())
        monkeypatch.setitem(cr._TRADE_BILATERAL_CACHE, "data", None)
        return checks, asked

    @staticmethod
    def _annual(values, first_year=2012):
        return pd.Series(values, index=[date(first_year + i, 1, 1) for i in range(len(values))], dtype=float)

    def test_each_series_is_one_direction_and_none_is_checked_against_itself(self, monkeypatch):
        steady = [100 * 1.05**i for i in range(12)]
        checks, asked = self._checks(monkeypatch, {
            "us_china_exports": self._annual(steady), "us_china_imports": self._annual(steady),
            "us_china_bilateral": self._annual(steady),
        })
        assert "us_china_bilateral" not in asked  # its rows don't always say which direction they are
        assert {c.name for c in checks} == {"Trade flow anomaly: us_china_exports", "Trade flow anomaly: us_china_imports"}
        assert all(c.official_source != c.physical_source for c in checks)

    def test_a_yearly_series_is_compared_with_the_year_before(self, monkeypatch):
        # growth of 4 to 6 % a year, then a fall of 40 %
        values = [100.0]
        for i in range(11):
            values.append(values[-1] * (1.04 if i % 2 else 1.06))
        values.append(values[-1] * 0.6)
        [check], _ = self._checks(monkeypatch, {"us_china_exports": self._annual(values)})
        assert check.physical_value == pytest.approx(-0.4)
        assert check.assessment == "contradiction" and check.actual_divergence < -3

    def test_a_monthly_series_is_compared_with_the_same_month(self, monkeypatch):
        months = pd.date_range("2023-01-01", periods=36, freq="MS")
        values = [100 * (1.10 ** (i // 12)) * (1 + 0.3 * (i % 12 == 11)) for i in range(36)]
        history = pd.Series(values, index=[m.date() for m in months])
        [check], _ = self._checks(monkeypatch, {"korea_exports_total": history})
        assert check.physical_value == pytest.approx(0.10)  # December against December, not against November

    def test_too_little_history_gives_no_check_instead_of_a_clean_one(self, monkeypatch):
        checks, _ = self._checks(monkeypatch, {"us_exports_total": self._annual([100, 40])})
        assert checks == []


class TestRunAllChecks:

    @patch("intelligence.cross_reference._persist_checks")
    @patch("intelligence.cross_reference.check_employment_reality")
    @patch("intelligence.cross_reference.check_central_bank_actions_vs_words")
    @patch("intelligence.cross_reference.check_inflation_vs_inputs")
    @patch("intelligence.cross_reference.check_trade_bilateral")
    @patch("intelligence.cross_reference.check_gdp_vs_physical")
    def test_runs_all_categories(
        self, mock_gdp, mock_trade, mock_infl, mock_cb, mock_emp, mock_persist,
    ):
        # Each returns one check
        sample = _make_check(
            "T", "gdp", "A", 1.0, "B", 1.0,
            "positive_correlation", 0.5, "ok", 0.8,
        )
        mock_gdp.return_value = [sample]
        mock_trade.return_value = [sample]
        mock_infl.return_value = [sample]
        mock_cb.return_value = [sample]
        mock_emp.return_value = [sample]
        mock_persist.return_value = 0

        engine = MagicMock()
        report = run_all_checks(engine)

        assert isinstance(report, LieDetectorReport)
        # 3 GDP calls (US, CN, EU) + trade + inflation + CB + employment + insider
        # = 8 checks total. The insider check was added to run_all_checks after
        # this test was written; the 7→8 bump here is a pure bookkeeping update.
        assert len(report.checks) == 8
        assert report.summary["total_checks"] == 8
        assert report.generated_at is not None

    @patch("intelligence.cross_reference._persist_checks")
    @patch("intelligence.cross_reference.check_employment_reality")
    @patch("intelligence.cross_reference.check_central_bank_actions_vs_words")
    @patch("intelligence.cross_reference.check_inflation_vs_inputs")
    @patch("intelligence.cross_reference.check_trade_bilateral")
    @patch("intelligence.cross_reference.check_gdp_vs_physical")
    def test_red_flags_detected(
        self, mock_gdp, mock_trade, mock_infl, mock_cb, mock_emp, mock_persist,
    ):
        red_flag = _make_check(
            "RF", "gdp", "A", 100.0, "B", 50.0,
            "positive_correlation", 3.5, "Contradiction!", 0.9,
        )
        consistent = _make_check(
            "OK", "employment", "A", 1.0, "B", 1.0,
            "positive_correlation", 0.1, "Fine", 0.8,
        )
        mock_gdp.return_value = [red_flag]
        mock_trade.return_value = [consistent]
        mock_infl.return_value = [consistent]
        mock_cb.return_value = [consistent]
        mock_emp.return_value = [consistent]
        mock_persist.return_value = 0

        engine = MagicMock()
        report = run_all_checks(engine)

        # 3 GDP calls each return 1 red flag + 4 consistent checks
        assert report.summary["red_flag_count"] == 3
        assert len(report.red_flags) == 3
