"""Direct tests for GRID market physics verifier checks."""

from __future__ import annotations

import sys
from datetime import date, datetime, timedelta, timezone
from types import ModuleType
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from physics.verify import MarketPhysicsVerifier, VerificationResult
from store.journal_qualification import NON_PROVISIONAL_JOURNAL_PREDICATE


AS_OF = date(2024, 6, 30)


def _sql_result(
    *, rows: list[tuple[object, ...]] | None = None, scalar: object | None = None
) -> MagicMock:
    result = MagicMock()
    result.fetchall.return_value = rows or []
    result.scalar.return_value = scalar
    return result


def _queue_sql_results(mock_engine: MagicMock, *results: MagicMock) -> MagicMock:
    conn = mock_engine.connect.return_value.__enter__.return_value
    conn.execute.side_effect = list(results)
    return conn


def _set_feature_registry_rows(
    mock_engine: MagicMock, rows: list[tuple[object, ...]]
) -> None:
    conn = mock_engine.connect.return_value.__enter__.return_value
    conn.execute.return_value = _sql_result(rows=rows)


def _install_fake_adfuller(
    monkeypatch: pytest.MonkeyPatch, adfuller: object
) -> None:
    statsmodels_module = ModuleType("statsmodels")
    tsa_module = ModuleType("statsmodels.tsa")
    stattools_module = ModuleType("statsmodels.tsa.stattools")
    stattools_module.adfuller = adfuller
    tsa_module.stattools = stattools_module
    statsmodels_module.tsa = tsa_module

    monkeypatch.setitem(sys.modules, "statsmodels", statsmodels_module)
    monkeypatch.setitem(sys.modules, "statsmodels.tsa", tsa_module)
    monkeypatch.setitem(sys.modules, "statsmodels.tsa.stattools", stattools_module)


def test_dimensional_consistency_passes_clean_feature_values(
    mock_engine: MagicMock, mock_pit_store: MagicMock
) -> None:
    verifier = MarketPhysicsVerifier(mock_engine, mock_pit_store)
    _set_feature_registry_rows(
        mock_engine,
        [
            ("macro_zscore", "macro", "ZSCORE", None),
            ("sentiment_rank", "sentiment", "RANK", None),
            ("fed_funds_rate", "rates", None, None),
        ],
    )
    values = {
        "macro_zscore": 1.25,
        "sentiment_rank": 0.72,
        "fed_funds_rate": 5.25,
    }

    with patch.object(
        verifier,
        "_get_latest_value",
        side_effect=lambda feature_name, _as_of_date: values[feature_name],
    ), patch.object(verifier, "_get_latest_zscore", return_value=values["macro_zscore"]):
        result = verifier.check_dimensional_consistency(AS_OF)

    assert result.check_name == "dimensional_consistency"
    assert result.passed is True
    assert result.score == 1.0
    assert result.details == {
        "total_features_checked": 3,
        "issues_found": 0,
    }
    assert result.warnings == []


def test_dimensional_consistency_reports_normalization_and_convention_warnings(
    mock_engine: MagicMock, mock_pit_store: MagicMock
) -> None:
    verifier = MarketPhysicsVerifier(mock_engine, mock_pit_store)
    _set_feature_registry_rows(
        mock_engine,
        [
            ("extreme_macro_zscore", "macro", "ZSCORE", None),
            ("bad_sentiment_rank", "sentiment", "RANK", None),
            ("ten_year_rate", "rates", None, None),
            ("tiny_credit_spread", "spreads", None, None),
        ],
    )
    values = {
        "extreme_macro_zscore": 7.5,
        "bad_sentiment_rank": 1.2,
        "ten_year_rate": 125.0,
        "tiny_credit_spread": 0.25,
    }

    with patch.object(
        verifier,
        "_get_latest_value",
        side_effect=lambda feature_name, _as_of_date: values[feature_name],
    ), patch.object(verifier, "_get_latest_zscore", return_value=values["extreme_macro_zscore"]):
        result = verifier.check_dimensional_consistency(AS_OF)

    assert result.check_name == "dimensional_consistency"
    assert result.passed is False
    assert result.score == 0.0
    assert result.details == {
        "total_features_checked": 4,
        "issues_found": 5,
    }
    assert len(result.warnings) == 5
    assert any("z-score=7.50" in warning for warning in result.warnings)
    assert any("rank=1.2000" in warning for warning in result.warnings)
    assert any("basis points" in warning for warning in result.warnings)
    assert any("tiny_credit_spread" in warning for warning in result.warnings)


def test_regime_boundaries_passes_persistent_ordered_transitions(
    mock_engine: MagicMock, mock_pit_store: MagicMock
) -> None:
    verifier = MarketPhysicsVerifier(mock_engine, mock_pit_store)
    regimes = ["GROWTH"] * 10 + ["NEUTRAL"] * 10 + ["FRAGILE"] * 10 + ["CRISIS"] * 10
    rows = [
        (AS_OF - timedelta(days=len(regimes) - index), regime, 0.9)
        for index, regime in enumerate(regimes)
    ]
    _queue_sql_results(
        mock_engine,
        _sql_result(scalar=True),
        _sql_result(rows=rows),
    )

    result = verifier.check_regime_boundaries(AS_OF)

    assert result.check_name == "regime_boundaries"
    assert result.passed is True
    assert result.score == 1.0
    assert result.details["regime_count"] == 40
    assert result.details["direct_jumps"] == 0
    assert result.details["avg_persistence_days"] == 10.0
    assert result.details["low_confidence_pct"] == 0.0
    assert set(result.details["unique_regimes"]) == {
        "GROWTH",
        "NEUTRAL",
        "FRAGILE",
        "CRISIS",
    }
    assert result.warnings == []


def test_regime_boundaries_flags_direct_jumps_low_persistence_and_confidence(
    mock_engine: MagicMock, mock_pit_store: MagicMock
) -> None:
    verifier = MarketPhysicsVerifier(mock_engine, mock_pit_store)
    regimes = ["GROWTH", "CRISIS", "GROWTH", "CRISIS", "GROWTH", "CRISIS"]
    rows = [
        (AS_OF - timedelta(days=len(regimes) - index), regime, 0.4)
        for index, regime in enumerate(regimes)
    ]
    _queue_sql_results(
        mock_engine,
        _sql_result(scalar=True),
        _sql_result(rows=rows),
    )

    result = verifier.check_regime_boundaries(AS_OF)

    assert result.check_name == "regime_boundaries"
    assert result.passed is False
    assert result.score == 0.0
    assert result.details["regime_count"] == 6
    assert result.details["direct_jumps"] == 5
    assert result.details["avg_persistence_days"] == 1.0
    assert result.details["low_confidence_pct"] == 100.0
    assert sum(
        "Direct regime jump" in warning for warning in result.warnings
    ) == 5
    assert any("Low regime persistence" in warning for warning in result.warnings)
    assert any("confidence < 50%" in warning for warning in result.warnings)


def test_stationarity_passes_when_all_tested_features_are_stationary(
    monkeypatch: pytest.MonkeyPatch,
    mock_engine: MagicMock,
    mock_pit_store: MagicMock,
) -> None:
    verifier = MarketPhysicsVerifier(mock_engine, mock_pit_store)
    rows = [
        (1, "feature_one", "ZSCORE"),
        (2, "feature_two", "RANK"),
        (3, "feature_three", "LEVEL"),
    ]
    _set_feature_registry_rows(mock_engine, rows)
    mock_pit_store.get_feature_matrix.return_value = pd.DataFrame(
        {
            1: range(40),
            2: range(100, 140),
            3: range(200, 240),
        }
    )

    _install_fake_adfuller(
        monkeypatch,
        lambda _series, autolag: (None, 0.01),
    )

    result = verifier.check_stationarity(AS_OF)

    assert result.check_name == "stationarity"
    assert result.passed is True
    assert result.score == 1.0
    assert result.details == {
        "tested": 3,
        "stationary": 3,
        "non_stationary": 0,
    }
    assert result.warnings == []


def test_stationarity_fails_when_too_many_features_are_non_stationary(
    monkeypatch: pytest.MonkeyPatch,
    mock_engine: MagicMock,
    mock_pit_store: MagicMock,
) -> None:
    verifier = MarketPhysicsVerifier(mock_engine, mock_pit_store)
    rows = [
        (1, "feature_one", "LEVEL"),
        (2, "feature_two", "LEVEL"),
        (3, "feature_three", "LEVEL"),
        (4, "feature_four", "ZSCORE"),
        (5, "feature_five", "RANK"),
    ]
    _set_feature_registry_rows(mock_engine, rows)
    mock_pit_store.get_feature_matrix.return_value = pd.DataFrame(
        {
            feature_id: range(feature_id * 100, feature_id * 100 + 40)
            for feature_id in range(1, 6)
        }
    )
    p_values = iter([0.2, 0.5, 0.8, 0.01, 0.02])

    def fake_adfuller(_series: pd.Series, autolag: str) -> tuple[None, float]:
        assert autolag == "AIC"
        return None, next(p_values)

    _install_fake_adfuller(monkeypatch, fake_adfuller)

    result = verifier.check_stationarity(AS_OF)

    assert result.check_name == "stationarity"
    assert result.passed is False
    assert result.score == pytest.approx(0.4)
    assert result.details == {
        "tested": 5,
        "stationary": 2,
        "non_stationary": 3,
    }
    assert len(result.warnings) == 3
    assert result.warnings[0].startswith("feature_one: ADF p=0.2000")
    assert all("Consider differencing" in warning for warning in result.warnings)


def test_stationarity_warning_names_the_feature_that_failed(
    monkeypatch: pytest.MonkeyPatch,
    mock_engine: MagicMock,
    mock_pit_store: MagicMock,
) -> None:
    """The PIT pivot has no column for a feature with no rows in the window.

    Feature 1 is registered but empty, so the matrix starts at feature 2. The
    warning must still name feature 2, not whichever feature sits first in the
    registry.
    """
    verifier = MarketPhysicsVerifier(mock_engine, mock_pit_store)
    _set_feature_registry_rows(
        mock_engine,
        [(1, "no_data", "RAW"), (2, "trending", "RANK"), (3, "stationary", "ZSCORE")],
    )
    mock_pit_store.get_feature_matrix.return_value = pd.DataFrame(
        {2: range(40), 3: range(100, 140)}
    )
    p_values = iter([0.9, 0.01])
    _install_fake_adfuller(monkeypatch, lambda _series, autolag: (None, next(p_values)))

    result = verifier.check_stationarity(AS_OF)

    assert result.details["non_stationary"] == 1
    assert len(result.warnings) == 1
    assert result.warnings[0].startswith("trending: ADF p=0.9000")
    assert "normalization=RANK" in result.warnings[0]


# ── _get_latest_value: what was known on the as-of date ──────────────────


@pytest.fixture
def series_engine():
    """In-memory tables holding one feature, ``vix_spot`` (id 7)."""
    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE feature_registry (id INTEGER PRIMARY KEY, name TEXT)"))
        conn.execute(text(
            "CREATE TABLE resolved_series (feature_id INTEGER, obs_date TEXT, "
            "release_date TEXT, vintage_date TEXT, value REAL)"
        ))
        conn.execute(text(
            "CREATE TABLE resolved_series_retractions (feature_id INTEGER, obs_date TEXT, "
            "vintage_date TEXT, retracted_at TEXT)"
        ))
        conn.execute(text("INSERT INTO feature_registry VALUES (7, 'vix_spot')"))
    return engine


def _store(engine, obs: date, value: float, *, released: date, vintage: date) -> None:
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO resolved_series VALUES (7, :o, :r, :v, :val)"),
            {"o": obs.isoformat(), "r": released.isoformat(), "v": vintage.isoformat(), "val": value},
        )


def test_latest_value_ignores_an_observation_released_after_the_as_of_date(
    series_engine, mock_pit_store: MagicMock
) -> None:
    """A June figure published in July was not known on 30 June, whatever its vintage says."""
    _store(series_engine, date(2024, 5, 31), 15.0, released=date(2024, 6, 3), vintage=date(2024, 6, 3))
    _store(series_engine, date(2024, 6, 28), 99.0, released=date(2024, 7, 2), vintage=date(2024, 6, 28))
    verifier = MarketPhysicsVerifier(series_engine, mock_pit_store)

    assert verifier._get_latest_value("vix_spot", AS_OF) == 15.0
    assert verifier._get_latest_value("vix_spot", date(2024, 7, 2)) == 99.0


def test_latest_value_uses_the_revision_known_on_the_as_of_date(
    series_engine, mock_pit_store: MagicMock
) -> None:
    """A later vintage keeps its first release date, so only vintage_date shows it is new."""
    obs = date(2024, 6, 28)
    _store(series_engine, obs, 12.0, released=obs, vintage=obs)
    _store(series_engine, obs, 21.0, released=obs, vintage=date(2024, 8, 1))
    verifier = MarketPhysicsVerifier(series_engine, mock_pit_store)

    assert verifier._get_latest_value("vix_spot", AS_OF) == 12.0
    assert verifier._get_latest_value("vix_spot", date(2024, 8, 1)) == 21.0


def test_latest_value_drops_a_retracted_vintage_from_its_retraction_day_on(
    series_engine, mock_pit_store: MagicMock
) -> None:
    good, bad = date(2024, 6, 27), date(2024, 6, 28)
    _store(series_engine, good, 13.0, released=good, vintage=good)
    _store(series_engine, bad, 900.0, released=bad, vintage=bad)
    with series_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO resolved_series_retractions VALUES (7, :o, :o, :at)"),
            {"o": bad.isoformat(), "at": str(datetime(2024, 7, 5, 12, tzinfo=timezone.utc))},
        )
    verifier = MarketPhysicsVerifier(series_engine, mock_pit_store)

    assert verifier._get_latest_value("vix_spot", AS_OF) == 900.0
    assert verifier._get_latest_value("vix_spot", date(2024, 7, 5)) == 13.0


# ── checks that only had no-data tests ───────────────────────────────────


@pytest.mark.parametrize(
    ("bond_flow", "passes", "imbalance_pct"),
    [(-100.0, True, 0.0), (-80.0, True, 11.11), (-60.0, False, 25.0), (100.0, False, 100.0)],
)
def test_conservation_nets_the_latest_signed_flow_of_each_feature(
    mock_engine: MagicMock,
    mock_pit_store: MagicMock,
    bond_flow: float,
    passes: bool,
    imbalance_pct: float,
) -> None:
    """Inflows offset outflows, and an old observation is not added in."""
    _set_feature_registry_rows(mock_engine, [(1, "equity_flow"), (2, "bond_flow")])
    mock_pit_store.get_pit.return_value = pd.DataFrame(
        {
            "feature_id": [1, 1, 2],
            "obs_date": [date(2024, 6, 28), date(2024, 6, 1), date(2024, 6, 28)],
            "value": [100.0, 5_000.0, bond_flow],
        }
    )

    result = MarketPhysicsVerifier(mock_engine, mock_pit_store).check_conservation(AS_OF)

    assert result.passed is passes
    assert result.details["net_flow_sum"] == 100.0 + bond_flow
    assert result.details["imbalance_pct"] == pytest.approx(imbalance_pct, abs=0.01)
    assert bool(result.warnings) is not passes
    assert mock_pit_store.get_pit.call_args.args == ([1, 2], AS_OF)


_PLAUSIBLE = {
    "yld_curve_2s10s": 0.4,
    "vix_spot": 18.0,
    "fed_funds_rate": 0.0,
    "copper": 4.2,
    "gold_full": 2_300.0,
    "sp500_full": 5_400.0,
}


@pytest.mark.parametrize(
    ("override", "cases_passed", "warning"),
    [
        ({}, 5, None),
        ({"yld_curve_2s10s": -1.1}, 5, None),  # an inverted curve is real, not bad data
        ({"yld_curve_2s10s": -6.0}, 4, "extreme inversion"),
        ({"vix_spot": 90.0}, 5, None),  # a crisis print is real
        ({"vix_spot": -3.0}, 4, "VIX=-3.0"),
        ({"fed_funds_rate": -2.0}, 4, "significantly negative"),
        ({"gold_full": -1.0}, 4, "Non-positive prices"),
        ({"sp500_full": 0.0}, 4, "not physical"),
    ],
)
def test_limiting_cases_separate_extreme_markets_from_impossible_values(
    mock_engine: MagicMock,
    mock_pit_store: MagicMock,
    override: dict[str, float],
    cases_passed: int,
    warning: str | None,
) -> None:
    verifier = MarketPhysicsVerifier(mock_engine, mock_pit_store)
    values = {**_PLAUSIBLE, **override}

    with patch.object(verifier, "_get_latest_value", side_effect=lambda name, _d: values[name]):
        result = verifier.check_limiting_cases(AS_OF)

    assert result.details["cases_tested"] == 5
    assert result.details["cases_passed"] == cases_passed
    if warning is None:
        assert result.warnings == []
    else:
        assert len(result.warnings) == 1
        assert warning in result.warnings[0]


@pytest.mark.parametrize(
    ("lag_days", "last", "issues"),
    [
        (0, 5_402.0, 0),  # a level far above 6 is normal
        (0, 9_000.0, 1),
        (21, 7_500.0, 1),  # only the change is extreme: the level's z-score is under 6
    ],
)
def test_zscore_feature_is_judged_on_its_zscore_not_its_stored_level(
    mock_engine: MagicMock, mock_pit_store: MagicMock, lag_days: int, last: float, issues: int
) -> None:
    days = [AS_OF - timedelta(days=n) for n in range(300, 0, -1)]
    step = 10.0 if lag_days else 0.0
    level = [5_400.0 + step * n + n % 5 for n in range(299)]
    mock_pit_store.get_pit.return_value = pd.DataFrame(
        {"feature_id": 1, "obs_date": days, "value": [*level, last + step * 299]}
    )

    def execute(statement: object, *_args: object) -> MagicMock:
        result = _sql_result(rows=[("index_level", "equity", "ZSCORE", None)])
        result.fetchone.return_value = (
            ("ZSCORE", lag_days) if "lag_days" in str(statement) else (1,)
        )
        return result

    conn = mock_engine.connect.return_value.__enter__.return_value
    conn.execute.side_effect = execute
    verifier = MarketPhysicsVerifier(mock_engine, mock_pit_store)
    with patch.object(verifier, "_get_latest_value", return_value=last):
        result = verifier.check_dimensional_consistency(AS_OF)

    assert result.details["issues_found"] == issues


def test_regime_check_reads_the_journal_without_provisional_rows(
    mock_engine: MagicMock, mock_pit_store: MagicMock
) -> None:
    conn = _queue_sql_results(
        mock_engine, _sql_result(scalar=True), _sql_result(rows=[(AS_OF, "GROWTH", 0.9)])
    )
    MarketPhysicsVerifier(mock_engine, mock_pit_store).check_regime_boundaries(AS_OF)

    assert NON_PROVISIONAL_JOURNAL_PREDICATE in str(conn.execute.call_args_list[1].args[0])


def test_summary_leaves_a_skipped_check_out_of_the_score(
    mock_engine: MagicMock, mock_pit_store: MagicMock
) -> None:
    """No registered net flows: conservation used to add a perfect 1.0."""
    _set_feature_registry_rows(mock_engine, [])
    verifier = MarketPhysicsVerifier(mock_engine, mock_pit_store)
    others = [
        name for name in dir(verifier)
        if name.startswith("check_") and name != "check_conservation"
    ]
    for name in others:
        setattr(verifier, name, lambda _d, n=name: VerificationResult(n, True, 0.5, {}, []))

    summary = verifier.verify_all(AS_OF)["_summary"]

    assert summary["skipped"] == 1
    assert summary["passed"] == len(others) and summary["failed"] == 0
    assert summary["avg_score"] == 0.5


def test_every_check_without_data_is_skipped_not_passed(
    mock_engine: MagicMock, mock_pit_store: MagicMock
) -> None:
    conn = mock_engine.connect.return_value.__enter__.return_value
    conn.execute.return_value = _sql_result(rows=[], scalar=0)
    conn.execute.return_value.fetchone.return_value = None
    mock_pit_store.get_pit.return_value = pd.DataFrame(columns=["feature_id", "obs_date", "value"])

    results = MarketPhysicsVerifier(mock_engine, mock_pit_store).verify_all(AS_OF)

    summary = results["_summary"]
    assert summary["skipped"] == summary["total_checks"]
    assert (summary["passed"], summary["failed"], summary["avg_score"]) == (0, 0, 0.0)


def test_registered_features_without_observations_are_skipped(
    mock_engine: MagicMock, mock_pit_store: MagicMock
) -> None:
    verifier = MarketPhysicsVerifier(mock_engine, mock_pit_store)
    _set_feature_registry_rows(
        mock_engine, [("a", "macro", "ZSCORE", None), ("b", "sentiment", "RANK", None)]
    )
    with patch.object(verifier, "_get_latest_value", return_value=None), patch.object(
        verifier, "_get_latest_zscore", return_value=None
    ):
        assert verifier.check_dimensional_consistency(AS_OF).details["skipped"] is True

    # Too few rows for a stationarity test is no test either.
    _set_feature_registry_rows(mock_engine, [(1, "a", "RAW")])
    mock_pit_store.get_feature_matrix.return_value = pd.DataFrame({1: [1.0, 2.0, 3.0]})
    assert verifier.check_stationarity(AS_OF).details["skipped"] is True
