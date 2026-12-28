"""One scale for every registry signal's vote (``oracle/vote_size.py``).

Both readers used to add raw values: the aggregator always, the forecast path
when a row had no z-score. Each case below names the wrong answer it gave.
"""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from oracle.engine import OracleEngine
from oracle.signal_aggregator import SignalAggregator, WeightConfig
from oracle.vote_size import signed_vote_size

AS_OF = datetime(2026, 12, 28, 20, 0, tzinfo=timezone.utc)


def _row(source, direction, value, z_score, confidence=0.7):
    """A row with the fields ``ModelFactory.get_signals_for_model`` reads."""
    return {
        "source_module": source, "signal_type": "DIRECTIONAL", "ticker": None,
        "direction": direction, "value": value, "z_score": z_score,
        "confidence": confidence, "valid_from": AS_OF - timedelta(hours=1),
        "valid_until": AS_OF + timedelta(hours=3),
    }


@pytest.mark.parametrize("row,size", [
    ({"z_score": 1.8, "value": 5526.0}, 1.8),     # z-score wins over the raw unit
    ({"z_score": -2.4, "value": 17.0}, -2.4),
    ({"z_score": 0.0, "value": 5526.0}, 0.0),     # a measured zero is not "missing"
    ({"z_score": None, "value": 60.0}, 1.0),      # percent, dollars: one ordinary signal
    ({"z_score": None, "value": -7e12}, -1.0),
    ({"z_score": None, "value": -0.6}, -0.6),     # already on a -1..1 scale
    ({"value": 0.25}, 0.25),
    ({"z_score": float("nan"), "value": 0.4}, 0.4),
    ({"z_score": float("inf"), "value": float("nan")}, 0.0),
    ({"z_score": True, "value": "n/a"}, 0.0),
    ({}, 0.0),
])
def test_size(row, size):
    assert signed_vote_size(row) == size


def test_a_large_unit_no_longer_decides_a_head():
    """Two strong bearish readings against a weak bullish one quoted in thousands."""
    rows = [
        _row("feature:trend", "bullish", 5526.0, 0.6),
        _row("feature:vol", "bearish", 31.0, 2.5),
        _row("feature:momentum", "bearish", -0.04, -2.1),
    ]
    vote = SignalAggregator().aggregate(rows, WeightConfig(), AS_OF)
    assert vote.direction == "bearish"            # was bullish
    assert vote.strength == pytest.approx((2.5 + 2.1 - 0.6) / 3, abs=1e-4)


def test_changing_only_the_unit_changes_nothing():
    def vote(scale):
        return SignalAggregator().aggregate([
            _row("feature:trend", "bullish", 1.2 * scale, 0.6),
            _row("feature:vol", "bearish", 31.0, 2.5),
        ], WeightConfig(), AS_OF)

    assert vote(1.0) == vote(1000.0)


def test_an_explicit_strength_is_kept():
    row = {**_row("x", "bullish", 9.0, 9.0), "strength": 0.8}
    assert SignalAggregator().aggregate([row], WeightConfig(), AS_OF).strength == 0.8


def _forecast_signals(rows):
    engine = OracleEngine.__new__(OracleEngine)
    engine.engine = MagicMock()
    factory = MagicMock()
    factory.get_signals_for_model.return_value = rows
    with patch("oracle.model_factory.ModelFactory", return_value=factory):
        return engine._gather_signals_from_registry("SPY", SimpleNamespace(name="flow_momentum"))


def _mass(signals, side):
    """The sum ``_oracle_one_ticker`` compares to choose CALL or PUT."""
    return sum(abs(s.z_score * s.weight) for s in signals if s.direction == side)


def test_one_thesis_no_longer_decides_a_forecast():
    """``thesis_tracker`` states conviction in percent and has no z-score."""
    signals = _forecast_signals([
        _row("thesis_tracker", "bullish", 60.0, None, confidence=0.6),
        _row("feature:vol", "bearish", 31.0, 2.5, confidence=0.92),
        _row("feature:vol", "bearish", 24.0, 2.2, confidence=0.87),
    ])
    assert [s.z_score for s in signals] == [1.0, 2.5, 2.2]        # was 60.0 first
    assert _mass(signals, "bearish") > _mass(signals, "bullish")  # was a CALL


def test_a_zero_z_score_does_not_fall_back_to_the_raw_value():
    (signal,) = _forecast_signals([_row("feature:trend", "bullish", 5526.0, 0.0)])
    assert signal.z_score == 0.0                                  # was 5526.0


def test_both_readers_give_a_row_the_same_size():
    row = _row("thesis_tracker", "bearish", 45.0, None, confidence=0.45)
    (signal,) = _forecast_signals([row])
    vote = SignalAggregator().aggregate([row], WeightConfig(), AS_OF)
    assert vote.strength == abs(signal.z_score) == 1.0
