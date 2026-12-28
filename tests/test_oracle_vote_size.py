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
    ({"z_score": 10**400, "value": 0.4}, 0.4),    # too large for a float: not usable
    ({"z_score": None, "value": 10**400}, 0.0),
    ({"strength": -0.8, "z_score": 2.0}, -0.8),   # a stated strength is taken as given
    ({"strength": None, "z_score": 2.0}, 2.0),
    ({"strength": float("nan"), "z_score": 2.0}, 0.0),  # unusable: no vote, no fallback
    ({"strength": float("inf"), "z_score": 2.0}, 0.0),
    ({"strength": 10**400, "z_score": 2.0}, 0.0),
    ({"strength": "strong", "z_score": 2.0}, 0.0),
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


def test_changing_only_the_unit_changes_nothing_when_there_is_a_z_score():
    def vote(scale):
        return SignalAggregator().aggregate([
            _row("feature:trend", "bullish", 1.2 * scale, 0.6),
            _row("feature:vol", "bearish", 31.0, 2.5),
        ], WeightConfig(), AS_OF)

    assert vote(1.0) == vote(1000.0)


def test_an_explicit_strength_is_kept():
    row = {**_row("x", "bullish", 9.0, 9.0), "strength": 0.8}
    assert SignalAggregator().aggregate([row], WeightConfig(), AS_OF).strength == 0.8


def _aggregate(*rows):
    return SignalAggregator().aggregate(list(rows), WeightConfig(), AS_OF)


WEAK_BULL = _row("feature:trend", "bullish", 1.0, 0.6, confidence=0.6)


@pytest.mark.parametrize("silent", [
    _row("feature:vol", "bullish", 31.0, 0.0, confidence=1.0),          # same side, no size
    _row("feature:vol", "bearish", 31.0, 0.0, confidence=1.0),          # other side, no size
    _row("feature:value", "neutral", 31.0, 3.0, confidence=1.0),        # extreme, but no side
    {**_row("x", "bearish", 9.0, 9.0, confidence=1.0), "strength": float("nan")},
], ids=["zero_aligned", "zero_opposed", "neutral", "invalid_strength"])
def test_rows_that_cast_no_vote_cannot_make_a_head_surer(silent):
    alone = _aggregate(WEAK_BULL)
    vote = _aggregate(WEAK_BULL, *[dict(silent) for _ in range(9)])
    assert alone.confidence == 0.6
    assert vote.direction == "bullish"
    assert vote.confidence == pytest.approx((0.6 + 9 * 0.5) / 10)       # was 0.96
    assert (vote.bullish_count, vote.bearish_count, vote.neutral_count) == (1, 0, 9)
    assert vote.coherence == 1.0                                        # zero_opposed was 0.9
    assert vote.signal_count == 10                                      # still coverage
    assert vote.strength == pytest.approx(0.06)


def test_only_rows_without_size_is_no_vote():
    vote = _aggregate(_row("a", "bullish", 5.0, 0.0, 1.0), _row("b", "bearish", 5.0, 0.0, 1.0))
    assert (vote.direction, vote.strength, vote.coherence) == ("neutral", 0.0, 0.0)
    assert vote.confidence == 0.5                                       # no edge; was 1.0
    assert (vote.signal_count, vote.neutral_count) == (2, 2)


def test_two_real_opposing_votes_are_unchanged():
    vote = _aggregate(_row("a", "bullish", 5.0, 2.0, 0.8), _row("b", "bearish", 5.0, 1.0, 0.6))
    assert (vote.direction, vote.strength, vote.confidence) == ("bullish", 0.5, 0.7)
    assert vote.coherence == 0.5


def test_one_oversized_number_does_not_drop_the_other_rows():
    signals = _forecast_signals([_row("x", "bullish", 10**400, None), WEAK_BULL])
    assert [s.z_score for s in signals] == [0.0, 0.6]                   # was [] (OverflowError)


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
