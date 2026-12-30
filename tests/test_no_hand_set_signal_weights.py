"""No hand-set per-signal multiplier sits in the vote or in conviction.

Until 2026-12-29 ``intelligence.signal_weight_overrides`` multiplied the
weight of seven signal families (equity 1.20, sentiment 1.15, rates 1.10,
commodity 1.10, vol 0.30, fx 0.40, news_intel 0.60) in two places: the
Oracle's per-model vote and the base term of aggregate conviction. The
numbers came from a 2026-05-13 count of who was right on losing trades only,
and a loss alone does not mark a signal wrong (GRID #1898). The owner chose
to drop them (D-cf54).

These pin that a signal votes with the weight it was gathered with, that the
conviction base is the documented ``shapley_weight * conviction_weight``, and
that no switch for the old table is left behind.

Offline: a bare engine with stubbed inputs, no database.
"""

from __future__ import annotations

import math
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from features.per_signal_brier import SignalScorecard
from intelligence import signal_provenance as sp
from oracle import engine as oe

NOW = datetime(2026, 12, 29, 16, 0, tzinfo=timezone.utc)
REPO = Path(__file__).resolve().parents[1]

# What the removed table held: (key, old multiplier).
FORMER_MULTIPLIERS = (
    ("equity", 1.20),
    ("sentiment", 1.15),
    ("rates", 1.10),
    ("commodity", 1.10),
    ("vol", 0.30),
    ("fx", 0.40),
    ("news_intel", 0.60),
)


def _oracle(signals: list[oe.Signal]) -> oe.OracleEngine:
    oracle = oe.OracleEngine.__new__(oe.OracleEngine)
    oracle.engine = MagicMock()
    oracle.models = [oe.OracleModel("voter", "1.0", "fixture", [])]
    oracle._get_flow_context = lambda ticker: {}
    oracle._get_entry_price_reference = lambda ticker: {"status": "measured", "price": 100.0}
    oracle._get_journal_feedback = lambda ticker: {}
    oracle._get_convergence_for_ticker = lambda ticker: []
    oracle._read_options_signal = lambda ticker: oe.OptionsSignalRead(None, False)
    oracle._cross_lens_anti_signals = lambda ticker, direction: []
    oracle._regulatory_anti_signals = lambda ticker, direction="CALL": []
    oracle._get_realized_daily_vol = lambda ticker, as_of, window=20: 0.01
    oracle._gather_signals_from_registry = lambda ticker, model: list(signals)
    oracle._gather_signals = lambda ticker, fams, options_read=None: []
    return oracle


def _signal(name: str, family: str, direction: str, weight: float = 1.0) -> oe.Signal:
    z = 1.0 if direction == "bullish" else -1.0
    return oe.Signal(name, family, z, z, direction, weight, 0)


@pytest.fixture
def quiet(monkeypatch):
    monkeypatch.setattr(oe, "_USE_SIGNAL_REGISTRY", True)
    monkeypatch.setitem(sys.modules, "intelligence.confidence_calibration",
                        SimpleNamespace(calibrate_confidence=lambda v, *a: v))


def test_the_vote_uses_each_signal_weight_as_gathered(quiet) -> None:
    # Four bearish vol readings against two bullish macro ones, all weight 1.
    # As gathered the bears carry 4 of 6: PUT. With vol at the old 0.30 the
    # bears carried 1.2 against 2 and the same inputs called CALL.
    signals = (
        [_signal(f"feature:vol{i}", "vol", "bearish") for i in range(4)]
        + [_signal(f"feature:macro{i}", "macro", "bullish") for i in range(2)]
    )
    preds = _oracle(signals)._oracle_one_ticker(1, "SPY", 1, NOW, {}, horizon_days=1)

    assert [(p.model_name, p.direction) for p in preds] == [("voter", "PUT")]
    assert preds[0].signal_strength == pytest.approx(round(2 / math.sqrt(6), 3))


@pytest.mark.parametrize(("key", "old_multiplier"), FORMER_MULTIPLIERS)
def test_a_formerly_weighted_signal_keeps_its_gathered_weight(quiet, key, old_multiplier) -> None:
    # The old lookup matched the signal's name first, then its family: the
    # signal here carries the key as both.
    signals = [_signal(key, key, "bullish", 0.8)] + [
        _signal(f"feature:macro{i}", "macro", "bullish", 0.8) for i in range(2)
    ]
    preds = _oracle(signals)._oracle_one_ticker(1, "SPY", 1, NOW, {}, horizon_days=1)

    assert len(preds) == 1 and preds[0].direction == "CALL"
    recorded = {s.name: s.weight for s in preds[0].signals}
    assert recorded[key] == pytest.approx(0.8)
    assert recorded[key] != pytest.approx(0.8 * old_multiplier)
    # Three equal weights on one side: strength is sqrt(3). A multiplier used
    # inside the vote alone, with the recorded weight left as gathered, would
    # move it.
    assert preds[0].signal_strength == pytest.approx(round(math.sqrt(3), 3))


def _card(source: str, weight: float) -> SignalScorecard:
    return SignalScorecard(
        signal_source=source,
        horizon_days=7,
        scored_count=50,
        running_brier=0.08,
        running_ece=0.06,
        hit_rate=0.65,
        last_updated=datetime.now(timezone.utc) - timedelta(days=1),
        is_calibrated=True,
        conviction_weight=weight,
    )


@pytest.mark.parametrize(("key", "old_multiplier"), FORMER_MULTIPLIERS)
def test_conviction_base_is_shapley_weight_times_conviction_weight(key, old_multiplier) -> None:
    calibrated = [sp.SignalEvidence(key, 1.0, _card(key, 0.9), "strong")]
    no_history = [sp.SignalEvidence(key, 1.0, None, "no_history")]

    assert sp.compute_aggregate_conviction(calibrated) == pytest.approx(0.9)
    assert sp.compute_aggregate_conviction(no_history) == pytest.approx(1.0)


def test_a_mixed_report_is_the_plain_weighted_sum() -> None:
    # equity 0.5 x 1.2 + vol 0.5 x 0.6 = 0.90. Under the old table it was
    # 0.5 x 1.2 x 1.20 + 0.5 x 0.6 x 0.30 = 0.81.
    evidence = [
        sp.SignalEvidence("equity", 0.5, _card("equity", 1.2), "strong"),
        sp.SignalEvidence("vol", 0.5, _card("vol", 0.6), "weak"),
    ]

    assert sp.compute_aggregate_conviction(evidence) == pytest.approx(0.90)


def test_no_table_and_no_switch_are_left() -> None:
    assert not (REPO / "intelligence" / "signal_weight_overrides.py").exists()
    leftovers = []
    for folder in ("oracle", "intelligence", "trading", "api", "scripts", "analysis", "inference"):
        for path in sorted((REPO / folder).rglob("*.py")):
            source = path.read_text(encoding="utf-8", errors="replace")
            if "signal_weight_overrides" in source or "GRID_SIGNAL_OVERRIDES_ENABLED" in source:
                leftovers.append(str(path.relative_to(REPO)))
    assert leftovers == []
    for name in (".env.example", "config.py"):
        path = REPO / name
        if path.exists():
            assert "GRID_SIGNAL_OVERRIDES_ENABLED" not in path.read_text(encoding="utf-8")
