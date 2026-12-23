"""Paper strategies are killed on expectancy, never on win rate.

Owner rule (2026-11-07, restated 2026-12-22 for the setup-hunting agents): a
setup is judged by what it earns per trade. A fly that wins 25 % of the time
but earns more on its winners than it loses on its losers must survive.

The expectancy check runs on a review schedule (20, 40, 80, 160, ... trades)
and needs a few winners and losers before a verdict, so repeated looks at
skewed returns do not kill a good or zero-edge setup by chance (seeded
simulation below). The drawdown and capital guards are unchanged.
"""

from __future__ import annotations

import math
from typing import Any

import pytest

from trading.paper_engine import (
    EXPECTANCY_FORCE_VERDICT_N,
    EXPECTANCY_MIN_EACH_SIDE,
    MIN_TRADES_FOR_KELLY,
    PaperTradingEngine,
    expectancy_kill_reason,
    expectancy_review_due,
)


def _fly(n: int = 40) -> list[float]:
    """25 % winners at +60 %, 75 % losers at -15 %: mean +3.75 % a trade."""
    return [0.60 if i % 4 == 0 else -0.15 for i in range(n)]


@pytest.mark.unit
def test_low_win_rate_with_positive_expectancy_survives() -> None:
    assert expectancy_kill_reason(_fly()) is None


@pytest.mark.unit
def test_confidently_negative_expectancy_is_killed() -> None:
    trades = [0.01 if i % 2 == 0 else -0.03 for i in range(30)]  # mean -1 %
    reason = expectancy_kill_reason(trades)
    assert reason is not None and "Expectancy" in reason and "n=30" in reason


@pytest.mark.unit
def test_negative_but_noisy_expectancy_is_not_killed() -> None:
    trades = [0.20 if i % 2 == 0 else -0.21 for i in range(20)]  # mean -0.5 %, wide
    assert expectancy_kill_reason(trades) is None


@pytest.mark.unit
def test_too_few_trades_gives_no_verdict() -> None:
    assert expectancy_kill_reason([-0.05] * (MIN_TRADES_FOR_KELLY - 1)) is None


@pytest.mark.unit
def test_few_winners_waits_for_more_trades() -> None:
    # A fly with no winners yet: no verdict until the forced-verdict count.
    assert expectancy_kill_reason([-0.15] * MIN_TRADES_FOR_KELLY) is None
    almost = [0.60] * (EXPECTANCY_MIN_EACH_SIDE - 1) + [-0.15] * 40
    assert expectancy_kill_reason(almost) is None
    assert expectancy_kill_reason([-0.01] * EXPECTANCY_FORCE_VERDICT_N) is not None


@pytest.mark.unit
def test_reviews_run_at_20_40_80_160_only() -> None:
    due = [n for n in range(1, 400) if expectancy_review_due(n)]
    assert due == [20, 40, 80, 160, 320]


def _kill_rate(draw: Any, trials: int = 400, horizon: int = 160, seed: int = 7) -> float:
    import random
    rnd = random.Random(seed)
    killed = 0
    for _ in range(trials):
        xs: list[float] = []
        for n in range(1, horizon + 1):
            xs.append(draw(rnd))
            if expectancy_review_due(n) and expectancy_kill_reason(xs) is not None:
                killed += 1
                break
    return killed / trials


@pytest.mark.unit
def test_seeded_kill_rates_on_skewed_and_null_strategies() -> None:
    """Repeated reviews of skewed returns: false kills stay rare, losers die."""
    fly25 = _kill_rate(lambda r: 0.60 if r.random() < 0.25 else -0.15)
    zero_coin = _kill_rate(lambda r: 0.01 if r.random() < 0.5 else -0.01)
    zero_fly = _kill_rate(lambda r: 0.85 if r.random() < 0.15 else -0.15)
    loser = _kill_rate(lambda r: r.gauss(-0.01, 0.02))
    assert fly25 < 0.02
    assert zero_coin < 0.10 and zero_fly < 0.10
    assert loser > 0.95


@pytest.mark.unit
def test_non_finite_and_missing_values_are_ignored() -> None:
    trades: list[Any] = _fly(MIN_TRADES_FOR_KELLY) + [math.nan, math.inf, None]
    assert expectancy_kill_reason(trades) is None


class _Result:
    def __init__(self, rows: list[tuple]) -> None:
        self._rows = rows

    def fetchone(self) -> tuple | None:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[tuple]:
        return self._rows


class _Conn:
    """Answers the two reads _check_kill makes and records the kill update."""

    def __init__(self, strat: tuple, pnl_pcts: list[float]) -> None:
        self.strat = strat
        self.pnl_pcts = pnl_pcts
        self.kills: list[dict] = []

    def execute(self, stmt: Any, params: dict | None = None) -> _Result:
        sql = str(stmt)
        if sql.startswith("SELECT total_trades"):
            return _Result([self.strat])
        if sql.startswith("SELECT pnl_pct"):
            return _Result([(x,) for x in self.pnl_pcts])
        if sql.startswith("UPDATE paper_strategies SET status = 'KILLED'"):
            self.kills.append(dict(params or {}))
            return _Result([])
        raise AssertionError(f"unexpected SQL: {sql}")


def _engine() -> PaperTradingEngine:
    eng = PaperTradingEngine.__new__(PaperTradingEngine)  # skip table DDL
    eng.initial_capital = 10_000.0
    return eng


@pytest.mark.unit
def test_check_kill_keeps_a_fly_with_a_25_percent_win_rate() -> None:
    trades = _fly()
    wins = sum(1 for x in trades if x > 0)
    conn = _Conn((len(trades), wins, 0.01, 1500.0, 10_000.0), trades)
    assert _engine()._check_kill(conn, "fly") is False
    assert conn.kills == []


@pytest.mark.unit
def test_check_kill_kills_on_negative_expectancy_at_a_review() -> None:
    trades = [0.01 if i % 2 == 0 else -0.03 for i in range(40)]
    conn = _Conn((40, 20, 0.01, -50.0, 9_950.0), trades)
    assert _engine()._check_kill(conn, "loser") is True
    assert "Expectancy" in conn.kills[0]["reason"]


@pytest.mark.unit
def test_check_kill_waits_between_reviews() -> None:
    trades = [0.01 if i % 2 == 0 else -0.03 for i in range(30)]
    conn = _Conn((30, 15, 0.01, -50.0, 9_950.0), trades)
    assert _engine()._check_kill(conn, "loser") is False
    assert conn.kills == []


@pytest.mark.unit
def test_check_kill_keeps_drawdown_guard_first() -> None:
    conn = _Conn((25, 20, 0.08, 10.0, 10_010.0), _fly(25))
    assert _engine()._check_kill(conn, "dd") is True
    assert "drawdown" in conn.kills[0]["reason"]
