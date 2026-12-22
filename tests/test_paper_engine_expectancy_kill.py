"""Paper strategies are killed on expectancy, never on win rate.

Owner rule (2026-11-07, restated 2026-12-22 for the setup-hunting agents): a
setup is judged by what it earns per trade. A fly that wins 25 % of the time
but earns more on its winners than it loses on its losers must survive.
"""

from __future__ import annotations

import math
from typing import Any

import pytest

from trading.paper_engine import (
    MIN_TRADES_FOR_KELLY,
    PaperTradingEngine,
    expectancy_kill_reason,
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
def test_constant_loss_counts_as_confident() -> None:
    assert expectancy_kill_reason([-0.01] * MIN_TRADES_FOR_KELLY) is not None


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
def test_check_kill_kills_on_negative_expectancy() -> None:
    trades = [0.01 if i % 2 == 0 else -0.03 for i in range(30)]
    conn = _Conn((30, 15, 0.01, -50.0, 9_950.0), trades)
    assert _engine()._check_kill(conn, "loser") is True
    assert "Expectancy" in conn.kills[0]["reason"]


@pytest.mark.unit
def test_check_kill_keeps_drawdown_guard_first() -> None:
    conn = _Conn((25, 20, 0.08, 10.0, 10_010.0), _fly(25))
    assert _engine()._check_kill(conn, "dd") is True
    assert "drawdown" in conn.kills[0]["reason"]
