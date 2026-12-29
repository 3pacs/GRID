"""
GRID Paper Trading Engine.

Executes TACTICAL hypothesis signals automatically in a simulated environment.
Tracks P&L, win rate, and drawdown per strategy. Auto-kills underperformers.

Architecture:
  Hypothesis PASSED → Signal fires → Paper trade logged → P&L tracked
  Strategy dies after 20+ closed trades if: drawdown > 5%, capital < 90% of
  initial, or, at a review (20, 40, 80, 160, ... trades), its expectancy
  (mean return per trade) is below zero with confidence (see
  ``expectancy_kill_reason``). Win rate is reported, never used: a setup that
  wins rarely but big (a fly) is judged by what it earns per trade (owner
  rule, 2026-11-07; restated 2026-12-22). The drawdown and capital guards
  are unchanged: a skewed setup has to be sized so a run of full losses stays
  inside them.

Uses the decision journal for audit trail — every paper trade is logged
with full provenance (hypothesis ID, signal strength, physics score).
"""

from __future__ import annotations

import json
import math
from contextlib import nullcontext
from datetime import date, datetime

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from trading.order_gate import order_block_reason


#: Minimum closed trades required before sizing via Kelly criterion
#: (matches the auto-kill threshold in PaperTradingEngine._check_kill).
MIN_TRADES_FOR_KELLY: int = 20

#: Maximum single-trade position fraction from half-Kelly sizing.
MAX_KELLY_FRACTION: float = 0.25

#: One-sided z for the expectancy kill: a strategy is killed only when the
#: upper bound mean + z * standard error of its per-trade return is below 0.
#: 2.326 is 1 % one-sided per review; with reviews only at 20, 40, 80, 160 and
#: 320 trades the chance of ever killing a zero-expectancy strategy stays
#: near 5 % (seeded simulation in tests/test_paper_engine_expectancy_kill.py).
EXPECTANCY_KILL_Z: float = 2.326

#: Fewer winners (or losers) than this leaves the standard error unreliable
#: for skewed setups (a fly with few winners so far): no verdict until this
#: many of each, or until ``EXPECTANCY_FORCE_VERDICT_N`` trades.
EXPECTANCY_MIN_EACH_SIDE: int = 5
EXPECTANCY_FORCE_VERDICT_N: int = 80


def expectancy_review_due(n: int) -> bool:
    """Reviews happen at 20, 40, 80, 160, ... usable closed trades only."""
    if n < MIN_TRADES_FOR_KELLY or n % MIN_TRADES_FOR_KELLY:
        return False
    k = n // MIN_TRADES_FOR_KELLY
    return k & (k - 1) == 0


def expectancy_kill_reason(
    pnl_pcts: list[float], z: float = EXPECTANCY_KILL_Z,
) -> str | None:
    """Kill reason when per-trade expectancy is confidently negative, else None.

    ``pnl_pcts`` are the closed trades' fractional returns, each trade weighted
    equally (expectancy per trade, not per dollar: position size is not used).
    Non-finite values are ignored. A verdict needs ``MIN_TRADES_FOR_KELLY``
    usable trades and, below ``EXPECTANCY_FORCE_VERDICT_N`` trades, at least
    ``EXPECTANCY_MIN_EACH_SIDE`` winners and losers. Callers apply it on the
    ``expectancy_review_due`` schedule, not after every close.
    """
    xs = [float(x) for x in pnl_pcts if x is not None and math.isfinite(float(x))]
    n = len(xs)
    if n < MIN_TRADES_FOR_KELLY:
        return None
    wins = sum(1 for x in xs if x > 0)
    if min(wins, n - wins) < EXPECTANCY_MIN_EACH_SIDE and n < EXPECTANCY_FORCE_VERDICT_N:
        return None
    mean = sum(xs) / n
    var = sum((x - mean) ** 2 for x in xs) / (n - 1)
    se = math.sqrt(var / n)
    upper = mean + z * se
    if upper < 0:
        return (
            f"Expectancy {mean:+.3%} per trade (upper bound {upper:+.3%}, "
            f"n={n}) is below zero"
        )
    return None


class PaperTradingEngine:
    """Execute and track paper trades from TACTICAL hypotheses."""

    def __init__(self, engine: Engine, initial_capital: float = 10000.0) -> None:
        self.engine = engine
        self.initial_capital = initial_capital
        self._ensure_tables()

    def _ensure_tables(self) -> None:
        """Create paper trading tables if they don't exist."""
        with self.engine.begin() as conn:
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS paper_trades (
                    id              SERIAL PRIMARY KEY,
                    strategy_id     TEXT NOT NULL,
                    hypothesis_id   INTEGER,
                    ticker          TEXT NOT NULL,
                    direction       TEXT NOT NULL CHECK (direction IN ('LONG', 'SHORT')),
                    entry_price     FLOAT NOT NULL,
                    exit_price      FLOAT,
                    entry_date      DATE NOT NULL,
                    exit_date       DATE,
                    position_size   FLOAT NOT NULL DEFAULT 1.0,
                    pnl             FLOAT,
                    pnl_pct         FLOAT,
                    signal_strength FLOAT,
                    physics_score   FLOAT,
                    threshold_used  FLOAT,
                    status          TEXT NOT NULL DEFAULT 'OPEN'
                                    CHECK (status IN ('OPEN', 'CLOSED', 'STOPPED')),
                    notes           TEXT,
                    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """))
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS paper_strategies (
                    id              TEXT PRIMARY KEY,
                    hypothesis_id   INTEGER,
                    leader          TEXT NOT NULL,
                    follower        TEXT NOT NULL,
                    description     TEXT,
                    total_trades    INTEGER NOT NULL DEFAULT 0,
                    wins            INTEGER NOT NULL DEFAULT 0,
                    losses          INTEGER NOT NULL DEFAULT 0,
                    total_pnl       FLOAT NOT NULL DEFAULT 0,
                    max_drawdown    FLOAT NOT NULL DEFAULT 0,
                    sharpe          FLOAT,
                    status          TEXT NOT NULL DEFAULT 'ACTIVE'
                                    CHECK (status IN ('ACTIVE', 'PAUSED', 'KILLED')),
                    capital         FLOAT NOT NULL DEFAULT 10000,
                    high_water_mark FLOAT NOT NULL DEFAULT 10000,
                    kill_reason     TEXT,
                    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """))
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS idx_paper_trades_strategy ON paper_trades(strategy_id)"
            ))
            # Migrate existing tables to include threshold_used if absent
            conn.execute(text(
                "ALTER TABLE paper_trades ADD COLUMN IF NOT EXISTS threshold_used FLOAT"
            ))
            # 2026-09-10 (LEVER-PACKAGE §7 T2.5): per-strategy holding period.
            # NULL = legacy behaviour (close after the hypothesis expected_lag,
            # default 1 d). Long-horizon strategies set 90/180 so the executor
            # does not close them the next day.
            conn.execute(text(
                "ALTER TABLE paper_strategies ADD COLUMN IF NOT EXISTS horizon_days INTEGER"
            ))
        log.debug("Paper trading tables ensured")

    def register_strategy(
        self,
        hypothesis_id: int,
        leader: str,
        follower: str,
        description: str = "",
        horizon_days: int | None = None,
    ) -> str:
        """Register a new paper trading strategy from a hypothesis.

        ``horizon_days`` (optional) is the holding period the signal
        executor uses to auto-close this strategy's trades; ``None`` keeps
        the hypothesis ``expected_lag`` behaviour.

        Returns strategy_id.
        """
        if horizon_days is not None and int(horizon_days) <= 0:
            raise ValueError("horizon_days must be a positive integer or None")
        strategy_id = f"h{hypothesis_id}_{leader}_{follower}"

        with self.engine.begin() as conn:
            existing = conn.execute(text(
                "SELECT id FROM paper_strategies WHERE id = :id"
            ), {"id": strategy_id}).fetchone()

            if existing:
                return strategy_id

            conn.execute(text(
                "INSERT INTO paper_strategies "
                "(id, hypothesis_id, leader, follower, description, capital, high_water_mark, horizon_days) "
                "VALUES (:id, :hid, :leader, :follower, :desc, :cap, :cap, :horizon_days)"
            ), {
                "id": strategy_id, "hid": hypothesis_id,
                "leader": leader, "follower": follower,
                "desc": description, "cap": self.initial_capital,
                "horizon_days": int(horizon_days) if horizon_days is not None else None,
            })

        log.info("Registered paper strategy: {s}", s=strategy_id)
        return strategy_id

    def open_trade(
        self,
        strategy_id: str,
        ticker: str,
        direction: str,
        entry_price: float,
        position_size: float = 1.0,
        signal_strength: float = 0.0,
        physics_score: float = 0.0,
        hypothesis_id: int | None = None,
        threshold_used: float = 0.0,
        conn: Connection | None = None,
    ) -> int:
        """Open a new paper trade.

        *conn*, when given, runs the status check and the insert on that
        connection inside the caller's open transaction (the signal executor's
        serialized exposure reservation) and leaves the commit to the caller.
        Without it the trade gets a transaction of its own.

        Returns trade_id, or -1 when the strategy is not ACTIVE or the overall
        kill switch is on. Closing a trade is never blocked. Paper results are
        not reported to the switch: its limits count real money.
        """
        if order_block_reason("paper", notional_usd=0.0):
            return -1
        with (self.engine.begin() if conn is None else nullcontext(conn)) as conn:
            # Check strategy is active
            strat = conn.execute(text(
                "SELECT status FROM paper_strategies WHERE id = :id"
            ), {"id": strategy_id}).fetchone()

            if not strat or strat[0] != 'ACTIVE':
                log.warning("Strategy {s} not active, skipping trade", s=strategy_id)
                return -1

            result = conn.execute(text(
                "INSERT INTO paper_trades "
                "(strategy_id, hypothesis_id, ticker, direction, entry_price, "
                "entry_date, position_size, signal_strength, physics_score, threshold_used, status) "
                "VALUES (:sid, :hid, :tk, :dir, :price, :date, :size, :sig, :phys, :thr, 'OPEN') "
                "RETURNING id"
            ), {
                "sid": strategy_id, "hid": hypothesis_id,
                "tk": ticker, "dir": direction, "price": entry_price,
                "date": date.today(), "size": position_size,
                "sig": signal_strength, "phys": physics_score, "thr": threshold_used,
            })

            trade_id = result.fetchone()[0]

        log.info("Paper trade opened: #{id} {dir} {tk} @ {p} (strategy {s})",
                 id=trade_id, dir=direction, tk=ticker, p=entry_price, s=strategy_id)
        return trade_id

    def close_trade(self, trade_id: int, exit_price: float, notes: str = "") -> dict:
        """Close an open paper trade and compute P&L.

        The close is an atomic OPEN -> CLOSED claim (Codex review 6031218970):
        ``UPDATE ... WHERE id = :id AND status = 'OPEN' RETURNING``. When two
        runs close the same trade, the second's claim waits on the first's
        row lock, then re-checks ``status = 'OPEN'`` against the committed
        row and matches nothing. Only the winner writes P&L, moves the
        strategy's trade count, wins/losses, P&L, capital, high-water mark
        and drawdown, and runs the kill check. The loser gets
        ``{"error": ..., "reason": "already_closed"}`` and changes nothing.
        A win returns ``strategy_killed``: whether this close's kill check
        killed the strategy.
        """
        with self.engine.begin() as conn:
            trade = conn.execute(text(
                "UPDATE paper_trades SET status = 'CLOSED', exit_price = :price, "
                "exit_date = :date, notes = :notes "
                "WHERE id = :id AND status = 'OPEN' "
                "RETURNING strategy_id, direction, entry_price, position_size"
            ), {
                "price": exit_price, "date": date.today(), "notes": notes, "id": trade_id,
            }).fetchone()

            if not trade:
                return {"error": "Trade not found or already closed", "reason": "already_closed"}

            strategy_id, direction, entry_price, position_size = trade

            # Compute P&L
            if direction == 'LONG':
                pnl_pct = (exit_price - entry_price) / entry_price
            else:
                pnl_pct = (entry_price - exit_price) / entry_price

            pnl = pnl_pct * position_size * self.initial_capital

            conn.execute(text(
                "UPDATE paper_trades SET pnl = :pnl, pnl_pct = :pnl_pct WHERE id = :id"
            ), {"pnl": round(pnl, 2), "pnl_pct": round(pnl_pct, 6), "id": trade_id})

            # Update strategy stats
            is_win = pnl > 0
            conn.execute(text(
                "UPDATE paper_strategies SET "
                "total_trades = total_trades + 1, "
                "wins = wins + :win, losses = losses + :loss, "
                "total_pnl = total_pnl + :pnl, "
                "capital = capital + :pnl, "
                "updated_at = NOW() "
                "WHERE id = :sid"
            ), {
                "win": 1 if is_win else 0,
                "loss": 0 if is_win else 1,
                "pnl": round(pnl, 2),
                "sid": strategy_id,
            })

            # Update high water mark and drawdown
            strat = conn.execute(text(
                "SELECT capital, high_water_mark FROM paper_strategies WHERE id = :id"
            ), {"id": strategy_id}).fetchone()

            strategy_killed = False
            if strat:
                capital, hwm = strat
                new_hwm = max(hwm, capital)
                drawdown = (new_hwm - capital) / new_hwm if new_hwm > 0 else 0

                conn.execute(text(
                    "UPDATE paper_strategies SET "
                    "high_water_mark = :hwm, max_drawdown = GREATEST(max_drawdown, :dd) "
                    "WHERE id = :id"
                ), {"hwm": new_hwm, "dd": round(drawdown, 6), "id": strategy_id})

                # Kill check
                strategy_killed = self._check_kill(conn, strategy_id)

        log.info("Paper trade #{id} closed: {dir} P&L={pnl:+.2f} ({pct:+.2%})",
                 id=trade_id, dir=direction, pnl=pnl, pct=pnl_pct)
        return {
            "trade_id": trade_id, "pnl": round(pnl, 2), "pnl_pct": round(pnl_pct, 6),
            "strategy_killed": strategy_killed,
        }

    def _check_kill(self, conn, strategy_id: str) -> bool:
        """Check if strategy should be killed based on performance.

        Returns True when this call killed an ACTIVE strategy.
        """
        strat = conn.execute(text(
            "SELECT total_trades, wins, max_drawdown, total_pnl, capital "
            "FROM paper_strategies WHERE id = :id AND status = 'ACTIVE'"
        ), {"id": strategy_id}).fetchone()

        if not strat or strat[0] < MIN_TRADES_FOR_KELLY:
            return False  # Need at least 20 trades before judging

        total, wins, dd, pnl, capital = strat

        kill_reason = None
        if dd > 0.05:
            kill_reason = f"Max drawdown {dd:.1%} exceeded 5% threshold"
        elif capital < self.initial_capital * 0.90:
            kill_reason = f"Capital {capital:.0f} below 90% of initial"
        else:
            rows = conn.execute(text(
                "SELECT pnl_pct FROM paper_trades "
                "WHERE strategy_id = :id AND status = 'CLOSED' AND pnl_pct IS NOT NULL"
            ), {"id": strategy_id}).fetchall()
            pnl_pcts = [r[0] for r in rows]
            usable = sum(1 for x in pnl_pcts if x is not None and math.isfinite(float(x)))
            if expectancy_review_due(usable):
                kill_reason = expectancy_kill_reason(pnl_pcts)

        if kill_reason:
            conn.execute(text(
                "UPDATE paper_strategies SET status = 'KILLED', kill_reason = :reason, updated_at = NOW() "
                "WHERE id = :id"
            ), {"reason": kill_reason, "id": strategy_id})
            log.warning("Strategy {s} KILLED: {r}", s=strategy_id, r=kill_reason)
            return True
        return False

    def get_dashboard(self) -> dict:
        """Get paper trading dashboard with all strategies and recent trades."""
        with self.engine.connect() as conn:
            strategies = conn.execute(text(
                "SELECT * FROM paper_strategies ORDER BY total_pnl DESC"
            )).fetchall()

            recent_trades = conn.execute(text(
                "SELECT * FROM paper_trades ORDER BY created_at DESC LIMIT 20"
            )).fetchall()

            open_trades = conn.execute(text(
                "SELECT * FROM paper_trades WHERE status = 'OPEN' ORDER BY created_at"
            )).fetchall()

        strat_list = [dict(r._mapping) for r in strategies] if strategies else []
        trade_list = [dict(r._mapping) for r in recent_trades] if recent_trades else []
        open_list = [dict(r._mapping) for r in open_trades] if open_trades else []

        # Serialize dates
        for lst in [strat_list, trade_list, open_list]:
            for item in lst:
                for k, v in item.items():
                    if isinstance(v, (date, datetime)):
                        item[k] = str(v)

        total_pnl = sum(s.get("total_pnl", 0) for s in strat_list)
        active = sum(1 for s in strat_list if s.get("status") == "ACTIVE")
        killed = sum(1 for s in strat_list if s.get("status") == "KILLED")

        return {
            "strategies": strat_list,
            "recent_trades": trade_list,
            "open_trades": open_list,
            "total_pnl": round(total_pnl, 2),
            "active_strategies": active,
            "killed_strategies": killed,
            "total_strategies": len(strat_list),
        }

    def register_all_passed(self) -> int:
        """Register paper strategies for validated PASSED TACTICAL hypotheses.

        Legacy PASSED rows (created before ``LEGACY_CUTOFF`` or carrying a
        ``hypothesis_registry_labels`` label) are not validated findings and
        are skipped; see ``governance.hypothesis_labels``.
        """
        from governance.hypothesis_labels import LEGACY_CUTOFF

        count = 0
        with self.engine.connect() as conn:
            hypos = conn.execute(text(
                "SELECT h.id, h.statement, h.lag_structure FROM hypothesis_registry h "
                "WHERE h.state = 'PASSED' AND h.layer = 'TACTICAL' "
                "AND h.created_at >= :legacy_cutoff "
                "AND NOT EXISTS (SELECT 1 FROM hypothesis_registry_labels l "
                "WHERE l.registry_id = h.id)"
            ), {"legacy_cutoff": LEGACY_CUTOFF}).fetchall()

        for h in hypos:
            lag = json.loads(h[2]) if isinstance(h[2], str) else (h[2] or {})
            leader = (lag.get("leader_features") or [None])[0]
            follower = (lag.get("follower_features") or [None])[0]
            if leader and follower:
                self.register_strategy(h[0], leader, follower, h[1][:100])
                count += 1

        log.info("Registered {n} paper strategies from PASSED TACTICAL hypotheses", n=count)
        return count

    def kelly_position_size(
        self, win_rate: float, avg_win: float, avg_loss: float,
        max_fraction: float = MAX_KELLY_FRACTION,
    ) -> float:
        """Compute Kelly criterion position size.

        Returns fraction of capital to risk (capped at max_fraction), or 0.0
        when edge is non-positive or inputs are invalid/non-finite.
        """
        if not (
            math.isfinite(win_rate)
            and math.isfinite(avg_win)
            and math.isfinite(avg_loss)
            and math.isfinite(max_fraction)
        ):
            return 0.0
        if max_fraction <= 0 or win_rate <= 0 or win_rate > 1.0 or avg_win <= 0:
            return 0.0
        if avg_loss == 0:
            # Valid only with zero losses (win_rate == 1.0): f* = p - q/b = 1.0
            # -> half-Kelly = 0.5, capped at max_fraction.
            if win_rate == 1.0:
                return float(min(0.5, max_fraction))
            return 0.0

        # Kelly: f* = (bp - q) / b
        # b = avg_win / |avg_loss|, p = win_rate, q = 1 - p
        b = abs(avg_win / avg_loss)
        if b <= 0 or not math.isfinite(b):
            return 0.0
        p = win_rate
        q = 1.0 - p

        kelly = (b * p - q) / b
        # Half-Kelly for safety
        half_kelly = kelly / 2.0

        return float(max(0.0, min(half_kelly, max_fraction)))
