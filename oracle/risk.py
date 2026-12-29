"""
GRID pre-trade risk gate (circuit breaker / kill switch).

This module lives at ``oracle/risk.py`` — it is the salvaged surviving
slice of the deleted ``inference/`` subtree. The rest of that subtree
(ensemble, training, trade_logger, failure_analysis) was superseded by
``oracle/engine.py`` for the ensemble/training/logging paths. This
module is the pre-trade kill-switch gate that no other module replaced,
so it was ported here rather than deleted.

Provides automated trading halts when GRID's inference pipeline exceeds
loss or exposure thresholds. Sits between the ensemble output and the
decision journal — blocks recommendations when risk limits are breached.

The state is exposed through ``get_global_circuit_breaker()`` and saved in the
database (``oracle/breaker_store.py``), so every process sees the same switch
and a restart or a deploy does not clear it. A state that cannot be read
counts as stopped. ``scripts/kill_switch.py`` shows and changes it. The
singleton is what the trade-ticket generator and any future trading gates
should consume — DO NOT instantiate ``CircuitBreaker`` directly in production
code paths: without a store it lives in memory only and sends no alert.
"""

from __future__ import annotations

import math
import threading
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

from loguru import logger as log

from oracle.breaker_store import BreakerState, BreakerStateUnavailable, BreakerStore

_NEW_YORK = ZoneInfo("America/New_York")


def _trading_day() -> date:
    """The New York calendar day, which the daily loss limit is counted over."""
    return datetime.now(_NEW_YORK).date()


# ── Local types (replacing autopredict imports) ──────────────────────


@dataclass
class RiskCheckResult:
    """Result of a risk check."""
    passed: bool
    reason: str = ""
    warnings: list[str] = field(default_factory=list)


@dataclass
class _Position:
    """Internal position tracker."""
    market_id: str
    size: float = 0.0
    entry_price: float = 0.0
    current_price: float = 0.0
    unrealized_pnl: float = 0.0


class _RiskManager:
    """Self-contained risk manager for the circuit breaker."""

    def __init__(
        self,
        max_position_per_market: float,
        max_total_exposure: float,
        max_daily_loss: float,
        kill_switch_threshold: float,
        max_positions: int = 10,
        enable_kill_switch: bool = True,
    ) -> None:
        self._max_position = max_position_per_market
        self._max_exposure = max_total_exposure
        self._max_daily_loss = max_daily_loss
        self._kill_threshold = kill_switch_threshold
        self._max_positions = max_positions
        self._enable_kill_switch = enable_kill_switch
        self._positions: dict[str, _Position] = {}
        self._pnl_day: date = _trading_day()
        self._daily_pnl: float = 0.0
        self._total_pnl: float = 0.0
        self._halted: bool = False
        self._halt_reason: str = ""

    def restore(self, state: BreakerState) -> None:
        """Replace everything held here with the saved state."""
        self._halted = state.halted
        self._halt_reason = state.halt_reason
        self._pnl_day = state.pnl_day or _trading_day()
        self._daily_pnl = state.daily_pnl
        self._total_pnl = state.total_pnl
        self._positions = {
            market: _Position(market_id=market, size=p["size"], current_price=p["price"])
            for market, p in state.positions.items()
        }

    def snapshot(self, last_halt_at: datetime | None, changed_by: str) -> BreakerState:
        """Return what has to be saved."""
        return BreakerState(
            halted=self._halted,
            halt_reason=self._halt_reason,
            last_halt_at=last_halt_at,
            pnl_day=self._pnl_day,
            daily_pnl=self._daily_pnl,
            total_pnl=self._total_pnl,
            # A closed position is dropped, or it would use up a slot for good.
            positions={
                m: {"size": p.size, "price": p.current_price} for m, p in self._positions.items() if p.size
            },
            changed_by=changed_by,
        )

    def _roll_day(self) -> None:
        """Start the daily loss count again on a new day. A halt is not lifted."""
        today = _trading_day()
        if self._pnl_day != today:
            self._pnl_day = today
            self._daily_pnl = 0.0

    @property
    def daily_loss_exceeded(self) -> bool:
        self._roll_day()
        return self._daily_pnl < -self._max_daily_loss

    def check_order(self, market_id: str, side: str, size: float,
                    current_price: float) -> RiskCheckResult:
        """Check whether an order passes risk limits."""
        if self._halted:
            return RiskCheckResult(passed=False, reason=f"Kill switch active: {self._halt_reason}")

        if self.daily_loss_exceeded:
            return RiskCheckResult(passed=False, reason="Daily loss limit exceeded")

        total_exposure = sum(abs(p.size * p.current_price) for p in self._positions.values())
        new_exposure = size * current_price
        if total_exposure + new_exposure > self._max_exposure:
            return RiskCheckResult(
                passed=False,
                reason=f"Total exposure would exceed limit ({total_exposure + new_exposure:.0f} > {self._max_exposure:.0f})",
            )

        if len(self._positions) >= self._max_positions and market_id not in self._positions:
            return RiskCheckResult(passed=False, reason="Max positions reached")

        warnings = []
        if total_exposure + new_exposure > self._max_exposure * 0.8:
            warnings.append("Approaching total exposure limit")

        return RiskCheckResult(passed=True, warnings=warnings)

    def update_position(self, market_id: str, size_delta: float,
                        price: float, pnl_delta: float = 0.0) -> None:
        """Update a position and track P&L."""
        self._roll_day()
        if market_id not in self._positions:
            self._positions[market_id] = _Position(market_id=market_id, entry_price=price)

        pos = self._positions[market_id]
        pos.size += size_delta
        pos.current_price = price
        self._daily_pnl += pnl_delta
        self._total_pnl += pnl_delta

        if self._enable_kill_switch and not self._halted and self._daily_pnl < self._kill_threshold:
            self._halted = True
            self._halt_reason = f"P&L ({self._daily_pnl:.2f}) below kill threshold ({self._kill_threshold:.2f})"

    @property
    def halt_reason(self) -> str:
        return self._halt_reason

    def is_kill_switch_active(self) -> bool:
        return self._halted

    def manual_kill_switch(self, reason: str) -> None:
        self._halted = True
        self._halt_reason = reason

    def reset_kill_switch(self, confirmation: str) -> bool:
        if confirmation == "RESET KILL SWITCH":
            self._halted = False
            self._halt_reason = ""
            return True
        return False

    def get_daily_pnl(self) -> float:
        self._roll_day()
        return self._daily_pnl

    @property
    def total_pnl(self) -> float:
        return self._total_pnl

    def get_positions_summary(self) -> dict[str, Any]:
        total_exposure = sum(abs(p.size * p.current_price) for p in self._positions.values())
        unrealized = sum(p.unrealized_pnl for p in self._positions.values())
        return {
            "total_exposure": total_exposure,
            "num_positions": len(self._positions),
            "unrealized_pnl": unrealized,
        }


# ── Public types ─────────────────────────────────────────────────────


@dataclass
class CircuitBreakerConfig:
    """Configuration for GRID's circuit breaker.

    Attributes:
        max_daily_loss: Maximum allowed daily loss before halting (USD).
        kill_switch_threshold: Loss that triggers immediate full halt (USD, negative).
        max_total_exposure: Maximum concurrent exposure (USD).
        max_positions: Maximum number of simultaneous regime positions.
        position_timeout_hours: Auto-close positions after this many hours.
        enable_kill_switch: Whether the kill switch is armed.
        cooldown_after_halt_minutes: Minutes to wait after a halt before resuming.
    """

    max_daily_loss: float = 5000.0
    kill_switch_threshold: float = -10000.0
    max_total_exposure: float = 50000.0
    max_positions: int = 10
    position_timeout_hours: float = 168.0
    enable_kill_switch: bool = True
    cooldown_after_halt_minutes: float = 60.0

    def to_risk_config(self) -> dict[str, Any]:
        """Convert to a risk config dict."""
        return {
            "max_position_per_market": self.max_total_exposure / max(self.max_positions, 1),
            "max_total_exposure": self.max_total_exposure,
            "max_daily_loss": self.max_daily_loss,
            "kill_switch_threshold": self.kill_switch_threshold,
            "max_positions": self.max_positions,
            "position_timeout_hours": self.position_timeout_hours,
            "enable_kill_switch": self.enable_kill_switch,
        }


@dataclass
class RiskEvent:
    """Recorded risk event for audit trail."""

    timestamp: datetime
    event_type: str  # "blocked", "warning", "kill_switch", "cooldown"
    reason: str
    metadata: dict[str, Any] = field(default_factory=dict)


class CircuitBreaker:
    """Automated circuit breaker for GRID's inference pipeline.

    Sits between the ensemble classifier and decision journal. Before
    any recommendation is logged, ``check_recommendation()`` validates
    that risk limits are not breached.

    The circuit breaker tracks:
    - Daily P&L from recorded outcomes
    - Total exposure across active regime positions
    - Number of open positions
    - Kill switch state (manual or automatic)

    Usage::

        breaker = get_global_circuit_breaker()

        # Before logging a recommendation
        check = breaker.check_recommendation(
            regime="GROWTH",
            confidence=0.82,
            recommended_action="BUY",
            position_size=10000.0,
        )

        if check.passed:
            journal.log_decision(...)
        else:
            log.warning(f"Blocked: {check.reason}")

        # After outcome is known
        breaker.record_outcome(regime="GROWTH", pnl=250.0)
    """

    def __init__(
        self,
        config: CircuitBreakerConfig | None = None,
        store: BreakerStore | None = None,
    ) -> None:
        self._store = store
        self._lock = threading.RLock()
        # A stop this process could not save. It holds here until it is saved.
        self._unsaved_halt: str | None = None
        self._unreadable: str | None = None
        self.config = config or CircuitBreakerConfig()
        rc = self.config.to_risk_config()
        self._risk_mgr = _RiskManager(
            max_position_per_market=rc["max_position_per_market"],
            max_total_exposure=rc["max_total_exposure"],
            max_daily_loss=rc["max_daily_loss"],
            kill_switch_threshold=rc["kill_switch_threshold"],
            max_positions=rc.get("max_positions", 10),
            enable_kill_switch=rc.get("enable_kill_switch", True),
        )
        self._events: list[RiskEvent] = []
        self._last_halt_time: datetime | None = None
        log.info(
            "CircuitBreaker initialised — max_daily_loss={d}, kill_threshold={k}",
            d=self.config.max_daily_loss, k=self.config.kill_switch_threshold,
        )

    # ── Pre-trade check ───────────────────────────────────────────────

    def check_recommendation(
        self,
        regime: str,
        confidence: float,
        recommended_action: str,
        position_size: float = 1.0,
        current_price: float | None = None,
    ) -> RiskCheckResult:
        """Check if a recommendation should be allowed through.

        Parameters:
            regime: Predicted regime (e.g. "GROWTH").
            confidence: Model confidence (0-1) — logged for audit only, never
                used as a price proxy for exposure calculation.
            recommended_action: GRID action (BUY/SELL/HOLD/REDUCE).
            position_size: Position quantity (shares/contracts) when
                ``current_price`` is supplied, or direct notional exposure in
                USD when ``current_price`` is ``None``.
            current_price: Actual instrument price in USD. When ``None``,
                exposure is computed directly from ``position_size`` (price=1).

        Returns:
            RiskCheckResult — check .passed before logging. Fails closed with
            reason ``risk_check_error`` on any internal error.
        """
        try:
            # HOLD doesn't add exposure, always allow
            if recommended_action in ("HOLD",):
                return RiskCheckResult(passed=True, reason="HOLD — no new exposure")

            with self._lock:
                return self._check_new_exposure(
                    regime, recommended_action, position_size, current_price
                )
        except Exception as exc:  # noqa: BLE001 — fail closed on any internal error
            reason = f"risk_check_error: {exc}"
            log.error(
                "CircuitBreaker internal error (failing closed) — {r} | regime={reg}",
                r=reason, reg=regime,
            )
            try:
                self._record_event("blocked", reason, {"regime": regime, "action": recommended_action})
            except Exception:
                pass
            return RiskCheckResult(passed=False, reason=reason)

    def _check_new_exposure(
        self,
        regime: str,
        recommended_action: str,
        position_size: float,
        current_price: float | None,
    ) -> RiskCheckResult:
        """The checks behind ``check_recommendation`` for an action that adds exposure."""
        if not self._refresh():
            result = RiskCheckResult(
                passed=False,
                reason=f"Kill switch state unavailable, treated as on: {self._unreadable}",
            )
            self._record_event("blocked", result.reason)
            return result

        # Check cooldown
        if self._in_cooldown():
            result = RiskCheckResult(
                passed=False,
                reason=f"Cooldown active — {self.config.cooldown_after_halt_minutes}min after last halt",
            )
            self._record_event("cooldown", result.reason)
            return result

        # Check kill switch
        if self._risk_mgr.is_kill_switch_active():
            result = RiskCheckResult(
                passed=False,
                reason="Kill switch is active",
            )
            self._record_event("blocked", result.reason)
            return result

        size_val = float(position_size)
        if not math.isfinite(size_val) or size_val < 0.0:
            reason = f"risk_check_error: invalid position_size ({position_size!r})"
            self._record_event("blocked", reason, {"regime": regime, "action": recommended_action})
            log.error("CircuitBreaker BLOCKED — {r}", r=reason)
            return RiskCheckResult(passed=False, reason=reason)

        if current_price is not None:
            price_val = float(current_price)
            if not math.isfinite(price_val) or price_val <= 0.0:
                reason = f"risk_check_error: invalid current_price ({current_price!r})"
                self._record_event("blocked", reason, {"regime": regime, "action": recommended_action})
                log.error("CircuitBreaker BLOCKED — {r}", r=reason)
                return RiskCheckResult(passed=False, reason=reason)
            effective_price = price_val
            exposure_basis = "price_x_size"
        else:
            # No instrument price supplied — treat position_size directly as
            # notional exposure rather than multiplying by confidence.
            effective_price = 1.0
            exposure_basis = "notional_position_size"
            log.debug(
                "CircuitBreaker: current_price not supplied for regime={reg}; "
                "computing exposure directly from position_size={s}",
                reg=regime,
                s=size_val,
            )

        side = "buy" if recommended_action in ("BUY",) else "sell"

        result = self._risk_mgr.check_order(
            market_id=f"regime_{regime}",
            side=side,
            size=size_val,
            current_price=effective_price,
        )

        if not result.passed:
            self._record_event("blocked", result.reason, {
                "regime": regime,
                "action": recommended_action,
                "position_size": size_val,
                "current_price": current_price,
                "exposure_basis": exposure_basis,
            })
            log.warning(
                "CircuitBreaker BLOCKED — {r} | regime={reg}, action={a}",
                r=result.reason, reg=regime, a=recommended_action,
            )
        elif result.warnings:
            for w in result.warnings:
                self._record_event("warning", w, {"regime": regime})
                log.warning("CircuitBreaker warning: {w}", w=w)

        return result

    # ── Post-trade updates ────────────────────────────────────────────

    def record_outcome(
        self,
        regime: str,
        pnl: float,
        position_delta: float = 0.0,
        price: float = 0.5,
    ) -> None:
        """Record a trade outcome to update P&L tracking.

        Parameters:
            regime: Regime market ID.
            pnl: Realized P&L from this outcome.
            position_delta: Change in position size.
            price: Price at which outcome was recorded.

        Raises:
            ValueError: a number is NaN or infinite. Added to the day's losses
                it would switch every loss limit off.
            BreakerStateUnavailable: the outcome could not be saved. This
                process is stopped until it can save that stop.
        """
        if not all(math.isfinite(v) for v in (pnl, position_delta, price)):
            raise ValueError(f"outcome is not finite: pnl={pnl}, position_delta={position_delta}, price={price}")

        limit_crossed = halted_now = False

        def change() -> None:
            nonlocal limit_crossed, halted_now
            was_over, was_halted = self._risk_mgr.daily_loss_exceeded, self._risk_mgr.is_kill_switch_active()
            self._risk_mgr.update_position(
                market_id=f"regime_{regime}",
                size_delta=position_delta,
                price=price,
                pnl_delta=pnl,
            )
            limit_crossed = self._risk_mgr.daily_loss_exceeded and not was_over
            halted_now = self._risk_mgr.is_kill_switch_active() and not was_halted
            if self._risk_mgr.is_kill_switch_active():
                self._last_halt_time = datetime.now(timezone.utc)

        with self._lock:
            self._change(change, by="record_outcome", stop_if_unsaved=f"an outcome of {pnl:.2f} could not be saved")
            if self._risk_mgr.is_kill_switch_active():
                self._record_event("kill_switch", f"Kill switch triggered by P&L update (pnl={pnl})")
            if halted_now:
                self._alert("Kill switch ON", self._risk_mgr.halt_reason)
            elif limit_crossed:
                self._alert(
                    "Daily loss limit reached",
                    f"Losses today: {self._risk_mgr.get_daily_pnl():.2f}. New tickets are blocked until the next New York day.",
                )

    # ── Kill switch controls ──────────────────────────────────────────

    def activate_kill_switch(self, reason: str = "Manual activation", by: str = "unknown") -> None:
        """Manually halt all trading.

        Raises BreakerStateUnavailable if the stop could not be saved. This
        process is stopped all the same; other processes are not.
        """
        def change() -> None:
            self._risk_mgr.manual_kill_switch(reason)
            self._last_halt_time = datetime.now(timezone.utc)

        with self._lock:
            self._change(change, by=by, stop_if_unsaved=reason)
            self._record_event("kill_switch", reason)
        log.warning("Kill switch ACTIVATED by {b} — {r}", b=by, r=reason)
        self._alert("Kill switch ON", f"{reason} (by {by})")

    def reset_kill_switch(self, reason: str = "Manual reset", by: str = "unknown") -> bool:
        """Turn the kill switch off. Loss limits and the cooldown still apply."""
        with self._lock:
            self._change(lambda: self._risk_mgr.reset_kill_switch("RESET KILL SWITCH"), by=by)
            self._unsaved_halt = None
            self._record_event("kill_switch", f"Kill switch reset: {reason}")
        log.warning("Kill switch RESET by {b} — {r}", b=by, r=reason)
        self._alert("Kill switch OFF", f"{reason} (by {by})")
        return True

    @property
    def is_halted(self) -> bool:
        """Check if trading is currently halted. True when that cannot be known."""
        with self._lock:
            return not self._refresh() or self._risk_mgr.is_kill_switch_active()

    # ── Status / audit ────────────────────────────────────────────────

    def get_status(self) -> dict[str, Any]:
        """Get current circuit breaker status."""
        with self._lock:
            readable = self._refresh()
            return self._status(readable)

    def _status(self, readable: bool) -> dict[str, Any]:
        summary = self._risk_mgr.get_positions_summary()
        return {
            "is_halted": not readable or self._risk_mgr.is_kill_switch_active(),
            "halt_reason": self._risk_mgr.halt_reason if readable else self._unreadable,
            "state_readable": readable,
            "in_cooldown": self._in_cooldown(),
            "daily_pnl": round(self._risk_mgr.get_daily_pnl(), 2),
            "total_pnl": round(self._risk_mgr.total_pnl, 2),
            "total_exposure": round(summary["total_exposure"], 2),
            "num_positions": summary["num_positions"],
            "unrealized_pnl": round(summary["unrealized_pnl"], 2),
            "events_count": len(self._events),
            "last_halt": self._last_halt_time.isoformat() if self._last_halt_time else None,
        }

    def get_events(self, last_n: int = 50) -> list[dict[str, Any]]:
        """Get recent risk events for audit."""
        return [
            {
                "timestamp": e.timestamp.isoformat(),
                "type": e.event_type,
                "reason": e.reason,
                "metadata": e.metadata,
            }
            for e in self._events[-last_n:]
        ]

    # ── Internal ──────────────────────────────────────────────────────

    def _load(self, state: BreakerState) -> None:
        self._risk_mgr.restore(state)
        self._last_halt_time = state.last_halt_at

    def _refresh(self) -> bool:
        """Take over the saved state. False when it cannot be read: treat that as stopped."""
        if self._store is None:
            return True
        try:
            if self._unsaved_halt is not None:
                self._save_pending_halt(self._unsaved_halt)
            else:
                self._load(self._store.read())
        except BreakerStateUnavailable as exc:
            first = self._unreadable is None
            self._unreadable = str(exc)
            if first:  # once per outage, not once per ticket
                log.error("Kill switch state unavailable, treated as on — {e}", e=str(exc))
                self._alert("Kill switch state unavailable, treated as ON", str(exc))
            return False
        self._unreadable = None
        return True

    def _save_pending_halt(self, reason: str) -> None:
        def change() -> None:
            self._risk_mgr.manual_kill_switch(reason)
            self._last_halt_time = datetime.now(timezone.utc)

        self._change(change, by="saved late", stop_if_unsaved=reason)
        self._unsaved_halt = None

    def _change(self, change: Any, *, by: str, stop_if_unsaved: str | None = None) -> None:
        """Run ``change`` on the current state and save the result, as one step."""
        if self._store is None:
            change()
            return

        def apply(state: BreakerState) -> BreakerState:
            self._load(state)
            change()
            return self._risk_mgr.snapshot(self._last_halt_time, by)

        try:
            self._store.update(apply)
        except BreakerStateUnavailable as exc:
            if stop_if_unsaved is not None and self._unsaved_halt is None:
                self._unsaved_halt = stop_if_unsaved
                log.error("Kill switch change not saved, this process is stopped — {e}", e=str(exc))
                self._alert("Kill switch change NOT saved", f"{stop_if_unsaved}. Only this process is stopped. {exc}")
            raise

    def _alert(self, subject: str, body: str) -> None:
        """E-mail the owner. Only the saved, shared breaker does; a private one is a test or a replay."""
        if self._store is None:
            return
        try:
            from alerts.email import send_alert

            if not send_alert(subject, body, "critical"):
                log.warning("Kill switch alert not sent (alert e-mail is off or failed) — {s}", s=subject)
        except Exception as exc:  # noqa: BLE001 — an alert must never undo a stop
            log.warning("Kill switch alert failed — {e}", e=str(exc))

    def _in_cooldown(self) -> bool:
        if self._last_halt_time is None:
            return False
        elapsed = (datetime.now(timezone.utc) - self._last_halt_time).total_seconds()
        return elapsed < self.config.cooldown_after_halt_minutes * 60

    def _record_event(
        self,
        event_type: str,
        reason: str,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        self._events.append(RiskEvent(
            timestamp=datetime.now(timezone.utc),
            event_type=event_type,
            reason=reason,
            metadata=metadata or {},
        ))


# ── Module-level singleton ────────────────────────────────────────────


_GLOBAL_BREAKER: CircuitBreaker | None = None


def _default_store() -> BreakerStore | None:
    """The database row every GRID process shares. Tests replace this."""
    from db import get_engine

    return BreakerStore(get_engine)


def get_global_circuit_breaker() -> CircuitBreaker:
    """Return the CircuitBreaker that every GRID process shares.

    The object is one per process; its state is the saved row, read again at
    each check.
    """
    global _GLOBAL_BREAKER
    if _GLOBAL_BREAKER is None:
        _GLOBAL_BREAKER = CircuitBreaker(store=_default_store())
    return _GLOBAL_BREAKER


def reset_global_circuit_breaker() -> None:
    """Drop this process's breaker object — TEST USE ONLY. The saved state stays."""
    global _GLOBAL_BREAKER
    _GLOBAL_BREAKER = None
