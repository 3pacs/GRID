"""The one stop between GRID and a venue: the overall kill switch, asked right before every order.

Each function that sends an order calls :func:`order_block_reason` just before
it sends, and does not send when a reason comes back.
``tests/test_order_paths_check_kill_switch.py`` fails when an order path is
added without that call. Losses go back to the switch through
:func:`report_realized_pnl` and :func:`report_spend`, so its daily loss limit
and its kill threshold can trip.

An order that can only make a position smaller goes out while the switch is
on. Stopping it would hold GRID in a losing position. Callers say so with
``reduces_exposure`` and must be sure: the venue itself refuses to sell more
than is held, or the order is marked reduce-only.
"""

from __future__ import annotations

from loguru import logger as log

from oracle.breaker_store import BreakerStateUnavailable, safe_error
from oracle.risk import get_global_circuit_breaker


class OrderBlocked(RuntimeError):
    """The overall kill switch refused an order."""


def order_block_reason(venue: str, *, notional_usd: float, reduces_exposure: bool = False) -> str | None:
    """Return why this order must not be sent, or ``None`` when it may be."""
    if reduces_exposure:
        return None
    try:
        check = get_global_circuit_breaker().check_recommendation(
            regime=venue, confidence=0.0, recommended_action="BUY", position_size=notional_usd,
        )
    except Exception as exc:  # noqa: BLE001 — a broken switch blocks, it never lets through
        log.error("Order gate failed, {v} order blocked — {e}", v=venue, e=safe_error(exc))
        return f"Blocked by the overall kill switch: check failed ({safe_error(exc)})"
    if check.passed:
        return None
    log.warning("Overall kill switch blocked a {v} order — {r}", v=venue, r=check.reason)
    return f"Blocked by the overall kill switch: {check.reason}"


def report_realized_pnl(venue: str, pnl: float) -> None:
    """Add a real trade's realized profit or loss (USD) to the switch's count for the day.

    Real money only: paper, dry-run and testnet results never come here. Never
    raises, because the order is already done. A result that cannot be counted
    turns the switch on, since the limits can no longer be trusted.
    """
    try:
        breaker = get_global_circuit_breaker()
        try:
            breaker.record_outcome(regime=venue, pnl=pnl)
        except ValueError:
            breaker.activate_kill_switch(f"{venue} reported a result that cannot be counted: {pnl}", by="order_gate")
    except BreakerStateUnavailable as exc:
        # The breaker has stopped trading, kept the result and sent the alert itself.
        log.error("{v} result {p} is not in the database yet — {e}", v=venue, p=pnl, e=str(exc))


def report_spend(venue: str, spent_usd: float) -> None:
    """Count money spent at a venue whose results GRID cannot see as lost.

    GRID is not told how a prediction contract settles or what a token was
    later worth, so a loss there would never reach the limits. The most that
    can be lost is what was paid. Counting that can only stop trading early.
    """
    report_realized_pnl(venue, -abs(spent_usd))
