"""The one stop between GRID and a venue: the overall kill switch, asked right before every order.

A real order starts with :func:`begin_order`. It checks the switch and its
limits and reserves the order's size in one locked step, so two orders sent at
the same time cannot both use the last of a limit. The ticket it returns takes
what the venue then says. Losses count from actual fills only. What the venue
did not say stays unresolved, and that stops new exposure until it is known
(``oracle/order_book.py``, ``scripts/kill_switch.py settle``).

Paper, dry-run and testnet orders risk no money: they only ask
:func:`order_block_reason`.

``tests/test_order_paths_check_kill_switch.py`` fails when an order path is
added without one of the two.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from typing import Any

from loguru import logger as log

from oracle.breaker_store import BreakerStateUnavailable, safe_error
from oracle.order_book import OrderBook, OrderRefused
from oracle.risk import get_global_circuit_breaker

# HTTP answers that say the venue did not take the order. A timeout, a 429 or a
# 5xx does not say that.
_NOT_TAKEN = {400, 401, 403, 404, 422}


class OrderBlocked(RuntimeError):
    """The overall kill switch refused an order."""


def order_block_reason(venue: str) -> str | None:
    """Return why an order that risks no money must not be placed, or ``None`` when it may be."""
    try:
        check = get_global_circuit_breaker().check_unfunded_order(venue)
    except Exception as exc:  # noqa: BLE001 — a broken switch blocks, it never lets through
        log.error("Order gate failed, {v} order blocked — {e}", v=venue, e=safe_error(exc))
        return f"Blocked by the overall kill switch: check failed ({safe_error(exc)})"
    if check.passed:
        return None
    log.warning("Overall kill switch blocked a {v} order — {r}", v=venue, r=check.reason)
    return f"Blocked by the overall kill switch: {check.reason}"


class OrderTicket:
    """One real order. Tell it what the venue said.

    No method raises: the order is already sent, and an error here must not
    look like a failed order that can be sent again. A step that could not be
    saved leaves the order unresolved, which stops new exposure.
    """

    def __init__(self, order_id: str, market: str) -> None:
        self.id, self.market = order_id, market

    def refused(self) -> None:
        """The venue definitely did not take it."""
        self._step("refused", lambda book: book.refuse(self.id))

    def resting(self, ref: str = "") -> None:
        """The venue has it, not finished. ``ref`` is the venue's own order id."""
        self._step("resting", lambda book: book.rest(self.id, ref))

    def unknown(self, why: str, ref: str = "") -> None:
        """It may or may not have gone through, or its result cannot be read."""
        self._step("unknown", lambda book: book.lose_track(self.id, why, ref))

    def filled(self, qty: float, usd: float, *, done: bool) -> None:
        """The venue's running totals for this order, fees included."""
        self._step("filled", lambda book: book.fill(self.id, qty, usd, done))

    def finished(self, result: float, *, qty: float, cost: float) -> None:
        """The venue's own profit or loss for it, and the position it left."""
        self._step("finished", lambda book: book.finish(self.id, result, qty, cost))

    def failed(self, exc: BaseException) -> str:
        """Sending raised ``exc``. Return ``rejected`` or ``unknown`` for the caller's result."""
        code = getattr(getattr(exc, "response", None), "status_code", None) or getattr(exc, "status_code", None)
        if code in _NOT_TAKEN:
            self.refused()
            return "rejected"
        self.unknown(f"sending failed ({safe_error(exc)}), it may have gone through")
        return "unknown"

    def _step(self, what: str, change: Callable[[OrderBook], float | None]) -> None:
        try:
            get_global_circuit_breaker().change_order_book(change, reason=f"{what} {self.id}", market=self.market)
        except Exception as exc:  # noqa: BLE001 — see the class docstring
            log.error("{m} order {i}: '{w}' was not recorded, it stays unresolved — {e}",
                      m=self.market, i=self.id, w=what, e=safe_error(exc))


def begin_order(
    venue: str, market: str, *, usd: float | None = None, sell_qty: float | None = None,
    held_qty: float | None = None, reduce_only: bool = False, ref: str = "",
) -> OrderTicket:
    """Reserve and return a ticket for one real order, or raise :class:`OrderBlocked`.

    ``usd`` is the most a new position can cost. An exit is either
    ``reduce_only``, enforced by the venue, or ``sell_qty`` out of the
    ``held_qty`` that the venue itself reports. Exits go out while the switch
    is on, because stopping them would hold GRID in a losing position.
    """
    side = "cut" if reduce_only else "sell" if sell_qty is not None else "buy"
    ticket = OrderTicket(str(uuid.uuid4()), f"{venue}:{market}")

    def write(book: OrderBook) -> None:
        book.open(ticket.id, venue=venue, market=ticket.market, side=side, usd=usd or 0.0,
                  qty=sell_qty or 0.0, held=held_qty, ref=ref)

    try:
        breaker = get_global_circuit_breaker()
        if side == "buy":
            breaker.reserve_order(write, usd=usd, reason=f"open {ticket.id}", market=ticket.market)
        else:
            try:
                breaker.change_order_book(write, reason=f"exit {ticket.id}", market=ticket.market)
            except BreakerStateUnavailable:
                write(OrderBook())  # the quantity check still holds
                _exit_without_record(breaker, ticket)
    except OrderRefused as exc:
        reason = str(exc)
    except Exception as exc:  # noqa: BLE001 — a broken switch blocks, it never lets through
        reason = f"state unavailable, treated as on ({exc if isinstance(exc, BreakerStateUnavailable) else safe_error(exc)})"
    else:
        return ticket
    log.warning("Overall kill switch blocked a {m} order — {r}", m=ticket.market, r=reason)
    raise OrderBlocked(f"Blocked by the overall kill switch: {reason}")


def _exit_without_record(breaker: Any, ticket: OrderTicket) -> None:
    """Let an exit out while the state is away, but keep trading stopped until someone looked."""
    try:
        breaker.activate_kill_switch(
            f"{ticket.market} exit {ticket.id} was sent while the saved state was away: its result is not counted",
            by="order_gate",
        )
    except BreakerStateUnavailable as exc:
        log.error("{m} exit goes out unrecorded — {e}", m=ticket.market, e=str(exc))


def unfinished_orders(venue: str) -> list[tuple[OrderTicket, dict[str, Any]]]:
    """This venue's orders that still wait for an outcome, for the connector to look up."""
    try:
        book = get_global_circuit_breaker().order_book()
    except Exception as exc:  # noqa: BLE001 — begin_order will block on the same failure
        log.warning("{v} orders could not be read — {e}", v=venue, e=safe_error(exc))
        return []
    return [(OrderTicket(i, o["market"]), o) for i, o in book.orders.items() if o["venue"] == venue]
