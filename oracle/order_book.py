"""What GRID has at risk at each venue: orders whose outcome is open, and holdings at cost.

Part of the overall kill switch's saved state (``risk_breaker_state.order_book``),
so it is read and changed under the same row lock as the switch and its limits.

An order is written here before it is sent and reserves its full size. It
leaves only when the venue has said what became of it. Fills turn the
reservation into a holding at cost, and a sale's result is its proceeds less
that cost. When the venue has not said, nothing is made up: the order stays,
and :meth:`OrderBook.unresolved` names it, which stops new exposure.

A book is not ``opened`` until a person has entered what each venue held before
it existed (``scripts/kill_switch.py opening``). Until then there is no telling
how much is at risk, so new exposure is stopped.
"""

from __future__ import annotations

import copy
import math
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

# An order still marked as being sent after this long means that GRID never
# wrote down what happened to it (a crash, or a database that was away).
RESULT_DUE = timedelta(minutes=2)

_SLACK = 1e-9


class OrderRefused(Exception):
    """An order must not be sent. The text says why."""


def _amount(name: str, value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} is not a number")
    number = float(value)
    if not math.isfinite(number) or number < 0:
        raise ValueError(f"{name} is not usable")
    return number


_ORDER_NUMBERS = ("usd", "qty", "got_qty", "got_usd")
_ORDER_TEXTS = ("venue", "market", "side", "status", "ref", "why", "at")


# Every venue GRID can send a real order to. The opening receipt has to cover all of them.
VENUES = ("hyperliquid", "kalshi", "pmxt", "polymarket", "robinhood", "solana")
OPENING_MAX_AGE = timedelta(hours=1)


def new_book() -> dict[str, Any]:
    """``opened`` is the time of the opening receipt, ``clocks`` when each market's position was last read."""
    return {"orders": {}, "holdings": {}, "clocks": {}, "opened": ""}


def check_holdings(holdings: Any) -> dict[str, dict[str, float]]:
    """Return holdings by ``venue:market`` if they make sense, or raise ValueError."""
    if not isinstance(holdings, dict):
        raise ValueError("holdings are not usable")
    for market, holding in holdings.items():
        if not all(market.partition(":")) or not isinstance(holding, dict) or set(holding) != {"qty", "cost"}:
            raise ValueError(f"the holding {market} is not usable")
        for name, value in holding.items():
            _amount(name, value)
        if holding["qty"] <= 0:
            raise ValueError(f"the holding {market} has no quantity")
    return holdings


def check_book(book: Any) -> dict[str, Any]:
    """Return a saved book if every value in it makes sense, or raise ValueError. An empty value is not a book."""
    if not isinstance(book, dict) or set(book) != set(new_book()):
        raise ValueError("the saved order book is not usable")
    if not isinstance(book["orders"], dict) or not isinstance(book["clocks"], dict):
        raise ValueError("the saved order book is not usable")
    if book["opened"] != "" and datetime.fromisoformat(book["opened"]).tzinfo is None:
        raise ValueError("the opening time is not usable")
    for at in book["clocks"].values():
        _amount("at", at)
    check_holdings(book["holdings"])
    for order_id, order in book["orders"].items():
        uuid.UUID(order_id)
        if not isinstance(order, dict) or set(order) != {*_ORDER_NUMBERS, *_ORDER_TEXTS}:
            raise ValueError("a saved order is not usable")
        for name in _ORDER_NUMBERS:
            _amount(name, order[name])
        if (
            not all(isinstance(order[name], str) for name in _ORDER_TEXTS)
            or not order["venue"] or not order["market"].startswith(order["venue"] + ":")
            or order["side"] not in ("buy", "sell", "cut") or order["status"] not in ("sending", "resting", "unknown")
            or datetime.fromisoformat(order["at"]).tzinfo is None
        ):
            raise ValueError("a saved order is not usable")
    return book


class OrderBook:
    """Orders by id and holdings by market. Every method changes only this object."""

    def __init__(self, saved: dict[str, Any] | None = None) -> None:
        book = new_book() if saved is None else copy.deepcopy(check_book(saved))
        self.opened: str = book["opened"]
        self.clocks: dict[str, float] = book["clocks"]
        self.orders: dict[str, dict[str, Any]] = book["orders"]
        self.holdings: dict[str, dict[str, float]] = book["holdings"]

    def saved(self) -> dict[str, Any]:
        return copy.deepcopy(
            {"orders": self.orders, "holdings": self.holdings, "clocks": self.clocks, "opened": self.opened}
        )

    # ── What is at risk ───────────────────────────────────────────────

    def exposure(self) -> float:
        return sum(o["usd"] for o in self.orders.values()) + sum(h["cost"] for h in self.holdings.values())

    def markets(self) -> set[str]:
        return {o["market"] for o in self.orders.values() if o["usd"] > 0} | set(self.holdings)

    def unresolved(self) -> str | None:
        """Name the first order whose outcome is not known, or None."""
        now = datetime.now(timezone.utc)
        for order_id, order in self.orders.items():
            late = now - datetime.fromisoformat(order["at"]) > RESULT_DUE
            # A resting buy is fully reserved. A resting exit has a result still to come.
            if order["status"] == "unknown" or (late and (order["status"] == "sending" or order["side"] != "buy")):
                return f"{order['market']} order {order_id}: {order['why'] or 'its result was never recorded'}"
        return None

    def open_with(self, receipt: Any) -> None:
        """A person enters what every venue shows: holdings at cost, and that no order is open.

        ``receipt`` is ``{"as_of": time, "venues": {venue: {"source": text,
        "open_orders": 0, "holdings": {market: {"qty": n, "cost": n}}}}}``.
        Every venue has to be there, also one that holds nothing. Works once.
        """
        if self.opened:
            raise OrderRefused("the opening holdings were entered before. Use settle to correct one")
        if self.orders:
            raise OrderRefused(f"orders are open, settle them first: {', '.join(self.orders)}")
        try:
            as_of, venues = datetime.fromisoformat(receipt["as_of"]), receipt["venues"]
            if not timedelta(0) <= datetime.now(timezone.utc) - as_of <= OPENING_MAX_AGE:
                raise ValueError("as_of is not within the last hour")
            if missing := set(VENUES) - set(venues):
                raise ValueError(f"venues are missing: {', '.join(sorted(missing))}")
            holdings = {}
            for name, venue in venues.items():
                if set(venue) != {"source", "open_orders", "holdings"} or not str(venue["source"] or "").strip():
                    raise ValueError(f"{name} needs source, open_orders and holdings")
                if isinstance(venue["open_orders"], bool) or venue["open_orders"] != 0:
                    raise ValueError(f"{name} has open orders. Let them finish or cancel them, then read it again")
                holdings |= {f"{name}:{market}": holding for market, holding in venue["holdings"].items()}
            self.holdings = copy.deepcopy(check_holdings(holdings))
        except (AttributeError, KeyError, TypeError, ValueError) as exc:
            raise OrderRefused(f"the opening receipt is not usable: {exc}") from None
        self.opened = as_of.isoformat()

    # ── The life of an order ──────────────────────────────────────────

    def open(self, order_id: str, *, venue: str, market: str, side: str, usd: float, qty: float,
             ref: str) -> None:
        """Write down an order that is about to be sent.

        ``side`` is ``buy`` (adds exposure), ``sell`` (sells ``qty`` of a
        holding, see :meth:`selling`) or ``cut`` (the venue enforces
        reduce-only).
        """
        if side == "sell" and _amount("qty", qty) <= 0:
            raise OrderRefused("the sale has no quantity")
        self.orders[order_id] = {
            "venue": venue, "market": market, "side": side, "usd": _amount("usd", usd) if side == "buy" else 0.0,
            "qty": _amount("qty", qty), "got_qty": 0.0, "got_usd": 0.0, "status": "sending", "ref": ref, "why": "",
            "at": datetime.now(timezone.utc).isoformat(),
        }

    def selling(self, market: str) -> float:
        """The quantity that open sells of a market can still take, resting ones included."""
        return sum(max(0.0, o["qty"] - o["got_qty"]) for o in self.orders.values()
                   if o["market"] == market and o["side"] == "sell")

    def refuse(self, order_id: str) -> None:
        """The venue definitely did not take the order."""
        self.orders.pop(order_id, None)

    def rest(self, order_id: str, ref: str = "") -> None:
        """The venue has the order and it is not finished."""
        if order := self.orders.get(order_id):
            order.update(status="resting", ref=ref or order["ref"], why="")

    def lose_track(self, order_id: str, why: str, ref: str = "") -> None:
        if order := self.orders.get(order_id):
            order.update(status="unknown", ref=ref or order["ref"], why=why[:200])

    def fill(self, order_id: str, qty: float, usd: float, done: bool) -> float:
        """Take in the venue's running totals for an order and return the profit or loss they add.

        ``qty`` and ``usd`` count the whole order so far, so the same receipt
        again adds nothing, and a higher amount for the same quantity (a fee
        that came later) adds only the difference. Totals that went down are
        an older receipt or a correction. There is no telling which, so the
        order stays unresolved until the venue's totals fit again.
        """
        order = self.orders.get(order_id)
        if order is None:
            return 0.0
        new_qty = _amount("filled quantity", qty) - order["got_qty"]
        new_usd = _amount("filled amount", usd) - order["got_usd"]
        if new_qty < -_SLACK * order["got_qty"] or new_usd < -_SLACK * order["got_usd"]:
            self.lose_track(order_id, "the venue's totals went down")
            return 0.0
        new_qty, new_usd = max(0.0, new_qty), max(0.0, new_usd)
        market, result = order["market"], 0.0
        holding = self.holdings.get(market)
        if order["side"] == "buy":
            if new_qty > 0:
                holding = holding or {"qty": 0.0, "cost": 0.0}
                self.holdings[market] = {"qty": holding["qty"] + new_qty, "cost": holding["cost"] + new_usd}
            elif holding:
                holding["cost"] += new_usd
            else:
                result = -new_usd  # what it bought is sold already
            order["usd"] = max(0.0, order["usd"] - new_usd)
        elif new_qty > 0:
            if holding is None or holding["qty"] * (1 + _SLACK) < new_qty:
                self.lose_track(order_id, "sold, but GRID has no cost for it")
                return 0.0
            share = min(1.0, new_qty / holding["qty"])
            result = new_usd - holding["cost"] * share
            if share > 1 - _SLACK:
                self.holdings.pop(market)
            else:
                self.holdings[market] = {"qty": holding["qty"] - new_qty, "cost": holding["cost"] * (1 - share)}
        else:
            result = new_usd
        order.update(got_qty=order["got_qty"] + new_qty, got_usd=order["got_usd"] + new_usd)
        if done:
            self.orders.pop(order_id)
        else:
            self.rest(order_id)
        return result

    def finish(self, order_id: str, result: float, qty: float, cost: float, at: float) -> float:
        """Take a venue's own result for a finished order, and the position at time ``at``.

        A position older than the last one does not replace it, also when the
        last one was flat. Two different positions at one time are a
        contradiction, and the order stays unresolved.
        """
        order = self.orders.get(order_id)
        if order is None:
            return 0.0
        market = order["market"]
        last = self.clocks.get(market, -1.0)
        new = {"qty": _amount("qty", qty), "cost": _amount("cost", cost)} if qty else None
        if _amount("at", at) == last and new != self.holdings.get(market):
            self.lose_track(order_id, "the venue shows two different positions at one time")
            return 0.0
        if at > last:
            self.clocks[market] = at
            self.holdings.pop(market, None)
            if new:
                self.holdings[market] = new
        self.orders.pop(order_id)
        return result

    def settle(self, key: str, result: float) -> float:
        """A person says how an order (by id) or a holding (by market) ended."""
        if self.orders.pop(key, None) is None and self.holdings.pop(key, None) is None:
            raise OrderRefused(f"no open order or holding is called {key}")
        return result
