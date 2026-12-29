"""What GRID has at risk at each venue: orders whose outcome is open, and holdings at cost.

Part of the overall kill switch's saved state (``risk_breaker_state.order_book``),
so it is read and changed under the same row lock as the switch and its limits.

An order is written here before it is sent and reserves its full size. It
leaves only when the venue has said what became of it. Fills turn the
reservation into a holding at cost, and a sale's result is its proceeds less
that cost. When the venue has not said, nothing is made up: the order stays,
and :meth:`OrderBook.unresolved` names it, which stops new exposure.
"""

from __future__ import annotations

import copy
import math
from datetime import datetime, timedelta, timezone
from typing import Any

# An order still marked as being sent after this long means that GRID never
# wrote down what happened to it (a crash, or a database that was away).
RESULT_DUE = timedelta(minutes=2)

_SLACK = 1e-9


class OrderRefused(Exception):
    """An order must not be sent. The text says why."""


def _amount(name: str, value: Any) -> float:
    number = float(value)
    if not math.isfinite(number) or number < 0:
        raise ValueError(f"{name} is not usable")
    return number


def check_book(book: Any) -> dict[str, Any]:
    """Return a saved book if every value in it makes sense, or raise ValueError."""
    if not book:
        return {"orders": {}, "holdings": {}}
    if not isinstance(book, dict) or set(book) != {"orders", "holdings"}:
        raise ValueError("the saved order book is not usable")
    for order in book["orders"].values():
        for name in ("usd", "qty", "got_qty", "got_usd"):
            _amount(name, order[name])
        if datetime.fromisoformat(order["at"]).tzinfo is None or order["status"] not in ("sending", "resting", "unknown"):
            raise ValueError("a saved order is not usable")
    for holding in book["holdings"].values():
        _amount("qty", holding["qty"])
        _amount("cost", holding["cost"])
    return book


class OrderBook:
    """Orders by id and holdings by market. Every method changes only this object."""

    def __init__(self, saved: dict[str, Any] | None = None) -> None:
        book = copy.deepcopy(check_book(saved))
        self.orders: dict[str, dict[str, Any]] = book["orders"]
        self.holdings: dict[str, dict[str, float]] = book["holdings"]

    def saved(self) -> dict[str, Any]:
        return copy.deepcopy({"orders": self.orders, "holdings": self.holdings})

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

    # ── The life of an order ──────────────────────────────────────────

    def open(self, order_id: str, *, venue: str, market: str, side: str, usd: float, qty: float,
             held: float | None, ref: str) -> None:
        """Write down an order that is about to be sent.

        ``side`` is ``buy`` (adds exposure), ``sell`` (sells ``qty`` out of the
        ``held`` that the venue itself reports) or ``cut`` (the venue enforces
        reduce-only).
        """
        if side == "sell":
            going = sum(o["qty"] - o["got_qty"] for o in self.orders.values()
                        if o["market"] == market and o["side"] == "sell" and o["status"] != "resting")
            if held is None or _amount("qty", qty) <= 0 or qty > (_amount("held", held) - going) * (1 + _SLACK):
                raise OrderRefused(f"sells more {market} than the venue says is held and not already being sold")
        self.orders[order_id] = {
            "venue": venue, "market": market, "side": side, "usd": _amount("usd", usd) if side == "buy" else 0.0,
            "qty": _amount("qty", qty), "got_qty": 0.0, "got_usd": 0.0, "status": "sending", "ref": ref, "why": "",
            "at": datetime.now(timezone.utc).isoformat(),
        }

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
        again, or an older one, adds nothing.
        """
        order = self.orders.get(order_id)
        if order is None:
            return 0.0
        new_qty = _amount("filled quantity", qty) - order["got_qty"]
        new_usd = _amount("filled amount", usd) - order["got_usd"]
        result = 0.0
        if new_qty > 0:
            if new_usd < 0:
                raise ValueError("a filled amount went down")
            holding = self.holdings.get(order["market"], {"qty": 0.0, "cost": 0.0})
            if order["side"] == "buy":
                self.holdings[order["market"]] = {"qty": holding["qty"] + new_qty, "cost": holding["cost"] + new_usd}
                order["usd"] = max(0.0, order["usd"] - new_usd)
            elif holding["qty"] * (1 + _SLACK) < new_qty:
                self.lose_track(order_id, "sold, but GRID has no cost for it")
                return 0.0
            else:
                share = min(1.0, new_qty / holding["qty"])
                result = new_usd - holding["cost"] * share
                if share > 1 - _SLACK:
                    self.holdings.pop(order["market"])
                else:
                    self.holdings[order["market"]] = {
                        "qty": holding["qty"] - new_qty, "cost": holding["cost"] * (1 - share),
                    }
            order.update(got_qty=order["got_qty"] + new_qty, got_usd=order["got_usd"] + new_usd)
        if done:
            self.orders.pop(order_id)
        elif new_qty >= 0:
            self.rest(order_id)
        return result

    def finish(self, order_id: str, result: float, qty: float, cost: float) -> float:
        """Take a venue's own result for a finished order, and its position afterwards."""
        order = self.orders.pop(order_id, None)
        if order is None:
            return 0.0
        self.holdings.pop(order["market"], None)
        if qty > 0:
            self.holdings[order["market"]] = {"qty": _amount("qty", qty), "cost": _amount("cost", cost)}
        return result

    def settle(self, key: str, result: float) -> float:
        """A person says how an order (by id) or a holding (by market) ended."""
        if self.orders.pop(key, None) is None and self.holdings.pop(key, None) is None:
            raise OrderRefused(f"no open order or holding is called {key}")
        return result
