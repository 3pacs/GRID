"""Where the overall kill switch keeps its state, so a restart or a deploy cannot clear it.

One row in ``risk_breaker_state`` (migration ``risk_breaker_state_20261229``),
shared by every process. ``oracle.risk.CircuitBreaker`` reads it before each
check and changes it under a row lock.

A state that cannot be read never means "off". A missing table, a missing row,
a database error or a value that makes no sense raises
:class:`BreakerStateUnavailable`, and the breaker treats that as stopped. When
a missing row is written to, it starts out stopped; only an explicit reset
turns it off.

Every change is also a row in ``risk_breaker_events``, saved in the same
transaction. Its id makes a change count once, even when it is saved again
from disk (``oracle/breaker_pending.py``) after an unclear answer.
"""

from __future__ import annotations

import json
import math
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from oracle.breaker_pending import BreakerEvent, PendingEvents
from oracle.order_book import OrderRefused, check_book, new_book

MISSING_STATE_REASON = "saved kill switch state was missing"

_TIMEOUTS = text(
    "SELECT set_config('lock_timeout', '5s', true), set_config('statement_timeout', '5s', true)"
)
_READ = text(
    "SELECT halted, halt_reason, last_halt_at, pnl_day, daily_pnl, total_pnl, positions, order_book, folder_ready, real_money_cap, "
    "changed_by, updated_at FROM risk_breaker_state WHERE id = 1"
)
_LOCK = text(
    "SELECT halted, halt_reason, last_halt_at, pnl_day, daily_pnl, total_pnl, positions, order_book, folder_ready, real_money_cap, "
    "changed_by, updated_at FROM risk_breaker_state WHERE id = 1 FOR UPDATE"
)
_CREATE_STOPPED = text(
    "INSERT INTO risk_breaker_state (id, halted, halt_reason, last_halt_at, changed_by) "
    "VALUES (1, TRUE, :reason, NOW(), 'breaker_store') ON CONFLICT (id) DO NOTHING"
)
_WRITE = text(
    "UPDATE risk_breaker_state SET halted = :halted, halt_reason = :halt_reason, "
    "last_halt_at = :last_halt_at, pnl_day = :pnl_day, daily_pnl = :daily_pnl, "
    "total_pnl = :total_pnl, positions = CAST(:positions AS JSONB), "
    "order_book = CAST(:order_book AS JSONB), folder_ready = :folder_ready, real_money_cap = :real_money_cap, changed_by = :changed_by, "
    "updated_at = NOW() WHERE id = 1"
)

_RECORD_EVENT = text(
    "INSERT INTO risk_breaker_events (id, kind, reason, changed_by, regime, pnl, position_delta, price, event_at) "
    "VALUES (CAST(:id AS UUID), :kind, :reason, :by, :regime, :pnl, :position_delta, :price, "
    "CAST(:at AS TIMESTAMPTZ))"
)
_HAS_EVENT = text("SELECT 1 FROM risk_breaker_events WHERE id = CAST(:id AS UUID)")


class BreakerStateUnavailable(RuntimeError):
    """The saved kill switch state could not be read or written."""


@dataclass
class BreakerState:
    """Everything the breaker must remember across a restart."""

    halted: bool = False
    halt_reason: str = ""
    last_halt_at: datetime | None = None
    pnl_day: date | None = None  # the New York day ``daily_pnl`` belongs to
    daily_pnl: float = 0.0
    total_pnl: float = 0.0
    positions: dict[str, dict[str, float]] = field(default_factory=dict)
    order_book: dict[str, Any] = field(default_factory=new_book)  # oracle.order_book.OrderBook
    folder_ready: bool = False  # the folder of unsaved stops was made (oracle/breaker_pending.py)
    real_money_cap: float = 0.0  # private: never in a log, event or status
    changed_by: str = ""
    updated_at: datetime | None = None


def safe_error(exc: BaseException) -> str:
    """Name a failure without its text, which can hold SQL, parameters and host names."""
    original = getattr(exc, "orig", None)
    code = getattr(original, "sqlstate", None) or getattr(original, "pgcode", None)
    return type(exc).__name__ + (f" (SQLSTATE {code})" if code else "")


def _checked(state: BreakerState) -> BreakerState:
    """Return ``state`` if every value makes sense, or raise ValueError."""
    exposure = sum(abs(p["size"] * p["price"]) for p in state.positions.values())
    numbers = [state.daily_pnl, state.total_pnl, state.real_money_cap, exposure, *(p["size"] for p in state.positions.values())]
    if (
        not isinstance(state.halted, bool)
        or not all(math.isfinite(n) for n in numbers)
        or state.real_money_cap < 0
        or not all(math.isfinite(p["price"]) and p["price"] > 0 for p in state.positions.values())
        or (state.pnl_day is not None and state.pnl_day > datetime.now(timezone.utc).date() + timedelta(days=1))
        or (state.last_halt_at is not None
            and (not isinstance(state.last_halt_at, datetime) or state.last_halt_at.tzinfo is None))
    ):
        raise ValueError("a saved value is not usable")
    check_book(state.order_book)
    return state


def _state_from_row(row: Any) -> BreakerState:
    positions = row.positions
    if not isinstance(positions, dict):
        raise ValueError("positions is not an object")
    parsed = {
        str(market): {"size": float(p["size"]), "price": float(p["price"])}
        for market, p in positions.items()
    }
    return _checked(BreakerState(
        halted=row.halted,
        halt_reason=row.halt_reason or "",
        last_halt_at=row.last_halt_at,
        pnl_day=row.pnl_day,
        daily_pnl=float(row.daily_pnl),
        total_pnl=float(row.total_pnl),
        positions=parsed,
        order_book=row.order_book,
        folder_ready=row.folder_ready,
        real_money_cap=float(row.real_money_cap),
        changed_by=row.changed_by or "",
        updated_at=row.updated_at,
    ))


class BreakerStore:
    """Reads and writes the one ``risk_breaker_state`` row."""

    def __init__(self, engine_factory: Callable[[], Engine], pending: PendingEvents) -> None:
        self._engine_factory = engine_factory
        self.pending = pending

    def read(self) -> BreakerState:
        """Return the saved state, or raise :class:`BreakerStateUnavailable`."""
        try:
            with self._engine_factory().begin() as conn:
                conn.execute(_TIMEOUTS)
                row = conn.execute(_READ).one_or_none()
            if row is None:
                raise BreakerStateUnavailable(MISSING_STATE_REASON)
            return _state_from_row(row)
        except BreakerStateUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001 — every failure means "unknown", never "off"
            raise BreakerStateUnavailable(safe_error(exc)) from None

    def update(self, change: Callable[[BreakerState], BreakerState], event: BreakerEvent) -> BreakerState:
        """Apply ``change`` to the saved state under a row lock and return the result.

        ``event`` describes the change. If it was already saved, nothing changes.
        OrderRefused from ``change`` passes through with nothing saved.
        """
        try:
            with self._engine_factory().begin() as conn:
                conn.execute(_TIMEOUTS)
                state = self._locked(conn)
                if conn.execute(_HAS_EVENT, {"id": event.id}).one_or_none() is not None:
                    return state
                state = _checked(change(state))
                conn.execute(_RECORD_EVENT, asdict(event))  # after the change, which may fill in the result
                conn.execute(_WRITE, {
                    "halted": state.halted,
                    "halt_reason": state.halt_reason,
                    "last_halt_at": state.last_halt_at,
                    "pnl_day": state.pnl_day,
                    "daily_pnl": state.daily_pnl,
                    "total_pnl": state.total_pnl,
                    "positions": json.dumps(state.positions, allow_nan=False),
                    "order_book": json.dumps(state.order_book, allow_nan=False),
                    "folder_ready": state.folder_ready,
                    "real_money_cap": state.real_money_cap,
                    "changed_by": state.changed_by,
                })
            return state
        except OrderRefused:
            raise  # nothing was saved, and nothing is wrong with the state
        except Exception as exc:  # noqa: BLE001 — the caller must know it was not saved
            raise BreakerStateUnavailable(safe_error(exc)) from None

    @staticmethod
    def _locked(conn: Connection) -> BreakerState:
        conn.execute(_CREATE_STOPPED, {"reason": MISSING_STATE_REASON})
        return _state_from_row(conn.execute(_LOCK).one())
