"""Where the overall kill switch keeps its state, so a restart or a deploy cannot clear it.

One row in ``risk_breaker_state`` (migration ``risk_breaker_state_20261229``),
shared by every process. ``oracle.risk.CircuitBreaker`` reads it before each
check and changes it under a row lock.

A state that cannot be read never means "off". A missing table, a missing row,
a database error or a value that makes no sense raises
:class:`BreakerStateUnavailable`, and the breaker treats that as stopped. When
a missing row is written to, it starts out stopped; only an explicit reset
turns it off.
"""

from __future__ import annotations

import json
import math
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

MISSING_STATE_REASON = "saved kill switch state was missing"

_TIMEOUTS = text(
    "SELECT set_config('lock_timeout', '5s', true), set_config('statement_timeout', '5s', true)"
)
_READ = text(
    "SELECT halted, halt_reason, last_halt_at, pnl_day, daily_pnl, total_pnl, positions, "
    "changed_by, updated_at FROM risk_breaker_state WHERE id = 1"
)
_LOCK = text(
    "SELECT halted, halt_reason, last_halt_at, pnl_day, daily_pnl, total_pnl, positions, "
    "changed_by, updated_at FROM risk_breaker_state WHERE id = 1 FOR UPDATE"
)
_CREATE_STOPPED = text(
    "INSERT INTO risk_breaker_state (id, halted, halt_reason, last_halt_at, changed_by) "
    "VALUES (1, TRUE, :reason, NOW(), 'breaker_store') ON CONFLICT (id) DO NOTHING"
)
_WRITE = text(
    "UPDATE risk_breaker_state SET halted = :halted, halt_reason = :halt_reason, "
    "last_halt_at = :last_halt_at, pnl_day = :pnl_day, daily_pnl = :daily_pnl, "
    "total_pnl = :total_pnl, positions = CAST(:positions AS JSONB), changed_by = :changed_by, "
    "updated_at = NOW() WHERE id = 1"
)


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
    changed_by: str = ""
    updated_at: datetime | None = None


def _state_from_row(row: Any) -> BreakerState:
    positions = row.positions
    if not isinstance(positions, dict):
        raise ValueError("positions is not an object")
    parsed = {
        str(market): {"size": float(p["size"]), "price": float(p["price"])}
        for market, p in positions.items()
    }
    numbers = [row.daily_pnl, row.total_pnl, *(v for p in parsed.values() for v in p.values())]
    if not isinstance(row.halted, bool) or not all(math.isfinite(n) for n in numbers):
        raise ValueError("a saved value is not usable")
    return BreakerState(
        halted=row.halted,
        halt_reason=row.halt_reason or "",
        last_halt_at=row.last_halt_at,
        pnl_day=row.pnl_day,
        daily_pnl=float(row.daily_pnl),
        total_pnl=float(row.total_pnl),
        positions=parsed,
        changed_by=row.changed_by or "",
        updated_at=row.updated_at,
    )


class BreakerStore:
    """Reads and writes the one ``risk_breaker_state`` row."""

    def __init__(self, engine_factory: Callable[[], Engine]) -> None:
        self._engine_factory = engine_factory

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
            raise BreakerStateUnavailable(f"{type(exc).__name__}: {exc}") from exc

    def update(self, change: Callable[[BreakerState], BreakerState]) -> BreakerState:
        """Apply ``change`` to the saved state under a row lock and return the result."""
        try:
            with self._engine_factory().begin() as conn:
                conn.execute(_TIMEOUTS)
                state = change(self._locked(conn))
                conn.execute(_WRITE, {
                    "halted": state.halted,
                    "halt_reason": state.halt_reason,
                    "last_halt_at": state.last_halt_at,
                    "pnl_day": state.pnl_day,
                    "daily_pnl": state.daily_pnl,
                    "total_pnl": state.total_pnl,
                    "positions": json.dumps(state.positions, allow_nan=False),
                    "changed_by": state.changed_by,
                })
            return state
        except Exception as exc:  # noqa: BLE001 — the caller must know it was not saved
            raise BreakerStateUnavailable(f"{type(exc).__name__}: {exc}") from exc

    @staticmethod
    def _locked(conn: Connection) -> BreakerState:
        conn.execute(_CREATE_STOPPED, {"reason": MISSING_STATE_REASON})
        return _state_from_row(conn.execute(_LOCK).one())
