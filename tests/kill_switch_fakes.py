"""An in-memory stand-in for ``oracle.breaker_store.BreakerStore``."""

from __future__ import annotations

import copy

from oracle.breaker_store import BreakerState, BreakerStateUnavailable


class FakeStore:
    """One saved row that outlives the breaker objects reading it, and can go down."""

    def __init__(self, down: bool = False) -> None:
        self.row = BreakerState()
        self.down = down

    def read(self) -> BreakerState:
        if self.down:
            raise BreakerStateUnavailable("database is down")
        return copy.deepcopy(self.row)

    def update(self, change) -> BreakerState:
        self.row = change(self.read())
        return self.row
