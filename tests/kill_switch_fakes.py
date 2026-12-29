"""An in-memory stand-in for ``oracle.breaker_store.BreakerStore``."""

from __future__ import annotations

import copy
import tempfile
from pathlib import Path

from oracle.breaker_pending import PendingEvents
from oracle.breaker_store import BreakerState, BreakerStateUnavailable


class FakeStore:
    """One saved row that outlives the breaker objects reading it, and can go down."""

    def __init__(self, down: bool = False) -> None:
        self.row = BreakerState()
        self.row.order_book["opened"] = True
        self.down = down
        self.write_down = False  # reads work, writes do not
        self.saved_ids: set[str] = set()
        self._folder = tempfile.TemporaryDirectory(prefix="kill-switch-")
        self.pending = PendingEvents(Path(self._folder.name) / "pending")
        self.pending.create()
        self.row.folder_ready = True

    def read(self) -> BreakerState:
        if self.down:
            raise BreakerStateUnavailable("database is down")
        return copy.deepcopy(self.row)

    def update(self, change, event) -> BreakerState:
        if self.write_down:
            raise BreakerStateUnavailable("write timed out")
        state = self.read()
        if event.id not in self.saved_ids:
            self.row = change(state)
            self.saved_ids.add(event.id)
        return copy.deepcopy(self.row)
