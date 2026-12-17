"""Shared test seam for Hermes repair tests: a fresh repair ledger per test.

Every repair path reads ``scripts.hermes_repair_ledger.LEDGER`` at call time,
so installing a new ``RepairLedger`` is all a test needs to start from what a
new process starts with. The ledger's two outside policies are given
explicitly: ``holds`` (registry holds; default none) and ``slow`` (too slow
for a repair; default none). ``store`` is the event store adapter
(``MemoryEventStore`` by default, so stored events are exercised too).
"""
from __future__ import annotations

from typing import Any, Callable

from scripts import hermes_repair_ledger as ledger_mod
from scripts.hermes_repair_store import MemoryEventStore


def install_ledger(
    monkeypatch: Any,
    *,
    store: Any = "memory",
    holds: Callable[[], dict[str, str]] | None = None,
    slow: Callable[[str, Any], str | None] | None = None,
) -> ledger_mod.RepairLedger:
    """Install and return a fresh ledger; ``store=None`` means no event store."""
    if store == "memory":
        store = MemoryEventStore()

    def open_store(_engine: Any) -> Any:
        if store is None:
            raise RuntimeError("no repair event store in this test")
        return store

    ledger = ledger_mod.RepairLedger(
        open_store=open_store, holds=holds or (lambda: {}), slow=slow,
    )
    monkeypatch.setattr(ledger_mod, "LEDGER", ledger)
    return ledger


def reset_fixers_memory(monkeypatch: Any) -> None:
    """The caches hermes_fixers keeps outside the ledger, as a new process has them."""
    from scripts import hermes_fixers as hf

    monkeypatch.setattr(hf, "_DIAGNOSIS_CACHE", {})
    monkeypatch.setattr(hf, "_THROTTLED_WARNINGS", {})
    monkeypatch.setattr(hf, "_UNROUTED_FAILURES_REPORTED", {})
    monkeypatch.setattr(hf, "_SCHEDULED_RUNS",
                        {"runs": {}, "good_at": None, "attempt_at": None, "failed_reads": 0})


def in_flight(source: str) -> bool:
    """True while the process's ledger holds an in-flight claim for ``source``."""
    view = ledger_mod.LEDGER.view(source)
    return view is not None and view.in_flight is not None


def take_over(source: str, thread: int | None = None) -> int:
    """A fresher attempt takes ``source``'s in-flight claim (as after a
    takeover of a dead worker's claim); returns the new token."""
    from datetime import datetime, timezone

    ledger = ledger_mod.LEDGER
    view = ledger.view(source)
    if view is not None and view.in_flight is not None:
        ledger.release(source, view.in_flight.token)
    token = ledger.claim(source, datetime.now(timezone.utc), thread=thread)
    assert isinstance(token, int), token
    return token
