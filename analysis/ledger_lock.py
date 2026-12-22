"""One writer at a time for a factory ledger file.

A factory ledger (``analysis.ledger_steered_exploration.Ledger``) is byte-checked before every append, so a second
writer that read it before the first one appended is refused. That does not order two writers that both read first
and then both append, nor two processes that each pick "the next run" from the same ledger. Every command that may
append to a factory ledger therefore takes this lock **before it opens the ledger** and keeps it until it is done:

    with ledger_lock(ledger_path):
        ledger = Ledger(ledger_path, anchor=anchor_path)
        ...

The lock is an exclusive ``flock`` on ``<resolved ledger path>.lock``, so every path to the same ledger file meets at
one lock. It is never waited for: a second writer is refused (:class:`LedgerBusy`). The lock is advisory. Code that
calls the ledger's Python API directly, outside the factory commands, has to take it too.
"""
from __future__ import annotations

import contextlib
import fcntl
import os
from pathlib import Path


class LedgerBusy(RuntimeError):
    """Another writer holds the ledger's lock."""


def lock_path(ledger_path: str | Path) -> Path:
    return Path(str(Path(ledger_path).resolve()) + ".lock")


@contextlib.contextmanager
def ledger_lock(ledger_path: str | Path):
    path = lock_path(ledger_path)
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise LedgerBusy(f"another writer holds the lock of {Path(ledger_path).name}") from None
        yield path
    finally:
        os.close(fd)  # closing the descriptor releases the lock
