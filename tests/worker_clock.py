"""Give ``scripts.worker`` a clock of its own in a test.

``worker.time`` is the process-wide ``time`` module. Patching ``sleep`` on it also catches every other
thread in the test process: on 2026-12-29 a 30-second wait from another test's leftover thread was
counted as the worker's own (GRID #1951, first CI run at a190543b).
"""

from __future__ import annotations

import time
from types import SimpleNamespace

import pytest

from scripts import worker


def own_clock(monkeypatch: pytest.MonkeyPatch, **replaced) -> None:
    """Replace functions such as ``sleep`` or ``monotonic`` for scripts.worker only."""
    unknown = [name for name in replaced if not hasattr(time, name)]
    assert not unknown, f"time has no {unknown}"
    monkeypatch.setattr(worker, "time", SimpleNamespace(**{**vars(time), **replaced}))
