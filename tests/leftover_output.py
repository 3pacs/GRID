"""Keeps output from a thread that an earlier test left running out of the current test's capsys.

GRID's console log sink (config.scrubbed_stderr) looks sys.stderr up on every line, and capsys swaps sys.stderr for the
length of a test. So a background thread that outlives its test writes into whichever later test is capturing at that
moment. That test then fails on a line it never wrote, once in a few hundred runs: on 2026-12-29 a log line ahead of the
JSON receipt failed test_qq_publication_cleanup.py on main, while the same code passed in the other suite run.

Every thread remembers the test it was started in, and a thread it starts belongs to the same test. A pooled worker
belongs to the test that submitted the work it is running. A thread started by a wider fixture (class, module, package,
session) belongs to every test in that fixture's scope, because those tests share it on purpose. When a thread writes to a capsys stream during any other
test, the text goes to the real stderr instead, and the run's summary names the test that left the thread behind.
"""
from __future__ import annotations

import collections
import contextlib
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

from _pytest.capture import CaptureIO

OUTSIDE = "<no test: started at import or between tests>"

current_test: str = OUTSIDE
shared_scope: str | None = None  # node id prefix of the wider fixture being set up, if any
diverted: collections.Counter[str] = collections.Counter()

_thread_start = threading.Thread.start
_submit = ThreadPoolExecutor.submit
_capture_write = CaptureIO.write


def owner() -> str:
    """The test the running code belongs to, or ``<scope>*`` for a thread that a wider fixture shares."""
    thread = threading.current_thread()
    if thread is not threading.main_thread():
        return getattr(thread, "_grid_test", OUTSIDE)
    return current_test if shared_scope is None else f"{shared_scope}*"


def _is_current(test: str) -> bool:
    if test.endswith("*") and current_test != OUTSIDE:
        return current_test.startswith(test[:-1])
    return test == current_test


@contextlib.contextmanager
def fixture_setup(scope: str, nodeid: str):
    """While a wider fixture is set up, threads it starts belong to its whole scope."""
    global shared_scope
    before = shared_scope
    if scope == "function":
        shared_scope = None
    else:
        separator = "::" if scope in ("class", "module") else "/"
        shared_scope = "" if scope == "session" or nodeid in ("", ".") else nodeid + separator
    try:
        yield
    finally:
        shared_scope = before


def _start(self):
    self._grid_test = owner()
    return _thread_start(self)


def _submit_owned(self, fn, /, *args, **kwargs):
    test = owner()

    def owned(*a, **k):
        threading.current_thread()._grid_test = test
        return fn(*a, **k)

    return _submit(self, owned, *args, **kwargs)


def _write(self, text):
    test = owner()
    if _is_current(test):
        return _capture_write(self, text)
    diverted[test] += 1
    if sys.__stderr__ is not None:
        sys.__stderr__.write(text)
    return len(text)


def install() -> None:
    threading.Thread.start = _start
    ThreadPoolExecutor.submit = _submit_owned
    CaptureIO.write = _write


def summary_lines(counts) -> list[str]:
    return [f"{n:5d} write(s) from a thread left by {test}" for test, n in sorted(counts.items())]
