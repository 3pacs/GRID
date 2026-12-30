"""Guard: no new reader takes "the latest" options row without an age limit.

Days captured from Schwab are hidden from every served or stored reader
(``store/options_provenance.py``), and the core names have been captured from
Schwab since 2026-11-21. So "the latest visible row" of SPY can be weeks old,
and a reader that does not check its date reports November as today.

What is scanned: every SQL expression outside ``tests/`` and ``migrations/`` that is
built from a ``VISIBLE_*`` / ``LATEST_*`` options fragment and asks for the newest
row (``ORDER BY <day> DESC ... LIMIT``, ``MAX(<day>)``, or a ``LATEST_*`` fragment).
It passes when the SQL bounds the day on both sides or names one day
(``BETWEEN``, ``>= :floor`` with ``<= :as_of``, ``= :day``; a row dated in the future
must not stand for today either), or when the enclosing
function ages the row with ``store.availability`` (``dated_reading`` or ``freshness``).

Everything else must be listed below with the reason, and the lists may only shrink.

Known limits: the guard sees that the age helper is called, not that its answer is
used, and it does not see SQL whose fragment sits in a variable. Review covers those.
"""

from __future__ import annotations

import ast
import pathlib
import re
import warnings
from collections import Counter

REPO = pathlib.Path(__file__).resolve().parent.parent
SKIP_DIRS = {"tests", "migrations", "notebooks", "pwa", "node_modules", ".git", ".venv", "venv",
             "__pycache__", "site-packages"}
SANCTIONED = {"store/options_provenance.py"}
_LATEST = {"LATEST_DAILY_SIGNALS", "LATEST_SIGNAL_EACH_TICKER"}
_FRAGMENTS = _LATEST | {"VISIBLE_DAILY_SIGNALS", "VISIBLE_SNAPSHOTS", "VISIBLE_SNAPSHOTS_ALL"}
_DAY = r"(?:\w+\.)?(?:signal_date|snap_date)"
_NEWEST = re.compile(r"\bORDER\s+BY\b[^)]*?" + _DAY + r"\s+DESC\b.*?\bLIMIT\b|\bMAX\(\s*" + _DAY, re.I | re.S)
_ONE_DAY_OR_BOTH = re.compile(_DAY + r"\s*(?:BETWEEN\b|=\s*:)", re.I)
_FROM_BELOW = re.compile(_DAY + r"\s*>=?\s*[:\w(]", re.I)
_FROM_ABOVE = re.compile(_DAY + r"\s*<=?\s*[:\w(]", re.I)

# Checks the row's age in its own code instead of through store/availability.py.
OWN_AGE_CHECK: dict[str, int] = {
    "analysis/thesis_scorer.py::_score_dealer_gamma": 1,
    "analysis/thesis_scorer.py::_score_vanna_charm": 1,
    "intelligence/sentiment_scorer.py::_score_put_call_ratio": 1,
}

# Takes the newest visible row at any age, and was read on 2026-12-29: an old row there is not
# passed off as current. The reason sits beside each entry. A new reader does not belong here:
# bind ``store.options_age.options_window`` instead.
SHOWS_ITS_DATE: dict[str, int] = {
    # Answers for one stored day and returns that day as snap_date.
    "api/routers/derivatives.py::get_oi_heatmap": 1,
    "api/routers/derivatives.py::get_skew": 1,
    "api/routers/derivatives.py::get_term_structure": 1,
    "api/routers/derivatives.py::get_vol_surface": 1,
    # Every row carries its signal_date.
    "api/routers/derivatives.py::get_overview": 1,
    "api/routers/derivatives.py::get_signals": 1,
    # One ticker's dated history; the market list beside it is bounded.
    "api/routers/options.py::get_options_signals": 1,
    # Returns the date with a freshness state; _grid_decision_stack scores only a recent day.
    "api/routers/dad.py::_latest_options_context": 1,
    # Labelled descriptive context with its date and age_days, never an anchor or an attribution input.
    "intelligence/postmortem.py::<module>": 2,
}

# Its caller decides on the row's day before using any value.
AGED_BY_ITS_CALLER: dict[str, int] = {
    # OracleEngine.decision_time_options_read refuses a row of another market session.
    "oracle/engine.py::<module>": 1,
    # paper_log/gex_levels/preopen.py excludes the session as stale_chain.
    "paper_log/gex_levels/chain.py::<module>": 1,
}

# Unbounded and unused: score_old_theses, its only caller, is held (THESIS_SCORING_HELD).
# Bound it in the change that lifts the hold.
HELD: dict[str, int] = {
    "intelligence/thesis_tracker.py::_get_spy_price_near": 1,
}
# Lists dated days since a start date; no row stands for today.
DATED_HISTORY: dict[str, int] = {
    "api/routers/dad.py::_options_history_context": 1,
    "intelligence/event_sequence.py::_pull_options_events": 1,
}
LISTED = {**OWN_AGE_CHECK, **SHOWS_ITS_DATE, **AGED_BY_ITS_CALLER, **HELD, **DATED_HISTORY}


def _flatten(node: ast.AST) -> str | None:
    """The text of a string concatenation, with each fragment as ``{NAME}``; None if it has no fragment."""
    parts: list[str] = []

    def walk(n: ast.AST) -> None:
        if isinstance(n, ast.BinOp) and isinstance(n.op, ast.Add):
            walk(n.left)
            walk(n.right)
        elif isinstance(n, ast.Constant) and isinstance(n.value, str):
            parts.append(n.value)
        elif isinstance(n, (ast.Name, ast.Attribute)):
            parts.append("{" + (n.id if isinstance(n, ast.Name) else n.attr) + "}")
        else:
            parts.append(" ")

    walk(node)
    sql = "".join(parts)
    return sql if any("{" + name + "}" in sql for name in _FRAGMENTS) else None


def _takes_newest_at_any_age(sql: str) -> bool:
    newest = any("{" + name + "}" in sql for name in _LATEST) or bool(_NEWEST.search(sql))
    bounded = _ONE_DAY_OR_BOTH.search(sql) or (_FROM_BELOW.search(sql) and _FROM_ABOVE.search(sql))
    return newest and not bounded


def _ages_the_row(func: ast.AST) -> bool:
    return any(isinstance(n, ast.Call)
               and getattr(n.func, "id", getattr(n.func, "attr", None)) in {"freshness", "dated_reading"}
               for n in ast.walk(func))


def scan(source: str) -> Counter[str]:
    """Reads at any age, counted by enclosing function (``<module>`` outside one)."""
    found: Counter[str] = Counter()

    def visit(node: ast.AST, func: ast.AST | None) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            func = node
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
            sql = _flatten(node)
            if sql is not None:
                if _takes_newest_at_any_age(sql) and not (func is not None and _ages_the_row(func)):
                    found[getattr(func, "name", "<module>")] += 1
                return
        for child in ast.iter_child_nodes(node):
            visit(child, func)

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", SyntaxWarning)
        visit(ast.parse(source), None)
    return found


def reads_at_any_age() -> dict[str, int]:
    found: dict[str, int] = {}
    for path in REPO.rglob("*.py"):
        rel = path.relative_to(REPO)
        if SKIP_DIRS.intersection(rel.parts) or rel.as_posix() in SANCTIONED:
            continue
        source = path.read_text(encoding="utf-8", errors="ignore")
        if not any(name in source for name in _FRAGMENTS):
            continue
        for func, n in scan(source).items():
            found[rel.as_posix() + "::" + func] = n
    return found


def test_no_new_reader_takes_the_latest_options_row_at_any_age() -> None:
    over = {where: n for where, n in reads_at_any_age().items() if n > LISTED.get(where, 0)}
    assert not over, (
        f"Takes the newest visible options row without both day bounds: {over}. Schwab days are hidden, so that row "
        "can be weeks old. Bound the day in the SQL (signal_date "
        "BETWEEN :floor AND :as_of, store.options_age.options_window), or select it and age it with "
        "store.availability.dated_reading, and serve no current value when it is stale."
    )


def test_listed_readers_are_still_there() -> None:
    assert len(LISTED) == sum(map(len, (OWN_AGE_CHECK, SHOWS_ITS_DATE, AGED_BY_ITS_CALLER, HELD, DATED_HISTORY)))
    found = reads_at_any_age()
    old = {w: (n, found.get(w, 0)) for w, n in LISTED.items() if found.get(w, 0) != n}
    assert not old, f"List out of date (listed, found): {old}; lower or delete the entry"


_HEAD = 'def f(c):\n    return c.execute(visible_sql("SELECT put_call_ratio, signal_date FROM " + '


def test_scanner_flags_unbounded_reads_and_passes_bounded_ones() -> None:
    flagged = [
        'VISIBLE_DAILY_SIGNALS + " ods WHERE ticker = :t ORDER BY signal_date DESC LIMIT 1"))',
        'VISIBLE_DAILY_SIGNALS + " ods WHERE signal_date <= :d ORDER BY ods.signal_date DESC, created_at DESC LIMIT 1"))',
        'op.VISIBLE_DAILY_SIGNALS + " ods ORDER BY ticker, signal_date DESC LIMIT :n"))',
        'LATEST_DAILY_SIGNALS + " ods"))',
        # One bound is not enough: a row dated in the future would win.
        'VISIBLE_DAILY_SIGNALS + " ods WHERE signal_date >= :lo ORDER BY signal_date DESC LIMIT 1"))',
        'LATEST_DAILY_SIGNALS + " ods WHERE signal_date >= :lo"))',
    ]
    passed = [
        'VISIBLE_DAILY_SIGNALS + " ods WHERE signal_date <= :d AND signal_date >= :lo ORDER BY signal_date DESC LIMIT 1"))',
        'VISIBLE_DAILY_SIGNALS + " ods WHERE signal_date BETWEEN :a AND :b ORDER BY signal_date DESC LIMIT 1"))',
        'VISIBLE_SNAPSHOTS + " s WHERE snap_date = :d ORDER BY expiry"))',
        'VISIBLE_DAILY_SIGNALS + " ods ORDER BY signal_date DESC LIMIT 1"))\n    freshness(row[1], stale_after_days=5)',
        'VISIBLE_DAILY_SIGNALS + " ods ORDER BY signal_date DESC LIMIT 1"))\n    dated_reading(row[0], row[1])',
        'OTHER_TABLE + " t ORDER BY signal_date DESC LIMIT 1"))',
    ]
    for tail in flagged:
        assert scan(_HEAD + tail) == {"f": 1}, tail
    for tail in passed:
        assert not scan(_HEAD + tail), tail
    assert scan('Q = "SELECT MAX(snap_date) FROM " + VISIBLE_SNAPSHOTS + " s WHERE ticker = :t"') == {"<module>": 1}
