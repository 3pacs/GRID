"""Guard: no new read of ``oracle_predictions`` that goes around the Schwab filter.

Since 2026-11-23 the Oracle engine reads Schwab-captured options rows (the
owner's private use, ``store.options_provenance.ORACLE_READS_SCHWAB``) and tags
what it builds from them in ``flow_context``. Those predictions reach admin
requests only. Every reader that serves people reads through
``VISIBLE_ORACLE_PREDICTIONS`` (or ``oracle_predictions_from(include_schwab)``
in a route that knows its viewer). That covers API routes, the MCP server, chat
and LLM context, postmortem narratives, tables copied for serving, and every
shared aggregate and its caches.

This test scans every Python module outside ``tests/`` and ``migrations/`` for
SQL text that names ``oracle_predictions`` after ``FROM`` or ``JOIN``, and
freezes the reads that may stay raw, each with its reason. Counts may only go
down. Modules that serve people (``api/``, ``astrogrid_api/``,
``mcp_server.py``) may have none. A new raw read fails the build: route it
through the fragment, or add it here with a reason that says why no Schwab
value can leave through it.

Same scanner rules and limits as ``tests/test_options_raw_read_guard.py``:
string constants only (docstrings excluded). A table name assembled at run time
is not seen.

One such read is deliberate and pinned elsewhere: the admin-only confidence
cells (``intelligence/admin_confidence.py``) read every forecast through
``raw_confidence.fairly_graded_calls(include_private=True)``, which swaps the
fragment for the plain table. ``tests/test_admin_confidence.py`` fails when any
other caller asks for that, and when anything but the admin-only route reads
what the build stores.
"""

from __future__ import annotations

import ast
import pathlib
import re
import warnings

REPO = pathlib.Path(__file__).resolve().parent.parent
SKIP_DIRS = {"tests", "migrations", "notebooks", "pwa", "node_modules", ".git", ".venv", "venv",
             "__pycache__", "site-packages"}
SANCTIONED = {"store/options_provenance.py"}
SERVING = ("api/", "astrogrid_api/", "mcp_server.py")
_GAP = r"(?:\s|/\*.*?\*/|--[^\n]*(?:\n|$))+"
_RAW_READ = re.compile(
    r"\b(?:FROM|JOIN)" + _GAP + r'(?:"?public"?\s*\.\s*)?"?oracle_predictions\b"?', re.I | re.S)

# Raw reads allowed on 2026-11-23. Lower or delete an entry when a file moves
# onto the fragment. Only the Oracle's own work may stay raw: writing, scoring
# and enriching its rows, learning its weights, and naming its tickers. Every
# aggregate whose result is shared (scoreboard, evidence, calibration, realized
# alpha, hypothesis and Brier trackers) reads the public cohort, because a mean
# over a single Schwab-built prediction gives its entry back (Codex review
# 6027282293).
ALLOWED_RAW_READS: dict[str, tuple[int, str]] = {
    "oracle/engine.py": (1, "the writer: dedup of its own rows"),
    "evaluation/realized_outcomes.py": (3, "the grader: writes outcomes back onto the same rows, appends rescores (by range or by id list)"),
    "oracle/trace_evolver.py": (3, "weight evolution inside the Oracle; stores weights, not predictions"),
    "oracle/model_evolver.py": (1, "model evolution inside the Oracle; stores models, not predictions"),
    "oracle/publish.py": (1, "reads back the AstroGrid row it just inserted (never Schwab-built)"),
    "scripts/score_oracle_trades.py": (10, "grading CLI scorecard and the frozen 2026-11 rescores"),
    "scripts/backfill_oracle_prediction_context.py": (1, "enriches the same rows in place"),
    "scripts/backfill_oracle_closes.py": (1, "ticker universe only (DISTINCT ticker)"),
    "ingestion/yfinance_pull.py": (1, "ticker universe only (DISTINCT ticker)"),
    # Operator-run offline research reports: the owner's own use, not served or stored.
    "scripts/backtest_intelligence.py": (2, "operator-run offline backtest report"),
    "scripts/walk_forward_profitability.py": (3, "operator-run offline walk-forward report"),
    "scripts/walk_forward_validate.py": (2, "operator-run offline walk-forward report"),
    "scripts/realized_outcome_parity.py": (1, "operator-run READ ONLY grading parity report; not served or stored"),
    "scripts/rescore_stale_zero_misses.py": (2, "operator-run #1583 rescore: checks and fingerprints the rows it must leave unchanged; stores only exploratory rescores, serves nothing"),
}


def _docstring_ids(tree: ast.AST) -> set[int]:
    ids: set[int] = set()
    for node in ast.walk(tree):
        body = getattr(node, "body", None)
        if isinstance(body, list):
            for stmt in body:
                if isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Constant) \
                        and isinstance(stmt.value.value, str):
                    ids.add(id(stmt.value))
    return ids


def raw_reads() -> dict[str, int]:
    found: dict[str, int] = {}
    for path in REPO.rglob("*.py"):
        rel = path.relative_to(REPO)
        if SKIP_DIRS.intersection(rel.parts) or rel.as_posix() in SANCTIONED:
            continue
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", SyntaxWarning)
                tree = ast.parse(path.read_text(encoding="utf-8"))
        except (SyntaxError, UnicodeDecodeError):
            continue
        skip = _docstring_ids(tree)
        count = sum(len(_RAW_READ.findall(node.value)) for node in ast.walk(tree)
                    if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in skip)
        if count:
            found[rel.as_posix()] = count
    return found


def test_no_new_raw_oracle_prediction_reads() -> None:
    over = {path: n for path, n in raw_reads().items() if n > ALLOWED_RAW_READS.get(path, (0, ""))[0]}
    assert not over, (
        "Raw read of oracle_predictions (Schwab-built predictions would reach non-admin readers): "
        f"{over}. Read through VISIBLE_ORACLE_PREDICTIONS / oracle_predictions_from(include_schwab), "
        "or add an ALLOWED_RAW_READS entry saying why no Schwab value can leave through it."
    )


def test_allowed_entries_are_still_accurate() -> None:
    found = raw_reads()
    stale = {path: (n, found.get(path, 0)) for path, (n, _why) in ALLOWED_RAW_READS.items()
             if found.get(path, 0) != n}
    assert not stale, f"ALLOWED_RAW_READS out of date (allowed, found): {stale}; lower or delete the entry"


def test_serving_modules_have_no_allowed_raw_reads() -> None:
    serving = [path for path in ALLOWED_RAW_READS if path.startswith(SERVING)]
    assert not serving, f"modules that serve people may not read oracle_predictions raw: {serving}"
    assert all(why for _n, why in ALLOWED_RAW_READS.values())


def test_scanner_sees_aliased_quoted_and_commented_reads() -> None:
    for sql in ("SELECT 1 FROM oracle_predictions", "SELECT 1 FROM oracle_predictions p",
                'SELECT 1 JOIN "oracle_predictions" op', "SELECT 1 FROM /* x */ oracle_predictions",
                "SELECT 1 FROM -- x\n oracle_predictions", "select 1 from public.oracle_predictions"):
        assert _RAW_READ.search(sql), sql
    for sql in ("SELECT 1 FROM oracle_prediction_rescores", "INSERT INTO oracle_predictions VALUES (1)",
                "SELECT 1 FROM my_oracle_predictions",
                "SELECT 1 FROM (SELECT schwab_o.* FROM x schwab_o) oracle_predictions"):
        assert not _RAW_READ.search(sql), sql
