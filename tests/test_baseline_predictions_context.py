"""``scripts/baseline_predictions.get_grid_context`` reads tables GRID declares.

Four of its queries named a table (``signals``) or columns
(``analytical_snapshots.ticker`` / ``data``, ``oracle_predictions.call`` /
``setup``) that no schema file or migration has. Each raised, was logged at
debug level and left its section out, so the "augmented" prompt carried almost
no GRID data and did not say so.

The fake connection refuses a statement that names a column its table does not
declare, which is how PostgreSQL failed these reads. The regime query has its
own tests and is not checked here.
"""

from __future__ import annotations

import importlib
import re
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

from store.options_provenance import VISIBLE_ORACLE_PREDICTIONS

REPO = Path(__file__).resolve().parents[1]
DECLARED_IN = {
    "signal_registry": "schema.sql",
    "signal_sources": "schema.sql",
    "oracle_predictions": "oracle/engine.py",
    "dealer_gex_daily": "migrations/versions/god_view_market_tables_20260918.py",
}


def _declared_columns(table: str) -> set[str]:
    source = (REPO / DECLARED_IN[table]).read_text(encoding="utf-8")
    ddl = re.search(
        rf"CREATE TABLE IF NOT EXISTS {table} \((.*?)\n\s*\)(?:;|\s*\n?\s*\"\"\")", source, re.S,
    ).group(1)
    columns = set(re.findall(r"^\s*([a-z_0-9]+)\s+[A-Z]", ddl, re.M))
    if table == "dealer_gex_daily":
        later = (REPO / "migrations/versions/godview_writers_20260926.py").read_text(encoding="utf-8")
        added = later.split("ALTER TABLE dealer_gex_daily", 1)[1].split('"""', 1)[0]
        columns |= set(re.findall(r"ADD COLUMN IF NOT EXISTS (\w+)", added))
    return columns


class _Conn:
    def __init__(self, rows: dict[str, list[tuple]]):
        self.rows, self.read = rows, []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def rollback(self):
        pass

    def execute(self, statement, params=None):
        sql = str(statement).replace(VISIBLE_ORACLE_PREDICTIONS, "")
        if "regime_history" in sql:
            return SimpleNamespace(fetchone=lambda: None)
        table = re.search(r"FROM\s+(\w+)", sql).group(1)
        # Keywords are upper case in these statements; binds and literals go first.
        names = set(re.findall(r"\b[a-z_][a-z_0-9]*\b", re.sub(r"'[^']*'|:\w+", " ", sql)))
        unknown = names - _declared_columns(table) - {table}
        assert not unknown, f"{table} has no {sorted(unknown)}"
        key = "social" if "'social'" in sql else table
        self.read.append(key)
        rows = self.rows.get(key, [])
        return SimpleNamespace(fetchall=lambda: rows)


def _context(monkeypatch, ticker="SPY", **rows) -> tuple[str, _Conn]:
    module = importlib.import_module("scripts.baseline_predictions")
    conn = _Conn(rows)
    monkeypatch.setattr(module, "engine", SimpleNamespace(connect=lambda: conn))
    errors: list[str] = []
    monkeypatch.setattr(
        module, "log", SimpleNamespace(debug=lambda msg, **kw: errors.append(msg.format(**kw))))
    context = module.get_grid_context(ticker)
    assert errors == []
    return context, conn


@pytest.mark.unit
@pytest.mark.parametrize("table", sorted(DECLARED_IN))
def test_the_declared_columns_are_found(table):
    assert {"ticker", "created_at"} <= _declared_columns(table)


@pytest.mark.unit
def test_every_section_reads_a_declared_table(monkeypatch):
    context, conn = _context(
        monkeypatch,
        signal_registry=[("DIRECTIONAL", "bullish", 0.62, "intelligence.news", "2026-12-20")],
        dealer_gex_daily=[(date(2026, 12, 18), "LONG_GAMMA", 1234.4, 601.5, 610.0, "modeled")],
        oracle_predictions=[
            ("CALL", "direction", date(2026, 12, 18), "hit", 2.5),
            ("PUT", "direction", date(2026, 12, 11), "miss", 0.0),
            ("CALL", "direction", date(2027, 1, 15), None, None),
        ],
        signal_sources=[("insider", "Example Officer", "BUY", date(2026, 12, 1), {"shares": 100})],
        social=[("reddit:a", "BULLISH", 0.7), ("reddit:b", "BEARISH", None)],
    )

    assert conn.read == [
        "signal_registry", "dealer_gex_daily", "oracle_predictions", "signal_sources", "social"]
    assert context.splitlines() == [
        "RECENT SIGNALS:",
        "  - DIRECTIONAL bullish (conf=62%) from intelligence.news @ 2026-12-20",
        "DEALER GAMMA (modeled, not measured; session 2026-12-18): LONG_GAMMA, net $1,234M per 1% move, "
        "flip 601.5, spot 610.0. Assumes dealers are long calls and short puts, "
        "Black-Scholes from each contract's IV",
        "RECENT ORACLE PREDICTIONS:",
        "  - CALL direction to 2026-12-18 → hit (+2.5%)",
        "  - PUT direction to 2026-12-11 → miss (+0.0%)",
        "  - CALL direction to 2027-01-15 → pending",
        "INSIDER/INSTITUTIONAL ACTIVITY:",
        "  - [insider] Example Officer BUY 2026-12-01: {'shares': 100}",
        "SOCIAL SIGNALS (trust-scored):",
        "  - reddit:a: BULLISH (trust=70%)",
        "  - reddit:b: BEARISH (trust=not scored yet)",
    ]


@pytest.mark.unit
def test_a_gamma_row_without_a_provenance_says_so(monkeypatch):
    context, _ = _context(
        monkeypatch, dealer_gex_daily=[(date(2026, 12, 18), "LONG_GAMMA", 1234.4, 601.5, 610.0, None)])
    assert "modeled, not measured" in context
    assert context.endswith("; this row has no writer receipt")


@pytest.mark.unit
def test_a_ticker_without_a_gamma_reading_says_so(monkeypatch):
    context, _ = _context(
        monkeypatch, ticker="AAA",
        signal_registry=[("DIRECTIONAL", "bullish", 0.62, "intelligence.news", "2026-12-20")])
    assert context.splitlines()[-1] == (
        "DEALER GAMMA: not available (no dealer_gex_daily reading for this ticker)")


@pytest.mark.unit
def test_nothing_recorded_keeps_the_empty_context(monkeypatch):
    context, _ = _context(monkeypatch)
    assert context == "(No GRID intelligence available for this ticker)"
