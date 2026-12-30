"""The retired Twelve Data price bridge writes nothing (R1, #1084).

``scripts/backfill_resolved_series_from_ticker_metrics.sql`` copied unadjusted
closes from ``ticker_metrics_daily`` into the adjusted ``<ticker>_full`` panels.
A systemd timer still runs the file by name, so it stays as a read-only no-op.
The database test runs the real file over rows the old version copied: a panel
that fell behind, a new panel with no rows, and a pinned raw-close panel.
It skips without PostgreSQL (``GRID_TEST_DB_URL``).
"""

from __future__ import annotations

import re
from datetime import date
from pathlib import Path
from uuid import uuid4

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

SQL_FILE = Path(__file__).resolve().parent.parent / "scripts" / "backfill_resolved_series_from_ticker_metrics.sql"

_DDL = (
    """CREATE TABLE source_catalog (
           id SERIAL PRIMARY KEY, name TEXT NOT NULL UNIQUE, base_url TEXT, cost_tier TEXT,
           latency_class TEXT, pit_available BOOLEAN, revision_behavior TEXT, trust_score TEXT,
           priority_rank INTEGER, active BOOLEAN)""",
    "CREATE TABLE feature_registry (id SERIAL PRIMARY KEY, name TEXT NOT NULL UNIQUE)",
    """CREATE TABLE resolved_series (
           id BIGSERIAL PRIMARY KEY, feature_id INTEGER NOT NULL REFERENCES feature_registry(id),
           obs_date DATE NOT NULL, release_date DATE NOT NULL, vintage_date DATE NOT NULL,
           value DOUBLE PRECISION NOT NULL, source_priority_used INTEGER NOT NULL,
           conflict_flag BOOLEAN NOT NULL DEFAULT FALSE, resolution_version INTEGER NOT NULL DEFAULT 1,
           UNIQUE (feature_id, obs_date, vintage_date))""",
    # migrations/0025_ticker_metrics_daily.sql
    """CREATE TABLE ticker_metrics_daily (
           id SERIAL PRIMARY KEY, ticker TEXT NOT NULL, obs_date DATE NOT NULL,
           shares_outstanding BIGINT, close_price NUMERIC, market_cap_usd NUMERIC, source TEXT,
           as_of TIMESTAMPTZ DEFAULT NOW(), UNIQUE (ticker, obs_date))""",
)
_TABLES = ("source_catalog", "feature_registry", "resolved_series", "ticker_metrics_daily")
LAST_RESOLVED = date(2026, 3, 31)
CLOSES = (
    ("HON", date(2026, 4, 1), 212.5, "twelvedata_universe_backfill"),  # hon_full ends the day before
    ("NEWCO", date(2026, 4, 1), 41.0, "twelvedata_backfill"),          # newco_full has no rows yet
    ("SPY", date(2026, 4, 1), 560.0, "twelvedata_universe_backfill"),
)


def _snapshot(engine: Engine) -> dict[str, list[str]]:
    with engine.connect() as conn:
        return {
            table: sorted(conn.execute(text(f'SELECT t::text FROM "{table}" t')).scalars())
            for table in _TABLES
        }


def _run_file(engine: Engine) -> None:
    raw = engine.raw_connection()
    try:
        with raw.cursor() as cur:
            cur.execute(SQL_FILE.read_text(encoding="utf-8"))
        raw.commit()
    finally:
        raw.close()


def test_the_bridge_leaves_every_table_unchanged(pg_engine: Engine) -> None:
    schema = f"tmd_bridge_{uuid4().hex[:12]}"
    with pg_engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(pg_engine.url, connect_args={"options": f"-csearch_path={schema}"})
    try:
        with engine.begin() as conn:
            for ddl in _DDL:
                conn.execute(text(ddl))
            for name in ("hon_full", "newco_full", "spy_full"):
                fid = conn.execute(
                    text("INSERT INTO feature_registry (name) VALUES (:n) RETURNING id"), {"n": name}).scalar_one()
                if name != "newco_full":
                    conn.execute(
                        text("INSERT INTO resolved_series (feature_id, obs_date, release_date, vintage_date, value, "
                             "source_priority_used) VALUES (:f, :d, :d, :d, 1.0, 1)"),
                        {"f": fid, "d": LAST_RESOLVED},
                    )
            for ticker, obs_date, close, source in CLOSES:
                conn.execute(
                    text("INSERT INTO ticker_metrics_daily (ticker, obs_date, close_price, source) "
                         "VALUES (:t, :d, :c, :s)"),
                    {"t": ticker, "d": obs_date, "c": close, "s": source},
                )
        before = _snapshot(engine)
        _run_file(engine)
        _run_file(engine)
        assert _snapshot(engine) == before
    finally:
        engine.dispose()
        with pg_engine.begin() as conn:
            conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))


def test_the_file_is_one_read_only_transaction() -> None:
    """Runs without a database, so a returning write fails the ordinary suite too."""
    code = re.sub(r"--[^\n]*", "", SQL_FILE.read_text(encoding="utf-8"))
    statements = [" ".join(s.split()) for s in code.split(";") if s.strip()]
    assert statements[0] == "BEGIN TRANSACTION READ ONLY"
    assert statements[-1] == "COMMIT"
    assert all(s.startswith("SELECT ") for s in statements[1:-1]), statements
