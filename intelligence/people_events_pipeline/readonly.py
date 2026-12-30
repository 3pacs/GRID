"""The only database access in this package: read-only, bounded, outside the backup window.

Guards, each enforced in code (not by convention):

* ``assert_db_window_open`` refuses to run between 03:30 and 10:30 UTC
  (the nightly ``pg_dump`` and its tail; see the GRID migration/backup note).
* Every session sets ``default_transaction_read_only=on``,
  ``statement_timeout=20s`` and ``lock_timeout=2s`` and the connection is
  checked to really be read-only before the first query.
* ``guard_sql`` rejects any statement that is not a single ``SELECT``/``WITH``
  or that names ``raw_series`` or a never-a-channel table.
* Queries are keyed on indexed columns: ``signal_sources`` by
  ``source_type`` (leading column of its unique index) plus a
  ``signal_date`` floor and a row ``LIMIT``.
"""

from __future__ import annotations

import re
from datetime import datetime, time, timezone
from typing import Any

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Connection, Engine

from intelligence.people_events_pipeline.adapters import NEVER_A_CHANNEL, SIGNAL_SOURCE_COLUMNS, SOURCE_SPECS
from store.institutional_holdings import REPORTED_HOLDINGS

BACKUP_WINDOW_UTC = (time(3, 30), time(10, 30))
STATEMENT_TIMEOUT_MS = 20_000
LOCK_TIMEOUT_MS = 2_000

_FORBIDDEN_TABLES = frozenset({"raw_series"}) | NEVER_A_CHANNEL
_WRITE_WORDS = re.compile(
    r"\b(INSERT|UPDATE|DELETE|MERGE|ALTER|CREATE|DROP|TRUNCATE|GRANT|REVOKE|COPY|VACUUM|ANALYZE|REFRESH|CALL|DO|LOCK"
    r"|INTO|SET_CONFIG|NEXTVAL|SETVAL|DBLINK|LO_IMPORT|LO_EXPORT|PG_TERMINATE_BACKEND|PG_CANCEL_BACKEND"
    r"|PG_ADVISORY_LOCK|PG_RELOAD_CONF|PG_READ_FILE|PG_WRITE_FILE)\b",
    re.IGNORECASE,
)


class WindowClosed(RuntimeError):
    pass


def assert_db_window_open(now: datetime | None = None) -> None:
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    lo, hi = BACKUP_WINDOW_UTC
    if lo <= now.time() < hi:
        raise WindowClosed(
            f"refusing database reads at {now:%H:%M}Z: 03:30-10:30Z is the backup window"
        )


def guard_sql(sql: str) -> str:
    body = sql.strip().rstrip(";")
    if ";" in body:
        raise ValueError("one statement only")
    if not re.match(r"^\s*(SELECT|WITH)\b", body, re.IGNORECASE):
        raise ValueError("read-only module: only SELECT/WITH statements")
    if _WRITE_WORDS.search(body):
        raise ValueError("read-only module: statement contains a write keyword")
    words = {w.lower() for w in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", body)}
    hit = words & _FORBIDDEN_TABLES
    if hit:
        raise ValueError(f"read-only module: forbidden table(s) {sorted(hit)}")
    return body


def readonly_engine(url: str, *, statement_timeout_ms: int = STATEMENT_TIMEOUT_MS) -> Engine:
    options = (
        f"-c default_transaction_read_only=on -c statement_timeout={int(statement_timeout_ms)} "
        f"-c lock_timeout={LOCK_TIMEOUT_MS} -c idle_in_transaction_session_timeout=60000 "
        "-c application_name=people_events_dry_run"
    )
    return create_engine(url, connect_args={"options": options}, pool_pre_ping=True, pool_size=1, max_overflow=0)


def _query(conn: Connection, sql: str, params: dict[str, Any]) -> pd.DataFrame:
    assert_db_window_open()  # re-checked per statement: a long run must not drift into the window
    result = conn.execute(text(guard_sql(sql)), params)
    return pd.DataFrame(result.fetchall(), columns=list(result.keys()))


def _assert_read_only(conn: Connection) -> None:
    value = conn.execute(text("SHOW transaction_read_only")).scalar()
    if str(value).lower() != "on":
        raise RuntimeError("connection is not read-only; refusing to continue")


_SIGNAL_SOURCES_SQL = """
    SELECT id, source_type, source_id, ticker, signal_date, signal_type, signal_value, created_at
    FROM signal_sources
    WHERE source_type = :source_type AND signal_date >= :since
    ORDER BY id
    LIMIT :limit
"""
_SIGNAL_SOURCES_COUNT_SQL = """
    SELECT count(*) AS n, min(signal_date) AS min_date, max(signal_date) AS max_date
    FROM signal_sources WHERE source_type = :source_type
"""
_HOLDINGS_SQL = """
    SELECT id, cik, holder_name, ticker, cusip, shares_held, value_usd, report_date, filed_date, source, created_at
    FROM """ + REPORTED_HOLDINGS + """
    WHERE report_date >= :since
    ORDER BY id
    LIMIT :limit
"""
# Positions a replacement run changed and that was not undone (undo takes the mark
# away), and rows the live 13F writer removed or changed for an amendment
# (``sec_13f_live.LIVE_RUN_PREFIX``; it sets no mark). A row's archived identity
# and its present one both count: a correction can change the CUSIP.
_HAS_HOLDINGS_CORRECTIONS_SQL = """
    SELECT count(*) AS n FROM information_schema.tables
    WHERE table_schema = current_schema()
      AND table_name IN ('institutional_holdings_replaced', 'institutional_holdings_checks')
"""
_HOLDINGS_CORRECTIONS_SQL = """
    SELECT r.cik, r.holder_name, r.ticker, r.cusip, r.report_date, r.replaced_at AS corrected_at
    FROM institutional_holdings_replaced r
    LEFT JOIN institutional_holdings_checks c
      ON c.run_id = r.run_id AND c.cik = r.cik AND c.report_date = r.report_date
    WHERE r.report_date >= :since AND (c.run_id IS NOT NULL OR r.run_id LIKE '13f-live-%')
    UNION ALL
    SELECT h.cik, h.holder_name, h.ticker, h.cusip, h.report_date, r.replaced_at AS corrected_at
    FROM institutional_holdings_replaced r
    LEFT JOIN institutional_holdings_checks c
      ON c.run_id = r.run_id AND c.cik = r.cik AND c.report_date = r.report_date
    JOIN institutional_holdings h ON h.id = r.row_id
    WHERE r.report_date >= :since AND r.change = 'updated'
      AND (c.run_id IS NOT NULL OR r.run_id LIKE '13f-live-%')
"""
_IDENTIFIERS_SQL = """
    SELECT entity_id, id_scheme, id_value, valid_from, valid_to, is_primary, conflict_flag
    FROM security_identifiers
    WHERE id_scheme IN ('ticker', 'cik')
"""
_MASTER_COUNT_SQL = "SELECT count(*) AS entities, count(cik) AS with_cik FROM security_master"
_PEOPLE_EVENTS_COUNT_SQL = """
    SELECT channel, count(*) AS n, count(security_id) AS with_security_id
    FROM people_events GROUP BY channel ORDER BY channel
"""
_PEOPLE_EVENTS_HAS_V2_SQL = """
    SELECT count(*) AS n FROM information_schema.columns
    WHERE table_schema = current_schema() AND table_name = 'people_events' AND column_name = 'superseded_at'
"""
_PEOPLE_EVENTS_TOTAL_SQL = "SELECT count(*) AS n FROM people_events"
# Every version (current, superseded, retracted): the plan needs them all to
# compute each key's version floor.
_PEOPLE_EVENTS_ROWS_V2_SQL = """
    SELECT channel, dedup_key, known_at, known_at_basis, source_refs, content_hash, actor_id, actor_id_basis,
           entity_cik, superseded_at, retracted_at
    FROM people_events
    ORDER BY id
"""
_PEOPLE_EVENTS_ROWS_V1_SQL = """
    SELECT channel, dedup_key, known_at, known_at_basis, source_refs, actor_id, actor_id_basis, entity_cik
    FROM people_events
    ORDER BY id
"""
STREAM_BATCH = 50_000


def _stream(conn: Connection, sql: str, params: dict[str, Any]) -> pd.DataFrame:
    """A guarded SELECT read through a server-side cursor in batches (no row cap, bounded memory per fetch)."""
    assert_db_window_open()
    result = conn.execution_options(stream_results=True, max_row_buffer=STREAM_BATCH).execute(
        text(guard_sql(sql)), params)
    cols = list(result.keys())
    parts = []
    while True:
        assert_db_window_open()  # a long read must not drift into the backup window
        chunk = result.fetchmany(STREAM_BATCH)
        if not chunk:
            break
        parts.append(pd.DataFrame(chunk, columns=cols))
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=cols)


_PEOPLE_EVENTS_ROWS_V2_BY_CHANNEL_SQL = """
    SELECT channel, dedup_key, known_at, known_at_basis, source_refs, content_hash, actor_id, actor_id_basis,
           entity_cik, superseded_at, retracted_at
    FROM people_events
    WHERE channel = :channel
"""  # no ORDER BY: current rows and version floors are order-independent


def read_stored_rows(url: str, channels: list[str], *, now: datetime | None = None) -> pd.DataFrame:
    """Every stored version (current, superseded, retracted) of ``channels``, streamed, no cap.

    The stored-row reader incremental planning needs once the table holds
    millions of rows (design doc D11): ``plan.build_write_plan`` diffs
    against it and computes each key's version floor from it. v2 schema only.
    """
    assert_db_window_open(now)
    engine = readonly_engine(url)
    try:
        with engine.connect() as conn:
            _assert_read_only(conn)
            if int(_query(conn, _PEOPLE_EVENTS_HAS_V2_SQL, {}).iloc[0]["n"]) == 0:
                raise RuntimeError("people_events has no v2 columns; apply people_events_v2_20261001 first")
            parts = [_stream(conn, _PEOPLE_EVENTS_ROWS_V2_BY_CHANNEL_SQL, {"channel": c}) for c in channels]
    finally:
        engine.dispose()
    parts = [p for p in parts if not p.empty]
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()


def read_security_identifiers(url: str, *, now: datetime | None = None) -> pd.DataFrame:
    """``security_identifiers`` (ticker/cik schemes) for ``security.resolve_securities``."""
    assert_db_window_open(now)
    engine = readonly_engine(url)
    try:
        with engine.connect() as conn:
            _assert_read_only(conn)
            return _stream(conn, _IDENTIFIERS_SQL, {})
    finally:
        engine.dispose()


def read_inputs(url: str, *, since: Any, limit_per_source: int, source_types: list[str] | None = None,
                holdings_since: Any = None, now: datetime | None = None) -> dict[str, Any]:
    """Everything the dry run needs from the database, in one read-only session."""
    assert_db_window_open(now)
    engine = readonly_engine(url)
    out: dict[str, Any] = {"source_counts": {}, "frames": {}}
    try:
        with engine.connect() as conn:
            _assert_read_only(conn)
            types = source_types or sorted(SOURCE_SPECS)
            frames = []
            for st in types:
                out["source_counts"][st] = _query(conn, _SIGNAL_SOURCES_COUNT_SQL, {"source_type": st}).iloc[0].to_dict()
                frames.append(_query(conn, _SIGNAL_SOURCES_SQL,
                                     {"source_type": st, "since": since, "limit": limit_per_source}))
            frames = [f for f in frames if not f.empty]
            out["frames"]["signal_sources"] = (pd.concat(frames, ignore_index=True) if frames
                                               else pd.DataFrame(columns=SIGNAL_SOURCE_COLUMNS))
            out["frames"]["institutional_holdings"] = _query(
                conn, _HOLDINGS_SQL, {"since": holdings_since or since, "limit": limit_per_source})
            if int(_query(conn, _HAS_HOLDINGS_CORRECTIONS_SQL, {}).iloc[0]["n"]) == 2:
                out["frames"]["holdings_corrections"] = _stream(      # no cap: a missing one would backdate a change
                    conn, _HOLDINGS_CORRECTIONS_SQL, {"since": holdings_since or since})
            out["frames"]["security_identifiers"] = _query(conn, _IDENTIFIERS_SQL, {})
            out["security_master"] = _query(conn, _MASTER_COUNT_SQL, {}).iloc[0].to_dict()
            out["people_events_counts"] = _query(conn, _PEOPLE_EVENTS_COUNT_SQL, {}).to_dict("records")
            out["people_events_total"] = int(_query(conn, _PEOPLE_EVENTS_TOTAL_SQL, {}).iloc[0]["n"])
            v2 = int(_query(conn, _PEOPLE_EVENTS_HAS_V2_SQL, {}).iloc[0]["n"]) > 0
            # Streamed, no cap: a partial view of stored rows would make every
            # "would write" count wrong.
            out["frames"]["people_events"] = _stream(
                conn, _PEOPLE_EVENTS_ROWS_V2_SQL if v2 else _PEOPLE_EVENTS_ROWS_V1_SQL, {})
            out["people_events_schema"] = "v2" if v2 else "v1"
    finally:
        engine.dispose()
    return out
