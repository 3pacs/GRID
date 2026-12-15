"""
GRID unified ingestion scheduler.

Orchestrates daily, weekly, monthly, and annual data pulls using the
``schedule`` library. Includes domestic (FRED, yfinance, EDGAR, options),
international (ECB, BCB, MAS, etc.), trade (Comtrade, CEPII, etc.),
and physical/alt data sources in a single scheduler.

Idempotency: uses ``_last_run`` timestamps to prevent duplicate pulls
if the server restarts mid-period. They are persisted to
``GRID_SCHEDULER_LAST_RUN_PATH`` (default
``~/.local/state/grid/scheduler_last_run.json``) and reloaded at startup.
DB failures during pulls are retried with exponential backoff.
"""

from __future__ import annotations

import hashlib
import json
import os
import socket
import threading
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import schedule
from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

# Track last successful run per schedule type for idempotency. Kept on disk:
# an in-memory-only dict made every restart forget the month, so from the
# 2nd onward any scheduler alive at the slot re-ran the whole monthly group
# (Comtrade ~25 min + ICIJ_Full ~70 min) daily. On 2026-11-05 that held the
# loop from 04:00Z past the 05:15Z yfinance morning slot.
_last_run: dict[str, str] = {}

_LAST_RUN_PATH_ENV = "GRID_SCHEDULER_LAST_RUN_PATH"


def _last_run_path() -> Path:
    """Where ``_last_run`` is persisted (env override, else XDG-style state dir)."""
    configured = os.environ.get(_LAST_RUN_PATH_ENV)
    if configured:
        return Path(configured).expanduser()
    return Path.home() / ".local" / "state" / "grid" / "scheduler_last_run.json"


def _load_last_run() -> dict[str, str]:
    """Read persisted run dates; a missing or unreadable file means 'never ran'."""
    path = _last_run_path()
    try:
        data = json.loads(path.read_text())
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as exc:
        log.warning("scheduler: ignoring unreadable run-date file {p}: {e}", p=path, e=str(exc))
        return {}
    if not isinstance(data, dict):
        log.warning("scheduler: ignoring run-date file {p}: not a JSON object", p=path)
        return {}
    loaded: dict[str, str] = {}
    for key, value in data.items():
        if not isinstance(key, str) or not isinstance(value, str):
            continue
        try:
            date.fromisoformat(value)
        except ValueError:
            continue
        loaded[key] = value
    return loaded


def _save_last_run() -> None:
    """Atomically persist ``_last_run``; failure is logged, never raised."""
    path = _last_run_path()
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp.write_text(json.dumps(_last_run, sort_keys=True))
        os.replace(tmp, path)
    except OSError as exc:
        log.warning(
            "scheduler: could not persist run dates to {p}: {e} — a restart "
            "this period may repeat the run", p=path, e=str(exc),
        )


def _should_run(key: str, period: str) -> bool:
    """Return True if the task hasn't run in the current period."""
    today = date.today()
    last = _last_run.get(key)
    if last is None:
        return True
    last_date = date.fromisoformat(last)
    if period == "day":
        return last_date < today
    elif period == "month":
        return (last_date.year, last_date.month) < (today.year, today.month)
    elif period == "year":
        return last_date.year < today.year
    return True


def _mark_run(key: str) -> None:
    """Record that a scheduled task ran successfully today."""
    _last_run[key] = date.today().isoformat()
    _save_last_run()


def _with_db_retry(fn, *args, max_retries: int = 3, **kwargs):
    """Execute fn with DB connection retry on failure (exponential backoff)."""
    for attempt in range(max_retries):
        try:
            return fn(*args, **kwargs)
        except Exception as exc:
            err_str = str(exc).lower()
            is_db_error = any(s in err_str for s in (
                "connection refused", "timeout", "could not connect",
                "server closed", "broken pipe", "connection reset",
            ))
            if is_db_error and attempt < max_retries - 1:
                wait = 2 ** (attempt + 1)
                log.warning(
                    "DB error in {fn} (attempt {a}/{m}), retrying in {w}s: {e}",
                    fn=fn.__name__, a=attempt + 1, m=max_retries, w=wait, e=str(exc),
                )
                time.sleep(wait)
            else:
                raise


# ── International/extended pull group infrastructure ──────────────────


_SOURCE_NAME_ALIASES: dict[str, tuple[str, ...]] = {
    # Scheduler display names drifted from source_catalog names over time.
    # Keep aliases narrow so one puller only advances its own source row.
    "Binance_Crypto": ("binance",),
    "Congress_Legislation": ("CONGRESS_GOV",),
    "Congress_Trading": ("CONGRESS_TRADING",),
    "DarkPool": ("DARKPOOL",),
    "EIA_Energy": ("EIA",),
    "Etherscan": ("etherscan",),
    "Export_Controls": ("BIS_EXPORT_CONTROLS",),
    "FEC_Campaign_Finance": ("FEC_CAMPAIGN_FINANCE",),
    "FINRA_Margin": ("FINRA_MARGIN",),
    "FMP_Earnings": ("fmp",),
    "Gov_Contracts": ("USASPENDING_GOV",),
    "Google_Trends_Daily": ("Google_Trends",),
    "Kalshi_Markets": ("Kalshi",),
    "NASA_FIRMS": ("nasa_firms",),
    "News_Scraper_RSS": ("NewsScraperRSS",),
    "NYFed": ("NY_Fed",),
    "Open_Meteo": ("open_meteo",),
    "Polygon": ("polygon",),
    "Prediction_Odds": ("Polymarket",),
    "Redfin_Housing": ("Redfin",),
    "SEC_Insider": ("SEC_INSIDER",),
    "Smart_Money": ("Social_Smart_Money",),
    "Tiingo_Fundamentals": ("TIINGO_FUNDAMENTALS",),
    "Tiingo_News": ("tiingo_news",),
    "Tiingo_Prices": ("TIINGO",),
    "USASpending": ("USASPENDING_GOV",),
    "Wikipedia_Pageviews": ("wikipedia_pageviews",),
    "Wikipedia_Topic_Pageviews": ("wikipedia_pageviews",),
    "WorldNews": ("WorldNewsAPI",),
    "yfinance_Earnings": ("yfinance_earnings",),
}


def _append_unique(values: list[str], value: Any) -> None:
    if not isinstance(value, str):
        return
    candidate = value.strip()
    if candidate and candidate.lower() not in {v.lower() for v in values}:
        values.append(candidate)


def _source_catalog_candidates(
    puller_name: str,
    puller_instance: Any | None = None,
) -> list[str]:
    """Return source_catalog name candidates for a scheduled puller."""
    candidates: list[str] = []
    _append_unique(candidates, puller_name)

    for attr in ("SOURCE_NAME", "source_name", "_source_name"):
        _append_unique(candidates, getattr(puller_instance, attr, None))

    for alias in _SOURCE_NAME_ALIASES.get(puller_name, ()):
        _append_unique(candidates, alias)

    if "_" in puller_name:
        _append_unique(candidates, puller_name.lower())
    return candidates


def _source_matches_skip(
    puller_name: str,
    puller_instance: Any,
    skip_sources: set[str],
) -> bool:
    """Return True when the puller or any canonical source alias is skipped."""
    skipped = {source.lower() for source in skip_sources}
    if not skipped:
        return False
    return any(
        candidate.lower() in skipped
        for candidate in _source_catalog_candidates(puller_name, puller_instance)
    )


def _resolve_source_catalog_entry(
    db_engine: Engine,
    puller_name: str,
    puller_instance: Any | None = None,
) -> tuple[int | None, str | None]:
    """Resolve a scheduled puller to source_catalog.id/name, best effort."""
    for source_name in _source_catalog_candidates(puller_name, puller_instance):
        try:
            with db_engine.connect() as conn:
                row = conn.execute(
                    text(
                        "SELECT id, name FROM source_catalog "
                        "WHERE LOWER(name) = LOWER(:name) LIMIT 1"
                    ),
                    {"name": source_name},
                ).fetchone()
            if row:
                return int(row[0]), str(row[1])
        except Exception as exc:
            log.debug(
                "Scheduler: source_catalog lookup failed for {p}/{s}: {e}",
                p=puller_name,
                s=source_name,
                e=str(exc),
            )
            break
    return None, None


def _touch_source_catalog_last_pull(
    db_engine: Engine,
    source_id: int | None,
    source_name: str | None,
    puller_name: str,
) -> None:
    """Advance source_catalog.last_pull_at after a successful pull."""
    if source_id is None:
        log.debug(
            "Scheduler: no source_catalog row resolved for {p}; last_pull_at not updated",
            p=puller_name,
        )
        return
    try:
        with db_engine.begin() as conn:
            conn.execute(
                text("UPDATE source_catalog SET last_pull_at = NOW() WHERE id = :id"),
                {"id": source_id},
            )
        log.debug(
            "Scheduler: touched source_catalog.last_pull_at for {p} -> {s}",
            p=puller_name,
            s=source_name or source_id,
        )
    except Exception as exc:
        log.warning(
            "Scheduler: failed to touch source_catalog.last_pull_at for {p}: {e}",
            p=puller_name,
            e=str(exc),
        )


def _extract_rows_inserted(result: Any) -> int | None:
    """Use the shared committed-write AND whole-universe coverage contract.

    Materialization totals preserve unknown commit counts as None; a SUMMARY
    may not hide deferred leaves or promote a known subtotal to a full total.
    """
    from ingestion.puller_run import extract_rows as _extract_rows

    return _extract_rows(result)


class PullerReportedFailure(RuntimeError):
    """A puller returned normally but reported that nothing succeeded."""


def _get_incremental_start(db_engine: Engine, source_name: str, overlap_days: int = 30) -> str:
    """Compute incremental start date for a source.

    Returns the most recent obs_date in raw_series for the source
    minus the overlap window, or a default historical start.
    """
    try:
        with db_engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT MAX(rs.obs_date) FROM raw_series rs "
                    "JOIN source_catalog sc ON rs.source_id = sc.id "
                    "WHERE sc.name = :name AND rs.pull_status = 'SUCCESS'"
                ),
                {"name": source_name},
            ).fetchone()
            if row and row[0]:
                start = row[0] - timedelta(days=overlap_days)
                return start.isoformat()
    except Exception as exc:
        # WARNING, not DEBUG: this fallback is a full-history re-pull. For
        # TIINGO this query timed out (120s) on every weekday run from at
        # least July to 2026-09-28 and nobody could see it (stale-sources
        # audit 2026-09-29); Tiingo no longer uses this path.
        log.warning(
            "Scheduler: incremental start date query failed for {s} -- falling "
            "back to a full-history pull from 1990-01-01: {e}",
            s=source_name, e=str(exc),
        )
    return "1990-01-01"


# ── Tiingo daily prices: own worker thread, off the sequential loop ─────
#
# Stale-sources audit 2026-09-29 (root cause 2): "Tiingo_Prices" sat in the
# middle of the sequential weekday "daily" group and took 10-14h every run
# (pull_log: 09:45-14:10 per run since at least 09-07), so every later
# puller in the group -- and, because this whole scheduler is one
# schedule.run_pending() loop, every later schedule job (the 22:00
# run_daily_pulls, sometimes the next morning's slots) -- waited for it.
# The slowness itself is fixed in TiingoPuller.pull_incremental (the old
# source-wide MAX(obs_date) "incremental" lookup timed out at 120s every
# run and fell back to 1990-01-01, re-pulling full history). This moves
# the pull onto its own daemon thread, started from its own schedule slot,
# so even a slow run can never hold the loop again.
#
# 20:05 America/New_York (00:05 UTC in EDT, 01:05 UTC in EST), Monday to
# Friday on the New York calendar. It was 23:30 UTC (19:30 EDT / 18:30 EST)
# until 2026-12-15: that put the whole run inside the forward-D1 price
# capture's 18:10 ET run in winter and beside its 19:20 run in summer, on the
# same Tiingo key (~4 req/s here plus up to 5 req/s there, above Tiingo's ~5
# req/s guidance; GRID #1129, owner decision on the #1709 review). 20:05 is
# after D (20:00 ET), when the capture has ended, after the 18:00 ET cut-off
# pull_incremental uses to decide the day's EOD bar should exist, and outside
# the 03:30-10:30 UTC pg_dump window, year round. A holiday run finds every
# ticker current and ends in seconds. grid-hermes' SmartScheduler "tiingo"
# entry (4h) is the backstop for a missed slot; both share one advisory lock,
# and the backstop is held 18:00-20:15 New York
# (smart_scheduler.tiingo_backstop_held) so it does not do the pull inside
# the capture's window instead.
TIINGO_PRICES_SLOT = "20:05"
TIINGO_PRICES_SLOT_TZ = "America/New_York"
TIINGO_PRICES_JOB = "Tiingo_Prices"

_tiingo_worker: threading.Thread | None = None
_tiingo_worker_guard = threading.Lock()


def _write_job_pull_log(
    db_engine: Engine,
    puller_name: str,
    source_id: int | None,
    started_at: datetime,
    status: str,
    rows_inserted: int | None,
    error: str | None,
) -> None:
    """One pull_log row at completion (no RUNNING row a restart could orphan)."""
    try:
        with db_engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO pull_log (puller_name, source_id, started_at, "
                    "completed_at, status, rows_inserted, error_message, node_name) "
                    "VALUES (:name, :sid, :started, :completed, :status, :rows, "
                    ":error, :node)"
                ),
                {
                    "name": puller_name,
                    "sid": source_id,
                    "started": started_at,
                    "completed": datetime.now(timezone.utc),
                    "status": status,
                    "rows": rows_inserted,
                    "error": error[:500] if error else None,
                    "node": socket.gethostname(),
                },
            )
    except Exception as exc:
        log.warning("Scheduler: pull_log write failed for {p}: {e}", p=puller_name, e=str(exc))


def run_tiingo_prices(db_engine: Engine, puller: Any | None = None) -> dict[str, Any]:
    """Run one incremental Tiingo daily-price pull (the worker thread body).

    Records the outcome in pull_log and advances source_catalog.last_pull_at
    only on complete, known-positive SUCCESS. A clean zero-write check keeps
    the NO_NEW_DATA log marker without freshness. A SKIPPED run (another
    process -- grid-hermes -- holds the Tiingo prices advisory lock) logs nothing.
    """
    started_at = datetime.now(timezone.utc)
    source_id: int | None = None
    source_name: str | None = None
    try:
        if puller is None:
            from ingestion.tiingo_pull import TiingoPuller

            puller = TiingoPuller(db_engine)
        source_id, source_name = _resolve_source_catalog_entry(
            db_engine, TIINGO_PRICES_JOB, puller,
        )
        result = puller.pull_incremental()
    except Exception as exc:
        log.error("{p} failed: {e}", p=TIINGO_PRICES_JOB, e=str(exc))
        _write_job_pull_log(db_engine, TIINGO_PRICES_JOB, source_id, started_at,
                            "FAILED", 0, f"{type(exc).__name__}: {exc}")
        return {"status": "FAILED", "error": str(exc)}

    from ingestion.puller_run import classify_outcome as _classify_outcome

    status, rows, note = _classify_outcome(result)
    normalized = dict(result) if isinstance(result, dict) else {}
    normalized.update(status=status, rows_inserted=rows)
    if note:
        normalized["reason" if status in {"SKIPPED", "NO_NEW_DATA"} else "error"] = note
    if status == "SKIPPED":
        log.info("{p} skipped: {r}", p=TIINGO_PRICES_JOB, r=note)
        return normalized
    if status == "SUCCESS":
        _touch_source_catalog_last_pull(db_engine, source_id, source_name, TIINGO_PRICES_JOB)
        _write_job_pull_log(db_engine, TIINGO_PRICES_JOB, source_id, started_at,
                            "SUCCESS", rows, None)
    elif status == "NO_NEW_DATA":
        _write_job_pull_log(db_engine, TIINGO_PRICES_JOB, source_id, started_at,
                            "SUCCESS", 0, f"NO_NEW_DATA: {note}")
    else:
        log_status = "PARTIAL" if status == "PARTIAL" else "FAILED"
        _write_job_pull_log(
            db_engine, TIINGO_PRICES_JOB, source_id, started_at, log_status, rows,
            note or f"pull_incremental status={status}",
        )
    return normalized


def _tiingo_worker_main(db_engine: Engine) -> None:
    try:
        run_tiingo_prices(db_engine)
    except Exception as exc:  # never let the thread die silently
        log.error("Tiingo prices worker crashed: {e}", e=str(exc))


def start_tiingo_prices_worker(db_engine: Engine) -> bool:
    """Schedule-slot entry point: start the Tiingo worker thread, return at once.

    Returns False (and starts nothing) if the previous slot's worker is
    still running -- one Tiingo price pull per process at a time.
    """
    global _tiingo_worker
    with _tiingo_worker_guard:
        if _tiingo_worker is not None and _tiingo_worker.is_alive():
            log.warning(
                "{p}: previous worker still running -- not starting another",
                p=TIINGO_PRICES_JOB,
            )
            return False
        worker = threading.Thread(
            target=_tiingo_worker_main, args=(db_engine,),
            name="tiingo-prices", daemon=True,
        )
        worker.start()
        _tiingo_worker = worker
    log.info("{p}: worker thread started", p=TIINGO_PRICES_JOB)
    return True


# Daily flow materialization (ingestion/flow_materializer.py::sync_all).
#
# sync_all turns signal_sources/raw_series into the insider_trades,
# congressional_trades, dark_pool_weekly, etf_flows and junction_point_readings
# tables the flows API reads. Other sync_all callers that exist in source:
#   * grid-hermes's daily-intel `flow_materialize` task (scripts/hermes_operator.py),
#     which is HELD (DAILY_INTEL_HOLD_REASONS) and does not run while
#     grid-hermes is off; and
#   * a host systemd unit, grid-flow-materializer.timer (every 30 min, oneshot
#     from the OLD checkout /home/grid/grid_v4/grid_repo at 5facbdf0, not
#     tracked under server_setup/). Operator receipt 2026-10-19T06:53Z: it is
#     ENABLED and ACTIVE (LIVE), last run 06:30:56Z SUCCESS. Until it is
#     disabled it keeps writing old-semantics rows every 30 minutes.
# This job (weekdays 23:15 UTC, after the 22:00Z domestic slot, before the
# 20:05 New York Tiingo slot, outside the 03:30-10:30Z pg_dump window) is a
# scheduler-native caller, not a claim that it is the only one. The budget
# matches Hermes's SQL-class task budget (DAILY_INTEL_SQL_TASK_BUDGET_S = 60):
# sync_all runs on a worker thread so a hung statement can never hold the
# single-threaded schedule loop.
#
# Coordination: the run holds a session-level Postgres advisory lock
# (FLOW_MATERIALIZE_ADVISORY_LOCK_KEY, same pattern as the yfinance/Tiingo
# pullers) for the whole sync_all, and skips (receipt "SKIPPED: ...") if
# another holder has it. That only coordinates callers that take the same key.
# The host timer's old-checkout code takes NO lock, so it must be disabled in
# the same change window as the scheduler release (operator step; see
# docs/SERVER-SERVICES.md).
FLOW_MATERIALIZE_SLOT_UTC = "23:15"
FLOW_MATERIALIZE_JOB = "FlowMaterialize_Daily"
FLOW_MATERIALIZE_BUDGET_S = 60
FLOW_MATERIALIZE_ADVISORY_LOCK_KEY: int = int.from_bytes(
    hashlib.sha256(b"grid:flow_materializer:sync_all").digest()[:8], "big", signed=True,
)
_flow_materialize_worker: threading.Thread | None = None
_flow_materialize_guard = threading.Lock()


def _discard_flow_materialize_lock_connection(conn: Any) -> None:
    """Discard an uncertain lock backend before the caller closes its wrapper."""
    try:
        conn.invalidate()
    except Exception as exc:
        log.error(
            "{j}: backend invalidation failed; attempting pool detach before "
            "close: {e}", j=FLOW_MATERIALIZE_JOB, e=str(exc),
        )
        try:
            conn.detach()
        except Exception as detach_exc:
            log.error(
                "{j}: pool detach also failed; physical backend discard is "
                "unconfirmed and the advisory lock may remain held: {e}",
                j=FLOW_MATERIALIZE_JOB, e=str(detach_exc),
            )


def _try_flow_materialize_lock(engine: Engine) -> Any | None:
    """Dedicated connection holding the session-level advisory lock, or None.

    The connection must stay open for the whole run: a session-level advisory
    lock lives on that backend, and Postgres drops it if the process dies.
    """
    conn = engine.connect()
    try:
        acquired = conn.execute(
            text("SELECT pg_try_advisory_lock(:key)"),
            {"key": FLOW_MATERIALIZE_ADVISORY_LOCK_KEY},
        ).scalar()
        conn.commit()
    except Exception:
        try:
            _discard_flow_materialize_lock_connection(conn)
        finally:
            conn.close()
        raise
    if not acquired:
        conn.close()
        return None
    return conn


def _release_flow_materialize_lock(conn: Any) -> None:
    try:
        conn.execute(
            text("SELECT pg_advisory_unlock(:key)"),
            {"key": FLOW_MATERIALIZE_ADVISORY_LOCK_KEY},
        )
        conn.commit()
    except Exception as exc:
        log.warning(
            "{j}: advisory lock release failed; attempting backend discard "
            "before close: {e}", j=FLOW_MATERIALIZE_JOB, e=str(exc),
        )
        _discard_flow_materialize_lock_connection(conn)
    finally:
        conn.close()


def _flow_materialize_receipt_text(summary: dict[str, Any]) -> tuple[int, str]:
    """(total rows, "table=n ...; errors: ...") from a sync_all summary dict."""
    counts = {
        k: v for k, v in summary.items()
        if isinstance(v, int) and not isinstance(v, bool)
    }
    text_ = " ".join(f"{k}={v}" for k, v in counts.items())
    errors = summary.get("errors") or []
    if errors:
        text_ += "; errors: " + "; ".join(
            f"{e.get('table')}: {str(e.get('error'))[:80]}" for e in errors
        )
    return sum(counts.values()), text_


def run_flow_materialize_daily(
    slot: str = FLOW_MATERIALIZE_SLOT_UTC,
    now_utc: datetime | None = None,
    budget_s: float = FLOW_MATERIALIZE_BUDGET_S,
) -> dict[str, Any] | None:
    """Run flow_materializer.sync_all once, with a pull_log receipt.

    Skipped (returns None) when released more than
    DOMESTIC_SLOT_MAX_LATE_MINUTES late (lateness evaluated on the UTC clock
    the slot is registered on) or while the previous run's worker is still
    alive, or when another process holds the advisory lock (receipted as a
    zero-row "SKIPPED: ..." note). Never raises: a sync_all exception, a budget overrun or a failed
    receipt write is logged and reflected in the returned summary.

    The receipt row (puller_name FlowMaterialize_Daily) carries the status
    (SUCCESS/PARTIAL/FAILED), the total rows and the per-table counts plus any
    per-table errors in error_message. A run that outlives ``budget_s`` is
    receipted FAILED with unknown rows and its worker left to finish on its
    own; the schedule loop moves on. A worker exception also has unknown
    rows because earlier table transactions may already have committed.
    """
    global _flow_materialize_worker

    now = now_utc or datetime.now(timezone.utc)
    late = _slot_lateness(slot, now)
    if late > timedelta(minutes=DOMESTIC_SLOT_MAX_LATE_MINUTES):
        log.warning(
            "Skipping the {s} {j} slot: released {m:.0f} min late (limit {lim} min) "
            "by an earlier job holding the scheduler loop",
            s=slot, j=FLOW_MATERIALIZE_JOB, m=late.total_seconds() / 60,
            lim=DOMESTIC_SLOT_MAX_LATE_MINUTES,
        )
        return None

    started_at = datetime.now(timezone.utc)
    box: dict[str, Any] = {}

    def _work(engine: Engine) -> None:
        lock_conn = None
        try:
            lock_conn = _try_flow_materialize_lock(engine)
            if lock_conn is None:
                box["skipped"] = "another process holds the flow-materialize advisory lock"
                return
            from ingestion.flow_materializer import sync_all

            box["summary"] = sync_all(engine)
        except Exception as exc:  # reported by the caller; never die silently
            box["error"] = f"{type(exc).__name__}: {exc}"
        finally:
            if lock_conn is not None:
                _release_flow_materialize_lock(lock_conn)

    with _flow_materialize_guard:
        if _flow_materialize_worker is not None and _flow_materialize_worker.is_alive():
            log.warning(
                "{j}: previous worker still running -- not starting another",
                j=FLOW_MATERIALIZE_JOB,
            )
            return None
        try:
            from db import get_engine

            engine = get_engine()
        except Exception as exc:
            log.warning("{j}: no database engine: {e}", j=FLOW_MATERIALIZE_JOB, e=str(exc))
            return {"status": "FAILED", "error": str(exc)}
        worker = threading.Thread(
            target=_work, args=(engine,), name="flow-materialize", daemon=True,
        )
        worker.start()
        _flow_materialize_worker = worker

    worker.join(budget_s)
    if worker.is_alive():
        msg = f"budget exceeded: sync_all still running after {budget_s:g}s"
        log.warning("{j}: {m}", j=FLOW_MATERIALIZE_JOB, m=msg)
        _write_job_pull_log(engine, FLOW_MATERIALIZE_JOB, None, started_at, "FAILED", None, msg)
        return {"status": "FAILED", "error": msg}
    if "error" in box:
        log.error("{j} failed: {e}", j=FLOW_MATERIALIZE_JOB, e=box["error"])
        _write_job_pull_log(engine, FLOW_MATERIALIZE_JOB, None, started_at, "FAILED", None, box["error"])
        return {"status": "FAILED", "error": box["error"]}

    if "skipped" in box:
        # pull_log has no SKIPPED status; like PullContext, store it as a
        # zero-row SUCCESS whose note says SKIPPED.
        note = f"SKIPPED: {box['skipped']}"
        log.warning("{j}: {n}", j=FLOW_MATERIALIZE_JOB, n=note)
        _write_job_pull_log(engine, FLOW_MATERIALIZE_JOB, None, started_at, "SUCCESS", 0, note)
        return {"status": "SKIPPED", "reason": box["skipped"]}

    summary = box["summary"]
    rows, detail = _flow_materialize_receipt_text(summary)
    status = summary.get("status") if summary.get("status") in {"SUCCESS", "PARTIAL", "FAILED"} else "FAILED"
    if status == "SUCCESS":
        log.info("{j} complete: {d}", j=FLOW_MATERIALIZE_JOB, d=detail)
    else:
        log.warning("{j} {s}: {d}", j=FLOW_MATERIALIZE_JOB, s=status, d=detail)
    _write_job_pull_log(engine, FLOW_MATERIALIZE_JOB, None, started_at, status, rows, detail)
    return summary


# Domestic run_daily_pulls slots skip a firing that arrives this late. The
# schedule library runs a missed job once when the loop regains control, and
# run_daily_pulls decides "market open" from the calendar date alone -- so a
# 22:00 slot released at 07:30 the next morning ran the equity/options pulls
# pre-market as that new day's pull. A skip is logged; the next slot runs.
DOMESTIC_SLOT_MAX_LATE_MINUTES = 90

# The domestic morning slot follows New York, not UTC (2026-11-16, Anik). A fixed
# 13:30Z slot was 09:30 EDT but 08:30 EST: from the 2026-11-01 clock change every
# winter morning run fell before the open, its options pull skipped ("session has
# not opened yet", 0/206 tickers) and the GEM capture, which waits for that pull's
# completion by 10:05 New York, skipped every session from 2026-11-02. 09:30 New
# York fires at 13:30Z in summer (unchanged) and 14:30Z in winter. The receipt
# attribution keeps recording the UTC time the slot actually fired.
DOMESTIC_MORNING_SLOT = "09:30"
DOMESTIC_MORNING_SLOT_TZ = "America/New_York"
DOMESTIC_UTC_SLOTS = ("16:00", "20:00", "22:00")


def _scheduler_utc_now() -> datetime:
    """Aware UTC clock for call-time windows (a seam for tests)."""
    return datetime.now(timezone.utc)


def _routine_yfinance_start(now_utc: datetime | None = None) -> str:
    """Start date for a scheduled yfinance run: last completed session - 3 calendar days.

    ``last_trading_day(utc_today - 1)`` is the most recent session that has
    ended, so the window always covers it regardless of when the scheduler
    process started. Manual runs with an explicit start date do not use this.
    """
    from ingestion.market_calendar import last_trading_day

    now = (now_utc or _scheduler_utc_now()).astimezone(timezone.utc)
    last_session = last_trading_day(now.date() - timedelta(days=1))
    return (last_session - timedelta(days=YFINANCE_WINDOW_OVERLAP_DAYS)).isoformat()


def _slot_lateness(slot_hhmm: str, now: datetime | None = None, tz: str | None = None) -> timedelta:
    """How long after the most recent HH:MM occurrence ``now`` is.

    ``now`` defaults to the host-local naive clock -- the same clock
    ``schedule.every().<day>.at("HH:MM")`` (no tz argument) fires on. With
    ``tz`` the slot is HH:MM on that zone's wall clock (``.at("HH:MM", tz)``)
    and ``now`` (aware, default the UTC clock) is read in that zone.
    """
    if tz is not None:
        from zoneinfo import ZoneInfo
        now = (now or datetime.now(timezone.utc)).astimezone(ZoneInfo(tz))
    now = now or datetime.now()
    hh, mm = (int(x) for x in slot_hhmm.split(":"))
    slot = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
    if slot > now:
        slot -= timedelta(days=1)
    return now - slot


def _slot_utc_label(slot_hhmm: str, tz: str, now: datetime | None = None) -> str:
    """The UTC HH:MM at which the most recent ``slot_hhmm`` (``tz`` wall clock) occurred."""
    now = now or datetime.now(timezone.utc)
    return (now - _slot_lateness(slot_hhmm, now, tz)).astimezone(timezone.utc).strftime("%H:%M")


# yfinance daily-close capture slots (all UTC except the domestic morning slot).
#
# Generic supported US-listed daily captures become POLICY_ELIGIBLE after the
# next New York midnight (04:00Z EDT / 05:00Z EST). SPY close preserves its
# separate post-UTC-day-end contract. Eligibility is not provider finality.
#   * 05:15Z targets the previous UTC day's US session, including Friday on
#     Saturday, after both generic New York-midnight boundaries have elapsed.
#   * The morning slot is 09:30 New York (13:30Z EDT / 14:30Z EST; until
#     2026-11-16 a fixed 13:30Z, 08:30 EST). It and 16:00Z/20:00Z/22:00Z retain raw
#     snapshots; no slot promises an exchange-opening print or provider-final
#     close. Supported same-day US-listed bars are INCOMPLETE; unsupported
#     policy is UNKNOWN. Raw history and qualified-close selection differ.
#   * The daily-bar Open returned next morning is a later observation of the
#     provider's daily field, not an opening-time observation or certification.
YFINANCE_MORNING_SLOT_UTC = "05:15"
# The extended monthly/annual groups run for hours on the same scheduler
# thread, so they start after the morning slot rather than ahead of it.
EXTENDED_MONTHLY_SLOT_UTC = "06:00"
# ETF flow proxies: the writer stores a session's bar only once its date is
# before the current New York date (ingestion/altdata/institutional_flows.py).
# The daily group runs ETF_Flows at 20:00Z, which is always the same New York
# date as the session, so on its own it stores each session one weekday later
# (a Friday on Monday evening). This slot runs the same puller after New York
# midnight in both EDT (04:00Z) and EST (05:00Z), after the yfinance morning
# slot and before the long monthly group, so a session is stored a few hours
# after its close. The 20:00Z run stays: it revises recent dates and is the
# fallback if this slot is skipped.
ETF_FLOWS_MORNING_SLOT_UTC = "05:35"
ETF_FLOWS_GROUP = "etf_flows"
# The scheduler is one thread: a job holds every job after it. The slot runs
# the short ETF pull (the 14-day revision window, about ten weeks of bars per
# ETF; an ETF whose fetch is short of rows before the window is fetched once
# more from 2020, so the rows are the wide run's) and gives it this long. No ETF is started after the deadline; the run
# then ends PARTIAL and says how many were read. Measured in production
# 2026-11-24..26: the wide 20:00Z run (every bar since 2020) took 13 to 14
# seconds. The yfinance morning slot ahead of this one has held the loop
# until between 05:38Z and 06:27Z, so this slot is usually released late; the
# budget is what bounds how long it then holds the jobs behind it.
ETF_FLOWS_MORNING_BUDGET_S = 300
_ETF_FLOWS_DEADLINE_KEY = "ETF_FLOWS_DEADLINE_AT"
EXTENDED_ANNUAL_SLOT_UTC = "06:30"
# Scheduled yfinance runs request a window computed at call time: from
# YFINANCE_WINDOW_OVERLAP_DAYS (3 calendar days, not trading days) before the
# last completed session, never from the
# scheduler's start date. pull_ticker downloads [start_date, ...) and the
# writer can only qualify a date it downloaded, so a window frozen at process
# start lost every session that ended before a (re)start (found 2026-10-19: a
# Sat 10-17 start left no live POLICY_ELIGIBLE 10-16 rows for 51 tickers).
# It is also bounded, instead of regrowing from the start date every run.
YFINANCE_WINDOW_OVERLAP_DAYS = 3


def run_pull_group(
    group_name: str,
    db_engine: Engine,
    config: dict | None = None,
    skip_sources: set[str] | None = None,
    step_callback: Any | None = None,
) -> dict[str, Any]:
    """Run all pullers in a named schedule group.

    Parameters:
        group_name: One of 'crypto', 'daily', 'etf_flows', 'weekly', 'monthly', 'annual'.
        db_engine: SQLAlchemy engine for database access.
        config: Optional config dict with API keys, etc.
        skip_sources: Source names to skip (e.g. blacklisted after timeout).
        step_callback: Optional callable(puller_name) called before each puller
                       to track what's currently running (for timeout blacklisting).

    Returns:
        Summary dict with success/failure counts per puller.
    """
    if config is None:
        try:
            from config import settings
            config = {
                "FRED_API_KEY": settings.FRED_API_KEY,
            }
        except Exception as exc:
            log.debug("Scheduler: could not load settings config: {e}", e=str(exc))
            config = {}
    if skip_sources is None:
        skip_sources = set()

    log.info("Starting pull group: {g}", g=group_name)
    summary: dict[str, Any] = {
        "group": group_name,
        "results": [],
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "no_new_data_count": 0,
        "partial_count": 0,
    }

    try:
        pullers = _get_pullers_for_group(group_name, db_engine, config)
    except Exception as exc:
        if group_name != "crypto":
            raise
        # Binance is a required source for this dedicated group.  Record an
        # import/constructor failure as a real FAILED pull, not an omitted
        # source or a synthetic SUCCESS.  A DB outage must not be reported as
        # a persisted failure when the pull_log insert itself did not commit.
        error_kind = type(exc).__name__
        pull_log_id = _record_binance_init_failure(db_engine, error_kind)
        log.error(
            "Binance_Crypto initialization failed ({kind}); pull_log_id={log_id}",
            kind=error_kind, log_id=pull_log_id,
        )
        summary["results"].append({
            "puller": "Binance_Crypto", "status": "FAILED",
            "error": f"initialization_failed:{error_kind}",
            "pull_log_id": pull_log_id,
        })
        summary["failure_count"] = 1
        return summary

    from ingestion.pull_context import PullContext, PullLogPersistenceError

    node_name = socket.gethostname()

    for puller_name, puller_instance, method_name, kwargs in pullers:
        # Skip blacklisted sources
        if _source_matches_skip(puller_name, puller_instance, skip_sources):
            log.info("Skipping {p} (blacklisted/cooldown)", p=puller_name)
            summary["results"].append({"puller": puller_name, "status": "SKIPPED", "reason": "blacklisted"})
            summary["skipped_count"] += 1
            continue

        try:
            if group_name == "crypto":
                # The required Binance constructor already resolved its
                # canonical source id. Avoid a second catalog round trip
                # before the strict pull_log start can be persisted.
                source_id, source_name = puller_instance.source_id, "binance"
            else:
                source_id, source_name = _resolve_source_catalog_entry(
                    db_engine,
                    puller_name,
                    puller_instance,
                )
            if step_callback:
                step_callback(puller_name)
            log.info("Running {p}.{m}()", p=puller_name, m=method_name)

            # Resolve 'incremental' start dates
            resolved_kwargs = dict(kwargs)
            for k, v in resolved_kwargs.items():
                if v == "incremental":
                    resolved_kwargs[k] = _get_incremental_start(
                        db_engine,
                        source_name or puller_name,
                    )

            method = getattr(puller_instance, method_name)
            with PullContext(
                db_engine,
                puller_name,
                source_id=source_id,
                node_name=node_name,
                require_persisted_log=(group_name == "crypto"),
            ) as ctx:
                result = method(**resolved_kwargs)
                # Fake-success fix (2026-09-29, follow-up to PR #727
                # review): any normal return used to be a SUCCESS that
                # advanced source_catalog.last_pull_at -- including a list
                # whose every item was skipped or failed. Same rules as
                # SmartScheduler (smart_scheduler._classify_outcome):
                #   FAILED       -> raised here, so pull_log says FAILED;
                #   SKIPPED / NO_NEW_DATA -> pull_log SUCCESS with the
                #                   honest row count (0) and the outcome in
                #                   error_message; last_pull_at untouched;
                #   PARTIAL      -> preserved with committed rows, nonfresh;
                #   SUCCESS      -> complete coverage with positive writes.
                from ingestion.puller_run import classify_outcome as _classify_outcome

                outcome, rows, note = _classify_outcome(result)
                ctx.record_rows(rows)
                if outcome == "FAILED":
                    raise PullerReportedFailure(note or "puller reported FAILED")
                if outcome == "PARTIAL":
                    ctx.set_status("PARTIAL", note)
                if outcome in ("SKIPPED", "NO_NEW_DATA"):
                    ctx.set_note(f"{outcome}: {note}" if note else outcome)

            if outcome in ("SKIPPED", "NO_NEW_DATA"):
                summary["results"].append({
                    "puller": puller_name, "status": outcome,
                    "rows_inserted": rows, "reason": note, "result": result,
                })
                if outcome == "SKIPPED":
                    summary["skipped_count"] += 1
                else:
                    summary["no_new_data_count"] += 1
                log.info(
                    "{p} complete — {o}, source not marked fresh ({n})",
                    p=puller_name, o=outcome, n=note,
                )
                continue

            if outcome == "PARTIAL":
                summary["results"].append({"puller": puller_name, "status": outcome,
                                           "rows_inserted": rows, "error": note, "result": result})
                summary["partial_count"] = summary.get("partial_count", 0) + 1
                continue

            from ingestion.puller_run import puller_owns_catalog as _puller_owns_catalog
            if not _puller_owns_catalog(source_name or puller_name, puller_instance):
                _touch_source_catalog_last_pull(
                    db_engine,
                    source_id,
                    source_name,
                    puller_name,
                )
            summary["results"].append({"puller": puller_name, "status": "SUCCESS",
                                       "rows_inserted": rows, "result": result})
            summary["success_count"] += 1
            log.info("{p} complete", p=puller_name)

        except Exception as exc:
            if isinstance(exc, PullLogPersistenceError):
                # PullContext is best-effort for legacy sources, but Binance
                # must never claim a complete cycle with no durable log.
                raise
            log.error("{p} failed: {err}", p=puller_name, err=str(exc))
            summary["results"].append({"puller": puller_name, "status": "FAILED", "error": str(exc)})
            summary["failure_count"] += 1

    log.info(
        "Pull group {g} complete — {ok} succeeded, {nd} no new data, "
        "{part} partial, {fail} failed, {skip} skipped",
        g=group_name,
        ok=summary["success_count"],
        nd=summary.get("no_new_data_count", 0),
        part=summary["partial_count"],
        fail=summary["failure_count"],
        skip=summary["skipped_count"],
    )
    return summary


def _record_binance_init_failure(db_engine: Engine, error_kind: str) -> int:
    """Persist one FAILED required-source attempt, or raise if it cannot be logged."""
    observed_at = datetime.now(timezone.utc)
    try:
        with db_engine.begin() as conn:
            row = conn.execute(text("""
                INSERT INTO pull_log
                    (puller_name, source_id, started_at, completed_at,
                     status, rows_inserted, error_message, node_name)
                VALUES
                    (:name, NULL, :observed, :observed,
                     'FAILED', 0, :error, :node)
                RETURNING id
            """), {
                "name": "Binance_Crypto",
                "observed": observed_at,
                "error": f"initialization_failed:{error_kind}",
                "node": socket.gethostname(),
            }).fetchone()
            if row is None:
                raise RuntimeError("pull_log insert returned no id")
            return int(row[0])
    except Exception as exc:
        log.error(
            "Binance_Crypto initialization failure could not be persisted "
            "to pull_log ({kind})",
            kind=type(exc).__name__,
        )
        raise RuntimeError(
            "Binance_Crypto initialization failure could not be persisted"
        ) from exc


def _get_pullers_for_group(
    group_name: str,
    db_engine: Engine,
    config: dict,
) -> list[tuple[str, Any, str, dict]]:
    """Instantiate pullers for a given schedule group.

    Returns list of (name, instance, method, kwargs) tuples.
    Each puller is instantiated on demand to avoid import-time failures.
    """
    pullers: list[tuple[str, Any, str, dict]] = []

    if group_name == "crypto":
        # One owner of Binance daily UTC closes, on all seven days.  Let an
        # import or constructor failure reach run_pull_group's required-source
        # failure path so it is counted and durably logged when DB is healthy.
        from ingestion.altdata.binance_puller import BinancePuller

        pullers.append(("Binance_Crypto", BinancePuller(db_engine), "pull", {}))

    elif group_name == "daily":
        try:
            from ingestion.international.ecb import ECBPuller
            pullers.append(("ECB_SDW", ECBPuller(db_engine), "pull_all", {"start_date": "incremental"}))
        except Exception as exc:
            log.warning("ECB puller init failed: {err}", err=str(exc))
        try:
            from ingestion.international.bcb import BCBPuller
            pullers.append(("BCB_BR", BCBPuller(db_engine), "pull_all", {"start_date": "incremental"}))
        except Exception as exc:
            log.warning("BCB puller init failed: {err}", err=str(exc))
        try:
            from ingestion.international.mas import MASPuller
            pullers.append(("MAS_SG", MASPuller(db_engine), "pull_all", {"start_date": "incremental"}))
        except Exception as exc:
            log.warning("MAS puller init failed: {err}", err=str(exc))
        try:
            from ingestion.international.akshare_macro import AKShareMacroPuller
            pullers.append(("AKShare", AKShareMacroPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("AKShare puller init failed: {err}", err=str(exc))
        try:
            from ingestion.altdata.opportunity import OppInsightsPuller
            pullers.append(("OppInsights", OppInsightsPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("OppInsights puller init failed: {err}", err=str(exc))
        # GDELT DOC puller: governed by the SmartScheduler registry hold
        # (retired 2026-11-23: the DOC API refuses grid-svr), so lifting it
        # there brings it back here too.
        try:
            from ingestion.smart_scheduler import hold_reason_for
            _gdelt_hold = hold_reason_for("gdelt")
            if _gdelt_hold:
                log.info("GDELT held: {r}", r=_gdelt_hold)
            else:
                from ingestion.altdata.gdelt import GDELTPuller
                pullers.append(("GDELT", GDELTPuller(db_engine), "pull_recent", {"days_back": 2}))
        except Exception as exc:
            log.warning("GDELT puller init failed: {err}", err=str(exc))
        try:
            from ingestion.altdata.world_news import WorldNewsPuller
            pullers.append(("WorldNews", WorldNewsPuller(db_engine), "pull_all", {"days_back": 2}))
        except Exception as exc:
            log.warning("WorldNews puller init failed: {err}", err=str(exc))
        try:
            from ingestion.physical.ofr import OFRPuller
            pullers.append(("OFR", OFRPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("OFR puller init failed: {err}", err=str(exc))
        # JQuants (Japanese indices) is not run here (retired 2026-11-17, owner):
        # no raw_series row ever under its source_catalog row (JQuants, id 213)
        # since its 2026-05-27 registration; runs FAILED on a RetryError until
        # 11-05, then logged "SKIPPED: JQUANTS_API_KEY not configured". It is
        # not in SmartScheduler's registry, so there is no hold to lift: re-add
        # this registration (ingestion.international.jquants.JQuantsPuller,
        # "pull_all") once a key is configured.
        # EDINET — Japanese corporate filings (daily)
        try:
            from ingestion.international.edinet import EDINETPuller
            pullers.append(("EDINET", EDINETPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("EDINET puller init failed: {err}", err=str(exc))
        # Alpha Vantage News Sentiment — per-ticker sentiment (daily, rate-limited)
        try:
            from ingestion.altdata.alphavantage_sentiment import AlphaVantageSentimentPuller
            pullers.append(("alphavantage_news_sentiment", AlphaVantageSentimentPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("AlphaVantage sentiment puller init failed: {err}", err=str(exc))
        try:
            from ingestion.altdata.nyfed import NYFedPuller
            pullers.append(("NYFed", NYFedPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("NYFed puller init failed: {err}", err=str(exc))
        # Congressional trading disclosures (daily check, ~45-day lag).
        # Honors the SmartScheduler registry hold (retired 2026-12-06: the
        # trades came from QuiverQuant, which the owner cancelled; see
        # ingestion/retired_feeds.py). Lift the "congressional" hold to restore.
        try:
            from ingestion.smart_scheduler import hold_reason_for
            _congress_hold = hold_reason_for("congressional")
            if _congress_hold:
                log.info("Congressional trading held: {r}", r=_congress_hold)
            else:
                from ingestion.altdata.congressional import CongressionalTradingPuller
                pullers.append(("Congress_Trading", CongressionalTradingPuller(db_engine), "pull_all", {"days_back": 7}))
        except Exception as exc:
            log.warning("Congressional trading puller init failed: {err}", err=str(exc))
        # Congress.gov legislation tracker — bills, hearings, votes (daily)
        try:
            from ingestion.altdata.legislation import LegislationPuller
            pullers.append(("Congress_Legislation", LegislationPuller(db_engine), "pull_all", {"days_back": 30}))
        except Exception as exc:
            log.warning("Legislation puller init failed: {err}", err=str(exc))
        # SEC Form 4 insider filings (daily)
        try:
            from ingestion.altdata.insider_filings import InsiderFilingsPuller
            pullers.append(("SEC_Insider", InsiderFilingsPuller(db_engine), "pull_all", {"days_back": 1}))
        except Exception as exc:
            log.warning("Insider filings puller init failed: {err}", err=str(exc))
        # Unusual options flow — whale-level activity from yfinance chains (daily)
        try:
            from ingestion.altdata.unusual_whales import UnusualWhalesPuller
            pullers.append(("Unusual_Whales", UnusualWhalesPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("Unusual Whales puller init failed: {err}", err=str(exc))
        # Polymarket prediction market rapid-change detector (daily). Honors the
        # SmartScheduler registry hold (retired 2026-11-17: no PREDICTION:* row
        # or signal ever written), so lifting it there brings it back here too.
        try:
            from ingestion.smart_scheduler import hold_reason_for
            _pred_odds_hold = hold_reason_for("prediction_odds")
            if _pred_odds_hold:
                log.info("Prediction Odds held: {r}", r=_pred_odds_hold)
            else:
                from ingestion.altdata.prediction_odds import PredictionOddsPuller
                pullers.append(("Prediction_Odds", PredictionOddsPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("Prediction Odds puller init failed: {err}", err=str(exc))
        # Social smart money — Reddit (SEC Form-4 insider tracking is separate)
        try:
            from ingestion.altdata.smart_money import SmartMoneyPuller
            pullers.append(("Smart_Money", SmartMoneyPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("Smart Money puller init failed: {err}", err=str(exc))
        # Telegram / Discord Solana memecoin scanners (daily batch). Only run
        # when users are configured (2026-11-17): every run since 2026-05-27
        # logged "SKIPPED: No ... users configured" and sources 510/511 have
        # no raw_series rows. Setting TELEGRAM_USERS / DISCORD_USERS (or the
        # single-user env vars each scanner reads) brings them back.
        try:
            from ingestion.altdata.telegram_scanner import TelegramScanner
            _tg_users = TelegramScanner._load_users_from_config()
            if _tg_users:
                pullers.append(("Telegram_Solana_Scanner", TelegramScanner(db_engine, users=_tg_users), "pull_all", {}))
            else:
                log.info("Telegram Scanner not run: no Telegram users configured")
        except Exception as exc:
            log.warning("Telegram Scanner init failed: {err}", err=str(exc))
        try:
            from ingestion.altdata.discord_scanner import DiscordScanner
            _dc_users = DiscordScanner._load_users_from_config()
            if _dc_users:
                pullers.append(("Discord_Solana_Scanner", DiscordScanner(db_engine, users=_dc_users), "pull_all", {}))
            else:
                log.info("Discord Scanner not run: no Discord users configured")
        except Exception as exc:
            log.warning("Discord Scanner init failed: {err}", err=str(exc))
        # Fed liquidity equation — net liquidity = WALCL - TGA - RRP (daily RRP)
        try:
            from ingestion.altdata.fed_liquidity import FedLiquidityPuller
            fred_key = config.get("FRED_API_KEY", "")
            pullers.append(("Fed_Liquidity", FedLiquidityPuller(fred_key, db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("Fed Liquidity puller init failed: {err}", err=str(exc))
        # ETF flow proxies — daily $ volume for major ETFs (daily)
        try:
            from ingestion.altdata.sec_xbrl_financials import SECXBRLFinancialsPuller
            pullers.append(("SEC_XBRL_Financials", SECXBRLFinancialsPuller(db_engine), "pull_all", {"limit": 200}))
        except Exception as exc:
            log.warning("SEC XBRL Financials puller init failed: {err}", err=str(exc))
        try:
            from ingestion.altdata.institutional_flows import InstitutionalFlowsPuller
            pullers.append(("ETF_Flows", InstitutionalFlowsPuller(db_engine), "pull_etf_only", {}))
        except Exception as exc:
            log.warning("ETF Flows puller init failed: {err}", err=str(exc))
        # Free RSS news scraper — financial news with LLM sentiment (daily, no API key)
        try:
            from ingestion.altdata.news_scraper import NewsScraperPuller
            pullers.append(("News_Scraper_RSS", NewsScraperPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("News Scraper RSS puller init failed: {err}", err=str(exc))
        # Trending news (last30days-skill): retired 2026-11-07 (owner). The skill
        # was never installed on grid-svr (every run SKIPPED); it is a desktop
        # agent skill that reads browser cookie stores and keychains and would
        # run in-process with this scheduler's credentials, and its import path
        # moved upstream. Reddit/Bluesky come from the social sentiment pullers.
        # Analyst ratings — buy/hold/sell counts per ticker from yfinance (daily)
        try:
            from ingestion.altdata.analyst_ratings import AnalystRatingsPuller
            pullers.append(("Analyst_Ratings", AnalystRatingsPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("Analyst Ratings puller init failed: {err}", err=str(exc))

        # ── New pullers (2026-04-05 session) ────────────────────────────

        # DeFi Llama — protocol TVL, chain TVL, stablecoins, bridges (daily, no key)
        try:
            from ingestion.altdata.defi_llama_puller import DefiLlamaPuller
            pullers.append(("DeFi_Llama", DefiLlamaPuller(db_engine), "pull_all", {}))  # pull_all confirmed
        except Exception as exc:
            log.warning("DeFi Llama puller init failed: {err}", err=str(exc))
        # Dune Analytics. Honors the SmartScheduler registry hold (retired
        # 2026-11-04, commit 17889eec: the three saved DUNE_QUERY_* queries
        # were never created, so every run here logged "SKIPPED: all 3 items
        # skipped: not_configured"; last raw_series row 2026-05-01).
        try:
            from ingestion.smart_scheduler import hold_reason_for
            _dune_hold = hold_reason_for("dune")
            if _dune_hold:
                log.info("Dune Analytics held: {r}", r=_dune_hold)
            else:
                from ingestion.altdata.dune_puller import DunePuller
                pullers.append(("Dune_Analytics", DunePuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("Dune puller init failed: {err}", err=str(exc))
        # Etherscan — ETH price, gas, whale balances, token supplies (daily)
        try:
            from ingestion.altdata.etherscan_puller import EtherscanPuller
            pullers.append(("Etherscan", EtherscanPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("Etherscan puller init failed: {err}", err=str(exc))
        # FMP — earnings, financials, sector performance (daily, 250 calls/day)
        try:
            from ingestion.altdata.fmp_puller import FMPPuller
            pullers.append(("FMP_Earnings", FMPPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("FMP puller init failed: {err}", err=str(exc))
        # Wikipedia — pageview anomaly detection (daily, no key)
        try:
            from ingestion.altdata.wikipedia_text import WikipediaPuller
            pullers.append(("Wikipedia_Pageviews", WikipediaPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("Wikipedia puller init failed: {err}", err=str(exc))
        # Cloudflare Radar — internet traffic, DDoS, anomalies (daily; needs a
        # token). Registered once (it was also registered a second time below).
        # Honors the SmartScheduler registry hold (retired 2026-11-17: no token
        # configured, no raw_series row ever), so lifting it there brings it
        # back here too.
        try:
            from ingestion.smart_scheduler import hold_reason_for
            _cf_radar_hold = hold_reason_for("cloudflare_radar")
            if _cf_radar_hold:
                log.info("Cloudflare Radar held: {r}", r=_cf_radar_hold)
            else:
                from ingestion.altdata.cloudflare_radar_puller import CloudflareRadarPuller
                pullers.append(("Cloudflare_Radar", CloudflareRadarPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("Cloudflare Radar puller init failed: {err}", err=str(exc))
        # Earnings via yfinance — EPS, surprise %, beats/misses (daily)
        try:
            from ingestion.altdata.earnings_puller import EarningsPuller
            pullers.append(("yfinance_Earnings", EarningsPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("yfinance Earnings puller init failed: {err}", err=str(exc))
        # CryptoQuant and Polygon are not run here (retired 2026-11-17, owner).
        # Neither is in SmartScheduler's registry, so there is no hold to lift:
        # re-add the registration when the plan covers the endpoints.
        #  - CryptoQuant (ingestion.altdata.cryptoquant_puller.CryptoQuantPuller,
        #    "pull"): no raw_series row ever under source 720 since 2026-05-27;
        #    runs FAILED auth_failed, then "SKIPPED: ... plan not entitled (HTTP 403)".
        #  - Polygon (ingestion.altdata.polygon_puller.PolygonPuller, "pull"):
        #    no raw_series row ever under source 722; options snapshots were
        #    not in the plan (HTTP 403 to 2026-11-10). The "30 of 30 tickers
        #    failed" runs after that were the puller's own invalid sort=volume
        #    (HTTP 400), fixed 2026-11-23; the key now gets the snapshot.
        #    Hermes's stale-source repair still calls the puller (interval 24 h),
        #    but pull() writes nothing while POLYGON_OPTIONS_PULL_ENABLED is
        #    off (the default; rollout is a separate decision, GRID#1401).
        #    Only this registration is retired: gex and research read Polygon
        #    minute history through their own code paths, and the module stays.
        # NASA FIRMS — active fire/thermal anomaly detection (daily)
        try:
            from ingestion.altdata.nasa_firms_puller import NASAFirmsPuller
            pullers.append(("NASA_FIRMS", NASAFirmsPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("NASA FIRMS puller init failed: {err}", err=str(exc))

        # ── Sources added 2026-04-07 ────────────────────────────────────

        # Tiingo prices are NOT in this sequential group any more: they run
        # on their own worker thread and schedule slot -- see
        # run_tiingo_prices / start_tiingo_prices_worker below
        # (stale-sources audit 2026-09-29: a 10-14h Tiingo pull here blocked
        # every later puller in this group and every later schedule job).
        # Tiingo news (daily, paid API)
        try:
            from ingestion.tiingo_news_pull import TiingoNewsPuller
            pullers.append(("Tiingo_News", TiingoNewsPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("Tiingo news puller init failed: {err}", err=str(exc))
        # Tiingo fundamentals (daily, paid API). Honors the SmartScheduler
        # registry hold (retired 2026-11-08: DOW-30-only plan).
        try:
            from ingestion.smart_scheduler import hold_reason_for
            _tiingo_fund_hold = hold_reason_for("tiingo_fundamentals")
            if _tiingo_fund_hold:
                log.info("Tiingo fundamentals held: {r}", r=_tiingo_fund_hold)
            else:
                from ingestion.tiingo_fundamentals_pull import TiingoFundamentalsPuller
                pullers.append(("Tiingo_Fundamentals", TiingoFundamentalsPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("Tiingo fundamentals puller init failed: {err}", err=str(exc))
        # BLS (daily check, monthly release). Pass the registration key:
        # without it the v2 endpoint allows 25 queries/day and the daily
        # pull reported "daily threshold ... reached" every morning.
        try:
            from ingestion.bls import BLSPuller
            from config import settings as _bls_settings
            pullers.append((
                "BLS",
                BLSPuller(db_engine, api_key=_bls_settings.BLS_API_KEY or None),
                "pull_series",
                {"start_year": 2024},
            ))
        except Exception as exc:
            log.warning("BLS puller init failed: {err}", err=str(exc))
        # CBOE indices — SKEW, VVIX, correlation, put/call ratio (daily)
        try:
            from ingestion.altdata.cboe_indices import CBOEIndicesPuller
            pullers.append(("CBOE_Indices", CBOEIndicesPuller(db_engine), "pull_all", {"days_back": 7}))
        except Exception as exc:
            log.warning("CBOE indices puller init failed: {err}", err=str(exc))
        # StockTwits sentiment (daily)
        try:
            from ingestion.altdata.stocktwits import StockTwitsPuller
            pullers.append(("StockTwits", StockTwitsPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("StockTwits puller init failed: {err}", err=str(exc))
        # SEC EDGAR replaces retired Finviz fundamentals; register it once below.
        # SEC EDGAR XBRL fundamentals (daily)
        try:
            from ingestion.altdata.sec_edgar_company import SECEdgarCompanyPuller
            pullers.append(("SEC_EDGAR_Fundamentals", SECEdgarCompanyPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("SEC EDGAR company puller init failed: {err}", err=str(exc))
        # MarketWatch RSS news: registered once, below, with "pull_all"
        # (2026-11-17). This copy ran "pull", which reports SUCCESS even when a
        # feed fails; the later "pull_all" copy then found every article already
        # stored. pull_all's per-feed results record a failed feed as PARTIAL.
        # Google Trends (daily)
        try:
            from ingestion.altdata.google_trends import GoogleTrendsPuller
            pullers.append(("Google_Trends_Daily", GoogleTrendsPuller(db_engine), "pull_all", {"days_back": 7}))
        except Exception as exc:
            log.warning("Google Trends daily init failed: {err}", err=str(exc))
        # EIA energy — Brent/WTI crude prices (daily)
        try:
            from ingestion.altdata.eia_puller import EIAPuller
            pullers.append(("EIA_Energy", EIAPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("EIA puller init failed: {err}", err=str(exc))
        # NOAA space weather — planetary K-index (daily)
        try:
            from ingestion.physical.noaa_space_weather import NOAASpaceWeatherPuller
            pullers.append(("NOAA_Space_Weather", NOAASpaceWeatherPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("NOAA space weather init failed: {err}", err=str(exc))
        # NASA FIRMS fire data (daily)
        try:
            from ingestion.physical.nasa_fire import NASAFirePuller
            pullers.append(("NASA_Fire", NASAFirePuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("NASA fire init failed: {err}", err=str(exc))
        # Open-Meteo weather (daily, no key)
        try:
            from ingestion.physical.weather_puller import WeatherPuller
            pullers.append(("Open_Meteo", WeatherPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("Open-Meteo init failed: {err}", err=str(exc))
        # Atlanta Fed GDPNow: registered once, below, as "nowcast" (2026-11-17).
        # "Nowcast_GDPNow" ran the same NowcastPuller.pull first, so the
        # "nowcast" run never wrote a row. "nowcast" is the pull_log name the
        # freshness readers match by name (source_freshness pairs it with
        # SmartScheduler's "nowcast" entry and its catalog row).
        # USASpending.gov (daily)
        try:
            from ingestion.altdata.usaspending_puller import USASpendingPuller
            pullers.append(("USASpending", USASpendingPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("USASpending init failed: {err}", err=str(exc))
        # USPTO_Patents is not run here (retired 2026-11-17, owner): no
        # raw_series row ever under its catalog row (USPTO_PV, id 628) since its
        # 2026-05-27 registration; every run logged "NO_NEW_DATA ... 0 rows".
        # It is not in SmartScheduler's registry, so there is no hold to lift:
        # re-add ingestion.altdata.uspto_puller.USPTOPuller ("pull") once it is
        # fixed. The annual group's USPTO_PV (ingestion.physical.patents) is a
        # different puller and is unchanged.
        # FINRA margin statistics (daily)
        try:
            from ingestion.altdata.finra_margin_puller import FINRAMarginPuller
            pullers.append(("FINRA_Margin", FINRAMarginPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("FINRA margin init failed: {err}", err=str(exc))
        # LittleSis power mapping — actor relationships (daily)
        try:
            from ingestion.altdata.littlesis_puller import LittleSisPuller
            pullers.append(("LittleSis", LittleSisPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("LittleSis init failed: {err}", err=str(exc))
        # Wikidata — board seats, subsidiaries, ownership (daily)
        try:
            from ingestion.altdata.wikidata_entity import WikidataPuller
            pullers.append(("Wikidata_Relations", WikidataPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("Wikidata init failed: {err}", err=str(exc))
        # Fed Speeches — canonical puller registered below (fed_speeches.FedSpeechPuller).
        # Wave 3 dedupe 2026-04-13: deleted fed_speeches_puller.py (orphaned output).
        # Wikipedia pageviews — anomaly detection on financial topics (daily).
        # A different puller from WikipediaPuller above (wikipedia.<topic>.views
        # series, not wiki:<company>), and both write rows. It logged under the
        # same pull_log name until 2026-11-17; it has its own name now.
        try:
            from ingestion.altdata.wikipedia_pageviews_puller import WikipediaPageviewsPuller
            pullers.append(("Wikipedia_Topic_Pageviews", WikipediaPageviewsPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("Wikipedia pageviews init failed: {err}", err=str(exc))
        # GDELT News puller removed in Wave 1 dedupe — canonical gdelt.py is registered above.

        # ── Previously unscheduled sources (Phase 1 fix, 2026-04-07) ──
        try:
            from ingestion.altdata.aaii_sentiment import AAIISentimentPuller
            pullers.append(("AAII_Sentiment", AAIISentimentPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("AAII puller init failed: {err}", err=str(exc))
        try:
            from ingestion.altdata.marketwatch_news import MarketWatchNewsPuller
            pullers.append(("MarketWatch_News", MarketWatchNewsPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("MarketWatch puller init failed: {err}", err=str(exc))
        try:
            from ingestion.nowcast_puller import NowcastPuller
            pullers.append(("nowcast", NowcastPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("Nowcast puller init failed: {err}", err=str(exc))
        # Cloudflare_Radar's second registration removed 2026-11-17; the one
        # above carries the registry hold.
        try:
            from ingestion.altdata.kalshi_markets import KalshiMarketsPuller
            pullers.append(("Kalshi_Markets", KalshiMarketsPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("Kalshi Markets puller init failed: {err}", err=str(exc))
        try:
            from ingestion.altdata.fed_speeches import FedSpeechPuller
            pullers.append(("FedSpeeches", FedSpeechPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("Fed Speeches puller init failed: {err}", err=str(exc))
        # Crucix is not run here (2026-11-17): grid-intelligence bridges it every
        # 15 min (intelligence/scheduler.py _crucix_ingest) and SmartScheduler runs
        # crucix_bridge hourly with its own pull_log row. This copy only re-inserted
        # deduplicated news and logged 0 rows.

    elif group_name == ETF_FLOWS_GROUP:
        # The ETF flow proxies alone, under the daily group's puller name so
        # pull_log has one ETF_Flows history (see ETF_FLOWS_MORNING_SLOT_UTC).
        # The short pull, with the deadline the slot computed once (a retry
        # of the group must not start a new one).
        try:
            from ingestion.altdata.institutional_flows import InstitutionalFlowsPuller
            deadline_at = (config or {}).get(_ETF_FLOWS_DEADLINE_KEY)
            pullers.append((
                "ETF_Flows", InstitutionalFlowsPuller(db_engine), "pull_etf_recent",
                {} if deadline_at is None else {"deadline_at": deadline_at},
            ))
        except Exception as exc:
            log.warning("ETF Flows puller init failed: {err}", err=str(exc))

    elif group_name == "weekly":
        try:
            from ingestion.international.oecd import OECDPuller
            pullers.append(("OECD_SDMX", OECDPuller(db_engine), "pull_all", {"start_date": "incremental"}))
        except Exception as exc:
            log.warning("OECD puller init failed: {err}", err=str(exc))
        try:
            from ingestion.international.bis import BISPuller
            pullers.append(("BIS", BISPuller(db_engine), "pull_all", {"start_date": "incremental"}))
        except Exception as exc:
            log.warning("BIS puller init failed: {err}", err=str(exc))
        try:
            from ingestion.international.imf import IMFPuller
            pullers.append(("IMF_IFS", IMFPuller(db_engine), "pull_all", {"start_date": "incremental"}))
        except Exception as exc:
            log.warning("IMF puller init failed: {err}", err=str(exc))
        try:
            from ingestion.international.rbi import RBIPuller
            pullers.append(("RBI", RBIPuller(db_engine), "pull_all", {"start_date": "incremental"}))
        except Exception as exc:
            log.warning("RBI puller init failed: {err}", err=str(exc))
        try:
            from ingestion.international.abs_au import ABSPuller
            pullers.append(("ABS_AU", ABSPuller(db_engine), "pull_all", {"start_date": "incremental"}))
        except Exception as exc:
            log.warning("ABS puller init failed: {err}", err=str(exc))
        try:
            from ingestion.international.kosis import KOSISPuller
            api_key = config.get("KOSIS_API_KEY", "")
            pullers.append(("KOSIS", KOSISPuller(db_engine, api_key), "pull_all", {"start_date": "incremental"}))
        except Exception as exc:
            log.warning("KOSIS puller init failed: {err}", err=str(exc))
        try:
            from ingestion.physical.usda_nass import USDAPuller
            api_key = config.get("USDA_NASS_API_KEY", "")
            pullers.append(("USDA_NASS", USDAPuller(db_engine, api_key), "pull_all", {}))
        except Exception as exc:
            log.warning("USDA puller init failed: {err}", err=str(exc))
        try:
            from ingestion.physical.dbnomics import DBnomicsPuller
            pullers.append(("DBnomics", DBnomicsPuller(db_engine), "pull_all", {"start_date": "incremental"}))
        except Exception as exc:
            log.warning("DBnomics puller init failed: {err}", err=str(exc))
        # HuggingFace Financial News Multi-Source (weekly)
        try:
            from ingestion.altdata.hf_financial_news import HFFinancialNewsPuller
            pullers.append(("hf_financial_news", HFFinancialNewsPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("HF Financial News puller init failed: {err}", err=str(exc))
        # FINRA dark pool per-ticker volume (weekly, ~2-week lag)
        try:
            from ingestion.altdata.dark_pool import DarkPoolPuller
            pullers.append(("DarkPool", DarkPoolPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("DarkPool puller init failed: {err}", err=str(exc))
        # Supply chain leading indicators — Freightos + Drewry + ISM (weekly)
        try:
            from ingestion.altdata.supply_chain import SupplyChainPuller
            fred_key = config.get("FRED_API_KEY", "")
            pullers.append(("Supply_Chain", SupplyChainPuller(db_engine, fred_api_key=fred_key), "pull_all", {}))
        except Exception as exc:
            log.warning("Supply Chain puller init failed: {err}", err=str(exc))
        # SEC 13F institutional holdings — quarterly filings, check weekly for new ones
        try:
            from ingestion.altdata.institutional_flows import InstitutionalFlowsPuller
            pullers.append(("SEC_13F", InstitutionalFlowsPuller(db_engine), "pull_13f_only", {}))
        except Exception as exc:
            log.warning("SEC 13F puller init failed: {err}", err=str(exc))
        # USASpending.gov government contracts >$10M (weekly)
        try:
            from ingestion.altdata.gov_contracts import GovContractsPuller
            pullers.append(("Gov_Contracts", GovContractsPuller(db_engine), "pull_all", {"days_back": 7}))
        except Exception as exc:
            log.warning("Gov Contracts puller init failed: {err}", err=str(exc))
        # Lobbying disclosures — Senate LDA + OpenSecrets (weekly)
        try:
            from ingestion.altdata.lobbying import LobbyingPuller
            pullers.append(("Lobbying", LobbyingPuller(db_engine), "pull_all", {"days_back": 30}))
        except Exception as exc:
            log.warning("Lobbying puller init failed: {err}", err=str(exc))
        # BIS export controls — Federal Register BIS filings (weekly)
        try:
            from ingestion.altdata.export_controls import ExportControlsPuller
            pullers.append(("Export_Controls", ExportControlsPuller(db_engine), "pull_all", {"days_back": 90}))
        except Exception as exc:
            log.warning("Export Controls puller init failed: {err}", err=str(exc))
        # FARA — DOJ Foreign Agent Registration Act (weekly)
        try:
            from ingestion.altdata.fara import FARAPuller
            pullers.append(("FARA_Foreign_Lobbying", FARAPuller(db_engine), "pull_all", {"days_back": 30}))
        except Exception as exc:
            log.warning("FARA puller init failed: {err}", err=str(exc))
        # FOIA diplomatic cables — State Dept + NSA Archive (weekly)
        try:
            from ingestion.altdata.foia_cables import FOIACablesPuller
            pullers.append(("FOIA_Cables", FOIACablesPuller(db_engine), "pull_all", {"days_back": 90}))
        except Exception as exc:
            log.warning("FOIA Cables puller init failed: {err}", err=str(exc))

        # ── New pullers (2026-04-05 session) ────────────────────────────

        # Redfin — housing market data, 20 metros (weekly CSV)
        try:
            from ingestion.altdata.redfin_puller import RedfinPuller
            pullers.append(("Redfin_Housing", RedfinPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("Redfin puller init failed: {err}", err=str(exc))
        # Indeed Hiring Lab — job postings index aggregate + sectors (weekly CSV)
        try:
            from ingestion.altdata.indeed_hiring_puller import IndeedHiringPuller
            pullers.append(("Indeed_Hiring", IndeedHiringPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("Indeed Hiring puller init failed: {err}", err=str(exc))
        # Google Trends — watchlist breakout detection (weekly)
        # Wave 3 dedupe 2026-04-13: merged google_trends_puller.py into the
        # canonical google_trends.py (pull_watchlist_breakouts + pull alias).
        try:
            from ingestion.altdata.google_trends import GoogleTrendsPuller as _GT
            pullers.append(
                ("Google_Trends", _GT(db_engine), "pull_watchlist_breakouts", {})
            )
        except Exception as exc:
            log.warning("Google Trends puller init failed: {err}", err=str(exc))
        # LittleSis — power-mapping relationships (weekly)
        try:
            from ingestion.altdata.littlesis_puller import LittleSisPuller
            pullers.append(("LittleSis", LittleSisPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("LittleSis puller init failed: {err}", err=str(exc))
        # Wikidata — board seats, subsidiaries, ownership (weekly SPARQL)
        try:
            from ingestion.altdata.wikidata_entity import WikidataPuller
            pullers.append(("Wikidata", WikidataPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("Wikidata puller init failed: {err}", err=str(exc))

    elif group_name == "monthly":
        try:
            from ingestion.trade.comtrade import ComtradePuller
            api_key = config.get("COMTRADE_API_KEY")
            pullers.append(("Comtrade", ComtradePuller(db_engine, api_key), "pull_all", {}))
        except Exception as exc:
            log.warning("Comtrade puller init failed: {err}", err=str(exc))
        try:
            from ingestion.international.eurostat import EurostatPuller
            pullers.append(("Eurostat", EurostatPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("Eurostat puller init failed: {err}", err=str(exc))
        # noaa_ais deprecated 2026-05-17: NOAA retired AIS_Zone_Summary CSV upstream;
        # ais_ground_truth (source id 1122) is the canonical AIS replacement.
        try:
            from ingestion.physical.viirs import VIIRSPuller
            pullers.append(("VIIRS", VIIRSPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("VIIRS puller init failed: {err}", err=str(exc))
        # CEPII BACI — bilateral trade data (monthly)
        try:
            from ingestion.trade.cepii import CEPIIPuller
            pullers.append(("CEPII_BACI", CEPIIPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("CEPII puller init failed: {err}", err=str(exc))
        # FEC campaign finance — PAC + individual contributions (monthly)
        try:
            from ingestion.altdata.campaign_finance import CampaignFinancePuller
            pullers.append(("FEC_Campaign_Finance", CampaignFinancePuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("Campaign Finance puller init failed: {err}", err=str(exc))
        # ICIJ Offshore Leaks — monthly check for database updates + re-scan actors.
        # Honors the SmartScheduler registry hold (match quality under review,
        # docs/handoffs/2026-10-02/OFFSHORE-LEAKS-MATCH-QUALITY.md).
        try:
            from ingestion.smart_scheduler import hold_reason_for
            _offshore_hold = hold_reason_for("offshore_leaks")
            if _offshore_hold:
                log.info("ICIJ Offshore Leaks held: {r}", r=_offshore_hold)
            else:
                from ingestion.altdata.offshore_leaks import OffshoreLeaksPuller
                pullers.append(("ICIJ_Offshore", OffshoreLeaksPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("ICIJ Offshore Leaks puller init failed: {err}", err=str(exc))

        # ── New pullers (2026-04-05 session) ────────────────────────────

        # ICIJ full dataset — 814K entities (monthly re-download + actor discovery).
        # Same offshore_leaks hold: its _discover_actors inserts ICIJ officer and
        # entity names straight into `actors` (2026-11-05: 99,117 actors added
        # while the hold said every automated path honoured it). Its
        # relationships load had no conflict key and re-appended ~3.3M rows per
        # run; since 2026-11-05 it skips an identical stored edge instead.
        try:
            from ingestion.smart_scheduler import hold_reason_for
            _icij_hold = hold_reason_for("offshore_leaks")
            if _icij_hold:
                log.info("ICIJ Full held: {r}", r=_icij_hold)
            else:
                from ingestion.altdata.icij_puller import ICIJPuller
                pullers.append(("ICIJ_Full", ICIJPuller(db_engine), "pull", {}))
        except Exception as exc:
            log.warning("ICIJ Full puller init failed: {err}", err=str(exc))
        # World Bank — 30 countries x 11 indicators (monthly, annual data)
        try:
            from ingestion.international.world_bank_puller import WorldBankPuller
            pullers.append(("World_Bank", WorldBankPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("World Bank puller init failed: {err}", err=str(exc))
        # FinDKG: retired 2026-11-07 (owner). Its data files were never
        # downloaded (every run SKIPPED); the dataset is a static 2018-2023 KG in
        # tab-separated id form, not the JSON this puller reads. A one-time
        # load would go through a converter, not a monthly schedule.
        # OpenSecrets: retired 2026-11-04 (owner). Its API now returns an HTML
        # page and no key is configured; catalog row set active=FALSE.

    elif group_name == "annual":
        try:
            from ingestion.trade.atlas_eci import AtlasECIPuller
            pullers.append(("Atlas_ECI", AtlasECIPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("Atlas ECI puller init failed: {err}", err=str(exc))
        try:
            from ingestion.trade.wiod import WIODPuller
            pullers.append(("WIOD", WIODPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("WIOD puller init failed: {err}", err=str(exc))
        try:
            from ingestion.physical.euklems import EUKLEMSPuller
            pullers.append(("EU_KLEMS", EUKLEMSPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("EU KLEMS puller init failed: {err}", err=str(exc))
        try:
            from ingestion.physical.patents import PatentsPuller
            pullers.append(("USPTO_PV", PatentsPuller(db_engine), "pull_all", {}))
        except Exception as exc:
            log.warning("Patents puller init failed: {err}", err=str(exc))

    return pullers


def run_daily_binance_close() -> dict[str, Any]:
    """Run only Binance's current completed UTC day; never catch up old days."""
    try:
        from db import get_engine

        engine = get_engine()
    except Exception as exc:
        return _unverified_binance_failure("engine_unavailable", exc)
    try:
        return run_pull_group("crypto", engine)
    except Exception as exc:
        # Preserve the scheduler loop and its other jobs. This is one failed
        # attempted cycle, not a request to retry or ingest a previous day.
        return _unverified_binance_failure("cycle_unverified", exc)


def _unverified_binance_failure(phase: str, exc: Exception) -> dict[str, Any]:
    """Report a failed scheduled attempt without claiming a completed receipt."""
    error = f"{phase}:{type(exc).__name__}"
    provider_write_state = "not_started" if phase == "engine_unavailable" else "unknown"
    log.error(
        "Binance_Crypto scheduled cycle FAILED; pull_log completion unverified "
        "({error}); provider_write_state={write_state}",
        error=error, write_state=provider_write_state,
    )
    return {
        "group": "crypto",
        "results": [{
            "puller": "Binance_Crypto", "status": "FAILED", "error": error,
            "pull_log_id": None, "completed_log_persisted": False,
            "provider_write_state": provider_write_state,
        }],
        "success_count": 0, "failure_count": 1, "skipped_count": 0,
    }


def backfill_all(start_date: str = "1970-01-01") -> None:
    """Run all pull groups with historical start dates.

    Sequential execution to avoid rate limiting.

    Parameters:
        start_date: Earliest date for historical backfill.
    """
    from db import get_engine

    try:
        from tqdm import tqdm
    except ImportError:
        tqdm = None

    engine = get_engine()
    groups = ["daily", "weekly", "monthly", "annual"]

    log.info("Starting full historical backfill from {sd}", sd=start_date)

    if tqdm:
        for group in tqdm(groups, desc="Backfill groups"):
            log.info("Backfilling group: {g}", g=group)
            run_pull_group(group, engine)
    else:
        for group in groups:
            log.info("Backfilling group: {g}", g=group)
            run_pull_group(group, engine)

    log.info("Historical backfill complete")


def run_pushshift_backfill(data_dir: str = "/data/pushshift") -> dict[str, Any]:
    """Run Pushshift Reddit historical backfill (manual task).

    Processes all .zst dump files in data_dir.  Not scheduled — run
    manually after downloading dumps via scripts/download_pushshift.py.

    Parameters:
        data_dir: Directory containing Pushshift .zst dump files.

    Returns:
        Summary dict from PushshiftRedditPuller.ingest_directory().
    """
    from db import get_engine

    log.info("Starting Pushshift Reddit backfill from {d}", d=data_dir)

    engine = get_engine()

    from ingestion.altdata.pushshift_reddit import PushshiftRedditPuller

    puller = PushshiftRedditPuller(db_engine=engine)
    result = puller.ingest_directory(data_dir)

    log.info(
        "Pushshift backfill complete — {fp} files, {ri} rows, {err} errors",
        fp=result["files_processed"],
        ri=result["rows_inserted"],
        err=len(result["errors"]),
    )
    return result


# ── Domestic pull functions ───────────────────────────────────────────


def run_daily_pulls(
    start_date: str | date = "1990-01-01", slot: str | None = None, slot_tz: str | None = None,
) -> None:
    """Execute daily FRED and yfinance data pulls.

    Pulls all configured series from FRED and all tickers from yfinance.
    Skips if the market is closed (weekend or holiday). Every slot runs
    yfinance; the 13:30 UTC one is a same-day raw capture (in-progress,
    INCOMPLETE, not an exchange-opening print). The morning slot separately
    targets the prior session after the supported policy boundaries.
    Handles and logs any exception without crashing the scheduler.

    Parameters:
        start_date: Earliest observation date to fetch on first run.
                    Subsequent runs only fetch recent data.
        slot: The "HH:MM" schedule slot this call was registered for, if
              any. A slot released more than DOMESTIC_SLOT_MAX_LATE_MINUTES
              late (an earlier job held the single-threaded loop) is
              skipped rather than run as a mis-timed catch-up.
        slot_tz: The zone ``slot`` is a wall-clock time in (the morning
              slot: America/New_York); None means the UTC host clock.
    """
    from datetime import date as _date

    from ingestion.market_calendar import is_market_open

    if slot is not None:
        late = _slot_lateness(slot) if slot_tz is None else _slot_lateness(slot, tz=slot_tz)
        if late > timedelta(minutes=DOMESTIC_SLOT_MAX_LATE_MINUTES):
            log.warning(
                "Skipping the {s} run_daily_pulls slot: released {m:.0f} min late "
                "(limit {lim} min) by an earlier job holding the scheduler loop",
                s=slot, m=late.total_seconds() / 60, lim=DOMESTIC_SLOT_MAX_LATE_MINUTES,
            )
            return

    today = _date.today()
    market_open = is_market_open(today)

    log.info(
        "Starting daily pulls — start_date={sd}, market_open={mo}",
        sd=start_date, mo=market_open,
    )

    # --- Equity-hours pullers (skip on weekends/holidays) ---
    if not market_open:
        log.info("Market closed ({d}) — skipping equity pullers", d=today)
    else:
        # Scheduled slots get a call-time yfinance window (see
        # YFINANCE_WINDOW_OVERLAP_DAYS); a manual run keeps its explicit start.
        _run_equity_pulls(
            start_date,
            yfinance_start=_routine_yfinance_start() if slot is not None else None,
            yfinance_slot=(_slot_utc_label(slot, slot_tz) if slot is not None and slot_tz
                           else slot),
        )

    # --- 24/7 pullers (crypto, OSINT, sentiment — always run) ---

    # CoinGecko crypto prices
    try:
        from ingestion.coingecko import CoinGeckoPuller
        from db import get_engine

        engine = get_engine()
        cg = CoinGeckoPuller(engine)
        cg.pull_all()
        log.info("CoinGecko crypto pull complete")
    except Exception as exc:
        log.warning("CoinGecko pull failed: {e}", e=str(exc))

    # Google Trends sentiment pull
    try:
        from db import get_engine
        from ingestion.altdata.google_trends import GoogleTrendsPuller

        engine = get_engine()
        gt_puller = GoogleTrendsPuller(db_engine=engine)
        gt_results = gt_puller.pull_all(days_back=30)
        gt_rows = sum(r["rows_inserted"] for r in gt_results)
        log.info("Google Trends daily pull — {n} rows", n=gt_rows)
    except Exception as exc:
        log.warning("Google Trends pull failed: {err}", err=str(exc))

    # Crucix: not run from the daily pulls (2026-11-17). grid-intelligence bridges it
    # every 15 min and SmartScheduler hourly, so its news is already fresh for the
    # FinBERT step below.

    # FinBERT sentiment scoring (runs after text sources are fresh)
    try:
        from db import get_engine
        from ingestion.ml.finbert_scorer import FinBERTScorer

        engine = get_engine()
        fb_scorer = FinBERTScorer(db_engine=engine, batch_size=64)
        fb_results = fb_scorer.score_all_sources()
        fb_total = sum(r.get("rows_scored", 0) for r in fb_results)
        fb_ok = sum(1 for r in fb_results if r.get("status") == "SUCCESS")
        log.info(
            "FinBERT scoring — {n} rows across {ok}/{total} sources",
            n=fb_total, ok=fb_ok, total=len(fb_results),
        )
    except Exception as exc:
        log.warning("FinBERT scoring failed: {err}", err=str(exc))

    # Regime detection (runs after all data is fresh). This is the only writer
    # of regime_history — the table the chat regime context, oracle prediction
    # context and AstroGrid read — so a silent failure here shows up on dad's
    # surfaces as a frozen market read. Log the write outcome, don't just log
    # the classification.
    try:
        from scripts.auto_regime import run
        result = run()
        # data_as_of is the date the reading is really about; the row's own
        # obs_date is always today. While the resolver was down those were five
        # months apart and nothing in this line said so.
        log.info(
            "Auto regime detection — state={s}, confidence={c}, regime_history={rh}, "
            "data_as_of={da} ({age} days old)",
            s=result.get("regime", "?"),
            c=result.get("confidence", "?"),
            # False without an error: the day's row already held these values (#1302).
            rh=result.get("regime", "?") if result.get("regime_history_written")
            else "NOT WRITTEN" if result.get("regime_history_error") else "unchanged",
            da=result.get("data_as_of") or "unknown",
            age=result.get("data_staleness_days") if result.get("data_staleness_days") is not None
            else "?",
        )
        if result.get("regime_history_error"):
            log.warning(
                "Auto regime detection could not update regime_history: {e}",
                e=result["regime_history_error"],
            )
    except Exception as exc:
        log.error("Auto regime detection failed: {err}", err=str(exc))
        try:
            from alerts.email import alert_on_failure
            alert_on_failure("Auto regime detection", str(exc))
        except Exception as exc2:
            log.debug("Scheduler: auto regime alert send failed: {e}", e=str(exc2))

    log.info("Daily pulls finished")


def run_yfinance_morning_slot(
    start_date: str | date = "1990-01-01",
    slot: str = YFINANCE_MORNING_SLOT_UTC,
    now_utc: datetime | None = None,
) -> None:
    """Capture the prior session's qualified daily close (yfinance only).

    Runs every day at 05:15 UTC, which is after the next New York local
    midnight in both EDT and EST, and pulls only when the PREVIOUS UTC
    calendar day was a US trading session -- so Friday's close is captured
    on Saturday and Monday's on Tuesday, whether or not today is a session.
    Sunday, and the day after a weekend-adjacent holiday, skip.

    This is the completed-close capture, separate from the 13:30Z same-day raw
    snapshot (09:30 EDT / 08:30 EST, with no opening-print promise) and the
    16:00/20:00/22:00Z same-day snapshots. The daily-bar Open returned next
    morning is a later provider observation, not an opening-time observation.
    Generic US-listed policy waits for New York midnight; SPY close retains
    its UTC-day exception. Neither policy certifies provider finality.

    Uses the same lateness guard as run_daily_pulls, evaluated on the UTC
    clock the slot is registered on.

    Parameters:
        start_date: Accepted for registration symmetry but not used: the
            request window is computed at call time (_routine_yfinance_start),
            so a scheduler (re)started after the session still captures it.
        slot: The "HH:MM" UTC slot this call was registered for.
        now_utc: Aware UTC clock override (tests).
    """
    from ingestion.market_calendar import is_market_open

    now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    late = _slot_lateness(slot, now)
    if late > timedelta(minutes=DOMESTIC_SLOT_MAX_LATE_MINUTES):
        log.warning(
            "Skipping the {s} yfinance morning slot: released {m:.0f} min late "
            "(limit {lim} min) by an earlier job holding the scheduler loop",
            s=slot, m=late.total_seconds() / 60, lim=DOMESTIC_SLOT_MAX_LATE_MINUTES,
        )
        return

    prior_day = now.date() - timedelta(days=1)
    if not is_market_open(prior_day):
        log.info(
            "yfinance morning slot: {d} was not a US trading session — nothing to capture",
            d=prior_day,
        )
        return

    log.info(
        "yfinance morning slot: capturing the qualified close for {d}", d=prior_day,
    )
    _run_yfinance_daily(
        _routine_yfinance_start(now), slot=slot,
        purpose="completed_session_capture", target_session=prior_day,
    )


def run_etf_flows_morning_slot(
    db_engine: Engine,
    slot: str = ETF_FLOWS_MORNING_SLOT_UTC,
    now_utc: datetime | None = None,
) -> dict[str, Any] | None:
    """Store the prior session's ETF flow rows once New York's date has moved on.

    Registered every day at ``ETF_FLOWS_MORNING_SLOT_UTC``. It runs the
    ``etf_flows`` group (the ``ETF_Flows`` puller alone) only when the
    previous UTC calendar day was a US trading session, so Friday is stored on
    Saturday and Monday on Tuesday; Sunday, Monday and the day after a holiday
    skip. Same lateness guard as the yfinance morning slot.

    The pull is the short one (``pull_etf_recent``: the revision window) and
    gets ``ETF_FLOWS_MORNING_BUDGET_S`` from here, computed once so a retry of
    the group cannot renew it. The lateness guard bounds when the slot may
    start; this bounds how long it holds the scheduler's one thread.

    Parameters:
        db_engine: SQLAlchemy engine.
        slot: The "HH:MM" UTC slot this call was registered for.
        now_utc: Aware UTC clock override (tests).

    Returns:
        The group summary, or None when the slot was skipped.
    """
    from ingestion.market_calendar import is_market_open

    now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    late = _slot_lateness(slot, now)
    if late > timedelta(minutes=DOMESTIC_SLOT_MAX_LATE_MINUTES):
        log.warning(
            "Skipping the {s} ETF flows morning slot: released {m:.0f} min late "
            "(limit {lim} min) by an earlier job holding the scheduler loop",
            s=slot, m=late.total_seconds() / 60, lim=DOMESTIC_SLOT_MAX_LATE_MINUTES,
        )
        return None

    prior_day = now.date() - timedelta(days=1)
    if not is_market_open(prior_day):
        log.info(
            "ETF flows morning slot: {d} was not a US trading session — nothing to store",
            d=prior_day,
        )
        return None

    log.info("ETF flows morning slot: storing the ETF flow rows for {d}", d=prior_day)
    deadline_at = time.monotonic() + ETF_FLOWS_MORNING_BUDGET_S
    return _with_db_retry(
        run_pull_group, ETF_FLOWS_GROUP, db_engine, {_ETF_FLOWS_DEADLINE_KEY: deadline_at},
    )


def _completed_spy_close_window(
    start_date: str | date, *, now_utc: datetime | None = None,
) -> tuple[date, date] | None:
    """One completed trading session omitted by this scheduler's start date.

    This is a forward daily check, bounded by the close contract's existing
    four-calendar-day capture policy. It never selects a historical range.
    """
    from ingestion.market_calendar import last_trading_day
    from price_close_contract import SPY_CAPTURE_MAX_LOOKBACK_DAYS

    now = now_utc or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("SPY close window requires an aware UTC clock")
    utc_today = now.astimezone(timezone.utc).date()
    completed_session = last_trading_day(utc_today - timedelta(days=1))
    requested_start = (
        start_date if isinstance(start_date, date)
        else date.fromisoformat(start_date)
    )
    if (requested_start <= completed_session or
            (utc_today - completed_session).days > SPY_CAPTURE_MAX_LOOKBACK_DAYS):
        return None
    return completed_session, completed_session + timedelta(days=1)


def _pull_completed_spy_close(
    puller: Any, start_date: str | date, *, now_utc: datetime | None = None,
) -> tuple[date, dict[str, Any]] | None:
    """Fetch only the omitted completed SPY close through the marked writer.

    Yahoo's end is exclusive. The puller retains the post-UTC-day marker and
    exact raw-row dedupe; this request writes no other OHLCV field.
    """
    window = _completed_spy_close_window(start_date, now_utc=now_utc)
    if window is None:
        return None
    result = puller.pull_ticker(
        "SPY", start_date=window[0], end_date=window[1],
        interval="1d", only_fields=frozenset({"close"}),
    )
    return window[0], result


# The one per-item PARTIAL that is the writer's normal path: yfinance_pull
# refuses a provisional SPY close (and one past the lookback), counts it in
# daily_policy_refusals and appends this exact error. See _run_yfinance_daily.
_YF_EXPECTED_REFUSAL = "Daily captures refused: incomplete or unknown session policy"


def _is_expected_spy_refusal(item: Any) -> bool:
    return (
        isinstance(item, dict)
        and item.get("ticker") == "SPY"
        and item.get("status") == "PARTIAL"
        and bool(item.get("daily_policy_refusals"))
        and not item.get("raw_value_refusals")
        and not item.get("error")
        and item.get("errors") == [_YF_EXPECTED_REFUSAL]
    )


def _normalize_expected_spy_refusal(results: Any) -> Any:
    """Treat the expected SPY provisional-close refusal as a clean check.

    Only that single, exactly-matching refusal is normalized (SPY, PARTIAL, the
    expected error and nothing else, no raw-value refusals); any other error on
    any item keeps the run PARTIAL. A refusal that wrote nothing becomes
    ``duplicate_only`` (a checked ticker with no new rows), not ``no_data``.

    Accepts the plain ``pull_all`` list or its ``should_continue`` envelope
    (the SmartScheduler path): the envelope's ``results`` are normalized and
    its per-outcome ``counts`` follow any ``no_data`` -> ``duplicate_only``.
    """
    if isinstance(results, dict) and isinstance(results.get("results"), list):
        items = results["results"]
        normalized = _normalize_expected_spy_refusal(items)
        moved = sum(
            1 for before, after in zip(items, normalized)
            if isinstance(before, dict) and before.get("outcome") == "no_data"
            and after.get("outcome") == "duplicate_only"
        )
        envelope = {**results, "results": normalized}
        counts = results.get("counts")
        if moved and isinstance(counts, dict) and all(
            isinstance(counts.get(k), int) for k in ("no_data", "duplicate_only")
        ):
            envelope["counts"] = {**counts, "no_data": counts["no_data"] - moved,
                                  "duplicate_only": counts["duplicate_only"] + moved}
        return envelope
    if not isinstance(results, list):
        return results
    return [
        {**item, "status": "SUCCESS", "errors": [],
         "outcome": "duplicate_only" if item.get("outcome") == "no_data" else item.get("outcome")}
        if _is_expected_spy_refusal(item) else item
        for item in results
    ]


def _log_yfinance_item_issues(results: Any, normalized: Any) -> None:
    """Log every not-clean item with its error so "N of 70" is reconstructible."""
    if not isinstance(results, list) or not isinstance(normalized, list):
        return
    expected = [r.get("ticker") for r in results if _is_expected_spy_refusal(r)]
    issues = [
        (r.get("ticker"), r.get("status"), r.get("outcome"),
         str((r.get("errors") or [r.get("error") or ""])[0])[:80])
        for r in normalized
        if isinstance(r, dict) and (
            r.get("status") != "SUCCESS" or r.get("errors") or r.get("outcome") in ("no_data", "error"))
    ]
    if expected:
        log.info(
            "yfinance daily pull — expected provisional-close refusal for {t} "
            "(counted as a clean check)", t=expected,
        )
    if issues:
        log.warning(
            "yfinance daily pull — {n} of {total} item(s) not clean: {f}",
            n=len(issues), total=len(results), f=issues[:30],
        )


def _run_yfinance_daily(
    start_date: str | date, *, slot: str | None = None,
    purpose: str = "manual", target_session: date | None = None,
) -> None:
    """YFinance_Daily pull plus the completed-SPY-close check.

    Shared by ``_run_equity_pulls`` (13:30/16:00/20:00/22:00 UTC slots) and
    ``run_yfinance_morning_slot`` (05:15 UTC). Handles and logs its own
    exceptions so a yfinance failure never aborts the caller.
    """
    try:
        from db import get_engine
        from ingestion.yfinance_pull import YFinancePuller

        engine = get_engine()
        yf_puller = YFinancePuller(db_engine=engine)
        # results is the plain list[dict] shape (should_continue not passed
        # here) — each item now also carries an "outcome" key (Check 1a,
        # fable-hermes-repair-bound follow-up review, 2026-09-19):
        # "inserted" | "duplicate_only" | "no_data" | "error".
        from ingestion.puller_run import classify_outcome as _classify_outcome
        from ingestion.pull_context import PullContext
        # Target attribution describes intent, not proof of a qualified raw row.
        attribution = (
            f"slot_utc={slot or 'manual'}; purpose={purpose}; "
            f"target_session={target_session.isoformat() if target_session else 'unspecified'}"
        )
        with PullContext(engine, "YFinance_Daily") as ctx:
            results = yf_puller.pull_all(start_date=start_date)
            # The expected SPY provisional-close refusal must not make every
            # run PARTIAL (and freeze source_catalog.last_pull_at).
            checked = _normalize_expected_spy_refusal(results)
            outcome, total_rows, note = _classify_outcome(checked)
            ctx.record_rows(total_rows)
            # Keep the classification marker first: PullContext uses it for
            # NO_NEW_DATA/SKIPPED events. Preserve the original detail as well.
            receipt_note = (
                f"{outcome}: {note}; {attribution}" if note
                else f"{outcome}: {attribution}"
            )
            if outcome in {"FAILED", "PARTIAL"}:
                ctx.set_status(outcome, receipt_note)
            else:
                ctx.set_note(receipt_note)
        succeeded = sum(1 for r in checked if r["status"] == "SUCCESS")
        log.info(
            "yfinance daily pull complete — {ok}/{total} tickers checked, {rows} rows",
            ok=succeeded,
            total=len(results),
            rows=total_rows,
        )
        fallback_started = datetime.now(timezone.utc)
        fallback_attribution = (
            f"slot_utc={slot or 'manual'}; purpose=completed_spy_close_fallback"
        )
        completed_spy = _pull_completed_spy_close(yf_puller, start_date)
        if completed_spy is not None:
            completed_day, spy_result = completed_spy
            fallback_outcome, fallback_rows, fallback_note = _classify_outcome(spy_result)
            # This is the fallback's reported write outcome, not a qualified-
            # close attestation. It never changes the main outcome or freshness.
            detail = fallback_note or spy_result.get("outcome", "")
            _write_job_pull_log(
                engine, "YFinance_Completed_SPY_Close", None, fallback_started,
                fallback_outcome if fallback_outcome in {"FAILED", "PARTIAL"} else "SUCCESS",
                fallback_rows,
                f"{fallback_outcome}: {fallback_attribution}; "
                f"target_session={completed_day.isoformat()}; {detail}",
            )
            log.info(
                "SPY completed-close check for {d}: outcome={o}, rows={n}",
                d=completed_day, o=spy_result["outcome"],
                n=spy_result["rows_inserted"],
            )
        else:
            _write_job_pull_log(
                engine, "YFinance_Completed_SPY_Close", None, fallback_started,
                "SUCCESS", 0,
                "SKIPPED: no omitted completed session within the capture lookback; "
                f"{fallback_attribution}; target_session=not_requested",
            )
        # Surface per-ticker failures here too instead of only in
        # pull_ticker's own log lines — this is the function actually
        # wired to the 4x/day cron, so this is where an operator/Hermes
        # would look first for "which tickers didn't check cleanly today".
        _log_yfinance_item_issues(results, checked)
        # Cadence checks are logged, but only complete positive-write runs
        # establish source freshness (the same rule as SmartScheduler).
        if outcome == "SUCCESS":
            try:
                with engine.begin() as conn:
                    conn.execute(text(
                        "UPDATE source_catalog SET last_pull_at = NOW() "
                        "WHERE LOWER(name) = LOWER(:name)"
                    ), {"name": "yfinance"})
            except Exception:
                pass
        else:
            log.warning(
                "yfinance daily pull: {o} — last_pull_at NOT advanced", o=outcome,
            )
    except Exception as exc:
        log.error("yfinance daily pull failed: {err}", err=str(exc))
        try:
            from alerts.email import alert_on_failure_with_fix
            alert_on_failure_with_fix("yfinance", str(exc), {
                "diagnose": "python -c \"import yfinance; print(yfinance.Ticker('SPY').info.get('regularMarketPrice'))\"",
                "fix": "pip install --upgrade yfinance",
                "retry": 'cd /data/grid_v4/grid_release && python -c "from ingestion.yfinance_pull import YFinancePuller; from db import get_engine; YFinancePuller(get_engine()).pull_all()"',
                "file": "grid/ingestion/yfinance_pull.py",
            })
        except Exception as exc2:
            log.debug("Scheduler: yfinance alert send failed: {e}", e=str(exc2))


def _run_equity_pulls(
    start_date: str | date = "1990-01-01", yfinance_start: str | date | None = None,
    yfinance_slot: str | None = None,
) -> None:
    """Equity-hours pullers — only called when market is open.

    ``start_date`` feeds the date-floored pullers; yfinance uses
    ``yfinance_start`` when given (scheduled slots), else ``start_date``.
    """
    from db import get_engine

    # FRED pull
    try:
        from config import settings
        from db import get_engine
        from ingestion.fred import FREDPuller

        engine = get_engine()
        fred = FREDPuller(api_key=settings.FRED_API_KEY, db_engine=engine)
        # Keep FRED's per-series seven-day fetch overlap; existing observation
        # dates remain deduped, so this does not persist revised values.
        results = fred.pull_all()
        total_rows = sum(r["rows_inserted"] for r in results)
        succeeded = sum(1 for r in results if r["status"] == "SUCCESS")
        log.info(
            "FRED daily pull complete — {ok}/{total} series, {rows} acknowledged inserts",
            ok=succeeded,
            total=len(results),
            rows=total_rows,
        )
        if any(r.get("commit_outcome_unknown") for r in results):
            log.warning("FRED daily pull has unknown commit outcomes; insert sum is an acknowledged lower bound")
    except Exception as exc:
        log.error("FRED daily pull failed: {err}", err=str(exc))
        try:
            from alerts.email import alert_on_failure_with_fix
            alert_on_failure_with_fix("FRED", str(exc), {
                "diagnose": 'curl -s "https://api.stlouisfed.org/fred/series?api_key=$FRED_API_KEY&series_id=DFF&file_type=json" | head -5',
                "fix": "Check FRED_API_KEY in .env",
                "retry": 'cd /data/grid_v4/grid_release && python -c "from ingestion.fred import FREDPuller; from config import settings; from db import get_engine; FREDPuller(settings.FRED_API_KEY, get_engine()).pull_all()"',
                "file": "grid/ingestion/fred.py",
            })
        except Exception as exc2:
            log.debug("Scheduler: FRED alert send failed: {e}", e=str(exc2))

    # yfinance pull (every slot, including the 13:30 UTC same-day raw capture).
    _run_yfinance_daily(
        yfinance_start if yfinance_start is not None else start_date,
        slot=yfinance_slot,
        purpose="same_day_raw_snapshot" if yfinance_slot is not None else "manual",
        target_session=_scheduler_utc_now().date() if yfinance_slot is not None else None,
    )

    # The stale-price auto-fallback (ingestion/price_fallback.py) is retired:
    # it wrote backdated resolved_series vintages directly and, on the
    # production schema, every write failed (E1-V7 / DATA-FIX DFa).

    # EDGAR Form 4 insider transactions (daily)
    try:
        from db import get_engine
        from ingestion.altdata.insider_filings import InsiderFilingsPuller

        engine = get_engine()
        puller = InsiderFilingsPuller(db_engine=engine)
        result = puller.pull_all(days_back=1)
        log.info("Form 4 daily pull complete — {r}", r=result)
    except Exception as exc:
        log.error("Form 4 daily pull failed: {err}", err=str(exc))
        try:
            from alerts.email import alert_on_failure
            alert_on_failure("EDGAR Form 4", str(exc))
        except Exception as exc2:
            log.debug("Scheduler: EDGAR Form 4 alert send failed: {e}", e=str(exc2))

    # Options chain pull
    try:
        from db import get_engine
        from ingestion.options import DEDICATED_HANDOFF_REASON, OptionsPuller

        engine = get_engine()
        puller = OptionsPuller(db_engine=engine)
        results = puller.pull_all(capture_source="daily_scheduler")
        if results and all(r.get("reason") == DEDICATED_HANDOFF_REASON for r in results):
            # Schwab mode with GRID_OPTIONS_DEDICATED_TIMER=1, from 10:20 New York: the dedicated
            # options timer runs this slot's full universe. Not the "complete" line, which
            # scripts/gem_daily_capture.py reads (ingestion/options.py dedicated_timer_handoff).
            log.info(
                "Options daily pull handed off to the dedicated options timer ({n} tickers not requested here)",
                n=len(results),
            )
        else:
            succeeded = sum(1 for r in results if r["status"] == "SUCCESS")
            total_snaps = sum(r.get("snapshots", 0) for r in results)
            log.info(
                "Options daily pull complete — {ok}/{total} tickers, {snaps} snapshots",
                ok=succeeded, total=len(results), snaps=total_snaps,
            )
    except Exception as exc:
        log.error("Options daily pull failed: {err}", err=str(exc))
        try:
            from alerts.email import alert_on_failure
            alert_on_failure("Options chain", str(exc))
        except Exception as exc2:
            log.debug("Scheduler: options chain alert send failed: {e}", e=str(exc2))

    # Options mispricing scan (runs after pull)
    try:
        from db import get_engine
        from discovery.options_scanner import OptionsScanner

        engine = get_engine()
        scanner = OptionsScanner(engine)
        opps = scanner.scan_all(min_score=5.0)
        n_100x = sum(1 for o in opps if o.is_100x)
        if opps:
            scanner.persist_scan(opps)
        log.info(
            "Options mispricing scan — {n} opportunities, {x} potential 100x+",
            n=len(opps), x=n_100x,
        )
    except Exception as exc:
        log.error("Options mispricing scan failed: {err}", err=str(exc))
        try:
            from alerts.email import alert_on_failure
            alert_on_failure("Options mispricing scan", str(exc))
        except Exception as exc2:
            log.debug("Scheduler: options mispricing alert send failed: {e}", e=str(exc2))

    # Celestial / esoteric feature computation
    try:
        from ingestion.celestial.lunar import LunarCyclePuller
        from ingestion.celestial.planetary import PlanetaryAspectPuller
        from ingestion.celestial.vedic import VedicAstroPuller
        from ingestion.celestial.chinese import ChineseCalendarPuller
        from ingestion.celestial.solar import SolarActivityPuller

        engine = get_engine()
        for PullerClass in [LunarCyclePuller, PlanetaryAspectPuller, VedicAstroPuller, ChineseCalendarPuller, SolarActivityPuller]:
            try:
                puller = PullerClass(db_engine=engine)
                result = puller.pull_all()
                log.info("{cls} — {rows} rows", cls=PullerClass.__name__, rows=result.get("rows_inserted", 0))
            except Exception as exc:
                log.warning("{cls} failed: {e}", cls=PullerClass.__name__, e=str(exc))
    except Exception as exc:
        log.debug("Celestial data pull skipped: {e}", e=str(exc))

    # CBOE volatility indices pull
    try:
        from db import get_engine
        from ingestion.altdata.cboe_indices import CBOEIndicesPuller

        engine = get_engine()
        cboe_puller = CBOEIndicesPuller(db_engine=engine)
        cboe_results = cboe_puller.pull_all(days_back=30)
        cboe_rows = sum(r["rows_inserted"] for r in cboe_results)
        log.info("CBOE indices daily pull — {n} rows", n=cboe_rows)
    except Exception as exc:
        log.warning("CBOE indices pull failed: {err}", err=str(exc))

    # Federal Reserve speeches and FOMC calendar
    try:
        from db import get_engine
        from ingestion.altdata.fed_speeches import FedSpeechPuller

        engine = get_engine()
        fed_puller = FedSpeechPuller(db_engine=engine)
        fed_results = fed_puller.pull_all(days_back=30)
        fed_rows = sum(r["rows_inserted"] for r in fed_results)
        log.info("Fed speeches daily pull — {n} rows", n=fed_rows)
    except Exception as exc:
        log.warning("Fed speeches pull failed: {err}", err=str(exc))

    # Repo and money market stress indicators
    try:
        from config import settings
        from db import get_engine
        from ingestion.altdata.repo_market import RepoMarketPuller

        engine = get_engine()
        repo_puller = RepoMarketPuller(
            api_key=settings.FRED_API_KEY, db_engine=engine
        )
        repo_results = repo_puller.pull_all(days_back=30)
        repo_rows = sum(r["rows_inserted"] for r in repo_results)
        log.info("Repo market daily pull — {n} rows", n=repo_rows)
    except Exception as exc:
        log.warning("Repo market pull failed: {err}", err=str(exc))

    # Full yield curve pull
    try:
        from config import settings
        from db import get_engine
        from ingestion.altdata.yield_curve_full import FullYieldCurvePuller

        engine = get_engine()
        yc_puller = FullYieldCurvePuller(
            api_key=settings.FRED_API_KEY, db_engine=engine
        )
        yc_results = yc_puller.pull_all(days_back=30)
        yc_rows = sum(r["rows_inserted"] for r in yc_results)
        log.info("Full yield curve daily pull — {n} rows", n=yc_rows)
    except Exception as exc:
        log.warning("Full yield curve pull failed: {err}", err=str(exc))

def run_monthly_pulls(start_date: str | date = "1990-01-01") -> None:
    """Execute monthly BLS data pulls.

    Pulls all configured BLS series. Handles exceptions without crashing.

    Parameters:
        start_date: Earliest year to fetch is derived from this date.
    """
    log.info("Starting monthly BLS pull — start_date={sd}", sd=start_date)

    try:
        from db import get_engine
        from ingestion.bls import BLSPuller

        from config import settings
        start_year = int(str(start_date)[:4])
        engine = get_engine()
        bls = BLSPuller(db_engine=engine, api_key=settings.BLS_API_KEY or None)
        result = bls.pull_series(start_year=start_year)
        log.info(
            "BLS monthly pull complete — {rows} rows, status={st}",
            rows=result["rows_inserted"],
            st=result["status"],
        )
    except Exception as exc:
        log.error("BLS monthly pull failed: {err}", err=str(exc))
        try:
            from alerts.email import alert_on_failure
            alert_on_failure("BLS", str(exc))
        except Exception as exc2:
            log.debug("Scheduler: BLS alert send failed: {e}", e=str(exc2))

    # 13F quarterly holdings (run monthly, only new filings)
    try:
        from db import get_engine
        from ingestion.altdata.institutional_flows import InstitutionalFlowsPuller

        engine = get_engine()
        puller = InstitutionalFlowsPuller(db_engine=engine)
        result = puller.pull_13f_only()
        log.info("13F pull complete — {r}", r=result)
    except Exception as exc:
        log.error("13F pull failed: {err}", err=str(exc))
        try:
            from alerts.email import alert_on_failure
            alert_on_failure("EDGAR 13F", str(exc))
        except Exception as exc2:
            log.debug("Scheduler: EDGAR 13F alert send failed: {e}", e=str(exc2))

    # institutional_holdings (13F, live) — a separate table/writer from the
    # signal_sources-based InstitutionalFlowsPuller above. This was
    # catalogued in scripts/hermes_operator.py's _SOURCE_EXTRAS (for the
    # PULL FIXER's diagnostics) but never actually invoked by anything, so
    # institutional_holdings silently stopped ingesting new quarters after
    # 2026-04-12. Wiring it in here — the job that already runs monthly —
    # revives it. SEC13FLiveIngestor.run() catches up on every report_date
    # missed while this was dormant, bounded by EDGAR's per-CIK "recent"
    # filings window (see list_recent_13f_filings), then is a cheap no-op
    # ("up_to_date") every month after that.
    try:
        from db import get_engine
        from ingestion.altdata.sec_13f_live import SEC13FLiveIngestor

        engine = get_engine()
        ingestor = SEC13FLiveIngestor(engine=engine)
        results = ingestor.run()
        ok = sum(1 for r in results if r.status == "ok")
        rows = sum(r.rows_written for r in results)
        log.info(
            "13F live (institutional_holdings) pull complete — "
            "{ok}/{n} filers ok, {r} rows written",
            ok=ok, n=len(results), r=rows,
        )
    except Exception as exc:
        log.error("13F live (institutional_holdings) pull failed: {err}", err=str(exc))
        try:
            from alerts.email import alert_on_failure
            alert_on_failure("SEC 13F live (institutional_holdings)", str(exc))
        except Exception as exc2:
            log.debug("Scheduler: SEC 13F live alert send failed: {e}", e=str(exc2))

    log.info("Monthly pulls finished")


# ── Scheduler entry point ─────────────────────────────────────────────


def start_scheduler() -> None:
    """Start the unified GRID ingestion scheduler.

    All source schedules are registered on a single ``schedule`` instance:

    Domestic:
    - 4x daily: open (9:30 AM ET), midday (12 PM ET), close (4 PM ET), post-close (6 PM ET)
    - Equity pullers gated by market calendar; domestic 24/7 pullers run every day
    - Binance completed UTC daily closes: one independent seven-day UTC slot
    - Monthly pulls on the 5th at 9:00 AM (BLS, EDGAR 13F)
    - Weekly SEC velocity on Sundays at 10:00 AM

    Tiingo daily prices:
    - Weekdays at TIINGO_PRICES_SLOT New York time (20:05) on their own worker
      thread (never inside the sequential loop; see start_tiingo_prices_worker)

    International/trade/physical:
    - Daily at 8:00 PM ET on weekdays (ECB, BCB, MAS, AKShare, EDINET, etc.)
    - Weekly on Sundays at 3:00 AM (OECD, BIS, IMF, etc.)
    - Monthly on the 2nd at 06:00 UTC (Comtrade, Eurostat, NOAA, VIIRS, CEPII)
    - Annual on Jan 15 at 06:30 UTC (Atlas ECI, WIOD, EU KLEMS, Patents)

    Runs ``schedule.run_pending()`` in a single loop with 60-second sleep.
    """
    log.info("Starting GRID unified ingestion scheduler")
    _last_run.update(_load_last_run())
    if _last_run:
        log.info("Restored scheduler run dates: {r}", r=dict(sorted(_last_run.items())))

    # For ongoing pulls, use recent date
    ongoing_start = date.today().isoformat()

    # Register the required crypto close before the 20:00 domestic and extended
    # jobs. schedule.at(..., "UTC") converts from UTC even on a non-UTC host.
    # The scheduler is still single-threaded: an earlier hung job can delay
    # this slot, and a missed UTC day is not repaired automatically.
    schedule.every().day.at("20:00", "UTC").do(run_daily_binance_close)

    # --- Domestic schedules ---

    # Domestic slots: 09:30 New York (13:30Z EDT / 14:30Z EST, see
    # DOMESTIC_MORNING_SLOT), then 16:00/20:00/22:00 fixed on the UTC host.
    # yfinance runs in every slot as raw snapshots, without an opening-print
    # promise. The 05:15 morning slot targets the prior session separately.
    # Weekdays: full pull (equity + 24/7). Weekends: 24/7 only (market gate skips equity).
    # Each slot is lateness-guarded (see DOMESTIC_SLOT_MAX_LATE_MINUTES).
    for day in ["monday", "tuesday", "wednesday", "thursday", "friday",
                "saturday", "sunday"]:
        getattr(schedule.every(), day).at(DOMESTIC_MORNING_SLOT, DOMESTIC_MORNING_SLOT_TZ).do(
            run_daily_pulls, start_date=ongoing_start,
            slot=DOMESTIC_MORNING_SLOT, slot_tz=DOMESTIC_MORNING_SLOT_TZ,
        )
        for utc_time in DOMESTIC_UTC_SLOTS:
            getattr(schedule.every(), day).at(utc_time).do(
                run_daily_pulls, start_date=ongoing_start, slot=utc_time
            )

    # Hermes-independent flow materialization (see FLOW_MATERIALIZE_SLOT_UTC):
    # weekdays after the 22:00Z slot, outside the 03:30-10:30Z backup window.
    for day in ["monday", "tuesday", "wednesday", "thursday", "friday"]:
        getattr(schedule.every(), day).at(FLOW_MATERIALIZE_SLOT_UTC, "UTC").do(
            run_flow_materialize_daily, slot=FLOW_MATERIALIZE_SLOT_UTC
        )

    # yfinance-only morning slot: targets a POLICY_ELIGIBLE close for the prior
    # session (see YFINANCE_MORNING_SLOT_UTC). Registered every day; the
    # function itself runs only when the previous day was a US session
    # (Saturday for Friday, Tuesday for Monday). The explicit "UTC" makes it
    # fire at 05:15Z on a non-UTC host too; the lateness guard uses the same
    # UTC clock.
    schedule.every().day.at(YFINANCE_MORNING_SLOT_UTC, "UTC").do(
        run_yfinance_morning_slot, start_date=ongoing_start,
        slot=YFINANCE_MORNING_SLOT_UTC,
    )

    # Monthly BLS pull on the 5th (idempotent — won't re-run if already done this month)
    def _monthly_check() -> None:
        if date.today().day >= 5 and _should_run("monthly_bls", "month"):
            _with_db_retry(run_monthly_pulls, start_date=ongoing_start)
            _mark_run("monthly_bls")

    schedule.every().day.at("09:00").do(_monthly_check)

    # Weekly SEC velocity pull on Sundays
    def _weekly_velocity() -> None:
        try:
            from db import get_engine
            from ingestion.sec_velocity import SECVelocityPuller

            engine = get_engine()
            puller = SECVelocityPuller(db_engine=engine)
            result = puller.pull_weekly_velocity(weeks_back=1)
            log.info(
                "SEC velocity weekly pull — {rows} rows, {s} sectors",
                rows=result["rows_inserted"],
                s=result.get("sectors_found", 0),
            )
        except ImportError as exc:
            # Optional `edgar` package not installed — don't alert or emit an
            # ERROR every cycle; the feature is simply unavailable in this env.
            log.warning(
                "SEC velocity skipped: optional dependency missing ({e})",
                e=str(exc),
            )
        except Exception as exc:
            log.error("SEC velocity pull failed: {err}", err=str(exc))
            try:
                from alerts.email import alert_on_failure
                alert_on_failure("SEC velocity", str(exc))
            except Exception as exc2:
                log.debug("Scheduler: SEC velocity alert send failed: {e}", e=str(exc2))

    schedule.every().sunday.at("10:00").do(_weekly_velocity)

    # --- International/extended schedules (now unified) ---
    try:
        from db import get_engine

        ext_engine = get_engine()

        # Daily at 8:00 PM on weekdays
        for day in ["monday", "tuesday", "wednesday", "thursday", "friday"]:
            getattr(schedule.every(), day).at("20:00").do(
                run_pull_group, "daily", ext_engine
            )

        # Tiingo daily prices: own slot, own worker thread (never blocks
        # this loop -- see TIINGO_PRICES_SLOT). The weekday is New York's:
        # schedule (1.2.2, the pinned version) computes the day and the time
        # in the slot's zone, so Friday 20:05 New York fires on Saturday UTC.
        for day in ["monday", "tuesday", "wednesday", "thursday", "friday"]:
            getattr(schedule.every(), day).at(TIINGO_PRICES_SLOT, TIINGO_PRICES_SLOT_TZ).do(
                start_tiingo_prices_worker, ext_engine
            )

        # ETF flow proxies after New York midnight (see ETF_FLOWS_MORNING_SLOT_UTC).
        # Registered every day; the function runs only after a US session.
        schedule.every().day.at(ETF_FLOWS_MORNING_SLOT_UTC, "UTC").do(
            run_etf_flows_morning_slot, ext_engine, slot=ETF_FLOWS_MORNING_SLOT_UTC,
        )

        # Weekly on Sundays at 3:00 AM
        schedule.every().sunday.at("03:00").do(run_pull_group, "weekly", ext_engine)

        # Monthly on the 2nd (idempotent)
        def _monthly_extended() -> None:
            if date.today().day >= 2 and _should_run("monthly_intl", "month"):
                _with_db_retry(run_pull_group, "monthly", ext_engine)
                _mark_run("monthly_intl")

        # After the 05:15Z yfinance morning slot: this group runs for hours on
        # the single scheduler thread, and at 04:00 it pushed that slot past
        # its lateness limit.
        schedule.every().day.at(EXTENDED_MONTHLY_SLOT_UTC, "UTC").do(_monthly_extended)

        # Annual on January 15 (idempotent)
        def _annual_extended() -> None:
            if date.today().month == 1 and date.today().day >= 15 and _should_run("annual_intl", "year"):
                _with_db_retry(run_pull_group, "annual", ext_engine)
                _mark_run("annual_intl")

        schedule.every().day.at(EXTENDED_ANNUAL_SLOT_UTC, "UTC").do(_annual_extended)

        log.info("International/trade/physical schedules registered")
    except Exception as exc:
        log.warning(
            "Extended schedules (international/trade/physical) not registered: {e}",
            e=str(exc),
        )

    # ── Business News Intelligence Analysis (every 6h, aligned with Oracle) ──

    def _run_business_news_analysis() -> None:
        """Run all business news intelligence modules after data pull."""
        try:
            from db import get_engine
            eng = get_engine()

            # 1. News momentum — sentiment acceleration/deceleration + divergence
            try:
                from intelligence.news_momentum import NewsMomentumEngine
                nme = NewsMomentumEngine(eng)
                result = nme.run_full_scan()
                log.info(
                    "News momentum: {s} signals, {d} divergences",
                    s=result.get("signals_generated", 0),
                    d=result.get("divergences", 0),
                )
            except Exception as exc:
                log.warning("News momentum scan failed: {e}", e=str(exc))

            # 2. Deal detection — M&A, partnerships, IPOs from news flow
            try:
                from intelligence.deal_detector import DealDetector
                dd = DealDetector(eng)
                result = dd.scan_recent_news(hours=12)
                log.info(
                    "Deal detector: {d} deals from {n} articles",
                    d=result.get("deals_detected", 0),
                    n=result.get("articles_scanned", 0),
                )
            except Exception as exc:
                log.warning("Deal detection scan failed: {e}", e=str(exc))

            # 3. Business news parser — structured event extraction
            try:
                from intelligence.business_news_parser import BusinessNewsParser
                bnp = BusinessNewsParser(eng)
                result = bnp.scan_recent_news(hours=12)
                log.info(
                    "Business events: {e} events from {n} articles",
                    e=result.get("events_detected", 0),
                    n=result.get("articles_scanned", 0),
                )
            except Exception as exc:
                log.warning("Business news parsing failed: {e}", e=str(exc))

            # 4. Earnings transcript analysis — tone, guidance, hedging
            try:
                from intelligence.earnings_transcript_analyzer import EarningsTranscriptAnalyzer
                eta = EarningsTranscriptAnalyzer(eng)
                result = eta.run_analysis(days_back=30)
                log.info(
                    "Earnings transcript analysis: {a} analyzed, {s} stored",
                    a=result.get("analyzed", 0),
                    s=result.get("stored", 0),
                )
            except Exception as exc:
                log.warning("Earnings transcript analysis failed: {e}", e=str(exc))

            # 5. SEC filing fact extraction — material facts from 8-K
            try:
                from intelligence.sec_filing_extractor import SECFilingExtractor
                sfe = SECFilingExtractor(eng)
                result = sfe.run_extraction(days_back=30)
                log.info(
                    "SEC extraction: {f} facts from {n} filings",
                    f=result.get("facts_extracted", 0),
                    n=result.get("filings_scanned", 0),
                )
            except Exception as exc:
                log.warning("SEC filing extraction failed: {e}", e=str(exc))

        except Exception as exc:
            log.error("Business news analysis pipeline failed: {e}", e=str(exc))

    schedule.every(6).hours.do(_run_business_news_analysis)
    log.info("Business news intelligence analysis registered (every 6h)")

    # Weekly cleanup of old realtime candles (>90 days)
    def _cleanup_realtime_candles() -> None:
        try:
            from db import get_connection
            with get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "DELETE FROM realtime_candles WHERE ts < now() - INTERVAL '90 days'"
                    )
                    deleted = cur.rowcount
            if deleted:
                log.info("Realtime candle cleanup — deleted {n} rows older than 90 days", n=deleted)
        except Exception as exc:
            log.warning("Realtime candle cleanup failed: {e}", e=str(exc))

    schedule.every().sunday.at("02:00").do(_cleanup_realtime_candles)

    # Dead hypotheses are retained as the trial ledger (2026-11-06): the
    # weekly prune that deleted them is gone. ``python -m
    # intelligence.hypothesis_engine cleanup`` reports what it would have hit.

    # Daily Trump-Proximity Score refresh — 06:00 ET (10:00 UTC EDT,
    # 11:00 UTC EST). We register both so the watchlist is on the
    # operator's desk before the cash open year-round. The downstream
    # ``refresh_top_universe`` is idempotent on (ticker, as_of_date), so
    # the duplicate fire-time during the EDT/EST transition is harmless.
    # See docs/planning/GRID-4-PRODUCT-PIVOT.md Phase 0.
    def _run_tps_refresh() -> None:
        try:
            from db import get_engine
            from intelligence.trump_proximity import refresh_top_universe

            results = refresh_top_universe(get_engine())
            scored = sum(1 for r in results if r.score is not None)
            log.info(
                "TPS daily refresh — {n} tickers, {s} scored",
                n=len(results), s=scored,
            )
        except Exception as exc:
            log.warning("TPS daily refresh failed: {e}", e=str(exc))

    schedule.every().day.at("10:00").do(_run_tps_refresh)  # 06:00 ET (EDT)
    schedule.every().day.at("11:00").do(_run_tps_refresh)  # 06:00 ET (EST)
    log.info("TPS daily refresh registered (10:00 + 11:00 UTC)")

    log.info(
        "Unified scheduler configured — entering run loop (Ctrl+C to stop)"
    )

    # Delay first cycle so the API can serve requests before heavy pullers fire.
    time.sleep(90)
    log.info("Ingestion scheduler active — first run_pending cycle starting")

    try:
        while True:
            schedule.run_pending()
            time.sleep(60)
    except KeyboardInterrupt:
        log.info("Scheduler stopped by operator (KeyboardInterrupt)")


if __name__ == "__main__":
    import sys

    if len(sys.argv) > 1 and sys.argv[1] == "--historical":
        log.info("Running historical pull (1990-01-01 to today)")
        run_daily_pulls(start_date="1990-01-01")
        run_monthly_pulls(start_date="1990-01-01")
    elif len(sys.argv) > 1 and sys.argv[1] == "--backfill":
        start = sys.argv[2] if len(sys.argv) > 2 else "1970-01-01"
        backfill_all(start_date=start)
    elif len(sys.argv) > 1 and sys.argv[1] == "--group":
        group = sys.argv[2] if len(sys.argv) > 2 else "daily"
        from db import get_engine
        run_pull_group(group, get_engine())
    elif len(sys.argv) > 1 and sys.argv[1] == "--pushshift":
        data_dir = sys.argv[2] if len(sys.argv) > 2 else "/data/pushshift"
        run_pushshift_backfill(data_dir=data_dir)
    else:
        start_scheduler()
