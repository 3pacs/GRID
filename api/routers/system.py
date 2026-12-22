"""System status and health endpoints."""

from __future__ import annotations

import os
import re
import subprocess
import time
from datetime import datetime, timedelta, timezone
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from fastapi.routing import iter_route_contexts
from loguru import logger as log
from sqlalchemy import text

from api.auth import require_auth, require_role
from api.dependencies import get_db_engine
from api.schemas.system import (
    DailyFreshnessAudit,
    DatabaseStatus,
    FamilyFreshness,
    FreshnessAuditBucket,
    FreshnessResponse,
    GridStats,
    HealthResponse,
    HermesStatusResponse,
    HermesTaskStatus,
    HyperspaceStatus,
    LogsResponse,
    PipelineError,
    PipelineHealthResponse,
    PipelineSourceStatus,
    PipelineSummary,
    ResolverStatus,
    RestartResponse,
    ServerHealth,
    StaleSource,
    SystemStatusResponse,
)
from ingestion.source_freshness import (
    CATALOG_RUN_ERROR_CHARS,
    CATALOG_RUN_LOOKBACK_DAYS,
    CATALOG_RUN_SUMMARY_SQL,
    PIPELINE_BROKEN_STATUSES,
    PIPELINE_FAILING,
    PIPELINE_HEALTHY,
    PIPELINE_INACTIVE,
    PIPELINE_QUIET,
    PIPELINE_SKIPPED_CONFIG,
    PIPELINE_STALE,
    PIPELINE_STATUSES,
    PIPELINE_STOPPED,
    SERIES_ANCHORS,
    AnchoredFreshness,
    CatalogRunSummary,
    anchor_for,
    anchored_run,
    catalog_freshness_hours,
    classify_anchored_source,
    classify_catalog_source,
    error_class,
    merge_catalog_runs,
    newest_rows_at,
    read_anchored_freshness,
    safe_last_error,
)
from store.availability_fields import (
    FIELD_AVAILABILITY_AVAILABLE,
    FIELD_AVAILABILITY_UNAVAILABLE,
    STALE_CONSUMER_QUERY_MISMATCH,
    STALE_FETCH_FAILED,
    STALE_NEVER_CONFIGURED,
    STALE_NOT_PUBLISHED_YET,
    STALE_STALE,
    STALE_UNKNOWN,
    measured_field,
    unavailable_field,
)
from store.publication_review_status import review_chain_status

router = APIRouter(prefix="/api/v1/system", tags=["system"])

_start_time = time.time()
_SERIES_COUNT_SAMPLE_LIMIT = 50_000
_RESOLVER_PENDING_SAMPLE_LIMIT = 100_000


def _systemd_service_active(service_name: str) -> bool:
    """Return True when a local systemd service is active.

    Development machines and lightweight containers often do not have systemd;
    in that case this helper simply returns False and callers can fall back to
    in-process thread checks.
    """
    try:
        result = subprocess.run(
            ["systemctl", "is-active", "--quiet", service_name],
            timeout=2,
            check=False,
        )
        return result.returncode == 0
    except Exception as exc:
        log.debug(
            "Health: systemd check failed for {service}: {e}",
            service=service_name,
            e=str(exc),
        )
        return False


def _cached_local_llm_state() -> dict[str, object]:
    """Observe stored primary-provider state without importing or probing it.

    This is neither provider selection nor a fresh readiness check. Static
    attribute reads reject descriptors/methods instead of executing them.
    """
    import inspect
    import sys
    from types import GetSetDescriptorType, MemberDescriptorType, ModuleType

    state: dict[str, object] = {
        "state": "unknown",
        "provider": None,
        "scope": "configured_local_primary",
        "source": "process_cache",
        "fresh": False,
    }
    try:
        llm_module = sys.modules.get("llm.router")
        if llm_module is None:
            state["state"] = "not_initialized"
            return state
        if type(llm_module) is not ModuleType:
            return state
        cache = vars(llm_module).get("_client_cache")
        if type(cache) is not dict or any(type(key) is not str for key in cache):
            return state
        config_module = sys.modules.get("config")
        if type(config_module) is not ModuleType:
            return state
        settings = vars(config_module).get("settings")
        if settings is None:
            return state
        if inspect.getattr_static(type(settings), "__getattribute__") is not object.__getattribute__:
            return state
        storage = inspect.getattr_static(type(settings), "__dict__", None)
        if type(storage) not in (GetSetDescriptorType, MemberDescriptorType):
            return state
        primary = inspect.getattr_static(settings, "LLM_LOCAL_PROVIDER", None)
        if primary is None or (type(primary) is str and primary == ""):
            primary = inspect.getattr_static(settings, "LLM_QUICK_PROVIDER", None)
        if primary is None or (type(primary) is str and primary == ""):
            gemma_primary = inspect.getattr_static(settings, "GEMMA_PRIMARY", False)
            gemma_enabled = inspect.getattr_static(settings, "GEMMA_ENABLED", False)
            if type(gemma_primary) is not bool or type(gemma_enabled) is not bool:
                return state
            primary = "gemma" if gemma_primary and gemma_enabled else "llamacpp"
        if type(primary) is not str:
            return state
        state["provider"] = primary
        if primary not in cache:
            state["state"] = "not_initialized"
            return state
        client = cache[primary]
        storage = inspect.getattr_static(type(client), "__dict__", None)
        if type(storage) not in (GetSetDescriptorType, MemberDescriptorType):
            return state
        available = inspect.getattr_static(client, "is_available", None)
        if type(available) is bool:
            state["state"] = "available" if available else "unavailable"
    except Exception:
        # Partial or unfamiliar in-process state is optional and stays unknown.
        pass
    return state


@router.get("/health", response_model=HealthResponse)
def health() -> HealthResponse:
    """Health check — no auth required.

    Checks database connectivity, data freshness, connection pool,
    scheduler threads, WebSocket clients, disk space, and cached LLM state.
    """
    import shutil
    import threading

    checks: dict[str, object] = {}
    degraded_reasons: list[str] = []

    # --- Database & data freshness ---
    try:
        engine = get_db_engine()
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
            checks["database"] = True

            r = conn.execute(text("SELECT COUNT(*) FROM feature_registry")).fetchone()
            feature_count = r[0] if r else 0
            checks["features_registered"] = feature_count > 0
            if feature_count == 0:
                degraded_reasons.append("no features registered")

            # Keep unauthenticated health bounded. raw_series is very large,
            # so prefer the source catalog heartbeat and only fall back to the
            # newest inserted raw row by primary key order.
            recent = bool(conn.execute(
                text(
                    "SELECT COALESCE("
                    "  (SELECT MAX(last_pull_at) FROM source_catalog), "
                    "  (SELECT pull_timestamp FROM raw_series ORDER BY id DESC LIMIT 1)"
                    ") >= NOW() - INTERVAL '7 days'"
                )
            ).scalar())
            checks["recent_data"] = recent
            if not recent:
                degraded_reasons.append("no data pulled in 7 days")

            # Daily publication review chain (packet -> grader -> ingest). The
            # domain module probes table existence first and never raises, so a
            # host without the migration or the packet tree reports "not
            # configured" instead of poisoning this connection.
            try:
                review = review_chain_status(conn)
                checks["publication_review"] = review.as_check()
                degraded_reasons.extend(review.degraded_reasons)
            except Exception as exc:  # the module promises not to raise; health must not depend on that
                log.debug("Health: publication review status failed: {e}", e=str(exc))
                checks["publication_review"] = {"error": type(exc).__name__}

        # Connection pool details — shared helper so every process (API,
        # Hermes, ...) reports the same fields the same way instead of each
        # reading engine.pool.* ad hoc.
        from db import get_pool_stats
        pool_stats = get_pool_stats(engine)
        pool_ok = pool_stats["checked_out"] < pool_stats["capacity"]
        checks["pool_healthy"] = pool_ok
        checks["pool_size"] = pool_stats["pool_size"]
        checks["pool_checked_out"] = pool_stats["checked_out"]
        checks["pool_overflow"] = pool_stats["overflow"]
        if not pool_ok:
            degraded_reasons.append("connection pool exhausted")
    except Exception as exc:
        log.warning("Health: database connectivity check failed: {e}", e=str(exc))
        checks["database"] = False
        degraded_reasons.append("database unreachable")

    # --- Scheduler threads ---
    expected_threads = {"ingestion"}
    try:
        from config import settings as _settings
        if _settings.AGENTS_ENABLED and _settings.AGENTS_SCHEDULE_ENABLED:
            expected_threads.add("agent-scheduler")
    except Exception as exc:
        log.debug("Health: could not load settings for thread check: {e}", e=str(exc))
    live_threads = {t.name for t in threading.enumerate()}
    for name in expected_threads:
        alive = name in live_threads
        if not alive and name == "ingestion":
            alive = _systemd_service_active("grid-scheduler")
        if not alive and name == "agent-scheduler":
            alive = _systemd_service_active("grid-hermes")
        checks[f"thread_{name}"] = alive
        if not alive:
            degraded_reasons.append(f"thread '{name}' not running")

    # --- WebSocket clients ---
    try:
        from api.main import _ws_clients
        checks["ws_clients"] = len(_ws_clients)
    except Exception as exc:
        log.debug("Health: could not read ws_clients: {e}", e=str(exc))
        checks["ws_clients"] = -1

    # --- Disk space ---
    try:
        usage = shutil.disk_usage("/")
        disk_pct = round(usage.used / usage.total * 100, 1)
        checks["disk_percent"] = disk_pct
        checks["disk_free_gb"] = round(usage.free / (1024**3), 1)
        if disk_pct > 95:
            degraded_reasons.append(f"disk {disk_pct}% full")
    except Exception as exc:
        log.debug("Health: disk usage check failed: {e}", e=str(exc))

    # --- Optional LLM: stored state only; never select or initialize a client. ---
    llm_state = _cached_local_llm_state()
    checks["llm"] = llm_state
    checks["llm_available"] = llm_state["state"] == "available"

    # --- Robinhood crypto connector ---
    # Local state only (mode, caps): health is unauthenticated and must stay
    # bounded, so this never calls Robinhood. An unconfigured connector is a
    # normal state, not a degradation — the operator opts in by setting keys.
    try:
        from trading.robinhood import get_robinhood_trader

        rh = get_robinhood_trader()
        checks["robinhood"] = {
            "mode": rh.mode,
            "configured": rh.configured,
            "live_trading": rh.live,
            "max_position_usd": rh.max_position_usd,
            "max_drawdown_pct": rh.max_drawdown_pct,
            "max_daily_loss_pct": rh.max_daily_loss_pct,
            "max_orders_per_day": rh.max_orders_per_day,
            "max_quote_age_s": rh.max_quote_age_s,
            "max_spread_bps": rh.max_spread_bps,
            "use_limit_orders": rh.use_limit_orders,
            "limit_slippage_bps": rh.limit_slippage_bps,
        }
    except Exception as exc:
        log.warning("Health: Robinhood connector check failed: {e}", e=str(exc))
        checks["robinhood"] = {"mode": "ERROR", "configured": False, "error": str(exc)}
        degraded_reasons.append("robinhood connector misconfigured")

    # --- API key audit ---
    try:
        from config import settings
        key_audit = settings.audit_api_keys()
        checks["api_keys_configured"] = sum(key_audit.values())
        checks["api_keys_total"] = len(key_audit)
    except Exception as exc:
        log.debug("Health: API key audit failed: {e}", e=str(exc))

    db_ok = checks.get("database", False)
    if db_ok and not degraded_reasons:
        status = "ok"
    elif db_ok:
        status = "degraded"
    else:
        status = "degraded"

    return HealthResponse(status=status, checks=checks, degraded_reasons=degraded_reasons)


@router.get("/status", response_model=SystemStatusResponse)
def status(_token: str = Depends(require_auth)) -> SystemStatusResponse:
    """Comprehensive system status."""
    engine = get_db_engine()

    # Database status
    db_status = DatabaseStatus()
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
            db_status.connected = True
            row = conn.execute(
                text("SELECT pg_database_size(current_database()) AS size")
            ).fetchone()
            if row:
                db_status.size_mb = round(row[0] / (1024 * 1024), 2)
    except Exception as exc:
        log.warning("DB status check failed: {e}", e=str(exc))

    # Grid stats
    grid_stats = GridStats()
    try:
        with engine.connect() as conn:
            r = conn.execute(text("SELECT COUNT(*) FROM feature_registry")).fetchone()
            grid_stats.features_total = r[0] if r else 0

            r = conn.execute(
                text("SELECT COUNT(*) FROM feature_registry WHERE model_eligible = TRUE")
            ).fetchone()
            grid_stats.features_model_eligible = r[0] if r else 0

            r = conn.execute(text("SELECT COUNT(*) FROM hypothesis_registry")).fetchone()
            grid_stats.hypotheses_total = r[0] if r else 0

            r = conn.execute(
                text(
                    "SELECT COUNT(*) FROM model_registry WHERE state = 'PRODUCTION'"
                )
            ).fetchone()
            grid_stats.hypotheses_in_production = r[0] if r else 0

            r = conn.execute(text("SELECT COUNT(*) FROM decision_journal")).fetchone()
            grid_stats.journal_entries_total = r[0] if r else 0

            r = conn.execute(
                text(
                    "SELECT COUNT(*) FROM decision_journal WHERE outcome_recorded_at IS NOT NULL"
                )
            ).fetchone()
            grid_stats.journal_entries_with_outcomes = r[0] if r else 0
    except Exception as exc:
        log.warning("Grid stats query failed: {e}", e=str(exc))

    # Hyperspace status
    hs_status = HyperspaceStatus()
    try:
        from hyperspace.client import get_client

        client = get_client()
        if client.is_available:
            hs_status.node_online = True
            hs_status.api_available = True
            health = client.health_check()
            models = health.get("models", [])
            if models:
                hs_status.model_loaded = models[0]

        from hyperspace.monitor import HyperspaceMonitor

        monitor = HyperspaceMonitor(client)
        node_status = monitor.get_node_status()
        if node_status:
            hs_status.peer_id = node_status.get("peer_id")
            hs_status.connected_peers = node_status.get("connected_peers")
            points = monitor.get_points_summary()
            if points:
                hs_status.points = points.get("total_points")
    except Exception as exc:
        log.debug("System: hyperspace status check failed: {e}", e=str(exc))

    # Server health
    server_health = ServerHealth()
    try:
        import shutil
        import os
        import glob

        # Disk
        usage = shutil.disk_usage("/")
        server_health.disk_total_gb = round(usage.total / (1024**3), 2)
        server_health.disk_used_gb = round(usage.used / (1024**3), 2)
        server_health.disk_free_gb = round(usage.free / (1024**3), 2)
        server_health.disk_percent = round(usage.used / usage.total * 100, 1)

        # Load average
        load1, load5, load15 = os.getloadavg()
        server_health.load_avg_1m = round(load1, 2)
        server_health.load_avg_5m = round(load5, 2)
        server_health.load_avg_15m = round(load15, 2)

        # Memory from /proc/meminfo
        with open("/proc/meminfo") as f:
            meminfo: dict[str, int] = {}
            for line in f:
                parts = line.split()
                if len(parts) >= 2:
                    meminfo[parts[0].rstrip(":")] = int(parts[1])
        mem_total = meminfo.get("MemTotal", 0) / (1024 * 1024)  # KB to GB
        mem_available = meminfo.get("MemAvailable", 0) / (1024 * 1024)
        server_health.memory_total_gb = round(mem_total, 2)
        server_health.memory_used_gb = round(mem_total - mem_available, 2)
        server_health.memory_percent = (
            round((mem_total - mem_available) / mem_total * 100, 1) if mem_total else 0
        )

        # CPU usage from /proc/stat (snapshot)
        with open("/proc/stat") as f:
            cpu_line = f.readline()
        vals = [int(x) for x in cpu_line.split()[1:]]
        idle = vals[3] if len(vals) > 3 else 0
        total = sum(vals)
        server_health.cpu_percent = round((1 - idle / total) * 100, 1) if total else 0

        # Temperature from thermal zones
        for tz in sorted(glob.glob("/sys/class/thermal/thermal_zone*/temp")):
            try:
                with open(tz) as f:
                    temp = int(f.read().strip()) / 1000
                if temp > 0 and server_health.cpu_temp_c is None:
                    server_health.cpu_temp_c = round(temp, 1)
            except Exception as exc:
                log.debug("System: thermal zone read failed for {tz}: {e}", tz=tz, e=str(exc))

        # GPU temp via nvidia-smi if available
        try:
            result = subprocess.run(
                [
                    "nvidia-smi",
                    "--query-gpu=temperature.gpu",
                    "--format=csv,noheader,nounits",
                ],
                capture_output=True,
                text=True,
                timeout=3,
            )
            if result.returncode == 0 and result.stdout.strip():
                server_health.gpu_temp_c = float(
                    result.stdout.strip().split("\n")[0]
                )
        except Exception as exc:
            log.debug("System: nvidia-smi GPU temp failed: {e}", e=str(exc))
    except Exception as exc:
        log.debug("Server health check failed: {e}", e=str(exc))

    return SystemStatusResponse(
        database=db_status,
        hyperspace=hs_status,
        grid=grid_stats,
        server=server_health,
        uptime_seconds=round(time.time() - _start_time, 1),
        server_time=datetime.now(timezone.utc).isoformat(),
    )


def _classify_query_failure(exc: Exception) -> str:
    """Best-effort category for a failed health-check query, as a ``stale_reason``.

    A bare ``Exception`` carries no structured error taxonomy, so most
    failures fall through to ``STALE_UNKNOWN`` — this is intentionally
    approximate and never invented as anything more specific than the
    message actually supports (a missing column/table reads as a
    query/schema mismatch; a connection/timeout message reads as a fetch
    failure). Callers must not treat the result as authoritative.
    """
    msg = str(exc).lower()
    if "does not exist" in msg or "column" in msg or "relation" in msg or "no such table" in msg:
        return STALE_CONSUMER_QUERY_MISMATCH
    if "timeout" in msg or "connection" in msg or "could not connect" in msg:
        return STALE_FETCH_FAILED
    return STALE_UNKNOWN


# The daily audit timer (`grid-data-freshness-check.timer`) runs once at
# 05:00 UTC via scripts/freshness_audit_universe.sql. Anything older than
# two full cycles means a run was missed outright, not just "running a bit
# late" -- treat it the same as a missing audit rather than presenting
# last-night's (or older) numbers as if they were current.
_DAILY_AUDIT_STALE_AFTER_HOURS = 48


def _read_daily_freshness_audit(engine) -> DailyFreshnessAudit:
    """Read the pre-computed `data_freshness_audit` table.

    This table is refreshed once daily by a host timer (see module-level
    comment) and indexed on `audited_at`/`bucket`, so every query here is a
    handful of index lookups over ~700 rows -- unlike the live lateral
    scans over `raw_series`/`resolved_series` used elsewhere in this file,
    it cannot time out regardless of how large the source tables grow.

    Returns availability="unavailable" when the audit has never run (no
    rows at all) or when its most recent run is more than
    `_DAILY_AUDIT_STALE_AFTER_HOURS` old -- in both cases the honest answer
    is "we don't have a current audit," not a stale number rendered as if
    fresh. The last known buckets/total are still returned alongside a
    stale `field_record` so a caller that wants the historical context has
    it, but must key off `availability`/`stale_reason`, never assume the
    numbers are current.
    """
    try:
        with engine.connect() as conn:
            prior_timeout = conn.execute(
                text("SELECT current_setting('statement_timeout')")
            ).scalar_one()
            conn.execute(text("SET LOCAL statement_timeout = '3s'"))
            try:
                audited_at = conn.execute(
                    text("SELECT MAX(audited_at) FROM data_freshness_audit")
                ).scalar_one_or_none()

                buckets: list[FreshnessAuditBucket] = []
                source_tables: list[str] = []
                if audited_at is not None:
                    bucket_rows = conn.execute(
                        text(
                            "SELECT bucket, COUNT(*) "
                            "FROM data_freshness_audit "
                            "WHERE audited_at = :audited_at "
                            "GROUP BY bucket ORDER BY bucket"
                        ),
                        {"audited_at": audited_at},
                    ).fetchall()
                    buckets = [
                        FreshnessAuditBucket(bucket=row[0], ticker_count=row[1])
                        for row in bucket_rows
                    ]
                    src_rows = conn.execute(
                        text(
                            "SELECT DISTINCT source_table FROM data_freshness_audit "
                            "WHERE audited_at = :audited_at ORDER BY source_table"
                        ),
                        {"audited_at": audited_at},
                    ).fetchall()
                    source_tables = [row[0] for row in src_rows]
            finally:
                conn.execute(
                    text("SELECT set_config('statement_timeout', :timeout, true)"),
                    {"timeout": prior_timeout},
                )
    except Exception as exc:
        log.debug("System: data_freshness_audit query failed: {e}", e=str(exc))
        reason = _classify_query_failure(exc)
        return DailyFreshnessAudit(
            availability=FIELD_AVAILABILITY_UNAVAILABLE,
            stale_reason=reason,
            field_record=unavailable_field(reason).to_dict(),
        )

    if audited_at is None:
        return DailyFreshnessAudit(
            availability=FIELD_AVAILABILITY_UNAVAILABLE,
            stale_reason=STALE_NEVER_CONFIGURED,
            field_record=unavailable_field(STALE_NEVER_CONFIGURED).to_dict(),
        )

    audited_at_utc = (
        audited_at.replace(tzinfo=timezone.utc) if audited_at.tzinfo is None else audited_at
    )
    total = sum(b.ticker_count for b in buckets)
    age_hours = (datetime.now(timezone.utc) - audited_at_utc).total_seconds() / 3600

    if age_hours > _DAILY_AUDIT_STALE_AFTER_HOURS:
        return DailyFreshnessAudit(
            audited_at=audited_at_utc.isoformat(),
            total_tickers=total,
            buckets=buckets,
            source_tables=source_tables,
            availability=FIELD_AVAILABILITY_UNAVAILABLE,
            stale_reason=STALE_STALE,
            field_record=unavailable_field(STALE_STALE, ingested_at=audited_at_utc).to_dict(),
        )

    return DailyFreshnessAudit(
        audited_at=audited_at_utc.isoformat(),
        total_tickers=total,
        buckets=buckets,
        source_tables=source_tables,
        availability=FIELD_AVAILABILITY_AVAILABLE,
        stale_reason=None,
        field_record=measured_field(total, unit="tickers", ingested_at=audited_at_utc).to_dict(),
    )


_FRESHNESS_STALE_LIMIT = 20


def _judge_anchored_rows(conn: Any, rows: list[Any]) -> list[tuple[str, datetime | None]]:
    """Re-judge the shared catalog rows in ``freshness``'s stale query by their owner's series.

    The query returns every ``SERIES_ANCHORS`` row present, whatever its
    ``last_pull_at`` (DIX bumps FINRA_SHORT_VOLUME's every morning). Each is
    kept only when its anchors do not cover the trade date due by now, with
    ``last_pull`` replaced by when its stalest anchor's newest observation
    landed (context only: a re-landed old date is still stale).
    """
    now = datetime.now(timezone.utc)
    out: list[tuple[str, datetime | None]] = []
    for row in rows:
        name, last_pull_at = row[0], row[1]
        anchor = anchor_for(name)
        if anchor is None:
            out.append((name, last_pull_at))
            continue
        anchored = read_anchored_freshness(conn, anchor, now=now)
        if not anchored.covered:
            out.append((name, anchored.landed_at))
    return out


@router.get("/freshness", response_model=FreshnessResponse)
def freshness(_token: str = Depends(require_auth)) -> FreshnessResponse:
    """Per-family data freshness report.

    GREEN = >80% fresh today, YELLOW = 50-80%, RED = <50%.
    """
    engine = get_db_engine()
    families: list[FamilyFreshness] = []
    query_failed_reason: str | None = None
    try:
        with engine.connect() as conn:
            rows = conn.execute(text(
                "SELECT fr.family, "
                "  COUNT(*) AS total, "
                "  COUNT(*) FILTER (WHERE rs.latest_date >= CURRENT_DATE) AS fresh_today "
                "FROM feature_registry fr "
                "LEFT JOIN LATERAL ("
                "  SELECT MAX(obs_date) AS latest_date "
                "  FROM resolved_series WHERE feature_id = fr.id"
                ") rs ON TRUE "
                "WHERE fr.model_eligible = TRUE "
                "GROUP BY fr.family ORDER BY fr.family"
            )).fetchall()
            for row in rows:
                family, total, fresh = row[0], row[1], row[2]
                stale = total - fresh
                pct = (fresh / total * 100) if total > 0 else 0
                if pct >= 80:
                    status = "GREEN"
                elif pct >= 50:
                    status = "YELLOW"
                else:
                    status = "RED"
                families.append(FamilyFreshness(
                    family=family, total=total, fresh_today=fresh,
                    stale=stale, status=status,
                ))
    except Exception as exc:
        log.warning("Freshness query failed: {e}", e=str(exc))
        query_failed_reason = _classify_query_failure(exc)

    # Overall status: worst family status
    if not families or any(f.status == "RED" for f in families):
        overall = "RED"
    elif any(f.status == "YELLOW" for f in families):
        overall = "YELLOW"
    else:
        overall = "GREEN"

    # Blacklisted/stale source info for frontend staleness indicators.
    stale_sources: list[StaleSource] = []
    try:
        with engine.connect() as conn:
            # Shared catalog rows (SERIES_ANCHORS) are always selected,
            # first and outside the 20-row cap, then judged by their
            # owner's own series rather than by a last_pull_at the other
            # writers under the same row also bump.
            anchored_names = [a.catalog_name for a in SERIES_ANCHORS]
            rows = conn.execute(
                text(
                    "SELECT sc.name, sc.last_pull_at "
                    "FROM source_catalog sc "
                    "WHERE sc.last_pull_at < NOW() - INTERVAL '48 hours' "
                    "OR sc.last_pull_at IS NULL "
                    "OR sc.name = ANY(:anchored) "
                    "ORDER BY (sc.name = ANY(:anchored)) DESC, "
                    "sc.last_pull_at ASC NULLS FIRST "
                    "LIMIT :limit"
                ),
                {"anchored": anchored_names, "limit": _FRESHNESS_STALE_LIMIT + len(anchored_names)},
            ).fetchall()
            for r in _judge_anchored_rows(conn, rows):
                src_name, last_pull_at = r[0], r[1]
                # This query only ever returns sources that are already
                # >48h stale or never pulled, so every row here is one of
                # exactly those two contract states — never a fabricated
                # third state.
                if last_pull_at is None:
                    record = unavailable_field(STALE_NEVER_CONFIGURED, source_catalog=src_name)
                else:
                    record = measured_field(
                        None,
                        source_catalog=src_name,
                        ingested_at=last_pull_at,
                        stale_reason=STALE_STALE,
                    )
                stale_sources.append(StaleSource(
                    source=src_name,
                    last_pull=last_pull_at.isoformat() if last_pull_at else None,
                    stale=True,
                    field_record=record.to_dict(),
                ))
    except Exception as exc:
        log.debug("System: stale sources query failed: {e}", e=str(exc))

    daily_audit = _read_daily_freshness_audit(engine)

    return FreshnessResponse(
        families=families,
        overall_status=overall,
        stale_sources=stale_sources,
        availability=FIELD_AVAILABILITY_UNAVAILABLE if query_failed_reason else FIELD_AVAILABILITY_AVAILABLE,
        stale_reason=query_failed_reason,
        daily_audit=daily_audit,
    )


# ── Source type classification ─────────────────────────────────────

_SOURCE_TYPE_MAP: dict[str, str] = {
    "FRED": "macro", "BLS": "macro", "ECB_SDW": "macro", "BCB_BR": "macro",
    "MAS_SG": "macro", "AKShare": "macro", "IMF_IFS": "macro", "OECD_SDMX": "macro",
    "BIS": "macro", "RBI": "macro", "ABS_AU": "macro", "KOSIS": "macro",
    "Eurostat": "macro", "DBnomics": "macro", "NYFed": "macro", "OFR": "macro",
    "Fed_Liquidity": "macro",
    "JQuants": "market", "EDINET": "market", "yfinance": "market",
    "finviz_fundamentals": "market", "TradingView": "market",
    "ETF_Flows": "flows", "SEC_13F": "flows", "DarkPool": "flows",
    "Unusual_Whales": "flows",
    "WorldNews": "sentiment", "GDELT": "sentiment", "OppInsights": "sentiment",
    "alphavantage_news_sentiment": "sentiment", "hf_financial_news": "sentiment",
    "Smart_Money": "sentiment", "Social_Smart_Money": "sentiment",
    "Congress_Trading": "altdata", "CONGRESS_TRADING": "altdata",
    "SEC_Insider": "altdata", "SEC_INSIDER": "altdata",
    "Prediction_Odds": "altdata", "Supply_Chain": "altdata",
    "Comtrade": "trade", "CEPII_BACI": "trade", "Atlas_ECI": "trade",
    "WIOD": "trade",
    "NOAA_AIS": "physical", "VIIRS": "physical", "USDA_NASS": "physical",
    "EU_KLEMS": "physical", "USPTO_PV": "physical",
}

# Schedule frequency determines staleness thresholds (hours)
_SOURCE_SCHEDULE: dict[str, tuple[str, int]] = {
    # (schedule_group, stale_threshold_hours)
    # daily sources: stale after 48h
    "ECB_SDW": ("daily", 48), "BCB_BR": ("daily", 48), "MAS_SG": ("daily", 48),
    "AKShare": ("daily", 48), "OppInsights": ("daily", 48), "GDELT": ("daily", 48),
    "WorldNews": ("daily", 48), "OFR": ("daily", 48), "JQuants": ("daily", 48),
    "EDINET": ("daily", 48), "alphavantage_news_sentiment": ("daily", 48),
    "NYFed": ("daily", 48), "Congress_Trading": ("daily", 48),
    "CONGRESS_TRADING": ("daily", 48), "SEC_Insider": ("daily", 48),
    "SEC_INSIDER": ("daily", 48), "Unusual_Whales": ("daily", 48),
    "Prediction_Odds": ("daily", 48), "Smart_Money": ("daily", 48),
    "Social_Smart_Money": ("daily", 48), "Fed_Liquidity": ("daily", 48),
    "ETF_Flows": ("daily", 48), "yfinance": ("daily", 48),
    "finviz_fundamentals": ("daily", 48), "TradingView": ("daily", 48),
    # One file per trade date; judged by its own series (SERIES_ANCHORS).
    "FINRA_SHORT_VOLUME": ("daily", 48),
    # weekly sources: stale after 10 days
    "OECD_SDMX": ("weekly", 240), "BIS": ("weekly", 240), "IMF_IFS": ("weekly", 240),
    "RBI": ("weekly", 240), "ABS_AU": ("weekly", 240), "KOSIS": ("weekly", 240),
    "USDA_NASS": ("weekly", 240), "DBnomics": ("weekly", 240),
    "hf_financial_news": ("weekly", 240), "DarkPool": ("weekly", 240),
    "Supply_Chain": ("weekly", 240), "SEC_13F": ("weekly", 240),
    # monthly sources: stale after 45 days
    "Comtrade": ("monthly", 1080), "Eurostat": ("monthly", 1080),
    "NOAA_AIS": ("monthly", 1080), "VIIRS": ("monthly", 1080),
    "CEPII_BACI": ("monthly", 1080),
    # annual sources: stale after 400 days
    "Atlas_ECI": ("annual", 9600), "WIOD": ("annual", 9600),
    "EU_KLEMS": ("annual", 9600), "USPTO_PV": ("annual", 9600),
}


_PIPELINE_FRESHNESS: dict[str, str] = {
    PIPELINE_HEALTHY: "green",
    PIPELINE_QUIET: "green",
    PIPELINE_STALE: "yellow",
    PIPELINE_SKIPPED_CONFIG: "yellow",
    PIPELINE_FAILING: "red",
    PIPELINE_STOPPED: "red",
    PIPELINE_INACTIVE: "grey",
}

# Contract stale_reason per status (store/availability_fields.py). With no
# committed rows on record the field is `unavailable` with this reason; with
# rows on record it stays `available`/measured, and the reason (if any)
# explains why those rows are not current.
_PIPELINE_STALE_REASON: dict[str, str | None] = {
    PIPELINE_HEALTHY: None,
    PIPELINE_STALE: STALE_STALE,
    PIPELINE_QUIET: STALE_NOT_PUBLISHED_YET,
    PIPELINE_SKIPPED_CONFIG: STALE_NEVER_CONFIGURED,
    PIPELINE_FAILING: STALE_FETCH_FAILED,
    PIPELINE_STOPPED: STALE_STALE,
    PIPELINE_INACTIVE: STALE_NEVER_CONFIGURED,
}

_NEXT_SCHEDULED_DELTA: dict[str, timedelta] = {
    "daily": timedelta(days=1),
    "weekly": timedelta(weeks=1),
    "monthly": timedelta(days=30),
    "annual": timedelta(days=365),
}


def _as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value


def _pipeline_source_status(
    *,
    name: str,
    last_pull: datetime | None,
    recent_rows: int,
    catalog_active: bool | None,
    run: CatalogRunSummary | None,
    now: datetime,
    anchored: AnchoredFreshness | None = None,
) -> PipelineSourceStatus:
    """One source_catalog row's status, using raw_series + pull_log facts.

    ``last_pull`` is the newest raw_series write (or source_catalog's own
    last_pull_at); ``run`` is the row's pull_log summary, if any. The status
    vocabulary and its rules live in ingestion/source_freshness.py. A
    ``SERIES_ANCHORS`` row passes ``anchored``: it is healthy only when its
    owner's series cover the trade date due by now, and ``last_pull`` is
    then when that series' newest observation landed.
    """
    last_pull_utc = _as_utc(last_pull)
    schedule_info = _SOURCE_SCHEDULE.get(name)
    fresh_hours = catalog_freshness_hours(name, _SOURCE_SCHEDULE)
    if anchored is not None:
        status = classify_anchored_source(now=now, fresh_hours=fresh_hours, anchored=anchored, run=run)
    else:
        status = classify_catalog_source(
            now=now, fresh_hours=fresh_hours, last_write_at=last_pull_utc, run=run,
        )
    rows_at = newest_rows_at(last_pull_utc, run)
    last_error = safe_last_error(run.last_error) if run else None

    # Contract record (store/availability_fields.py::FieldRecord). `value`
    # stays the raw_series 48h row count (rows_last_pull), as before; a
    # source whose rows land in its own tables reads 0 there, and its
    # pull_log row count is carried in last_rows_inserted instead.
    reason = _PIPELINE_STALE_REASON[status]
    if rows_at is None:
        field_record = unavailable_field(reason or STALE_UNKNOWN, source_catalog=name)
    else:
        field_record = measured_field(
            recent_rows,
            unit="rows",
            source_catalog=name,
            ingested_at=rows_at,
            stale_reason=reason,
        )

    next_scheduled = None
    if schedule_info and last_pull_utc:
        delta = _NEXT_SCHEDULED_DELTA.get(schedule_info[0], timedelta(days=1))
        next_scheduled = (last_pull_utc + delta).isoformat()

    return PipelineSourceStatus(
        name=name,
        type=_SOURCE_TYPE_MAP.get(name, "unknown"),
        status=status,
        last_pull=last_pull.isoformat() if last_pull else None,
        rows_last_pull=recent_rows,
        next_scheduled=next_scheduled,
        freshness=_PIPELINE_FRESHNESS[status],
        # The sampled distinct count required up to 50,000 heap fetches per
        # source, yet this view does not display it. Leave it unknown.
        series_count=None,
        error=last_error if status in (PIPELINE_FAILING, PIPELINE_SKIPPED_CONFIG) else None,
        field_record=field_record.to_dict(),
        catalog_active=catalog_active,
        freshness_window_hours=fresh_hours,
        last_run_at=run.last_run_at.isoformat() if run and run.last_run_at else None,
        last_success_with_rows_at=rows_at.isoformat() if rows_at else None,
        last_status=run.last_status if run else None,
        last_rows_inserted=run.last_rows_inserted if run else None,
        last_error=last_error,
        last_error_class=error_class(run.last_error) if run and run.last_status != "SUCCESS" else None,
        runs_7d=run.runs_7d if run else 0,
    )


@router.get("/pipeline-health", response_model=PipelineHealthResponse)
def pipeline_health(
    _token: str = Depends(require_auth),
) -> PipelineHealthResponse:
    """Comprehensive pipeline health view.

    Shows per-source status, coverage by family, recent errors,
    and resolver throughput — everything an operator needs to see
    what is flowing, stale, or broken.
    """
    engine = get_db_engine()

    sources: list[PipelineSourceStatus] = []
    coverage: dict[str, dict] = {}
    recent_errors: list[PipelineError] = []
    resolver = ResolverStatus()
    query_failed_reason: str | None = None
    # Recent errors are a separate sub-feed: when it cannot be read it reports
    # itself unavailable and does not blank the rest of the response.
    recent_errors_reason: str | None = None
    status_basis = "pull_log+raw_series"

    try:
        with engine.connect() as conn:
            # Bound the expensive source aggregate without changing the
            # timeout of the later, independent health queries.  SQLAlchemy
            # keeps all of these reads in one implicit transaction, so a
            # bare SET LOCAL would otherwise affect every later statement.
            prior_timeout = conn.execute(
                text("SELECT current_setting('statement_timeout')")
            ).scalar_one()
            conn.execute(text("SET LOCAL statement_timeout = '5s'"))
            # ── Per-source pull status ─────────────────────────────────
            source_rows = conn.execute(
                text(
                    "SELECT sc.name, "
                    "  COALESCE(latest.last_pull, sc.last_pull_at) AS last_pull, "
                    "  COALESCE(recent.recent_rows, 0) AS recent_rows, "
                    "  sc.id AS source_id, sc.active AS catalog_active "
                    "FROM source_catalog sc "
                    "LEFT JOIN LATERAL ("
                    "  SELECT rs.pull_timestamp AS last_pull "
                    "  FROM raw_series rs "
                    "  WHERE rs.source_id = sc.id "
                    "  ORDER BY rs.pull_timestamp DESC "
                    "  LIMIT 1"
                    ") latest ON TRUE "
                    "LEFT JOIN LATERAL ("
                    "  SELECT COUNT(*) AS recent_rows "
                    "  FROM raw_series rs "
                    "  WHERE rs.source_id = sc.id "
                    "  AND rs.pull_timestamp >= NOW() - INTERVAL '48 hours'"
                    ") recent ON TRUE "
                    "ORDER BY sc.name"
                ),
            ).fetchall()
            # ── Per-source run record (pull_log) ───────────────────────
            # Still under the 5s bound. A failure here is isolated in a
            # savepoint: statuses then fall back to raw_series alone and
            # the response says so (status_basis + availability).
            catalog_ids = {
                str(row[0]).lower(): int(row[3])
                for row in source_rows
                if row[3] is not None
            }
            runs: dict[int, CatalogRunSummary] = {}
            try:
                with conn.begin_nested():
                    run_rows = conn.execute(
                        CATALOG_RUN_SUMMARY_SQL,
                        {
                            "lookback_days": CATALOG_RUN_LOOKBACK_DAYS,
                            "error_chars": CATALOG_RUN_ERROR_CHARS,
                        },
                    ).fetchall()
                runs = merge_catalog_runs(run_rows, catalog_ids)
            except Exception as exc:
                log.warning("Pipeline: pull_log summary query failed: {e}", e=str(exc))
                status_basis = "raw_series_only"
                query_failed_reason = query_failed_reason or _classify_query_failure(exc)
            conn.execute(
                text("SELECT set_config('statement_timeout', :timeout, true)"),
                {"timeout": prior_timeout},
            )

            now = datetime.now(timezone.utc)
            for row in source_rows:
                source_id = row[3]
                last_pull = row[1]
                run = runs.get(int(source_id)) if source_id is not None else None
                # A shared catalog row (FINRA_SHORT_VOLUME, which DIX also
                # writes under) is judged by its owner's own series, not by
                # the newest row for the source; pull_log only says how the
                # owner last ran (ingestion/source_freshness.py::SERIES_ANCHORS).
                anchor = anchor_for(row[0])
                anchored = read_anchored_freshness(conn, anchor, now=now) if anchor is not None else None
                if anchored is not None:
                    last_pull = anchored.landed_at
                    run = anchored_run(run)
                sources.append(_pipeline_source_status(
                    name=row[0],
                    last_pull=last_pull,
                    recent_rows=row[2],
                    catalog_active=row[4],
                    run=run,
                    now=now,
                    anchored=anchored,
                ))

            # ── Coverage by family ─────────────────────────────────────
            cov_rows = conn.execute(text(
                "SELECT fr.family, "
                "  COUNT(*) AS total, "
                "  COUNT(*) FILTER (WHERE rs.has_data) AS with_data "
                "FROM feature_registry fr "
                "LEFT JOIN LATERAL ("
                "  SELECT EXISTS("
                "    SELECT 1 FROM resolved_series WHERE feature_id = fr.id LIMIT 1"
                "  ) AS has_data"
                ") rs ON TRUE "
                "WHERE fr.model_eligible = TRUE "
                "GROUP BY fr.family ORDER BY fr.family"
            )).fetchall()

            by_family: dict[str, dict] = {}
            for row in cov_rows:
                family, total, with_data = row[0], row[1], row[2]
                pct = round(with_data / total * 100, 1) if total > 0 else 0.0
                by_family[family] = {
                    "total": total,
                    "with_data": with_data,
                    "pct": pct,
                }
            coverage = {"by_family": by_family}

            # ── Recent errors from server_log ──────────────────────────
            try:
                with conn.begin_nested():
                    err_rows = conn.execute(text(
                        "SELECT created_at, source, message "
                        "FROM server_log "
                        "WHERE level IN ('ERROR', 'CRITICAL') "
                        "ORDER BY created_at DESC "
                        "LIMIT 25"
                    )).fetchall()
                for row in err_rows:
                    recent_errors.append(PipelineError(
                        timestamp=row[0].isoformat() if row[0] else None,
                        source=row[1] or "",
                        message=row[2] or "",
                    ))
            except Exception as exc:
                log.debug("Pipeline: recent-errors read failed (server_log): {e}", e=str(exc))
                recent_errors_reason = _classify_query_failure(exc)

            # ── Resolver status ────────────────────────────────────────
            try:
                with conn.begin_nested():
                    r = conn.execute(
                        text(
                            "WITH recent_raw AS ("
                            "  SELECT series_id "
                            "  FROM raw_series "
                            "  WHERE pull_status = 'SUCCESS' "
                            "  ORDER BY id DESC "
                            "  LIMIT :pending_limit"
                            ") "
                            "SELECT COUNT(DISTINCT rr.series_id) "
                            "FROM recent_raw rr "
                            "LEFT JOIN feature_registry fr ON fr.name = rr.series_id "
                            "WHERE fr.id IS NULL"
                        ),
                        {"pending_limit": _RESOLVER_PENDING_SAMPLE_LIMIT},
                    ).fetchone()
                    resolver.pending = r[0] if r else 0

                    # Vintages are clamped to today: sources that publish
                    # forward-dated releases (FRED calendar rows reach
                    # 2026-12-31) would otherwise make an idle resolver look
                    # like it ran in the future. Verified on griddb 2026-09-11,
                    # ops-exec run 34547844805: MAX(vintage_date) = 2026-12-31
                    # while the last real resolution was 2026-04-04.
                    r = conn.execute(text(
                        "SELECT MAX(vintage_date) FROM resolved_series "
                        "WHERE vintage_date <= CURRENT_DATE"
                    )).fetchone()
                    if r and r[0]:
                        resolver.last_run = r[0].isoformat()

                    r = conn.execute(text(
                        "SELECT COUNT(*) FROM resolved_series "
                        "WHERE vintage_date >= CURRENT_DATE - INTERVAL '1 day' "
                        "AND vintage_date <= CURRENT_DATE"
                    )).fetchone()
                    resolver.last_resolved = r[0] if r else 0
            except Exception as exc:
                log.debug("Pipeline: resolver status query failed: {e}", e=str(exc))
                resolver = ResolverStatus()
                query_failed_reason = query_failed_reason or _classify_query_failure(exc)

    except Exception as exc:
        log.warning("Pipeline health query failed: {e}", e=str(exc))
        # Previously this fell straight through to the summary below with
        # `sources`/`coverage`/`recent_errors` all still at their empty
        # initial values -> a 200 the PWA reads as "0 sources, 0 healthy"
        # (PipelineHealth.jsx summary tiles), indistinguishable from a
        # pipeline that genuinely has zero sources. Record *why* instead.
        query_failed_reason = _classify_query_failure(exc)

    # ── Build summary ──────────────────────────────────────────────
    by_status = {status: 0 for status in PIPELINE_STATUSES}
    for src in sources:
        by_status[src.status] = by_status.get(src.status, 0) + 1
    summary = PipelineSummary(
        total_sources=len(sources),
        healthy=by_status[PIPELINE_HEALTHY],
        stale=by_status[PIPELINE_STALE],
        # Kept for existing readers: "needs an operator" = failing + stopped.
        broken=sum(by_status[s] for s in PIPELINE_BROKEN_STATUSES),
        quiet=by_status[PIPELINE_QUIET],
        skipped_config=by_status[PIPELINE_SKIPPED_CONFIG],
        failing=by_status[PIPELINE_FAILING],
        stopped=by_status[PIPELINE_STOPPED],
        inactive=by_status[PIPELINE_INACTIVE],
        active_sources=len(sources) - by_status[PIPELINE_INACTIVE],
        by_status=by_status,
    )

    daily_audit = _read_daily_freshness_audit(engine)

    return PipelineHealthResponse(
        summary=summary,
        sources=sources,
        coverage=coverage,
        recent_errors=recent_errors,
        recent_errors_availability=(
            FIELD_AVAILABILITY_UNAVAILABLE if recent_errors_reason else FIELD_AVAILABILITY_AVAILABLE
        ),
        recent_errors_stale_reason=recent_errors_reason,
        resolver_status=resolver,
        availability=FIELD_AVAILABILITY_UNAVAILABLE if query_failed_reason else FIELD_AVAILABILITY_AVAILABLE,
        stale_reason=query_failed_reason,
        daily_audit=daily_audit,
        status_basis=status_basis if sources else None,
    )


@router.get("/logs", response_model=LogsResponse)
def get_logs(
    source: str = "api",
    lines: int = 50,
    _token: str = Depends(require_auth),
) -> LogsResponse:
    """Return recent log lines."""
    log_files = {
        "api": "/var/log/grid-api.log",
        "hyperspace": "/var/log/hyperspace.log",
        "system": "/var/log/syslog",
    }
    path = log_files.get(source, log_files["api"])
    try:
        result = subprocess.run(
            ["tail", "-n", str(min(lines, 500)), path],
            capture_output=True,
            text=True,
            timeout=5,
        )
        output_lines = result.stdout.strip().split("\n") if result.stdout else []
    except Exception as exc:
        log.warning("System: log read failed for {p}: {e}", p=path, e=str(exc))
        output_lines = [f"Could not read {path}"]

    return LogsResponse(source=source, lines=output_lines)


@router.get("/alerts")
def alerts(_token: str = Depends(require_auth)) -> dict:
    """Return active server alerts for critical conditions."""
    import shutil
    import os

    active_alerts: list[dict[str, str]] = []

    # Disk space alert
    try:
        usage = shutil.disk_usage("/")
        pct = usage.used / usage.total * 100
        if pct > 90:
            active_alerts.append({
                "severity": "critical",
                "source": "disk",
                "message": f"Disk {pct:.0f}% full — only {usage.free / (1024**3):.1f} GB free",
            })
        elif pct > 80:
            active_alerts.append({
                "severity": "warning",
                "source": "disk",
                "message": f"Disk {pct:.0f}% full",
            })
    except Exception as exc:
        log.debug("Alerts: disk usage check failed: {e}", e=str(exc))

    # Temperature alert
    try:
        import glob

        for tz in sorted(glob.glob("/sys/class/thermal/thermal_zone*/temp")):
            with open(tz) as f:
                temp = int(f.read().strip()) / 1000
            if temp > 85:
                active_alerts.append({
                    "severity": "critical",
                    "source": "cpu_temp",
                    "message": f"CPU temperature {temp:.0f}C — throttling likely",
                })
            elif temp > 75:
                active_alerts.append({
                    "severity": "warning",
                    "source": "cpu_temp",
                    "message": f"CPU temperature {temp:.0f}C",
                })
            break
    except Exception as exc:
        log.debug("Alerts: CPU temperature check failed: {e}", e=str(exc))

    # Memory alert
    try:
        with open("/proc/meminfo") as f:
            meminfo: dict[str, int] = {}
            for line in f:
                parts = line.split()
                if len(parts) >= 2:
                    meminfo[parts[0].rstrip(":")] = int(parts[1])
        mem_total = meminfo.get("MemTotal", 1)
        mem_available = meminfo.get("MemAvailable", 0)
        mem_pct = (1 - mem_available / mem_total) * 100
        if mem_pct > 95:
            active_alerts.append({
                "severity": "critical",
                "source": "memory",
                "message": f"Memory {mem_pct:.0f}% used — OOM risk",
            })
        elif mem_pct > 85:
            active_alerts.append({
                "severity": "warning",
                "source": "memory",
                "message": f"Memory {mem_pct:.0f}% used",
            })
    except Exception as exc:
        log.debug("Alerts: memory check failed: {e}", e=str(exc))

    # Load average alert
    try:
        load1, _, _ = os.getloadavg()
        cpu_count = os.cpu_count() or 1
        if load1 > cpu_count * 2:
            active_alerts.append({
                "severity": "critical",
                "source": "load",
                "message": f"Load average {load1:.1f} (CPUs: {cpu_count})",
            })
        elif load1 > cpu_count:
            active_alerts.append({
                "severity": "warning",
                "source": "load",
                "message": f"Load average {load1:.1f} (CPUs: {cpu_count})",
            })
    except Exception as exc:
        log.debug("Alerts: load average check failed: {e}", e=str(exc))

    return {"alerts": active_alerts, "count": len(active_alerts)}


@router.post("/restart-hyperspace", response_model=RestartResponse)
def restart_hyperspace(
    _token: str = Depends(require_role("admin")),
) -> RestartResponse:
    """Restart the Hyperspace node."""
    try:
        subprocess.run(["pkill", "-f", "hyperspace"], timeout=5)
        from pathlib import Path
        _PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
        _HYPERSPACE_SCRIPT = _PROJECT_ROOT / "hyperspace_setup" / "start_node.sh"
        if not _HYPERSPACE_SCRIPT.is_file():
            return RestartResponse(status="error", message="Hyperspace start script not found")
        subprocess.Popen(
            ["bash", str(_HYPERSPACE_SCRIPT)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        return RestartResponse(status="restarting", message="Hyperspace node restarting")
    except Exception as exc:
        return RestartResponse(status="error", message=str(exc))


# ── UX Audit endpoints ─────────────────────────────────────────

@router.post("/ux-audit")
def trigger_ux_audit(
    _token: str = Depends(require_role("admin")),
) -> dict:
    """Trigger an immediate UX audit (admin only)."""
    try:
        from scripts.ux_auditor import run_ux_audit
        engine = get_db_engine()
        report = run_ux_audit(engine=engine)
        return {
            "status": "completed",
            "summary": report.get("summary"),
            "analysis": report.get("analysis"),
        }
    except Exception as exc:
        return {"status": "error", "error": str(exc)}


@router.get("/ux-audits")
def list_ux_audits(
    limit: int = 10,
    _token: str = Depends(require_auth),
) -> list[dict]:
    """List recent UX audit results."""
    engine = get_db_engine()
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT id, audit_timestamp, score, total_endpoints, "
                    "endpoints_ok, avg_latency_ms, journey_pass, journey_total, "
                    "priority_fix, acted_on "
                    "FROM ux_audit_results "
                    "ORDER BY audit_timestamp DESC "
                    "LIMIT :lim"
                ).bindparams(lim=min(limit, 50)),
            ).fetchall()
            return [
                {
                    "id": r[0],
                    "timestamp": r[1].isoformat() if r[1] else None,
                    "score": r[2],
                    "endpoints_ok": f"{r[4]}/{r[3]}",
                    "avg_latency_ms": r[5],
                    "journeys_pass": f"{r[6]}/{r[7]}",
                    "priority_fix": r[8],
                    "acted_on": r[9],
                }
                for r in rows
            ]
    except Exception as exc:
        log.warning("System: UX issues query failed: {e}", e=str(exc))
        return []


@router.post("/send-digest")
def trigger_daily_digest(
    _token: str = Depends(require_role("admin")),
) -> dict:
    """Trigger an immediate daily digest email (admin only)."""
    try:
        from scripts.daily_digest import send_daily_digest
        engine = get_db_engine()
        result = send_daily_digest(engine)
        return {"status": "sent" if result.get("sent") else "failed", **result}
    except Exception as exc:
        return {"status": "error", "error": str(exc)}


@router.post("/taxonomy-audit")
def run_taxonomy_audit_endpoint(
    _token: str = Depends(require_auth),
) -> dict:
    """Run taxonomy audit — detects misclassifications, stale data, missing features, impossible values."""
    try:
        from analysis.taxonomy_audit import run_taxonomy_audit
        engine = get_db_engine()
        return run_taxonomy_audit(engine)
    except Exception as exc:
        return {"error": str(exc)}


# ── Hermes operator status ────────────────────────────────────────

# Shared reference to the running OperatorState — set by hermes_operator
# when it starts up, so the API can read live task status.
_hermes_state: object | None = None


def set_hermes_state(state: object) -> None:
    """Called by hermes_operator to share its OperatorState with the API."""
    global _hermes_state
    _hermes_state = state


def _load_hermes_history(limit: int) -> dict:
    """Return Hermes schedule metadata plus recent task and cycle history."""
    engine = get_db_engine()

    tasks: list[dict] = []
    schedule_info = {
        "cycle_interval": "5 minutes",
        "pipeline_interval": "6 hours",
        "autoresearch": "weekdays 2 AM",
        "daily_briefing": "weekdays 6 AM",
        "weekly_briefing": "Monday 7 AM",
        "data_freshness_threshold": "26 hours",
    }

    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT id, created_at, category, severity, source, title, "
                    "fix_result, resolved_at, cycle_number "
                    "FROM operator_issues "
                    "ORDER BY created_at DESC "
                    "LIMIT :lim"
                ).bindparams(lim=min(limit, 100)),
            ).fetchall()
            for r in rows:
                tasks.append({
                    "id": r[0],
                    "timestamp": r[1].isoformat() if r[1] else None,
                    "category": r[2],
                    "severity": r[3],
                    "source": r[4],
                    "title": r[5],
                    "result": r[6],
                    "resolved_at": r[7].isoformat() if r[7] else None,
                    "cycle_number": r[8],
                })
    except Exception as exc:
        log.debug("Could not query operator_issues: {e}", e=str(exc))

    snapshots: list[dict] = []
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT snapshot_timestamp, snapshot_type, payload "
                    "FROM analytical_snapshots "
                    "WHERE snapshot_type = 'hermes_cycle' "
                    "ORDER BY snapshot_timestamp DESC "
                    "LIMIT :lim"
                ).bindparams(lim=min(limit, 20)),
            ).fetchall()
            for r in rows:
                snap = {
                    "timestamp": r[0].isoformat() if r[0] else None,
                    "type": r[1],
                }
                payload = {}
                if isinstance(r[2], dict):
                    payload = r[2]
                elif isinstance(r[2], str):
                    import json
                    payload = json.loads(r[2])
                snap["health"] = payload.get("health", {})
                snap["actions"] = payload.get("actions_taken", [])
                snap["issues_found"] = payload.get("issues_found", 0)
                snap["issues_fixed"] = payload.get("issues_fixed", 0)
                snapshots.append(snap)
    except Exception as exc:
        log.debug("Could not query analytical_snapshots: {e}", e=str(exc))

    return {
        "schedule": schedule_info,
        "tasks": tasks,
        "snapshots": snapshots,
        "task_count": len(tasks),
    }


@router.get("/hermes-status", response_model=HermesStatusResponse)
def hermes_status(
    limit: int = 20,
    _token: str = Depends(require_auth),
) -> HermesStatusResponse:
    """Show what the Hermes operator has run, when, and whether it succeeded.

    Returns per-task timing, success/failure, and the current operator state
    including schedule tracking timestamps.
    """
    history = _load_hermes_history(limit)
    if _hermes_state is None:
        # Hermes not running in this process — try reading from DB snapshot
        try:
            engine = get_db_engine()
            with engine.connect() as conn:
                row = conn.execute(text(
                    "SELECT payload, created_at FROM analytical_snapshots "
                    "WHERE subcategory = 'hermes_operator' "
                    "ORDER BY created_at DESC LIMIT 1"
                )).fetchone()

                # Check LLM task heartbeat (recent completions = Hermes alive)
                tq_row = conn.execute(text(
                    "SELECT created_at FROM analytical_snapshots "
                    "WHERE category LIKE 'llm_task_%%' "
                    "ORDER BY created_at DESC LIMIT 1"
                )).fetchone()

            if row:
                import json
                payload = row[0] if isinstance(row[0], dict) else json.loads(row[0])
                snapshot_time = row[1]
                op_state = payload.get("operator_state", {})
                task_status_raw = op_state.get("task_status", {})
                task_status = {
                    k: HermesTaskStatus(**v) for k, v in task_status_raw.items()
                }
                # Hermes is "running" if last snapshot is < 10 minutes old
                is_running = False
                from datetime import timezone as tz
                if snapshot_time:
                    if hasattr(snapshot_time, "tzinfo") and snapshot_time.tzinfo is None:
                        snapshot_time = snapshot_time.replace(tzinfo=tz.utc)
                    age_seconds = (datetime.now(tz.utc) - snapshot_time).total_seconds()
                    is_running = age_seconds < 600  # 10 min
                # Also check for recent LLM task completions as a heartbeat
                if not is_running and tq_row and tq_row[0]:
                    tq_time = tq_row[0]
                    if hasattr(tq_time, "tzinfo") and tq_time.tzinfo is None:
                        tq_time = tq_time.replace(tzinfo=tz.utc)
                    tq_age = (datetime.now(tz.utc) - tq_time).total_seconds()
                    is_running = tq_age < 300  # 5 min
                return HermesStatusResponse(
                    running=is_running,
                    cycle_count=payload.get("cycle", 0),
                    task_status=task_status,
                    operator_state=op_state,
                    uptime_seconds=0,
                    **history,
                )
        except Exception as exc:
            log.debug("Could not load hermes status from DB: {e}", e=str(exc))

        return HermesStatusResponse(running=False, **history)

    # Live state from running operator
    state = _hermes_state
    task_status_raw = getattr(state, "task_status", {})
    task_status = {
        k: HermesTaskStatus(**v) for k, v in task_status_raw.items()
    }
    return HermesStatusResponse(
        running=True,
        cycle_count=getattr(state, "cycle_count", 0),
        task_status=task_status,
        operator_state=state.to_dict() if hasattr(state, "to_dict") else {},
        uptime_seconds=round(time.time() - _start_time, 1),
        **history,
    )


# ── Settings endpoints ────────────────────────────────────────────

# Secret fields that should be redacted in settings responses
_SECRET_FIELDS = {
    "DB_PASSWORD", "FRED_API_KEY", "BLS_API_KEY", "TRADINGVIEW_WEBHOOK_SECRET",
    "KOSIS_API_KEY", "COMTRADE_API_KEY", "JQUANTS_API_KEY", "JQUANTS_PASSWORD", "USDA_NASS_API_KEY",
    "NOAA_TOKEN", "EIA_API_KEY", "GDELT_API_KEY", "WORLDNEWS_API_KEY", "NEWSAPI_KEY",
    "COINGECKO_API_KEY", "ALPHAVANTAGE_API_KEY", "TWELVEDATA_API_KEY",
    "OPENAI_API_KEY", "GRID_MASTER_PASSWORD_HASH", "GRID_JWT_SECRET",
    "POLYMARKET_API_KEY", "POLYMARKET_PRIVATE_KEY", "KALSHI_PASSWORD",
    "AGENTS_OPENAI_API_KEY", "AGENTS_ANTHROPIC_API_KEY",
    "HYPERLIQUID_PRIVATE_KEY", "ALERT_SMTP_PASSWORD", "COMPUTE_COORDINATOR_SECRET",
}

# Compute coordinator sign-in settings (docs/security/compute-coordinator-auth.md):
# readable, but not writable through POST /settings, so the API cannot switch
# the coordinator's sign-in off or point it at another keyring.
_COORDINATOR_AUTH_FIELDS = {
    "COMPUTE_COORDINATOR_AUTH_MODE", "COMPUTE_COORDINATOR_KEYRING",
    "COMPUTE_COORDINATOR_ALLOWED_NETWORKS", "COMPUTE_COORDINATOR_MAX_SKEW_SECONDS",
    "COMPUTE_COORDINATOR_KEY_ID", "COMPUTE_COORDINATOR_SECRET",
}


@router.get("/settings")
def get_settings(
    _token: str = Depends(require_auth),
) -> dict:
    """Return current configuration with secrets redacted."""
    from config import settings

    result: dict[str, object] = {}
    for field_name in settings.model_fields:
        val = getattr(settings, field_name, None)
        if field_name.upper() in _SECRET_FIELDS or field_name in _SECRET_FIELDS:
            result[field_name] = "***" if val else ""
        else:
            result[field_name] = val
    return {"settings": result}


_SETTINGS_WRITE_BLOCKED = _SECRET_FIELDS | _COORDINATOR_AUTH_FIELDS | {
    "DB_HOST", "DB_PORT", "DB_NAME", "DB_USER", "DB_PASSWORD",
}
_ENV_KEY_RE = re.compile(r"[A-Z][A-Z0-9_]*")
#: Characters bash (scripts ``source .env``), systemd ``EnvironmentFile`` and
#: python-dotenv all read literally. No space, quote, ``$``, backtick,
#: backslash, ``#``, ``;``, ``&``, ``|``, ``<``, ``>``, parentheses or line break.
_ENV_VALUE_RE = re.compile(r"[A-Za-z0-9_./:@,+=%-]*")


def settings_updates(payload: dict) -> tuple[dict[str, str], list[dict[str, str]]]:
    """Split a POST /settings payload into writable ``.env`` lines and refusals.

    An allowlist, not a denylist: a key must be an upper-case declared setting
    that is not blocked. The settings loader matches ``.env`` names without
    regard to case, so ``db_password`` or `` DB_PASSWORD`` would otherwise set
    a blocked field. A value may hold only characters every ``.env`` reader
    takes literally: several scripts ``source`` the file in bash, where a
    space, ``$(...)`` or a quote would run or reshape a command, and
    python-dotenv expands ``${VAR}``, which would copy a secret into a field
    that ``GET /settings`` shows.
    """
    from config import settings

    fields = type(settings).model_fields
    updates: dict[str, str] = {}
    refused: list[dict[str, str]] = []
    for key, value in payload.items():
        if key == "settings":
            continue
        if not isinstance(key, str) or not _ENV_KEY_RE.fullmatch(key):
            refused.append({"key": str(key)[:80], "reason": "not an upper-case setting name"})
        elif key not in fields:
            refused.append({"key": key, "reason": "not a known setting"})
        elif key in _SETTINGS_WRITE_BLOCKED:
            refused.append({"key": key, "reason": "not writable through the API"})
        else:
            text = "" if value is None else str(value)
            if not _ENV_VALUE_RE.fullmatch(text):
                refused.append({
                    "key": key,
                    "reason": "value may hold only letters, digits and _ . / : @ , + = % -",
                })
            else:
                updates[key] = text
    return updates, refused


def env_file_path() -> str:
    """The checkout's ``.env``, which ``POST /settings`` rewrites. Tests point it at a temp file."""
    return os.path.normpath(
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", ".env")
    )


@router.post("/settings")
def update_settings(
    payload: dict,
    _token: str = Depends(require_role("admin")),
) -> dict:
    """Update configuration — writes changed values to .env file.

    Only non-secret, non-database fields may be updated via this endpoint.
    Restart is required for changes to take effect.
    """

    updates, refused = settings_updates(payload)
    if refused:
        raise HTTPException(status_code=400, detail={"refused": refused})
    if not updates:
        return {"status": "no_changes", "message": "No updatable fields provided"}

    env_path = env_file_path()

    # Read existing .env
    existing_lines: list[str] = []
    if os.path.exists(env_path):
        with open(env_path) as f:
            existing_lines = f.readlines()

    updated_keys: set[str] = set()
    new_lines: list[str] = []

    for line in existing_lines:
        stripped = line.strip()
        if stripped and not stripped.startswith("#") and "=" in stripped:
            key = stripped.split("=", 1)[0].strip()
            if key in updates:
                new_lines.append(f"{key}={updates[key]}\n")
                updated_keys.add(key)
                continue
        new_lines.append(line)

    # Append new keys that weren't in the file
    for key, val in updates.items():
        if key not in updated_keys:
            new_lines.append(f"{key}={val}\n")
            updated_keys.add(key)

    with open(env_path, "w") as f:
        f.writelines(new_lines)

    return {
        "status": "updated",
        "updated_keys": sorted(updated_keys),
        "message": "Restart required for changes to take effect",
    }


@router.get("/api-keys")
def get_api_keys(
    _token: str = Depends(require_auth),
) -> dict:
    """List all API keys with configured/missing status."""
    from config import settings

    # All API key fields from config
    api_key_fields = {
        "FRED_API_KEY": "FRED economic data",
        "BLS_API_KEY": "Bureau of Labor Statistics",
        "KOSIS_API_KEY": "Korean Statistical Information (KOSIS)",
        "COMTRADE_API_KEY": "UN Comtrade international trade",
        "JQUANTS_API_KEY": "J-Quants (Japan) V2 API key",
        "USDA_NASS_API_KEY": "USDA agricultural data",
        "NOAA_TOKEN": "NOAA weather/climate data",
        "EIA_API_KEY": "Energy Information Administration",
        "GDELT_API_KEY": "GDELT global events",
        "WORLDNEWS_API_KEY": "World News API",
        "COINGECKO_API_KEY": "CoinGecko crypto data",
        "ALPHAVANTAGE_API_KEY": "Alpha Vantage market data",
        "TWELVEDATA_API_KEY": "Twelve Data market data (retired 2026-12-06)",
        "OPENAI_API_KEY": "OpenAI LLM (cloud)",
        "TRADINGVIEW_WEBHOOK_SECRET": "TradingView webhook",
        "POLYMARKET_API_KEY": "Polymarket prediction market",
        "POLYMARKET_PRIVATE_KEY": "Polymarket private key",
        "KALSHI_EMAIL": "Kalshi prediction market email",
        "KALSHI_PASSWORD": "Kalshi prediction market password",
        "AGENTS_OPENAI_API_KEY": "TradingAgents OpenAI key",
        "AGENTS_ANTHROPIC_API_KEY": "TradingAgents Anthropic key",
        "HYPERLIQUID_PRIVATE_KEY": "Hyperliquid perp trading",
        "ALERT_SMTP_PASSWORD": "SMTP email alerts",
    }

    keys = []
    for field, description in api_key_fields.items():
        val = getattr(settings, field, "")
        keys.append({
            "name": field,
            "description": description,
            "status": "configured" if val else "missing",
        })

    configured = sum(1 for k in keys if k["status"] == "configured")
    return {
        "keys": keys,
        "configured": configured,
        "total": len(keys),
        "summary": f"{configured} of {len(keys)} keys configured",
    }


@router.get("/services")
def get_services(
    _token: str = Depends(require_auth),
) -> dict:
    """Check status of all GRID services."""
    import shutil

    from config import settings

    services = []

    # 1. API (this process — always online if we're responding)
    services.append({
        "name": "API",
        "status": "online",
        "uptime_seconds": round(time.time() - _start_time, 1),
    })

    # 2. Database
    try:
        engine = get_db_engine()
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        services.append({"name": "Database", "status": "online"})
    except Exception as exc:
        log.debug("Services: database ping failed: {e}", e=str(exc))
        services.append({"name": "Database", "status": "offline"})

    # 3. Hermes (check systemd or process)
    hermes_online = False
    try:
        result = subprocess.run(
            ["pgrep", "-f", "hermes_operator"],
            capture_output=True, text=True, timeout=3,
        )
        hermes_online = result.returncode == 0
    except Exception as exc:
        log.debug("Services: Hermes process check failed: {e}", e=str(exc))
    services.append({"name": "Hermes", "status": "online" if hermes_online else "offline"})

    # 4. llama.cpp
    llamacpp_online = False
    try:
        import urllib.request
        req = urllib.request.Request(
            f"{settings.LLAMACPP_BASE_URL}/health",
            method="GET",
        )
        with urllib.request.urlopen(req, timeout=3) as resp:
            llamacpp_online = resp.status == 200
    except Exception as exc:
        log.debug("Services: llamacpp health check failed: {e}", e=str(exc))
    services.append({
        "name": "LlamaCpp",
        "status": "online" if llamacpp_online else "offline",
        "url": settings.LLAMACPP_BASE_URL,
    })

    # 5. Crucix (celestial ingestion bridge)
    crucix_online = False
    try:
        result = subprocess.run(
            ["pgrep", "-f", "crucix"],
            capture_output=True, text=True, timeout=3,
        )
        crucix_online = result.returncode == 0
    except Exception as exc:
        log.debug("Services: Crucix process check failed: {e}", e=str(exc))
    services.append({"name": "Crucix", "status": "online" if crucix_online else "offline"})

    # 6. Hyperspace
    hs_online = False
    try:
        from hyperspace.client import get_client
        client = get_client()
        hs_online = client.is_available
    except Exception as exc:
        log.debug("Services: Hyperspace check failed: {e}", e=str(exc))
    services.append({"name": "Hyperspace", "status": "online" if hs_online else "offline"})

    # Disk & Memory (summary for quick access)
    resource_info = {}
    try:
        usage = shutil.disk_usage("/")
        resource_info["disk_percent"] = round(usage.used / usage.total * 100, 1)
        resource_info["disk_free_gb"] = round(usage.free / (1024**3), 1)
    except Exception as exc:
        log.debug("Services: disk usage check failed: {e}", e=str(exc))
    try:
        with open("/proc/meminfo") as f:
            meminfo: dict[str, int] = {}
            for line in f:
                parts = line.split()
                if len(parts) >= 2:
                    meminfo[parts[0].rstrip(":")] = int(parts[1])
        mem_total = meminfo.get("MemTotal", 1) / (1024 * 1024)
        mem_available = meminfo.get("MemAvailable", 0) / (1024 * 1024)
        resource_info["memory_percent"] = round((mem_total - mem_available) / mem_total * 100, 1) if mem_total else 0
        resource_info["memory_total_gb"] = round(mem_total, 2)
        resource_info["memory_used_gb"] = round(mem_total - mem_available, 2)
    except Exception as exc:
        log.debug("Services: /proc/meminfo read failed, trying psutil fallback: {e}", e=str(exc))
        try:
            import psutil
            vm = psutil.virtual_memory()
            resource_info["memory_percent"] = vm.percent
            resource_info["memory_total_gb"] = round(vm.total / (1024**3), 2)
            resource_info["memory_used_gb"] = round(vm.used / (1024**3), 2)
        except Exception as exc2:
            log.debug("Services: psutil memory check also failed: {e}", e=str(exc2))

    online_count = sum(1 for s in services if s["status"] == "online")
    return {
        "services": services,
        "online": online_count,
        "total": len(services),
        "resources": resource_info,
        "start_time": datetime.fromtimestamp(_start_time, tz=timezone.utc).isoformat(),
    }


@router.get("/hermes-history")
def get_hermes_history(
    limit: int = 20,
    _token: str = Depends(require_auth),
) -> dict:
    """Return Hermes operator task history without live-runtime state."""
    return _load_hermes_history(limit)


# ── Architecture introspection ────────────────────────────────────


def _count_files(directory: str, extensions: tuple[str, ...] = (".py",)) -> int:
    """Count files with given extensions in a directory tree."""
    from pathlib import Path

    base = Path(__file__).parent.parent.parent / directory
    if not base.exists():
        return 0
    count = 0
    for ext in extensions:
        count += len(list(base.rglob(f"*{ext}")))
    return count


def _list_view_files() -> list[str]:
    """List .jsx view files from pwa/src/views/."""
    from pathlib import Path

    views_dir = Path(__file__).parent.parent.parent / "pwa" / "src" / "views"
    if not views_dir.exists():
        return []
    return sorted([f.stem for f in views_dir.glob("*.jsx")])


def _count_routes(app_instance) -> int:
    """Count all registered API routes.

    FastAPI >=0.137 includes sub-routers lazily: `include_router()` appends a
    single opaque `_IncludedRouter` to `.routes` instead of flattening the
    child's routes into the parent. Iterating `app.routes` directly therefore
    only sees the app's own routes — on GRID that under-counts by an order of
    magnitude, because every facade router (intelligence, canvas, watchlist,
    astrogrid) hides its whole surface behind one entry. `iter_route_contexts`
    walks through those and yields fully-resolved paths/methods.
    """
    try:
        return len([c for c in iter_route_contexts(app_instance.routes) if c.methods])
    except Exception as exc:
        log.debug("System: route count failed: {e}", e=str(exc))
        return 0


def _count_test_files() -> int:
    """Count test files in tests/."""
    return _count_files("tests", (".py",))


def _get_puller_stats(engine) -> list[dict]:
    """Query source_catalog for puller stats."""
    pullers = []
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT sc.name, "
                    "  COALESCE(recent.recent_rows, 0) AS row_count, "
                    "  COALESCE(latest.last_pull, sc.last_pull_at) AS last_pull, "
                    "  COALESCE(series.series_count, 0) AS series_count "
                    "FROM source_catalog sc "
                    "LEFT JOIN LATERAL ("
                    "  SELECT rs.pull_timestamp AS last_pull "
                    "  FROM raw_series rs "
                    "  WHERE rs.source_id = sc.id "
                    "  ORDER BY rs.pull_timestamp DESC "
                    "  LIMIT 1"
                    ") latest ON TRUE "
                    "LEFT JOIN LATERAL ("
                    "  SELECT COUNT(*) AS recent_rows "
                    "  FROM raw_series rs "
                    "  WHERE rs.source_id = sc.id "
                    "  AND rs.pull_timestamp >= NOW() - INTERVAL '48 hours'"
                    ") recent ON TRUE "
                    "LEFT JOIN LATERAL ("
                    "  SELECT COUNT(DISTINCT sampled.series_id) AS series_count "
                    "  FROM ("
                    "    SELECT rs.series_id "
                    "    FROM raw_series rs "
                    "    WHERE rs.source_id = sc.id "
                    "    ORDER BY rs.pull_timestamp DESC "
                    "    LIMIT :series_limit"
                    "  ) sampled"
                    ") series ON TRUE "
                    "ORDER BY sc.name"
                ),
                {"series_limit": _SERIES_COUNT_SAMPLE_LIMIT},
            ).fetchall()
            now = datetime.now(timezone.utc)
            for row in rows:
                name = row[0]
                row_count = row[1] or 0
                last_pull = row[2]
                series_count = row[3] or 0
                anchor = anchor_for(name)
                anchored = read_anchored_freshness(conn, anchor, now=now) if anchor is not None else None
                if anchored is not None:
                    # Shared catalog row: its owner's own series decide, by
                    # coverage of the due trade date; landing is context.
                    last_pull = anchored.landed_at

                # Determine status
                if last_pull is None:
                    status = "new"
                    last_run = None
                else:

                    lp = last_pull.replace(tzinfo=timezone.utc) if last_pull.tzinfo is None else last_pull
                    age = datetime.now(timezone.utc) - lp
                    age_hours = age.total_seconds() / 3600

                    schedule_info = _SOURCE_SCHEDULE.get(name)
                    stale_hours = schedule_info[1] if schedule_info else 168

                    if age_hours <= stale_hours:
                        status = "healthy"
                    elif age_hours <= stale_hours * 2:
                        status = "stale"
                    else:
                        status = "broken"
                    if anchored is not None:
                        # Coverage of the due trade date decides; a recent
                        # landing of an old date is still stale.
                        if anchored.covered:
                            status = "healthy"
                        elif status == "healthy":
                            status = "stale"

                    # Human-readable last run
                    if age_hours < 1:
                        last_run = f"{int(age.total_seconds() / 60)}m ago"
                    elif age_hours < 48:
                        last_run = f"{int(age_hours)}h ago"
                    else:
                        last_run = f"{int(age_hours / 24)}d ago"

                pullers.append({
                    "id": name.lower().replace(" ", "_"),
                    "label": f"{name} ({series_count} series)" if series_count else name,
                    "type": "puller",
                    "status": status,
                    "last_run": last_run,
                    "rows": row_count,
                    "source_type": _SOURCE_TYPE_MAP.get(name, "unknown"),
                })
    except Exception as exc:
        log.warning("Puller stats query failed: {e}", e=str(exc))
    return pullers


def _get_feature_count(engine) -> int | None:
    """Query feature_registry for total feature count; None when it cannot be read."""
    try:
        with engine.connect() as conn:
            r = conn.execute(text("SELECT COUNT(*) FROM feature_registry")).fetchone()
            return r[0] if r else None
    except Exception as exc:
        log.debug("System: feature_registry count failed: {e}", e=str(exc))
        return None


def _get_resolved_count(engine) -> int | None:
    """Query resolved_series for row count; None when unknown (never analysed, or unreadable)."""
    try:
        with engine.connect() as conn:
            r = conn.execute(text(
                "SELECT reltuples::bigint FROM pg_class WHERE relname = 'resolved_series'"
            )).fetchone()
            return r[0] if r and r[0] >= 0 else None
    except Exception as exc:
        log.debug("System: resolved_series count failed: {e}", e=str(exc))
        return None


def _get_raw_count(engine) -> int | None:
    """Query raw_series for approximate row count; None when unknown (never analysed, or unreadable)."""
    try:
        with engine.connect() as conn:
            r = conn.execute(text(
                "SELECT reltuples::bigint FROM pg_class WHERE relname = 'raw_series'"
            )).fetchone()
            return r[0] if r and r[0] >= 0 else None
    except Exception as exc:
        log.debug("System: raw_series count failed: {e}", e=str(exc))
        return None


def _compute_architecture_db_stats(engine) -> dict:
    """The database half of ``/system/architecture`` (precompute job body).

    ``_get_puller_stats`` scans ``raw_series`` per source (~9-20 s); the
    ``architecture`` route reads this result from the ``architecture``
    precompute job instead of running it per request.
    """
    return {
        "puller_nodes": _get_puller_stats(engine),
        "feature_count": _get_feature_count(engine),
        "resolved_count": _get_resolved_count(engine),
        "raw_count": _get_raw_count(engine),
    }


def _count_status(n: int | None) -> str:
    if n is None:
        return "unknown"
    return "healthy" if n > 0 else "new"


def _fmt_count(n: int | None) -> str:
    return f"{n:,}" if n is not None else "count unknown"


def _unprobed_node(node_id: str, label: str, node_type: str) -> dict:
    """A module nothing checks: its status is unknown, never a green "healthy"."""
    return {"id": node_id, "label": label, "type": node_type, "status": "unknown",
            "status_reason": "no health check runs for this module"}


@router.get("/architecture")
def architecture(_token: str = Depends(require_auth)) -> dict:
    """System architecture introspection.

    Returns a complete map of all GRID modules, data flows, connections,
    and health status -- a meta-view of the running system.

    The database stats (puller activity, table counts) come from the
    ``architecture`` precompute job (every 30 min; ``precompute`` block
    says how old). Before the first run they are ``null`` / ``unknown``,
    never 0, and no puller is listed. A module without a health check is
    ``unknown`` with a ``status_reason``. Route and file counts are read
    live (cheap).
    """
    from api.precompute_serving import read_precomputed

    db_stats, precompute_meta = read_precomputed("system.architecture_db", {})
    db_stats = db_stats or {}
    puller_nodes = db_stats.get("puller_nodes") or []
    feature_count = db_stats.get("feature_count")
    resolved_count = db_stats.get("resolved_count")
    raw_count = db_stats.get("raw_count")

    # Count routes from the running app
    try:
        from api.main import app as _app
        api_endpoint_count = _count_routes(_app)
    except Exception as exc:
        log.debug("System: could not import app for route count: {e}", e=str(exc))
        api_endpoint_count = None

    # List frontend views
    view_files = _list_view_files()
    view_nodes = [
        {"id": v.lower(), "label": v, "type": "view"}
        for v in view_files
    ]

    # Count test files
    test_count = _count_test_files()

    # Build modules structure
    modules = [
        {
            "id": "ingestion",
            "label": "Data Ingestion",
            "type": "layer",
            "children": puller_nodes,
        },
        {
            "id": "normalization",
            "label": "Normalization",
            "type": "layer",
            "children": [
                {"id": "resolver", "label": "Conflict Resolver", "type": "processor",
                 "status": _count_status(resolved_count)},
                _unprobed_node("entity_map", "Entity Map", "processor"),
            ],
        },
        {
            "id": "store",
            "label": "PIT Store",
            "type": "layer",
            "children": [
                {"id": "pit_engine", "label": f"PIT Query Engine ({_fmt_count(resolved_count)} rows)", "type": "engine",
                 "status": _count_status(resolved_count),
                 "rows": resolved_count},
                {"id": "feature_registry", "label": f"Feature Registry ({_fmt_count(feature_count)} features)", "type": "engine",
                 "status": _count_status(feature_count),
                 "rows": feature_count},
                {"id": "raw_store", "label": f"Raw Series ({_fmt_count(raw_count)} rows)", "type": "engine",
                 "status": _count_status(raw_count),
                 "rows": raw_count},
            ],
        },
        {
            "id": "intelligence",
            "label": "Intelligence",
            "type": "layer",
            "children": [
                _unprobed_node("trust_scorer", "Trust Scoring", "engine"),
                _unprobed_node("cross_reference", "Cross-Reference", "engine"),
                _unprobed_node("sleuth", "Sleuth (Investigator)", "engine"),
                _unprobed_node("lever_pullers", "Lever Pullers", "engine"),
                _unprobed_node("actor_network", "Actor Network", "engine"),
                _unprobed_node("source_audit", "Source Audit", "engine"),
                _unprobed_node("postmortem", "Postmortem", "engine"),
                _unprobed_node("thesis_tracker", "Thesis Tracker", "engine"),
                _unprobed_node("trend_tracker", "Trend Tracker", "engine"),
            ],
        },
        {
            "id": "trading",
            "label": "Trading",
            "type": "layer",
            "children": [
                _unprobed_node("recommender", "Options Recommender", "engine"),
                _unprobed_node("tracker", "Outcome Tracker", "engine"),
                _unprobed_node("paper_engine", "Paper Trading", "engine"),
                _unprobed_node("signal_executor", "Signal Executor", "engine"),
            ],
        },
        {
            "id": "frontend",
            "label": "Frontend Views",
            "type": "layer",
            "children": view_nodes,
        },
    ]

    # Data flows between modules
    data_flows = [
        # Ingestion -> Normalization
        {"from": "ingestion", "to": "resolver", "label": "raw_series", "color": "#22C55E"},
        # Normalization -> Store
        {"from": "resolver", "to": "pit_engine", "label": "resolved_series", "color": "#22C55E"},
        {"from": "entity_map", "to": "resolver", "label": "entity_mapping", "color": "#3B82F6"},
        # Store -> Intelligence
        {"from": "pit_engine", "to": "trust_scorer", "label": "pit_queries", "color": "#3B82F6"},
        {"from": "pit_engine", "to": "cross_reference", "label": "macro_vs_physical", "color": "#3B82F6"},
        {"from": "pit_engine", "to": "lever_pullers", "label": "actor_signals", "color": "#8B5CF6"},
        {"from": "pit_engine", "to": "actor_network", "label": "wealth_flows", "color": "#8B5CF6"},
        {"from": "pit_engine", "to": "sleuth", "label": "investigation_data", "color": "#8B5CF6"},
        {"from": "pit_engine", "to": "trend_tracker", "label": "trend_data", "color": "#3B82F6"},
        # Intelligence -> Trading
        {"from": "trust_scorer", "to": "recommender", "label": "convergence", "color": "#F59E0B"},
        {"from": "lever_pullers", "to": "recommender", "label": "actor_signals", "color": "#F59E0B"},
        {"from": "cross_reference", "to": "recommender", "label": "reality_check", "color": "#F59E0B"},
        # Trading -> Frontend
        {"from": "recommender", "to": "dashboard", "label": "recommendations", "color": "#F59E0B"},
        {"from": "tracker", "to": "dashboard", "label": "outcomes", "color": "#F59E0B"},
        {"from": "paper_engine", "to": "dashboard", "label": "paper_trades", "color": "#F59E0B"},
        # Intelligence -> Frontend
        {"from": "trust_scorer", "to": "inteldashboard", "label": "trust_scores", "color": "#8B5CF6"},
        {"from": "cross_reference", "to": "crossreference", "label": "lie_detector", "color": "#8B5CF6"},
        {"from": "actor_network", "to": "actornetwork", "label": "power_map", "color": "#8B5CF6"},
        {"from": "trend_tracker", "to": "trendtracker", "label": "trends", "color": "#3B82F6"},
        # Store -> Frontend
        {"from": "pit_engine", "to": "moneyflow", "label": "capital_flows", "color": "#22C55E"},
        {"from": "pit_engine", "to": "globeview", "label": "global_data", "color": "#22C55E"},
        {"from": "feature_registry", "to": "signals", "label": "features", "color": "#3B82F6"},
    ]

    # Aggregate stats
    total_pullers = len(puller_nodes) or None  # none listed: not computed, or the read failed
    total_modules = sum(len(m.get("children", [])) for m in modules)

    stats = {
        "total_modules": total_modules,
        "total_pullers": total_pullers,
        "total_features": feature_count,
        "total_resolved": resolved_count,
        "total_raw": raw_count,
        "api_endpoints": api_endpoint_count,
        "frontend_views": len(view_files),
        "tests": test_count,
    }

    # Detect gaps: modules with no data
    gaps = []
    for m in modules:
        for child in m.get("children", []):
            if child.get("status") in ("new", "broken"):
                gaps.append({
                    "module": child["id"],
                    "label": child["label"],
                    "layer": m["id"],
                    "status": child.get("status"),
                })

    return {
        "modules": modules,
        "data_flows": data_flows,
        "stats": stats,
        "gaps": gaps,
        "precompute": precompute_meta,
    }


# ---------------------------------------------------------------------------
# Resolution audit endpoints
# ---------------------------------------------------------------------------


@router.get("/resolution-audit")
def get_resolution_audit(_token: str = Depends(require_auth)) -> dict:
    """Return the latest resolution audit findings from the database."""
    engine = get_db_engine()
    try:
        from intelligence.resolution_audit import get_latest_audit_results
        return get_latest_audit_results(engine, limit=200)
    except Exception as exc:
        log.error("Failed to load resolution audit results: {e}", e=str(exc))
        return {"findings": [], "summary": {}, "error": str(exc)}


@router.post("/resolution-audit/run")
def run_resolution_audit(_token: str = Depends(require_auth)) -> dict:
    """Trigger a full resolution audit and return results."""
    engine = get_db_engine()
    try:
        from intelligence.resolution_audit import run_full_audit
        return run_full_audit(engine)
    except Exception as exc:
        log.error("Resolution audit failed: {e}", e=str(exc))
        return {"findings": [], "summary": {}, "error": str(exc)}
