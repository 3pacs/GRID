#!/usr/bin/env python3
"""GRID — BOINC-inspired Distributed Compute Coordinator.

FastAPI service on :8100 that manages compute jobs across Tailscale workers.
Supports 7 job types: SIMULATION, BACKTEST, FEATURE_COMPUTE, HYPOTHESIS_TEST,
REGIME_DETECT, LLM_INFERENCE, DATA_PULL.

Job state machine:
  CREATED → QUEUED → DISPATCHED → IN_PROGRESS → COMPLETED → VALID → ASSIMILATED

Tables created:
  - compute_jobs: Job definitions and state
  - compute_workers: Registered worker nodes
  - compute_results: Job outputs
  - compute_state_log: Full state transition audit trail

Run: uvicorn scripts.compute_coordinator:app --host 0.0.0.0 --port 8100
  or: python3 compute_coordinator.py
"""

import os
import sys
import json
import threading
import time
from contextlib import contextmanager
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Any, Iterator, Optional

import psycopg2
import psycopg2.errors
import psycopg2.extras
from fastapi import Depends, FastAPI, HTTPException, Request
from pydantic import BaseModel
from starlette.concurrency import run_in_threadpool

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import settings
from loguru import logger as log
from utils import coordinator_auth as coord_auth


async def coordinator_auth_guard(request: Request) -> None:
    """Sign-in check on every route (docs/security/compute-coordinator-auth.md).

    Returns at once while ``COMPUTE_COORDINATOR_AUTH_MODE`` is ``off`` (the
    default), so the coordinator behaves exactly as it did without it.
    """
    mode = auth_mode()
    if mode == coord_auth.MODE_OFF:
        return
    await check_request_auth(request, mode)


app = FastAPI(
    title="GRID Compute Coordinator",
    version="1.0.0",
    dependencies=[Depends(coordinator_auth_guard)],
)


# ── Enums ──────────────────────────────────────────────────────

class JobType(str, Enum):
    SIMULATION = "SIMULATION"
    BACKTEST = "BACKTEST"
    FEATURE_COMPUTE = "FEATURE_COMPUTE"
    HYPOTHESIS_TEST = "HYPOTHESIS_TEST"
    REGIME_DETECT = "REGIME_DETECT"
    LLM_INFERENCE = "LLM_INFERENCE"
    DATA_PULL = "DATA_PULL"
    HUMAN_LLM_QUERY = "HUMAN_LLM_QUERY"


class JobState(str, Enum):
    CREATED = "CREATED"
    QUEUED = "QUEUED"
    DISPATCHED = "DISPATCHED"
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"
    VALID = "VALID"
    ASSIMILATED = "ASSIMILATED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


VALID_TRANSITIONS = {
    JobState.CREATED: [JobState.QUEUED, JobState.CANCELLED],
    JobState.QUEUED: [JobState.DISPATCHED, JobState.CANCELLED],
    JobState.DISPATCHED: [JobState.IN_PROGRESS, JobState.QUEUED, JobState.FAILED],
    JobState.IN_PROGRESS: [JobState.COMPLETED, JobState.FAILED],
    JobState.COMPLETED: [JobState.VALID, JobState.FAILED],
    JobState.VALID: [JobState.ASSIMILATED],
    JobState.ASSIMILATED: [],
    JobState.FAILED: [JobState.QUEUED],
    JobState.CANCELLED: [],
}


# ── Models ─────────────────────────────────────────────────────

class JobCreate(BaseModel):
    job_type: JobType
    name: str
    description: str = ""
    params: dict = {}
    priority: int | dict[str, Any] = 5
    timeout_seconds: int = 3600
    requires_gpu: bool = False
    requires_ollama: bool = False
    tenant: Optional[str] = None
    labels: Optional[dict] = None
    workload: Optional[dict] = None
    yield_policy: Optional[dict] = None
    preemption: Optional[dict] = None
    kill_switch: Optional[dict] = None
    isolation: Optional[dict] = None
    audit: Optional[dict] = None


class WorkerRegister(BaseModel):
    hostname: str
    tailscale_ip: str
    cpu_cores: int = 1
    ram_gb: float = 1.0
    gpu_model: Optional[str] = None
    gpu_vram_gb: Optional[float] = None
    has_ollama: bool = False
    # Installed Ollama model names reported by the worker's probe. Older
    # workers omit the field and register with an empty list.
    ollama_models: list[str] = []
    has_docker: bool = False
    max_concurrent: int = 2


class JobResult(BaseModel):
    job_id: int
    worker_id: int
    output: dict = {}
    metrics: dict = {}
    error: Optional[str] = None
    #: The claim's ``dispatched_at``, see enforce_claim. Workers from before 2026-12-29 send none.
    claimed_at: Optional[datetime] = None


# ── Database ───────────────────────────────────────────────────

APPLICATION_NAME = "grid-coordinator"

# /stats is polled by compute_job_producer with a 15 s HTTP timeout; a scan that
# outlives the client only adds load, so cap the query at the same budget.
STATS_STATEMENT_TIMEOUT_MS = 15000
# Bound a hung connect too; /stats holds its single-flight lock while connecting.
DB_CONNECT_TIMEOUT_SECONDS = 10


def get_conn():
    return psycopg2.connect(
        host=settings.DB_HOST,
        port=settings.DB_PORT,
        dbname=settings.DB_NAME,
        user=settings.DB_USER,
        password=settings.DB_PASSWORD,
        application_name=APPLICATION_NAME,
        connect_timeout=DB_CONNECT_TIMEOUT_SECONDS,
    )


@contextmanager
def db_conn(autocommit: bool = False) -> Iterator[Any]:
    """Yield a connection that is rolled back on error and always closed.

    Without this, an exception (a statement_timeout cancel, an HTTPException
    from transition_job) skipped ``conn.close()``: the server session sat
    ``idle in transaction (aborted)`` until idle_in_transaction_session_timeout
    and the client socket leaked until garbage collection.
    """
    conn = get_conn()
    try:
        conn.autocommit = autocommit
        yield conn
    except BaseException:
        if not conn.autocommit:
            try:
                conn.rollback()
            except Exception as exc:
                log.warning("Coordinator rollback failed: {e}", e=exc)
        raise
    finally:
        conn.close()


def init_tables():
    with db_conn(autocommit=True) as conn:
        _create_tables(conn)
    log.info("Compute coordinator tables initialized")


def _create_tables(conn: Any) -> None:
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS compute_workers (
            id              SERIAL PRIMARY KEY,
            hostname        TEXT NOT NULL UNIQUE,
            tailscale_ip    TEXT NOT NULL,
            cpu_cores       INTEGER DEFAULT 1,
            ram_gb          DOUBLE PRECISION DEFAULT 1.0,
            gpu_model       TEXT,
            gpu_vram_gb     DOUBLE PRECISION,
            has_ollama      BOOLEAN DEFAULT FALSE,
            ollama_models   JSONB DEFAULT '[]'::jsonb,
            has_docker      BOOLEAN DEFAULT FALSE,
            max_concurrent  INTEGER DEFAULT 2,
            active_jobs     INTEGER DEFAULT 0,
            state           TEXT DEFAULT 'IDLE' CHECK (state IN ('IDLE','BUSY','OFFLINE')),
            last_heartbeat  TIMESTAMPTZ DEFAULT NOW(),
            registered_at   TIMESTAMPTZ DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS compute_jobs (
            id              SERIAL PRIMARY KEY,
            job_type        TEXT NOT NULL,
            name            TEXT NOT NULL,
            description     TEXT DEFAULT '',
            params          JSONB DEFAULT '{}',
            state           TEXT NOT NULL DEFAULT 'CREATED',
            priority        INTEGER DEFAULT 5,
            timeout_seconds INTEGER DEFAULT 3600,
            requires_gpu    BOOLEAN DEFAULT FALSE,
            requires_ollama BOOLEAN DEFAULT FALSE,
            assigned_worker INTEGER REFERENCES compute_workers(id),
            created_at      TIMESTAMPTZ DEFAULT NOW(),
            queued_at       TIMESTAMPTZ,
            dispatched_at   TIMESTAMPTZ,
            started_at      TIMESTAMPTZ,
            completed_at    TIMESTAMPTZ,
            error_message   TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_compute_jobs_state ON compute_jobs (state);
        CREATE INDEX IF NOT EXISTS idx_compute_jobs_type ON compute_jobs (job_type);
        CREATE INDEX IF NOT EXISTS idx_compute_jobs_worker ON compute_jobs (assigned_worker);

        CREATE TABLE IF NOT EXISTS compute_results (
            id          SERIAL PRIMARY KEY,
            job_id      INTEGER NOT NULL REFERENCES compute_jobs(id),
            worker_id   INTEGER NOT NULL REFERENCES compute_workers(id),
            output      JSONB DEFAULT '{}',
            metrics     JSONB DEFAULT '{}',
            error       TEXT,
            created_at  TIMESTAMPTZ DEFAULT NOW()
        );
        CREATE INDEX IF NOT EXISTS idx_compute_results_job ON compute_results (job_id);

        CREATE TABLE IF NOT EXISTS compute_state_log (
            id          BIGSERIAL PRIMARY KEY,
            job_id      INTEGER NOT NULL REFERENCES compute_jobs(id),
            from_state  TEXT,
            to_state    TEXT NOT NULL,
            reason      TEXT DEFAULT '',
            worker_id   INTEGER,
            logged_at   TIMESTAMPTZ DEFAULT NOW()
        );
        CREATE INDEX IF NOT EXISTS idx_compute_state_log_job ON compute_state_log (job_id);
    """)
    # Additive column for tables created before 2026-11-06. A constant default
    # makes ADD COLUMN catalog-only; lock_timeout bounds the wait behind a
    # claim holding a worker row so startup fails fast and systemd retries.
    # The ALTER runs only when the column is missing: ADD COLUMN IF NOT EXISTS
    # takes ACCESS EXCLUSIVE even when the column exists, and on 2026-11-07
    # the nightly pg_dump's ACCESS SHARE made every coordinator start time out
    # (crash loop 03:32-04:34Z, deploys failing at "Restart grid-coordinator").
    cur.execute(COMPUTE_WORKERS_HAS_OLLAMA_MODELS_SQL)
    if not cur.fetchone():
        cur.execute("SET lock_timeout = '5s'")
        cur.execute(COMPUTE_WORKERS_ADD_OLLAMA_MODELS_SQL)
        cur.execute("RESET lock_timeout")


COMPUTE_WORKERS_HAS_OLLAMA_MODELS_SQL = (
    "SELECT 1 FROM information_schema.columns "
    "WHERE table_schema = current_schema() AND table_name = 'compute_workers' "
    "AND column_name = 'ollama_models'"
)

COMPUTE_WORKERS_ADD_OLLAMA_MODELS_SQL = (
    "ALTER TABLE compute_workers "
    "ADD COLUMN IF NOT EXISTS ollama_models JSONB DEFAULT '[]'::jsonb"
)


# ── State Machine ──────────────────────────────────────────────

def transition_job(cur, job_id, new_state, reason="", worker_id=None):
    """Transition a job to a new state with validation."""
    cur.execute("SELECT state FROM compute_jobs WHERE id=%s FOR UPDATE", (job_id,))
    row = cur.fetchone()
    if not row:
        raise HTTPException(404, f"Job {job_id} not found")

    current = JobState(row["state"] if isinstance(row, dict) else row[0])
    target = JobState(new_state) if isinstance(new_state, str) else new_state

    if target not in VALID_TRANSITIONS.get(current, []):
        raise HTTPException(400, f"Invalid transition: {current} → {target}")

    # Update timestamp columns
    ts_col = {
        JobState.QUEUED: "queued_at",
        JobState.DISPATCHED: "dispatched_at",
        JobState.IN_PROGRESS: "started_at",
        JobState.COMPLETED: "completed_at",
        JobState.FAILED: "completed_at",
    }.get(target)

    # Pre-built queries keyed by validated column name — no f-string SQL
    _TS_QUERIES = {
        "queued_at": "UPDATE compute_jobs SET state=%s, queued_at=NOW() WHERE id=%s",
        "dispatched_at": "UPDATE compute_jobs SET state=%s, dispatched_at=NOW() WHERE id=%s",
        "started_at": "UPDATE compute_jobs SET state=%s, started_at=NOW() WHERE id=%s",
        "completed_at": "UPDATE compute_jobs SET state=%s, completed_at=NOW() WHERE id=%s",
    }
    if ts_col:
        query = _TS_QUERIES.get(ts_col)
        if query is None:
            raise ValueError(f"Invalid timestamp column: {ts_col}")
        cur.execute(query, (target.value, job_id))
    else:
        cur.execute("UPDATE compute_jobs SET state=%s WHERE id=%s", (target.value, job_id))

    if worker_id:
        cur.execute("UPDATE compute_jobs SET assigned_worker=%s WHERE id=%s", (worker_id, job_id))

    # Log transition
    cur.execute(
        "INSERT INTO compute_state_log (job_id,from_state,to_state,reason,worker_id) "
        "VALUES (%s,%s,%s,%s,%s)",
        (job_id, current.value, target.value, reason, worker_id),
    )


def worker_state_for_active_jobs(active_jobs: int) -> str:
    """Return the coordinator-visible worker state for an active job count."""
    return "BUSY" if active_jobs > 0 else "IDLE"


def worker_heartbeat_update_sql() -> str:
    return (
        "UPDATE compute_workers SET last_heartbeat=NOW(), "
        "state=CASE WHEN active_jobs > 0 THEN 'BUSY' ELSE 'IDLE' END "
        "WHERE id=%s"
    )


def worker_heartbeat_with_active_jobs_update_sql() -> str:
    return (
        "UPDATE compute_workers SET active_jobs=GREATEST(%s,0), last_heartbeat=NOW(), "
        "state=CASE WHEN GREATEST(%s,0) > 0 THEN 'BUSY' ELSE 'IDLE' END "
        "WHERE id=%s"
    )


def worker_claim_update_sql() -> str:
    return (
        "UPDATE compute_workers SET active_jobs=active_jobs+1, "
        "state='BUSY', last_heartbeat=NOW() WHERE id=%s"
    )


def worker_complete_update_sql() -> str:
    return (
        "UPDATE compute_workers SET active_jobs=GREATEST(active_jobs-1,0), "
        "state=CASE WHEN GREATEST(active_jobs-1,0) > 0 THEN 'BUSY' ELSE 'IDLE' END, "
        "last_heartbeat=NOW() WHERE id=%s"
    )


def clear_job_error_sql() -> str:
    return "UPDATE compute_jobs SET error_message=NULL WHERE id=%s"


BOOGERBOTS_ALLOWED_PRIORITY_CLASSES = {"boogerbots-low", "boogerbots-background"}
BOOGERBOTS_ALLOWED_WORKLOAD_TYPES = {
    "tts",
    "render",
    "video",
    "lora_training",
    "whisper_qc",
    "eval",
}
BOOGERBOTS_GPU_WORKLOADS = {"render", "video", "lora_training", "whisper_qc"}
BOOGERBOTS_REQUIRED_AUDIT_EVENTS = {
    "submitted",
    "leased",
    "yielded_or_preempted",
    "completed_or_failed",
}
BOOGERBOTS_PRIORITY_CEILING = 30

# Tenant order, inverted 2026-09-10 on the operator's call ("flip it around,
# ocmri defers"; "ocmri is lowest priority for now").
#
# Claims are served `ORDER BY priority DESC`, so a higher number wins. Until
# today OCMRI sat on a floor of 31, above the 0-30 Boogerbots band, and every
# Boogerbots job had to declare that it yielded to OCMRI. Now OCMRI is capped
# at 0 — the bottom of the scale — and the Boogerbots band starts at 1, so any
# GRID or Boogerbots work outranks it.
#
# `COMPUTE_YIELD_TO_OCMRI=true` in the environment restores the old order
# without a code change, which is what "for now" buys.
OCMRI_PRIORITY_CEILING = 0
BOOGERBOTS_PRIORITY_FLOOR = OCMRI_PRIORITY_CEILING + 1
#: Legacy floor, only meaningful when yielding to OCMRI is re-enabled.
OCMRI_PRIORITY_FLOOR = BOOGERBOTS_PRIORITY_CEILING + 1


def yields_to_ocmri() -> bool:
    """True when the deprecated OCMRI-wins tenant order is re-enabled."""
    return bool(getattr(settings, "COMPUTE_YIELD_TO_OCMRI", False))
KILL_SWITCH_TRUTHY_VALUES = {"1", "true", "yes", "on", "active", "stop"}
KILL_SWITCH_FALSEY_VALUES = {"", "0", "false", "no", "off", "inactive"}


def _is_mapping(value: Any) -> bool:
    return isinstance(value, dict)


def _string_list(value: Any) -> list[str]:
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, str)]


def _priority_value(payload: dict[str, Any]) -> int | None:
    priority = payload.get("priority")
    if isinstance(priority, int):
        return priority
    if _is_mapping(priority) and isinstance(priority.get("value"), int):
        return int(priority["value"])
    return None


def db_priority_value(priority: int | dict[str, Any]) -> int:
    """Return an integer DB priority for non-Boogerbots live jobs."""

    if isinstance(priority, int):
        return priority
    if _is_mapping(priority) and isinstance(priority.get("value"), int):
        raise HTTPException(
            400,
            "object priority is reserved for Boogerbots /jobs/dry-run until "
            "live submission is explicitly enabled",
        )
    raise HTTPException(400, "priority must be an integer")


def _env_tripwire_active(env_name: str) -> bool:
    value = os.environ.get(env_name)
    if value is None:
        return False
    normalized = value.strip().lower()
    if normalized in KILL_SWITCH_FALSEY_VALUES:
        return False
    return normalized in KILL_SWITCH_TRUTHY_VALUES or bool(normalized)


def boogerbots_kill_switch_state(payload: dict[str, Any]) -> dict[str, Any]:
    """Inspect the declared Boogerbots kill switch without mutating work."""

    kill_switch = payload.get("kill_switch")
    if not _is_mapping(kill_switch):
        return {
            "configured": False,
            "active": False,
            "tripwires": [],
            "would_accept_new_work": False,
            "would_release_leases": False,
        }

    tripwires: list[dict[str, Any]] = []

    path = kill_switch.get("path")
    if isinstance(path, str) and path:
        active = Path(path).exists()
        tripwires.append({"type": "path", "value": path, "active": active})

    env_name = kill_switch.get("env")
    if isinstance(env_name, str) and env_name:
        active = _env_tripwire_active(env_name)
        tripwires.append({"type": "env", "value": env_name, "active": active})

    endpoint = kill_switch.get("endpoint")
    if isinstance(endpoint, str) and endpoint:
        # The coordinator does not call arbitrary endpoints from validation.
        # Path/env tripwires are the supported live proof mechanism.
        tripwires.append({
            "type": "endpoint",
            "value": endpoint,
            "active": False,
            "checked": False,
        })

    active = any(bool(tripwire.get("active")) for tripwire in tripwires)
    action_ok = kill_switch.get("action") == "stop_new_work_and_release_leases"
    return {
        "configured": bool(tripwires) and action_ok,
        "active": active,
        "tripwires": tripwires,
        "action": kill_switch.get("action"),
        "would_accept_new_work": not active,
        "would_release_leases": active and action_ok,
    }


def boogerbots_scheduler_proof(payload: dict[str, Any]) -> dict[str, Any]:
    priority_value = _priority_value(payload)
    yield_policy = payload.get("yield_policy")
    yield_targets = (
        set(_string_list(yield_policy.get("yield_to")))
        if _is_mapping(yield_policy)
        else set()
    )
    preemption = payload.get("preemption")
    preemption_enabled = _is_mapping(preemption) and preemption.get("enabled") is True
    legacy = yields_to_ocmri()
    floor = 0 if legacy else BOOGERBOTS_PRIORITY_FLOOR
    priority_in_range = (
        isinstance(priority_value, int)
        and floor <= priority_value <= BOOGERBOTS_PRIORITY_CEILING
    )
    # Legacy order: OCMRI outranks Boogerbots, which must declare the yield.
    ocmri_priority_wins = (
        priority_in_range
        and "ocmri" in yield_targets
        and preemption_enabled
        and priority_value < OCMRI_PRIORITY_FLOOR
    )
    # Current order: OCMRI is capped at the bottom, so Boogerbots outranks it
    # on priority alone — no yield declaration required.
    ocmri_defers = priority_in_range and priority_value > OCMRI_PRIORITY_CEILING
    claim_order = (
        [
            {"tenant": "ocmri", "priority": OCMRI_PRIORITY_FLOOR},
            {"tenant": "boogerbots", "priority": priority_value},
        ]
        if legacy
        else [
            {"tenant": "boogerbots", "priority": priority_value},
            {"tenant": "ocmri", "priority": OCMRI_PRIORITY_CEILING},
        ]
    )
    return {
        "boogerbots_priority_value": priority_value,
        "boogerbots_priority_ceiling": BOOGERBOTS_PRIORITY_CEILING,
        "boogerbots_priority_floor": floor,
        "ocmri_priority_floor": OCMRI_PRIORITY_FLOOR,
        "ocmri_priority_ceiling": OCMRI_PRIORITY_CEILING,
        "ocmri_priority_wins": ocmri_priority_wins,
        "ocmri_defers": ocmri_defers,
        "yields_to_ocmri": legacy,
        "yield_to_ocmri": "ocmri" in yield_targets,
        "preemption_enabled": preemption_enabled,
        "claim_order_proof": claim_order,
    }


def boogerbots_audit_sink_proof(payload: dict[str, Any]) -> dict[str, Any]:
    audit = payload.get("audit")
    if not _is_mapping(audit):
        return {
            "log_sink": "",
            "separate_from_ocmri_sentry": False,
            "required_events_present": False,
            "missing_events": sorted(BOOGERBOTS_REQUIRED_AUDIT_EVENTS),
            "would_record_events": [],
        }

    log_sink = str(audit.get("log_sink", ""))
    events = set(_string_list(audit.get("events")))
    missing_events = BOOGERBOTS_REQUIRED_AUDIT_EVENTS - events
    separate = bool(log_sink) and "ocmri" not in log_sink.lower() and "sentry" not in log_sink.lower()
    return {
        "log_sink": log_sink,
        "separate_from_ocmri_sentry": separate,
        "required_events_present": not missing_events,
        "missing_events": sorted(missing_events),
        "would_record_events": sorted(BOOGERBOTS_REQUIRED_AUDIT_EVENTS),
        "correlation_id": audit.get("correlation_id"),
    }


def boogerbots_w1_proof(payload: dict[str, Any]) -> dict[str, Any]:
    """Return non-mutating W1 scheduling, kill switch, and audit evidence."""

    scheduler = boogerbots_scheduler_proof(payload)
    kill_switch = boogerbots_kill_switch_state(payload)
    audit = boogerbots_audit_sink_proof(payload)
    ready = (
        (scheduler["ocmri_priority_wins"] if yields_to_ocmri()
         else scheduler["ocmri_defers"])
        and kill_switch["configured"]
        and audit["separate_from_ocmri_sentry"]
        and audit["required_events_present"]
    )
    return {
        "ready": ready,
        "non_mutating": True,
        "scheduler": scheduler,
        "kill_switch": kill_switch,
        "audit": audit,
    }


def boogerbots_contract_errors(payload: dict[str, Any]) -> list[str]:
    """Validate the Storymill Boogerbots W1 contract without touching the DB."""

    errors: list[str] = []

    if payload.get("tenant") != "boogerbots":
        errors.append("tenant must be 'boogerbots'")

    labels = payload.get("labels")
    if not _is_mapping(labels):
        errors.append("labels must be an object")
    else:
        if labels.get("owner") != "boogerbots":
            errors.append("labels.owner must be 'boogerbots'")
        if labels.get("repo") != "3pacs/storymill":
            errors.append("labels.repo must be '3pacs/storymill'")

    workload = payload.get("workload")
    workload_type = workload.get("type") if _is_mapping(workload) else None
    if workload_type not in BOOGERBOTS_ALLOWED_WORKLOAD_TYPES:
        errors.append(
            "workload.type must be one of "
            f"{sorted(BOOGERBOTS_ALLOWED_WORKLOAD_TYPES)}"
        )

    priority = payload.get("priority")
    if not _is_mapping(priority):
        errors.append("priority must be an object")
    else:
        priority_class = priority.get("class")
        priority_value = priority.get("value")
        if priority_class not in BOOGERBOTS_ALLOWED_PRIORITY_CLASSES:
            errors.append(
                "priority.class must be 'boogerbots-low' or "
                "'boogerbots-background'"
            )
        band_floor = 0 if yields_to_ocmri() else BOOGERBOTS_PRIORITY_FLOOR
        if (
            not isinstance(priority_value, int)
            or priority_value < band_floor
            or priority_value > BOOGERBOTS_PRIORITY_CEILING
        ):
            errors.append(
                "priority.value must be an integer from "
                f"{band_floor} through {BOOGERBOTS_PRIORITY_CEILING}"
            )

    resources = payload.get("resources")
    resources = resources if _is_mapping(resources) else {}
    gpu = resources.get("gpu", {})
    if workload_type in BOOGERBOTS_GPU_WORKLOADS:
        if not _is_mapping(gpu):
            errors.append("resources.gpu must be an object for GPU workloads")
        elif gpu.get("required") is not True:
            errors.append("GPU workloads must set resources.gpu.required=true")
        if workload_type == "lora_training" and resources.get("off_hours_only") is not True:
            errors.append("lora_training jobs must set resources.off_hours_only=true")

    yield_policy = payload.get("yield_policy")
    if not _is_mapping(yield_policy):
        errors.append("yield_policy must be an object")
    else:
        if yields_to_ocmri() and "ocmri" not in set(
            _string_list(yield_policy.get("yield_to"))
        ):
            errors.append("yield_policy.yield_to must include 'ocmri'")
        check_interval = yield_policy.get("check_interval_seconds")
        if not isinstance(check_interval, int) or check_interval < 5 or check_interval > 60:
            errors.append("yield_policy.check_interval_seconds must be between 5 and 60")
        if (
            workload_type in BOOGERBOTS_GPU_WORKLOADS
            and yield_policy.get("idle_window_required") is not True
        ):
            errors.append("GPU workloads must set yield_policy.idle_window_required=true")
        on_demand = yield_policy.get("on_ocmri_demand")
        allowed_on_demand = {
            "checkpoint_and_exit",
            "exit_without_start",
            "pause_and_resume",
        }
        # Only required while Boogerbots yields; if declared anyway it must
        # still name a supported action.
        if (yields_to_ocmri() or on_demand is not None) and (
            on_demand not in allowed_on_demand
        ):
            errors.append("yield_policy.on_ocmri_demand has an unsupported action")

    preemption = payload.get("preemption")
    if not _is_mapping(preemption):
        errors.append("preemption must be an object")
    else:
        if preemption.get("enabled") is not True:
            errors.append("preemption.enabled must be true")
        max_yield = preemption.get("max_seconds_to_yield")
        if not isinstance(max_yield, int) or max_yield < 1 or max_yield > 120:
            errors.append("preemption.max_seconds_to_yield must be between 1 and 120")
        if workload_type in {"lora_training", "video"} and not preemption.get(
            "checkpoint_path"
        ):
            errors.append(
                "lora_training and video jobs must declare "
                "preemption.checkpoint_path"
            )

    kill_switch = payload.get("kill_switch")
    if not _is_mapping(kill_switch):
        errors.append("kill_switch must be an object")
    else:
        has_tripwire = any(kill_switch.get(key) for key in ("path", "env", "endpoint"))
        if not has_tripwire:
            errors.append("kill_switch must declare path, env, or endpoint")
        if kill_switch.get("action") != "stop_new_work_and_release_leases":
            errors.append(
                "kill_switch.action must be "
                "'stop_new_work_and_release_leases'"
            )

    isolation = payload.get("isolation")
    if not _is_mapping(isolation):
        errors.append("isolation must be an object")
    else:
        if isolation.get("vm_user") != "boogerbots":
            errors.append("isolation.vm_user must be 'boogerbots'")
        if isolation.get("no_sudo") is not True:
            errors.append("isolation.no_sudo must be true")
        if isolation.get("phi_network_blocked") is not True:
            errors.append("isolation.phi_network_blocked must be true")
        if isolation.get("separate_log_sink") is not True:
            errors.append("isolation.separate_log_sink must be true")

    audit = payload.get("audit")
    if not _is_mapping(audit):
        errors.append("audit must be an object")
    else:
        log_sink = str(audit.get("log_sink", ""))
        if not log_sink:
            errors.append("audit.log_sink is required")
        if "ocmri" in log_sink.lower() or "sentry" in log_sink.lower():
            errors.append("audit.log_sink must be separate from OCMRI/Sentry")
        events = set(_string_list(audit.get("events")))
        missing_events = BOOGERBOTS_REQUIRED_AUDIT_EVENTS - events
        if missing_events:
            errors.append(f"audit.events missing {sorted(missing_events)}")
        if not audit.get("correlation_id"):
            errors.append("audit.correlation_id is required")

    return errors


# ── Sign-in (off by default) ───────────────────────────────────
#
# Design, threat model and rollout: docs/security/compute-coordinator-auth.md.
# The verdict comes from utils/coordinator_auth.py; this section applies the
# mode: off = no checks, report = log and count, refuse nothing, enforce =
# refuse. The counts are served at GET /auth/report so the operator can see
# which callers still send unsigned requests before switching to enforce.

def auth_mode() -> str:
    """Configured mode. An unrecognised value counts as enforce (fail closed)."""
    raw = str(getattr(settings, "COMPUTE_COORDINATOR_AUTH_MODE", "") or "off").strip().lower()
    if raw in coord_auth.MODES:
        return raw
    _auth_report.warn_once(
        ("bad-mode", raw),
        "COMPUTE_COORDINATOR_AUTH_MODE={m!r} is not off/report/enforce; enforcing",
        m=raw,
    )
    return coord_auth.MODE_ENFORCE


class _MissingKeyring:
    def load(self) -> tuple[None, str]:
        return None, "COMPUTE_COORDINATOR_KEYRING is not set"


_auth_lock = threading.Lock()
_auth_verifier: Optional[coord_auth.Verifier] = None


def auth_verifier() -> coord_auth.Verifier:
    """The process's verifier, built from settings on first use."""
    global _auth_verifier
    with _auth_lock:
        if _auth_verifier is None:
            path = str(getattr(settings, "COMPUTE_COORDINATOR_KEYRING", "") or "").strip()
            keyring = coord_auth.KeyringFile(path) if path else _MissingKeyring()
            networks = coord_auth.parse_networks(str(
                getattr(settings, "COMPUTE_COORDINATOR_ALLOWED_NETWORKS", "")
                or coord_auth.DEFAULT_ALLOWED_NETWORKS
            ))
            _auth_verifier = coord_auth.Verifier(
                keyring.load,
                allowed_networks=networks,
                max_skew_seconds=int(getattr(
                    settings, "COMPUTE_COORDINATOR_MAX_SKEW_SECONDS",
                    coord_auth.DEFAULT_MAX_SKEW_SECONDS,
                ) or coord_auth.DEFAULT_MAX_SKEW_SECONDS),
            )
        return _auth_verifier


def reset_auth_state() -> None:
    """Forget the verifier and counts (tests; settings changes need a restart)."""
    global _auth_verifier, _auth_report
    with _auth_lock:
        _auth_verifier = None
    _auth_report = _AuthReport()


class _AuthReport:
    """Counts of sign-in outcomes, and throttled log lines for failures."""

    LOG_EVERY_SECONDS = 600.0
    MAX_ENTRIES = 5000

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.since = datetime.utcnow().isoformat()
        self.counts: dict[tuple[str, ...], int] = {}
        self.last_logged: dict[tuple[str, ...], float] = {}

    def warn_once(self, key: tuple[str, ...], message: str, **fields: Any) -> None:
        now = time.monotonic()
        with self.lock:
            last = self.last_logged.get(key)
            if last is not None and now - last < self.LOG_EVERY_SECONDS:
                return
            self.last_logged[key] = now
        log.warning(message, **fields)

    def record(self, mode: str, decision: coord_auth.Decision,
               route: tuple[str, str], client_host: Optional[str]) -> None:
        if decision.ok:
            outcome = "allowed"
        else:
            outcome = "refused" if mode == coord_auth.MODE_ENFORCE else "would_refuse"
        key_id = decision.principal.key_id if decision.principal else "-"
        entry = (outcome, decision.reason, key_id, str(client_host or "-"), route[0], route[1])
        with self.lock:
            if entry not in self.counts and len(self.counts) >= self.MAX_ENTRIES:
                entry = (outcome, decision.reason, "(other)", "(other)", "-", "-")
            self.counts[entry] = self.counts.get(entry, 0) + 1
        if not decision.ok:
            self.warn_once(
                entry,
                "Coordinator sign-in {o}: {r} ({m} {p}, key={k}, from={h})",
                o=outcome, r=decision.reason, m=route[0], p=route[1], k=key_id, h=client_host,
            )

    def snapshot(self) -> list[dict[str, Any]]:
        with self.lock:
            items = sorted(self.counts.items())
        fields = ("outcome", "reason", "key_id", "source", "method", "route")
        return [{**dict(zip(fields, key)), "count": count} for key, count in items]


_auth_report = _AuthReport()


def request_target(scope: dict[str, Any]) -> str:
    """Path and query exactly as the client sent them (what the client signed)."""
    raw_path = scope.get("raw_path")
    path = raw_path.decode("latin-1") if isinstance(raw_path, (bytes, bytearray)) else scope.get("path", "/")
    query = scope.get("query_string") or b""
    if isinstance(query, (bytes, bytearray)):
        query = query.decode("latin-1")
    return f"{path}?{query}" if query else path


def _worker_binding_check(principal: coord_auth.Principal, route: tuple[str, str],
                          path_params: dict[str, Any], query: dict[str, Any],
                          body: bytes) -> Optional[coord_auth.Decision]:
    try:
        payload = json.loads(body) if body else {}
    except ValueError:
        payload = {}
    try:
        with db_conn(autocommit=True) as conn:
            cur = conn.cursor()

            def worker_hostname(worker_id: int) -> Optional[str]:
                cur.execute("SELECT hostname FROM compute_workers WHERE id=%s", (worker_id,))
                row = cur.fetchone()
                return row[0] if row else None

            def job_worker(job_id: int) -> tuple[bool, Optional[int]]:
                cur.execute("SELECT assigned_worker FROM compute_jobs WHERE id=%s", (job_id,))
                row = cur.fetchone()
                return (True, row[0]) if row else (False, None)

            reason = coord_auth.worker_binding_error(
                principal, route, path_params=path_params, query=query, body=payload,
                worker_hostname=worker_hostname, job_worker=job_worker,
            )
    except psycopg2.Error as exc:
        return coord_auth.Decision(False, 503, f"worker check unavailable: {type(exc).__name__}", principal)
    if reason:
        return coord_auth.Decision(False, 403, reason, principal)
    return None


JOB_OWNER_LOCK_SQL = "SELECT assigned_worker FROM compute_jobs WHERE id=%s FOR UPDATE"


def enforce_job_owner(cur: Any, job_id: int, worker_id: int, route: tuple[str, str]) -> None:
    """With sign-in on, the job must still be this worker's, under the row lock.

    The guard's binding check runs before the endpoint, in its own short
    transaction. Between the two, the reaper can requeue the job and another
    worker can claim it. This repeats the check inside the endpoint's
    transaction, after ``SELECT ... FOR UPDATE``, so a stale start or result
    is refused (409) instead of moving or overwriting the new claim. ``off``
    skips it, so the endpoint behaves as it did before sign-in existed.
    ``report`` counts a mismatch and lets it through.
    """
    mode = auth_mode()
    if mode == coord_auth.MODE_OFF:
        return
    cur.execute(JOB_OWNER_LOCK_SQL, (job_id,))
    row = cur.fetchone()
    if row is None:
        return  # transition_job reports the missing job (404)
    assigned = row["assigned_worker"] if isinstance(row, dict) else row[0]
    if assigned == worker_id:
        return
    decision = coord_auth.Decision(False, 409, "job is no longer assigned to this worker")
    _auth_report.record(mode, decision, route, None)
    if mode == coord_auth.MODE_ENFORCE:
        raise HTTPException(409, decision.reason)


CLAIM_LOCK_SQL = "SELECT assigned_worker, dispatched_at FROM compute_jobs WHERE id=%s FOR UPDATE"


def enforce_claim(cur: Any, job_id: int, worker_id: int, claimed_at: datetime | None) -> None:
    """A start or result that names its claim must match the job's current one (409).

    ``dispatched_at`` is stamped at every claim, so with the worker it names one claim. A job that
    was requeued and claimed again, also by the same worker, refuses the earlier claim's calls
    instead of moving or finishing the new one. Checked under the row lock the transition uses, in
    every sign-in mode. A caller that sends no ``claimed_at`` is not checked, as before.
    """
    if claimed_at is None:
        return
    cur.execute(CLAIM_LOCK_SQL, (job_id,))
    row = cur.fetchone()
    if row is None:
        return  # transition_job reports the missing job (404)
    if tuple(row) != (worker_id, claimed_at):
        raise HTTPException(409, "job was claimed again or requeued since this claim")


async def check_request_auth(request: Request, mode: str) -> None:
    route_obj = request.scope.get("route")
    template = getattr(route_obj, "path", None) or request.url.path
    route = (request.method.upper(), template)
    body = await request.body()
    client_host = request.client.host if request.client else None
    decision = auth_verifier().verify(
        request.method, route, request_target(request.scope), body, request.headers, client_host,
    )
    if decision.ok and decision.principal is not None and route in coord_auth.WORKER_BOUND_ROUTES:
        refused = await run_in_threadpool(
            _worker_binding_check, decision.principal, route,
            dict(request.path_params), dict(request.query_params), body,
        )
        if refused is not None:
            decision = refused
    _auth_report.record(mode, decision, route, client_host)
    if not decision.ok and mode == coord_auth.MODE_ENFORCE:
        raise HTTPException(decision.status, decision.reason)


# ── Endpoints ──────────────────────────────────────────────────

@app.on_event("startup")
async def startup():
    init_tables()


@app.get("/health")
async def health():
    return {"status": "ok", "service": "compute_coordinator", "timestamp": datetime.utcnow().isoformat()}


@app.get("/auth/report")
def auth_report() -> dict[str, Any]:
    """Sign-in outcomes since start: who signs, who would be refused, and why."""
    return {"mode": auth_mode(), "since": _auth_report.since, "entries": _auth_report.snapshot()}


def worker_register_upsert_sql() -> str:
    """Upsert a worker row; re-registering always clears OFFLINE to IDLE.

    ``registered_at`` is restamped on every registration: a worker registers
    once per process start, so it marks when the current process began and
    lets compute_job_reaper requeue jobs claimed by the process before it
    (W2-7: restarted workers left jobs IN_PROGRESS forever).
    """
    return (
        "INSERT INTO compute_workers (hostname,tailscale_ip,cpu_cores,ram_gb,gpu_model,"
        "gpu_vram_gb,has_ollama,ollama_models,has_docker,max_concurrent) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s,%s) "
        "ON CONFLICT (hostname) DO UPDATE SET tailscale_ip=EXCLUDED.tailscale_ip, "
        "cpu_cores=EXCLUDED.cpu_cores, ram_gb=EXCLUDED.ram_gb, gpu_model=EXCLUDED.gpu_model, "
        "gpu_vram_gb=EXCLUDED.gpu_vram_gb, has_ollama=EXCLUDED.has_ollama, "
        "ollama_models=EXCLUDED.ollama_models, "
        "has_docker=EXCLUDED.has_docker, max_concurrent=EXCLUDED.max_concurrent, "
        "active_jobs=0, last_heartbeat=NOW(), registered_at=NOW(), state='IDLE' "
        "RETURNING *"
    )


@app.post("/workers/register")
def register_worker(w: WorkerRegister):
    with db_conn(autocommit=True) as conn:
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute(
            worker_register_upsert_sql(),
            (w.hostname, w.tailscale_ip, w.cpu_cores, w.ram_gb, w.gpu_model,
             w.gpu_vram_gb, w.has_ollama, json.dumps(list(w.ollama_models)),
             w.has_docker, w.max_concurrent),
        )
        worker = dict(cur.fetchone())
    log.info("Worker registered: {h} ({ip}) ollama={o} models={m}", h=w.hostname,
             ip=w.tailscale_ip, o=w.has_ollama, m=len(w.ollama_models))
    return worker


@app.get("/workers")
def list_workers():
    with db_conn() as conn:
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("SELECT * FROM compute_workers ORDER BY id")
        return [dict(r) for r in cur.fetchall()]


@app.post("/workers/{worker_id}/heartbeat")
def worker_heartbeat(worker_id: int, active_jobs: Optional[int] = None):
    with db_conn(autocommit=True) as conn:
        cur = conn.cursor()
        if active_jobs is None:
            cur.execute(worker_heartbeat_update_sql(), (worker_id,))
        else:
            cur.execute(worker_heartbeat_with_active_jobs_update_sql(), (active_jobs, active_jobs, worker_id))
    return {"status": "ok"}


@app.post("/jobs")
def create_job(job: JobCreate):
    # Plain ``def`` so FastAPI runs it in the threadpool: the blocking psycopg2
    # calls below used to run on the event loop and stall every other request
    # whenever the database was slow.
    if job.tenant == "boogerbots":
        raise HTTPException(
            400,
            "Boogerbots contract payloads must pass /jobs/dry-run before live "
            "submission is enabled",
        )
    db_priority = db_priority_value(job.priority)
    with db_conn(autocommit=True) as conn:
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute(
            "INSERT INTO compute_jobs (job_type,name,description,params,priority,"
            "timeout_seconds,requires_gpu,requires_ollama,state) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'CREATED') RETURNING *",
            (job.job_type.value, job.name, job.description, json.dumps(job.params),
             db_priority, job.timeout_seconds, job.requires_gpu, job.requires_ollama),
        )
        created = dict(cur.fetchone())

        # Auto-queue
        transition_job(cur, created["id"], JobState.QUEUED, "auto-queued on creation")
        cur.execute("SELECT * FROM compute_jobs WHERE id=%s", (created["id"],))
        result = dict(cur.fetchone())
    log.info("Job created: #{id} {name} ({type})", id=result["id"], name=job.name, type=job.job_type.value)
    return result


@app.post("/jobs/dry-run")
async def dry_run_job(payload: dict):
    """Validate a proposed job without writing compute_jobs or claiming work."""

    errors = boogerbots_contract_errors(payload)
    w1_proof = boogerbots_w1_proof(payload)
    return {
        "status": "accepted" if not errors else "rejected",
        "dry_run": True,
        "would_enqueue": False,
        "would_accept_new_work": not errors and w1_proof["kill_switch"]["would_accept_new_work"],
        "would_release_leases": w1_proof["kill_switch"]["would_release_leases"],
        "mutating_actions_performed": [],
        "tenant": payload.get("tenant"),
        "errors": errors,
        "w1_proof": w1_proof,
    }


@app.get("/jobs")
def list_jobs(state: Optional[str] = None, job_type: Optional[str] = None, limit: int = 50):
    query = "SELECT * FROM compute_jobs WHERE TRUE"
    params = []
    if state:
        query += " AND state=%s"
        params.append(state)
    if job_type:
        query += " AND job_type=%s"
        params.append(job_type)
    query += " ORDER BY priority DESC, created_at ASC LIMIT %s"
    params.append(limit)
    with db_conn() as conn:
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute(query, params)
        return [dict(r) for r in cur.fetchall()]


@app.get("/jobs/{job_id}")
def get_job(job_id: int):
    with db_conn() as conn:
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("SELECT * FROM compute_jobs WHERE id=%s", (job_id,))
        row = cur.fetchone()
    if not row:
        raise HTTPException(404, "Job not found")
    return dict(row)


@app.get("/metadata/compute-inputs")
def compute_inputs(model_limit: int = 16, feature_limit: int = 20):
    """Return coordinator-DB-valid IDs for external job producers."""
    with db_conn() as conn:
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute(
            "SELECT id FROM model_registry "
            "WHERE feature_set IS NOT NULL AND cardinality(feature_set) > 0 "
            "ORDER BY id LIMIT %s",
            (model_limit,),
        )
        model_ids = [int(row["id"]) for row in cur.fetchall()]
        cur.execute(
            "SELECT id FROM feature_registry "
            "WHERE model_eligible=TRUE ORDER BY id LIMIT %s",
            (feature_limit,),
        )
        feature_ids = [int(row["id"]) for row in cur.fetchall()]
    return {"model_ids": model_ids, "feature_ids": feature_ids}


CANCEL_REASON_MAX_CHARS = 500


def cancel_reason(reason: str | None) -> str:
    """Audit text for compute_state_log; operators may say why they cancelled."""
    text = (reason or "").strip()[:CANCEL_REASON_MAX_CHARS]
    return f"cancelled by operator: {text}" if text else "cancelled by operator"


@app.post("/jobs/{job_id}/cancel")
def cancel_job(job_id: int, reason: str | None = None):
    with db_conn(autocommit=True) as conn:
        transition_job(conn.cursor(), job_id, JobState.CANCELLED, cancel_reason(reason))
    return {"status": "cancelled", "job_id": job_id}


@app.post("/jobs/claim")
def claim_job(
    worker_id: int,
    gpu_available: bool = False,
    ollama_available: bool = False,
    job_type: Optional[str] = None,
    exclude_types: Optional[str] = None,
):
    """Worker claims the next available job matching its capabilities.

    Args:
        job_type: Only claim jobs of this type (e.g. HUMAN_LLM_QUERY).
        exclude_types: Comma-separated job types to skip (e.g. HUMAN_LLM_QUERY).
    """
    with db_conn() as conn:
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute(
            "SELECT active_jobs,max_concurrent FROM compute_workers WHERE id=%s FOR UPDATE",
            (worker_id,),
        )
        worker = cur.fetchone()
        if not worker:
            raise HTTPException(404, f"Worker {worker_id} not found")

        max_concurrent = max(int(worker["max_concurrent"] or 1), 1)
        if int(worker["active_jobs"] or 0) >= max_concurrent:
            cur.execute(worker_heartbeat_update_sql(), (worker_id,))
            conn.commit()
            return {"status": "no_capacity"}

        # Find best matching job
        query = "SELECT id FROM compute_jobs WHERE state='QUEUED'"
        conditions = []
        params_list = []
        if not gpu_available:
            conditions.append("requires_gpu = FALSE")
        if not ollama_available:
            conditions.append("requires_ollama = FALSE")
        if job_type:
            conditions.append("job_type = %s")
            params_list.append(job_type)
        if exclude_types:
            for et in exclude_types.split(","):
                et = et.strip()
                if et:
                    conditions.append("job_type != %s")
                    params_list.append(et)
        if conditions:
            query += " AND " + " AND ".join(conditions)
        query += " ORDER BY priority DESC, created_at ASC LIMIT 1 FOR UPDATE SKIP LOCKED"

        cur.execute(query, params_list if params_list else None)
        row = cur.fetchone()

        if not row:
            cur.execute(worker_heartbeat_update_sql(), (worker_id,))
            conn.commit()
            return {"status": "no_jobs"}

        job_id = row["id"]
        transition_job(cur, job_id, JobState.DISPATCHED, f"claimed by worker {worker_id}", worker_id)
        cur.execute(clear_job_error_sql(), (job_id,))

        # Update worker active count and heartbeat in the same transaction as the claim.
        cur.execute(worker_claim_update_sql(), (worker_id,))

        cur.execute("SELECT * FROM compute_jobs WHERE id=%s", (job_id,))
        job = dict(cur.fetchone())
        conn.commit()
        log.info("Job #{id} claimed by worker {w}", id=job_id, w=worker_id)
        return job


@app.post("/jobs/{job_id}/start")
def start_job(job_id: int, worker_id: int, claimed_at: Optional[datetime] = None):
    # One transaction, so the owner check's row lock holds until the
    # transition commits (in autocommit each statement released it).
    with db_conn() as conn:
        cur = conn.cursor()
        enforce_job_owner(cur, job_id, worker_id, coord_auth.START_ROUTE)
        enforce_claim(cur, job_id, worker_id, claimed_at)
        transition_job(cur, job_id, JobState.IN_PROGRESS, "worker started execution", worker_id)
        cur.execute(worker_heartbeat_update_sql(), (worker_id,))
        conn.commit()
    return {"status": "started", "job_id": job_id}


def completion_already_recorded(cur, job_id: int) -> str | None:
    """Return the job's terminal state when a result row already exists.

    Workers retry ``/complete`` after a slow first response; without this
    check the retry raised ``Invalid transition: COMPLETED -> COMPLETED``.
    """
    cur.execute("SELECT state FROM compute_jobs WHERE id=%s", (job_id,))
    row = cur.fetchone()
    if not row:
        return None
    state = row["state"] if isinstance(row, dict) else row[0]
    if state not in (JobState.COMPLETED.value, JobState.FAILED.value,
                     JobState.VALID.value, JobState.ASSIMILATED.value):
        return None
    cur.execute("SELECT 1 FROM compute_results WHERE job_id=%s LIMIT 1", (job_id,))
    return state if cur.fetchone() else None


@app.post("/jobs/{job_id}/complete")
def complete_job(job_id: int, result: JobResult):
    with db_conn() as conn:
        cur = conn.cursor()
        # Before the idempotent ack, so a worker whose job was re-claimed is
        # never told that the new owner's result is its own.
        enforce_job_owner(cur, job_id, result.worker_id, coord_auth.COMPLETE_ROUTE)
        enforce_claim(cur, job_id, result.worker_id, result.claimed_at)
        recorded = completion_already_recorded(cur, job_id)
        if recorded:
            conn.rollback()
            log.info("Job #{id} completion already recorded (state={s}) — idempotent ack",
                     id=job_id, s=recorded)
            return {"status": "already_recorded", "job_id": job_id, "state": recorded}

        try:
            if result.error:
                transition_job(cur, job_id, JobState.FAILED, result.error, result.worker_id)
                cur.execute("UPDATE compute_jobs SET error_message=%s WHERE id=%s", (result.error, job_id))
            else:
                transition_job(cur, job_id, JobState.COMPLETED, "worker reported completion", result.worker_id)
                cur.execute(clear_job_error_sql(), (job_id,))

            # Store result
            cur.execute(
                "INSERT INTO compute_results (job_id,worker_id,output,metrics,error) VALUES (%s,%s,%s,%s,%s)",
                (job_id, result.worker_id, json.dumps(result.output),
                 json.dumps(result.metrics), result.error),
            )
        except (psycopg2.Error, ValueError) as exc:
            # Only what can never succeed: a value PostgreSQL cannot hold (a NUL in a text), or one
            # over its limits (class 54). The worker records a failure on 422. Anything else, such
            # as a full disk, stays a 500, and the worker sends the result again.
            if (isinstance(exc, psycopg2.Error) and not isinstance(exc, psycopg2.DataError)
                    and not (exc.pgcode or "").startswith("54")):
                raise
            raise HTTPException(422, f"result cannot be stored: {type(exc).__name__}") from exc

        # Decrement worker active count and derive state atomically.
        cur.execute(worker_complete_update_sql(), (result.worker_id,))

        conn.commit()
        log.info("Job #{id} completed by worker {w}", id=job_id, w=result.worker_id)
        return {"status": "completed" if not result.error else "failed", "job_id": job_id}


@app.post("/jobs/{job_id}/validate")
def validate_job(job_id: int):
    with db_conn(autocommit=True) as conn:
        transition_job(conn.cursor(), job_id, JobState.VALID, "validated by operator")
    return {"status": "valid", "job_id": job_id}


@app.post("/jobs/{job_id}/assimilate")
def assimilate_job(job_id: int):
    with db_conn(autocommit=True) as conn:
        transition_job(conn.cursor(), job_id, JobState.ASSIMILATED, "results assimilated into GRID")
    return {"status": "assimilated", "job_id": job_id}


ACTIVE_JOB_STATES = (
    JobState.CREATED.value,
    JobState.QUEUED.value,
    JobState.DISPATCHED.value,
    JobState.IN_PROGRESS.value,
)
STATS_CACHE_TTL_SECONDS = 30.0


class _StatsCache:
    """Single-flight, short-TTL cache for the full-table /stats aggregate.

    ``compute_jobs`` holds tens of millions of rows. Uncached, every poller
    started its own full scan; on a cold cache those scans overlapped and ran
    into statement_timeout together. Now at most one scan runs at a time,
    concurrent callers reuse its result, and a failed scan falls back to the
    last good answer (flagged ``stale``) instead of an error. A failure also
    backs off for one TTL, so callers queued behind a failing scan don't each
    retry it in turn.
    """

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.value: Optional[dict] = None
        self.stored_at = 0.0
        self.failed_at: Optional[float] = None

    def fresh(self) -> Optional[dict]:
        if self.value is not None and time.monotonic() - self.stored_at < STATS_CACHE_TTL_SECONDS:
            return self.value
        return None

    def recently_failed(self) -> bool:
        return self.failed_at is not None and time.monotonic() - self.failed_at < STATS_CACHE_TTL_SECONDS

    def store(self, value: dict) -> None:
        self.value = value
        self.stored_at = time.monotonic()
        self.failed_at = None

    def mark_failed(self) -> None:
        self.failed_at = time.monotonic()

    def stale_or_unavailable(self) -> dict:
        if self.value is not None:
            return {**self.value, "stale": True}
        raise HTTPException(503, "Coordinator stats unavailable: database too slow, retry later")


_stats_cache = _StatsCache()


def _set_local_statement_timeout(cur: Any, timeout_ms: int) -> None:
    # set_config(..., is_local => true) scopes the limit to this transaction.
    cur.execute("SELECT set_config('statement_timeout', %s, true)", (str(int(timeout_ms)),))


def _query_full_stats() -> dict[str, Any]:
    with db_conn() as conn:
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        _set_local_statement_timeout(cur, STATS_STATEMENT_TIMEOUT_MS)
        # One scan for both breakdowns (previously two full scans per call).
        cur.execute("SELECT state, job_type, count(*) AS count FROM compute_jobs GROUP BY state, job_type")
        job_states: dict[str, int] = {}
        by_type: dict[str, int] = {}
        for r in cur.fetchall():
            job_states[r["state"]] = job_states.get(r["state"], 0) + int(r["count"])
            by_type[r["job_type"]] = by_type.get(r["job_type"], 0) + int(r["count"])

        cur.execute("SELECT count(*) as total, count(*) FILTER (WHERE state='IDLE') as idle, "
                    "count(*) FILTER (WHERE state='BUSY') as busy, "
                    "count(*) FILTER (WHERE state='OFFLINE') as offline FROM compute_workers")
        workers = dict(cur.fetchone())
    return {
        "job_states": job_states,
        "workers": workers,
        "jobs_by_type": by_type,
        "timestamp": datetime.utcnow().isoformat(),
    }


@app.get("/stats")
def coordinator_stats() -> dict[str, Any]:
    cached = _stats_cache.fresh()
    if cached is not None:
        return cached
    with _stats_cache.lock:
        cached = _stats_cache.fresh()  # another caller may have refreshed while we waited
        if cached is not None:
            return cached
        if _stats_cache.recently_failed():
            # Don't queue a fresh scan behind one that just failed.
            return _stats_cache.stale_or_unavailable()
        try:
            value = _query_full_stats()
        except psycopg2.OperationalError as exc:
            # QueryCanceled (statement_timeout) plus restart-time errors such as
            # AdminShutdown and connection refused are all OperationalError.
            _stats_cache.mark_failed()
            log.warning("Coordinator /stats scan failed ({e}); serving stale result or 503",
                        e=type(exc).__name__)
            return _stats_cache.stale_or_unavailable()
        _stats_cache.store(value)
        return value


@app.get("/stats/queue")
def coordinator_queue_stats() -> dict[str, Any]:
    """Counts for the active (non-terminal) job states only.

    Uses the ``state`` index over the small active slice of ``compute_jobs``,
    so job producers can poll queue depth without a full-table scan.
    """
    try:
        with db_conn() as conn:
            cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
            _set_local_statement_timeout(cur, STATS_STATEMENT_TIMEOUT_MS)
            cur.execute(
                "SELECT state, count(*) AS count FROM compute_jobs WHERE state = ANY(%s) GROUP BY state",
                (list(ACTIVE_JOB_STATES),),
            )
            counts = {r["state"]: int(r["count"]) for r in cur.fetchall()}
    except psycopg2.OperationalError as exc:
        log.warning("Coordinator /stats/queue query failed: {e}", e=type(exc).__name__)
        raise HTTPException(503, "Coordinator queue stats unavailable, retry later")
    return {
        "job_states": {state: counts.get(state, 0) for state in ACTIVE_JOB_STATES},
        "timestamp": datetime.utcnow().isoformat(),
    }


# ── CLI Entry Point ────────────────────────────────────────────

if __name__ == "__main__":
    import uvicorn
    log.info("Starting GRID Compute Coordinator on :8100")
    uvicorn.run(app, host="0.0.0.0", port=8100)
