"""
GRID UX Auditor — Hermes-driven autonomous UX testing and improvement.

Hermes acts as a synthetic user, hitting every API endpoint and evaluating:
  1. AVAILABILITY — does the endpoint return 2xx?
  2. LATENCY — is response time acceptable?
  3. DATA QUALITY — are responses well-formed, non-empty, consistent?
  4. COHERENCE — do related endpoints tell a consistent story?
  5. UX FRICTION — LLM evaluates the data from a user's perspective

Each audit cycle:
  - Crawls all API endpoints as a contributor user
  - Measures response times and status codes
  - Feeds results to Hermes for UX analysis
  - Generates improvement tickets (stored in DB)
  - Optionally generates PWA component suggestions

Runs as step 7 in the Hermes operator cycle, or standalone:
    python scripts/ux_auditor.py               # single audit
    python scripts/ux_auditor.py --verbose      # detailed output
"""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from typing import Any

import requests
from loguru import logger as log
from sqlalchemy import text


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

UX_AUDIT_INTERVAL_HOURS = 6       # run UX audit every 6 hours
LATENCY_WARN_MS = 2000            # flag endpoints slower than 2s
LATENCY_CRITICAL_MS = 5000        # flag endpoints slower than 5s
BASE_URL = "http://localhost:8000"

# Endpoints to test, grouped by user journey
# (method, path, description, expected_keys, requires_auth)
_ENDPOINT_REGISTRY: list[dict[str, Any]] = [
    # ── Health (no auth) ──
    {"method": "GET", "path": "/api/v1/system/health", "desc": "System health", "auth": False,
     "expect_keys": ["status", "checks"]},

    # ── Regime Journey ──
    {"method": "GET", "path": "/api/v1/regime/current", "desc": "Current regime", "auth": True,
     "expect_keys": ["macro"]},
    {"method": "GET", "path": "/api/v1/regime/all", "desc": "All regimes", "auth": True,
     "expect_keys": ["macro", "strategy"]},
    {"method": "GET", "path": "/api/v1/regime/history?days=30", "desc": "Regime history", "auth": True,
     "expect_keys": ["history"]},
    {"method": "GET", "path": "/api/v1/regime/synthesis", "desc": "LLM synthesis", "auth": True},

    # ── Strategy ──
    {"method": "GET", "path": "/api/v1/strategy/active", "desc": "Active strategies", "auth": True},

    # ── Journal ──
    {"method": "GET", "path": "/api/v1/journal/", "desc": "Decision journal", "auth": True},

    # ── Discovery ──
    {"method": "GET", "path": "/api/v1/discovery/clusters", "desc": "Cluster state", "auth": True},

    # ── Associations ──
    {"method": "GET", "path": "/api/v1/associations/correlations", "desc": "Correlations", "auth": True},

    # ── Physics ──
    {"method": "GET", "path": "/api/v1/physics/dashboard", "desc": "Physics dashboard", "auth": True},
    {"method": "GET", "path": "/api/v1/physics/news-energy", "desc": "News energy", "auth": True},

    # ── Knowledge ──
    {"method": "GET", "path": "/api/v1/knowledge/recent?limit=5", "desc": "Recent knowledge", "auth": True},

    # ── Signals ──
    {"method": "GET", "path": "/api/v1/signals/live", "desc": "Live signals", "auth": True},

    # ── Models ──
    {"method": "GET", "path": "/api/v1/models/", "desc": "Model registry", "auth": True},

    # ── Watchlist ──
    {"method": "GET", "path": "/api/v1/watchlist/", "desc": "Watchlist", "auth": True},

    # ── Backtest ──
    {"method": "GET", "path": "/api/v1/backtest/results", "desc": "Backtest results", "auth": True},

    # ── System ──
    {"method": "GET", "path": "/api/v1/system/status", "desc": "System status", "auth": True,
     "expect_keys": ["database", "server"]},

    # ── Snapshots ──
    {"method": "GET", "path": "/api/v1/snapshots/categories?limit=5", "desc": "Snapshot categories", "auth": True,
     "expect_keys": ["entries"]},

    # ── Options ──
    {"method": "GET", "path": "/api/v1/options/scanner", "desc": "Options scanner", "auth": True},

    # ── LLM ──
    {"method": "GET", "path": "/api/v1/ollama/health", "desc": "LLM health", "auth": True},
]

# User journeys — sequences of endpoints a real user would hit
_USER_JOURNEYS: list[dict[str, Any]] = [
    {
        "name": "New User Onboarding",
        "desc": "User registers, sees regime, reads synthesis",
        "steps": [
            "/api/v1/system/health",
            "/api/v1/regime/current",
            "/api/v1/regime/all",
            "/api/v1/regime/synthesis",
        ],
    },
    {
        "name": "Daily Check-in",
        "desc": "Returning user checks regime, signals, journal",
        "steps": [
            "/api/v1/regime/current",
            "/api/v1/strategy/active",
            "/api/v1/signals/live",
            "/api/v1/journal/",
        ],
    },
    {
        "name": "Deep Analysis",
        "desc": "Power user exploring physics, associations, knowledge",
        "steps": [
            "/api/v1/physics/dashboard",
            "/api/v1/associations/correlations",
            "/api/v1/discovery/clusters",
            "/api/v1/knowledge/recent?limit=5",
        ],
    },
    {
        "name": "Strategy Review",
        "desc": "User reviews strategy assignments and backtest",
        "steps": [
            "/api/v1/strategy/active",
            "/api/v1/regime/all",
            "/api/v1/backtest/results",
            "/api/v1/models/",
        ],
    },
]


# ---------------------------------------------------------------------------
# Auth helper
# ---------------------------------------------------------------------------

def _get_auth_token(base_url: str = BASE_URL) -> str | None:
    """Login as master password and return JWT token."""
    try:
        import os
        # config.Settings stores only GRID_MASTER_PASSWORD_HASH; the plain
        # password exists only when the operator exports it for this run.
        password = os.getenv("GRID_MASTER_PASSWORD", "")
        if not password:
            log.info("UX Auditor: GRID_MASTER_PASSWORD not set — skipping login")
            return None
        resp = requests.post(
            f"{base_url}/api/v1/auth/login",
            json={"password": password},
            timeout=10,
        )
        if resp.status_code == 200:
            return resp.json().get("token")
        log.warning("UX Auditor auth failed: {s}", s=resp.status_code)
        return None
    except Exception as exc:
        log.warning("UX Auditor auth error: {e}", e=str(exc))
        return None


# ---------------------------------------------------------------------------
# Endpoint crawler
# ---------------------------------------------------------------------------

def _test_endpoint(
    endpoint: dict[str, Any],
    token: str | None,
    base_url: str = BASE_URL,
) -> dict[str, Any]:
    """Hit a single endpoint and return test results."""
    url = f"{base_url}{endpoint['path']}"
    headers = {}
    if endpoint.get("auth") and token:
        headers["Authorization"] = f"Bearer {token}"

    result: dict[str, Any] = {
        "path": endpoint["path"],
        "method": endpoint["method"],
        "desc": endpoint["desc"],
    }

    start = time.monotonic()
    try:
        resp = requests.request(
            endpoint["method"],
            url,
            headers=headers,
            timeout=15,
        )
        latency_ms = (time.monotonic() - start) * 1000

        result["status_code"] = resp.status_code
        result["latency_ms"] = round(latency_ms, 1)
        result["ok"] = 200 <= resp.status_code < 300

        # Check response body
        try:
            body = resp.json()
            result["has_data"] = bool(body)
            result["response_type"] = type(body).__name__

            # Check expected keys
            if endpoint.get("expect_keys") and isinstance(body, dict):
                missing = [k for k in endpoint["expect_keys"] if k not in body]
                result["missing_keys"] = missing
                if missing:
                    result["data_quality"] = "DEGRADED"
                else:
                    result["data_quality"] = "OK"
            else:
                result["data_quality"] = "OK" if body else "EMPTY"

            # Sample the data for LLM analysis (truncated)
            result["sample"] = _truncate_sample(body)

        except ValueError:
            result["has_data"] = False
            result["data_quality"] = "NOT_JSON"

        # Latency classification
        if latency_ms > LATENCY_CRITICAL_MS:
            result["latency_grade"] = "CRITICAL"
        elif latency_ms > LATENCY_WARN_MS:
            result["latency_grade"] = "SLOW"
        else:
            result["latency_grade"] = "OK"

    except requests.Timeout:
        result["status_code"] = None
        result["latency_ms"] = 15000
        result["ok"] = False
        result["error"] = "TIMEOUT"
        result["latency_grade"] = "CRITICAL"
        result["data_quality"] = "UNAVAILABLE"
    except requests.ConnectionError:
        result["status_code"] = None
        result["latency_ms"] = None
        result["ok"] = False
        result["error"] = "CONNECTION_REFUSED"
        result["latency_grade"] = "CRITICAL"
        result["data_quality"] = "UNAVAILABLE"
    except Exception as exc:
        result["status_code"] = None
        result["ok"] = False
        result["error"] = str(exc)
        result["data_quality"] = "ERROR"

    return result


def _truncate_sample(data: Any, max_chars: int = 500) -> str:
    """Truncate response data for LLM consumption."""
    s = json.dumps(data, default=str)
    if len(s) > max_chars:
        return s[:max_chars] + "... [truncated]"
    return s


# ---------------------------------------------------------------------------
# Journey tester
# ---------------------------------------------------------------------------

def _endpoint_outcome(result: dict[str, Any] | None) -> str:
    """Classify evidence, including skipped rows written by older auditors."""
    if result is None:
        return "untested"
    if result.get("data_quality") == "SKIPPED":
        return "skipped"
    if result.get("ok") is True:
        return "ok"
    if result.get("ok") is False:
        return "failed"
    return "untested"


def _summarize_checks(
    endpoints: list[dict[str, Any]], journeys: list[dict[str, Any]],
) -> dict[str, Any]:
    """Keep measured failures separate from absent coverage; no schema change."""
    counts = {outcome: 0 for outcome in ("ok", "failed", "skipped", "untested")}
    for endpoint in endpoints:
        counts[_endpoint_outcome(endpoint)] += 1
    skip_reasons: dict[str, int] = {}
    for endpoint in endpoints:
        if _endpoint_outcome(endpoint) == "skipped":
            reason = endpoint.get("error") or "reason unknown"
            skip_reasons[reason] = skip_reasons.get(reason, 0) + 1
    latencies = [
        e["latency_ms"] for e in endpoints
        if _endpoint_outcome(e) in ("ok", "failed") and e.get("latency_ms") is not None
    ]
    return {
        "endpoints_total": len(endpoints),
        **{f"endpoints_{key}": count for key, count in counts.items()},
        "endpoints_tested": counts["ok"] + counts["failed"],
        "skip_reasons": skip_reasons,
        "endpoints_slow": sum(
            1 for e in endpoints if _endpoint_outcome(e) in ("ok", "failed")
            and e.get("latency_grade") in ("SLOW", "CRITICAL")
        ),
        "avg_latency_ms": round(sum(latencies) / len(latencies), 1) if latencies else None,
        "journeys_total": len(journeys),
        "journeys_pass": sum(j.get("grade") == "PASS" for j in journeys),
        # Legacy journey grades conflated missing coverage with failures.
        "journeys_failed": (
            sum(j.get("steps_failed", 0) > 0 for j in journeys)
            if all("steps_failed" in j for j in journeys) else None
        ),
        "journeys_incomplete": (
            sum(bool(j.get("steps_skipped") or j.get("steps_untested") or not j.get("steps")) for j in journeys)
            if all("steps_untested" in j for j in journeys) else None
        ),
    }


def _test_journey(
    journey: dict[str, Any],
    token: str | None,
    endpoint_results: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Evaluate a user journey using already-collected endpoint results."""
    steps_ok = 0
    steps_failed = 0
    steps_skipped = 0
    steps_untested = 0
    total_latency = 0.0
    latency_complete = True
    blockers: list[str] = []

    for path in journey["steps"]:
        result = endpoint_results.get(path)
        outcome = _endpoint_outcome(result)
        if outcome == "untested":
            steps_untested += 1
            blockers.append(f"{path}: not tested")
            continue
        if outcome == "skipped":
            steps_skipped += 1
            blockers.append(f"{path}: skipped ({result.get('error', 'reason unknown')})")
            continue
        if outcome == "ok":
            steps_ok += 1
        else:
            steps_failed += 1
            blockers.append(f"{path}: {result.get('error', result.get('status_code', 'failed'))}")
        if result.get("latency_ms") is None:
            latency_complete = False
        else:
            total_latency += result["latency_ms"]

    incomplete = bool(steps_skipped or steps_untested or not journey["steps"])
    completion_rate = steps_ok / len(journey["steps"]) if not incomplete else None
    if incomplete:
        grade = "FAIL" if steps_failed else "INCOMPLETE"
    else:
        grade = "PASS" if completion_rate == 1.0 else ("DEGRADED" if completion_rate > 0.5 else "FAIL")

    return {
        "name": journey["name"],
        "desc": journey["desc"],
        "completion_rate": round(completion_rate, 2) if completion_rate is not None else None,
        "total_latency_ms": round(total_latency, 1) if latency_complete and not incomplete else None,
        "steps": len(journey["steps"]),
        "steps_ok": steps_ok,
        "steps_failed": steps_failed,
        "steps_skipped": steps_skipped,
        "steps_untested": steps_untested,
        "blockers": blockers,
        "grade": grade,
    }


# ---------------------------------------------------------------------------
# LLM Analysis
# ---------------------------------------------------------------------------

_UX_ANALYSIS_PROMPT = """You are GRID's UX auditor. Analyze these API test results from a USER EXPERIENCE perspective.

Think like a first-time user visiting grid.stepdad.finance. They see a dark trading dashboard.
What works? What's confusing? What's broken? What would make them leave?

SKIPPED and untested checks provide no evidence of endpoint failure or success.
INCOMPLETE journeys are unverified. Limit conclusions and scores to tested coverage;
do not infer the cause of missing coverage beyond the recorded reason.

## Endpoint Results
{endpoint_summary}

## User Journey Results
{journey_summary}

## Response Samples
{samples}

Respond with this exact structure:

SCORE: <1-10 overall UX score>

WORKING_WELL:
- <thing that works well>
- <thing that works well>

FRICTION_POINTS:
- <issue>: <impact on user> | SEVERITY: LOW|MEDIUM|HIGH|CRITICAL
- <issue>: <impact on user> | SEVERITY: LOW|MEDIUM|HIGH|CRITICAL

IMPROVEMENTS:
- <specific actionable improvement> | EFFORT: LOW|MEDIUM|HIGH | IMPACT: LOW|MEDIUM|HIGH
- <specific actionable improvement> | EFFORT: LOW|MEDIUM|HIGH | IMPACT: LOW|MEDIUM|HIGH

DATA_GAPS:
- <missing data or endpoint that would improve UX>

PRIORITY_FIX: <the single most impactful thing to fix right now>
"""


def _run_llm_analysis(
    endpoint_results: list[dict[str, Any]],
    journey_results: list[dict[str, Any]],
) -> dict[str, Any] | None:
    """Have Hermes analyze the UX test results."""
    try:
        from llm.router import get_llm
        client = get_llm(provider="llamacpp_quick")
        if not client.is_available:
            return None

        # Build summaries
        endpoint_summary = "\n".join(
            f"  {r['desc']:25s} | {_endpoint_outcome(r)} | {str(r.get('status_code') or '---'):>3} | "
            f"{str(r.get('latency_ms') if r.get('latency_ms') is not None else '---'):>7}ms | "
            f"data={r.get('data_quality', '?'):10s} | "
            f"latency={r.get('latency_grade', '?')} | reason={r.get('error', 'none')}"
            for r in endpoint_results
        )

        journey_summary = "\n".join(
            f"  {j['name']:25s} | {j['grade']:8s} | "
            f"{j['steps_ok']}/{j['steps']} steps | "
            + (f"{j['total_latency_ms']:.0f}ms total" if j.get("total_latency_ms") is not None else "total latency unknown")
            + (f" | blockers: {', '.join(j['blockers'])}" if j['blockers'] else "")
            for j in journey_results
        )

        # Include samples from problematic endpoints
        problem_samples = []
        for r in endpoint_results:
            if _endpoint_outcome(r) in ("ok", "failed") and (r.get("data_quality") not in ("OK", None) or not r.get("ok")):
                sample = r.get("sample", "no data")
                problem_samples.append(f"  {r['path']}: {sample}")
        # Also include a few good samples for context
        good_samples = [
            f"  {r['path']}: {r.get('sample', 'no data')}"
            for r in endpoint_results
            if r.get("ok") and r.get("sample")
        ][:3]

        samples_text = "\n".join(problem_samples + good_samples) or "  No samples available"

        prompt = _UX_ANALYSIS_PROMPT.format(
            endpoint_summary=endpoint_summary,
            journey_summary=journey_summary,
            samples=samples_text,
        )

        response = client.chat(
            messages=[
                {"role": "system", "content": (
                    "Audit this trading PWA. Output: SCORE (1-10/10) → FRICTION_POINTS (each with user impact: what breaks, who is blocked, how often) → PRIORITY_FIX (single highest-leverage fix with expected user outcome). Be specific to the endpoint data provided."
                )},
                {"role": "user", "content": prompt},
            ],
            temperature=0.4,
            num_predict=1500,
        )

        if response:
            return _parse_ux_analysis(response)
        return None

    except Exception as exc:
        log.warning("UX LLM analysis failed: {e}", e=str(exc))
        return None


def _parse_ux_analysis(response: str) -> dict[str, Any]:
    """Parse the structured LLM response into a dict."""
    result: dict[str, Any] = {"raw": response}

    # Extract score
    for line in response.split("\n"):
        line = line.strip()
        if line.startswith("SCORE:"):
            try:
                result["score"] = int(line.split(":")[1].strip().split("/")[0].strip())
            except (ValueError, IndexError):
                pass
        elif line.startswith("PRIORITY_FIX:"):
            result["priority_fix"] = line.split(":", 1)[1].strip()

    # Extract sections
    current_section = None
    sections: dict[str, list[str]] = {
        "WORKING_WELL": [],
        "FRICTION_POINTS": [],
        "IMPROVEMENTS": [],
        "DATA_GAPS": [],
    }

    for line in response.split("\n"):
        line = line.strip()
        if line.rstrip(":") in sections:
            current_section = line.rstrip(":")
        elif current_section and line.startswith("- "):
            sections[current_section].append(line[2:])

    result.update(sections)
    return result


# ---------------------------------------------------------------------------
# Improvement ticket storage
# ---------------------------------------------------------------------------

_ENSURE_TABLE_SQL = text("""
    CREATE TABLE IF NOT EXISTS ux_audit_results (
        id              SERIAL PRIMARY KEY,
        audit_timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        score           INTEGER,
        total_endpoints INTEGER,
        endpoints_ok    INTEGER,
        avg_latency_ms  REAL,
        journey_pass    INTEGER,
        journey_total   INTEGER,
        priority_fix    TEXT,
        friction_points JSONB,
        improvements    JSONB,
        full_report     JSONB,
        acted_on        BOOLEAN DEFAULT FALSE
    )
""")

_INSERT_AUDIT_SQL = text("""
    INSERT INTO ux_audit_results
        (score, total_endpoints, endpoints_ok, avg_latency_ms,
         journey_pass, journey_total, priority_fix,
         friction_points, improvements, full_report)
    VALUES
        (:score, :total_endpoints, :endpoints_ok, :avg_latency_ms,
         :journey_pass, :journey_total, :priority_fix,
         :friction_points, :improvements, :full_report)
    RETURNING id
""")


def _save_audit(engine: Any, report: dict[str, Any]) -> int | None:
    """Persist audit results to the database."""
    try:
        with engine.begin() as conn:
            conn.execute(_ENSURE_TABLE_SQL)

            analysis = report.get("analysis", {})
            endpoint_results = report.get("endpoints", [])
            journey_results = report.get("journeys", [])

            summary = _summarize_checks(endpoint_results, journey_results)

            row = conn.execute(
                _INSERT_AUDIT_SQL.bindparams(
                    score=analysis.get("score"),
                    total_endpoints=len(endpoint_results),
                    endpoints_ok=summary["endpoints_ok"],
                    avg_latency_ms=summary["avg_latency_ms"],
                    journey_pass=summary["journeys_pass"],
                    journey_total=len(journey_results),
                    priority_fix=analysis.get("priority_fix"),
                    friction_points=json.dumps(analysis.get("FRICTION_POINTS", [])),
                    improvements=json.dumps(analysis.get("IMPROVEMENTS", [])),
                    full_report=json.dumps(report, default=str),
                )
            ).fetchone()
            return row[0] if row else None
    except Exception as exc:
        log.warning("Failed to save UX audit: {e}", e=str(exc))
        return None


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def run_ux_audit(
    engine: Any | None = None,
    base_url: str = BASE_URL,
    verbose: bool = False,
) -> dict[str, Any]:
    """Execute a full UX audit cycle.

    Parameters:
        engine: SQLAlchemy engine (for persisting results).
        base_url: API base URL to test against.
        verbose: Log detailed results.

    Returns:
        dict: Full audit report with endpoints, journeys, and LLM analysis.
    """
    log.info("═══ UX Audit starting ═══")
    audit_start = time.monotonic()

    report: dict[str, Any] = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    # 1. Authenticate
    token = _get_auth_token(base_url)
    if not token:
        log.warning("UX Audit: could not authenticate — testing unauthenticated endpoints only")

    # 2. Crawl all endpoints
    endpoint_results: list[dict[str, Any]] = []
    endpoint_lookup: dict[str, dict[str, Any]] = {}

    for ep in _ENDPOINT_REGISTRY:
        if ep.get("auth") and not token:
            result = {
                "path": ep["path"], "desc": ep["desc"],
                "ok": None, "error": "NO_AUTH", "data_quality": "SKIPPED",
            }
            endpoint_results.append(result)
            endpoint_lookup[ep["path"]] = result
            continue

        result = _test_endpoint(ep, token, base_url)
        endpoint_results.append(result)
        endpoint_lookup[ep["path"]] = result

        if verbose:
            status = "OK" if result["ok"] else "FAIL"
            log.info(
                "  {s} {d:25s} | {code:>3} | {lat:>7}ms",
                s=status, d=ep["desc"],
                code=str(result.get("status_code")),
                lat=str(result.get("latency_ms")),
            )

    report["endpoints"] = endpoint_results

    # 3. Evaluate user journeys
    journey_results: list[dict[str, Any]] = []
    for journey in _USER_JOURNEYS:
        jr = _test_journey(journey, token, endpoint_lookup)
        journey_results.append(jr)

        if verbose:
            log.info(
                "  Journey: {n} — {g} ({ok}/{total})",
                n=journey["name"], g=jr["grade"],
                ok=jr["steps_ok"], total=jr["steps"],
            )

    report["journeys"] = journey_results

    # 4. LLM analysis
    analysis = _run_llm_analysis(endpoint_results, journey_results)
    if analysis:
        report["analysis"] = analysis
        log.info(
            "UX Score: {s}/10 | Priority: {p}",
            s=analysis.get("score", "?"),
            p=analysis.get("priority_fix", "none"),
        )
    else:
        report["analysis"] = {"score": None, "note": "LLM unavailable"}
        log.warning("UX Audit: LLM analysis unavailable")

    # 5. Summary stats
    report["summary"] = {
        **_summarize_checks(endpoint_results, journey_results),
        "score": analysis.get("score") if analysis else None,
        "elapsed_seconds": round(time.monotonic() - audit_start, 1),
    }

    # 6. Persist
    if engine is not None:
        audit_id = _save_audit(engine, report)
        report["audit_id"] = audit_id
        log.info("UX Audit saved — id={id}", id=audit_id)

    log.info(
        "═══ UX Audit complete — {ok}/{total} endpoints OK, "
        "{failed} failed, {skipped} skipped, {untested} untested; "
        "{jp}/{jt} journeys pass, {incomplete} incomplete, {t:.1f}s ═══",
        ok=report["summary"]["endpoints_ok"], total=len(endpoint_results),
        jp=report["summary"]["journeys_pass"], jt=len(journey_results),
        failed=report["summary"]["endpoints_failed"],
        skipped=report["summary"]["endpoints_skipped"],
        untested=report["summary"]["endpoints_untested"],
        incomplete=report["summary"]["journeys_incomplete"],
        t=report["summary"]["elapsed_seconds"],
    )

    return report


def maybe_run_ux_audit(
    state: Any,
    engine: Any,
    dry_run: bool = False,
) -> dict[str, Any] | None:
    """Run UX audit if enough time has passed.

    Designed to be called from hermes_operator.run_cycle().

    Parameters:
        state: OperatorState with last_ux_audit timestamp.
        engine: SQLAlchemy engine.
        dry_run: If True, skip actual audit.

    Returns:
        dict: Audit report, or None if skipped.
    """
    now = datetime.now(timezone.utc)

    last_audit = getattr(state, "last_ux_audit", None)
    if last_audit is not None:
        hours_since = (now - last_audit).total_seconds() / 3600
        if hours_since < UX_AUDIT_INTERVAL_HOURS:
            return None

    if dry_run:
        return {"skipped": "dry_run"}

    log.info("Running UX audit cycle")
    try:
        report = run_ux_audit(engine=engine)
        state.last_ux_audit = now  # type: ignore[attr-defined]
        return report
    except Exception as exc:
        log.warning("UX audit failed: {e}", e=str(exc))
        return {"error": str(exc)}


# ---------------------------------------------------------------------------
# Standalone entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="GRID UX Auditor")
    parser.add_argument("--verbose", "-v", action="store_true", help="Detailed output")
    parser.add_argument("--no-db", action="store_true", help="Skip DB persistence")
    parser.add_argument("--base-url", default=BASE_URL, help="API base URL")
    args = parser.parse_args()

    import sys
    _GRID_DIR = str(__import__("pathlib").Path(__file__).resolve().parent.parent)
    if _GRID_DIR not in sys.path:
        sys.path.insert(0, _GRID_DIR)

    engine = None
    if not args.no_db:
        try:
            from db import get_engine
            engine = get_engine()
        except Exception:
            log.warning("Could not connect to DB — running without persistence")

    report = run_ux_audit(engine=engine, base_url=args.base_url, verbose=args.verbose)

    # Print summary
    s = report["summary"]
    log.info("\n{}", '='*50)
    log.info("  UX AUDIT RESULTS")
    log.info("{}", '='*50)
    log.info("  Endpoints:  {}/{} OK, {} slow", s['endpoints_ok'], s['endpoints_total'], s['endpoints_slow'])
    log.info("  Coverage:   {} tested, {} failed, {} skipped, {} untested",
             s['endpoints_tested'], s['endpoints_failed'], s['endpoints_skipped'], s['endpoints_untested'])
    log.info("  Journeys:   {}/{} pass", s['journeys_pass'], s['journeys_total'])
    log.info("  Incomplete: {} journeys", s['journeys_incomplete'])
    log.info("  UX Score:   {}/10", s.get('score', '?'))
    log.info("  Time:       {}s", s['elapsed_seconds'])

    analysis = report.get("analysis", {})
    if analysis.get("priority_fix"):
        log.info("\n  PRIORITY FIX: {}", analysis['priority_fix'])
    if analysis.get("FRICTION_POINTS"):
        log.info("\n  FRICTION POINTS:")
        for fp in analysis["FRICTION_POINTS"]:
            log.info("    - {}", fp)
    if analysis.get("IMPROVEMENTS"):
        log.info("\n  IMPROVEMENTS:")
        for imp in analysis["IMPROVEMENTS"]:
            log.info("    - {}", imp)
