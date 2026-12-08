"""Run one puller once: one registry entry, built, called and judged.

A **Pull run** is one call of one registry entry's pull method. Three runners
make Pull runs: grid-scheduler (``ingestion/scheduler.py``), the
SmartScheduler (``ingestion/smart_scheduler.py``) and Hermes repair
(``scripts/hermes_fixers.py::_retry_source``). This module is the one place
that knows how a Pull run is built, called and judged; each runner keeps its
own budget (threads, timeouts, repair windows, backlogs, in-flight tokens)
and its own ``pull_log`` rows.

Interface, in the order a runner uses it:

``build_puller(entry, cls, engine)``
    Construct the writer. A keyed entry must declare ``api_key_mode``
    ("first", "keyword" or "env"); there is no default. An unusable key
    raises ``MissingApiKey`` before construction (see the key rule below).
``prepare_call(method, registry_kwargs, should_continue=..., deadline_at=...)``
    Resolve call-time kwargs (zero-arg callables run now) and wire the
    cooperative stop into methods that accept it.
``conclude(raw, owner_name=..., writer=..., expected_identity=..., normalize_spy_refusal=...)``
    Judge the return value: an **Outcome** (SUCCESS, PARTIAL, FAILED, SKIPPED
    or NO_NEW_DATA), the committed row count, a note, and whether the run is
    **Fresh**. Pure; no I/O.
``publish_freshness(run, store, catalog_name)``
    Advance ``source_catalog.last_pull_at`` through the freshness seam, only
    for a Fresh run.

**Key rule: validate exactly the value the writer consumes** (2026-12-03).

- "first" and "keyword": the key is read settings-then-environment
  (``settings_then_env_key``) and that selected value is passed to the
  writer's constructor, so the writer consumes the value that was checked.
- "env": the writer reads ``os.environ`` itself (Tiingo, Tiingo News, Tiingo
  Fundamentals, QuiverQuant, World News, EIA, FINRA DIX), so the key is
  resolved from the process environment only (``env_mode_key``), the same
  lookup the writer does. If settings holds a non-empty value for that key
  and the environment does not, the run is refused with reason
  ``key_missing_in_environment``; if both hold values that differ, with
  ``key_source_conflict``. Both are ``ApiKeySourceRefused``, a
  ``MissingApiKey``, raised before construction and dispatch: a writer
  never runs with a key other than the one validated.
- An explicit ``lookup_key`` passed to ``build_puller`` is a single
  injected key source (tests, one-off tools) and is used as-is for every
  mode. No production runner passes one.

**Fresh** means: SUCCESS (complete coverage, known positive writes), the
writer's catalog identity did not change during the call, and the writer does
not own its own catalog row (options publishes its own bounded freshness). A
check that found nothing new (NO_NEW_DATA) is never Fresh.

The freshness seam is ``FreshnessStore``: ``PostgresFreshness`` writes
``source_catalog``; ``InMemoryFreshness`` records names for tests.

Moved here unchanged from ``ingestion/smart_scheduler.py`` (2026-12-03): the
outcome classifier (``classify_outcome``, ``extract_rows``,
``puller_owns_catalog``) and the constructor convention. ``smart_scheduler``
keeps temporary aliases under the old private names.
"""

from __future__ import annotations

import inspect
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol

# Only complete runs with known positive writes advance source freshness.
OUTCOME_SUCCESS = "SUCCESS"
OUTCOME_NO_NEW_DATA = "NO_NEW_DATA"
OUTCOME_SKIPPED = "SKIPPED"
OUTCOME_FAILED = "FAILED"
OUTCOME_PARTIAL = "PARTIAL"
OUTCOMES = frozenset({
    OUTCOME_SUCCESS, OUTCOME_NO_NEW_DATA, OUTCOME_SKIPPED, OUTCOME_FAILED, OUTCOME_PARTIAL,
})


# ── Classification (moved unchanged from smart_scheduler, 2026-12-03) ──────

_ROW_COUNT_KEYS = (
    "rows_inserted", "total_inserted", "inserted", "rows_written", "rows",
    "rows_upserted", "records_inserted", "records_written", "articles_inserted",
    "events_inserted", "total_rows", "series_stored", "stored", "raw_series_inserted",
)
# These are write-result envelopes, never provider payloads or counts of tickers.
_RESULT_KEYS = (
    "results", "bills", "hearings", "votes", "member_votes", "registrants",
    "activities", "pac_contributions", "individual_contributions",
)


def puller_owns_catalog(name: str | None, puller: Any = None) -> bool:
    """Options owns its final bounded catalog publication (#735 contract)."""
    return str(name or "").lower() in {"options", "yfinance_options"} or (
        str(getattr(puller, "SOURCE_NAME", "")).upper() == "YFINANCE_OPTIONS"
    )


def _result_children(out: dict) -> list[Any]:
    return [out[k] for k in _RESULT_KEYS if k in out and isinstance(out[k], (dict, list))]


def _materialization_accounting(out: list) -> tuple[str, int | None, str | None] | None:
    """Consume SEC's coverage summary AND leaves, not a successful prefix.

    This bridges to existing outcome/freshness handling. The immutable helper
    checks declared partitions only; it is not database durability proof.
    """
    marked = [item for item in out if isinstance(item, dict) and "accounting_version" in item]
    if not marked:
        return None
    if len(marked) != 1 or marked[0].get("accounting_version") != "SEC_XBRL_SHARES_V1":
        return OUTCOME_FAILED, None, "invalid materialization accounting version"
    summary = marked[0]
    items = [item for item in out if item is not summary]
    required = ("total", "attempted", "succeeded", "no_data", "failed", "unknown",
                "unattempted", "known_committed_rows", "unknown_commit_counts")
    if summary.get("status") != "SUMMARY" or any(
        key not in summary or type(summary[key]) is not int or summary[key] < 0
        for key in required
    ) or "rows_written" not in summary or type(summary.get("stopped_by_budget")) is not bool:
        return OUTCOME_FAILED, None, "invalid materialization accounting counts"
    if any(not isinstance(item, dict) or item.get("status") == "SUMMARY" for item in items):
        return OUTCOME_FAILED, None, "invalid materialization leaf"
    counts = {"succeeded": 0, "no_data": 0, "failed": 0, "unknown": 0}
    status_keys = {"SUCCESS": "succeeded", "NO_NEW_DATA": "no_data",
                   "FAILED": "failed", "PARTIAL": "unknown"}
    known = unknown_counts = 0
    for item in items:
        key = status_keys.get(item.get("status"))
        if key is None or "rows" not in item:
            return OUTCOME_FAILED, None, "invalid materialization leaf outcome"
        count = item["rows"]
        if count is not None and (type(count) is not int or count < 0):
            return OUTCOME_FAILED, None, "invalid materialization leaf rows"
        if key == "no_data" and count != 0:
            return OUTCOME_FAILED, None, "clean empty materialization has unknown or positive rows"
        if key == "succeeded" and (count is None or count <= 0):
            return OUTCOME_FAILED, None, "materialization success has no known positive rows"
        counts[key] += 1
        if count is None:
            unknown_counts += 1
        else:
            known += count
    if summary["attempted"] != len(items) or any(summary[k] != v for k, v in counts.items()):
        return OUTCOME_FAILED, None, "materialization summary/leaf partition mismatch"
    if summary["known_committed_rows"] != known or summary["unknown_commit_counts"] != unknown_counts:
        return OUTCOME_FAILED, None, "materialization row accounting mismatch"
    rows = None if unknown_counts else known
    if summary["rows_written"] != rows or (
        summary["rows_written"] is not None and type(summary["rows_written"]) is not int
    ):
        return OUTCOME_FAILED, None, "materialization total cannot override unknown committed rows"
    from analysis.materialization_accounting import CoverageDeclaration, CoverageState, diagnose_coverage

    coverage = diagnose_coverage(CoverageDeclaration(
        summary["total"], summary["attempted"], counts["succeeded"], counts["no_data"],
        counts["failed"], counts["unknown"], summary["unattempted"],
    ))
    if coverage.state is CoverageState.INCONSISTENT or coverage.unaccounted_items not in (None, 0):
        return OUTCOME_FAILED, rows, "inconsistent materialization coverage"
    if summary.get("error"):
        return OUTCOME_FAILED, rows, str(summary["error"])
    if coverage.state is not CoverageState.COMPLETE or summary["stopped_by_budget"]:
        return OUTCOME_PARTIAL, rows, "materialization coverage incomplete or deferred"
    if not items:
        return OUTCOME_NO_NEW_DATA, rows, "materialization universe checked, no rows"
    outcome, _leaf_rows, note = classify_outcome(items)
    return outcome, rows, note


def extract_rows(out: Any) -> int | None:
    """Reported committed writes; unknown counts stay None, never list length.

    Counts on an aggregate replace its leaf counts. SEC SUMMARY rows are
    metadata when ticker results are present, so they are never added twice.
    """
    summary = getattr(out, "summary", None)
    if isinstance(summary, dict):
        return extract_rows(summary)
    if isinstance(out, bool) or out is None:
        return None
    if isinstance(out, int):
        return out if out >= 0 else None
    if isinstance(out, dict):
        for key in _ROW_COUNT_KEYS:
            if key in out:
                val = out[key]
                return val if isinstance(val, int) and not isinstance(val, bool) and val >= 0 else None
        children = _result_children(out)
        return extract_rows(children) if children else None
    if isinstance(out, list):
        materialization = _materialization_accounting(out)
        if materialization is not None:
            return materialization[1]
        items = [i for i in out if not isinstance(i, dict) or i.get("status") != "SUMMARY"]
        if not items:
            items = out  # a summary-only aggregate can report its own count
        counts = [extract_rows(i) for i in items]
        known = [n for n in counts if n is not None]
        return sum(known) if known else None
    return None


def _aggregate_coverage(out: dict, rows: int | None) -> tuple[str, int | None, str] | None:
    """Explicit failure/deferred counts cannot be overridden by SUCCESS.

    Tiingo's incremental envelope counts current, successful and clean no-data
    tickers separately. Its ``fetched`` count excludes current/unattempted
    tickers, and failed_tickers is a capped diagnostic, not another count.
    """
    keys = ("failed", "unattempted", "current", "no_data", "succeeded")
    if not any(k in out for k in ("failed", "failed_tickers", "unattempted", "current")):
        return None
    counts = {k: out.get(k, 0) for k in keys}
    if any(not isinstance(n, int) or isinstance(n, bool) or n < 0 for n in counts.values()):
        return OUTCOME_FAILED, rows, "invalid or unknown coverage counts"
    failed_tickers = out.get("failed_tickers", [])
    if not isinstance(failed_tickers, list):
        return OUTCOME_FAILED, rows, "invalid or unknown failed_tickers coverage"
    failed = max(counts["failed"], len(failed_tickers))
    unattempted = counts["unattempted"]
    checked = counts["current"] + counts["succeeded"] + counts["no_data"]
    detail = f"{checked} items checked, {failed} failed, {unattempted} unattempted"
    # Validate the actual #733 aggregate, including unexplained omissions.
    # Other envelopes may use tickers as a list; it is not a coverage count.
    if "current" in out and "tickers" in out:
        total = out["tickers"]
        if not isinstance(total, int) or isinstance(total, bool) or total < 0:
            return OUTCOME_FAILED, rows, "invalid or unknown ticker coverage"
        if not all(k in out for k in keys):
            return OUTCOME_PARTIAL, rows, "incomplete ticker coverage counts"
        covered = checked + failed + unattempted
        fetched = out.get("fetched")
        if (covered > total or not isinstance(fetched, int) or isinstance(fetched, bool)
                or fetched != counts["succeeded"] + counts["no_data"] + counts["failed"]):
            return OUTCOME_FAILED, rows, "inconsistent ticker coverage counts"
        if covered < total:
            return OUTCOME_PARTIAL, rows, f"{covered} of {total} tickers accounted for: {detail}"
    if failed or unattempted:
        outcome = OUTCOME_PARTIAL if checked or rows or unattempted else OUTCOME_FAILED
        return outcome, rows, detail
    return None


def classify_outcome(out: Any) -> tuple[str, int | None, str | None]:
    """Normalize committed writes and coverage for every ingestion caller.

    A positive count cannot override errors, deferred work, or unknown
    coverage. UNCHANGED is a completed zero-write check. Opaque returns are
    failures of the write contract, not evidence of freshness.
    """
    summary = getattr(out, "summary", None)
    if isinstance(summary, dict):
        return classify_outcome(summary)
    rows = extract_rows(out)
    if isinstance(out, dict):
        status = str(out.get("status") or "").upper()
        note = out.get("error") or out.get("errors") or out.get("reason") or out.get("skipped_reason")
        note = str(note) if note else None
        if status in {"SKIPPED", "SKIP", "DEFERRED"} or out.get("skipped_reason"):
            if rows is not None and rows > 0:
                return OUTCOME_PARTIAL, rows, note or "writes reported by an incomplete run"
            return OUTCOME_SKIPPED, rows, note or "puller reported SKIPPED"
        if status in {"FAILED", "ERROR", "TIMEOUT"}:
            return OUTCOME_FAILED, rows, note or f"puller reported {status}"
        # An explicit PARTIAL can truthfully report unknown committed rows.
        # Keep NULL and its retry semantics; invalid counts and unknown
        # SUCCESS still fail closed before any freshness decision.
        invalid = any(
            k in out and not (status == "PARTIAL" and out[k] is None)
            and (not isinstance(out[k], int) or isinstance(out[k], bool) or out[k] < 0)
            for k in _ROW_COUNT_KEYS
        )
        if invalid:
            return OUTCOME_FAILED, None, "invalid or unknown reported write count"
        children = _result_children(out)
        child_outcome = classify_outcome(children) if children else None
        coverage = _aggregate_coverage(out, rows)
        if coverage:
            return coverage
        # YFinance's SUCCESS envelope is only a loop-completion claim; its
        # per-ticker outcomes determine coverage and its counts count tickers.
        if status == "PARTIAL" or out.get("stopped_by_budget") or out.get("tickers_not_attempted"):
            if out.get("outcome") in {"error", "no_data"} and not rows:
                return OUTCOME_FAILED, rows, note or str(out["outcome"])
            if "counts" in out and child_outcome and child_outcome[0] == OUTCOME_FAILED:
                return OUTCOME_FAILED, rows, child_outcome[2]
            return OUTCOME_PARTIAL, rows, note or "puller reported PARTIAL"
        if child_outcome and child_outcome[0] in {OUTCOME_FAILED, OUTCOME_PARTIAL, OUTCOME_SKIPPED}:
            return child_outcome[0], rows, child_outcome[2]
        if out.get("error") or out.get("errors") or out.get("outcome") in {"error", "no_data"}:
            return (OUTCOME_PARTIAL if rows else OUTCOME_FAILED), rows, note or str(out.get("outcome"))
        if "succeeded" in out and "total" in out:
            succeeded, total = out["succeeded"], out["total"]
            if not all(isinstance(n, int) and not isinstance(n, bool) and n >= 0 for n in (succeeded, total)) or succeeded > total:
                return OUTCOME_FAILED, rows, "invalid coverage counts"
            if succeeded < total:
                return (OUTCOME_PARTIAL if succeeded or rows else OUTCOME_FAILED), rows, f"{succeeded} of {total} items completed"
        # NO_DATA is the pullers' "checked, the source had nothing new" leaf
        # (FedSpeeches all-deduped scores, WorldNews zero-article days). A
        # NO_DATA that carries an error already failed above; producers whose
        # empty answer is a real failure report FAILED with a reason.
        if status in {"UNCHANGED", "NO_NEW_DATA", "NO_DATA"}:
            if rows not in (None, 0):
                return OUTCOME_FAILED, rows, "unchanged outcome reported positive writes"
            return OUTCOME_NO_NEW_DATA, 0, "run checked, nothing changed"
        if child_outcome and rows is None:
            rows = child_outcome[1]
        if rows is None:
            return OUTCOME_FAILED, None, "puller did not report committed write count"
        if status not in {"", "SUCCESS", "OK", "SUMMARY"}:
            return OUTCOME_FAILED, rows, note or f"unrecognized puller status {status}"
        return (OUTCOME_SUCCESS, rows, None) if rows > 0 else (OUTCOME_NO_NEW_DATA, 0, "run completed, 0 rows written")

    if isinstance(out, list):
        materialization = _materialization_accounting(out)
        if materialization is not None:
            return materialization
        if not out:
            return OUTCOME_SKIPPED, 0, "puller returned no per-item results"
        items = [i for i in out if not isinstance(i, dict) or i.get("status") != "SUMMARY"]
        if not items:
            return classify_outcome(out[-1])
        classified = [classify_outcome(i) for i in items]
        statuses = [r[0] for r in classified]
        n_skip = statuses.count(OUTCOME_SKIPPED)
        n_failed = statuses.count(OUTCOME_FAILED)
        n_partial = statuses.count(OUTCOME_PARTIAL)
        n_checked = sum(s in {OUTCOME_SUCCESS, OUTCOME_NO_NEW_DATA} for s in statuses)
        note = next((r[2] for r in classified if r[0] in {OUTCOME_FAILED, OUTCOME_PARTIAL} and r[2]), None)
        if n_skip == len(items):
            reason = next((r[2] for r in classified if r[2]), None)
            return OUTCOME_SKIPPED, 0, f"all {len(items)} items skipped" + (f": {reason}" if reason else "")
        if n_failed or n_partial or n_skip:
            # A sole zero-row PARTIAL attempt with errors is a failed attempt;
            # a clean checked item alongside it makes coverage partial.
            only_failed = not n_checked and not rows and all(
                r[0] in {OUTCOME_FAILED, OUTCOME_SKIPPED} or
                (r[0] == OUTCOME_PARTIAL and isinstance(i, dict) and (i.get("errors") or i.get("error")))
                for i, r in zip(items, classified)
            )
            outcome = OUTCOME_FAILED if only_failed else OUTCOME_PARTIAL
            detail = f"{n_failed + n_partial} of {len(items)} items failed or partial, {n_skip} skipped, {rows if rows is not None else 'unknown'} rows written"
            return outcome, rows, detail + (f": {note}" if note else "")
        if rows is None:
            # All explicit UNCHANGED leaves have a known zero-write meaning.
            if all(r[0] == OUTCOME_NO_NEW_DATA for r in classified):
                return OUTCOME_NO_NEW_DATA, 0, "run checked, nothing changed"
            return OUTCOME_FAILED, None, "puller did not report committed write count"
        return (OUTCOME_SUCCESS, rows, None) if rows > 0 else (OUTCOME_NO_NEW_DATA, 0, "run completed, 0 rows written")

    if isinstance(out, int) and not isinstance(out, bool) and out >= 0:
        return (OUTCOME_SUCCESS, out, None) if out > 0 else (OUTCOME_NO_NEW_DATA, 0, "run completed, 0 rows written")
    return OUTCOME_FAILED, None, "invalid or unknown committed write count"


# ── Construction ─────────────────────────────────────────────────────────

MISSING_API_KEY_PREFIX = "Missing API key: "
API_KEY_MODES = frozenset({"first", "keyword", "env"})


class MissingApiKey(Exception):
    """A registry entry declares an API key that is not configured.

    Operator configuration, not a provider failure, and deliberately not a
    ValueError (Hermes repair reads ValueError as "no handler").
    """

    reason = "missing_api_key"

    def __init__(self, key_name: str) -> None:
        self.key_name = key_name
        super().__init__(f"{MISSING_API_KEY_PREFIX}{key_name}")


# Why an "env"-mode key was refused (ApiKeySourceRefused.reason).
KEY_MISSING_IN_ENVIRONMENT = "key_missing_in_environment"
KEY_SOURCE_CONFLICT = "key_source_conflict"
_KEY_REFUSAL_TEXT = {
    KEY_MISSING_IN_ENVIRONMENT: "settings holds it but the process environment does not; "
                                "this writer reads only the environment",
    KEY_SOURCE_CONFLICT: "settings and the process environment hold different values; "
                         "this writer reads only the environment",
}


class ApiKeySourceRefused(MissingApiKey):
    """An "env"-mode key whose settings and environment sources disagree.

    The writer reads ``os.environ`` itself, so running it would use a key
    other than the one settings declares. Refused before construction. The
    message keeps ``MISSING_API_KEY_PREFIX`` so runners record it as a
    configuration skip (pull_log "SKIPPED: Missing API key: ..."); it never
    contains either value.
    """

    def __init__(self, key_name: str, reason: str) -> None:
        if reason not in _KEY_REFUSAL_TEXT:
            raise ValueError(f"Unknown key refusal reason: {reason}")
        self.key_name = key_name
        self.reason = reason
        Exception.__init__(
            self, f"{MISSING_API_KEY_PREFIX}{key_name} ({reason}: {_KEY_REFUSAL_TEXT[reason]})",
        )


def environ_key_lookup(environ: Mapping[str, str]) -> Callable[[str], str]:
    """Key lookup that reads only ``environ`` (for tests and one-off callers)."""
    return lambda key_name: environ.get(key_name, "")


def _settings_key(key_name: str) -> str:
    """The ``config.settings`` field, or '' when unset or not declared.

    getattr with a default so an API key the registry names but
    config.Settings does not declare (QUIVERQUANT_API_KEY was one, 6x/day
    "'Settings' object has no attribute ...") reads as missing instead of
    crashing the run.
    """
    from config import settings

    value = getattr(settings, key_name, "")
    return value if isinstance(value, str) else str(value or "")


def _process_environment_key(key_name: str) -> str:
    """``os.environ[key_name]`` or '': the lookup an "env"-mode writer does."""
    import os

    return os.environ.get(key_name, "")


def settings_then_env_key(key_name: str) -> str:
    """Settings field if declared and set, else the process environment, else ''.

    The selected value for "first" and "keyword" writers, which receive it
    as a constructor argument.
    """
    return _settings_key(key_name) or _process_environment_key(key_name)


def env_mode_key(key_name: str) -> str:
    """The key an "env"-mode writer will read: the process environment only.

    Settings may not supply a different value the writer would never see: a
    non-empty settings value with no environment value raises
    ``ApiKeySourceRefused(KEY_MISSING_IN_ENVIRONMENT)``; one that differs from
    the environment value raises ``ApiKeySourceRefused(KEY_SOURCE_CONFLICT)``.
    Neither source set raises ``MissingApiKey``.
    """
    env_value = _process_environment_key(key_name)
    settings_value = _settings_key(key_name)
    if not env_value:
        if settings_value:
            raise ApiKeySourceRefused(key_name, KEY_MISSING_IN_ENVIRONMENT)
        raise MissingApiKey(key_name)
    if settings_value and settings_value != env_value:
        raise ApiKeySourceRefused(key_name, KEY_SOURCE_CONFLICT)
    return env_value


def preload_settings() -> None:
    """Load ``config`` once, at runner start-up, not inside a Pull run.

    ``settings_then_env_key`` reads ``config.settings``. Importing config the
    first time runs load_dotenv, validates Settings and attaches log sinks;
    that belongs when a runner starts (a bad config fails there, once), never
    inside a puller call or its worker thread. The SmartScheduler calls this
    from its constructor; Hermes already imports config at start-up.
    """
    from config import settings  # noqa: F401


def build_puller(
    entry: Mapping[str, Any],
    cls: Any,
    engine: Any,
    *,
    lookup_key: Callable[[str], str] | None = None,
) -> Any:
    """Construct a registry entry's writer with its declared constructor shape.

    The key is validated as the writer will consume it (the module's key
    rule): "first" and "keyword" are passed the ``settings_then_env_key``
    value; "env" is checked with ``env_mode_key`` (process environment only,
    refused when settings disagrees). ``lookup_key``, when given, is a
    single injected source used as-is for every mode (tests pass
    ``environ_key_lookup``); no production runner passes one.

    No ``api_key``: ``cls(db_engine=engine)``. With one, ``api_key_mode`` is
    required: "first" -> ``cls(key, engine)``; "keyword" ->
    ``cls(db_engine=engine, api_key=key)``; "env" -> ``cls(db_engine=engine)``
    once the key is known to be set (the puller reads it itself). A missing or
    unknown mode is a ValueError; an unset key raises ``MissingApiKey``, and
    an "env" key whose sources disagree raises ``ApiKeySourceRefused``.
    """
    key_name = entry.get("api_key")
    if not key_name:
        return cls(db_engine=engine)
    name = entry.get("name", "?")
    if "api_key_mode" not in entry:
        raise ValueError(f"api_key_mode is required for keyed entry {name}")
    mode = entry["api_key_mode"]
    if mode not in API_KEY_MODES:
        raise ValueError(f"Unknown api_key_mode for {name}: {mode}")
    if lookup_key is not None:
        key_value = lookup_key(key_name)
    elif mode == "env":
        key_value = env_mode_key(key_name)
    else:
        key_value = settings_then_env_key(key_name)
    if not key_value:
        raise MissingApiKey(key_name)
    if mode == "first":
        return cls(key_value, engine)
    if mode == "keyword":
        return cls(db_engine=engine, api_key=key_value)
    return cls(db_engine=engine)


# ── Call ─────────────────────────────────────────────────────────────────


def accepted_params(method: Any) -> Mapping[str, Any]:
    """The keyword names ``method`` accepts; empty when it cannot be inspected."""
    try:
        return inspect.signature(method).parameters
    except (TypeError, ValueError):
        return {}


def resolve_kwargs(registry_kwargs: Mapping[str, Any] | None) -> dict[str, Any]:
    """Copy registry kwargs, running zero-arg callables now (call time).

    A "recent N days" start_date must be computed when the run starts, not
    once when the registry is built at import. ``should_continue`` is itself
    a callable BY CONTRACT (a cooperative-cancellation check, not a value to
    precompute) and is never resolved here.
    """
    kwargs = dict(registry_kwargs or {})
    for key, val in list(kwargs.items()):
        if key != "should_continue" and callable(val):
            kwargs[key] = val()
    return kwargs


def deadline_check(deadline_at: float) -> Callable[[], bool]:
    """A ``should_continue`` that is true until the monotonic ``deadline_at``."""
    return lambda _deadline=deadline_at: time.monotonic() < _deadline


def prepare_call(
    method: Any,
    registry_kwargs: Mapping[str, Any] | None,
    *,
    should_continue: Callable[[], bool] | None = None,
    deadline_at: float | None = None,
) -> dict[str, Any]:
    """Call-time kwargs for one Pull run, with the cooperative stop wired in.

    Registry kwargs are resolved first (``resolve_kwargs``). Then, only for a
    method that accepts them and only when the registry did not supply one:
    ``should_continue`` receives the caller's check, and ``deadline_at`` the
    caller's absolute ``time.monotonic()`` instant (FRED caps individual
    operations against it). Methods that accept neither run exactly as
    before: one uninterruptible call.
    """
    kwargs = resolve_kwargs(registry_kwargs)
    params = accepted_params(method)
    if should_continue is not None and "should_continue" not in kwargs and "should_continue" in params:
        kwargs["should_continue"] = should_continue
    if deadline_at is not None and "deadline_at" not in kwargs and "deadline_at" in params:
        kwargs["deadline_at"] = deadline_at
    return kwargs


# ── Judgement ────────────────────────────────────────────────────────────

IDENTITY_CHANGED_NOTE = "Writer catalog identity changed during dispatch"
_IDENTITY_UNCHECKED = object()


def writer_identity(writer: Any) -> Any:
    """The catalog row a writer declares it writes (its ``SOURCE_NAME``)."""
    return getattr(writer, "SOURCE_NAME", None)


def expects_spy_refusal(entry: Mapping[str, Any]) -> bool:
    """True for the YFinance entry, whose SPY provisional-close refusal is expected."""
    return entry.get("mod") == "ingestion.yfinance_pull" and entry.get("cls") == "YFinancePuller"


def writer_expects_spy_refusal(writer: Any) -> bool:
    """``expects_spy_refusal`` for an already-built writer (Hermes repair)."""
    cls = type(writer)
    return expects_spy_refusal({"mod": cls.__module__, "cls": cls.__name__})


@dataclass(frozen=True)
class PullRun:
    """What one Pull run turned out to be.

    ``raw`` is the puller's return value as judged (after the expected SPY
    refusal normalization, when the caller asked for it). ``fresh`` is true
    only for SUCCESS from an unchanged writer that does not own its catalog
    row; see the module docstring. ``identity_changed`` marks a FAILED run
    whose writer declared a different catalog after the call than before.
    """

    outcome: str
    rows: int | None
    note: str | None
    fresh: bool
    raw: Any
    identity_changed: bool = False


def conclude(
    raw: Any,
    *,
    owner_name: str | None,
    writer: Any = None,
    expected_identity: Any = _IDENTITY_UNCHECKED,
    normalize_spy_refusal: bool = False,
) -> PullRun:
    """Judge one Pull run's return value. Pure: reads nothing, writes nothing.

    ``owner_name`` and ``writer`` decide catalog ownership
    (``puller_owns_catalog``). When ``expected_identity`` is given, a writer
    whose ``SOURCE_NAME`` no longer equals it is FAILED with unknown rows: a
    count reported for another target is not this target's count.
    """
    if normalize_spy_refusal:
        from ingestion.scheduler import _normalize_expected_spy_refusal

        raw = _normalize_expected_spy_refusal(raw)
    outcome, rows, note = classify_outcome(raw)
    if expected_identity is not _IDENTITY_UNCHECKED and writer_identity(writer) != expected_identity:
        return PullRun(OUTCOME_FAILED, None, IDENTITY_CHANGED_NOTE, False, raw, identity_changed=True)
    fresh = outcome == OUTCOME_SUCCESS and not puller_owns_catalog(owner_name, writer)
    return PullRun(outcome, rows, note, fresh, raw)


# ── Freshness seam ───────────────────────────────────────────────────────


class FreshnessStore(Protocol):
    """Where a Fresh Pull run advances its source's ``last_pull_at``."""

    def mark_fresh(self, catalog_name: str) -> None:
        """Advance the freshness of the catalog row named ``catalog_name``."""


class PostgresFreshness:
    """``source_catalog.last_pull_at = NOW()`` for the row, case-insensitive.

    Best effort, as every runner has always treated it: the pull already
    happened, so a failed catalog write is swallowed.
    """

    def __init__(self, engine: Any) -> None:
        self._engine = engine

    def mark_fresh(self, catalog_name: str) -> None:
        from sqlalchemy import text

        try:
            with self._engine.begin() as conn:
                conn.execute(text(
                    "UPDATE source_catalog SET last_pull_at = NOW() "
                    "WHERE LOWER(name) = LOWER(:name)"
                ), {"name": catalog_name})
        except Exception:
            pass  # Non-critical: the pull ran even if the catalog write fails


class InMemoryFreshness:
    """Records the catalog names a run marked fresh, in order. For tests."""

    def __init__(self) -> None:
        self.marked: list[str] = []

    def mark_fresh(self, catalog_name: str) -> None:
        self.marked.append(catalog_name)


def publish_freshness(run: PullRun, store: FreshnessStore, catalog_name: str) -> bool:
    """Mark ``catalog_name`` fresh in ``store`` iff ``run`` is Fresh."""
    if not run.fresh:
        return False
    store.mark_fresh(catalog_name)
    return True
