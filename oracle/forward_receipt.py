"""Status-only projection for the live Oracle operator journal."""

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

STATUSES = {
    "completed", "partial", "all_abstained", "no_result", "abstained",
    "deferred", "failed",
}
REASONS = {
    "forward_pass_in_flight", "retry_interval_not_elapsed",
    "hourly_attempt_already_recorded", "options_writer_policy",
    "no_fresh_cohort_capture", "timeout_or_worker_failure",
}
COUNT_FIELDS = (
    "guard_evaluated", "distinct_positions_written", "duplicate_forecasts",
    "new_abstentions", "rejected", "failed_tickers",
)
COVERAGE_FIELDS = (
    "captured_tickers", "tickers_with_forecast", "tickers_abstained",
    "tickers_without_candidates",
)


def _count(value):
    if type(value) is int and 0 <= value <= 1_000_000:
        return value
    return None


def _coverage(value):
    # This path is permanently scoped to the fixed two-ticker live cohort.
    if type(value) is list and len(value) <= 2:
        if all(type(symbol) is str and symbol in ("SPY", "QQQ") for symbol in value):
            if len(set(value)) == len(value):
                return len(value)
    return None


def make_forward_receipt(dispatched: datetime, result):
    """Never serialize arbitrary result fields or attempt to re-evaluate a forecast.

    The dispatch timestamp is the operator's clock, not a claim about a
    database attempt being admitted. Unknown numbers are null, not zero.
    """
    if dispatched.utcoffset() is None:
        raise ValueError("dispatch clock must be timezone-aware")
    result = result if type(result) is dict else {}
    status, reason = result.get("status"), result.get("reason")
    status = status if type(status) is str and status in STATUSES else "unknown"
    reason = reason if type(reason) is str and reason in REASONS else None
    counts = {key: _count(result.get(key)) for key in COUNT_FIELDS}
    coverage = {key: _coverage(result.get(key)) for key in COVERAGE_FIELDS}
    forecasts = coverage["tickers_with_forecast"]
    guard = counts["guard_evaluated"]
    rejected = counts["rejected"]
    failed = counts["failed_tickers"]

    if reason == "options_writer_policy":
        stage = "writer-policy-deferred"
    elif status == "deferred":
        stage = "admission-deferred"
    elif reason == "no_fresh_cohort_capture":
        stage = "no-qualified-capture"
    elif status == "failed":
        stage = "worker-failed"
    elif forecasts:
        stage = "full-cohort-forecast" if forecasts == 2 else "partial-cohort-forecast"
    elif status == "all_abstained":
        stage = "explicit-abstention"
    elif status == "no_result" and failed:
        stage = "ticker-worker-failed"
    elif status == "no_result" and rejected:
        stage = "store-rejected"
    elif status == "no_result" and guard:
        stage = "guard-evaluated-no-record"
    elif status == "no_result" and guard == 0:
        stage = "no-candidate-entered-guard"
    elif status == "no_result":
        stage = "no-candidate-stage-unverified"
    else:
        stage = "unverified"
    return {
        "schema": "oracle-forward-operator-receipt/1",
        "session_et": dispatched.astimezone(ZoneInfo("America/New_York")).date().isoformat(),
        "dispatch_utc": dispatched.astimezone(timezone.utc).isoformat(),
        "stage": stage,
        "status": status,
        "reason": reason,
        "counts": counts,
        "coverage": coverage,
    }


def duplicate_forecast_count(detail, captured):
    """Exclude duplicate abstentions; missing engine details remain unknown."""
    rows = detail.get("tickers") if type(detail) is dict else None
    if type(rows) is not dict:
        return None
    count = 0
    for ticker in captured:
        row = rows.get(ticker)
        if type(row) is not dict or "duplicate_forecasts" not in row:
            return None
        value = _count(row["duplicate_forecasts"])
        if value is None:
            return None
        count += value
    return _count(count)
