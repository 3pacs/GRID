"""Offline fiscal-period validation and persistent AV transcript scheduling.

This is not an account-wide quota service. Only callers sharing this state file
share its reservation counter and pacing. No credentials or response bodies are
stored here. A reservation is spent before HTTP, including uncertain failures.
"""

from __future__ import annotations

import json
import math
import sqlite3
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class TranscriptPeriod:
    quarter: str
    period_end: date
    filed: date
    accession: str


def verified_periods(
    payloads: list[Any], filings: list[dict[str, Any]], today: date,
) -> list[TranscriptPeriod]:
    """Match stored SEC facts to their own current-period filing, not comparatives.

    XBRL fy/fp describe the filing, not necessarily the fact's period. Requiring
    BOTH accession and reportDate to match prevents prior-year comparison facts
    from becoming current-year requests. Missing/conflicting labels fail closed.
    FY in a 10-K identifies Q4; no calendar-month/year-end approximation is used.
    """
    current = {
        (f.get("accession"), f.get("period")): f
        for f in filings if f.get("norm_form") in {"10-K", "10-Q"}
        and isinstance(f.get("filed"), date) and f["filed"] <= today
    }
    by_end: dict[date, dict[str, TranscriptPeriod]] = {}
    for raw in payloads:
        try:
            p = json.loads(raw) if isinstance(raw, str) else raw
            if not isinstance(p, dict):
                continue
            end = date.fromisoformat(p["period_end"])
            filed = date.fromisoformat(p["filed"])
            accession = p["accession"]
            f = current.get((accession, end))
            if not f or f["filed"] != filed or not end <= filed <= today:
                continue
            year = p["fiscal_year"]
            fp = p["fiscal_period"]
            if isinstance(year, bool) or not str(year).isdigit():
                continue
            year = int(year)
            if not 2010 <= year <= today.year + 1 or abs(year - end.year) > 1:
                continue
            if fp == "FY" and f["norm_form"] == "10-K":
                fp = "Q4"
            elif fp not in {"Q1", "Q2", "Q3"} or f["norm_form"] != "10-Q":
                continue
            quarter = f"{year}{fp}"
            options = by_end.setdefault(end, {})
            period = TranscriptPeriod(quarter, end, filed, accession)
            # Prefer the original filing over a later amendment of the same quarter.
            if quarter not in options or filed < options[quarter].filed:
                options[quarter] = period
        except (KeyError, TypeError, ValueError):
            continue
    periods = [next(iter(options.values())) for options in by_end.values() if len(options) == 1]
    # Ambiguous fiscal-year transitions can map two end dates to the same label.
    labels = [p.quarter for p in periods]
    return sorted(
        [p for p in periods if labels.count(p.quarter) == 1],
        key=lambda p: p.period_end, reverse=True,
    )[:2]


class TranscriptState:
    """Atomic persistent round-robin cursor, pacing and optional UTC-day budget."""

    def __init__(self, path: str | Path, requests_per_minute: float, daily_limit: int | None):
        if not math.isfinite(requests_per_minute) or requests_per_minute <= 0:
            raise ValueError("AV requests per minute must be finite and positive")
        if daily_limit is not None and daily_limit < 0:
            raise ValueError("AV daily limit must be nonnegative")
        self.path = Path(path)
        self.interval = 60.0 / requests_per_minute
        self.daily_limit = daily_limit
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.execute("CREATE TABLE IF NOT EXISTS state (id INTEGER PRIMARY KEY CHECK(id=1), "
                         "cursor TEXT, day TEXT, calls INTEGER NOT NULL, next_at REAL NOT NULL)")
            conn.execute("INSERT OR IGNORE INTO state VALUES (1, NULL, NULL, 0, 0)")

    @contextmanager
    def _connect(self):
        conn = sqlite3.connect(self.path, timeout=5)
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def reserve(self, keys: list[str], now: float | None = None) -> tuple[str, float] | None:
        """Advance before HTTP so errors/empty results never pin the queue head.

        Caller supplies unattempted keys for this run. Sorted keys include ticker
        and quarter, allowing restart after a budget ends mid-ticker. Reserving a
        pacing slot is durable and counts even if the process subsequently exits.
        """
        if not keys:
            return None
        now = time.time() if now is None else now
        day = datetime.fromtimestamp(now, timezone.utc).date().isoformat()
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            cursor, old_day, calls, next_at = conn.execute(
                "SELECT cursor, day, calls, next_at FROM state WHERE id=1"
            ).fetchone()
            calls = calls if day == old_day else 0
            if self.daily_limit is not None and calls >= self.daily_limit:
                return None
            keys = sorted(set(keys))
            key = next((key for key in keys if cursor is None or key > cursor), keys[0])
            scheduled = max(now, next_at)
            # Do not reserve tomorrow's slot against today's budget.
            if datetime.fromtimestamp(scheduled, timezone.utc).date().isoformat() != day:
                return None
            conn.execute("UPDATE state SET cursor=?, day=?, calls=?, next_at=? WHERE id=1",
                         (key, day, calls + 1, scheduled + self.interval))
            return key, scheduled - now


# ── legacy vs verified transcript rows (#1051 follow-up) ─────────────────────────────────
#
# Before #1051 the puller asked AlphaVantage for the current and previous *calendar*
# quarter labels ("2026Q3") and stored them with a calendar-quarter-end period_end and
# filing_date = period_end. AV reads `quarter` as the issuer's *fiscal* quarter, so the
# text is that fiscal quarter's call under the same label a verified row now carries.
# A verified row (filing_date = matched SEC filing date, real fiscal period_end) has a
# different (ticker, event_type, filing_date, fiscal_quarter) upsert key, so both rows
# persist and a reader that counts EARNINGS_CALL rows counts that call twice.
#
# A legacy row's filing_date and period_end are a guess (a calendar quarter end, sometimes in
# the future), so a reader that places a call in time drops every legacy row
# (AV_TRANSCRIPT_DATED_SQL), with or without a verified twin. Nothing is deleted or rewritten
# here: scripts/reconcile_av_transcripts.py records supersessions (a verified row of the same
# ticker and fiscal_quarter) in a separate append-only table, and readers do not depend on it.
#
# The fragments are fixed SQL text (no values interpolated). The reader must alias
# earnings_events as ``e``; the twin is ``v``.

AV_VERIFIED_PROVENANCE_SQL = (
    "v.event_type = 'EARNINGS_CALL' AND v.source = 'ALPHAVANTAGE' "
    "AND v.raw_payload ->> 'filing_date_basis' = 'matched_sec_filing_not_call_date' "
    "AND v.raw_payload ->> 'fiscal_period_source' = 'SEC_EDGAR_Fundamentals' "
    "AND COALESCE(v.raw_payload ->> 'fiscal_period_accession', '') <> '' "
    "AND v.raw_payload ->> 'quarter' = v.fiscal_quarter "
    "AND v.full_text IS NOT NULL AND length(trim(v.full_text)) > 0"
)

AV_LEGACY_ROW_SQL = (
    "e.event_type = 'EARNINGS_CALL' AND e.source = 'ALPHAVANTAGE' "
    "AND COALESCE(e.raw_payload ->> 'filing_date_basis', '') <> 'matched_sec_filing_not_call_date'"
)

AV_TWIN_JOIN_SQL = (
    "v.ticker = e.ticker AND v.fiscal_quarter = e.fiscal_quarter AND v.id <> e.id AND "
    + AV_VERIFIED_PROVENANCE_SQL
)

#: The two stored answers known to be another year's call under the label asked for (#1960, finding 3;
#: found 2026-12-30). Each is named by ticker, quarter and exact text, so the right call for the same
#: quarter counts once it is stored. New ones are refused when they arrive
#: (transcript_versions.names_another_quarter); this is not a list to keep adding to.
AV_KNOWN_WRONG_CALL_SQL = (
    "e.event_type = 'EARNINGS_CALL' AND e.source = 'ALPHAVANTAGE' "
    "AND encode(sha256(convert_to(e.full_text, 'UTF8')), 'hex') = CASE "
    "WHEN e.ticker = 'HD' AND e.fiscal_quarter = '2026Q3' "
    "THEN '263462e84bea3073b76b2224970a0d629c1ec3d2de3a226d7061cd6f3b11d0ef' "
    "WHEN e.ticker = 'AMSC' AND e.fiscal_quarter = '2026Q2' "
    "THEN '367c1c7b2a39666524481f3a3d9858c5517e80b7ce2ac53e8f43051285ffdd4a' END"
)

#: When GRID first recorded that both are wrong: GitHub's time on #1960's comment 8215686709, which
#: names both and was never edited. A read as of an earlier instant did not know it.
AV_WRONG_CALLS_KNOWN_AT = datetime(2026, 12, 30, 8, 57, 40, tzinfo=timezone.utc)

#: The same for a read as of an instant before AV_WRONG_CALLS_KNOWN_AT: the two wrong calls still count.
AV_TRANSCRIPT_DATED_BEFORE_SQL = " AND NOT (" + AV_LEGACY_ROW_SQL + ") "

#: Append to a live reader's WHERE clause (it already has one): drops calls whose date is a guess, and
#: the two known wrong calls. IS NOT TRUE, because the comparison is NULL for every other row.
AV_TRANSCRIPT_DATED_SQL = AV_TRANSCRIPT_DATED_BEFORE_SQL + "AND (" + AV_KNOWN_WRONG_CALL_SQL + ") IS NOT TRUE "

# ── placeholder rows in earnings_calendar ────────────────────────────────────────────────
#
# Until migration av_event_dates_20261108, sync_earnings_events_to_calendar() copied each 10-K,
# 10-Q and transcript into earnings_calendar with the fiscal period end as earnings_date and
# reported = TRUE. No earnings came out that day. The copies have no figure and no provider
# answer, and the earnings puller sets ``reported`` only together with an actual EPS, so the
# shape is theirs alone (2026-12-30: 1,912 rows, each equal to a stored period_end).

#: Whether a row (earnings_calendar aliased ``ec``) is such a copy.
EARNINGS_CALENDAR_COPY_SQL = (
    "(ec.reported IS TRUE AND ec.eps_estimate IS NULL AND ec.eps_actual IS NULL "
    "AND ec.revenue_estimate IS NULL AND ec.revenue_actual IS NULL AND ec.raw_payload IS NULL)"
)

#: Append to a reader's WHERE clause: drops those copies.
EARNINGS_CALENDAR_REAL_ROW_SQL = " AND NOT " + EARNINGS_CALENDAR_COPY_SQL + " "

#: Whether ``ec``'s date has probably been replaced: an unreported date that a later pull did not
#: refresh, though that pull did refresh another date of the company within 21 days. In production
#: (2027-01-01) the other date was at most 16 days away in 152 of 158 cases; the next nearest was
#: 91 days, another quarter's report. It is an estimate: a pull asks ``.earnings_dates`` and
#: ``.calendar`` separately, and if one of them fails, a date only it lists is left out until it
#: answers again. The 12 hours keep one pull's own writes apart from a later pull's.
EARNINGS_CALENDAR_MOVED_SQL = (
    "(ec.reported IS NOT TRUE AND ec.eps_actual IS NULL AND ec.revenue_actual IS NULL AND EXISTS ("
    "SELECT 1 FROM earnings_calendar n WHERE n.ticker = ec.ticker "
    "AND n.earnings_date <> ec.earnings_date "
    "AND n.earnings_date BETWEEN ec.earnings_date - 21 AND ec.earnings_date + 21 "
    "AND n.pull_timestamp - ec.pull_timestamp > CAST('12 hours' AS INTERVAL) "
    "AND NOT " + EARNINGS_CALENDAR_COPY_SQL.replace("ec.", "n.") + "))"
)

#: For a reader that asks which date stands now: drops the copies and the replaced dates. Not for
#: history (the stored row stays visible there) and never for a replay: the table keeps only the
#: newest pull time per date.
EARNINGS_CALENDAR_CURRENT_ROW_SQL = (
    EARNINGS_CALENDAR_REAL_ROW_SQL + "AND NOT " + EARNINGS_CALENDAR_MOVED_SQL + " "
)
