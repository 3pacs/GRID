"""
GRID conflict resolution module.

Resolves raw_series observations into resolved_series by selecting the
highest-priority source and detecting value conflicts across sources.

Both resolve paths here drop raw rows dated after their pull through one
obs_date guard (``skip_future_observation``). That is a scoped improvement
to these two paths, mirrored in scripts/bulk_resolve.py, and not a
point-in-time pass for resolved_series: scripts that write resolved_series
directly are not guarded, and rows already stored are not re-checked.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import shlex
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from collections.abc import Sequence
from typing import Any

import pandas as pd
from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

from binance_close_contract import CANONICAL_CLOSE_SERIES, is_completed_canonical_close
from normalization.entity_map import (
    EntityMap,
    SELECTED_ROW_CAP,
    series_family,
    validate_selected_request,
)
from tiingo_symbol_contract import is_foreign_tiingo_row
from price_close_contract import (
    SPY_CLOSE_CONTRACT,
    SPY_CLOSE_SERIES,
    is_policy_capture,
)

# Default window for manual/CLI runs. The Hermes cycle passes a much smaller
# window (see scripts/hermes_operator.py::RESOLUTION_CYCLE_LOOKBACK_DAYS) plus
# a watermark, because it runs every 5 minutes and cannot afford a 30-day scan.
DEFAULT_LOOKBACK_DAYS: int = 30

# Backfill chunk width. Chunking bounds each transaction and isolates a
# failure to one slice; it is not a performance knob. The cold-heap-read
# theory it was originally sized against was wrong: before _window_bounds,
# a 7-day chunk (ops-exec run 34551047779) and a 1-day chunk (run
# 34619633738) both died at the same 600s statement timeout, because the
# window never reached the planner as an index bound and every chunk
# scanned the whole table regardless of its width.
DEFAULT_BACKFILL_CHUNK_DAYS: int = 1

# Floor for adaptive chunk narrowing. A chunk that outgrows the statement
# timeout is halved and retried rather than skipped; this is where splitting
# stops being the answer. Measured 2026-09-11: with the window reaching the
# planner as an index bound, most days resolve in ~8 min, but heavy days
# (2026-04-05 was the first) still exceed the 600s statement timeout.
MIN_BACKFILL_CHUNK_SECONDS: int = 3600  # one hour

# Width of one slice of the distinct-series_id scan. This bounds how long a
# single transaction lives; it is not a throughput knob, and the total work is
# unchanged.
#
# Measured on griddb 2026-09-14 (raw_series: 511 GB, 1.93e9 rows, ten indexes
# totalling ~344 GB). Sampling pg_stat_activity every 20s caught the rolling
# 2-day scan mid-flight at 371s, 391s and 411s, waiting on IO:DataFileRead
# throughout. Re-running the identical 2-day window ~2 minutes later took
# 33.9s — the same pages, now cached. So the cost is cold heap reads: ~400s
# cold against ~34s warm, for 246,093 rows yielding 9,636 distinct series.
#
# Why that matters beyond latency: while one statement runs, its backend holds
# an xmin, and CREATE/DROP INDEX CONCURRENTLY wait for every transaction older
# than themselves. A 400s scan is a 400s window in which no concurrent DDL on
# any table in this database can finish — which is what defeated the
# analytical_snapshots index work on 2026-09-13 (DROP INDEX CONCURRENTLY timed
# out at 719s and 360s).
#
# 4 hours puts a cold slice near 30s at the rate above, so a 2-day window
# becomes 12 statements of ~30s rather than one of ~400s.
DISTINCT_SCAN_SLICE_HOURS: int = 4

# Floor on the per-statement timeout a budgeted scan gives one slice.
#
# A budgeted scan caps each slice at the budget it has left, so the scan as a
# whole cannot outlive its budget — without that, a single slice could sit on
# _RESOLVE_STATEMENT_TIMEOUT_MS (10 minutes) and blow through the step timeout
# the budget exists to stay inside, which puts the run straight back on the
# orphaned-thread-plus-24h-blacklist path. The floor keeps the last slice of a
# nearly-spent budget from being handed a timeout too short to be worth
# starting; it is why worst-case scan time is budget + this, not budget.
#
# 60s against the ~34s cold slice measured on griddb (411s / 12 slices) is
# roughly 2x headroom.
MIN_SCAN_SLICE_TIMEOUT_S: int = 60


def _is_statement_timeout(exc: BaseException) -> bool:
    """True when a failure is the statement timeout that narrowing can fix.

    Only a window too large to finish inside ``statement_timeout`` is helped
    by a smaller window. A schema error or a dropped connection repeats at
    every width, so narrowing those would burn the whole split budget on a
    failure that was never about size.
    """
    blob = f"{type(exc).__name__} {exc}".lower().replace("_", "")
    return (
        "querycanceled" in blob
        or "statementtimeout" in blob
        or "canceling statement due to statement timeout" in blob
    )


# Two values are considered conflicting if they differ by more than 0.5%
CONFLICT_THRESHOLD: float = 0.005

# Per-family thresholds for features with different volatility profiles
FAMILY_CONFLICT_THRESHOLDS: dict[str, float] = {
    "vol": 0.02,         # VIX and volatility features: 2%
    "commodity": 0.015,  # Commodities: 1.5%
    "crypto": 0.03,      # Crypto: 3%
    "equity": 0.01,      # Equity indices/ETFs: 1%
    "alternative": 0.05, # Alt data (weather, patents): 5%
    "flows": 0.02,       # Capital flows: 2%
    "systemic": 0.02,    # Systemic risk: 2%
    "trade": 0.02,       # Trade data: 2%
}


def _as_datetime(value: datetime | date) -> datetime:
    """Normalise a date or datetime bound to an aware datetime.

    A bound without a time zone is UTC. A naive one would be read in the
    database session's time zone, so the same ``--since`` could name a
    different instant on another connection.
    """
    if not isinstance(value, datetime):
        value = datetime(value.year, value.month, value.day)
    return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)


def _window_bounds(
    since: datetime | None,
    until: datetime | None,
    lookback_days: int,
) -> dict[str, Any]:
    """Resolve the pull_timestamp window into two plain bound parameters.

    Both statements that scan ``raw_series`` compare ``pull_timestamp``
    directly against ``:since`` and ``:until`` so the planner can use them
    as index bounds. They used to carry the window inline instead::

        rs.pull_timestamp >= COALESCE(CAST(:since AS timestamptz),
                                      NOW() - :lookback * INTERVAL '1 day')
        AND (CAST(:until AS timestamptz) IS NULL
             OR rs.pull_timestamp < CAST(:until AS timestamptz))

    psycopg2 renders a naive datetime as ``timestamp without time zone``,
    and ``timestamp -> timestamptz`` is STABLE — its result depends on the
    session TimeZone — so it is not folded to a constant at plan time.
    Wrapped in COALESCE and in the ``IS NULL OR`` disjunction, that left
    the planner no usable bound on the backfill path: it chose a full
    sequential scan of ``raw_series`` (~1.93B rows) for every chunk, no
    matter how narrow. Chunk width never entered the cost, which is why a
    1-day chunk and a 7-day chunk both died at the same 600s statement
    timeout (ops-exec runs 34551047779 and 34619633738).

    The rolling cycle never showed the fault. With both parameters NULL
    the disjunction folds away and the lower bound becomes
    ``now() - interval``, which the planner does use as an index bound —
    hence 2.2s for the live 2-day window against 600s for every backfill
    chunk.

    ``until`` stays optional: ``COALESCE(:until, 'infinity'::timestamptz)``
    in the SQL keeps the upper end unbounded when it is None, without the
    ``IS NULL OR`` that defeated the index. Both forms were checked on a
    ``raw_series``-shaped table and both bounds land in ``Index Cond``.

    A caller-supplied ``since`` is passed through untouched. An operator's
    ``--since 2026-04-04`` arrives here already as 00:00 UTC, because
    ``resolve_range`` runs it through ``_as_datetime``. The default is
    UTC-aware too, so the rolling window stays anchored to an absolute
    instant the way the server-side ``NOW()`` it replaces was.
    """
    if since is None:
        since = datetime.now(timezone.utc) - timedelta(days=lookback_days)
    return {"since": since, "until": until}


def _normalise_series_ids(series_ids: Sequence[str] | None) -> list[str] | None:
    """Validate an operator-supplied series filter; None means no filter."""
    if series_ids is None:
        return None
    if isinstance(series_ids, str):
        raise TypeError("series_ids must be a sequence of strings, not one string")
    out = sorted({str(sid).strip() for sid in series_ids})
    if not out or any(not sid for sid in out):
        raise ValueError("series_ids must be non-empty strings")
    return out


def _normalise_obs_since(obs_since: date | datetime | None) -> date | None:
    """Validate an operator-supplied observation-date floor."""
    if obs_since is None:
        return None
    if isinstance(obs_since, datetime):
        return obs_since.date()
    if isinstance(obs_since, date):
        return obs_since
    raise TypeError("obs_since must be a date")


class _ResolvedBatchError(RuntimeError):
    """A failed batch with a conservative transaction outcome."""

    def __init__(self, outcome: str, cause: Exception):
        super().__init__(f"resolved batch {outcome}: {type(cause).__name__}: {cause}")
        self.outcome = outcome


def _flush_batch(engine: Engine, batch: list[dict]) -> int | None:
    """Return a confirmed insert count, or None when the driver cannot provide one.

    A raised _ResolvedBatchError carries not_started, rolled_back or unknown;
    a failed transaction exit cannot distinguish commit from cleanup failure.
    """
    if not batch:
        return 0
    manager = None
    conn = None
    count = None
    try:
        manager = engine.begin()
        conn = manager.__enter__()
    except Exception as exc:
        # A failure while entering may occur after the server has acted.
        raise _ResolvedBatchError("unknown" if manager is not None else "not_started", exc) from exc
    try:
        result = conn.execute(
            text(
                "INSERT INTO resolved_series "
                "(feature_id, obs_date, release_date, vintage_date, "
                "value, source_priority_used, conflict_flag, conflict_detail) "
                "VALUES (:fid, :od, :rd, :vd, :val, :src, :cf, :cd) "
                "ON CONFLICT (feature_id, obs_date, vintage_date) DO NOTHING"
            ),
            batch,
        )
        # Invalid or unavailable row counts do not make the transaction fail.
        # BaseException is intentionally not caught here: the outer handler
        # must first exit the transaction and then propagate the interruption.
        try:
            value = result.rowcount
            if (result.supports_sane_multi_rowcount() is True
                    and type(value) is int and 0 <= value <= len(batch)):
                count = value
        except Exception:
            count = None
    except BaseException as exc:
        try:
            suppressed = manager.__exit__(type(exc), exc, exc.__traceback__)
        except BaseException as cleanup_exc:
            if not isinstance(exc, Exception):
                raise exc from cleanup_exc
            if not isinstance(cleanup_exc, Exception):
                raise
            raise _ResolvedBatchError("unknown", exc) from exc
        if not isinstance(exc, Exception):
            raise
        if suppressed:
            raise _ResolvedBatchError("unknown", exc) from exc
        raise _ResolvedBatchError("rolled_back", exc) from exc
    # A sane count remains provisional until transaction exit succeeds.
    try:
        manager.__exit__(None, None, None)
    except Exception as exc:
        raise _ResolvedBatchError("unknown", exc) from exc
    return count


def _vintage_of(pull_timestamp: Any) -> Any:
    """The vintage/release date the bulk path stores for a raw row.

    Unchanged from the inline expression it replaced: the pull timestamp's
    own calendar date (timestamptz arrives in the session time zone).
    """
    return pull_timestamp.date() if hasattr(pull_timestamp, "date") else pull_timestamp


# ---------------------------------------------------------------------------
# obs_date against the pull: observations, declared local dates, event dates
# ---------------------------------------------------------------------------
#
# Scope. This is a scoped improvement to the two resolver paths in this module
# (resolve_pending's workers and resolve_selected_rows), mirrored in SQL by
# scripts/bulk_resolve.py. It is not a point-in-time pass for resolved_series
# as a whole: other scripts still write resolved_series directly, and rows
# already stored are not re-checked.
#
# A raw row is one of two different kinds, and the guard keeps them apart:
#
# * An OBSERVATION: obs_date is the day the value was observed, so it cannot
#   be later than the pull. Live counter-examples it stops: FinBERT scores
#   dated 3018, Open-Meteo forecast days stored as daily weather
#   (ingestion/physical/weather_puller.py reads the /forecast endpoint), and
#   ephemeris rows computed to 2100. Resolved, such a row gets vintage_date =
#   its pull date, so a FIRST_RELEASE read serves a forecast as the first
#   release and an unbounded "latest" read serves a value nobody had observed.
# * An EVENT-DATED row (EVENT_DATED_SERIES): obs_date is the date of a
#   scheduled event, such as an earnings report or a hearing. It lies ahead
#   of the pull by design and is not an observation of that day.
#
# Each row gets one verdict against the UTC calendar date of its pull
# (see obs_date_verdict):
#
#   on_or_before_pull    obs_date <= pull date                     resolved
#   declared_local_date  +1, series in LOCAL_DATE_SERIES           resolved
#   event_dated          any distance ahead, EVENT_DATED_SERIES    resolved
#   ambiguous_next_day   +1, not declared                          quarantined
#   future               +2 or more, or past a declared +1         skipped
#   unjudged             a clock unreadable                        resolved
#
# Quarantined and skipped rows are counted per series family, under
# ``ambiguous_next_day`` and ``future_obs_skipped``.

#: Days an observation's obs_date may run past the UTC date of its pull.
FUTURE_OBS_TOLERANCE_DAYS: int = 0

#: Days a declared local-date observation (LOCAL_DATE_SERIES) may run past it.
LOCAL_DATE_TOLERANCE_DAYS: int = 1

#: Observations stamped with a local calendar date in a zone ahead of UTC,
#: where a fresh row can carry tomorrow's UTC date. Only these get
#: ``LOCAL_DATE_TOLERANCE_DAYS``; an undeclared +1 row is quarantined, never
#: passed. Each entry is ``(name, full-match series_id pattern, writer,
#: zone, why)``. Add a feed only with the writer line that sets obs_date
#: from the local date. A local date alone is not enough: the feed must be
#: able to publish in the local hours that fall before UTC midnight.
LOCAL_DATE_SERIES: tuple[tuple[str, str, str, str, str], ...] = (
    (
        "taipei_mnd_pla_activity",
        r"pla_activity:[a-z_]+",
        "ingestion/altdata/rocaf_pla_activity.py",
        "Asia/Taipei",
        "parse_report sets report_date from the MND daily update's own date, "
        "with counts as of 06:00 UTC+8 that day, and save() writes it as "
        "obs_date. An update posted before 08:00 Taipei is posted before "
        "00:00 UTC. Rows are written once per report date, so a quarantined "
        "report would never be written again.",
    ),
    (
        "shanghai_gold_exchange",
        r"sge:[a-z_]+",
        "ingestion/altdata/sge_premium.py",
        "Asia/Shanghai",
        "_extract_date takes obs_date from the akshare quote board's date "
        "column, a Beijing date, and the anchor date is the SGE leg's date. "
        "Beijing's calendar date is a day ahead of UTC from 16:00 to 24:00 "
        "UTC, and the SGE night session (20:00 to 02:30 Beijing) trades "
        "under the next trading date.",
    ),
)

#: Event-dated series: obs_date is a scheduled event date, so it lies ahead
#: of the pull by design. These are not observations and pass the guard as a
#: different kind of row. Each entry is ``(name, full-match series_id
#: pattern, writer, why)``. Keep the patterns narrow. A family that only
#: sometimes writes ahead (a forecast stored as an observation, an ephemeris
#: table computed to 2100, a USASpending start date) does not belong here.
#:
#: Passing the guard does not make a family a model input. None of these is
#: mapped in normalization/entity_map.py today; their readers use raw_series
#: or the earnings_calendar table directly.
EVENT_DATED_SERIES: tuple[tuple[str, str, str, str], ...] = (
    (
        "earnings_calendar_estimate",
        r"EARNINGS:[^:]+:estimate",
        "ingestion/altdata/earnings_calendar.py",
        "EarningsCalendarPuller._store_raw_vintages keys the consensus EPS "
        "estimate to the report date (obs_date = earn_date). yfinance "
        "Ticker.earnings_dates lists the upcoming quarters, so the estimate "
        "for the next report is stored before the report happens. The "
        "matching ':actual' rows exist only once reported and are "
        "observations.",
    ),
    (
        "earnings_eps_estimate",
        r"earnings:[^:]+:eps_estimate",
        "ingestion/altdata/earnings_puller.py",
        "EarningsPuller._process_earnings_dates stores 'EPS Estimate' at the "
        "Ticker.earnings_dates index date, upcoming quarters included. The "
        "FMP writer of the same ids stores past report dates only. Actuals, "
        "surprises and beat flags are observations.",
    ),
    (
        "legislation_hearing",
        r"LEGISLATION:[^:]+:hearing",
        "ingestion/altdata/legislation.py",
        "LegislationPuller.pull_hearings stores scheduled committee hearings "
        "up to 14 days ahead (cutoff_future in _fetch_hearings), with "
        "obs_date = the hearing date. Bill-action and vote rows are dated by "
        "the action and are observations.",
    ),
)


def _full_match_any(entries: tuple[tuple[str, ...], ...]) -> Any:
    """One compiled full-match alternation over the entries' patterns."""
    return re.compile("|".join("(?:" + entry[1] + ")" for entry in entries))


_LOCAL_DATE_RE = _full_match_any(LOCAL_DATE_SERIES)
_EVENT_DATED_RE = _full_match_any(EVENT_DATED_SERIES)


def is_local_date_series(series_id: Any) -> bool:
    """True for a declared local-date observation series (LOCAL_DATE_SERIES)."""
    return isinstance(series_id, str) and _LOCAL_DATE_RE.fullmatch(series_id) is not None


def is_event_dated_series(series_id: Any) -> bool:
    """True for an event-dated series (EVENT_DATED_SERIES), not an observation."""
    return isinstance(series_id, str) and _EVENT_DATED_RE.fullmatch(series_id) is not None


def _calendar_date(value: Any) -> date | None:
    """A date, datetime or ISO string as a calendar date; None when unreadable.

    A datetime keeps its own calendar date (an obs_date is a label, not an
    instant, so it is not shifted to UTC).
    """
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str) and len(value) >= 10:
        try:
            return date.fromisoformat(value[:10])
        except ValueError:
            return None
    return None


def _pull_date_utc(pull_timestamp: Any) -> date | None:
    """The UTC calendar date of a pull; a naive timestamp is taken as UTC."""
    if isinstance(pull_timestamp, datetime):
        if pull_timestamp.tzinfo is not None and pull_timestamp.utcoffset() is not None:
            return pull_timestamp.astimezone(timezone.utc).date()
        return pull_timestamp.date()
    if isinstance(pull_timestamp, date):
        return pull_timestamp
    return None


def obs_date_verdict(series_id: Any, obs_date_val: Any, pull_timestamp: Any) -> str:
    """Classify one raw row's obs_date against the UTC date of its pull.

    Returns one of ``on_or_before_pull``, ``declared_local_date``,
    ``event_dated``, ``unjudged`` (all resolved), ``ambiguous_next_day``
    (quarantined) or ``future`` (skipped). See the table above.

    ``unjudged`` means a clock could not be read. raw_series stores both
    clocks as typed NOT NULL columns, so that is a test or caller artefact.
    """
    obs_d = _calendar_date(obs_date_val)
    pull_d = _pull_date_utc(pull_timestamp)
    if obs_d is None or pull_d is None:
        return "unjudged"
    ahead = (obs_d - pull_d).days
    if ahead <= FUTURE_OBS_TOLERANCE_DAYS:
        return "on_or_before_pull"
    if is_event_dated_series(series_id):
        return "event_dated"
    if ahead <= LOCAL_DATE_TOLERANCE_DAYS:
        return ("declared_local_date" if is_local_date_series(series_id)
                else "ambiguous_next_day")
    return "future"


#: Verdicts that keep a row out of resolved_series, and the summary key each
#: one is counted under.
SKIP_COUNT_KEYS: dict[str, str] = {
    "future": "future_obs_skipped",
    "ambiguous_next_day": "ambiguous_next_day",
}


def new_skip_counts() -> dict[str, dict[str, int]]:
    """Empty per-family counters, one per key in ``SKIP_COUNT_KEYS``."""
    return {key: {} for key in SKIP_COUNT_KEYS.values()}


def skip_future_observation(
    series_id: Any,
    obs_date_val: Any,
    pull_timestamp: Any,
    skipped: dict[str, dict[str, int]],
) -> bool:
    """The resolver's obs_date guard, called by both resolve paths here.

    Returns True when the row must not be resolved: its verdict is
    ``future`` or ``ambiguous_next_day``. The row is counted in
    ``skipped[<summary key>]`` under its series family
    (``entity_map.series_family``).

    Scope: it covers the rows these two paths resolve. Direct
    resolved_series writers outside this module (scripts/bulk_resolve.py
    applies the same verdict in SQL) and rows already stored are outside it.
    """
    key = SKIP_COUNT_KEYS.get(obs_date_verdict(series_id, obs_date_val, pull_timestamp))
    if key is None:
        return False
    family = series_family(series_id) if isinstance(series_id, str) else "unknown"
    bucket = skipped.setdefault(key, {})
    bucket[family] = bucket.get(family, 0) + 1
    return True


def _merge_skip_counts(
    into: dict[str, dict[str, int]], counts: dict[str, dict[str, int]] | None,
) -> None:
    """Add one set of per-family skip counts into another, in place."""
    for key, families in (counts or {}).items():
        bucket = into.setdefault(key, {})
        for family, count in (families or {}).items():
            bucket[family] = bucket.get(family, 0) + count


def _sorted_skip_counts(counts: dict[str, dict[str, int]] | None) -> dict[str, dict[str, int]]:
    """Every summary key present, each family count largest first."""
    counts = counts or {}
    return {key: dict(sorted((counts.get(key) or {}).items(), key=lambda kv: (-kv[1], kv[0])))
            for key in SKIP_COUNT_KEYS.values()}


def _warn_skips(where: str, counts: dict[str, dict[str, int]]) -> None:
    """One warning per run with the per-family counts; silent when none.

    A warning, not an error: a feed writing ahead is a data issue the run
    handled, not an application bug (CLAUDE.md log levels).
    """
    ordered = _sorted_skip_counts(counts)
    future = ordered["future_obs_skipped"]
    ambiguous = ordered["ambiguous_next_day"]
    if not future and not ambiguous:
        return
    log.warning(
        "{w}: skipped {n} future-dated raw row(s) (obs_date 2+ days past the "
        "UTC pull date, or past a declared local date), by series family: {f}; "
        "quarantined {m} undeclared next-day row(s) (obs_date = UTC pull date "
        "+ 1, series not in LOCAL_DATE_SERIES), by series family: {a}",
        w=where, n=sum(future.values()), f=future,
        m=sum(ambiguous.values()), a=ambiguous,
    )


def _split_by_vintage(sources: list[dict]) -> list[list[dict]]:
    """Group one (series_id, obs_date)'s raw candidates by vintage date.

    Each group is ordered newest pull first (then highest raw id), so
    ``Resolver._select_source_winner``'s stable priority sort breaks ties
    between equal-priority rows deterministically: the latest observation
    known on that vintage day wins, rather than whatever row order the
    database returned. Groups are returned oldest vintage first.
    """
    groups: dict[Any, list[dict]] = {}
    for source in sources:
        groups.setdefault(_vintage_of(source["pull_timestamp"]), []).append(source)
    ordered: list[list[dict]] = []
    for vintage in sorted(groups):
        group = groups[vintage]
        group.sort(key=lambda s: s.get("raw_id") or 0, reverse=True)
        group.sort(key=lambda s: s["pull_timestamp"], reverse=True)
        ordered.append(group)
    return ordered


def _resolve_spy_close_receipt(
    engine: Engine, feature_id: int, obs_date: date, sources: list[dict]
) -> int:
    """Atomically write one new resolved close and its exact raw-row receipt.

    A collision with an existing vintage is intentionally not promoted: its
    original raw winner is unknown, even if the numeric value happens to match.
    """
    eligible = [
        source for source in sources
        if source["source_name"].lower() == "yfinance"
        and isinstance(source["value"], (int, float))
        and math.isfinite(float(source["value"]))
        and source["value"] > 0
        and is_policy_capture(source["raw_payload"], obs_date, source["pull_timestamp"])
    ]
    if not eligible:
        return 0
    winner = min(eligible, key=lambda source: (source["pull_timestamp"], source["raw_id"]))
    vintage = winner["pull_timestamp"].astimezone(timezone.utc).date()
    with engine.begin() as conn:
        resolved = conn.execute(text("""
            INSERT INTO resolved_series
                (feature_id, obs_date, release_date, vintage_date, value,
                 source_priority_used, conflict_flag)
            VALUES (:fid, :od, :vd, :vd, :val, :src, FALSE)
            ON CONFLICT (feature_id, obs_date, vintage_date) DO NOTHING
            RETURNING id
        """), {"fid": feature_id, "od": obs_date, "vd": vintage,
                "val": winner["value"], "src": winner["source_id"]}).fetchone()
        if not resolved:
            return 0
        receipt = conn.execute(text("""
            INSERT INTO astrogrid.price_close_receipt
                (contract_version, raw_series_id, resolved_series_id, feature_id,
                 obs_date, price_basis, available_at, value)
            VALUES (:contract, :raw_id, :resolved_id, :fid, :od, :basis,
                    :available_at, :val)
            RETURNING id
        """), {"contract": SPY_CLOSE_CONTRACT, "raw_id": winner["raw_id"],
                "resolved_id": resolved[0], "fid": feature_id, "od": obs_date,
                "basis": SPY_CLOSE_SERIES,
                "available_at": winner["pull_timestamp"], "val": winner["value"]}).fetchone()
        if not receipt:
            raise RuntimeError("SPY close resolved without receipt")
    return 1


class Resolver:
    """Resolves raw observations into canonical resolved_series rows.

    For each (series_id, obs_date) combination across multiple sources,
    determines the winning value using source priority and flags conflicts
    when values diverge beyond the configured threshold.

    Attributes:
        engine: SQLAlchemy engine for database operations.
    """

    def __init__(self, db_engine: Engine) -> None:
        """Initialise the resolver.

        Parameters:
            db_engine: SQLAlchemy engine connected to the GRID database.
        """
        self.engine = db_engine
        log.info("Resolver initialised")

    @staticmethod
    def _select_source_winner(sources: list[dict], family: str) -> tuple[dict, bool, str | None]:
        """Shared priority/conflict arithmetic; bulk ordering remains unchanged."""
        sources.sort(key=lambda s: s["priority_rank"])
        winner = sources[0]
        threshold = FAMILY_CONFLICT_THRESHOLDS.get(family, CONFLICT_THRESHOLD)
        conflict_flag = False
        conflict_detail = None
        if len(sources) > 1:
            ref_val = winner["value"]
            for source in sources[1:]:
                if ref_val != 0:
                    pct_diff = abs(source["value"] - ref_val) / abs(ref_val)
                else:
                    pct_diff = float("inf") if source["value"] != 0 else 0.0
                if pct_diff > threshold:
                    conflict_flag = True
                    break
            if conflict_flag:
                conflict_detail = json.dumps({
                    "sources": [{"source_name": s["source_name"], "source_id": s["source_id"],
                                 "value": s["value"], "priority_rank": s["priority_rank"]}
                                for s in sources],
                    "threshold": threshold, "family": family,
                })
        return winner, conflict_flag, conflict_detail

    def resolve_selected_rows(
        self, selections: list[dict] | None, raw_rows: list[dict],
        registry_rows: list[dict], source_rows: list[dict], *, as_of: datetime,
        start_date: date, vintage_policy: str = "LATEST_AS_OF",
    ) -> dict:
        """Resolve a finite supplied batch without I/O, registration or persistence.

        The caller must obtain registry/catalog/raw inputs independently. This
        routine does not attest their custody. It constructs rows for the existing
        resolved schema; an API read must never invoke a writer on its behalf.
        Storage vintages are UTC pull dates, not provider publication instants.

        Two date bounds apply, and they answer different questions. The replay
        window (``start_date <= obs_date <= as_of`` and ``pull <= as_of``)
        keeps a PIT replay to what was observable at its cutoff, and runs
        first. The obs_date guard (``skip_future_observation``, shared with
        ``resolve_pending``) then judges each row against its own pull,
        wherever the cutoff is: see ``obs_date_verdict``. A row must pass
        both, so an event-dated series still cannot pass the cutoff here.
        Skipped and quarantined rows are counted per series family in
        ``future_obs_skipped`` and ``ambiguous_next_day``.
        """
        request = validate_selected_request(selections, as_of=as_of, start_date=start_date,
                                            vintage_policy=vintage_policy)
        if type(raw_rows) is not list or len(raw_rows) > SELECTED_ROW_CAP:
            raise ValueError("selected raw row cap exceeded")
        if type(source_rows) is not list or len(source_rows) > 7:
            raise ValueError("selected source catalog exceeds seven rows")
        sources = {}
        for row in source_rows:
            if (type(row) is not dict or type(row.get("id")) is not int or row["id"] <= 0 or
                    type(row.get("name")) is not str or type(row.get("priority_rank")) is not int or
                    row["id"] in sources):
                raise ValueError("invalid selected source catalog")
            sources[row["id"]] = row
        mapper = EntityMap.for_selected_bindings(request["selections"], registry_rows)
        families = {r["id"]: r.get("family", "") for r in registry_rows}
        selectors = {r.get("series_id"): r for r in request["selections"]
                     if r.get("series_id") is not None and r["source_key"] != "quiverquant"}
        groups = {}
        mismatches = set()
        invalid = set()
        future_skipped = new_skip_counts()
        deadline = time.monotonic() + 5.0
        for row in raw_rows:
            if time.monotonic() >= deadline:
                raise ValueError("selected resolution deadline exceeded")
            if type(row) is not dict:
                raise ValueError("raw row must be a dict")
            selection = selectors.get(row.get("series_id"))
            if selection is None:
                raise ValueError("unselected raw series")
            if row.get("pull_status") != "SUCCESS":
                continue
            observed, pulled = row.get("obs_date"), row.get("pull_timestamp")
            if (type(observed) is not date or not isinstance(pulled, datetime) or
                    pulled.tzinfo is None or pulled.utcoffset() is None):
                raise ValueError("invalid raw storage clocks")
            pulled = pulled.astimezone(timezone.utc)
            if not request["start_date"] <= observed <= request["as_of"].date() or pulled > request["as_of"]:
                continue
            if type(row.get("source_id")) is not int or row["source_id"] <= 0:
                raise ValueError("invalid raw source ID")
            source = sources.get(row["source_id"])
            key = selection["source_key"]
            if source is None or source["name"] != selection.get("expected_source_name"):
                mismatches.add(key)
                continue
            value = row.get("value")
            try:
                valid = type(value) in (int, float, Decimal) and math.isfinite(float(value))
            except (ValueError, OverflowError):
                valid = False
            if not valid:
                invalid.add(key)
                continue
            # Last admission check before grouping, as in resolve_pending, so
            # it never hides a source mismatch or an invalid value above.
            if skip_future_observation(row["series_id"], observed, pulled, future_skipped):
                continue
            group = (row["series_id"], observed, pulled.date())
            groups.setdefault(group, []).append({"value": float(value), "source_id": source["id"],
                                                "source_name": source["name"],
                                                "priority_rank": source["priority_rank"]})
        resolved = []
        reasons = {}
        for (sid, observed, vintage), candidates in groups.items():
            selection = selectors[sid]
            key = selection["source_key"]
            fid = mapper.get_feature_id(sid)
            if fid is None or key in mismatches or key in invalid:
                continue
            # The storage key has only day precision. Contradictory same-day
            # values cannot be assigned an invented intraday vintage/order.
            if len({r["value"] for r in candidates}) > 1:
                invalid.add(key)
                continue
            winner, conflict, detail = self._select_source_winner(candidates, families[fid])
            resolved.append({"feature_id": fid, "obs_date": observed, "release_date": vintage,
                             "vintage_date": vintage, "value": winner["value"],
                             "source_priority_used": winner["source_id"], "conflict_flag": conflict,
                             "conflict_detail": detail})
            reasons[key] = "resolved_observation"
        # Refuse an entire selector if any same-day group was contradictory.
        bad_features = {r.get("feature_id") for r in request["selections"]
                        if r["source_key"] in invalid | mismatches}
        resolved = [r for r in resolved if r["feature_id"] not in bad_features]
        status = []
        for row in request["selections"]:
            key = row["source_key"]
            if key == "quiverquant":
                reason = "resolver_unsupported"
            elif row.get("series_id") is None or row.get("expected_source_name") is None:
                reason = "selection_missing"
            elif mapper.get_feature_id(row["series_id"]) is None:
                reason = "mapping_missing"
            elif key in mismatches:
                reason = "source_mismatch"
            elif key in invalid:
                reason = "invalid_value"
            else:
                reason = reasons.get(key, "no_resolved_row")
            status.append({"source_key": key, "status": "available" if reason == "resolved_observation"
                           else "unavailable", "reason": reason})
        _warn_skips("Selected resolution", future_skipped)
        return {"resolved_rows": resolved, "selections": status,
                "storage_clock": "pull_date_not_provider_publication", "persisted": False,
                **_sorted_skip_counts(future_skipped)}

    # Bulk resolution scans tens of millions of raw_series rows; the
    # default per-statement timeout (120s, see db.get_engine) is too tight
    # for the DISTINCT scan and per-partition fetch. Raised per transaction
    # by _set_statement_timeout.
    _RESOLVE_STATEMENT_TIMEOUT_MS: int = 600_000  # 10 minutes

    def _set_statement_timeout(
        self, conn: Any, timeout_ms: int | None = None,
    ) -> None:
        """Raise (or lower) this transaction's statement_timeout.

        ``set_config(..., is_local => true)`` is ``SET LOCAL`` with a bound
        parameter. Plain ``SET`` only accepts a literal, so it would force
        the value into the SQL string — which is what .claude/rules
        forbids, and what this replaced.

        Args:
            conn: Connection inside an open transaction.
            timeout_ms: Override for this statement. Defaults to
                ``_RESOLVE_STATEMENT_TIMEOUT_MS``. A budgeted scan passes a
                smaller value so one slice cannot outlive the whole budget.
        """
        if timeout_ms is None:
            timeout_ms = self._RESOLVE_STATEMENT_TIMEOUT_MS
        conn.execute(
            text("SELECT set_config('statement_timeout', :timeout_ms, true)"),
            {"timeout_ms": str(int(timeout_ms))},
        )

    _DISTINCT_SERIES_SQL = """
        SELECT DISTINCT rs.series_id
        FROM raw_series rs
        WHERE rs.pull_status = 'SUCCESS'
          AND rs.pull_timestamp >= :since
          AND rs.pull_timestamp < COALESCE(
                :until, 'infinity'::timestamptz)
    """

    @staticmethod
    def _scan_slices(
        since: datetime,
        until: datetime | None,
        width: timedelta,
    ) -> list[tuple[datetime, datetime | None]]:
        """Split ``[since, until)`` into contiguous half-open slices.

        The last slice carries the caller's ``until`` verbatim — ``None``
        included — so an unbounded window stays unbounded. That preserves a
        real property of the single-statement version: with no upper bound,
        rows written *while* the scan runs are still seen. Capping the final
        slice at "now" instead would quietly start dropping them.

        Falls back to one unsliced pass when the bounds cannot be compared —
        an operator's naive ``--since`` against an aware ``until`` raises
        TypeError, and that combination was already broken in the SQL, so
        this is not the place to start failing on it.
        """
        if until is None:
            # Unbounded: slice forward from `since` up to now, then let the
            # final slice run to infinity as before.
            try:
                horizon = datetime.now(since.tzinfo)
            except Exception:  # pragma: no cover - defensive
                return [(since, None)]
        else:
            horizon = until

        try:
            if horizon <= since:
                return [(since, until)]
        except TypeError:
            return [(since, until)]

        slices: list[tuple[datetime, datetime | None]] = []
        start = since
        while start < horizon:
            end = start + width
            if end >= horizon:
                break
            slices.append((start, end))
            start = end
        slices.append((start, until))
        return slices

    def _scan_series_ids(
        self,
        window_params: dict[str, Any],
        scan_budget_s: float | None = None,
        open_end: datetime | None = None,
    ) -> tuple[list[str], datetime, bool]:
        """Scan the window for series_ids, stopping at ``scan_budget_s``.

        One statement over the whole window holds an xmin for its entire
        duration — measured at ~400s cold on the rolling 2-day window — and
        `CREATE`/`DROP INDEX CONCURRENTLY` anywhere in the database wait for
        every transaction older than themselves. See
        ``DISTINCT_SCAN_SLICE_HOURS``.

        The union of ``DISTINCT`` over contiguous slices is exactly
        ``DISTINCT`` over their union, so a *complete* scan returns exactly
        what one statement returned; only the transaction lifetime differs.

        ``scan_budget_s`` makes a partial scan a first-class outcome rather
        than a lost run. The Hermes cycle's per-step budget was smaller than
        a COLD scan of its own 2-day window — 240s against the 371-411s
        ops-exec run 292 measured — so the scan either finished or the whole
        step was abandoned at its timeout with nothing to show. And because
        the caller's watermark only advanced on a complete run, the next
        cycle re-scanned the same cold window with the same budget: nothing
        about the retry was more likely to succeed. Stopping at the budget
        and reporting how far the scan actually got lets the caller advance
        its watermark over the prefix that *was* enumerated, so each cycle
        makes a slice of progress instead of none.

        Warm, the same scan is 0.2s (ops-exec run 312, 13 slices, 233,664
        rows, 8,617 distinct series), so this path is a tail case — but it is
        the tail that used to cost the run everything.

        The budget is checked between slices, never inside one: a slice is
        either fully enumerated or not counted, so ``scanned_through`` never
        claims a range the scan only partly covered. Overshoot is therefore
        bounded by one slice.

        Args:
            window_params: ``since`` and optional ``until`` bounds.
            scan_budget_s: Wall seconds after which no *new* slice is
                started. None (the default, and every manual/backfill
                caller) scans the whole window as before.
            open_end: Value to report as ``scanned_through`` when the window
                has no upper bound and the scan completed. Defaults to the
                moment the scan started, which is conservative: the final
                unbounded slice sees everything up to when its statement
                runs, which is later.

        Returns:
            ``(series_ids, scanned_through, complete)``. ``scanned_through``
            is always a datetime — the exclusive upper bound of the range
            actually enumerated — so a caller can use it as a watermark
            without having to interpret None.
        """
        since = window_params["since"]
        until = window_params.get("until")
        slices = self._scan_slices(
            since, until, timedelta(hours=DISTINCT_SCAN_SLICE_HOURS)
        )
        started = time.monotonic()
        if open_end is None:
            open_end = datetime.now(getattr(since, "tzinfo", None))

        found: set[str] = set()
        scanned_through: datetime = since
        complete = False
        for index, (slice_since, slice_until) in enumerate(slices, start=1):
            slice_timeout_ms = None
            if scan_budget_s is not None:
                remaining = scan_budget_s - (time.monotonic() - started)
                slice_timeout_ms = int(
                    max(remaining, MIN_SCAN_SLICE_TIMEOUT_S) * 1000
                )
            # A transaction per slice, so SET LOCAL applies and each one ends
            # promptly. db.py's global 120s cap is far too short for even one
            # slice of this scan.
            try:
                with self.engine.begin() as conn:
                    self._set_statement_timeout(conn, slice_timeout_ms)
                    rows = conn.execute(
                        text(self._DISTINCT_SERIES_SQL),
                        {"since": slice_since, "until": slice_until},
                    ).fetchall()
            except Exception as exc:
                # A slice killed by its own timeout is the budget doing its
                # job from inside the statement. Keep the slices that already
                # landed and report the prefix — losing them is the failure
                # this whole mechanism exists to prevent.
                #
                # The FIRST slice is different: nothing completed, so there is
                # no prefix to report and nothing to salvage. Let it out, so
                # the caller sees a real (transient) failure rather than a
                # silent no-op cycle.
                if (scan_budget_s is None or index == 1
                        or not _is_statement_timeout(exc)):
                    raise
                log.warning(
                    "series_id scan slice {i}/{n} hit its {t}s statement "
                    "timeout — keeping the {i0} slice(s) already scanned "
                    "(through {w}) and resuming next cycle",
                    i=index, n=len(slices),
                    t=(slice_timeout_ms or 0) / 1000, i0=index - 1,
                    w=scanned_through,
                )
                break
            found.update(r[0] for r in rows)
            # The slice finished, so the range it covered is enumerated.
            # An open final slice reports `open_end` rather than None: the
            # caller needs a timestamp it can store as a watermark.
            scanned_through = slice_until if slice_until is not None else open_end
            if len(slices) > 1:
                log.debug(
                    "series_id scan slice {i}/{n} ({a} → {b}): {r} rows, "
                    "{t} distinct so far",
                    i=index, n=len(slices), a=slice_since,
                    b=slice_until if slice_until is not None else "∞",
                    r=len(rows), t=len(found),
                )
            if index == len(slices):
                complete = True
                break
            elapsed = time.monotonic() - started
            if scan_budget_s is not None and elapsed >= scan_budget_s:
                # Operational, not a fault: the database was slower than the
                # budget. Warning rather than error per CLAUDE.md.
                log.warning(
                    "series_id scan stopped at its {b}s budget after {e:.1f}s "
                    "({i}/{n} slices, scanned through {t}) — resolving the "
                    "prefix; the rest resumes next cycle",
                    b=scan_budget_s, e=elapsed, i=index, n=len(slices),
                    t=scanned_through,
                )
                break
        return sorted(found), scanned_through, complete

    def _distinct_series_ids(self, window_params: dict[str, Any]) -> list[str]:
        """The series_ids with data in the window, read in bounded slices.

        Unbudgeted wrapper over ``_scan_series_ids`` for callers that only
        want the ids and always scan the whole window.
        """
        return self._scan_series_ids(window_params)[0]

    def resolve_pending(
        self,
        lookback_days: int = DEFAULT_LOOKBACK_DAYS,
        workers: int = 8,
        since: datetime | date | None = None,
        until: datetime | date | None = None,
        dry_run: bool = False,
        scan_budget_s: float | None = None,
        series_ids: Sequence[str] | None = None,
        obs_since: date | None = None,
    ) -> dict[str, Any]:
        """Resolve raw_series → resolved_series using multithreaded workers.

        Fetches distinct series_ids with pending data, partitions them across
        worker threads, and each worker resolves its partition independently
        with batched inserts.

        The raw_series window is ``pull_timestamp >= since`` when a watermark
        is supplied, otherwise ``pull_timestamp >= NOW() - lookback_days``.
        Callers on a tight budget (the 5-minute Hermes cycle) pass a small
        window and/or a watermark; manual/backfill runs keep the 30-day
        default. Both bounds are bound parameters — never interpolated.

        Args:
            lookback_days: Fallback window when ``since`` is not supplied.
            workers: Number of concurrent resolver threads.
            since: Absolute lower bound on ``raw_series.pull_timestamp``
                (a persisted watermark, usually minus an overlap margin).
                Overrides ``lookback_days`` when given.
            until: Optional exclusive upper bound, used to chunk backfills.
            dry_run: Run the SELECT + grouping + conflict detection but skip
                every INSERT. ``resolved`` then counts rows that *would* be
                written. Used to measure cost before changing the cycle.
            scan_budget_s: Wall seconds the distinct-series scan may spend
                before it stops starting slices and resolves the prefix it
                enumerated. None (the default, and every manual/backfill
                caller) scans the whole window. See ``_scan_series_ids``.
            series_ids: Resolve only these raw series ids and skip the
                distinct-series scan. For an operator backfill of one feed
                (e.g. ``skew_index`` after its mapping landed) without
                re-walking every series in the window. Same per-row path,
                vintages and conflict handling as an unfiltered run.
            obs_since: Resolve only raw rows with ``obs_date >= obs_since``.
                For a backfill whose pull window also holds re-pulls of
                history already resolved (skew_index 2026-05..10 re-wrote
                1990-onward every pull, all identical values): the floor
                keeps the write to the dates actually missing instead of
                adding a duplicate vintage per pull for every past date.

        Returns:
            dict with resolved, conflicts_found, errors, series_scanned,
            duration_s, dry_run, scanned_through, scan_complete, unmapped
            (the EntityMap miss summary — see
            EntityMap.missing_feature_report), future_obs_skipped and
            ambiguous_next_day (raw rows ``skip_future_observation`` skipped
            or quarantined, counted per series family, largest first; ``{}``
            when none). Every return path carries the same keys.

            ``scanned_through`` is the exclusive upper bound of the range
            this run actually enumerated and resolved, and ``scan_complete``
            says whether that is the whole requested window. A caller keeping
            a watermark advances it to ``scanned_through``, never past it —
            that is the difference between a truncated run costing one slice
            of progress and costing all of it.

            It is an ISO-8601 **string**, not a datetime: this summary is
            written straight into JSON by several callers — the Hermes cycle
            snapshot, scripts/export_astrogrid_local_data.py's manifest — and
            only some of them pass ``default=str``.
        """
        from concurrent.futures import ThreadPoolExecutor, as_completed
        import threading

        started_at = time.monotonic()
        # Wall clock, captured before any scanning: what an unbounded window
        # is reported as having been scanned through. Conservative — the
        # final open slice actually sees rows written after this instant.
        started_utc = datetime.now(timezone.utc)
        selected_series = _normalise_series_ids(series_ids)
        obs_floor = _normalise_obs_since(obs_since)
        log.info(
            "Starting resolution (workers={w}, lookback={d}d, since={s}, "
            "until={u}, dry_run={dr}, scan_budget={b}, series_filter={f}, "
            "obs_since={o})",
            w=workers, d=lookback_days, s=since, u=until, dr=dry_run,
            b=scan_budget_s,
            f=len(selected_series) if selected_series is not None else "none",
            o=obs_floor,
        )

        # Window bounds are passed to both statements below as bound
        # parameters, as plain comparisons the planner can use as index
        # bounds. See _window_bounds for what the previous inline form
        # cost every backfill chunk.
        window_params: dict[str, Any] = _window_bounds(
            since, until, lookback_days
        )

        # Shape of "nothing was missed", so every return path below carries
        # the same keys whether or not an EntityMap was ever constructed.
        empty_unmapped: dict[str, Any] = {
            "lookups_missed": 0, "series_ids": 0,
            "unregistered_features": [], "top_series": [],
        }

        def _summary(
            resolved: int | None = 0,
            conflicts: int = 0,
            errors: int = 0,
            series: int = 0,
            unmapped: dict[str, Any] | None = None,
            scanned_through: datetime | None = None,
            scan_complete: bool = False,
            skips: dict[str, dict[str, int]] | None = None,
        ) -> dict[str, Any]:
            # A path that never reached the scan has enumerated nothing, so
            # it reports the window's own lower bound: a watermark holder
            # then advances by zero rather than over unscanned time.
            through = (
                scanned_through if scanned_through is not None
                else window_params["since"]
            )
            return {
                "resolved": resolved,
                "resolved_count_status": ("unknown" if resolved is None else
                                          "dry_run_candidates" if dry_run else "confirmed"),
                "batch_failure_outcomes": {"not_started": 0, "rolled_back": 0,
                                           "unknown": 0},
                "other_writer_outcomes_unknown": 0,
                "conflicts_found": conflicts,
                "errors": errors,
                "series_scanned": series,
                "duration_s": round(time.monotonic() - started_at, 2),
                "dry_run": dry_run,
                "scanned_through": (
                    through.isoformat() if hasattr(through, "isoformat")
                    else through
                ),
                "scan_complete": scan_complete,
                "unmapped": unmapped if unmapped is not None else dict(empty_unmapped),
                **_sorted_skip_counts(skips),
            }

        # Pre-load entity map and feature families (shared, read-only)
        try:
            entity_map = EntityMap(self.engine)
        except Exception as exc:
            log.error("Failed to load entity map: {e}", e=str(exc))
            return _summary(errors=1)
        # One price basis per feature. Candidates are resolved per series_id,
        # so two price fields mapped onto one feature race for the same
        # (feature, obs_date, vintage) and the feature's vintages alternate
        # between raw and adjusted closes (the 2026-11-08 ``*_full`` panel
        # corruption). The entity map forbids it statically; this is the
        # run-time tripwire should a mapping regress.
        mixed = getattr(entity_map, "mixed_basis_features", lambda: {})()
        if mixed:
            log.warning(
                "Resolver: {n} feature(s) are fed by more than one price basis "
                "(close + adj_close) -- their vintages will mix bases: {f}",
                n=len(mixed), f=sorted(mixed),
            )
        feature_families: dict[int, str] = {}
        try:
            with self.engine.connect() as conn:
                fam_rows = conn.execute(
                    text("SELECT id, family FROM feature_registry")
                ).fetchall()
                feature_families = {row[0]: row[1] for row in fam_rows}
        except Exception as exc:
            log.warning("Could not load feature families: {e}", e=str(exc))

        if selected_series is not None:
            # Operator filter: the worker query already restricts rows to
            # ``series_id = ANY(:sids)``, so the window scan is not needed.
            all_series = selected_series
            scanned_through = window_params["until"] or started_utc
            scan_complete = True
        else:
            log.info("Fetching distinct series_ids...")
            all_series, scanned_through, scan_complete = self._scan_series_ids(
                window_params, scan_budget_s=scan_budget_s, open_end=started_utc,
            )
        if not scan_complete:
            # Resolve exactly the prefix the scan enumerated. Without this the
            # worker fetch would still reach to the end of the window and
            # resolve rows for series the scan never listed — an arbitrary
            # subset, reported as if the whole window had been done.
            window_params = {**window_params, "until": scanned_through}
        log.info(
            "Found {n} distinct series_ids to resolve (scanned through {t}, "
            "complete={c})",
            n=len(all_series), t=scanned_through, c=scan_complete,
        )

        if not all_series:
            log.info("No pending observations to resolve")
            return _summary(
                unmapped=entity_map.missing_feature_report(),
                scanned_through=scanned_through,
                scan_complete=scan_complete,
            )

        # Partition series_ids across workers
        chunk_size = max(1, len(all_series) // workers)
        partitions = [
            all_series[i:i + chunk_size]
            for i in range(0, len(all_series), chunk_size)
        ]

        # Counters (thread-safe)
        lock = threading.Lock()
        totals = {"resolved": 0, "conflicts_found": 0, "errors": 0,
                  "batch_failure_outcomes": {"not_started": 0, "rolled_back": 0,
                                             "unknown": 0},
                  "other_writer_outcomes_unknown": 0,
                  "skips": new_skip_counts()}

        def _flush(batch: list[dict]) -> int | None:
            """Persist a batch, or just count it when dry-running."""
            if dry_run:
                return len(batch)
            return _flush_batch(self.engine, batch)

        def _resolve_partition(partition: list[str], worker_id: int) -> dict[str, Any]:
            """Resolve a partition of series_ids."""
            local = {"resolved": 0, "conflicts_found": 0, "errors": 0,
                     "batch_failure_outcomes": {"not_started": 0, "rolled_back": 0,
                                                "unknown": 0},
                     "other_writer_outcomes_unknown": 0,
                     "skips": new_skip_counts()}

            def _add_resolved(count: int | None) -> None:
                if local["resolved"] is None or count is None:
                    local["resolved"] = None
                else:
                    local["resolved"] += count
            INSERT_BATCH = 500

            # Memoise series_id -> feature_id for this partition. The loop
            # below runs once per (series_id, obs_date) group, and a live
            # 2-day window produced 569,400 groups over 18,916 distinct
            # series_ids — ~30 identical lookups each. Partitions are
            # disjoint by series_id, so a plain dict per worker is
            # lock-free and shares nothing.
            feature_ids: dict[str, int | None] = {}

            def _feature_id(series_id: str) -> int | None:
                """entity_map.get_feature_id, resolved once per series_id."""
                if series_id not in feature_ids:
                    feature_ids[series_id] = entity_map.get_feature_id(series_id)
                return feature_ids[series_id]

            spy_feature_id = (
                _feature_id(SPY_CLOSE_SERIES)
                if any(":SPY:" in sid for sid in partition) else None
            )

            try:
                with self.engine.begin() as conn:
                    self._set_statement_timeout(conn)
                    # Two fixed statements, not an optional predicate: the
                    # obs-date floor is an operator backfill option, and the
                    # rolling cycle keeps exactly the statement it always ran.
                    if obs_floor is None:
                        rows = conn.execute(text("""
                            SELECT rs.series_id, rs.obs_date, rs.value,
                                   rs.source_id, rs.pull_timestamp,
                                   sc.priority_rank, sc.name AS source_name,
                                   rs.id, rs.raw_payload
                            FROM raw_series rs
                            JOIN source_catalog sc ON rs.source_id = sc.id
                            WHERE rs.series_id = ANY(:sids)
                              AND rs.pull_status = 'SUCCESS'
                              AND rs.pull_timestamp >= :since
                              AND rs.pull_timestamp < COALESCE(
                                    :until, 'infinity'::timestamptz)
                            ORDER BY rs.series_id, rs.obs_date, sc.priority_rank ASC
                        """), {"sids": partition, **window_params}).fetchall()
                    else:
                        rows = conn.execute(text("""
                            SELECT rs.series_id, rs.obs_date, rs.value,
                                   rs.source_id, rs.pull_timestamp,
                                   sc.priority_rank, sc.name AS source_name,
                                   rs.id, rs.raw_payload
                            FROM raw_series rs
                            JOIN source_catalog sc ON rs.source_id = sc.id
                            WHERE rs.series_id = ANY(:sids)
                              AND rs.pull_status = 'SUCCESS'
                              AND rs.pull_timestamp >= :since
                              AND rs.pull_timestamp < COALESCE(
                                    :until, 'infinity'::timestamptz)
                              AND rs.obs_date >= :obs_since
                            ORDER BY rs.series_id, rs.obs_date, sc.priority_rank ASC
                        """), {"sids": partition, **window_params,
                               "obs_since": obs_floor}).fetchall()

                # Group by (series_id, obs_date)
                groups: dict[tuple[str, Any], list[dict]] = {}
                for row in rows:
                    if is_foreign_tiingo_row(row[0], row[6], row[1]):
                        continue  # another instrument's price (tiingo_symbol_contract)
                    # Last admission check before grouping, as in
                    # resolve_selected_rows: see obs_date_verdict.
                    if skip_future_observation(row[0], row[1], row[4],
                                               local["skips"]):
                        continue
                    key = (row[0], row[1])
                    if key not in groups:
                        groups[key] = []
                    groups[key].append({
                        "value": row[2], "source_id": row[3],
                        "pull_timestamp": row[4], "priority_rank": row[5],
                        "source_name": row[6],
                        "raw_id": row[7] if len(row) > 7 else None,
                        "raw_payload": row[8] if len(row) > 8 else None,
                    })

                # Resolve and batch insert
                insert_batch: list[dict] = []

                for (series_id, obs_date_val), sources in groups.items():
                    feature_id = _feature_id(series_id)
                    if feature_id is None:
                        continue

                    if spy_feature_id is not None and feature_id == spy_feature_id:
                        # Only the exact unadjusted SPY close can earn a
                        # receipt. Adjusted-close/other mapped series must not
                        # occupy its vintage before the verified writer does.
                        if series_id == SPY_CLOSE_SERIES:
                            eligible = any(is_policy_capture(
                                s["raw_payload"], obs_date_val, s["pull_timestamp"]
                            ) for s in sources)
                            if eligible:
                                if dry_run:
                                    _add_resolved(1)
                                else:
                                    try:
                                        count = _resolve_spy_close_receipt(
                                            self.engine, feature_id, obs_date_val, sources
                                        )
                                    except Exception:
                                        # Its transaction may have committed before
                                        # exit failed; do not report a confirmed zero.
                                        local["resolved"] = None
                                        local["other_writer_outcomes_unknown"] += 1
                                        raise
                                    _add_resolved(count)
                        continue

                    if series_id in CANONICAL_CLOSE_SERIES:
                        # A provisional or legacy unmarked Binance row must
                        # never become a canonical BTC/ETH daily close merely
                        # because its observation date is current.
                        sources = [s for s in sources if is_completed_canonical_close(
                            s["raw_payload"], obs_date_val, s["pull_timestamp"]
                        )]
                        if not sources:
                            continue

                    family = feature_families.get(feature_id, "")
                    # One candidate per pull-date vintage, as resolve_selected_rows
                    # already does. A window holding several vintages of one
                    # (series, obs_date) used to collapse them into a single
                    # winner, tie-broken arbitrarily among equal-priority rows;
                    # when that winner's vintage already existed the insert hit
                    # ON CONFLICT DO NOTHING and the newer vintage was dropped,
                    # then never revisited once the watermark moved past it.
                    # 2026-10-27 sp500_full lost its POLICY_ELIGIBLE close
                    # (pulled 10-28 13:31Z) this way, as did ~1/3 of that batch.
                    for vintage_sources in _split_by_vintage(sources):
                        winner, conflict_flag, conflict_detail = self._select_source_winner(
                            vintage_sources, family
                        )
                        if conflict_flag:
                            local["conflicts_found"] += 1

                        release_dt = _vintage_of(winner["pull_timestamp"])

                        insert_batch.append({
                            "fid": feature_id, "od": obs_date_val,
                            "rd": release_dt, "vd": release_dt,
                            "val": winner["value"], "src": winner["source_id"],
                            "cf": conflict_flag, "cd": conflict_detail,
                        })

                        if len(insert_batch) >= INSERT_BATCH:
                            _add_resolved(_flush(insert_batch))
                            insert_batch = []

                # Flush remaining
                if insert_batch:
                    _add_resolved(_flush(insert_batch))

                log.info("Worker {w}: resolved={r}, conflicts={c}{d}",
                         w=worker_id, r=local["resolved"],
                         c=local["conflicts_found"],
                         d=" (dry run — nothing written)" if dry_run else "")

            except Exception as exc:
                log.error("Worker {w} failed: {e}", w=worker_id, e=str(exc))
                local["errors"] += 1
                if isinstance(exc, _ResolvedBatchError):
                    local["batch_failure_outcomes"][exc.outcome] += 1
                    if exc.outcome == "unknown":
                        local["resolved"] = None

            with lock:
                for k in ("conflicts_found", "errors"):
                    totals[k] += local[k]
                if totals["resolved"] is None or local["resolved"] is None:
                    totals["resolved"] = None
                else:
                    totals["resolved"] += local["resolved"]
                for outcome, count in local["batch_failure_outcomes"].items():
                    totals["batch_failure_outcomes"][outcome] += count
                totals["other_writer_outcomes_unknown"] += local["other_writer_outcomes_unknown"]
                _merge_skip_counts(totals["skips"], local["skips"])

            return local

        # Launch workers
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {
                pool.submit(_resolve_partition, part, i): i
                for i, part in enumerate(partitions)
            }
            for future in as_completed(futures):
                worker_id = futures[future]
                try:
                    future.result()
                except Exception as exc:
                    log.error("Worker {w} raised: {e}", w=worker_id, e=str(exc))
                    totals["errors"] += 1

        # One line for the whole run instead of one warning per group:
        # EntityMap counts its misses and reports them here.
        unmapped = entity_map.missing_feature_report()
        if unmapped["lookups_missed"]:
            # Actionable population first: a mapped name missing from
            # feature_registry drops rows until it is registered. Series
            # with no entity_map entry are, in the bulk, entity-grained
            # feeds read from raw_series directly (see
            # EntityMap.missing_feature_report).
            # WARNING only when rows are actually being dropped (a mapped name
            # absent from feature_registry). A run whose only misses are
            # unmapped ids is the steady state (entity-grained feeds read
            # from raw_series directly) and is reported at INFO, with the
            # same full detail, so the line stays greppable without making
            # every cycle a warning.
            log.log(
                "WARNING" if (unmapped.get("mapped_unregistered_count", 0)
                              or unmapped.get("unregistered_features")) else "INFO",
                "Resolution: {m} series_id(s) mapped to {u} feature name(s) "
                "missing from feature_registry (rows dropped until registered): "
                "{names}; {s} series_id(s) have no entity_map entry, by family: "
                "{fam}; {n} lookup(s) skipped. Worst offenders: {top}",
                m=unmapped.get("mapped_unregistered_count", 0),
                u=len(unmapped["unregistered_features"]),
                names=unmapped["unregistered_features"][:10],
                s=unmapped.get("no_mapping_series_ids", unmapped["series_ids"]),
                fam=unmapped.get("by_family", [])[:8],
                n=unmapped["lookups_missed"], top=unmapped["top_series"],
            )

        _warn_skips("Resolution", totals["skips"])

        summary = _summary(
            resolved=totals["resolved"],
            conflicts=totals["conflicts_found"],
            errors=totals["errors"],
            series=len(all_series),
            unmapped=unmapped,
            scanned_through=scanned_through,
            scan_complete=scan_complete,
            skips=totals["skips"],
        )
        summary["batch_failure_outcomes"] = totals["batch_failure_outcomes"]
        summary["other_writer_outcomes_unknown"] = totals["other_writer_outcomes_unknown"]
        log.info(
            "Resolution {k} — resolved={r}, conflicts={c}, errors={e}, "
            "series={s}, future_skipped={f}, next_day_quarantined={q}, "
            "scanned through {w}, {t}s{d}",
            k="complete" if scan_complete else "partial (budget)",
            r=summary["resolved"], c=summary["conflicts_found"],
            e=summary["errors"], s=summary["series_scanned"],
            f=sum(summary["future_obs_skipped"].values()),
            q=sum(summary["ambiguous_next_day"].values()),
            w=summary["scanned_through"], t=summary["duration_s"],
            d=" (dry run — nothing written)" if dry_run else "",
        )
        return summary

    def _resolve_window(
        self,
        since: datetime,
        until: datetime,
        workers: int,
        dry_run: bool,
        totals: dict[str, Any],
        series_ids: Sequence[str] | None = None,
        obs_since: date | None = None,
    ) -> None:
        """Resolve one window, halving it and retrying on a statement timeout.

        A window that outgrows ``statement_timeout`` used to be recorded in
        ``failed_ranges`` and skipped, and nothing ever went back for it — so
        a backfill reported success having silently dropped every day too
        heavy to finish. Observed live on 2026-09-11: the very second chunk of
        the April→September walk (2026-04-05) died at the 600s timeout and the
        walk moved on as if it had not.

        Narrowing is the fix rather than a bigger timeout because it is
        self-correcting: whatever the true cost of a day, halving reaches a
        width that fits, and a day that is merely twice as heavy as its
        neighbour costs one extra attempt instead of a raised ceiling for
        everything. Splitting stops at ``MIN_BACKFILL_CHUNK_SECONDS``, below
        which a timeout is no longer about window size and is recorded for a
        human.

        Only a timeout is narrowed (see ``_is_statement_timeout``); any other
        failure repeats at every width, so it is recorded once and the walk
        continues.

        Accumulates into ``totals`` in place; returns nothing.
        """
        span_s = (until - since).total_seconds()
        chunk_t0 = time.monotonic()
        log.info("Resolving chunk {a} → {b}", a=since, b=until)
        try:
            result = self.resolve_pending(
                workers=workers, since=since, until=until, dry_run=dry_run,
                series_ids=series_ids, obs_since=obs_since,
            )
        except Exception as exc:
            elapsed = round(time.monotonic() - chunk_t0, 2)
            totals["duration_s"] = round(totals["duration_s"] + elapsed, 2)
            if _is_statement_timeout(exc) and span_s > MIN_BACKFILL_CHUNK_SECONDS:
                midpoint = since + timedelta(seconds=span_s / 2)
                log.warning(
                    "Chunk {a} → {b} hit the statement timeout after {e}s — "
                    "narrowing to two {h:.1f}h halves and retrying",
                    a=since, b=until, e=elapsed, h=span_s / 7200,
                )
                totals["chunks_narrowed"] += 1
                self._resolve_window(since, midpoint, workers, dry_run, totals,
                                     series_ids, obs_since)
                self._resolve_window(midpoint, until, workers, dry_run, totals,
                                     series_ids, obs_since)
                return
            # Warning, not error: a window that cannot be narrowed further is
            # an operational problem to look at, not a crash to propagate.
            log.warning(
                "Chunk {a} → {b} failed ({c}) after {e}s: {m} — continuing",
                a=since, b=until, c=type(exc).__name__, e=elapsed, m=str(exc),
            )
            totals["errors"] += 1
            totals["chunks"] += 1
            totals["chunks_failed"] += 1
            totals["failed_ranges"].append({
                "since": since.isoformat(),
                "until": until.isoformat(),
                "error": str(exc),
                "error_class": type(exc).__name__,
            })
            return

        if totals["resolved"] is None or result["resolved"] is None:
            totals["resolved"] = None
        else:
            totals["resolved"] += result["resolved"]
        for key in ("conflicts_found", "errors", "series_scanned"):
            totals[key] += result[key]
        totals["resolved_count_status"] = ("unknown" if totals["resolved"] is None else
                                           "dry_run_candidates" if dry_run else "confirmed")
        for outcome, count in result.get("batch_failure_outcomes", {}).items():
            totals["batch_failure_outcomes"][outcome] += count
        totals["other_writer_outcomes_unknown"] += result.get("other_writer_outcomes_unknown", 0)
        merged_skips = {key: dict(totals[key]) for key in SKIP_COUNT_KEYS.values()}
        _merge_skip_counts(merged_skips, {key: result.get(key) for key in SKIP_COUNT_KEYS.values()})
        totals.update(_sorted_skip_counts(merged_skips))
        totals["duration_s"] = round(totals["duration_s"] + result["duration_s"], 2)
        totals["chunks"] += 1
        if result["errors"]:
            # A worker that failed inside resolve_pending never raises out of
            # it, so this range is incomplete too — same retry.
            totals["chunks_failed"] += 1
            totals["failed_ranges"].append({
                "since": since.isoformat(),
                "until": until.isoformat(),
                "error": f"{result['errors']} worker error(s)",
                "error_class": "WorkerError",
            })

    def resolve_range(
        self,
        since: datetime | date,
        until: datetime | date | None = None,
        chunk_days: int = DEFAULT_BACKFILL_CHUNK_DAYS,
        workers: int = 8,
        dry_run: bool = False,
        series_ids: Sequence[str] | None = None,
        obs_since: date | None = None,
    ) -> dict[str, Any]:
        """Resolve a historical pull_timestamp range in bounded chunks.

        Catch-up entry point: a single 5-month window would hold one
        transaction open for hours, so the range is walked in
        ``chunk_days``-wide slices and each slice is resolved independently.

        A slice that raises — a statement timeout on the DISTINCT scan is
        the one we have actually seen — is recorded with its date range and
        the walk continues, because the slices are independent and every
        insert is ``ON CONFLICT ... DO NOTHING``. Losing the whole run to
        one wide chunk would throw away every slice that already landed.
        ``failed_ranges`` in the result lists exactly what to retry, so the
        operator re-runs those days alone (narrower) rather than the range.

        Chunk width bounds the transaction and the blast radius of a
        failure. It is not the cost driver it was once taken for: with the
        pre-_window_bounds predicate, 1-day and 7-day chunks both hit the
        600s statement timeout, because neither reached the planner as an
        index bound and each scanned the whole of raw_series. Widen only on
        measured headroom even so — the scan is real work.

        Args:
            since: Inclusive lower bound on ``raw_series.pull_timestamp``.
                A date or naive datetime is UTC.
            until: Exclusive upper bound, read the same way. Defaults to now.
            chunk_days: Width of each slice in days.
            workers: Concurrent resolver threads per slice.
            dry_run: Measure without writing (see ``resolve_pending``).
            series_ids: Resolve only these raw series ids (see
                ``resolve_pending``).
            obs_since: Resolve only rows with ``obs_date >= obs_since`` (see
                ``resolve_pending``).

        Returns:
            dict with the same keys as ``resolve_pending`` plus ``chunks``,
            ``chunks_failed`` and ``failed_ranges`` (one entry per slice
            that raised or reported worker errors, carrying ``since``,
            ``until``, ``error`` and ``error_class``). ``future_obs_skipped``
            and ``ambiguous_next_day`` sum every chunk's per-family counts.
        """
        if chunk_days < 1:
            raise ValueError("chunk_days must be >= 1")
        series_ids = _normalise_series_ids(series_ids)
        obs_since = _normalise_obs_since(obs_since)

        start = _as_datetime(since)
        end = _as_datetime(until) if until is not None else datetime.now(start.tzinfo)
        if end <= start:
            raise ValueError("until must be after since")

        totals: dict[str, Any] = {
            "resolved": 0, "conflicts_found": 0, "errors": 0,
            "resolved_count_status": "dry_run_candidates" if dry_run else "confirmed",
            "batch_failure_outcomes": {"not_started": 0, "rolled_back": 0,
                                       "unknown": 0},
            "other_writer_outcomes_unknown": 0,
            "series_scanned": 0, "duration_s": 0.0,
            "dry_run": dry_run, "chunks": 0, "chunks_failed": 0,
            "chunks_narrowed": 0, "failed_ranges": [],
            **new_skip_counts(),
        }
        cursor = start
        while cursor < end:
            chunk_end = min(cursor + timedelta(days=chunk_days), end)
            self._resolve_window(cursor, chunk_end, workers, dry_run, totals,
                                 series_ids, obs_since)
            cursor = chunk_end

        if totals["failed_ranges"]:
            log.warning(
                "Range resolution: {n} of {t} chunk(s) incomplete — retry "
                "these ranges alone: {r}",
                n=totals["chunks_failed"], t=totals["chunks"],
                r=[(f["since"], f["until"]) for f in totals["failed_ranges"]],
            )
        log.info(
            "Range resolution complete — chunks={n} ({f} failed, {w} narrowed "
            "after a timeout), resolved={r}, errors={e}, future_skipped={s}, "
            "next_day_quarantined={q}, {t}s",
            n=totals["chunks"], f=totals["chunks_failed"],
            w=totals["chunks_narrowed"], r=totals["resolved"],
            e=totals["errors"], s=totals["future_obs_skipped"],
            q=totals["ambiguous_next_day"], t=totals["duration_s"],
        )
        return totals

    def get_conflict_report(self) -> pd.DataFrame:
        """Return all conflicted resolved_series rows with feature and source names.

        Returns:
            pd.DataFrame: DataFrame with columns including feature name,
                          source name, obs_date, value, and conflict details.
        """
        query = text("""
            SELECT
                rs.id,
                fr.name AS feature_name,
                rs.obs_date,
                rs.value,
                sc.name AS source_name,
                rs.conflict_detail,
                rs.release_date,
                rs.vintage_date
            FROM resolved_series rs
            JOIN feature_registry fr ON rs.feature_id = fr.id
            JOIN source_catalog sc ON rs.source_priority_used = sc.id
            WHERE rs.conflict_flag = TRUE
            ORDER BY rs.obs_date DESC
        """)

        with self.engine.connect() as conn:
            rows = conn.execute(query).fetchall()

        df = pd.DataFrame(
            rows,
            columns=[
                "id", "feature_name", "obs_date", "value",
                "source_name", "conflict_detail", "release_date", "vintage_date",
            ],
        )
        log.info("Conflict report generated — {n} rows", n=len(df))
        return df


def _parse_bound(value: str) -> date | datetime:
    """Read a ``--since`` / ``--until`` value: a date, or an ISO timestamp.

    ``main`` prints its RETRY lines from ``failed_ranges``, whose bounds are
    timestamps with an offset, so the command line has to take them back. A
    bare date stays a date; ``resolve_range`` reads it as 00:00 UTC, and a
    timestamp without an offset as UTC.
    """
    try:
        return date.fromisoformat(value)
    except ValueError:
        pass
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"{value!r} is not a date (YYYY-MM-DD) or an ISO timestamp "
            "(YYYY-MM-DDTHH:MM:SS+00:00)"
        ) from None


def main(argv: list[str] | None = None) -> int:
    """CLI entry point: ad-hoc resolution, bounded backfills, dry runs."""
    parser = argparse.ArgumentParser(
        description="Resolve raw_series → resolved_series (PIT conflict resolution)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Backfill recipe — dry-run one day first, then write:\n"
            "  python -m normalization.resolver --since 2026-04-04 "
            "--until 2026-04-05 --chunk-days 1 --dry-run\n"
            "  python -m normalization.resolver --since 2026-04-04 "
            "--until 2026-04-18 --chunk-days 1\n\n"
            "Chunk width bounds each transaction; it is not a speed knob. "
            "Before the window bounds\nwere made index-usable, 1-day and "
            "7-day chunks alike hit the 600s statement timeout,\nbecause "
            "every chunk scanned the whole of raw_series no matter how "
            "narrow it was.\nRe-running a chunk is safe: every insert is ON "
            "CONFLICT (feature_id, obs_date,\nvintage_date) DO NOTHING. "
            "Chunks that fail are listed under failed_ranges; retry\njust "
            "those, narrower."
        ),
    )
    parser.add_argument(
        "--since", type=_parse_bound,
        help="Resolve raw rows pulled at or after this date (YYYY-MM-DD, "
             "00:00 UTC) or ISO timestamp, as printed on a RETRY line. "
             "Walks the range in --chunk-days slices.",
    )
    parser.add_argument(
        "--until", type=_parse_bound,
        help="Exclusive upper bound, read the same way. Defaults to now.",
    )
    parser.add_argument(
        "--chunk-days", type=int, default=DEFAULT_BACKFILL_CHUNK_DAYS,
        help=f"Chunk width in days for --since backfills "
             f"(default: {DEFAULT_BACKFILL_CHUNK_DAYS}). Keep 1 for "
             f"historical windows; widen only after a --dry-run shows "
             f"headroom against the 600s statement timeout.",
    )
    parser.add_argument(
        "--lookback-days", type=int, default=DEFAULT_LOOKBACK_DAYS,
        help=f"Window when --since is absent (default: {DEFAULT_LOOKBACK_DAYS}).",
    )
    parser.add_argument(
        "--series-id", action="append", dest="series_ids", metavar="SERIES_ID",
        help="Resolve only this raw series_id (repeatable). Skips the "
             "distinct-series scan; same per-row path and vintages.",
    )
    parser.add_argument(
        "--obs-since", metavar="YYYY-MM-DD",
        help="Resolve only raw rows with obs_date on/after this date. Keeps a "
             "backfill from re-vintaging history that later pulls re-wrote.",
    )
    parser.add_argument("--workers", type=int, default=8, help="Resolver threads.")
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Select and group without inserting; reports what would be written.",
    )
    parser.add_argument(
        "--conflict-report", action="store_true",
        help="Print the conflict report after resolving.",
    )
    args = parser.parse_args(argv)

    from db import get_engine

    obs_since = date.fromisoformat(args.obs_since) if args.obs_since else None
    resolver = Resolver(db_engine=get_engine())
    if args.since:
        summary = resolver.resolve_range(
            since=args.since,
            until=args.until,
            chunk_days=args.chunk_days,
            workers=args.workers,
            dry_run=args.dry_run,
            series_ids=args.series_ids,
            obs_since=obs_since,
        )
    else:
        summary = resolver.resolve_pending(
            lookback_days=args.lookback_days,
            workers=args.workers,
            dry_run=args.dry_run,
            series_ids=args.series_ids,
            obs_since=obs_since,
        )
    print(f"Resolution summary: {summary}")

    # The filters go back on each line: without them a pasted retry resolves
    # every series, and a retried dry run writes. So does the thread count: a
    # run held to one worker must not be retried with the default eight.
    same = f" --workers {args.workers}" + "".join(f" --series-id {shlex.quote(sid)}" for sid in args.series_ids or ())
    if obs_since:
        same += f" --obs-since {obs_since}"
    if args.dry_run:
        same += " --dry-run"
    for failed in summary.get("failed_ranges", []):
        print(
            f"  RETRY: --since {failed['since']} --until {failed['until']}{same}   "
            f"({failed['error_class']}: {failed['error']})"
        )

    if args.conflict_report:
        report = resolver.get_conflict_report()
        if not report.empty:
            print(f"\nConflicts found: {len(report)}")
            print(report.head(10))
        else:
            print("\nNo conflicts found")
    return 1 if summary["errors"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
