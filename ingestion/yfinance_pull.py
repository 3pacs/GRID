"""
GRID yfinance data ingestion module.

Downloads OHLCV market data from Yahoo Finance via the ``yfinance`` library
and stores each field as a separate entry in ``raw_series``.
"""

from __future__ import annotations

import hashlib
import inspect
import json
import logging
import math
import re
import threading
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable

import pandas as pd
import yfinance as yf
from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

from ingestion.base import BasePuller
from price_close_contract import (
    SPY_CAPTURE_MAX_LOOKBACK_DAYS,
    SPY_CLOSE_SERIES,
    capture_payload,
    observation_end_utc,
    daily_capture_payload,
    daily_capture_boundary,
    is_daily_policy_capture,
    raw_capture_payload,
    series_id_for_interval,
)
from store.observations import split_series_id


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


# One id per pull_ticker call, stored in raw_payload on every generic row that call
# writes. Rows of one call come from one yf.download frame, so a reader can tell a
# session low and high that were downloaded together (scripts/grade_publication_review.py
# pairs them on it) from two pulls' rows. It is provenance only: the unchanged-capture
# skip below compares payloads without it, so it never causes an extra write.
PULL_RUN_ID_KEY = "pull_run_id"


def _new_pull_run_id() -> str:
    return uuid.uuid4().hex


def _sans_run_id(payload: Any) -> Any:
    if isinstance(payload, dict) and PULL_RUN_ID_KEY in payload:
        return {k: v for k, v in payload.items() if k != PULL_RUN_ID_KEY}
    return payload

# GRID-YF-CLOSE-REPAIR-20260926 root-cause fix: the smart scheduler
# (ingestion/smart_scheduler.py) runs YFinancePuller.pull_all in a daemon
# thread bounded by a thread-join timeout. If that budget is exceeded the
# thread is *orphaned* (left running, never killed — see
# SmartScheduler._run_puller's docstring) while the NEXT scheduler tick can
# start a fresh pull_all() call in the same process. Two concurrent
# pull_all() runs against an old, thread-unsafe yfinance version (fixed in
# 1.7.0, see the module-level timeout note above) was the confirmed
# mechanism by which one ticker's frame got written under another ticker's
# series_id. This lock makes pull_all single-flight at the PROCESS level —
# a non-blocking acquire — so a second concurrent call (whether from an
# orphaned thread or an ordinary double-invocation) skips its run entirely
# rather than racing the first one. It is a plain (non-reentrant)
# threading.Lock at module scope, not an instance attribute, because a new
# YFinancePuller instance is constructed for every scheduled call
# (SmartScheduler._build_puller_instance) — the lock must survive across
# instances and threads for the life of the process.
_PULL_ALL_LOCK = threading.Lock()


def _stable_advisory_lock_key(name: str) -> int:
    """Deterministic signed-64-bit key for pg_try_advisory_lock/unlock.

    Python's built-in ``hash()`` is randomised per process
    (``PYTHONHASHSEED``) — two different processes would compute two
    different keys for the same name, which is useless for a lock they need
    to agree on. sha256 is deterministic across processes, interpreters, and
    restarts, which is exactly the property this needs.
    """
    digest = hashlib.sha256(name.encode("utf-8")).digest()[:8]
    value = int.from_bytes(digest, byteorder="big", signed=False)
    # pg_try_advisory_lock takes a signed bigint; wrap the top half of the
    # unsigned range into negative territory rather than truncating bits.
    return value - (1 << 64) if value >= (1 << 63) else value


# Cross-process single-flight guard (coordinator review of PR #672,
# 2026-09-26): _PULL_ALL_LOCK above only protects against two concurrent
# calls INSIDE ONE PROCESS. It does nothing across processes, and two
# separate, independently-deployed processes both call pull_all():
#   - grid-scheduler (systemd unit `python3 -m ingestion.scheduler`) ->
#     run_daily_pulls() -> pull_all(), 4x/day (ingestion/scheduler.py).
#   - grid-hermes (systemd unit, scripts/hermes_operator.py) ->
#     ingestion/smart_scheduler.py's SmartScheduler -> pull_all(), every 4h.
# A session-level Postgres advisory lock is visible across every backend
# connection to the same database regardless of which OS process opened it,
# which makes it the actual cross-process guard the thread lock cannot be.
# Session-level (pg_advisory_lock/pg_advisory_unlock), not transaction-level
# (pg_advisory_xact_lock): pull_all's body opens and commits many of its own
# short transactions per ticker (self.engine.begin() in pull_ticker), and a
# transaction-scoped lock would release after the first one instead of
# covering the whole run. If the holding process crashes outright (no chance
# to run the `finally` unlock), Postgres releases every session-level
# advisory lock held by that backend connection when the connection itself
# drops — which is also what stops an orphaned SmartScheduler thread from
# starving this lock forever, unlike _PULL_ALL_LOCK (an orphaned thread
# keeps holding that one, in-process, until it happens to finish).
_PULL_ALL_ADVISORY_LOCK_KEY: int = _stable_advisory_lock_key("grid:yfinance:pull_all")

# Wrong-instrument sanity guard (GRID-YF-CLOSE-REPAIR-20260926, fix #4):
# refuse to write a series' freshly downloaded values if they disagree
# wildly with that exact series' own existing recent SUCCESS values on the
# dates where both exist. A different instrument's price series will almost
# always fail this cheaply, even when everything else about the response
# (columns, dtypes, dates) looks well-formed.
_WILD_RATIO_LOW = 0.5
_WILD_RATIO_HIGH = 2.0
# Below this many overlapping dates, a ratio is too noisy to judge (a single
# stale or off-by-one-day existing row could otherwise trip the guard).
_WILD_RATIO_MIN_OVERLAP = 3
# A wild ratio is a stock split, not a wrong instrument, when re-expressing
# the download in as-traded shares (undoing the splits Yahoo divided out)
# brings the median within this distance of 1. ITA's 3-for-1 on 2026-11-05
# read 0.333 (prices) and 3.000 (volume) against the pre-split rows, and the
# guard refused every ITA write for days (240 Hermes warnings in 24 h).
_SPLIT_EXPLAINED_TOLERANCE = 0.05
# How far back to compare — see _median_ratio_vs_existing's docstring for
# why this must stay bounded (a full-history pull_all call would otherwise
# make this guard's own lookup scan ~1.15M rows per field on a heavily
# contaminated series like YF:SPY:close; measured via EXPLAIN ANALYZE on
# grid-svr, 2026-09-26).
_WILD_RATIO_LOOKBACK_DAYS = 30

# yfinance logs missing/delisted symbols at ERROR level internally. The puller
# already downgrades those outcomes to PARTIAL/SKIPPED, so keep the third-party
# logger from polluting production error scans.
logging.getLogger("yfinance").setLevel(logging.CRITICAL)

# fable-hermes-repair-bound follow-up (2026-09-19), review Check 2a: one
# yf.download() call cannot be interrupted by should_continue — that is only
# polled between tickers (see pull_all below). If the installed yfinance
# version's yf.download() accepts a `timeout` kwarg, pull_ticker passes a
# bounded one (_YF_DOWNLOAD_TIMEOUT_SECONDS) so a single hung HTTP call can't
# run indefinitely. Checked via inspect.signature (not a version-string
# comparison) so this stays correct across yfinance upgrades. requirements.txt
# pins yfinance>=1.5.1; the environment this was verified against has 1.7.0,
# whose yf.download() already accepts and defaults `timeout=10` — this module
# passes an explicit, slightly larger bound instead of relying on that
# upstream default, so the behavior doesn't silently change if yfinance drops
# or alters its own default in a future version.
try:
    _YF_DOWNLOAD_ACCEPTS_TIMEOUT = "timeout" in inspect.signature(yf.download).parameters
except (TypeError, ValueError):
    _YF_DOWNLOAD_ACCEPTS_TIMEOUT = False
_YF_DOWNLOAD_TIMEOUT_SECONDS = 30

# Since 2026-12-30 Yahoo can answer a futures request (GC=F, SI=F, HG=F, CL=F)
# that starts only a few days back with an empty frame and no error, while the
# same request with an earlier start returns every session, the recent ones
# included. An empty daily futures answer is therefore asked once more with a
# start this many days back. Only the days first asked for are kept.
_FUTURES_RETRY_LOOKBACK_DAYS = 30

# Default tickers to pull
YF_TICKER_LIST: list[str] = [
    # US Equity Indices (ETF proxies — Tiingo compatible)
    "SPY", "DIA", "QQQ", "IWM",
    # Also keep originals for yfinance fallback
    "^GSPC", "^DJI", "^IXIC", "^RUT", "^VIX",
    # Sector ETFs
    "XLK", "XLF", "XLE", "XLV", "XLI", "XLY", "XLP", "XLU", "XLRE", "XLB", "XLC",
    # Thematic/Subsector ETFs (sector_map proxies)
    "SMH", "KRE", "ICLN", "LIT", "XBI", "ITA",
    # Sector-map companies
    "TSM",
    # Bond ETFs
    "TLT", "IEF", "SHY", "LQD", "HYG", "JNK", "EMB", "MUB",
    # Commodity ETFs
    "GLD", "SLV", "USO", "DBA", "PDBC",
    # Currency
    "UUP", "FXE", "FXY", "EEM", "DX-Y.NYB",
    # VIX Term Structure
    "^VIX9D", "^VIX3M", "^VIX6M",
    # Futures
    "HG=F", "GC=F", "SI=F", "CL=F",
    # FX Pairs
    "EURUSD=X", "GBPUSD=X", "USDJPY=X", "AUDUSD=X", "USDCHF=X", "USDCAD=X", "NZDUSD=X",
    # Crypto (queried by layer_crypto.py)
    "BTC-USD", "ETH-USD",
    # International (sovereign/cross-border flow proxies)
    "FXI", "EWJ", "EWZ", "EFA",
    # Real yields / TIPS
    "TIP",
    # Copper / industrial metals (bellwether)
    "COPX",
    # High-yield / distress credit
    "SJNK", "BKLN", "ANGL",
]

# OHLCV fields to store individually
_FIELDS: list[str] = ["Open", "High", "Low", "Close", "Volume", "Adj Close"]
_FIELD_MAP: dict[str, str] = {
    "Open": "open",
    "High": "high",
    "Low": "low",
    "Close": "close",
    "Volume": "volume",
    "Adj Close": "adj_close",
}

_INVALID_TICKER_VALUES = {"", "N/A", "NA", "NONE", "NULL", "-"}
_CLASS_SHARE_RE = re.compile(r"^[A-Z]{1,5}\.[A-Z]$")


def _normalize_yahoo_ticker(ticker: str) -> str | None:
    """Return a yfinance-compatible ticker or None for junk symbols."""
    clean = str(ticker or "").strip().strip("\"'")
    if clean.upper() in _INVALID_TICKER_VALUES:
        return None
    if clean.startswith("(") and clean.endswith(")"):
        clean = clean[1:-1].strip()
    if not clean or clean.upper() in _INVALID_TICKER_VALUES:
        return None
    if ":" in clean or "/" in clean:
        return None
    if _CLASS_SHARE_RE.match(clean):
        clean = clean.replace(".", "-")
    return clean


def _download(yf_ticker: str, kwargs: dict[str, Any]) -> pd.DataFrame:
    # auto_adjust is passed literally at the call site (not via the kwargs
    # dict) so tests/test_yfinance_auto_adjust_explicit.py can verify the
    # basis statically.
    df = yf.download(yf_ticker, auto_adjust=False, **kwargs)
    return pd.DataFrame() if df is None else df


def _download_with_futures_retry(yf_ticker: str, kwargs: dict[str, Any]) -> pd.DataFrame:
    """Download; ask again with an earlier start if a recent futures window is empty.

    See ``_FUTURES_RETRY_LOOKBACK_DAYS``. The second answer is cut back to the
    requested start and (exclusive) end, so the caller never sees a day it
    did not ask for.
    """
    df = _download(yf_ticker, kwargs)
    if not df.empty or not yf_ticker.endswith("=F") or kwargs["interval"] != "1d":
        return df
    start = pd.Timestamp(kwargs["start"]).date()
    earlier = _utc_now().date() - timedelta(days=_FUTURES_RETRY_LOOKBACK_DAYS)
    if start <= earlier:
        return df
    wide = _download(yf_ticker, {**kwargs, "start": earlier.isoformat()})
    if wide.empty:
        return df
    days = pd.to_datetime(wide.index, errors="coerce")
    end = pd.Timestamp(kwargs["end"]).date() if kwargs.get("end") else None
    kept = wide[[not pd.isna(d) and d.date() >= start and (end is None or d.date() < end) for d in days]]
    log.info(
        "yfinance {t}: empty from {sd}, {n} day(s) of it returned when asked from {e}",
        t=yf_ticker, sd=start, n=len(kept), e=earlier,
    )
    return kept


class YFinancePuller(BasePuller):
    """Pulls OHLCV data from Yahoo Finance into ``raw_series``.

    Attributes:
        engine: SQLAlchemy engine for database writes.
        source_id: The ``source_catalog.id`` for the yfinance source.
    """

    SOURCE_NAME: str = "yfinance"

    def __init__(self, db_engine: Engine) -> None:
        """Initialise the yfinance puller.

        Parameters:
            db_engine: SQLAlchemy engine connected to the GRID database.
        """
        super().__init__(db_engine)
        log.info("YFinancePuller initialised — source_id={sid}", sid=self.source_id)

    @staticmethod
    def _fetch_split_events(yf_ticker: str) -> list[tuple[date, float]]:
        """``yf.Ticker(t).splits`` as ``[(effective_date, new shares per old share)]``.

        Unit, non-positive and unparseable entries are dropped. Provider
        errors propagate; callers decide whether that is fatal.
        """
        raw = yf.Ticker(yf_ticker).splits
        events: list[tuple[date, float]] = []
        for idx, value in (raw.items() if raw is not None else []):
            parsed = pd.to_datetime(idx, errors="coerce")
            try:
                factor = float(value)
            except (TypeError, ValueError):
                continue
            if pd.isna(parsed) or not math.isfinite(factor) or factor <= 0 or abs(factor - 1.0) < 1e-9:
                continue
            events.append((parsed.date(), factor))
        return events

    def pull_split_history(self, ticker: str, *, apply: bool = False) -> dict[str, Any]:
        """Record ``ticker``'s split history as ``YF:{T}:split_factor`` rows.

        Reads ``yf.Ticker(t).splits`` (effective date -> new shares per old
        share, e.g. NVDA 2024-06-10 -> 10.0; 1-for-10 reverse -> 0.1) and
        appends one SUCCESS row per split not already recorded by this source
        for that date. Additive only: existing rows are never updated. With
        ``apply=False`` (default) nothing is written and the would-be rows are
        returned, so a backfill can be reviewed before it lands.
        """
        yf_ticker = _normalize_yahoo_ticker(ticker)
        result: dict[str, Any] = {
            "ticker": ticker, "splits": [], "rows_inserted": 0, "status": "SUCCESS",
        }
        if yf_ticker is None:
            result["status"] = "SKIPPED"
            return result
        try:
            events = self._fetch_split_events(yf_ticker)
        except Exception as exc:  # noqa: BLE001 - any provider error: report, never crash
            log.warning("yfinance {t}: split history unavailable: {e}", t=yf_ticker, e=str(exc))
            result["status"] = "FAILED"
            result["error"] = str(exc)[:200]
            return result
        result["splits"] = [(d.isoformat(), f) for d, f in sorted(events)]
        if not apply or not events:
            return result
        sid = split_series_id(yf_ticker)
        exists = text(
            "SELECT 1 FROM raw_series WHERE series_id = :sid AND source_id = :src "
            "AND obs_date = :od AND pull_status = 'SUCCESS' LIMIT 1"
        )
        insert = text(
            "INSERT INTO raw_series (series_id, source_id, obs_date, value, pull_status) "
            "VALUES (:sid, :src, :od, :val, 'SUCCESS')"
        )
        with self.engine.begin() as conn:
            for d, factor in sorted(events):
                params = {"sid": sid, "src": self.source_id, "od": d}
                if conn.execute(exists, params).fetchone() is not None:
                    continue
                conn.execute(insert, {**params, "val": factor})
                result["rows_inserted"] += 1
        log.info("yfinance {t}: recorded {n} split row(s)", t=yf_ticker, n=result["rows_inserted"])
        return result

    def _try_acquire_pg_advisory_lock(self) -> Any | None:
        """Try to take the cross-process advisory lock for pull_all.

        Returns the open ``Connection`` holding the lock (pass it to
        :meth:`_release_pg_advisory_lock` when done), or ``None`` if another
        process already holds it.

        Deliberately does NOT use ``with self.engine.connect() as conn:``.
        A session-level advisory lock lives on the specific physical backend
        connection that took it — exiting a context manager (or otherwise
        closing/returning the connection to the pool) releases the lock
        immediately, even though the caller still believes it holds it. The
        returned connection must stay open, unreturned to the pool, for the
        entire pull_all() run.
        """
        conn = self.engine.connect()
        try:
            acquired = conn.execute(
                text("SELECT pg_try_advisory_lock(:key)"),
                {"key": _PULL_ALL_ADVISORY_LOCK_KEY},
            ).scalar()
            # pg_try_advisory_lock is session-scoped, not transaction-scoped
            # — it is unaffected by commit/rollback. Close out the implicit
            # transaction SQLAlchemy auto-began for that SELECT so this
            # connection doesn't sit "idle in transaction" for the whole run.
            conn.commit()
        except Exception:
            conn.close()
            raise
        if not acquired:
            conn.close()
            return None
        return conn

    def _release_pg_advisory_lock(self, conn: Any) -> None:
        """Release the cross-process advisory lock and close its connection.

        Explicit ``pg_advisory_unlock`` before ``close()`` matters: without
        it, the connection pool could eventually hand this same physical
        backend connection to unrelated work while it still holds the lock
        (a normal ``close()`` returns the connection to the pool; it does
        not itself run ``pg_advisory_unlock``). Crash safety is separate and
        already covered — see the module-level comment on
        ``_PULL_ALL_ADVISORY_LOCK_KEY``: if the process dies outright,
        Postgres releases the lock when that backend connection drops.
        """
        try:
            conn.execute(
                text("SELECT pg_advisory_unlock(:key)"),
                {"key": _PULL_ALL_ADVISORY_LOCK_KEY},
            )
            conn.commit()
        except Exception as exc:
            log.warning(
                "yfinance pull_all: failed to release the advisory lock "
                "cleanly (Postgres will still release it when this "
                "connection closes/drops): {e}",
                e=str(exc),
            )
        finally:
            conn.close()

    def _median_ratio_vs_existing(
        self,
        series_id: str,
        values_by_date: dict[date, float],
        conn: Any,
    ) -> tuple[float | None, int]:
        """Compare freshly downloaded values to this series' own RECENT history.

        Looks up existing SUCCESS rows for ``series_id`` within the last
        ``_WILD_RATIO_LOOKBACK_DAYS`` days (see that constant — bounded
        deliberately, not to the full min/max of ``values_by_date``) and
        returns the median of new/old ratios plus how many dates overlapped.
        Zero or near-zero existing values are excluded (division is
        meaningless there). Returns ``(None, overlap_count)`` when there
        isn't enough overlap to judge — callers must treat ``None`` as "no
        opinion", never as "safe".

        Why bounded to a recent window rather than the request's full date
        range: ``values_by_date`` comes from whatever ``start_date`` this
        call happened to request, which for a deliberate full-history
        backfill (``pull_all``'s own 1990-01-01 default; see that method's
        docstring) spans 35+ years. Measured via EXPLAIN ANALYZE on
        grid-svr (2026-09-26): the same query unbounded over a heavily
        contaminated series (YF:SPY:close, ~1.15M SUCCESS rows across all
        its wrong-instrument batches — see GRID-YF-CLOSE-REPAIR-20260926)
        took ~1.5s and read ~150MB of buffers, inside the same DB
        transaction as the pending inserts, on EVERY field of EVERY ticker.
        A short recent window is also literally what this guard is meant to
        check against — "that series' existing RECENT SUCCESS values" — not
        an ability to judge decades-old history on every call.

        Parameters:
            series_id: The raw_series series identifier being written.
            values_by_date: Freshly downloaded {obs_date: value} pairs.
            conn: Active database connection (used inside the same
                transaction as the pending inserts).
        """
        if not values_by_date:
            return None, 0

        recent_floor = date.today() - timedelta(days=_WILD_RATIO_LOOKBACK_DAYS)
        windowed = {d: v for d, v in values_by_date.items() if d >= recent_floor}
        if not windowed:
            return None, 0

        rows = conn.execute(
            text(
                "SELECT obs_date, value FROM raw_series "
                "WHERE series_id = :sid AND source_id = :src "
                "AND pull_status = 'SUCCESS' "
                "AND obs_date BETWEEN :start_date AND :end_date"
            ),
            {
                "sid": series_id,
                "src": self.source_id,
                "start_date": max(min(windowed), recent_floor),
                "end_date": max(windowed),
            },
        ).fetchall()
        existing: dict[date, float] = {}
        for row in rows:
            try:
                existing[row[0]] = float(row[1])
            except (TypeError, ValueError):
                continue

        ratios: list[float] = []
        for obs_date_val, new_val in windowed.items():
            old_val = existing.get(obs_date_val)
            if old_val is None or old_val == 0 or new_val == 0:
                continue
            ratios.append(new_val / old_val)

        if len(ratios) < _WILD_RATIO_MIN_OVERLAP:
            return None, len(ratios)

        ratios.sort()
        mid = len(ratios) // 2
        median = (
            ratios[mid]
            if len(ratios) % 2 == 1
            else (ratios[mid - 1] + ratios[mid]) / 2
        )
        return median, len(ratios)

    def _split_explains_ratio(
        self,
        yf_ticker: str,
        series_id: str,
        field_key: str,
        values_by_date: dict[date, float],
        conn: Any,
        splits: list[tuple[date, float]],
    ) -> tuple[float | None, list[tuple[date, float]]]:
        """Median ratio after undoing recent splits, and the splits that explain it.

        Yahoo's ``Close`` (``auto_adjust=False``) is split-adjusted for every
        split up to the pull, while the rows already stored were pulled
        before the split: a 3-for-1 makes the download read 1/3 of the
        stored prices (and 3x the volume) on the same dates. Each download
        value dated ``d`` is multiplied back by the splits dated in
        ``(d, today]`` (volume divided), then compared again. Returns
        ``(median, used)`` where ``used`` is non-empty only when the
        re-expressed median is within ``_SPLIT_EXPLAINED_TOLERANCE`` of 1.
        """
        today = date.today()
        floor = today - timedelta(days=_WILD_RATIO_LOOKBACK_DAYS)
        recent = [(d, f) for d, f in splits if floor < d <= today]
        if not recent or not values_by_date:
            return None, []
        as_traded: dict[date, float] = {}
        for d, v in values_by_date.items():
            factor = 1.0
            for eff, f in recent:
                if d < eff:
                    factor *= f
            as_traded[d] = v / factor if field_key == "volume" else v * factor
        median, _n = self._median_ratio_vs_existing(series_id, as_traded, conn)
        if median is None or abs(median - 1.0) > _SPLIT_EXPLAINED_TOLERANCE:
            return median, []
        return median, recent

    def pull_ticker(
        self,
        ticker: str,
        start_date: str | date,
        end_date: str | date | None = None,
        interval: str = "1d",
        *,
        only_fields: frozenset[str] | None = None,
    ) -> dict[str, Any]:
        """Download OHLCV data for a single ticker and insert into raw_series.

        Each OHLCV field is stored as a separate series with the naming
        convention ``YF:{ticker}:{field}`` for 1d; new non-1d writes use
        ``YF:{ticker}:{field}:{interval}``. ``series_id_map`` returns the
        checked field-to-ID mapping. Raw SUCCESS never implies daily finality;
        ``qualified_rows_inserted`` is the policy-qualified subset of
        ``raw_rows_inserted``/``rows_inserted``. UNKNOWN/INCOMPLETE values
        retain explicit provenance and remain excluded from selected closes.

        Parameters:
            ticker: Yahoo Finance ticker symbol.
            start_date: Earliest date to download.
            end_date: Latest date (default: today).
            interval: Data frequency ('1d', '1wk', '1mo').
            only_fields: Optional field keys to persist from the bounded
                download. The scheduled completed-SPY-close request uses
                ``frozenset({'close'})`` so it cannot write other OHLCV fields.

        Returns:
            dict: Result with keys ``ticker``, ``rows_inserted``, ``status``,
            ``errors``, and ``outcome``. ``outcome`` is the per-ticker
            classification consumed by the repair-summary logging in
            scripts/hermes_fixers.py::_retry_source — one of ``"inserted"``
            (rows_inserted > 0), ``"duplicate_only"`` (a non-empty download
            that inserted 0 rows because the latest raw capture matches or
            the daily capture is already qualified), ``"no_data"`` (no
            acceptable raw data or no eligible SPY close), or ``"error"`` (invalid ticker or an
            exception). A "checked" outcome (any of these four) is NOT a
            claim that this ticker's data is current through today — see
            pull_all's docstring.
        """
        yf_ticker = _normalize_yahoo_ticker(ticker)
        result: dict[str, Any] = {
            "ticker": ticker,
            "rows_inserted": 0,
            "status": "SUCCESS",
            "errors": [],
            "outcome": "inserted",
        }
        result.update(interval=interval, series_id_map={}, raw_rows_inserted=0,
                      qualified_rows_inserted=0, qualification_withheld=0, raw_value_refusals=0,
                      capture_states_seen=[])
        result["daily_policy_refusals"] = 0
        if yf_ticker is None:
            result["status"] = "SKIPPED"
            result["outcome"] = "error"
            result["errors"].append("Invalid Yahoo ticker")
            log.warning("yfinance {t}: invalid ticker; skipping", t=ticker)
            return result

        log.info("Pulling yfinance ticker {t} from {sd}", t=yf_ticker, sd=start_date)

        try:
            download_kwargs: dict[str, Any] = {
                "start": str(start_date),
                "end": str(end_date) if end_date else None,
                "interval": interval,
                "progress": False,
            }
            if _YF_DOWNLOAD_ACCEPTS_TIMEOUT:
                download_kwargs["timeout"] = _YF_DOWNLOAD_TIMEOUT_SECONDS
            df: pd.DataFrame = _download_with_futures_retry(yf_ticker, download_kwargs)

            # yfinance >=0.2.31 returns MultiIndex columns (field, ticker).
            # Wrong-instrument guard (GRID-YF-CLOSE-REPAIR-20260926, fix #3):
            # verify every ticker-level entry matches what we asked for
            # BEFORE dropping that level. A mismatch means the frame yfinance
            # returned belongs (wholly or partly) to a different instrument
            # — the confirmed mechanism behind the April 2026 SPY/QQQ/BTC/ETH
            # contamination (donor tickers like CL=F, GBPUSD=X, another
            # crypto). Fail closed for the whole ticker rather than silently
            # writing data that isn't this ticker's.
            if isinstance(df.columns, pd.MultiIndex):
                ticker_level = df.columns.get_level_values(-1)
                unexpected = sorted(
                    {str(t) for t in ticker_level if str(t) != yf_ticker}
                )
                if unexpected:
                    log.warning(
                        "yfinance {t}: downloaded frame contains other "
                        "ticker column(s) {u} — refusing to write "
                        "(wrong-instrument guard)",
                        t=yf_ticker, u=unexpected,
                    )
                    result["status"] = "SKIPPED"
                    result["outcome"] = "error"
                    result["errors"].append(
                        f"Wrong-instrument frame: unexpected ticker column(s) {unexpected}"
                    )
                    return result
                df.columns = df.columns.get_level_values(0)

            # Drop any rows where the index is not a valid datetime
            # (yfinance MultiIndex flattening can leak column names as rows)
            valid_idx = pd.to_datetime(df.index, errors="coerce").notna()
            if not valid_idx.all():
                log.warning(
                    "yfinance {t}: dropped {n} non-datetime index entries",
                    t=ticker,
                    n=int((~valid_idx).sum()),
                )
                df = df[valid_idx]

            if df is None or df.empty:
                log.warning("yfinance returned no data for {t}", t=yf_ticker)
                result["status"] = "PARTIAL"
                result["outcome"] = "no_data"
                result["errors"].append("No data returned")
                return result

            inserted = 0
            qualified_inserted = 0
            pull_run_id = _new_pull_run_id()
            # Split lookup is lazy: fetched only when the ratio guard trips.
            split_events: list[tuple[date, float]] | None = None
            splits_recorded = False
            capture_states_seen: set[str] = set()

            # yfinance's own `end` is exclusive (start="2026-09-10",
            # end="2026-09-11" returns only 09-10 — confirmed against the
            # live API, not assumed), so the last date col_data can actually
            # contain is one day before end_date, not end_date itself.
            # _get_existing_dates's own end_date parameter is a normal
            # inclusive bound; this converts once, before the per-field
            # loop, rather than passing yfinance's exclusive convention
            # into a shared method other callers would reasonably expect
            # to be inclusive on both ends.
            existing_end_bound = (
                (pd.Timestamp(end_date) - pd.Timedelta(days=1)).date()
                if end_date
                else None
            )
            requested_start_bound = pd.Timestamp(start_date).date()

            with self.engine.begin() as conn:
                for col_name, field_key in _FIELD_MAP.items():
                    if only_fields is not None and field_key not in only_fields:
                        continue
                    if col_name not in df.columns:
                        continue

                    series_id = series_id_for_interval(yf_ticker, field_key, interval)
                    result["series_id_map"][field_key] = series_id
                    selected = df[col_name]
                    # Duplicate-column collapses (e.g. MultiIndex flattening
                    # producing repeated headers) yield a DataFrame instead of
                    # a Series, whose .items() iterates column names rather
                    # than the DatetimeIndex — which leaks strings like "Open"
                    # into obs_date and poisons the insert. Fix #3
                    # (GRID-YF-CLOSE-REPAIR-20260926): we can't tell which
                    # duplicate column is correct, so fail closed for this
                    # field instead of silently guessing via the first one.
                    if isinstance(selected, pd.DataFrame):
                        log.warning(
                            "yfinance {t}: column {c} resolved to DataFrame "
                            "({n} duplicate columns) — refusing to guess; "
                            "skipping this field",
                            t=yf_ticker, c=col_name, n=selected.shape[1],
                        )
                        result["errors"].append(
                            f"{field_key}: ambiguous duplicate columns — skipped"
                        )
                        continue
                    col_data = selected.dropna()
                    # Bounded to the same window this call already requested
                    # from yfinance: col_data can only contain dates inside
                    # [start_date, end_date), since yf.download() itself
                    # bounds the response — so checking existing dates
                    # outside that window can never affect the skip check
                    # below. end_date stays open when unset ("through
                    # today"): we can't have already inserted a future date.
                    existing_dates = self._get_existing_dates(
                        series_id,
                        conn,
                        start_date=requested_start_bound,
                        end_date=existing_end_bound,
                    )

                    # Wrong-instrument sanity guard (fix #4,
                    # GRID-YF-CLOSE-REPAIR-20260926): before writing anything
                    # for this series, compare the freshly downloaded values
                    # to this exact series' own existing recent SUCCESS
                    # values on the dates where both exist. A median ratio
                    # far from 1 — outside [0.5, 2] — means this download
                    # disagrees wildly with the series' own history, which is
                    # cheap, strong evidence of a wrong-instrument frame
                    # (donor tickers off by 0.4x-30x+ per the incident
                    # writeup) rather than a normal revision. Refuse the
                    # whole field's writes rather than trying to salvage
                    # individual dates.
                    guard_values_by_date: dict[date, float] = {}
                    for dt_idx, raw_value in col_data.items():
                        parsed = pd.to_datetime(dt_idx, errors="coerce")
                        if pd.isna(parsed):
                            continue
                        try:
                            guard_values_by_date[parsed.date()] = float(raw_value)
                        except (TypeError, ValueError):
                            continue
                    median_ratio, overlap_n = self._median_ratio_vs_existing(
                        series_id, guard_values_by_date, conn,
                    )
                    split_used: list[tuple[date, float]] = []
                    if median_ratio is not None and not (
                        _WILD_RATIO_LOW <= median_ratio <= _WILD_RATIO_HIGH
                    ):
                        if split_events is None:
                            try:
                                split_events = self._fetch_split_events(yf_ticker)
                            except Exception as exc:  # noqa: BLE001 - no split evidence: keep refusing
                                log.debug("yfinance {t}: split lookup failed: {e}", t=yf_ticker, e=str(exc))
                                split_events = []
                        _, split_used = self._split_explains_ratio(
                            yf_ticker, series_id, field_key, guard_values_by_date, conn,
                            split_events,
                        )
                    if split_used:
                        if not splits_recorded:
                            splits_recorded = True
                            log.info(
                                "yfinance {t}: median ratio {r:.3f} is the split(s) {s}, "
                                "not a wrong instrument — writing and recording the split",
                                t=yf_ticker, r=median_ratio,
                                s=[(d.isoformat(), f) for d, f in split_used],
                            )
                            self.pull_split_history(yf_ticker, apply=True)
                    elif median_ratio is not None and not (
                        _WILD_RATIO_LOW <= median_ratio <= _WILD_RATIO_HIGH
                    ):
                        log.warning(
                            "yfinance {t}:{f}: refusing write — median ratio "
                            "{r:.3f} vs {n} overlapping existing SUCCESS "
                            "dates is outside [{lo},{hi}] (wrong-instrument "
                            "guard)",
                            t=yf_ticker, f=field_key, r=median_ratio,
                            n=overlap_n, lo=_WILD_RATIO_LOW, hi=_WILD_RATIO_HIGH,
                        )
                        result["errors"].append(
                            f"{field_key}: wild median ratio {median_ratio:.3f} "
                            f"vs {overlap_n} existing dates — refused"
                        )
                        continue

                    for dt_idx, value in col_data.items():
                        # Defensive: reject any index entry that isn't a real
                        # date. yfinance occasionally leaks header strings
                        # ("Open", "Ticker") into the row index.
                        dt_parsed = pd.to_datetime(dt_idx, errors="coerce")
                        if pd.isna(dt_parsed):
                            log.warning(
                                "yfinance {t}:{f}: dropped non-date index "
                                "{v!r}",
                                t=yf_ticker, f=field_key, v=dt_idx,
                            )
                            continue
                        try:
                            float_val = float(value)
                        except (TypeError, ValueError):
                            log.warning(
                                "yfinance {t}:{f}: non-numeric value {v!r} "
                                "at {d}",
                                t=yf_ticker, f=field_key, v=value, d=dt_idx,
                            )
                            continue

                        # Sanity guard: skip obviously corrupt prices
                        if field_key == "adj_close" and (
                            float_val > 100_000 or float_val < 0.001
                        ):
                            log.warning(
                                "Suspicious adj_close for {t}: {v} on {d} — skipping",
                                t=ticker,
                                v=float_val,
                                d=dt_idx,
                            )
                            continue

                        obs_date_val = dt_parsed.date()
                        # The close-only scheduled request is for exactly one
                        # completed session. Do not trust a provider response
                        # to obey the requested one-day bounds.
                        if only_fields is not None and (
                            obs_date_val < requested_start_bound
                            or (existing_end_bound is not None
                                and obs_date_val > existing_end_bound)
                        ):
                            continue
                        if series_id == SPY_CLOSE_SERIES and interval == "1d":
                            if not math.isfinite(float_val) or float_val <= 0:
                                result["raw_value_refusals"] += 1
                                continue
                            captured_at = _utc_now()
                            # No provisional SPY close and no implicit history
                            # backfill. A later pull may append one marked row
                            # even if an older unmarked row exists.
                            if obs_date_val < captured_at.date() - timedelta(
                                days=SPY_CAPTURE_MAX_LOOKBACK_DAYS
                            ):
                                result["daily_policy_refusals"] += 1
                                continue
                            marker = capture_payload(obs_date_val, captured_at)
                            if marker is None:
                                result["daily_policy_refusals"] += 1
                                continue
                            already_marked = conn.execute(
                                text(
                                    "SELECT 1 FROM raw_series "
                                    "WHERE series_id = :sid AND source_id = :src "
                                    "AND obs_date = :od AND pull_status = 'SUCCESS' "
                                    "AND raw_payload @> CAST(:payload AS jsonb) "
                                    "AND pull_timestamp >= :period_end "
                                    "LIMIT 1"
                                ),
                                {"sid": series_id, "src": self.source_id,
                                 "od": obs_date_val, "payload": json.dumps(marker),
                                 "period_end": observation_end_utc(obs_date_val)},
                            ).fetchone()
                            if already_marked:
                                continue
                            conn.execute(
                                text(
                                    "INSERT INTO raw_series "
                                    "(series_id, source_id, obs_date, pull_timestamp, "
                                    "value, raw_payload, pull_status) "
                                    "VALUES (:sid, :src, :od, :pulled_at, :val, "
                                    "CAST(:payload AS jsonb), 'SUCCESS')"
                                ),
                                {"sid": series_id, "src": self.source_id,
                                 "od": obs_date_val, "pulled_at": captured_at,
                                 "val": float_val, "payload": json.dumps(marker)},
                            )
                            inserted += 1
                            qualified_inserted += 1
                            capture_states_seen.add("POLICY_ELIGIBLE")
                            continue
                        # Raw acceptance and daily qualification are separate.
                        # Unsupported sessions/years/intervals remain observable,
                        # with explicit UNKNOWN/INCOMPLETE provenance. The latest
                        # interval-specific vintage determines raw idempotency;
                        # any valid eligible capture retains its once-qualified
                        # idempotency even when earlier raw vintages exist.
                        if (not math.isfinite(float_val)
                                or (float_val < 0 if field_key == "volume" else float_val <= 0)):
                            result["raw_value_refusals"] += 1
                            continue
                        captured_at = _utc_now()
                        payload = raw_capture_payload(
                            yf_ticker, field_key, obs_date_val, captured_at, interval,
                        )
                        state = payload["capture_state"]
                        capture_states_seen.add(state)
                        if state != "POLICY_ELIGIBLE":
                            result["qualification_withheld"] += 1
                        self._file_advisory_lock(conn, series_id, obs_date_val)
                        marker = daily_capture_payload(
                            yf_ticker, field_key, obs_date_val, captured_at, interval,
                        )
                        if marker is not None:
                            marked_rows = conn.execute(
                                text(
                                    "SELECT raw_payload, pull_timestamp FROM raw_series "
                                    "WHERE series_id = :sid AND source_id = :src "
                                    "AND obs_date = :od AND pull_status = 'SUCCESS' "
                                    "AND raw_payload @> CAST(:payload AS jsonb) "
                                    "AND pull_timestamp >= :period_end"
                                ),
                                {"sid": series_id, "src": self.source_id,
                                 "od": obs_date_val, "payload": json.dumps(marker),
                                 "period_end": daily_capture_boundary(yf_ticker, obs_date_val)},
                            ).fetchall()
                            if any(is_daily_policy_capture(row[0], series_id, obs_date_val, row[1])
                                   for row in marked_rows):
                                continue
                        latest = conn.execute(
                            text(
                                "SELECT raw_payload, pull_timestamp, value FROM raw_series "
                                "WHERE series_id = :sid AND source_id = :src "
                                "AND obs_date = :od AND pull_status = 'SUCCESS' "
                                "AND raw_payload ->> 'interval' = :interval "
                                "ORDER BY pull_timestamp DESC, id DESC LIMIT 1"
                            ),
                            {"sid": series_id, "src": self.source_id,
                             "od": obs_date_val, "interval": interval},
                        ).fetchone()
                        if latest is not None:
                            latest_payload = latest[0]
                            if isinstance(latest_payload, str):
                                try:
                                    latest_payload = json.loads(latest_payload)
                                except (TypeError, ValueError):
                                    latest_payload = None
                            if (_sans_run_id(latest_payload) == payload and latest[2] is not None
                                    and float(latest[2]) == float_val):
                                continue
                        conn.execute(
                            text(
                                "INSERT INTO raw_series "
                                "(series_id, source_id, obs_date, pull_timestamp, "
                                "value, raw_payload, pull_status) "
                                "VALUES (:sid, :src, :od, :pulled_at, :val, "
                                "CAST(:payload AS jsonb), 'SUCCESS')"
                            ),
                            {"sid": series_id, "src": self.source_id,
                             "od": obs_date_val, "pulled_at": captured_at,
                             "val": float_val,
                             "payload": json.dumps({**payload, PULL_RUN_ID_KEY: pull_run_id})},
                        )
                        inserted += 1
                        if state == "POLICY_ELIGIBLE":
                            qualified_inserted += 1

            result["rows_inserted"] = inserted
            result["raw_rows_inserted"] = inserted
            result["qualified_rows_inserted"] = qualified_inserted
            result["capture_states_seen"] = sorted(capture_states_seen)
            # "duplicate-only" is established per logged ticker here: a
            # non-empty download whose latest raw captures match or daily
            # captures already qualify is a successful CHECK of that ticker, not
            # evidence its data is stale — but it is also not evidence any
            # OTHER ticker is current. Do not generalise this per-ticker
            # result into a source- or asset-class-wide freshness claim.
            result["outcome"] = "inserted" if inserted > 0 else "duplicate_only"
            if result["daily_policy_refusals"]:
                result["status"] = "PARTIAL"
                result["errors"].append("Daily captures refused: incomplete or unknown session policy")
                if inserted == 0:
                    result["outcome"] = "no_data"
            if result["raw_value_refusals"]:
                result["status"] = "PARTIAL"
                result["errors"].append("Invalid raw numeric captures refused")
                if inserted == 0:
                    result["outcome"] = "no_data"
            log.info(
                "yfinance {t}: checked — inserted {n} rows ({o})",
                t=yf_ticker, n=inserted, o=result["outcome"],
            )

        except Exception as exc:
            log.warning(
                "yfinance {t}: could not pull cleanly: {err}",
                t=yf_ticker,
                err=str(exc),
            )
            result["status"] = "SKIPPED"
            result["outcome"] = "error"
            result["errors"].append(str(exc))

        return result

    def pull_all(
        self,
        ticker_list: list[str] | None = None,
        start_date: str | date = "1990-01-01",
        should_continue: Callable[[], bool] | None = None,
    ) -> list[dict[str, Any]] | dict[str, Any]:
        """Pull multiple tickers sequentially.

        Never stops on a single-ticker failure — logs and continues.

        IMPORTANT — freshness semantics: a "checked" ticker (any of the four
        outcomes below) means this call attempted the pull and got an
        answer from the provider. It does NOT mean the ticker's data is
        current through today, and it does NOT mean any OTHER ticker in
        ``ticker_list`` is current — each ticker's outcome only describes
        that ticker. Callers that advance ``source_catalog.last_pull_at``
        (scripts/hermes_fixers.py::_retry_source, ingestion/scheduler.py)
        are recording "this source was checked at this time", never "every
        symbol of this source is current" — see those callers' own
        docstrings/comments.

        Parameters:
            ticker_list: List of Yahoo Finance ticker symbols.
                         Defaults to YF_TICKER_LIST.
            start_date: Earliest observation date. Callers doing a bounded
                        repair (scripts/hermes_fixers.py::_retry_source)
                        always pass a recent date here — this method's own
                        default ("1990-01-01") is for deliberate, explicitly
                        authorised full-history backfills only (see
                        REPAIR_LOOKBACK_DAYS in hermes_fixers.py).
            should_continue: Optional cooperative-budget check, polled
                        between tickers. When it returns False, the pull
                        stops before the next ticker and this method
                        returns a dict (not the usual list) describing a
                        partial run — see Returns below. Ordinary callers
                        that never pass this keep getting the plain
                        list[dict] they always got. Note this is only
                        checked BETWEEN tickers — one in-flight provider download
                        call cannot itself be interrupted this way; see
                        pull_ticker's own timeout handling and
                        _run_with_timeout in scripts/hermes_operator.py for
                        the outer bound on that case.

        Returns:
            - should_continue is None (default, all existing callers):
              list[dict], one result dict per ticker, unchanged (each dict
              now also carries an "outcome" key — see pull_ticker).
            - should_continue is given and the budget ran out before every
              ticker was attempted: a dict — {"status": "PARTIAL",
              "stopped_by_budget": True, "results": [...per-ticker results
              attempted so far...], "tickers_not_attempted": [...],
              "counts": {"inserted": int, "duplicate_only": int,
              "no_data": int, "error": int, "unattempted": int}}.
              "unattempted" counts tickers never reached because the budget
              ran out — those are NOT checked, and must not be treated as
              "ok" by anything reading this result.
            - should_continue is given and every ticker was attempted: the
              same dict shape with "status": "SUCCESS",
              "stopped_by_budget": False, "tickers_not_attempted": [],
              "counts": {..., "unattempted": 0}.
            - a previous pull_all() call is still active — EITHER in this
              same process (in-process single-flight guard, fix #1) OR in a
              different process against the same database (cross-process
              advisory lock — grid-scheduler and grid-hermes both call
              pull_all independently; see the module comment on
              ``_PULL_ALL_ADVISORY_LOCK_KEY``): this call makes NO attempt
              at all — not even the first ticker — and returns immediately.
              should_continue is None: an empty list ``[]`` (zero tickers
              checked; distinguishable from a real run only by being empty,
              since a real run over an empty ticker_list is degenerate and
              not a supported input). should_continue given: the usual dict
              shape with "status": "SKIPPED", "stopped_by_budget": True (so
              callers like scripts/hermes_fixers.py::_retry_source that gate
              "mark this source freshly checked" on `stopped_by_budget`
              correctly do NOT advance last_pull_at), "tickers_not_attempted"
              equal to the full requested ticker_list, "counts" all-zero
              except "unattempted", and "skipped_reason" naming which guard
              (in-process vs cross-process) skipped the run.
        """
        if ticker_list is None:
            ticker_list = YF_TICKER_LIST

        def _skip_result(reason: str) -> list[dict[str, Any]] | dict[str, Any]:
            log.warning(
                "yfinance pull_all: {reason} — skipping this run entirely "
                "(no tickers attempted)",
                reason=reason,
            )
            if should_continue is None:
                return []
            counts = {"inserted": 0, "duplicate_only": 0, "no_data": 0,
                      "error": 0, "unattempted": len(ticker_list)}
            return {
                "status": "SKIPPED",
                "stopped_by_budget": True,
                "results": [],
                "tickers_not_attempted": list(ticker_list),
                "counts": counts,
                "skipped_reason": reason,
            }

        # In-process single-flight guard (fix #1): non-blocking acquire so a
        # second concurrent pull_all() call IN THIS PROCESS — most commonly
        # the scheduler's next tick finding an earlier orphaned/still-running
        # call — skips its run rather than racing the in-flight one. Cheap
        # (no DB round-trip), so it stays as the first check. See the module
        # docstring on _PULL_ALL_LOCK for why this must be module-level, not
        # an instance attribute.
        if not _PULL_ALL_LOCK.acquire(blocking=False):
            return _skip_result("pull_all already running in this process")

        pg_lock_conn = None
        try:
            # Cross-process single-flight guard: _PULL_ALL_LOCK above cannot
            # see a concurrent pull_all() running in a DIFFERENT process
            # (grid-scheduler vs grid-hermes — see _PULL_ALL_ADVISORY_LOCK_KEY's
            # comment). A Postgres session-level advisory lock can.
            pg_lock_conn = self._try_acquire_pg_advisory_lock()
            if pg_lock_conn is None:
                return _skip_result(
                    "another process holds the cross-process advisory lock"
                )

            log.info(
                "Starting yfinance bulk pull — checking {n} tickers from {sd}",
                n=len(ticker_list),
                sd=start_date,
            )
            results: list[dict[str, Any]] = []
            stopped_by_budget = False
            for idx, ticker in enumerate(ticker_list):
                if should_continue is not None and not should_continue():
                    log.warning(
                        "yfinance bulk pull: budget exhausted after {n}/{total} "
                        "tickers — stopping",
                        n=idx, total=len(ticker_list),
                    )
                    stopped_by_budget = True
                    break
                res = self.pull_ticker(ticker, start_date)
                results.append(res)

            log.info(
                "yfinance bulk pull complete — {ok}/{total} checked successfully",
                ok=sum(1 for r in results if r["status"] == "SUCCESS"),
                total=len(results),
            )

            if should_continue is None:
                return results

            not_attempted = ticker_list[len(results):]
            counts = {"inserted": 0, "duplicate_only": 0, "no_data": 0, "error": 0, "unattempted": 0}
            for r in results:
                outcome = r.get("outcome")
                if outcome in counts:
                    counts[outcome] += 1
                else:
                    counts["error"] += 1
            counts["unattempted"] = len(not_attempted)
            return {
                "status": "PARTIAL" if stopped_by_budget else "SUCCESS",
                "stopped_by_budget": stopped_by_budget,
                "results": results,
                "tickers_not_attempted": not_attempted,
                "counts": counts,
            }
        finally:
            if pg_lock_conn is not None:
                self._release_pg_advisory_lock(pg_lock_conn)
            _PULL_ALL_LOCK.release()


def oracle_and_chart_tickers(engine: Engine) -> list[str]:
    """Equity tickers whose returns GRID scores or charts (split-history backfill universe)."""
    from strategy.ten_year_portfolio import (
        DEFAULT_CHART_UNIVERSE,
        FRONTIER_THEMATIC_UNIVERSE,
    )

    with engine.connect() as conn:
        rows = conn.execute(text("SELECT DISTINCT ticker FROM oracle_predictions")).fetchall()
    tickers = {str(r[0]).upper() for r in rows if r[0]}
    tickers |= set(DEFAULT_CHART_UNIVERSE) | set(FRONTIER_THEMATIC_UNIVERSE)
    return sorted(t for t in tickers if not t.endswith("-USD") and t not in {"BTC", "ETH", "SOL"})


def _main(argv: list[str] | None = None) -> None:
    import argparse

    from db import get_engine

    ap = argparse.ArgumentParser(description="yfinance OHLCV pull (default) or split-history backfill.")
    ap.add_argument("--split-history", action="store_true",
                    help="Record split events (YF:{T}:split_factor). Dry run unless --apply.")
    ap.add_argument("--tickers", nargs="*", default=None,
                    help="With --split-history: tickers (default: oracle + chart universes).")
    ap.add_argument("--apply", action="store_true", help="With --split-history: write the rows.")
    args = ap.parse_args(argv)
    if args.apply and not args.split_history:
        ap.error("--apply only applies to --split-history")

    engine = get_engine()
    puller = YFinancePuller(db_engine=engine)
    if args.split_history:
        tickers = args.tickers or oracle_and_chart_tickers(engine)
        total = with_splits = 0
        for t in tickers:
            r = puller.pull_split_history(t, apply=args.apply)
            total += r["rows_inserted"]
            if r["splits"]:
                with_splits += 1
                print(f"  {t}: {r['status']} splits={r['splits']} inserted={r['rows_inserted']}")
        mode = "apply" if args.apply else "dry_run"
        print(f"{mode}: {len(tickers)} tickers, {with_splits} with splits, {total} rows inserted")
        return
    results = puller.pull_all(start_date="2020-01-01")
    for r in results:
        print(f"  {r['ticker']}: {r['status']} ({r['rows_inserted']} rows)")


if __name__ == "__main__":
    _main()
