"""Hyperliquid perpetual futures: daily funding paid and open interest.

Public ``info`` endpoint (POST, no key): https://api.hyperliquid.xyz/info

Series, per coin (``hyperliquid.BTC.funding_1d``):

- ``funding_1d``: the sum of the hourly funding rates settled inside one UTC
  day, as a fraction of position value. Positive means longs paid shorts. The
  24 settlements, each ``[time in epoch ms, rate]``, are in ``raw_payload``. A day is stored once, and only
  when it is over and all 24 settlements are present.
- ``open_interest_usd``: open interest times mark price at the moment of the
  pull. Every run adds a vintage for that UTC day, so the latest row of a past
  day is that day's last snapshot, not a daily average.

Hyperliquid settles funding every HOUR. ``funding`` and ``fundingRate`` are
hourly rates, unlike the 8-hour rates of most venues: 0.0000125 an hour is the
usual 0.01 % per 8 hours.

This puller only measures. It writes no ``signal_sources`` rows: whether a
funding extreme says anything about price is untested, and a BUY/SELL row there
would be scored and used as a signal. The public API has no liquidation feed,
so nothing here measures liquidations.

Point in time: a row is known from its ``pull_timestamp``. Days fetched as
history were not known to GRID on those days, so ``pit_available`` is false.
"""

from __future__ import annotations

import math
import time
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
from datetime import time as dtime
from typing import Any

import requests
from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import InterfaceError, OperationalError

from ingestion.base import BasePuller

HL_API = "https://api.hyperliquid.xyz/info"

# The venue's own names: PEPE trades there as kPEPE (1,000 PEPE a contract).
CORE_COINS: tuple[str, ...] = ("BTC", "ETH", "SOL")
HL_COINS: tuple[str, ...] = CORE_COINS + (
    "DOGE", "XRP", "AVAX", "LINK", "ARB", "SUI", "OP", "APT", "SEI", "TIA",
    "kPEPE", "WIF", "JUP", "ONDO", "AAVE", "RENDER", "INJ",
)

_HOUR_MS = 3_600_000
_DAY_MS = 24 * _HOUR_MS
_PAGE_ROWS = 500          # fundingHistory returns at most this many rows
_MAX_HOURLY_RATE = 0.04   # sanity bound: the venue's own cap has been 4 % an hour or lower
_MAX_NOT_LISTED = 4       # more tracked coins gone than this is a broken answer, not delistings
_REQUEST_TIMEOUT = 15
_ATTEMPTS = 3
_SLEEP_STEP_S = 5.0  # a long wait still ends within this much of the deadline
_PAUSE_S = 0.25           # between coins; a default run is about 21 requests
_PAGE_PAUSE_S = 2.5       # between history pages, for the 1,200 weight a minute limit


def day_start_ms(day: date) -> int:
    """Epoch milliseconds of ``day`` 00:00 UTC."""
    return int(datetime.combine(day, dtime.min, timezone.utc).timestamp() * 1000)


def complete_days(
    rows: list[dict[str, Any]], coin: str,
) -> tuple[dict[date, list[tuple[int, float]]], dict[date, str]]:
    """Group hourly settlements by UTC day.

    Returns:
        The days that have all 24 settlements, each as (epoch ms, rate) in time
        order, and for every other day seen why it is not usable. A bad settlement spoils its own day only.

    Raises:
        ValueError: on another coin's row: the whole answer is wrong.
    """
    hours: dict[date, dict[int, tuple[int, float]]] = {}
    unusable: dict[date, str] = {}
    for row in rows:
        if row.get("coin") != coin:
            raise ValueError(f"funding row for {row.get('coin')!r} in the {coin} answer")
        settled_ms = int(row["time"])
        hour = settled_ms // _HOUR_MS
        day = datetime.fromtimestamp(hour * 3600, timezone.utc).date()
        try:
            rate = float(row["fundingRate"])
        except (KeyError, TypeError, ValueError):
            rate = math.nan
        if not math.isfinite(rate) or abs(rate) > _MAX_HOURLY_RATE:
            unusable.setdefault(day, f"hourly funding {rate} is out of bounds")
        elif hour in hours.setdefault(day, {}):
            unusable.setdefault(day, "two funding settlements in one hour")
        else:
            hours[day][hour] = (settled_ms, rate)
    for day, rates in hours.items():
        if len(rates) != 24:
            unusable.setdefault(day, f"{len(rates)} of 24 funding settlements")
    good = {day: [rates[h] for h in sorted(rates)] for day, rates in hours.items() if day not in unusable}
    return good, unusable


def _retry_after(exc: Exception) -> float:
    """The venue's Retry-After in seconds, at most a minute; 0 when it gave none."""
    headers = getattr(getattr(exc, "response", None), "headers", None) or {}
    try:
        return min(60.0, max(0.0, float(headers.get("Retry-After", 0))))
    except (TypeError, ValueError):
        return 0.0


def _refused(exc: Exception) -> bool:
    """The venue rejected the request itself (4xx), so asking again is useless."""
    code = getattr(getattr(exc, "response", None), "status_code", None) or 0
    return 400 <= code < 500 and code not in (408, 429)


class PullStopped(RuntimeError):
    """The scheduler's time for this run is over."""


class HyperliquidPuller(BasePuller):
    """Daily funding and open interest for the tracked perpetuals."""

    SOURCE_NAME: str = "hyperliquid"
    SOURCE_CONFIG: dict[str, Any] = {
        "base_url": HL_API,
        "cost_tier": "FREE",
        "latency_class": "INTRADAY",
        "pit_available": False,
        "revision_behavior": "NEVER",
        "trust_score": "HIGH",
        "priority_rank": 30,
    }

    #: The current run's deadline check; ``pull_all`` sets it.
    _should_continue: Callable[[], bool] = staticmethod(lambda: True)

    def __init__(self, db_engine: Engine) -> None:
        super().__init__(db_engine)
        self._session = requests.Session()
        self._session.headers.update({"User-Agent": "GRID-Ingestion/1.0"})

    def _post(self, payload: dict[str, Any]) -> Any:
        """One answer, trying up to three times while the run still has time."""
        for attempt in range(1, _ATTEMPTS + 1):
            try:
                resp = self._session.post(HL_API, json=payload, timeout=_REQUEST_TIMEOUT)
                resp.raise_for_status()
                return resp.json()
            except (requests.RequestException, OSError) as exc:
                if attempt == _ATTEMPTS or _refused(exc):
                    raise
                pause = max(2.0 ** attempt, _retry_after(exc))
                log.warning("Hyperliquid {t}: attempt {a} failed ({e}), next in {p:.0f} s",
                            t=payload["type"], a=attempt, e=type(exc).__name__, p=pause)
            for step in range(math.ceil(pause / _SLEEP_STEP_S)):
                self._check_time()
                time.sleep(min(_SLEEP_STEP_S, pause - step * _SLEEP_STEP_S))
            self._check_time()
        raise AssertionError("unreachable")

    def _check_time(self) -> None:
        if not self._should_continue():
            raise PullStopped("out of time")

    def _fetch_contexts(self) -> dict[str, dict[str, Any]]:
        """Current open interest and prices by coin, delisted coins left out."""
        meta = self._post({"type": "metaAndAssetCtxs"})
        if not isinstance(meta, list) or len(meta) != 2:
            raise ValueError("unexpected metaAndAssetCtxs answer")
        universe, contexts = meta[0]["universe"], meta[1]
        if len(universe) != len(contexts):
            raise ValueError("universe and contexts differ in length")
        return {u["name"]: c for u, c in zip(universe, contexts) if not u.get("isDelisted")}

    def _fetch_funding(self, coin: str, start_ms: int, end_ms: int) -> list[dict[str, Any]]:
        """Hourly settlements with start_ms <= time < end_ms, oldest first."""
        rows: list[dict[str, Any]] = []
        cursor = start_ms
        while cursor < end_ms:
            self._check_time()
            page = self._post(
                {"type": "fundingHistory", "coin": coin, "startTime": cursor, "endTime": end_ms - 1}
            )
            if not isinstance(page, list):
                raise ValueError(f"{coin}: unexpected fundingHistory answer")
            rows.extend(r for r in page if start_ms <= int(r["time"]) < end_ms)
            if len(page) < _PAGE_ROWS:
                break
            following = int(page[-1]["time"]) + 1
            if following <= cursor:
                raise ValueError(f"{coin}: funding history does not advance")
            cursor = following
            time.sleep(_PAGE_PAUSE_S)
        return rows

    def _insert(self, conn: Any, series_id: str, day: date, value: float, payload: dict[str, Any]) -> int:
        # The database clock now, not the transaction's start: a row must not
        # look known during the lock wait or the download.
        received_at = conn.execute(text("SELECT clock_timestamp()")).scalar()
        result = self._insert_raw(
            conn, series_id, day, value, raw_payload=payload, return_result=True, received_at=received_at
        )
        if result.rowcount != 1:
            raise RuntimeError(f"insert of {series_id} {day} reported {result.rowcount} rows")
        return 1

    def _pull_open_interest(self, coin: str, ctx: dict[str, Any], retrieved_at: datetime) -> tuple[int, str | None]:
        contracts, mark = float(ctx["openInterest"]), float(ctx["markPx"])
        value = contracts * mark
        if not math.isfinite(value) or contracts < 0 or mark <= 0:
            raise ValueError(f"{coin}: unusable open interest {contracts} at mark {mark}")
        payload = {
            "retrieved_at": retrieved_at.isoformat(),
            "open_interest": ctx["openInterest"],
            "mark_price": ctx["markPx"],
            "oracle_price": ctx.get("oraclePx"),
            "funding_hourly_now": ctx.get("funding"),
            "volume_24h_usd": ctx.get("dayNtlVlm"),
        }
        with self.engine.begin() as conn:
            return self._insert(conn, f"hyperliquid.{coin}.open_interest_usd", retrieved_at.date(), value, payload), None

    def _pull_funding(
        self, coin: str, today: date, days_back: int, gaps: list[str],
    ) -> tuple[int, str | None]:
        """Store each completed day in the window that is not stored yet.

        Returns the rows committed and, when yesterday could not be stored,
        why. An older day the venue never completes goes into ``gaps`` and is
        not an error: repeating it every run would hide a new failure.
        """
        series_id = f"hyperliquid.{coin}.funding_1d"
        window = [today - timedelta(days=n) for n in range(days_back, 0, -1)]
        with self.engine.connect() as conn:
            stored = self._get_existing_dates(series_id, conn, window[0], window[-1])
        missing = [day for day in window if day not in stored]
        if not missing:
            return 0, None
        # Downloaded with no transaction open: a slow venue must not hold a
        # connection or the lock.
        rows = self._fetch_funding(coin, day_start_ms(missing[0]), day_start_ms(today))
        retrieved_at = datetime.now(timezone.utc)
        days, unusable = complete_days(rows, coin)
        inserted = 0
        self._check_time()  # the scheduler may have given this run up meanwhile
        if any(day in days for day in missing):
            # Overlapping runs take turns here, and each looks again at what
            # is stored, so a day is never stored twice.
            with self.engine.begin() as conn:
                self._file_advisory_lock(conn, series_id)
                stored = self._get_existing_dates(series_id, conn, window[0], window[-1])
                for day in missing:
                    if day in days and day not in stored:
                        payload = {"retrieved_at": retrieved_at.isoformat(), "hourly": [list(pair) for pair in days[day]]}
                        inserted += self._insert(conn, series_id, day, math.fsum(rate for _, rate in days[day]), payload)
        reasons = {day: unusable.get(day, "no funding settlements") for day in missing if day not in days}
        yesterday = window[-1]
        gaps.extend(f"{coin} {day}: {why}" for day, why in reasons.items() if day != yesterday)
        return inserted, f"{yesterday}: {reasons[yesterday]}" if yesterday in reasons else None

    def pull_all(
        self, days_back: int = 20, should_continue: Callable[[], bool] | None = None,
    ) -> dict[str, Any]:
        """Snapshot open interest and store completed funding days.

        Parameters:
            days_back: How many completed UTC days to check. The default fits
                in one request per coin. A longer history (for example 130, for
                a one-year baseline's minimum) is paged slowly and takes about
                six minutes: run it by hand, not from the scheduler.
            should_continue: The scheduler's deadline check. When it turns
                false the run stops before its next request and is PARTIAL;
                the next run stores what is missing.
        """
        if days_back < 1:
            raise ValueError("days_back must be at least 1")
        self._should_continue = should_continue or (lambda: True)
        contexts = self._fetch_contexts()
        retrieved_at = datetime.now(timezone.utc)
        inserted = 0
        errors: list[str] = []
        gaps: list[str] = []
        not_listed = [c for c in HL_COINS if c not in contexts]
        if not_listed:
            log.warning("Hyperliquid: not listed any more: {c}", c=", ".join(not_listed))
            errors.extend(f"{c}: not listed" for c in not_listed if c in CORE_COINS)
            if len(not_listed) > _MAX_NOT_LISTED:
                errors.append(f"{len(not_listed)} of {len(HL_COINS)} tracked coins are not listed")

        listed = [c for c in HL_COINS if c not in not_listed]
        # Every snapshot is written before the first download, so that a slow
        # run cannot store its older snapshot after a newer run's.
        steps = [(c, "open interest", lambda c=c: self._pull_open_interest(c, contexts[c], retrieved_at)) for c in listed]
        steps += [(c, "funding", lambda c=c: self._pull_funding(
            c, retrieved_at.date(), days_back, gaps)) for c in listed]
        try:
            for coin, label, step in steps:
                self._check_time()
                try:
                    rows, problem = step()
                    inserted += rows
                except (requests.RequestException, OSError, ValueError, KeyError, TypeError) as exc:
                    problem = str(exc) or type(exc).__name__
                except (OperationalError, InterfaceError) as exc:
                    # A dropped session costs this step, not the later ones.
                    # Types only: the driver's message can name the host and
                    # the database. Hermes classifies on the driver's module.
                    cause = type(exc.orig)
                    problem = f"database: {type(exc).__name__} ({cause.__module__}.{cause.__name__})"
                if problem:
                    log.warning("Hyperliquid {c} {l}: {e}", c=coin, l=label, e=problem)
                    errors.append(f"{coin} {label}: {problem}")
                if label == "funding":
                    time.sleep(_PAUSE_S)
        except PullStopped:
            log.warning("Hyperliquid: out of time at {c} {l}", c=coin, l=label)
            errors.append(f"out of time at {coin} {label}")

        if gaps:
            log.info("Hyperliquid: days without usable funding: {g}", g="; ".join(gaps))
        log.info("Hyperliquid: {n} rows, {e} errors", n=inserted, e=len(errors))
        result: dict[str, Any] = {
            "status": ("PARTIAL" if inserted else "FAILED") if errors else "SUCCESS",
            "rows_inserted": inserted,
            "not_listed": not_listed,
            "gaps": gaps,
        }
        if errors:
            result["errors"] = errors
        return result
