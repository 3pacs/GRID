"""Hyperliquid perpetual futures: daily funding paid and open interest.

Public ``info`` endpoint (POST, no key): https://api.hyperliquid.xyz/info

Series, per coin (``hyperliquid.BTC.funding_1d``):

- ``funding_1d``: the sum of the hourly funding rates settled inside one UTC
  day, as a fraction of position value. Positive means longs paid shorts. The
  24 hourly settlements are in ``raw_payload``. A day is stored once, and only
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
from datetime import date, datetime, timedelta, timezone
from datetime import time as dtime
from typing import Any

import requests
from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

from ingestion.base import BasePuller, retry_on_failure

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
_MAX_HOURLY_RATE = 0.04   # the venue caps funding at 4 % an hour
_REQUEST_TIMEOUT = 15
_PAUSE_S = 0.25           # between coins; a default run is about 21 requests
_PAGE_PAUSE_S = 2.5       # between history pages, for the 1,200 weight a minute limit


def day_start_ms(day: date) -> int:
    """Epoch milliseconds of ``day`` 00:00 UTC."""
    return int(datetime.combine(day, dtime.min, timezone.utc).timestamp() * 1000)


def complete_days(rows: list[dict[str, Any]], coin: str) -> dict[date, list[float]]:
    """Group hourly settlements by UTC day and keep the days that have all 24.

    Raises:
        ValueError: on another coin's row, a rate that is not a number or is
            above the venue's cap, or two settlements in one hour.
    """
    by_hour: dict[int, float] = {}
    for row in rows:
        if row.get("coin") != coin:
            raise ValueError(f"funding row for {row.get('coin')!r} in the {coin} answer")
        rate = float(row["fundingRate"])
        if not math.isfinite(rate) or abs(rate) > _MAX_HOURLY_RATE:
            raise ValueError(f"{coin}: hourly funding {rate} is outside the venue's cap")
        hour = int(row["time"]) // _HOUR_MS
        if hour in by_hour:
            raise ValueError(f"{coin}: two funding settlements in one hour")
        by_hour[hour] = rate

    days: dict[date, list[float]] = {}
    for hour in sorted(by_hour):
        day = datetime.fromtimestamp(hour * 3600, timezone.utc).date()
        days.setdefault(day, []).append(by_hour[hour])
    return {day: rates for day, rates in days.items() if len(rates) == 24}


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

    def __init__(self, db_engine: Engine) -> None:
        super().__init__(db_engine)
        self._session = requests.Session()
        self._session.headers.update({"User-Agent": "GRID-Ingestion/1.0"})

    @retry_on_failure(
        max_attempts=3,
        backoff=2.0,
        retryable_exceptions=(ConnectionError, TimeoutError, OSError, requests.RequestException),
    )
    def _post(self, payload: dict[str, Any]) -> Any:
        resp = self._session.post(HL_API, json=payload, timeout=_REQUEST_TIMEOUT)
        resp.raise_for_status()
        return resp.json()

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

    def _pull_funding(self, coin: str, today: date, days_back: int) -> tuple[int, str | None]:
        """Store each completed day in the window that is not stored yet.

        Returns the rows committed and, when yesterday could not be stored,
        why. An older day the venue never completes is left out without an
        error: repeating it every run would hide a new failure.
        """
        series_id = f"hyperliquid.{coin}.funding_1d"
        window = [today - timedelta(days=n) for n in range(days_back, 0, -1)]
        inserted = 0
        # Fetching under the lock makes overlapping runs take turns, so a run
        # that waited sees the other one's rows and does not store them again.
        with self.engine.begin() as conn:
            self._file_advisory_lock(conn, series_id)
            stored = self._get_existing_dates(series_id, conn, window[0], window[-1])
            missing = [day for day in window if day not in stored]
            if not missing:
                return 0, None
            rows = self._fetch_funding(coin, day_start_ms(missing[0]), day_start_ms(today))
            retrieved_at = datetime.now(timezone.utc)
            days = complete_days(rows, coin)
            for day in missing:
                if day in days:
                    payload = {"retrieved_at": retrieved_at.isoformat(), "hourly": days[day]}
                    inserted += self._insert(conn, series_id, day, math.fsum(days[day]), payload)
        yesterday = window[-1]
        if yesterday in missing and yesterday not in days:
            return inserted, f"{yesterday} does not have 24 funding settlements"
        return inserted, None

    def pull_all(self, days_back: int = 20) -> dict[str, Any]:
        """Snapshot open interest and store completed funding days.

        Parameters:
            days_back: How many completed UTC days to check. The default fits
                in one request per coin. A longer history (for example 130, for
                a one-year baseline's minimum) is paged slowly and takes about
                six minutes: run it by hand, not from the scheduler.
        """
        if days_back < 1:
            raise ValueError("days_back must be at least 1")
        contexts = self._fetch_contexts()
        retrieved_at = datetime.now(timezone.utc)
        inserted = 0
        errors: list[str] = []
        not_listed = [c for c in HL_COINS if c not in contexts]
        if not_listed:
            log.warning("Hyperliquid: not listed any more: {c}", c=", ".join(not_listed))
            errors.extend(f"{c}: not listed" for c in not_listed if c in CORE_COINS)

        for coin in HL_COINS:
            if coin in not_listed:
                continue
            for label, step in (
                ("open interest", lambda c=coin: self._pull_open_interest(c, contexts[c], retrieved_at)),
                ("funding", lambda c=coin: self._pull_funding(c, retrieved_at.date(), days_back)),
            ):
                try:
                    rows, problem = step()
                    inserted += rows
                except (requests.RequestException, OSError, ValueError, KeyError, TypeError) as exc:
                    problem = str(exc) or type(exc).__name__
                if problem:
                    log.warning("Hyperliquid {c} {l}: {e}", c=coin, l=label, e=problem)
                    errors.append(f"{coin} {label}: {problem}")
            time.sleep(_PAUSE_S)

        log.info("Hyperliquid: {n} rows, {e} errors", n=inserted, e=len(errors))
        result: dict[str, Any] = {
            "status": "PARTIAL" if errors else "SUCCESS",
            "rows_inserted": inserted,
            "not_listed": not_listed,
        }
        if errors:
            result["errors"] = errors
        return result
