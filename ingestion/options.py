"""GRID — Options chain ingestion (Cboe delayed quotes, Yahoo fallback).

Pulls options chains for equity tickers, computes daily signals
(put/call ratio, max pain, IV skew, total OI, vol surface metrics),
and pushes to resolved_series for PIT-correct access.

Primary provider since 2026-11-06: Cboe's delayed-quotes JSON (one request
per ticker, ~15 min delayed, full OPRA chain). Yahoo Finance's crumb+cookie
API is the per-ticker fallback when Cboe fails in transport. The
source_catalog row is still named YFINANCE_OPTIONS (id wired through the
smart scheduler and Hermes); the per-ticker provider is logged.
"""

from __future__ import annotations

import json
import math
import os
import re
import time
from datetime import date, datetime, timezone
from typing import Any, Callable, Mapping
from uuid import uuid4
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import requests
from loguru import logger as log
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.pool import NullPool

from ingestion.base import BasePuller
from ingestion.market_calendar import is_market_open
from store.options_iv import CALL_WING, PUT_WING, fixed_moneyness_wings
from store.options_provenance import provider_is_schwab

# Tickers with listed equity options
EQUITY_TICKERS: list[str] = [
    "SPY", "QQQ", "IWM",           # Index ETFs
    "AAPL", "MSFT", "NVDA", "TSLA", "AMZN", "META", "GOOGL", "AVGO",  # Mega-cap tech
    "JPM", "BAC", "GS", "BLK", "UNH", "BRK-B",  # Financials/Insurance
    "JNJ", "PFE", "MRK", "ABBV", "LLY", "TMO",   # Healthcare
    "EOG", "DVN", "XOM",           # Energy
    "CMCSA", "CI", "PYPL", "CRM", "V", "MA",      # Software/Payments
    "RTX", "GD", "HD", "COST", "PG", "KO", "PEP", # Industrials/Staples
    "INTC", "AMD",                  # Semis
]

# Maximum expirations to pull per ticker
MAX_EXPIRATIONS = 12
MAX_CAPTURE_SECONDS = 120  # each in-flight Yahoo request also has a 15s timeout
# Final catalog publication has no provider work. Short connection/statement
# limits and a local transaction deadline fit inside the scheduler's 60s margin.
CATALOG_PUBLICATION_SECONDS = 15
_EQUITY_TZ = ZoneInfo("America/New_York")
# Regular equity session open, America/New_York wall clock. Before this instant
# on a session day Yahoo's quote still carries the PREVIOUS session's
# ``regularMarketTime`` (there has been no regular-session print yet), so
# ``_regular_market_time`` cannot date a chain to today and every ticker
# would otherwise end as FAILED "incomplete options chain response" -- the
# grid-hermes 2026-10-20 04:00:49Z smart:options run (00:00:49 ET, 0/211
# tickers, pull_log "no ticker succeeded"). That is not a provider failure:
# it is "no session quote yet", the same nothing-to-capture truth as a
# closed day, so it is reported as SKIPPED without contacting the provider.
# A stale quote served AFTER the open stays FAILED (provider defect).
REGULAR_SESSION_OPEN_ET = (9, 30)
DEFAULT_CAPTURE_SOURCE = "options_puller"

# Tickers Yahoo serves no listed options for. The catalyst universe carries
# ~30 sub-$2B names (NUOX, VXRT, TKPHF, ...) that have no listed options; on
# grid-hermes every one of them was re-fetched and re-warned on every run
# (336 lines in the 24 h to 2026-11-04) and, reported SKIPPED/FAILED, kept the
# whole options source PARTIAL. A confirmed "no listed options" answer is
# remembered for NO_OPTIONS_TTL_SECONDS in process memory, logged once per
# ticker per TTL, and reported per ticker as NO_NEW_DATA with
# ``no_options=True`` -- a checked ticker with nothing to capture. After the
# TTL the ticker is probed again, so a new listing is picked up within a day.
# Hand-listed EQUITY_TICKERS are never cached: they are known optionable, so
# an empty answer for them stays a visible incomplete capture.
NO_OPTIONS_TTL_SECONDS = 24 * 3600
_NO_OPTIONS_UNTIL: dict[str, float] = {}


class _NoChain:
    """``get_options`` result for a well-formed response carrying no chain.

    Falsy, so any caller that only checks ``if not chain`` keeps treating it
    as a failed fetch; ``_pull_ticker`` checks identity to tell "this symbol
    has no listed options" from a transport failure.
    """

    def __bool__(self) -> bool:
        return False

    def __repr__(self) -> str:
        return "NO_CHAIN"


NO_CHAIN = _NoChain()


class OptionsRequestWithheld(Exception):
    """A provider's client held back a request it was about to send. Nothing was asked.

    Raised by the Schwab client (``ingestion/options_schwab.py``) when, at the
    moment a ``/chains`` request would go out, the caller's latest send time
    has passed, the busy part of the clock ends after it or has not been left,
    or the shared call ledger shows a rate-limit hold. No request was made and
    none is counted.
    The ticker is SKIPPED with ``reason`` and no later Schwab name is
    requested in this run. Not a refusal by the provider and not a failure.
    """

    def __init__(self, provider: str, reason: str) -> None:
        self.provider = provider
        self.reason = reason
        super().__init__(f"{provider} request withheld ({reason})")


class OptionsSourceAccessDenied(Exception):
    """The options source refused us; not a diagnosis of optionability.

    Raised only on evidence of a refusal (``_is_access_denial``): any 401, or
    a 403 for a hand-listed known-optionable ticker. Cboe's CDN also answers
    403 for symbols with no listed options, so a 403 for any other symbol is
    ``NO_CHAIN``, not a denial.
    """

    reason = "source_access_denied"

    def __init__(self, provider: str, http_status: int) -> None:
        self.provider = provider
        self.http_status = http_status
        super().__init__(f"{provider} access denied (HTTP {http_status})")


class OptionsSourceStopped(OptionsSourceAccessDenied):
    """The source must not be asked again this run; not a refusal of access.

    Raised by a provider that shares a request allowance (Schwab,
    ``ingestion/options_schwab.py``) on a rate limit, an outage or an expired
    login. The run stops exactly as it does for an access denial, so later
    tickers are not requested, but the result says what happened.
    """

    reason = "source_stopped"

    def __init__(self, provider: str, http_status: int, why: str) -> None:
        self.provider = provider
        self.http_status = http_status
        Exception.__init__(self, f"{provider} {why}" + (f" (HTTP {http_status})" if http_status else ""))



def _is_access_denial(ticker: str, http_status: int) -> bool:
    """True when ``http_status`` for ``ticker`` means the source refused us.

    401 always does. 403 does only for a hand-listed ``EQUITY_TICKERS`` name
    (e.g. SPY): those are known optionable, so a 403 there cannot mean "no
    listed options". For any other symbol Cboe's 403 is its routine answer
    for a symbol without a chain.
    """
    if http_status == 401:
        return True
    return http_status == 403 and ticker in EQUITY_TICKERS


def _no_options_cached(ticker: str) -> bool:
    until = _NO_OPTIONS_UNTIL.get(ticker)
    if until is None:
        return False
    if time.monotonic() >= until:
        del _NO_OPTIONS_UNTIL[ticker]
        return False
    return True


def _no_options_result(ticker: str, why: str) -> dict[str, Any]:
    """Remember ``ticker`` as optionless (unless hand-listed) and report it."""
    if ticker in EQUITY_TICKERS:
        log.warning("{t}: {w} (hand-listed optionable ticker; not cached)", t=ticker, w=why)
        return {"ticker": ticker, "status": "SKIPPED", "rows_inserted": 0, "reason": why}
    _NO_OPTIONS_UNTIL[ticker] = time.monotonic() + NO_OPTIONS_TTL_SECONDS
    log.info(
        "{t}: no listed options ({w}) -- not re-checked for {h}h",
        t=ticker, w=why, h=NO_OPTIONS_TTL_SECONDS // 3600,
    )
    return {"ticker": ticker, "status": "NO_NEW_DATA", "rows_inserted": 0,
            "reason": f"no listed options: {why}", "no_options": True}


class _OptionsBudgetExpired(Exception):
    """Stop a capture without publishing an incomplete chain."""


def _check_budget(should_continue: Callable[[], bool] | None) -> None:
    if should_continue is not None and not should_continue():
        raise _OptionsBudgetExpired


def _affected_rows(result: Any) -> int | None:
    count = getattr(result, "rowcount", None)
    return count if isinstance(count, int) and not isinstance(count, bool) and count >= 0 else None


# One capture batch, and one contract of it. Shared with ``ingestion/options_long_expiry.py``.
BATCH_INSERT_SQL = (
    "INSERT INTO options_capture_batches "
    "(capture_batch_id, ticker, snap_date, capture_ordinal, "
    "capture_started_at, capture_completed_at, row_count, "
    "spot_price, capture_source, provider_regular_market_at, spot_provider, clock_metadata) "
    "VALUES (:batch_id, :ticker, :snap_date, :ordinal, "
    ":started_at, :completed_at, :row_count, :spot, :source, :spot_market_at, :spot_provider, CAST(:clock_metadata AS JSONB))"
)
CONTRACT_INSERT_SQL = (
    "INSERT INTO options_snapshots_all "
    "(ticker, snap_date, expiry, opt_type, strike, "
    "last_price, bid, ask, volume, open_interest, "
    "implied_vol, in_the_money, capture_batch_id, "
    "capture_ordinal, capture_started_at, capture_completed_at, "
    "provider_regular_market_at, clock_metadata) "
    "VALUES (:ticker, :snap_date, :expiry, :opt_type, :strike, "
    ":last_price, :bid, :ask, :volume, :oi, :iv, :itm, "
    ":batch_id, :ordinal, :started_at, :completed_at, "
    ":provider_regular_market_at, CAST(:clock_metadata AS JSONB))"
)


def snapshot_row(opt: Mapping[str, Any], *, ticker: str, snap_date: str, expiry: str, opt_type: str, batch_id: str,
                 market_at: datetime) -> dict[str, Any]:
    """``CONTRACT_INSERT_SQL`` values of one provider contract, without the batch's ordinal and capture times."""
    clocks = opt.get("clockMetadata")
    return {
        "ticker": ticker, "snap_date": snap_date, "expiry": expiry, "opt_type": opt_type, "strike": opt.get("strike"),
        "last_price": opt.get("lastPrice"), "bid": opt.get("bid"), "ask": opt.get("ask"),
        "volume": opt.get("volume", 0) or 0, "oi": opt.get("openInterest", 0) or 0,
        "iv": opt.get("impliedVolatility"), "itm": opt.get("inTheMoney", False), "batch_id": batch_id,
        "provider_regular_market_at": market_at,
        "clock_metadata": json.dumps(clocks) if isinstance(clocks, dict) else None,
    }


class OptionsPullResults(list[dict[str, Any]]):
    """Per-ticker list, with the source-wide outcome available to wrappers.

    GEM can still iterate/serialize this as a list. Wrappers must classify
    ``summary`` rather than infer source freshness from one successful item.
    Explicit ticker lists, reduced expiry caps and omitted catalyst tickers
    are subsets even if every requested ticker succeeded.
    """

    # Per-ticker SKIPPED reasons meaning "checked: Yahoo lists no options
    # chain for this symbol today". 2026-11-04: every full run reported
    # PARTIAL "source coverage incomplete" (yfinance_options stale since
    # 2026-09-29) because ~31 catalyst-universe names -- OTC/foreign listings
    # (TKPHF, SNYNF), micro caps without listed options (VXRT, ONCY) and
    # delisted symbols (NUOX) -- can never produce a chain. They are
    # accounted-for coverage, not failures. The hand-listed EQUITY_TICKERS
    # always have listed options, so for them the same answer is still a
    # capture failure.
    _CLEAN_NO_CHAIN_REASONS: frozenset[str] = frozenset({
        "no expirations", "no chain listed", "no dated regular-market price",
    })
    _CORE_TICKERS: frozenset[str] = frozenset(EQUITY_TICKERS)
    # Per-ticker ``reason`` values that end a run without requesting later
    # tickers: a refusal of access, or a source that must not be asked again
    # (``OptionsSourceStopped``).
    _RUN_STOP_REASONS: frozenset[str] = frozenset({"source_access_denied", "source_stopped"})

    def __init__(self, items: list[dict[str, Any]], *, full_universe: bool,
                 covered_earlier: frozenset[str] | None = None) -> None:
        super().__init__(items)
        self.full_universe = full_universe
        self.publication_error: str | None = None
        # Schwab-mode full-universe runs only (ingestion/options_schwab.py TailCursor): names an
        # earlier run of this session day captured or accounted for. None on every other path,
        # where coverage is this run's alone.
        self.covered_earlier = covered_earlier

    @classmethod
    def _is_clean_no_chain(cls, result: Mapping[str, Any]) -> bool:
        return (
            result.get("status") == "SKIPPED"
            and result.get("reason") in cls._CLEAN_NO_CHAIN_REASONS
            and result.get("ticker") not in cls._CORE_TICKERS
        )

    @classmethod
    def accounts_for(cls, result: Mapping[str, Any]) -> bool:
        """True when ``result`` completes its ticker's coverage: the three cases ``summary`` counts."""
        return (result.get("status") == "SUCCESS"
                or bool(result.get("no_options") and result.get("status") == "NO_NEW_DATA")
                or cls._is_clean_no_chain(result))

    def _covered_earlier(self, result: dict[str, Any]) -> bool:
        return (self.covered_earlier is not None and result.get("ticker") in self.covered_earlier
                and not self.accounts_for(result))

    @property
    def summary(self) -> dict[str, Any]:
        statuses = [r.get("status") for r in self]
        counts = [r.get("rows_inserted") for r in self]
        known_rows = all(isinstance(n, int) and not isinstance(n, bool) and n >= 0 for n in counts)
        rows = sum(counts) if known_rows else None
        ok = statuses.count("SUCCESS")
        deferred = statuses.count("DEFERRED")
        # Checked tickers with nothing to capture complete coverage rather
        # than break it: cached/confirmed "no listed options" (NO_NEW_DATA,
        # no_options=True) and the remaining clean SKIPPED no-chain reasons
        # for non-core tickers. A row is one or the other, never both.
        no_options = sum(1 for r in self if r.get("no_options") and r.get("status") == "NO_NEW_DATA")
        no_data = [r.get("ticker") for r in self if self._is_clean_no_chain(r)]
        # Always empty unless covered_earlier is set (schwab-mode session cycle).
        earlier = [r.get("ticker") for r in self if self._covered_earlier(r)]
        if not self or all(s == "SKIPPED" for s in statuses):
            reasons = sorted({str(r["reason"]) for r in self if r.get("reason")})
            status, note = "SKIPPED", "no ticker capture completed"
            if reasons:
                note = f"{note}: {', '.join(reasons)}"
        elif not ok and not deferred and not no_options:
            status, note = "FAILED", "no ticker succeeded"
        elif (self.publication_error or not self.full_universe
                or ok + no_options + len(no_data) + len(earlier) != len(self) or not known_rows):
            status, note = "PARTIAL", self.publication_error or "source coverage incomplete or row count unknown"
            if not self.publication_error and self.full_universe and known_rows:
                missing = [r.get("ticker") for r in self
                           if r.get("status") != "SUCCESS" and not self._is_clean_no_chain(r)
                           and not (r.get("no_options") and r.get("status") == "NO_NEW_DATA")
                           and not self._covered_earlier(r)]
                note = f"{note}: {len(missing)} tickers not captured ({', '.join(map(str, missing[:10]))})"
        elif not rows:
            status, note = "NO_NEW_DATA", "run completed, 0 rows written"
        elif earlier:
            status, note = "SUCCESS", "full default universe captured across this session's runs"
        else:
            status, note = "SUCCESS", "full default universe captured"
        denied = next((r for r in self if r.get("reason") in self._RUN_STOP_REASONS), None)
        if denied is not None and status in ("PARTIAL", "FAILED"):
            note = f"{denied['error']}; remaining tickers not requested"
        elif status in ("PARTIAL", "FAILED"):
            # A rate limit on the last name asked leaves no later name to stop
            # on; say so here or the run reads as an ordinary incomplete chain.
            limited = next((r.get("rate_limited") for r in self if r.get("rate_limited")), None)
            if limited is not None:
                note = f"{note}; {limited}"
        summary = {
            "status": status, "rows_inserted": rows,
            "scope": "full_universe" if self.full_universe else "subset",
            "tickers_total": len(self), "tickers_ok": ok,
            "tickers_deferred": deferred,
            "tickers_no_chain": len(no_data),
            "no_chain_tickers": no_data[:50],
            "tickers_no_options": no_options,
            "snapshots": sum(r.get("snapshots", 0) for r in self),
            "error": note if status in ("PARTIAL", "FAILED") else None,
            "reason": note,
        }
        if self.covered_earlier is not None:
            # Schwab mode only, so the default summary keeps its exact keys.
            summary["coverage"] = "session_cycle"
            summary["tickers_covered_earlier"] = len(earlier)
        return summary



def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _before_regular_open(now: datetime) -> bool:
    """True before the regular equity session opens on ``now``'s ET day."""
    local = now.astimezone(_EQUITY_TZ)
    return (local.hour, local.minute) < REGULAR_SESSION_OPEN_ET


def automatic_options_capture_guard(engine: Engine, *, writer: str | None = None) -> dict[str, Any] | None:
    """Owner-gated daily-writer policy for automatic secondary callers only.

    Batch existence is diagnostic, never proof of complete source coverage or
    scheduler provenance. Secondary writers also defer with no batches: letting
    one start while the daily writer is fetching would recreate the race. The
    daily scheduler and explicit GEM capture do not call this guard.

    ``writer``: only the dedicated options runner passes one
    (``DEDICATED_CAPTURE_SOURCE``). Under the ``daily_scheduler`` policy it is
    accepted only while the dedicated hand-off is active
    (``dedicated_handoff_active``): then it runs the daily scheduler's
    handed-off slots, so it is that writer's stand-in, not a secondary one.
    Without the hand-off it is refused like any other writer. Every other
    caller passes no writer and is judged exactly as before.
    """
    policy = os.getenv("GRID_OPTIONS_AUTOMATIC_WRITER_POLICY", "legacy").strip().lower()
    if policy in {"", "legacy"}:
        return None
    result: dict[str, Any] = {
        "status": "SKIPPED", "outcome": "SKIPPED", "rows_inserted": 0,
        "reason": "daily_scheduler_owns_options",
        "observed_session": _utc_now().date().isoformat(),
        "registered_non_gem_batches": None, "captured_tickers": None,
    }
    if policy != "daily_scheduler":
        result["reason"] = "invalid_options_writer_policy"
        return result
    if writer is not None and writer == DEDICATED_CAPTURE_SOURCE and dedicated_handoff_active():
        return None
    try:
        with engine.connect() as conn:
            conn.execute(text("SET TRANSACTION READ ONLY"))
            conn.execute(text("SET LOCAL statement_timeout = '5s'"))
            conn.execute(text("SET LOCAL lock_timeout = '1s'"))
            row = conn.execute(text(
                "SELECT COUNT(*), COUNT(DISTINCT ticker) FROM options_capture_batches "
                "WHERE snap_date = :day AND capture_source <> 'gem' "
                # One more expiry of a closing capture (ingestion/options_long_expiry.py), not a capture.
                "AND capture_source <> 'options_closing_long_expiry'"
            ), {"day": result["observed_session"]}).fetchone()
            result.update(registered_non_gem_batches=int(row[0]), captured_tickers=int(row[1]))
    except Exception as exc:
        # A failed observation cannot grant another writer permission. Avoid
        # publishing connection details from driver exceptions.
        log.warning("Options writer-policy observation unavailable ({kind})", kind=type(exc).__name__)
        result["observation_error"] = type(exc).__name__
    return result


def _regular_market_time(quote: Any, session_day: date) -> datetime | None:
    """Read Yahoo's *reported quote time*, not an options-chain revision time."""
    if not isinstance(quote, dict):
        return None
    raw = quote.get("regularMarketTime")
    if (not isinstance(raw, (int, float)) or isinstance(raw, bool)
            or not math.isfinite(raw)):
        return None
    try:
        reported = datetime.fromtimestamp(raw, timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None
    if (reported.date() != session_day
            or reported.astimezone(_EQUITY_TZ).date() != session_day):
        return None
    return reported


def _page_quote_time(page: Any, session_day: date) -> datetime | None:
    """Quote time of one provider page if it dates the page to ``session_day``.

    None is the "undated quote" verdict ``_pull_ticker`` refuses a capture on.
    ``CboeFirstOptionsClient`` asks the same question of Cboe's first page to
    decide whether to try Yahoo, so the two can never disagree.
    """
    if not isinstance(page, dict):
        return None
    return _regular_market_time(page.get("quote"), session_day)


# Catalyst-universe coverage (2026-09-10).
#
# EQUITY_TICKERS above is 41 hand-listed mega caps. Measured on 2026-09-10,
# options_daily_signals held zero rows for every sub-$2B catalyst name the Long
# Plays board tracks — OLMA, TECX, OCGN, MLTX, RNAC, ANNX, DNTH, BLTE, APGE,
# MESO among them. That single gap disabled two things at once: the options
# expression of a catalyst bet, and the IV surface that
# ``intelligence.catalyst_ev.upside_multiple_from_iv`` inverts for its upside
# anchor. The names with the most convex payoff were the only ones with no
# chain data.
#
# Yahoo lists chains for most of these, so the fix is coverage, not a vendor:
# union the hand-list with the tickers that actually have a dated catalyst.
CATALYST_UNIVERSE_HORIZON_DAYS: int = 560
CATALYST_UNIVERSE_MAX_TICKERS: int = 200

_CATALYST_UNIVERSE_SQL = text(
    """
    SELECT DISTINCT cc.ticker
    FROM catalyst_calendar cc
    WHERE cc.is_active
      AND cc.expected_date >= CURRENT_DATE
      AND cc.expected_date <= CURRENT_DATE + :horizon_days
      AND cc.ticker ~ '^[A-Z.-]{1,6}$'
    ORDER BY cc.ticker
    LIMIT :max_tickers
    """
)


def catalyst_options_universe(
    engine: Engine,
    *,
    horizon_days: int = CATALYST_UNIVERSE_HORIZON_DAYS,
    max_tickers: int = CATALYST_UNIVERSE_MAX_TICKERS,
    require_complete: bool = False,
) -> list[str]:
    """Tickers with a dated catalyst inside ``horizon_days``.

    Bounded on both sides and capped, because this list drives an outbound
    fetch loop. Routine callers retain the empty-list fallback. A source-wide
    capture sets require_complete so lookup failure cannot masquerade as a
    complete run of the smaller hand-listed universe.
    """
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                _CATALYST_UNIVERSE_SQL,
                {"horizon_days": int(horizon_days), "max_tickers": int(max_tickers)},
            ).fetchall()
    except Exception:  # noqa: BLE001
        log.warning("options: catalyst universe unavailable")
        if require_complete:
            raise RuntimeError("options catalyst universe unavailable") from None
        return []
    return [str(r[0]).strip().upper() for r in rows if r[0] and str(r[0]).strip()]


# ── Yahoo Finance direct API client ────────────────────────────

class YahooOptionsClient:
    """Fetch options chains directly from Yahoo Finance API with crumb auth."""

    provider = "yahoo"
    remote_expiry_pages = True

    _USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"  # = _BROWSER_UA

    def __init__(self) -> None:
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": self._USER_AGENT})
        self.crumb: str | None = None
        # True after get_options() saw a clean empty chain (no such symbol).
        self.last_no_chain = False
        # HTTP status of the latest chain request (None before one, and after a
        # transport failure), so a caller can tell a 429 from other failures.
        self.last_status: int | None = None
        # HTTP status of the crumb request in the handshake (None when it never answered).
        self.init_status: int | None = None
        self._init_session()

    def _init_session(self) -> None:
        """Get cookies and crumb from Yahoo Finance.

        Uses fc.yahoo.com to obtain the A3 cookie (returns 404 but sets cookie),
        then fetches crumb from query2.finance.yahoo.com.
        """
        try:
            # Step 1: Get A3 cookie via fc.yahoo.com (404 is expected)
            self.session.get("https://fc.yahoo.com", timeout=10, allow_redirects=True)

            # Step 2: Get crumb using query2 endpoint
            resp = self.session.get(
                "https://query2.finance.yahoo.com/v1/test/getcrumb", timeout=10,
            )
            self.init_status = resp.status_code
            if resp.status_code == 200 and resp.text:
                self.crumb = resp.text
                log.info("Yahoo options client initialised — crumb obtained")
            else:
                log.warning("Yahoo crumb fetch failed: {s}", s=resp.status_code)
        except Exception as exc:
            log.warning("Yahoo session init failed: {e}", e=str(exc))

    @property
    def is_available(self) -> bool:
        return self.crumb is not None

    def get_options(
        self, ticker: str, expiry_ts: int | None = None,
    ) -> dict[str, Any] | None:
        """Fetch options chain for a ticker and optional expiry timestamp.

        Returns dict with keys: expirations, strikes, calls, puts, quote.
        """
        self.last_no_chain = False
        if not self.crumb:
            return None

        url = f"https://query2.finance.yahoo.com/v7/finance/options/{ticker}"
        params: dict[str, Any] = {"crumb": self.crumb}
        if expiry_ts is not None:
            params["date"] = expiry_ts

        self.last_status = None
        try:
            resp = self.session.get(url, params=params, timeout=15)
            self.last_status = resp.status_code
            if resp.status_code != 200:
                log.warning("Yahoo options {t}: HTTP {s}", t=ticker, s=resp.status_code)
                return None
            data = resp.json()
            chain = data.get("optionChain") if isinstance(data, dict) else None
            if isinstance(chain, dict) and chain.get("error") is not None:
                # A present, non-null provider error is a failed fetch even
                # when residual result data rides along: an explicit empty
                # chain beside an error is not measured zero coverage. The
                # error body is not logged. An absent key or ``"error": null``
                # is the normal successful shape and stays accepted.
                log.warning("Yahoo options {t}: provider error in chain response", t=ticker)
                return None
            results = chain.get("result") if isinstance(chain, dict) else None
            if results == []:
                # Well-formed response, no error, empty result list: Yahoo has
                # no chain for this symbol (NUOX, CRNX on 2026-11-04, every
                # run). Not a transport failure; the caller decides.
                log.debug("Yahoo options {t}: no chain result", t=ticker)
                return NO_CHAIN
            if not isinstance(results, list):
                log.warning("Yahoo options {t}: no chain result", t=ticker)
                # HTTP 200, no provider error, empty result: Yahoo has no
                # chain for this symbol (e.g. delisted), not a transport failure.
                self.last_no_chain = isinstance(results, list)
                return None
            result = results[0]
            if not isinstance(result, dict):
                log.warning("Yahoo options {t}: malformed chain result", t=ticker)
                return None
            options_list = result.get("options")
            if options_list == []:
                # Explicit empty page: Yahoo lists the expiry but serves no
                # contracts for it (thin names). The chain as served, not a
                # transport failure (it used to raise IndexError here and
                # return None like a failed fetch).
                calls: list[Any] = []
                puts: list[Any] = []
            elif (isinstance(options_list, list) and isinstance(options_list[0], dict)
                    and isinstance(options_list[0].get("calls"), list)
                    and isinstance(options_list[0].get("puts"), list)):
                calls = options_list[0]["calls"]
                puts = options_list[0]["puts"]
            else:
                # Missing, null or non-list ``options``, or an element without
                # both sides as lists: not a chain. Fail closed like a failed
                # fetch; an explicit ``[]`` is the only accepted empty shape.
                log.warning("Yahoo options {t}: malformed chain page", t=ticker)
                return None
            return {
                "expirations": result.get("expirationDates", []),
                "strikes": result.get("strikes", []),
                "calls": calls,
                "puts": puts,
                "quote": result.get("quote", {}),
            }
        except Exception as exc:
            log.warning("Yahoo options {t} failed: {e}", t=ticker, e=str(exc))
            return None


# ── Cboe delayed-quotes client (primary since 2026-11-06) ──────
#
# Yahoo's /v7/finance/options has answered HTTP 429 to grid-svr since
# 2026-09-29, so source_catalog YFINANCE_OPTIONS went 30+ days without a
# complete capture. Cboe publishes the full OPRA chain per underlying as one
# delayed (~15 min) JSON document with bid/ask/iv/OI/volume and greeks; the
# gamma-watch sector collector (collectors/gamma_watch/sectors.py) and the
# GEX P2-B harness already read it. One request per ticker per run replaces
# Yahoo's one request per expiry.
#
# The client below presents the Yahoo page shape (``expirations``, ``calls``,
# ``puts``, ``quote.regularMarketPrice``/``regularMarketTime``) so every
# guard in ``OptionsPuller._pull_ticker`` -- session dating, empty pages,
# capture budget, append-only publication -- applies unchanged.

_BROWSER_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
CBOE_OPTIONS_URL = "https://cdn.cboe.com/api/global/delayed_quotes/options/{symbol}.json"
CBOE_TIMEOUT_SECONDS = 30  # SPY is ~6 MB; the CDN 307-redirects to cdn-api.cboe.com
# Cash-settled indices are addressed with a leading underscore (``_SPX``).
CBOE_INDEX_SYMBOLS: frozenset[str] = frozenset({
    "SPX", "XSP", "NDX", "RUT", "VIX", "DJX", "OEX", "XEO", "MRUT",
})
# OCC/OSI option symbol: root, YYMMDD, C/P, strike * 1000 (8 digits).
_OCC_SYMBOL = re.compile(r"^([A-Z]{1,6})(\d{6})([CP])(\d{8})$")


def cboe_symbol(ticker: str) -> str:
    """GRID ticker -> Cboe document symbol (``BRK-B`` -> ``BRK.B``, ``SPX`` -> ``_SPX``)."""
    sym = ticker.strip().upper().replace("-", ".")
    return f"_{sym}" if sym in CBOE_INDEX_SYMBOLS else sym


def parse_occ_symbol(option: Any) -> tuple[str, date, str, float] | None:
    """Parse ``KO261224C00099000`` into (root, expiry, 'C'|'P', strike)."""
    if not isinstance(option, str):
        return None
    match = _OCC_SYMBOL.fullmatch(option)
    if match is None:
        return None
    try:
        expiry = datetime.strptime(match[2], "%y%m%d").date()
    except ValueError:
        return None
    return match[1], expiry, match[3], int(match[4]) / 1000.0


def _finite(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value) if math.isfinite(value) else None


def _count(value: Any) -> int | None:
    number = _finite(value)
    return int(number) if number is not None and number >= 0 else None


def _expiry_ts(day: date) -> int:
    """Expiry key in Yahoo's convention: midnight UTC of the expiry date."""
    return int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp())


def cboe_chain_pages(doc: Any, ticker: str, today: date) -> dict[str, Any] | None:
    """Turn one Cboe delayed-quotes document into Yahoo-shaped expiry pages.

    Returns ``{"expirations", "pages", "quote"}`` or None when the document
    is not a chain for ``ticker``. Only standard contracts are kept: the OCC
    root must equal the underlying (``BRKB`` for ``BRK.B``). Adjusted roots
    (``KO1``) carry non-standard deliverables and would corrupt OI/max-pain;
    index weeklies (``SPXW``) are a separate root and are not merged.
    Expiries before ``today`` (ET session date) are dropped. A non-positive
    or missing IV is stored as missing, never as zero volatility.
    """
    if not isinstance(doc, dict) or not isinstance(doc.get("data"), dict):
        return None
    data = doc["data"]
    sym = cboe_symbol(ticker)
    reported = doc.get("symbol") or data.get("symbol")
    if not isinstance(reported, str) or reported.lstrip("_^") != sym.lstrip("_"):
        return None
    options_list = data.get("options")
    if not isinstance(options_list, list):
        return None
    root = sym.lstrip("_").replace(".", "")

    spot = _finite(data.get("current_price"))
    quote: dict[str, Any] = {"regularMarketPrice": spot, "regularMarketTime": None,
                             "iv30": _finite(data.get("iv30"))}
    trade_time = data.get("last_trade_time")
    if isinstance(trade_time, str):
        try:
            local = datetime.fromisoformat(trade_time)
        except ValueError:
            local = None
        # Cboe's naive underlying trade time is America/New_York wall clock
        # (same reading as scripts/gex_p2b/harness.py). An offset-bearing value
        # is unexpected and left undated rather than reinterpreted.
        if local is not None and local.tzinfo is None:
            quote["regularMarketTime"] = int(local.replace(tzinfo=_EQUITY_TZ).timestamp())

    pages: dict[int, dict[str, list[dict[str, Any]]]] = {}
    for item in options_list:
        if not isinstance(item, dict):
            continue
        parsed = parse_occ_symbol(item.get("option"))
        if parsed is None or parsed[0] != root or parsed[1] < today:
            continue
        _, expiry, side, strike = parsed
        iv = _finite(item.get("iv"))
        page = pages.setdefault(_expiry_ts(expiry), {"calls": [], "puts": []})
        is_call = side == "C"
        page["calls" if is_call else "puts"].append({
            "contractSymbol": item.get("option"),
            # Raw clocks retain their semantics. Last trade is not a bid/ask
            # update, and the undated document clock cannot certify freshness.
            "clockMetadata": {
                "contract_last_trade_raw": item.get("last_trade_time") if isinstance(item.get("last_trade_time"), str) else None,
            },
            "strike": strike,
            "lastPrice": _finite(item.get("last_trade_price")),
            "bid": _finite(item.get("bid")),
            "ask": _finite(item.get("ask")),
            "volume": _count(item.get("volume")),
            "openInterest": _count(item.get("open_interest")),
            "impliedVolatility": iv if iv is not None and iv > 0 else None,
            "inTheMoney": bool(spot is not None and (strike < spot if is_call else strike > spot)),
        })
    # Shared provider/document semantics belong once per capture, not on
    # every contract. Contract rows join this through capture_batch_id.
    quote["clockMetadata"] = {
        "schema_version": 2,
        "provider": "cboe",
        "document_timestamp_raw": doc.get("timestamp") if isinstance(doc.get("timestamp"), str) else None,
        "document_timestamp_timezone": "unknown",
        "underlying_last_trade_raw": trade_time if isinstance(trade_time, str) else None,
        "underlying_last_trade_timezone": "America/New_York",
        "contract_last_trade_timezone": "unknown",
        "bid_ask_updated_at": None,
        "bid_ask_freshness": "unknown",
        "synchronization": "unknown",
    }
    return {"expirations": sorted(pages), "pages": pages, "quote": quote}


class CboeOptionsClient:
    """Cboe delayed chains behind the ``YahooOptionsClient.get_options`` contract.

    ``get_options(ticker)`` downloads the ticker's whole chain once and
    returns the nearest expiry page; ``get_options(ticker, expiry_ts)`` is
    served from that download without another request.
    """

    provider = "cboe"
    is_available = True  # no auth handshake
    remote_expiry_pages = False

    def __init__(self, session: requests.Session | None = None) -> None:
        self.session = session or requests.Session()
        self.session.headers.update({"User-Agent": _BROWSER_UA,
                                     "Accept": "application/json"})
        self.last_no_chain = False
        self._ticker: str | None = None
        self._chain: dict[str, Any] | None = None
        self._denied_status: int | None = None

    def _page(self, chain: dict[str, Any], expiry_ts: int) -> dict[str, Any] | None:
        page = chain["pages"].get(expiry_ts)
        if page is None:
            return None
        return {"expirations": list(chain["expirations"]),
                "strikes": sorted({o["strike"] for o in page["calls"] + page["puts"]}),
                "calls": list(page["calls"]), "puts": list(page["puts"]),
                "quote": dict(chain["quote"])}

    def get_options(self, ticker: str, expiry_ts: int | None = None) -> Any:
        self.last_no_chain = False
        if self._denied_status is not None:
            raise OptionsSourceAccessDenied(self.provider, self._denied_status)
        if expiry_ts is not None:
            if self._ticker != ticker or self._chain is None:
                return None
            return self._page(self._chain, expiry_ts)

        self._ticker, self._chain = ticker, None
        url = CBOE_OPTIONS_URL.format(symbol=cboe_symbol(ticker))
        try:
            resp = self.session.get(url, timeout=CBOE_TIMEOUT_SECONDS, allow_redirects=True)
        except Exception as exc:  # noqa: BLE001 -- transport failure, caller may fall back
            log.warning("Cboe options {t}: {kind}", t=ticker, kind=type(exc).__name__)
            return None
        if _is_access_denial(ticker, resp.status_code):
            # Evidence that Cboe is refusing us, not that the symbol lacks a
            # chain. Latch for this client/run; do not retry another symbol,
            # serve cached pages or turn the denial into a vendor fallback.
            self._denied_status = resp.status_code
            raise OptionsSourceAccessDenied(self.provider, resp.status_code)
        if resp.status_code in (403, 404):
            # Cboe's CDN answers S3 AccessDenied (403) for a document symbol
            # with no listed options (verified 2026-11-06 on ZZZZQ, and on
            # BRK-B/BRKB in place of BRK.B); about 35 catalyst names hit it a
            # run. Only a known-optionable name turns 403 into a denial, above.
            log.debug("Cboe options {t}: HTTP {s} (no chain)", t=ticker, s=resp.status_code)
            return NO_CHAIN
        if resp.status_code != 200:
            log.warning("Cboe options {t}: HTTP {s}", t=ticker, s=resp.status_code)
            return None
        try:
            doc = resp.json()
        except ValueError:
            log.warning("Cboe options {t}: response is not JSON", t=ticker)
            return None
        today = _utc_now().astimezone(_EQUITY_TZ).date()
        chain = cboe_chain_pages(doc, ticker, today)
        if chain is None:
            log.warning("Cboe options {t}: malformed chain document", t=ticker)
            return None
        if not chain["expirations"]:
            return NO_CHAIN
        self._chain = chain
        return self._page(chain, chain["expirations"][0])


def options_primary_provider() -> str:
    """``cboe`` (default), ``yahoo`` or ``schwab``, from GRID_OPTIONS_PRIMARY_PROVIDER.

    ``schwab`` reads the hand-listed core through the owner's Schwab app and
    every other ticker from Yahoo (``ingestion/options_schwab.py``), and only
    when ``GRID_OPTIONS_SCHWAB_READERS=admin-only`` states that non-admin
    readers leave Schwab-provider rows out; anything else is ``cboe``.
    """
    value = os.getenv("GRID_OPTIONS_PRIMARY_PROVIDER", "cboe").strip().lower()
    if value == "schwab" and os.getenv("GRID_OPTIONS_SCHWAB_READERS", "").strip().lower() != "admin-only":
        # Schwab data may not be redistributed, and the options tables feed
        # contributor routes, e-mail digests and oracle publication (review of
        # #1299, item 3). Until those leave Schwab-provider rows out, the
        # operator has not set GRID_OPTIONS_SCHWAB_READERS=admin-only and the
        # default path runs instead.
        log.warning("GRID_OPTIONS_PRIMARY_PROVIDER=schwab ignored: GRID_OPTIONS_SCHWAB_READERS is not 'admin-only'")
        return "cboe"
    return value if value in ("yahoo", "schwab") else "cboe"


# Schwab mode only (2026-11-22, pre-open list item 7): the full-universe run (~80 Schwab calls plus
# ~960 Yahoo requests at >= 1 s, ~19 min) gets its own systemd timer
# (deploy/systemd/grid-options-dedicated.*, scripts/run_options_dedicated.py) instead of the smart
# scheduler's 840 s window. The operator declares that timer installed with
# GRID_OPTIONS_DEDICATED_TIMER=1; only then do the scheduler writers hand their full-universe run
# to it (``dedicated_timer_handoff``). Without schwab mode and the flag nothing here applies.
DEDICATED_CAPTURE_SOURCE = "options_dedicated"
DEDICATED_HANDOFF_REASON = "dedicated_options_timer"
# GEM's event trigger (scripts/gem_daily_capture.py) waits for the daily scheduler's own "Options
# daily pull complete" line up to its absolute 10:20 New York deadline. So the daily scheduler keeps
# its morning pull and hands off only from 10:20 New York (its 16:00Z / 20:00Z / 22:00Z slots).
GEM_TRIGGER_WINDOW_END_ET = (10, 20)


def dedicated_timer_declared() -> bool:
    """True when GRID_OPTIONS_DEDICATED_TIMER=1: the operator installed the dedicated options timer."""
    return os.getenv("GRID_OPTIONS_DEDICATED_TIMER", "").strip() == "1"


def dedicated_handoff_active() -> bool:
    """True when the timer is declared and schwab mode is fully on (``options_primary_provider`` chose it)."""
    if not dedicated_timer_declared():
        return False
    # The raw value first, so cboe/yahoo never consult the selector (it logs for schwab without readers).
    if os.getenv("GRID_OPTIONS_PRIMARY_PROVIDER", "").strip().lower() != "schwab":
        return False
    return options_primary_provider() == "schwab"


def dedicated_timer_handoff(capture_source: str, now: datetime | None = None) -> str | None:
    """``DEDICATED_HANDOFF_REASON`` when this writer's full-universe run belongs to the dedicated timer.

    Only with schwab mode fully on (``options_primary_provider`` chose schwab) and the timer
    declared. Only the two scheduler writers hand off: the smart scheduler always, the daily
    scheduler from ``GEM_TRIGGER_WINDOW_END_ET`` New York on. Every other writer (the dedicated
    runner itself, GEM, the oracle forward pass, a manual run) is never handed off, and callers
    apply this to full-universe runs only.
    """
    if not dedicated_handoff_active():
        return None
    if capture_source == "smart_scheduler":
        return DEDICATED_HANDOFF_REASON
    if capture_source == "daily_scheduler":
        local = (now if now is not None else _utc_now()).astimezone(_EQUITY_TZ)
        if (local.hour, local.minute) >= GEM_TRIGGER_WINDOW_END_ET:
            return DEDICATED_HANDOFF_REASON
    return None


class CboeFirstOptionsClient:
    """Cboe primary, Yahoo fallback, one provider per ticker capture.

    The provider that served a ticker's first page serves all its expiry
    pages, so a batch never mixes vendors. Yahoo is initialised lazily (its
    crumb handshake costs two requests) and only when Cboe cannot serve a
    ticker: Cboe fails in transport, or Cboe's first page carries a quote
    that does not date to today's session (``_page_quote_time``). The second
    case is Cboe's ~15 min delay at the open: at the GEM 09:38 New York
    capture the underlying's last trade can still be the previous session's,
    so every Cboe ticker would be refused as undated (2026-11-19: 8/8). Yahoo
    is kept only when its first page is dated; otherwise Cboe's undated page
    is returned and the capture is refused exactly as before. A Cboe "no
    listed options" answer is authoritative (Cboe carries the consolidated
    OPRA chain) and is not retried on Yahoo.
    Explicit access denials (see ``CboeOptionsClient.get_options``) propagate
    instead of invoking fallback.
    """

    is_available = True

    def __init__(self) -> None:
        self.cboe = CboeOptionsClient()
        self._yahoo: Any = None
        self._active: Any = self.cboe
        self.provider_by_ticker: dict[str, str] = {}

    @property
    def last_no_chain(self) -> bool:
        return getattr(self._active, "last_no_chain", False) is True

    @property
    def remote_expiry_pages(self) -> bool:
        return getattr(self._active, "remote_expiry_pages", True)

    def _fallback(self) -> Any:
        if self._yahoo is None:
            self._yahoo = YahooOptionsClient()
        return self._yahoo if self._yahoo.is_available else None

    def get_options(self, ticker: str, expiry_ts: int | None = None) -> Any:
        if expiry_ts is not None:
            return self._active.get_options(ticker, expiry_ts)
        self._active = self.cboe
        first = self.cboe.get_options(ticker)
        if first is None:
            yahoo = self._fallback()
            if yahoo is not None:
                log.info("{t}: Cboe chain unavailable, falling back to Yahoo", t=ticker)
                self._active = yahoo
                first = yahoo.get_options(ticker)
        elif first is not NO_CHAIN:
            # Same session day _pull_ticker dates pages against (it refuses a
            # capture whose UTC and New York dates differ).
            session_day = _utc_now().astimezone(_EQUITY_TZ).date()
            if _page_quote_time(first, session_day) is None:
                first = self._fresher_yahoo_first_page(ticker, first, session_day)
        self.provider_by_ticker[ticker] = getattr(self._active, "provider", "yahoo")
        return first

    def _fresher_yahoo_first_page(self, ticker: str, cboe_first: Any, session_day: date) -> Any:
        """Yahoo's first page if it dates to ``session_day``, else Cboe's."""
        yahoo = self._fallback()
        if yahoo is None:
            return cboe_first
        log.info("{t}: Cboe quote not dated to today's session (delayed feed), trying Yahoo", t=ticker)
        page = yahoo.get_options(ticker)
        if page and _page_quote_time(page, session_day) is not None:
            self._active = yahoo
            return page
        # Yahoo failed, has no chain, or is undated too: keep Cboe's answer so
        # the capture is refused as undated, exactly as without the retry.
        log.info("{t}: Yahoo did not serve a dated chain either; keeping Cboe", t=ticker)
        return cboe_first


_DAILY_SIGNALS_UPSERT_SQL = text(
    "INSERT INTO options_daily_signals "
    "(ticker, signal_date, put_call_ratio, max_pain, iv_skew, "
    "total_oi, total_volume, near_expiry, spot_price, iv_atm, "
    "iv_m90_put_v1, iv_m110_call_v1, wing_iv_metadata, term_structure_slope, oi_concentration) "
    "VALUES (:ticker, :sd, :pcr, :mp, :ivs, :oi, :vol, :ne, :spot, "
    ":iv_atm, :iv_m90_put_v1, :iv_m110_call_v1, CAST(:wing_meta AS JSONB), :ts_slope, :oi_conc) "
    "ON CONFLICT (ticker, signal_date) DO UPDATE SET "
    # created_at is the row's last-write time: it moves to NOW() only when a
    # stored value actually changes (SET expressions read the existing row).
    # NOW() is the writing transaction's start, so this is a lower bound on
    # the write, not a commit-time availability clock; analysis/thesis_scorer
    # therefore scores options live only and reports a row written after its
    # decision clock as unavailable.
    "created_at = CASE WHEN ("
    "options_daily_signals.put_call_ratio, options_daily_signals.max_pain, "
    "options_daily_signals.iv_skew, options_daily_signals.total_oi, "
    "options_daily_signals.total_volume, options_daily_signals.near_expiry, "
    "options_daily_signals.spot_price, options_daily_signals.iv_atm, "
    "options_daily_signals.iv_m90_put_v1, options_daily_signals.iv_m110_call_v1, "
    "options_daily_signals.wing_iv_metadata, options_daily_signals.term_structure_slope, "
    "options_daily_signals.oi_concentration"
    ") IS DISTINCT FROM ("
    "EXCLUDED.put_call_ratio, EXCLUDED.max_pain, EXCLUDED.iv_skew, "
    "EXCLUDED.total_oi, EXCLUDED.total_volume, EXCLUDED.near_expiry, "
    "EXCLUDED.spot_price, EXCLUDED.iv_atm, EXCLUDED.iv_m90_put_v1, "
    "EXCLUDED.iv_m110_call_v1, EXCLUDED.wing_iv_metadata, "
    "EXCLUDED.term_structure_slope, EXCLUDED.oi_concentration"
    ") THEN NOW() ELSE options_daily_signals.created_at END, "
    "put_call_ratio = EXCLUDED.put_call_ratio, "
    "max_pain = EXCLUDED.max_pain, "
    "iv_skew = EXCLUDED.iv_skew, "
    "total_oi = EXCLUDED.total_oi, "
    "total_volume = EXCLUDED.total_volume, "
    "near_expiry = EXCLUDED.near_expiry, "
    "spot_price = EXCLUDED.spot_price, "
    "iv_atm = EXCLUDED.iv_atm, "
    "iv_m90_put_v1 = EXCLUDED.iv_m90_put_v1, "
    "iv_m110_call_v1 = EXCLUDED.iv_m110_call_v1, "
    "wing_iv_metadata = EXCLUDED.wing_iv_metadata, "
    "term_structure_slope = EXCLUDED.term_structure_slope, "
    "oi_concentration = EXCLUDED.oi_concentration"
)


class OptionsPuller(BasePuller):
    """Pull options chains and compute daily signals for watchlist tickers.

    Attributes:
        SOURCE_NAME: Fixed to 'YFINANCE_OPTIONS' in source_catalog.
    """

    SOURCE_NAME = "YFINANCE_OPTIONS"

    def __init__(self, db_engine: Engine) -> None:
        super().__init__(db_engine)
        self._ensure_tables()

    def _ensure_tables(self) -> None:
        """Create options tables if they don't exist."""
        with self.engine.begin() as conn:
            # The chain store is migration-owned since
            # options_append_only_20260930: ``options_snapshots_all`` keeps
            # every capture batch, ``options_capture_batches`` registers the
            # complete ones, and ``options_snapshots`` is a *view* of the
            # latest complete batch per ticker/day. DDL against that name
            # (CREATE INDEX ... ON options_snapshots) would fail on the view,
            # so this method no longer touches it; a database without the
            # migration makes every capture fail closed at publication.
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS options_daily_signals (
                    id              BIGSERIAL PRIMARY KEY,
                    ticker          TEXT NOT NULL,
                    signal_date     DATE NOT NULL,
                    put_call_ratio  DOUBLE PRECISION,
                    max_pain        DOUBLE PRECISION,
                    iv_skew         DOUBLE PRECISION,
                    total_oi        BIGINT,
                    total_volume    BIGINT,
                    near_expiry     DATE,
                    spot_price      DOUBLE PRECISION,
                    iv_atm          DOUBLE PRECISION,
                    iv_25d_put      DOUBLE PRECISION,
                    iv_25d_call     DOUBLE PRECISION,
                    iv_m90_put_v1   DOUBLE PRECISION,
                    iv_m110_call_v1 DOUBLE PRECISION,
                    wing_iv_metadata JSONB,
                    term_structure_slope DOUBLE PRECISION,
                    oi_concentration     DOUBLE PRECISION,
                    created_at      TIMESTAMPTZ DEFAULT NOW(),
                    UNIQUE (ticker, signal_date)
                )
            """))
            conn.execute(text("""
                CREATE INDEX IF NOT EXISTS idx_opts_sig_ticker
                ON options_daily_signals (ticker, signal_date)
            """))

    def pull_all(
        self,
        tickers: list[str] | None = None,
        *,
        include_catalyst_universe: bool = True,
        max_expirations: int = MAX_EXPIRATIONS,
        should_continue: Callable[[], bool] | None = None,
        capture_source: str = DEFAULT_CAPTURE_SOURCE,
        deadline_at: float | None = None,
        source_gate: Callable[[Any, datetime], str | None] | None = None,
        publish_gate: Callable[[Any, str, str], str | None] | None = None,
        latest_send: datetime | None = None,
        latest_send_exclusive: bool = False,
    ) -> OptionsPullResults:
        """Pull options chains for all tickers and compute signals.

        Parameters:
            tickers: Override ticker list. When given it is used verbatim and
                ``include_catalyst_universe`` is ignored.
            include_catalyst_universe: Union ``EQUITY_TICKERS`` with the
                tickers carrying a dated catalyst (see
                ``catalyst_options_universe``). On by default: without it the
                sub-$2B names the Long Plays board gates on have no chain and
                no IV surface, which is the state measured on 2026-09-10.
            max_expirations: Limit the nearest complete expiries per ticker.
                The default preserves the scheduler's existing 12-expiry cap;
                the legacy GEM timer used six.
            should_continue: Deadline check between tickers, expirations and
                publication statements. Cancellation rolls back the current
                ticker and reports it and the remaining tickers as DEFERRED.
            capture_source: Writer label recorded on each registered batch
                in ``options_capture_batches`` (e.g. "gem_daily").
            deadline_at: Schwab mode only. The caller's cooperative deadline
                (``time.monotonic()``); when the Yahoo-served names begin, the
                run's Yahoo request budget is sized to the time left
                (``options_schwab.yahoo_budget_for_window``). Ignored on every
                other path.
            source_gate: A writer's own admission rule for what the provider
                returned. Called once per ticker with the first response's
                ``quote`` and the time it was received, after the header spot
                is validated and before anything is registered or published.
                A returned reason makes the ticker SKIPPED with that reason
                and nothing is written, so the day's earlier capture stays
                the latest. None (the default) changes nothing for any other
                writer. ``scripts/run_options_closing.py`` uses it to refuse
                a stale, delayed or undated source.
            publish_gate: A writer's own admission rule for the day as it
                stands in the database. Called once per ticker inside the
                write transaction with ``(conn, ticker, snap_date)``, under
                the ticker and day's advisory lock and before the first
                insert. A returned reason makes the ticker SKIPPED with that
                reason and the transaction writes nothing. None (the default)
                changes nothing for any other writer.
                ``scripts/run_options_closing.py`` uses it to refuse to be the
                first Schwab batch of a ticker's day.

        Schwab mode, full default universe only: the Yahoo-served names start
        after the last one the previous run of this writer finished, wrapping
        around (``options_schwab.TailCursor``), and a name an earlier run of
        the same session day and cycle captured counts toward this run's
        coverage. So source freshness moves once every name has been captured
        within the session's runs, by the run that completes that cycle, which
        then starts the next cycle with nothing covered.

        Schwab mode with GRID_OPTIONS_DEDICATED_TIMER=1: a full-universe run by
        the smart or daily scheduler writer that ``dedicated_timer_handoff``
        hands off requests nothing; every core ticker is SKIPPED
        ``dedicated_options_timer`` (summary SKIPPED).

        A 401/403 stops this entire run, including when it first occurs in
        the catalyst tail after every core ticker succeeds. Earlier complete
        captures remain, but coverage is PARTIAL and source freshness is not
        published. No absence cache is inferred from refusal. A later call
        creates a new client and can repeat this partial outcome; this is not
        a persistent rights gate or permission to run the collector.

        Returns:
            OptionsPullResults: List-compatible results with a source-wide
                summary. Only a complete default-universe SUCCESS bumps the
                catalog; explicit scopes such as GEM never do.
        """
        if (not isinstance(max_expirations, int) or isinstance(max_expirations, bool)
                or not 1 <= max_expirations <= MAX_EXPIRATIONS):
            raise ValueError(f"max_expirations must be between 1 and {MAX_EXPIRATIONS}")

        full_universe = tickers is None and include_catalyst_universe and max_expirations == MAX_EXPIRATIONS
        # Schwab mode with the dedicated timer declared (``dedicated_timer_handoff``): the scheduler
        # writers leave the full universe to it. The literal flag check comes first, so without
        # GRID_OPTIONS_DEDICATED_TIMER=1 nothing else here is evaluated and the run is unchanged.
        if full_universe and os.getenv("GRID_OPTIONS_DEDICATED_TIMER", "").strip() == "1":
            handoff = dedicated_timer_handoff(capture_source)
            if handoff is not None:
                log.info(
                    "Options pull handed off: the dedicated options timer runs the schwab-mode full "
                    "universe ({w} writer, GRID_OPTIONS_DEDICATED_TIMER=1)", w=capture_source,
                )
                return OptionsPullResults([
                    {"ticker": ticker, "status": "SKIPPED", "rows_inserted": 0, "reason": handoff}
                    for ticker in EQUITY_TICKERS
                ], full_universe=full_universe)
        if tickers is None:
            tickers = list(EQUITY_TICKERS)
            if include_catalyst_universe:
                extra = [t for t in catalyst_options_universe(self.engine, require_complete=True) if t not in set(tickers)]
                if extra:
                    log.info(
                        "options: +{n} catalyst-universe tickers beyond the {b} hand-listed",
                        n=len(extra), b=len(tickers),
                    )
                    tickers = tickers + extra
        now = _utc_now()
        today = now.date()
        today_str = today.isoformat()
        if not is_market_open(today) or now.astimezone(_EQUITY_TZ).date() != today:
            log.info("Options pull skipped: {day} is not a scheduled equity session", day=today_str)
            return OptionsPullResults([
                {"ticker": ticker, "status": "SKIPPED", "rows_inserted": 0,
                 "reason": "non-equity-session"} for ticker in tickers
            ], full_universe=full_universe)
        if _before_regular_open(now):
            log.info(
                "Options pull skipped: {day} session has not opened yet ({et} ET)",
                day=today_str, et=now.astimezone(_EQUITY_TZ).strftime("%H:%M"),
            )
            return OptionsPullResults([
                {"ticker": ticker, "status": "SKIPPED", "rows_inserted": 0,
                 "reason": "pre-session"} for ticker in tickers
            ], full_universe=full_universe)

        # Cboe delayed chains first, Yahoo only as a per-ticker fallback.
        # GRID_OPTIONS_PRIMARY_PROVIDER=yahoo restores the Yahoo-only path
        # (operator rollback knob; the test suite pins it so no test reaches
        # Cboe unless it opts in). ``_yahoo`` keeps its historical attribute
        # name: callers and tests inject any ``get_options`` client there.
        primary = options_primary_provider()
        core_block: str | None = None
        # Schwab mode, full default universe only: where the Yahoo names resume
        # and what this session's earlier runs covered. None on every other path.
        cursor: Any = None
        yahoo_budget_sized = False
        # Schwab mode only: why the Yahoo-served names are not requested, and
        # their smaller expiry cap. None / the run's own cap on every other path.
        tail_block: str | None = None
        tail_expirations = max_expirations
        if primary == "schwab":
            # Owner-selected source for the hand-listed core (2026-11-21);
            # every other ticker is read from Yahoo. Schwab shares its app
            # allowance with the live recorder and dates a price only inside
            # the regular session, so the core is not requested after the
            # cash close, or while the shared call ledger shows a recent
            # refusal or a recent capture by this same writer.
            from ingestion.options_schwab import (
                YAHOO_MAX_EXPIRATIONS,
                SchwabFirstOptionsClient,
                TailCursor,
                regular_session,
                schwab_core_block,
                schwab_post_session,
                yahoo_budget_for_window,
                yahoo_tail_hold,
            )

            if schwab_post_session(now):
                # Neither source is asked after the cash close: Schwab cannot
                # date a price then, and the evening slot must not spend Yahoo
                # requests on names whose quotes stopped at the close.
                log.info("Options pull skipped: the regular session has closed (schwab mode)")
                return OptionsPullResults([
                    {"ticker": ticker, "status": "SKIPPED", "rows_inserted": 0, "reason": "post-session",
                     "provider": "schwab" if ticker in EQUITY_TICKERS else "yahoo"} for ticker in tickers
                ], full_universe=full_universe)
            if any(ticker in EQUITY_TICKERS for ticker in tickers):
                core_block = schwab_core_block(now, writer=capture_source)
                if core_block is not None:
                    log.info("Options pull: Schwab core not requested ({why})", why=core_block)
            if any(ticker not in EQUITY_TICKERS for ticker in tickers):
                tail_block = yahoo_tail_hold(now.timestamp())
                if tail_block is not None:
                    log.info("Options pull: Yahoo names not requested ({why})", why=tail_block)
            tail_expirations = min(max_expirations, YAHOO_MAX_EXPIRATIONS)
            # The latest moment a Schwab request may leave: the cash close, or the caller's own
            # earlier limit. The client may hold a request back to stay out of the busy part of
            # the clock (``chains_busy_wait``), so it asks this of the clock it reads immediately
            # before each request, not of the moment this run began.
            # ``latest_send_exclusive`` is the caller's: its limit is the end of a window, and a
            # request at that instant is already late. The cash close itself is not late, as in
            # ``schwab_post_session``. The run's time budget goes too: a wait can outlast it.
            send_by, send_before = regular_session(now.astimezone(_EQUITY_TZ).date())[1], False
            if latest_send is not None and (
                    latest_send < send_by or (latest_send == send_by and latest_send_exclusive)):
                send_by, send_before = latest_send, latest_send_exclusive
            self._yahoo = SchwabFirstOptionsClient(
                writer=capture_source, latest_send=send_by.timestamp(), latest_send_exclusive=send_before,
                should_continue=should_continue)
            if full_universe:
                # ``catalyst_options_universe`` orders by ticker, so without this
                # every budget-limited run re-read the same early names and the
                # last ones were never reached.
                cursor = TailCursor.load(tickers, today_str, writer=capture_source)
                core = [t for t in tickers if t in EQUITY_TICKERS]
                tail = cursor.order([t for t in tickers if t not in EQUITY_TICKERS])
                tickers = core + tail
                log.info(
                    "options: Yahoo names resume at {first} ({n} names; {c} of {total} covered earlier this session)",
                    first=tail[0] if tail else "-", n=len(tail),
                    c=len(cursor.covered_before & set(tickers)), total=len(tickers),
                )
        elif primary == "yahoo":
            self._yahoo = YahooOptionsClient()
        else:
            self._yahoo = CboeFirstOptionsClient()
        if not self._yahoo.is_available:
            log.error("Yahoo options client unavailable — cannot pull options")
            return OptionsPullResults([
                {"ticker": "N/A", "status": "FAILED", "rows_inserted": 0, "error": "Yahoo auth failed"}
            ], full_universe=full_universe)
        results: list[dict[str, Any]] = []

        for idx, ticker in enumerate(tickers):
            if should_continue is not None and not should_continue():
                results.extend(
                    {"ticker": t, "status": "DEFERRED", "rows_inserted": 0, "reason": "time budget"}
                    for t in tickers[idx:]
                )
                break
            if core_block is not None and ticker in EQUITY_TICKERS:
                # Not requested from Schwab this run: counted as not captured.
                results.append({"ticker": ticker, "status": "SKIPPED", "rows_inserted": 0,
                                "reason": core_block, "provider": "schwab"})
                continue
            in_tail = primary == "schwab" and ticker not in EQUITY_TICKERS
            if in_tail and tail_block is None and deadline_at is not None and not yahoo_budget_sized:
                # Sized once, when the Yahoo names begin: what is left of the window.
                yahoo_budget_sized = True
                self._yahoo.yahoo_request_budget = yahoo_budget_for_window(deadline_at - time.monotonic())
                log.info("options: Yahoo request budget {n} for the time left in this run",
                         n=self._yahoo.yahoo_request_budget)
            if in_tail and tail_block is None and getattr(self._yahoo, "yahoo_budget_spent", False):
                tail_block = "yahoo_request_budget"
            if in_tail and tail_block is not None:
                results.append({"ticker": ticker, "status": "SKIPPED", "rows_inserted": 0,
                                "reason": tail_block, "provider": "yahoo"})
                continue
            ticker_kwargs: dict[str, Any] = {
                "max_expirations": tail_expirations if in_tail else max_expirations,
                "should_continue": should_continue,
            }
            if capture_source != DEFAULT_CAPTURE_SOURCE:
                # Only non-default writers pass a label; the default call
                # shape stays what existing wrappers and doubles expect.
                ticker_kwargs["capture_source"] = capture_source
            if source_gate is not None:
                ticker_kwargs["source_gate"] = source_gate
            if publish_gate is not None:
                ticker_kwargs["publish_gate"] = publish_gate
            limited_before = getattr(self._yahoo, "yahoo_rate_limited", False)
            result = self._pull_ticker(ticker, today_str, **ticker_kwargs)
            if in_tail and not limited_before and getattr(self._yahoo, "yahoo_rate_limited", False):
                result["rate_limited"] = "yahoo rate limited (HTTP 429)"
            if result.get("request_withheld"):
                # The Schwab client sent nothing for this name: no later Schwab name is asked
                # either. They are SKIPPED with the same reason, as when the hold stood at the
                # start of the run; the Yahoo names go on.
                core_block = str(result["reason"])
                log.info("Options pull: Schwab request withheld ({why}); no later Schwab name is asked",
                         why=core_block)
            results.append(result)
            if cursor is not None:
                cursor.record(ticker, result, tail=in_tail)
            if result.get("reason") in OptionsPullResults._RUN_STOP_REASONS:
                results.extend(
                    {"ticker": t, "status": "SKIPPED", "rows_inserted": 0,
                     "reason": f"{result['reason']}_before_request",
                     "provider": result["provider"],
                     "blocked_by_http_status": result["http_status"]}
                    for t in tickers[idx + 1:]
                )
                break
            if result["status"] == "DEFERRED":
                results.extend(
                    {"ticker": t, "status": "DEFERRED", "rows_inserted": 0, "reason": "time budget"}
                    for t in tickers[idx + 1:]
                )
                break
            time.sleep(0.3)  # rate limit

        total_snaps = sum(r.get("snapshots", 0) for r in results)
        succeeded = sum(1 for r in results if r["status"] == "SUCCESS")
        no_options = sum(1 for r in results if r.get("no_options"))
        log.info(
            "Options pull complete — {ok}/{total} tickers, {snaps} snapshots, "
            "{no} without listed options",
            ok=succeeded, total=len(tickers), snaps=total_snaps, no=no_options,
        )
        outcome = OptionsPullResults(
            results, full_universe=full_universe,
            covered_earlier=cursor.covered_before if cursor is not None else None,
        )
        if outcome.summary["status"] == "SUCCESS":
            if should_continue is not None and not should_continue():
                outcome.publication_error = "time budget expired before catalog publication"
            elif not self._mark_catalog_pulled(should_continue=should_continue):
                outcome.publication_error = "catalog publication deferred or failed"
        if cursor is not None and outcome.summary["status"] == "SUCCESS":
            # Freshness was published for this cycle; the next one starts empty, so a later run
            # that reads one name cannot publish again on top of it (review of #1331).
            cursor.complete_cycle()
        return outcome

    def _mark_catalog_pulled(self, *, should_continue: Callable[[], bool] | None = None) -> bool:
        """Publish complete-source freshness, or roll back on cancellation.

        Use a short-lived connection to avoid the shared pool's 30s checkout
        wait, with a 5s database connection timeout configured explicitly.
        PostgreSQL 14 has no transaction_timeout; check the local deadline at
        each boundary, configure 5s statement limits, and check immediately
        before commit. An in-progress durable COMMIT/WAL wait is not bounded
        by that cooperative check or an absolute 5s wall-clock guarantee.
        """
        publication_deadline = time.monotonic() + CATALOG_PUBLICATION_SECONDS
        catalog_engine = None

        def check_publication_budget() -> None:
            _check_budget(should_continue)
            if time.monotonic() >= publication_deadline:
                raise _OptionsBudgetExpired

        try:
            check_publication_budget()
            catalog_engine = create_engine(
                self.engine.url,
                poolclass=NullPool,
                connect_args={
                    "connect_timeout": 5,
                    "options": "-c statement_timeout=5000 -c lock_timeout=3000 "
                               "-c idle_in_transaction_session_timeout=5000",
                },
            )
            check_publication_budget()
            with catalog_engine.begin() as conn:
                check_publication_budget()
                conn.execute(text("SET LOCAL lock_timeout = '3s'"))
                check_publication_budget()
                conn.execute(text("SET LOCAL statement_timeout = '5s'"))
                check_publication_budget()
                conn.execute(text("SET LOCAL idle_in_transaction_session_timeout = '5s'"))
                check_publication_budget()
                conn.execute(
                    text("UPDATE source_catalog SET last_pull_at = NOW() WHERE id = :sid"),
                    {"sid": self.source_id},
                )
                # A callback that expires during UPDATE must roll back that
                # update rather than allow context-manager exit to commit it.
                check_publication_budget()
            return True
        except _OptionsBudgetExpired:
            log.info("options: source_catalog freshness publication deferred by budget")
            return False
        except Exception:  # best effort; never emit connection/credential text
            log.warning("options: source_catalog freshness update failed")
            return False
        finally:
            if catalog_engine is not None:
                catalog_engine.dispose()

    def _pull_ticker(
        self, ticker: str, today_str: str, *, max_expirations: int = MAX_EXPIRATIONS,
        should_continue: Callable[[], bool] | None = None,
        capture_source: str = DEFAULT_CAPTURE_SOURCE,
        source_gate: Callable[[Any, datetime], str | None] | None = None,
        publish_gate: Callable[[Any, str, str], str | None] | None = None,
    ) -> dict[str, Any]:
        """Pull options chain for a single ticker and compute signals."""
        try:
            _check_budget(should_continue)
            session_day = date.fromisoformat(today_str)
            now = _utc_now()
            if (session_day != now.date() or not is_market_open(session_day)
                    or now.astimezone(_EQUITY_TZ).date() != session_day):
                return {"ticker": ticker, "status": "SKIPPED", "rows_inserted": 0,
                        "reason": "non-equity-session or UTC date mismatch"}
            if _before_regular_open(now):
                return {"ticker": ticker, "status": "SKIPPED", "rows_inserted": 0,
                        "reason": "pre-session"}
            if _no_options_cached(ticker):
                return {"ticker": ticker, "status": "NO_NEW_DATA", "rows_inserted": 0,
                        "reason": "no listed options (cached)", "no_options": True}
            capture_clock = time.monotonic()
            # Force a 64-bit PostgreSQL transaction ID for each capture. It is
            # allocated in database order, survives rollback, and needs no
            # separate sequence grant for a runtime role. This transaction
            # ends before any provider request.
            with self.engine.begin() as conn:
                capture_ordinal, capture_started_at = conn.execute(
                    text("SELECT txid_current(), clock_timestamp()"),
                ).fetchone()
            first = self._yahoo.get_options(ticker)
            if first is NO_CHAIN:
                return _no_options_result(ticker, "provider returned no chain")
            if not first:
                if getattr(self._yahoo, "last_no_chain", False) is True:
                    return {"ticker": ticker, "status": "SKIPPED", "rows_inserted": 0,
                            "reason": "no chain listed"}
                return {"ticker": ticker, "status": "FAILED", "rows_inserted": 0, "error": "no data from options provider"}

            quote = first.get("quote", {})
            spot_price = quote.get("regularMarketPrice")
            # Bind the header spot to this exact first response, including
            # an explicitly empty first expiry. Later page clocks cannot
            # substantiate this price's observation time.
            spot_market_at = _regular_market_time(quote, session_day)
            spot_provider = getattr(self._yahoo, "provider_by_ticker", {}).get(
                ticker, getattr(self._yahoo, "provider", None))
            if (not isinstance(spot_price, (int, float)) or isinstance(spot_price, bool)
                    or not math.isfinite(spot_price) or spot_price <= 0):
                return {"ticker": ticker, "status": "SKIPPED", "rows_inserted": 0,
                        "reason": "no dated regular-market price"}
            if source_gate is not None:
                # The writer's own rule on what was returned (pull_all's
                # docstring). Nothing has been registered or published yet,
                # so a refusal leaves every earlier capture as it was.
                refused = source_gate(quote, _utc_now())
                if refused is not None:
                    return {"ticker": ticker, "status": "SKIPPED", "rows_inserted": 0,
                            "reason": str(refused), "provider": spot_provider, "source_refused": True}

            expirations = first.get("expirations", [])
            if not expirations:
                return _no_options_result(ticker, "no expirations")
            selected_expirations = expirations[:max_expirations]

            total_call_oi = 0
            total_put_oi = 0
            total_call_vol = 0
            total_put_vol = 0
            snap_count = 0
            batch_id = str(uuid4())
            complete = True
            failed_fetches = 0
            undated_quotes = 0
            empty_expiries = 0
            # Quote time of every accepted page, empty or not, so the publish
            # check below bounds pages that contribute no rows as well.
            page_times: list[datetime] = []
            snapshot_rows: list[dict[str, Any]] = []

            # Per-expiry IV data for term structure
            expiry_ivs: list[tuple[str, float]] = []

            # Collect calls/puts DataFrames for signal computation
            all_calls_dfs: list[pd.DataFrame] = []
            all_puts_dfs: list[pd.DataFrame] = []
            near_calls_df = pd.DataFrame()
            near_puts_df = pd.DataFrame()

            for i, exp_ts in enumerate(selected_expirations):
                _check_budget(should_continue)
                if time.monotonic() - capture_clock >= MAX_CAPTURE_SECONDS:
                    complete = False
                    break
                # Use data from first request for first expiry, fetch rest
                if i == 0:
                    chain_data = first
                else:
                    chain_data = self._yahoo.get_options(ticker, exp_ts)
                    if getattr(self._yahoo, "remote_expiry_pages", True):
                        time.sleep(0.2)  # per-expiry request pacing (Yahoo)
                    if chain_data is NO_CHAIN:
                        # Listed expiry, no chain page: a failed fetch, as before.
                        log.warning("Yahoo options {t}: no chain result", t=ticker)
                if not chain_data:
                    complete = False
                    failed_fetches += 1
                    continue
                provider_regular_market_at = _page_quote_time(chain_data, session_day)
                if provider_regular_market_at is None:
                    complete = False
                    undated_quotes += 1
                    break
                page_times.append(provider_regular_market_at)
                if not chain_data["calls"] and not chain_data["puts"]:
                    # Dated page whose sides are both explicitly empty lists
                    # (get_options admits no other empty shape): Yahoo lists
                    # the expiry but serves nothing for it (thin catalyst names,
                    # grid-hermes 2026-10-22: 416 tickers/day FAILED here). That
                    # is the chain as served, not a partial response, so it adds
                    # no rows and does not fail the ticker. An explicitly empty
                    # side beside a served one is likewise stored as served; the
                    # empty side is zero, which is what a dated GEX batch should
                    # sum. Failed or malformed fetches, missing sides, undated or
                    # future quotes and the capture budget still fail closed.
                    empty_expiries += 1

                exp_date = datetime.utcfromtimestamp(exp_ts).strftime("%Y-%m-%d")

                for opt_type, raw_list in [("call", chain_data.get("calls", [])),
                                           ("put", chain_data.get("puts", []))]:
                    rows_for_df = []
                    for opt in raw_list or []:
                        strike = opt.get("strike")
                        if strike is None:
                            continue
                        vol = opt.get("volume", 0) or 0
                        oi = opt.get("openInterest", 0) or 0
                        iv = opt.get("impliedVolatility")
                        last_price = opt.get("lastPrice")
                        bid = opt.get("bid")
                        ask = opt.get("ask")
                        itm = opt.get("inTheMoney", False)

                        snapshot_rows.append(snapshot_row(
                            opt, ticker=ticker, snap_date=today_str, expiry=exp_date, opt_type=opt_type,
                            batch_id=batch_id, market_at=provider_regular_market_at))
                        snap_count += 1
                        rows_for_df.append({
                            "strike": strike, "volume": vol,
                            "openInterest": oi, "impliedVolatility": iv,
                            "lastPrice": last_price, "bid": bid, "ask": ask,
                            "inTheMoney": itm,
                        })

                    df = pd.DataFrame(rows_for_df) if rows_for_df else pd.DataFrame()
                    if opt_type == "call":
                        total_call_oi += df["openInterest"].fillna(0).sum() if not df.empty else 0
                        total_call_vol += df["volume"].fillna(0).sum() if not df.empty else 0
                        all_calls_dfs.append(df)
                        if i == 0:
                            near_calls_df = df
                    else:
                        total_put_oi += df["openInterest"].fillna(0).sum() if not df.empty else 0
                        total_put_vol += df["volume"].fillna(0).sum() if not df.empty else 0
                        all_puts_dfs.append(df)
                        if i == 0:
                            near_puts_df = df

                # ATM IV for this expiry
                all_opts = chain_data.get("calls", []) + chain_data.get("puts", [])
                atm_ivs = [
                    o["impliedVolatility"] for o in all_opts
                    if o.get("impliedVolatility") and o.get("strike")
                    and spot_price * 0.97 <= o["strike"] <= spot_price * 1.03
                ]
                if atm_ivs:
                    expiry_ivs.append((exp_date, float(np.mean(atm_ivs))))

            _check_budget(should_continue)
            timed_out = time.monotonic() - capture_clock >= MAX_CAPTURE_SECONDS
            if not complete or not snap_count or timed_out:
                raise ValueError(
                    "incomplete options chain response: "
                    f"{failed_fetches} failed expiry fetch(es), {undated_quotes} undated quote(s), "
                    f"{empty_expiries} empty of {len(selected_expirations)} expiries, "
                    f"{snap_count} contracts, timed_out={timed_out}"
                )

            # Provider availability begins after the final response. Sample
            # the database clock before waiting for the short publish lock.
            publish_clock = time.monotonic()
            with self.engine.begin() as conn:
                conn.execute(text("SET LOCAL lock_timeout = '5s'"))
                conn.execute(text("SET LOCAL statement_timeout = '30s'"))
                completed_at = conn.execute(text("SELECT clock_timestamp()")).fetchone()[0]
                # Every accepted page is bounded by the publish clock, not only
                # the pages that produced rows: an empty page used to carry a
                # future quote time past this check unnoticed.
                if (completed_at.astimezone(timezone.utc).date() != session_day
                        or completed_at.astimezone(_EQUITY_TZ).date() != session_day
                        or capture_started_at.astimezone(timezone.utc).date() != session_day
                        or capture_started_at.astimezone(_EQUITY_TZ).date() != session_day
                        or any(page_time > completed_at for page_time in page_times)):
                    raise ValueError("options capture crossed session date or quote time is future")
                conn.execute(
                    text("SELECT pg_advisory_xact_lock(hashtext(:ticker), hashtext(:snap_date))"),
                    {"ticker": ticker, "snap_date": today_str},
                )
                latest = conn.execute(
                    text("""SELECT MAX(capture_ordinal) FROM options_capture_batches
                             WHERE ticker = :ticker AND snap_date = :snap_date"""),
                    {"ticker": ticker, "snap_date": today_str},
                ).fetchone()
                # Append-only (options_append_only_20260930): nothing deletes
                # or replaces an earlier batch. Every complete capture is
                # registered and kept; readers of the ``options_snapshots``
                # view see the highest-ordinal batch, and any earlier batch
                # stays replayable by capture_batch_id. An older-started
                # capture that commits after a newer one is still kept, but
                # it does not overwrite the newer batch's daily signals.
                is_latest = not (latest and latest[0] is not None and latest[0] > capture_ordinal)
                if publish_gate is not None:
                    # The writer's own rule on the day as it stands (pull_all's
                    # docstring). Asked under this ticker and day's advisory
                    # lock and before the first insert, so the answer cannot
                    # change before the batch is registered, and a refusal
                    # commits a transaction that wrote nothing.
                    refused = publish_gate(conn, ticker, today_str)
                    if refused is not None:
                        return {"ticker": ticker, "status": "SKIPPED", "rows_inserted": 0,
                                "reason": str(refused), "provider": spot_provider, "publish_refused": True}

                # One row per contract per batch. A provider page that repeats
                # a contract keeps its first quote; the unique batch key then
                # makes any further conflict a hard failure, never a silent
                # partial batch.
                unique_rows: dict[tuple, dict[str, Any]] = {}
                for row in snapshot_rows:
                    unique_rows.setdefault((row["expiry"], row["opt_type"], float(row["strike"])), row)
                batch_rows = list(unique_rows.values())

                _check_budget(should_continue)
                conn.execute(
                    text(BATCH_INSERT_SQL),
                    {"batch_id": batch_id, "ticker": ticker, "snap_date": today_str,
                     "ordinal": capture_ordinal, "started_at": capture_started_at,
                     "completed_at": completed_at, "row_count": len(batch_rows),
                     "spot": float(spot_price), "source": capture_source,
                     "spot_market_at": spot_market_at, "spot_provider": spot_provider,
                     "clock_metadata": json.dumps(quote.get("clockMetadata")) if isinstance(quote.get("clockMetadata"), dict) else None},
                )
                snapshots_inserted = 0
                rows_known = True
                for row in batch_rows:
                    _check_budget(should_continue)
                    written = conn.execute(
                        text(CONTRACT_INSERT_SQL),
                        {**row, "ordinal": capture_ordinal,
                         "started_at": capture_started_at, "completed_at": completed_at},
                    )
                    count = _affected_rows(written)
                    rows_known = rows_known and count is not None
                    snapshots_inserted += count or 0
                if not rows_known or snapshots_inserted != len(batch_rows):
                    # Roll back the header and every row: a batch is complete
                    # or absent, never partial.
                    raise ValueError("options batch insert count mismatch")

                if not is_latest:
                    log.info("{t}: older overlapping options capture kept as batch {b}; "
                             "newer batch keeps the daily signals", t=ticker, b=batch_id)
                    return {"ticker": ticker, "status": "SUCCESS",
                            "snapshots": snap_count, "snapshots_inserted": snapshots_inserted,
                            "rows_inserted": snapshots_inserted,
                            "capture_batch_id": batch_id, "capture_ordinal": capture_ordinal,
                            "latest_batch": False}

                # Compute signals from nearest LIQUID expiration
                # Skip expiries within 2 days (near-worthless, garbage data)
                today_ts = _utc_now().timestamp()
                min_dte_seconds = 2 * 86400  # 2 days
                liquid_expirations = [e for e in selected_expirations
                                      if e - today_ts >= min_dte_seconds]
                if not liquid_expirations:
                    liquid_expirations = selected_expirations  # Fallback within captured chain
                near_expiry = datetime.utcfromtimestamp(liquid_expirations[0]).strftime("%Y-%m-%d")

                # If the nearest expiry was skipped, rebuild near_calls/puts from the correct expiry
                if liquid_expirations[0] != selected_expirations[0]:
                    # Find which index in our pulled chains matches the liquid expiry
                    liquid_idx = None
                    for ci, e in enumerate(selected_expirations):
                        if e == liquid_expirations[0]:
                            liquid_idx = ci
                            break
                    if liquid_idx is not None and liquid_idx < len(all_calls_dfs) and liquid_idx < len(all_puts_dfs):
                        near_calls_df = all_calls_dfs[liquid_idx]
                        near_puts_df = all_puts_dfs[liquid_idx]
                        log.info("{t}: skipped near-expiry, using DTE {d}d chain",
                                 t=ticker, d=int((liquid_expirations[0] - today_ts) / 86400))

                put_call_ratio = float(total_put_oi / total_call_oi) if total_call_oi > 0 else None
                max_pain = compute_max_pain(near_calls_df, near_puts_df, spot_price)
                iv_skew = compute_iv_skew(near_puts_df, spot_price)
                total_oi = int(total_call_oi + total_put_oi)
                total_volume = int(total_call_vol + total_put_vol)

                # ATM IV
                iv_atm = _compute_atm_iv(near_calls_df, near_puts_df, spot_price)

                # Versioned fixed-moneyness proxies, never 25-delta IV.
                wings = fixed_moneyness_wings(
                    near_calls_df.rename(columns={"impliedVolatility": "iv"}).to_dict("records"),
                    near_puts_df.rename(columns={"impliedVolatility": "iv"}).to_dict("records"),
                    spot_price, expiry=near_expiry, snap_date=today_str,
                    source=spot_provider, capture_batch_id=batch_id,
                    spot_observed_at=spot_market_at.isoformat() if spot_market_at else None,
                )

                # Term structure slope (IV of far expiry - near expiry)
                term_slope = None
                if len(expiry_ivs) >= 2:
                    term_slope = expiry_ivs[-1][1] - expiry_ivs[0][1]

                # OI concentration (max single strike OI / total OI)
                oi_conc = _compute_oi_concentration(near_calls_df, near_puts_df, total_oi)

                # Insert daily signals
                _check_budget(should_continue)
                signal_write = conn.execute(
                    _DAILY_SIGNALS_UPSERT_SQL,
                    {
                        "ticker": ticker, "sd": today_str,
                        "pcr": put_call_ratio, "mp": max_pain, "ivs": iv_skew,
                        "oi": total_oi, "vol": total_volume,
                        "ne": near_expiry, "spot": spot_price,
                        "iv_atm": iv_atm, PUT_WING: wings[PUT_WING],
                        CALL_WING: wings[CALL_WING],
                        "wing_meta": json.dumps(wings["wing_iv_metadata"]),
                        "ts_slope": term_slope, "oi_conc": oi_conc,
                    },
                )

                # Push to resolved_series for PIT access. Not for a Schwab
                # capture: resolved_series feeds every point-in-time reader
                # (feature matrices, models, chat context, contributor routes)
                # and has no per-viewer filter, while Schwab data is the
                # owner's alone (store/options_provenance.py). The batch, its
                # contracts and the daily signals above stay, for admin reads.
                if provider_is_schwab(spot_provider, quote.get("clockMetadata")):
                    log.info("{t}: Schwab capture kept out of resolved_series", t=ticker)
                    resolved_inserted = 0
                else:
                    resolved_inserted = self._push_to_resolved(conn, ticker, today_str, {
                        "pcr": ("sentiment", f"{ticker} Put/Call Ratio", put_call_ratio),
                        "max_pain": ("sentiment", f"{ticker} Max Pain Strike", max_pain),
                        "iv_skew": ("vol", f"{ticker} IV Skew (OTM/ATM)", iv_skew),
                        "total_oi": ("sentiment", f"{ticker} Total Open Interest", total_oi),
                        "opt_vol": ("sentiment", f"{ticker} Total Options Volume", total_volume),
                        "iv_atm": ("vol", f"{ticker} ATM Implied Volatility", iv_atm),
                        PUT_WING: ("vol", f"{ticker} Put IV proxy: 87-93% spot mean v1", wings[PUT_WING]),
                        CALL_WING: ("vol", f"{ticker} Call IV proxy: 107-113% spot mean v1", wings[CALL_WING]),
                        "term_slope": ("vol", f"{ticker} IV Term Structure Slope", term_slope),
                        "oi_conc": ("sentiment", f"{ticker} OI Concentration", oi_conc),
                    }, should_continue=should_continue, wing_metadata=wings["wing_iv_metadata"])
                _check_budget(should_continue)
                signals_written = _affected_rows(signal_write)
                rows_inserted = (
                    snapshots_inserted + signals_written + resolved_inserted
                    if rows_known and signals_written is not None and resolved_inserted is not None else None
                )

            log.info(
                "{t}: {n} snaps via {provider}, capture={capture:.1f}s, publish={publish:.1f}s, "
                "PCR={pcr}, MaxPain={mp}, OI={oi}, IV_ATM={iv}",
                t=ticker, n=snap_count,
                provider=getattr(self._yahoo, "provider_by_ticker", {}).get(
                    ticker, getattr(self._yahoo, "provider", "provider")),
                capture=publish_clock - capture_clock,
                publish=time.monotonic() - publish_clock,
                pcr=f"{put_call_ratio:.2f}" if put_call_ratio else "N/A",
                mp=f"${max_pain:,.0f}" if max_pain else "N/A",
                oi=f"{total_oi:,}",
                iv=f"{iv_atm:.1%}" if iv_atm else "N/A",
            )
            return {
                "ticker": ticker, "status": "SUCCESS",
                "snapshots": snap_count, "snapshots_inserted": snapshots_inserted if rows_known else None,
                "rows_inserted": rows_inserted,
                "capture_batch_id": batch_id, "capture_ordinal": capture_ordinal,
                "latest_batch": True,
                "signals": {
                    "put_call_ratio": put_call_ratio,
                    "max_pain": max_pain,
                    "iv_skew": iv_skew,
                    "iv_atm": iv_atm,
                    "total_oi": total_oi,
                },
            }

        except OptionsRequestWithheld as exc:
            return {"ticker": ticker, "status": "SKIPPED", "rows_inserted": 0, "reason": exc.reason,
                    "provider": exc.provider, "request_withheld": True}
        except OptionsSourceAccessDenied as exc:
            log.warning("{t}: {e}; options run stopped", t=ticker, e=exc)
            return {"ticker": ticker, "status": "FAILED", "rows_inserted": 0,
                    "reason": exc.reason, "error": str(exc),
                    "provider": exc.provider, "http_status": exc.http_status}
        except _OptionsBudgetExpired:
            return {"ticker": ticker, "status": "DEFERRED", "rows_inserted": 0, "reason": "time budget"}
        except Exception as e:
            log.error("{t}: {e}", t=ticker, e=e)
            return {"ticker": ticker, "status": "FAILED", "error": str(e), "rows_inserted": 0}

    def _push_to_resolved(
        self,
        conn: Any,
        ticker: str,
        today_str: str,
        signals: dict[str, tuple[str, str, Any]],
        *,
        should_continue: Callable[[], bool] | None = None,
        wing_metadata: dict | None = None,
    ) -> int | None:
        """Push computed signals to feature_registry + resolved_series."""
        prefix = ticker.lower().replace("-", "_")
        inserted = 0
        known = True
        for suffix, (family, desc, val) in signals.items():
            _check_budget(should_continue)
            if val is None:
                continue
            feat_name = f"{prefix}_{suffix}"

            # Ensure family is valid for schema constraint
            if family not in ("rates", "credit", "equity", "vol", "fx",
                              "commodity", "sentiment", "macro", "crypto",
                              "alternative", "flows", "systemic", "trade",
                              "breadth", "earnings"):
                family = "sentiment"

            row = conn.execute(
                text(
                    "INSERT INTO feature_registry "
                    "(name, family, description, transformation, "
                    "transformation_version, lag_days, normalization, "
                    "missing_data_policy, eligible_from_date, model_eligible) "
                    "VALUES (:name, :fam, :desc, 'RAW', 1, 0, 'ZSCORE', "
                    ":missing_policy, :eligible_from, :model_eligible) "
                    "ON CONFLICT (name) DO NOTHING RETURNING id"
                ),
                {"name": feat_name, "fam": family, "desc": desc,
                 "missing_policy": "NAN" if suffix in (PUT_WING, CALL_WING) else "FORWARD_FILL",
                 "eligible_from": today_str if suffix in (PUT_WING, CALL_WING) else "2024-04-01",
                 "model_eligible": suffix not in (PUT_WING, CALL_WING)},
            ).fetchone()

            if row:
                fid = row[0]
            else:
                fid_row = conn.execute(
                    text("SELECT id FROM feature_registry WHERE name = :name"),
                    {"name": feat_name},
                ).fetchone()
                if fid_row is None:
                    continue
                fid = fid_row[0]

            _check_budget(should_continue)
            written = conn.execute(
                text(
                    "INSERT INTO resolved_series "
                    "(feature_id, obs_date, release_date, vintage_date, value, "
                    "source_priority_used, options_iv_metadata) "
                    "VALUES (:fid, :od, :rd, :vd, :val, :src, CAST(:wing_meta AS JSONB)) "
                    "ON CONFLICT DO NOTHING"
                ),
                {
                    "fid": fid, "od": today_str, "rd": today_str,
                    "vd": today_str, "val": float(val), "src": self.source_id,
                    "wing_meta": json.dumps(wing_metadata) if suffix in (PUT_WING, CALL_WING) else None,
                },
            )
            count = _affected_rows(written)
            known = known and count is not None
            inserted += count or 0
        return inserted if known else None


# ---------------------------------------------------------------------------
# Signal computation helpers
# ---------------------------------------------------------------------------

def compute_max_pain(
    calls_df: pd.DataFrame, puts_df: pd.DataFrame, spot_price: float
) -> float | None:
    """Compute max pain strike — where total option losses are minimized for writers."""
    if calls_df.empty or puts_df.empty:
        return None

    all_strikes = sorted(set(
        calls_df["strike"].tolist() + puts_df["strike"].tolist()
    ))
    if not all_strikes:
        return None

    min_pain = float("inf")
    max_pain_strike = spot_price

    for strike in all_strikes:
        call_pain = sum(
            max(0, strike - s) * oi
            for s, oi in zip(calls_df["strike"], calls_df["openInterest"].fillna(0))
        )
        put_pain = sum(
            max(0, s - strike) * oi
            for s, oi in zip(puts_df["strike"], puts_df["openInterest"].fillna(0))
        )
        total_pain = call_pain + put_pain
        if total_pain < min_pain:
            min_pain = total_pain
            max_pain_strike = strike

    return float(max_pain_strike)


def compute_iv_skew(puts_df: pd.DataFrame, spot_price: float) -> float | None:
    """IV skew: OTM put IV vs ATM put IV."""
    if puts_df.empty or "impliedVolatility" not in puts_df.columns:
        return None

    atm_puts = puts_df[
        (puts_df["strike"] >= spot_price * 0.97) &
        (puts_df["strike"] <= spot_price * 1.03)
    ]
    otm_puts = puts_df[
        (puts_df["strike"] >= spot_price * 0.85) &
        (puts_df["strike"] <= spot_price * 0.92)
    ]

    if atm_puts.empty or otm_puts.empty:
        return None

    atm_iv = atm_puts["impliedVolatility"].mean()
    otm_iv = otm_puts["impliedVolatility"].mean()

    if atm_iv and atm_iv > 0:
        return float(otm_iv / atm_iv)
    return None


def _compute_atm_iv(
    calls_df: pd.DataFrame, puts_df: pd.DataFrame, spot_price: float
) -> float | None:
    """ATM implied volatility — average of calls and puts near the money."""
    all_opts = pd.concat([calls_df, puts_df])
    if all_opts.empty or "impliedVolatility" not in all_opts.columns:
        return None

    atm = all_opts[
        (all_opts["strike"] >= spot_price * 0.98) &
        (all_opts["strike"] <= spot_price * 1.02)
    ]
    if atm.empty:
        return None

    iv = atm["impliedVolatility"].mean()
    return float(iv) if pd.notna(iv) else None



def _compute_oi_concentration(
    calls_df: pd.DataFrame, puts_df: pd.DataFrame, total_oi: int
) -> float | None:
    """Max single-strike OI as fraction of total OI."""
    if total_oi == 0:
        return None

    all_opts = pd.concat([calls_df, puts_df])
    if all_opts.empty:
        return None

    max_oi = all_opts["openInterest"].fillna(0).max()
    return float(max_oi / total_oi)


if __name__ == "__main__":
    from db import get_engine

    engine = get_engine()
    puller = OptionsPuller(db_engine=engine)
    results = puller.pull_all()
    for r in results:
        print(f"  {r['ticker']:6s}  {r['status']}")
