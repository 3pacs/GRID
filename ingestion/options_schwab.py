"""Schwab Trader API option chains as an ``OptionsPuller`` provider (2026-11-21).

Why: on 2026-11-20 Cboe's delayed-quotes file answered HTTP 403 for SPY all
session (first refusal 14:43:57Z; the same refusal was seen from a second host
that day, 3pacs/gex ``schwab_chain.py``). ``OptionsPuller`` stops a run on a
refusal by design (#1226: no Yahoo fallback, no retry of another symbol), so
GRID stored no option chain for that session. This module does not change that
rule and does not contact Cboe. It is a different source, selected only by
``GRID_OPTIONS_PRIMARY_PROVIDER=schwab`` (owner decision 2026-11-21: Schwab for
the hand-listed core, stored in GRID's private database). The default provider
is unchanged.

Yahoo names under this provider (re-review of #1299, 2026-11-21). On the
default path Yahoo serves only fallbacks; here it serves every non-core name
(about 160 on a full run), and Yahoo answered 429 to this server from
2026-09-29 into November. So, in this mode only:

* requests to Yahoo are at least ``YAHOO_MIN_REQUEST_INTERVAL_SECONDS`` apart;
* a non-core name is read to ``YAHOO_MAX_EXPIRATIONS`` expiries, not twelve;
* a run sends at most about ``YAHOO_RUN_REQUEST_BUDGET`` requests (1,000, enough
  for about 160 names at six expiries); names past it are SKIPPED
  ``yahoo_request_budget``. A caller with a deadline (the smart scheduler's
  840 s window) gets a smaller budget sized to the time left when the Yahoo
  names begin (``yahoo_budget_for_window``); the caller's time budget can still
  end a run sooner;
* a full default-universe run reads first the Yahoo names its cycle has not
  covered yet, starting alphabetically after the last one the previous run of
  the same writer finished and wrapping around (``TailCursor``, a 0600 file
  per writer in GRID's state directory, failing open), so budget-limited runs
  cover the whole list between them instead of re-reading its first names,
  even while the catalyst list changes (2026-11-21);
* a 429 latches for the run: the remaining expiries of that ticker are not
  requested (its capture is refused as incomplete) and the next non-core name
  stops the run (``OptionsSourceStopped("yahoo", 429)``);
* a 429, on a chain request or on Yahoo's crumb handshake, writes a "held
  until" time to a marker file in GRID's state directory and no run asks
  Yahoo again before it, ``YAHOO_RATE_LIMIT_HOLD_SECONDS`` later (SKIPPED
  ``yahoo_recent_rate_limit``). The file is created 0600 and holds a time and
  a status code only. Its directory is shared with other GRID state: it is
  created 0700 when missing and an existing one is left as it is. A marker
  that cannot be read or parsed, whatever is in it, is logged and treated as
  not held;
* after the cash close nothing is requested from either source.

What Schwab serves: ``ingestion.options.EQUITY_TICKERS`` only (the hand-listed
core). Every other ticker (the catalyst names, GEM) is never sent to Schwab:
``SchwabFirstOptionsClient`` reads it from Yahoo, one ticker at a time, as the
default path's fallback already does, and records the provider per ticker.
A batch never mixes providers. A core ticker is never retried on Yahoo. With
every name read or accounted for, a default-universe run can be complete, so
source freshness moves again (review of #1299, item 6; owner's word relayed
2026-11-21). A full run does not fit one smart-scheduler window, and a retry
within ``MIN_RUN_GAP_SECONDS`` does not read the core, so completeness is
judged over the session: a name captured by an earlier run of the same writer
on the same New York session day counts, and the run that completes that cycle
publishes freshness and starts the next cycle empty (``TailCursor``). A partial
cycle never publishes.

Shared allowance: the Schwab app's per-minute allowance is shared with the
live quote recorder (gex-watch), whose lost minutes cost live evidence
(``ingestion/schwab_usage.py``). So this client

* spaces its requests ``MIN_REQUEST_INTERVAL_SECONDS`` apart;
* never retries: a 429, 5xx, transport or auth failure stops the whole run
  (``OptionsSourceStopped``), exactly like an access denial, and later tickers
  are not requested. That includes a 401 that survives the client's one token
  refresh and any 403: every ticker sent to Schwab is a known-optionable core
  name, so a refusal cannot mean "no chain" (the reasoning of #1226's
  ``_is_access_denial``);
* does not read the core (``schwab_capture_hold``) when the shared call ledger
  shows any client refused with 429 in the last ``RATE_LIMIT_HOLD_SECONDS``,
  or shows the same writer's own calls in the last ``MIN_RUN_GAP_SECONDS`` (a
  repair loop cannot re-pull the universe every few minutes). The gap is per
  writer: each ``capture_source`` logs as ``grid-options/<capture_source>``,
  so the scheduler's pull does not hold back another writer's.

Session only: the chain's underlying carries ``last`` and ``tradeTime``, and
after the close those are an extended-hours trade. The regular-session fields
of ``/quotes`` do not help: measured 2026-11-21, ``regularMarketTradeTime`` was
stamped 20:00 New York for SPY and 19:00 for BRK/B, the end of the extended
session, so it cannot date a price to the regular session. So a spot price
counts only when its trade falls inside the regular session (09:30 to the cash
close) of the session day; anything else leaves the capture undated and it is
refused. ``OptionsPuller.pull_all`` does not ask Schwab at all after the cash
close (``schwab_core_block``: ``post-session``).

Request shape (measured 2026-11-21, market closed, 20 calls): one ``/chains``
call for today..+41 days, and a second for +42..+400 days only when the first
holds fewer than ``MAX_EXPIRATIONS`` expiries. SPY: 13 expiries, 6.7 MB, one
call. AAPL / NVDA / KO / BRK-B: 10 / 10 / 6 / 6 expiries in the first window,
so two calls, under 2 MB each. A default run is about 80 calls.

Fail closed: a body that is not ``status: SUCCESS`` for the requested symbol,
is marked truncated, or repeats a contract is a failed fetch (no rows). Only
standard contracts whose OCC symbol names the same root, expiry, side and
strike as the bucket they sit in (expiry key, call/put map, strike key) are
kept. IV is the provider's percent as a
fraction; a non-positive or sentinel value is missing, never zero.

Clocks: the underlying's ``last`` and its ``tradeTime`` date the capture (the
same reading the Cboe client takes); every contract keeps the provider's own
quote and last-trade times. Schwab data may not be redistributed: rows are
labelled ``audience: private`` in the batch clock metadata. That label is not
access control; ``store/options_provenance.py`` is: readers that serve
contributors, the e-mail digests, chat context and oracle publication leave
Schwab-provider rows out (admin requests see them), and a Schwab capture is
never written to ``resolved_series`` (review of #1299, item 3).
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import math
import os
import re
import tempfile
import time
from collections.abc import Callable, Mapping
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from config import log, settings
from ingestion import options as _options
from ingestion import schwab_market, schwab_usage
from ingestion.market_calendar import market_close_time

PROVIDER = "schwab"
CLIENT_NAME = "grid-options"
REFUSAL_STATUSES: frozenset[int] = frozenset({401, 403})
YAHOO_MIN_REQUEST_INTERVAL_SECONDS = 1.0
# About 160 non-core names at YAHOO_MAX_EXPIRATIONS is up to 960 requests, so 1,000 lets a full run
# finish on requests. That is the cap for a caller with no deadline (ingestion/scheduler.py). At one
# request a second that tail alone is about 16 minutes, longer than the 840 s the smart scheduler's
# options job may use (timeout_s 900 less stop_margin_s 60). A caller that passes ``deadline_at``
# gets a smaller budget sized to the time left (``yahoo_budget_for_window``), and the tail cursor
# (``TailCursor``) picks the next run up where this one stopped.
YAHOO_RUN_REQUEST_BUDGET = 1000
# Window sizing (schwab mode, a caller with a deadline). Seconds of the window one Yahoo request is
# budgeted at: the 1.0 s pacing floor, the request's own latency past it, and the per-name database
# write and 0.3 s inter-ticker pause spread over its six expiries. The reserve is kept for the last
# name started on the final budgeted request (six requests), the catalog publication
# (``options.CATALOG_PUBLICATION_SECONDS``, 15 s) and slack, so a run that completes the cycle can
# still publish freshness before ``should_continue`` turns false.
YAHOO_BUDGET_SECONDS_PER_REQUEST = 1.5
YAHOO_WINDOW_RESERVE_SECONDS = 45.0
YAHOO_MAX_EXPIRATIONS = 6
YAHOO_RATE_LIMIT_HOLD_SECONDS = 30 * 60
# GRID's per-user state directory (the scheduler and the AV transcript ledger keep theirs there).
YAHOO_HOLD_FILE_DEFAULT = "~/.local/state/grid/options_yahoo_hold.json"
TAIL_CURSOR_DIR_DEFAULT = "~/.local/state/grid"
TAIL_CURSOR_VERSION = 1
MIN_REQUEST_INTERVAL_SECONDS = 2.0
# 2 minutes since 2026-12-12, by the owner's ruling of that day ("Yes, cut to 2"); 10 before. What the shared call
# ledger showed for 2026-12-01 to 12-11 (nine sessions): 224 refused calls, every one a GET /chains, none on /quotes or
# /pricehistory, drawn by all five clients that ask for chains. They do not follow this app's volume: the whole app had
# made a median of 25 calls in the 60 s before one (the gex-watch leg puts the provider's throttle at 120 a minute).
# They follow the clock: 219 of the 224 fell in the first 15 s of a minute or the first 40 s of a minute divisible by
# five. Each was over at once: the next /chains call by any client was accepted within 12 s at the median and 25 s at
# the most, and at least 126 were accepted in the ten minutes after every one. At 10 minutes the hold stood for 122 to
# 211 of each session's 390 minutes (it skipped the first closing capture, 2026-12-11), and 108 of the 224 refusals
# fell inside an earlier one's hold, because the clients that drew them (gex-watch 189, the gamma recorder 20) never
# ask it. The refusal rate of /chains requests sent after a refusal was 6.7 times the overall rate in the first 15 s,
# about 2.5 times to 60 s, 1.7 times to 120 s and 1.1 times from 120 to 180 s, with no trend after. That a 429 here is
# Schwab shedding /chains load at the marks scheduled clients fire on is inferred from timing; Schwab does not document
# it. The review's position (lane codex-alien, DEC12-0110) was to keep 10 minutes: accepted traffic from other clients
# is not evidence that a shorter hold is safe. The owner decided for 2.
RATE_LIMIT_HOLD_SECONDS = 120
# When a /chains request is sent (2026-12-12). The shared call ledger for 2026-12-01 to 12-11 (nine sessions)
# holds 224 refused calls, every one a GET /chains. 219 of them fell in the first 15 s of a minute or the first
# 40 s of a minute divisible by five: 1.31% of the /chains calls sent there were refused, against 0.013% (5 of
# 38,864) everywhere else. So this client holds a request back until that part of the clock has passed. That
# Schwab sheds /chains load at the marks scheduled clients fire on is inferred from timing; Schwab does not
# document it. This changes when a request is sent, never whether one may be: the hold, the per-writer gap, the
# spacing and the no-retry rule are untouched, and a wait is never a reason to send later than the caller allows
# or after the run's time budget (``SchwabOptionsClient._clear_to_send``).
CHAINS_BUSY_SECONDS = 15.0
CHAINS_BUSY_SECONDS_AT_FIVE_MINUTE_MARK = 40.0
MAX_BUSY_WAITS = 2
# Reasons a request was held back at the moment it would have been sent (``OptionsRequestWithheld``).
WITHHELD_BUSY_PAST_LATEST_SEND = "schwab_busy_clock_ends_after_latest_send"
WITHHELD_LATEST_SEND_PASSED = "schwab_latest_send_passed"
WITHHELD_BUSY_SLOT = "schwab_clock_still_busy"
WITHHELD_RATE_LIMIT_HOLD = "schwab_recent_rate_limit"
MIN_RUN_GAP_SECONDS = 45 * 60
# (first day, last day) offsets from today's New York date, inclusive.
WINDOWS_DAYS: tuple[tuple[int, int], ...] = ((0, 41), (42, 400))
IV_SENTINELS: frozenset[float] = frozenset({-999.0, -999.99})

_EXPIRY_KEY = re.compile(r"^(\d{4}-\d{2}-\d{2})(?::-?\d+)?$")


def schwab_symbol(ticker: str) -> str:
    """GRID ticker -> Schwab symbol (``BRK-B`` -> ``BRK/B``, verified 2026-11-21)."""
    return ticker.strip().upper().replace("-", "/")


def writer_client(writer: str | None = None) -> str:
    """Call-ledger name of one options writer: ``grid-options/<capture_source>``."""
    return schwab_usage.client_name(f"{CLIENT_NAME}/{writer or _options.DEFAULT_CAPTURE_SOURCE}")


def regular_session(day: date) -> tuple[datetime, datetime]:
    """(open, cash close) of ``day``'s regular session, UTC."""
    opened = datetime(day.year, day.month, day.day, *_options.REGULAR_SESSION_OPEN_ET, tzinfo=_options._EQUITY_TZ)
    close = market_close_time(day)
    closed = datetime(day.year, day.month, day.day, close.hour, close.minute, tzinfo=_options._EQUITY_TZ)
    return opened.astimezone(timezone.utc), closed.astimezone(timezone.utc)


def _occ_root(ticker: str) -> str:
    return ticker.strip().upper().replace("-", "").replace(".", "").replace("/", "")


def _epoch_ms(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        return None
    return int(value)


def _as_float(value: Any) -> Any:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _contract(entry: Mapping[str, Any], strike: float, is_call: bool, spot: float | None) -> dict[str, Any]:
    iv = _options._finite(entry.get("volatility"))
    in_the_money = entry.get("inTheMoney")
    if not isinstance(in_the_money, bool):
        in_the_money = bool(spot is not None and (strike < spot if is_call else strike > spot))
    return {
        "contractSymbol": str(entry.get("symbol")).replace(" ", ""),
        "clockMetadata": {
            "contract_quote_time_ms": _epoch_ms(entry.get("quoteTimeInLong")),
            "contract_last_trade_ms": _epoch_ms(entry.get("tradeTimeInLong")),
        },
        "strike": strike,
        "lastPrice": _options._finite(entry.get("last")),
        "bid": _options._finite(entry.get("bid")),
        "ask": _options._finite(entry.get("ask")),
        "volume": _options._count(entry.get("totalVolume")),
        "openInterest": _options._count(entry.get("openInterest")),
        "impliedVolatility": iv / 100.0 if iv is not None and iv > 0 and iv not in IV_SENTINELS else None,
        "inTheMoney": in_the_money,
    }


def schwab_chain_pages(bodies: list[Any], ticker: str, today: date) -> dict[str, Any] | None:
    """Turn Schwab ``/chains`` bodies (window order) into Yahoo-shaped expiry pages.

    Returns ``{"expirations", "pages", "quote", "skipped"}`` or None when any
    body is not a complete chain for ``ticker`` (see the module docstring).
    Pure: no I/O, no clock. ``skipped`` counts entries left out as
    non-standard or not naming the contract of the bucket they sit in.
    """
    if not bodies:
        return None
    symbol, root = schwab_symbol(ticker), _occ_root(ticker)
    session_open, session_close = regular_session(today)
    pages: dict[int, dict[str, list[dict[str, Any]]]] = {}
    seen: set[tuple[date, str, float]] = set()
    skipped = 0
    spot: float | None = None
    quote: dict[str, Any] | None = None
    for body in bodies:
        if not isinstance(body, Mapping) or str(body.get("status") or "").upper() != "SUCCESS":
            return None
        if str(body.get("symbol") or "").strip().upper() != symbol or body.get("isChainTruncated") is True:
            return None
        if quote is None:
            underlying = body.get("underlying")
            if not isinstance(underlying, Mapping) or str(underlying.get("symbol") or "").strip().upper() != symbol:
                return None
            spot = _options._finite(underlying.get("last"))
            trade_ms = _epoch_ms(underlying.get("tradeTime"))
            # An extended-hours or other-day trade cannot date a regular-session price.
            in_session = trade_ms is not None and (
                session_open.timestamp() <= trade_ms / 1000.0 <= session_close.timestamp())
            quote = {
                "regularMarketPrice": spot,
                "regularMarketTime": trade_ms / 1000.0 if in_session else None,
                # Shared provider semantics, once per capture (schema 2, as the
                # Cboe client writes them). Contract rows carry their own times.
                "clockMetadata": {
                    "schema_version": 2,
                    "provider": PROVIDER,
                    "document_timestamp_raw": None,
                    "document_timestamp_timezone": "unknown",
                    "underlying_last_trade_raw": str(trade_ms) if trade_ms is not None else None,
                    "underlying_last_trade_timezone": "UTC epoch milliseconds",
                    "underlying_quote_time_ms": _epoch_ms(underlying.get("quoteTime")),
                    "underlying_trade_in_regular_session": in_session,
                    "contract_last_trade_timezone": "UTC epoch milliseconds",
                    "bid_ask_updated_at": None,
                    "bid_ask_freshness": "per_contract_quote_time",
                    "synchronization": "unknown",
                    "provider_delayed": body.get("isDelayed") is True or underlying.get("delayed") is True,
                    "audience": "private",
                    "redistribution": "prohibited",
                },
            }
        present = 0
        for key, is_call in (("callExpDateMap", True), ("putExpDateMap", False)):
            exp_map = body.get(key)
            if exp_map is None:
                continue
            if not isinstance(exp_map, Mapping):
                return None
            present += 1
            for exp_key, strikes in exp_map.items():
                match = _EXPIRY_KEY.match(str(exp_key))
                if match is None or not isinstance(strikes, Mapping):
                    return None
                try:
                    expiry = date.fromisoformat(match[1])
                except ValueError:
                    return None
                if expiry < today:
                    continue
                for strike_key, entries in strikes.items():
                    bucket_strike = _options._finite(_as_float(strike_key))
                    if not isinstance(entries, list) or bucket_strike is None or bucket_strike <= 0:
                        return None
                    for entry in entries:
                        if not isinstance(entry, Mapping):
                            return None
                        parsed = _options.parse_occ_symbol(str(entry.get("symbol") or "").replace(" ", "").upper())
                        if (parsed is None or parsed[0] != root or parsed[1] != expiry
                                or (parsed[2] == "C") != is_call or abs(parsed[3] - bucket_strike) > 1e-6
                                or entry.get("nonStandard") is True or entry.get("mini") is True):
                            skipped += 1
                            continue
                        strike = parsed[3]
                        ident = (expiry, parsed[2], strike)
                        if ident in seen:
                            return None  # the same contract twice: ambiguous, no rows
                        seen.add(ident)
                        page = pages.setdefault(_options._expiry_ts(expiry), {"calls": [], "puts": []})
                        page["calls" if is_call else "puts"].append(_contract(entry, strike, is_call, spot))
        if present == 0:
            return None
    assert quote is not None
    return {"expirations": sorted(pages), "pages": pages, "quote": quote, "skipped": skipped}


def _rate_limit_hold_until(rows: Any, now: float) -> float | None:
    """The epoch second through which a 429 among ``rows`` holds every writer at ``now``, or None.

    The one statement of the rule: a 429 logged at ``t`` holds while ``t >= now - RATE_LIMIT_HOLD_SECONDS``,
    so through ``t + RATE_LIMIT_HOLD_SECONDS`` inclusive, and the newest one decides.
    """
    refused = [t for t, _c, _p, _w, status in rows if status == "429" and t >= now - RATE_LIMIT_HOLD_SECONDS]
    return max(refused) + RATE_LIMIT_HOLD_SECONDS if refused else None


def schwab_rate_limit_hold_until(
    now_epoch: float | None = None, *, usage_dir: str | Path | None = None,
) -> float | None:
    """The epoch second through which the ledger's 429 hold stands at ``now_epoch``, or None when none stands.

    For a writer that may wait for the hold to end instead of giving up (``scripts/run_options_closing.py``).
    It reads the shared call ledger only and makes no request. It decides nothing: ``schwab_capture_hold``
    is still asked, by the puller, immediately before any request, and a 429 logged in the meantime moves
    the end later. An unreadable ledger reads as empty, as there.
    """
    now = time.time() if now_epoch is None else now_epoch
    ledger = Path(usage_dir) if usage_dir is not None else schwab_usage.usage_dir(
        Path(settings.SCHWAB_TOKEN_FILE).expanduser())
    return _rate_limit_hold_until(schwab_usage.read(ledger, now - RATE_LIMIT_HOLD_SECONDS, now + 1), now)


def schwab_capture_hold(
    now_epoch: float | None = None, *, writer: str | None = None, usage_dir: str | Path | None = None,
    configured: Callable[[], bool] = schwab_market.is_configured,
) -> str | None:
    """Why ``writer`` must not read the core from Schwab now, or None to proceed.

    Reads the shared call ledger only; makes no request. An unreadable ledger
    reads as empty (the in-run stop rule still applies). Anyone's 429 holds
    every writer; a writer's own recent calls hold only that writer.
    """
    if not configured():
        return "schwab_not_configured"
    now = time.time() if now_epoch is None else now_epoch
    ledger = Path(usage_dir) if usage_dir is not None else schwab_usage.usage_dir(
        Path(settings.SCHWAB_TOKEN_FILE).expanduser())
    rows = schwab_usage.read(ledger, now - max(RATE_LIMIT_HOLD_SECONDS, MIN_RUN_GAP_SECONDS), now + 1)
    if _rate_limit_hold_until(rows, now) is not None:
        return "schwab_recent_rate_limit"
    mine = writer_client(writer)
    if any(client == mine and t >= now - MIN_RUN_GAP_SECONDS for t, client, _p, _w, _s in rows):
        return "schwab_recent_capture"
    return None


def _wall_clock() -> float:
    """The clock a request is sent by. One place, so tests never pace by the second they happen to run in."""
    return time.time()


def chains_busy_wait(epoch: float) -> float:
    """Seconds until the busy part of the clock that ``epoch`` falls in has passed; 0.0 outside it. Pure.

    Busy: the first ``CHAINS_BUSY_SECONDS`` of every minute, and the first
    ``CHAINS_BUSY_SECONDS_AT_FIVE_MINUTE_MARK`` of a minute divisible by five. One wait always ends
    outside the busy part and inside the same minute. A time that is not finite waits for nothing.
    """
    if isinstance(epoch, bool) or not isinstance(epoch, (int, float)) or not math.isfinite(epoch):
        return 0.0
    into = epoch % 300.0
    second = into % 60.0
    busy = CHAINS_BUSY_SECONDS_AT_FIVE_MINUTE_MARK if into < 60.0 else CHAINS_BUSY_SECONDS
    return busy - second if second < busy else 0.0


def schwab_post_session(now: datetime | None = None) -> bool:
    """True once the cash close of ``now``'s New York day has passed."""
    moment = now if now is not None else _options._utc_now()
    return moment > regular_session(moment.astimezone(_options._EQUITY_TZ).date())[1]


def _write_state_json(target: Path, payload: Any, *, prefix: str) -> None:
    """Replace ``target`` atomically with ``payload`` as JSON; raises OSError.

    mkstemp creates the file 0600. The directory is created 0700 only when it does not exist; an
    existing shared state directory keeps its mode. A failed write leaves no temp file behind.
    """
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd, temp = tempfile.mkstemp(dir=target.parent, prefix=prefix)
    try:
        with os.fdopen(fd, "w") as handle:
            json.dump(payload, handle)
        os.replace(temp, target)
    except OSError:
        Path(temp).unlink(missing_ok=True)
        raise


def yahoo_hold_file() -> Path:
    """Marker of the last Yahoo 429 seen in schwab mode (GRID_OPTIONS_YAHOO_HOLD_FILE)."""
    return Path(os.getenv("GRID_OPTIONS_YAHOO_HOLD_FILE", "").strip() or YAHOO_HOLD_FILE_DEFAULT).expanduser()


def record_yahoo_rate_limit(now_epoch: float, path: str | Path | None = None) -> bool:
    """Write the marker: a UTC "held until" time and the status code, nothing else.

    The file is owner-only (mkstemp creates it 0600) and replaced atomically. The directory is
    created 0700 only when it does not exist; an existing shared state directory keeps its mode.
    True when written; never raises.
    """
    target = Path(path) if path is not None else yahoo_hold_file()
    until = datetime.fromtimestamp(now_epoch + YAHOO_RATE_LIMIT_HOLD_SECONDS, timezone.utc)
    try:
        _write_state_json(target, {"held_until": until.strftime("%Y-%m-%dT%H:%M:%SZ"), "status": 429},
                          prefix=".options-yahoo-hold-")
        return True
    except OSError as exc:
        log.warning("options: Yahoo rate-limit marker not written ({kind})", kind=type(exc).__name__)
        return False


def yahoo_tail_hold(now_epoch: float | None = None, path: str | Path | None = None) -> str | None:
    """``yahoo_recent_rate_limit`` until the marker's "held until" time, else None.

    Fails open: no marker is no hold, and a marker that cannot be read or parsed (unreadable,
    not UTF-8, not JSON, nested past the parser's depth, wrong shape) is logged and treated as
    not held, so a bad file can never block options or abort a run (the in-run latch still
    applies). A "held until" further ahead than one hold from now is not one this code wrote
    and is ignored.
    """
    now = time.time() if now_epoch is None else now_epoch
    target = Path(path) if path is not None else yahoo_hold_file()
    try:
        raw = target.read_bytes()
    except FileNotFoundError:
        return None
    except OSError as exc:
        log.warning("options: Yahoo rate-limit marker unreadable ({kind}); treated as not held", kind=type(exc).__name__)
        return None
    try:
        held_until = datetime.strptime(json.loads(raw.decode("utf-8"))["held_until"], "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=timezone.utc).timestamp()
    except Exception as exc:  # noqa: BLE001 -- any content at all must fail open (UnicodeDecodeError, RecursionError, ...)
        log.warning("options: Yahoo rate-limit marker is not in the expected form ({kind}); treated as not held",
                    kind=type(exc).__name__)
        return None
    return "yahoo_recent_rate_limit" if 0 < held_until - now <= YAHOO_RATE_LIMIT_HOLD_SECONDS else None


def schwab_core_block(now: datetime | None = None, *, writer: str | None = None) -> str | None:
    """Why this run must not send the core to Schwab, or None: after the cash close, or a ledger hold."""
    moment = now if now is not None else _options._utc_now()
    if schwab_post_session(moment):
        return "post-session"
    return schwab_capture_hold(moment.timestamp(), writer=writer)


def yahoo_budget_for_window(seconds_left: float) -> int:
    """Yahoo requests that fit ``seconds_left`` of a caller's window, at most ``YAHOO_RUN_REQUEST_BUDGET``.

    Pure. Measured from the moment the non-core names begin, so a run whose core was held (the
    45-minute Schwab gap) spends the whole window on them, and one that read the core spends what
    is left. Never negative.
    """
    if not isinstance(seconds_left, (int, float)) or not math.isfinite(seconds_left):
        return 0
    fit = int((seconds_left - YAHOO_WINDOW_RESERVE_SECONDS) // YAHOO_BUDGET_SECONDS_PER_REQUEST)
    return max(0, min(YAHOO_RUN_REQUEST_BUDGET, fit))


def tail_cursor_file(writer: str | None = None) -> Path:
    """One writer's cursor file, in GRID_OPTIONS_TAIL_CURSOR_DIR or GRID's state directory.

    One file per writer (``capture_source``): the smart scheduler and the daily scheduler run in
    different processes and must not overwrite each other's progress.
    """
    label = re.sub(r"[^A-Za-z0-9_-]", "_", writer or _options.DEFAULT_CAPTURE_SOURCE)[:64]
    folder = os.getenv("GRID_OPTIONS_TAIL_CURSOR_DIR", "").strip() or TAIL_CURSOR_DIR_DEFAULT
    return Path(folder).expanduser() / f"options_tail_cursor.{label}.json"


def universe_identity(tickers: list[str]) -> str:
    """SHA-256 of the run's universe (core and catalyst names, order-free). Recorded for diagnosis only."""
    return hashlib.sha256("\n".join(sorted(set(tickers))).encode("utf-8")).hexdigest()


_CURSOR_TICKER = re.compile(r"^[A-Z0-9./-]{1,12}$")
# The cursor's sidecar lock (``<cursor>.lock``) is tried this many times, this far apart, before a
# save goes ahead without it (fail open: a lost merge only under-counts coverage).
TAIL_CURSOR_LOCK_ATTEMPTS = 20
TAIL_CURSOR_LOCK_WAIT_SECONDS = 0.05


def _read_cursor_state(path: Path) -> dict[str, Any] | None:
    """The cursor file's fields, or None (missing: silently; unreadable or malformed: logged)."""
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return None
    except OSError as exc:
        log.warning("options: tail cursor unreadable ({kind}); starting from the first name", kind=type(exc).__name__)
        return None
    try:
        state = json.loads(raw.decode("utf-8"))
        if not isinstance(state, dict) or state.get("version") != TAIL_CURSOR_VERSION:
            raise ValueError("version")
        universe, day, cycle = state["universe"], state["session_day"], state["cycle"]
        last, covered = state["last_completed"], state["covered"]
        if (not isinstance(universe, str) or not isinstance(day, str)
                or not isinstance(cycle, int) or isinstance(cycle, bool) or cycle < 0
                or not (last is None or (isinstance(last, str) and _CURSOR_TICKER.match(last)))
                or not isinstance(covered, list)
                or not all(isinstance(t, str) and _CURSOR_TICKER.match(t) for t in covered)):
            raise ValueError("shape")
    except Exception as exc:  # noqa: BLE001 -- any content at all must fail open, as the Yahoo hold marker does
        log.warning("options: tail cursor is not in the expected form ({kind}); starting from the first name",
                    kind=type(exc).__name__)
        return None
    return {"universe": universe, "session_day": day, "cycle": cycle, "last_completed": last, "covered": set(covered)}


def _lock_cursor(path: Path) -> int | None:
    """An exclusive flock on ``<cursor>.lock`` (created 0600), or None when it cannot be had."""
    fd: int | None = None
    try:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        fd = os.open(path.with_name(path.name + ".lock"), os.O_RDWR | os.O_CREAT, 0o600)
        for attempt in range(TAIL_CURSOR_LOCK_ATTEMPTS):
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return fd
            except BlockingIOError:
                if attempt + 1 < TAIL_CURSOR_LOCK_ATTEMPTS:
                    time.sleep(TAIL_CURSOR_LOCK_WAIT_SECONDS)
        log.warning("options: tail cursor lock busy; saving without it")
    except OSError as exc:
        log.warning("options: tail cursor lock unavailable ({kind}); saving without it", kind=type(exc).__name__)
    if fd is not None:
        os.close(fd)
    return None


def _unlock_cursor(fd: int | None) -> None:
    if fd is None:
        return
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    except OSError:
        pass
    finally:
        os.close(fd)


class TailCursor:
    """Where a schwab-mode full-universe run resumes its non-core names, and what this cycle covered.

    State, per writer, in one small 0600 JSON file (atomic replace, under a sidecar flock):

    * ``last_completed``: the last non-core name a run finished (captured, confirmed without a
      chain, or failed: a name that keeps failing must not pin the cursor). The next run starts
      at the first name alphabetically after it and wraps around, whatever the list is now: the
      catalyst list can change between runs (review of #1331), and a list that changed every run
      would otherwise never be read to its end. A name a run did not finish (time budget, request
      budget, a hold, a stop, or the name a Yahoo 429 cut short) does not move it.
    * ``covered``: every name, core included, that a run of the current cycle captured or accounted
      for (``OptionsPullResults.accounts_for``) on this New York session day. It lets a later run
      count a name an earlier run captured, so a cycle can complete (``OptionsPullResults``). Names
      not yet covered are read first, then the covered ones, each in the rotated order above.
    * ``cycle``: how many cycles have completed. The run that completes one (its summary SUCCESS,
      freshness published) clears ``covered`` and bumps it (``complete_cycle``), so freshness
      always means a new full cycle, never one extra name on top of an old one.
    * ``universe``: the list's identity, for diagnosis only.

    Two processes of the same writer: each save takes the lock, re-reads the file and keeps the
    union of both ``covered`` sets for the same session day and cycle; a newer cycle on disk wins.
    A lock that cannot be had within about a second is logged and the save goes ahead.

    Fails open: a missing, unreadable or malformed file is logged (unless missing) and means "start
    from the beginning, nothing covered yet". So a bad file can cost a re-read, never a skipped name,
    and never moves source freshness. A file that cannot be written is logged and the run goes on.
    """

    def __init__(self, path: Path, universe: str, session_day: str,
                 last_completed: str | None = None, covered: set[str] | None = None, cycle: int = 0) -> None:
        self.path = path
        self.universe = universe
        self.session_day = session_day
        self.last_completed = last_completed
        self.covered: set[str] = set(covered or ())
        self.cycle = cycle
        # Coverage from earlier runs of this cycle, fixed when the cursor is loaded.
        self.covered_before: frozenset[str] = frozenset(self.covered)

    @classmethod
    def load(cls, tickers: list[str], session_day: str, *, writer: str | None = None,
             path: str | Path | None = None) -> TailCursor:
        target = Path(path) if path is not None else tail_cursor_file(writer)
        universe = universe_identity(tickers)
        state = _read_cursor_state(target)
        if state is None:
            return cls(target, universe, session_day)
        return cls(target, universe, session_day, last_completed=state["last_completed"],
                   covered=state["covered"] if state["session_day"] == session_day else None,
                   cycle=state["cycle"])

    def order(self, tail: list[str]) -> list[str]:
        """Not-yet-covered names first, then covered ones; each from the first name after ``last_completed``.

        ``tail`` keeps its order (``catalyst_options_universe`` sorts by ticker) and is rotated to
        start at its first name that sorts after ``last_completed``, wrapping, whether or not that
        name is still in the list.
        """
        start = 0
        if self.last_completed is not None:
            start = next((i for i, t in enumerate(tail) if t > self.last_completed), 0)
        rotated = tail[start:] + tail[:start]
        return [t for t in rotated if t not in self.covered] + [t for t in rotated if t in self.covered]

    @staticmethod
    def finished(result: Mapping[str, Any]) -> bool:
        """True when a name was requested and its outcome is final for this run (the cursor may pass it)."""
        return (result.get("status") != "DEFERRED"
                and result.get("reason") not in _options.OptionsPullResults._RUN_STOP_REASONS
                and not result.get("rate_limited"))

    def record(self, ticker: str, result: Mapping[str, Any], *, tail: bool) -> None:
        """Note one requested name's outcome and save when anything changed."""
        changed = False
        if _options.OptionsPullResults.accounts_for(result) and ticker not in self.covered:
            self.covered.add(ticker)
            changed = True
        if tail and self.finished(result) and self.last_completed != ticker:
            self.last_completed = ticker
            changed = True
        if changed:
            self.save()

    def complete_cycle(self) -> bool:
        """The cycle was published: clear ``covered`` and start the next one (the position stays)."""
        self.covered = set()
        self.cycle += 1
        return self.save()

    def save(self) -> bool:
        fd = _lock_cursor(self.path)
        try:
            disk = _read_cursor_state(self.path) if self.path.exists() else None
            if disk is not None and disk["session_day"] == self.session_day:
                if disk["cycle"] == self.cycle:
                    self.covered |= disk["covered"]            # another run of this cycle: keep both
                elif disk["cycle"] > self.cycle:
                    # Another process completed a cycle meanwhile: its reset stands, ours is stale.
                    self.cycle, self.covered = disk["cycle"], set(disk["covered"])
            payload = {"version": TAIL_CURSOR_VERSION, "universe": self.universe, "session_day": self.session_day,
                       "cycle": self.cycle, "last_completed": self.last_completed, "covered": sorted(self.covered)}
            _write_state_json(self.path, payload, prefix=".options-tail-cursor-")
            return True
        except OSError as exc:
            log.warning("options: tail cursor not written ({kind})", kind=type(exc).__name__)
            return False
        finally:
            _unlock_cursor(fd)


class SchwabOptionsClient:
    """Schwab chains behind the ``YahooOptionsClient.get_options`` contract.

    ``get_options(ticker)`` downloads the ticker's nearest expiries (one or
    two paced requests) and returns the nearest expiry page;
    ``get_options(ticker, expiry_ts)`` is served from that download.

    Every request is cleared at the moment it would be sent (``_clear_to_send``):
    held back while the clock is in its busy part, then sent only if the shared
    ledger shows no rate-limit hold and the clock, read last, is not past
    ``latest_send`` and not in a busy part.
    A request that is not cleared is not sent and not counted, and the client
    sends nothing more (``OptionsRequestWithheld``).
    """

    provider = PROVIDER
    is_available = True  # configuration is checked by schwab_capture_hold before a run
    remote_expiry_pages = False

    def __init__(
        self, market: Any | None = None, *,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
        max_expirations: int = _options.MAX_EXPIRATIONS,
        writer: str | None = None,
        clock: Callable[[], float] | None = None,
        latest_send: float | None = None,
        hold_until: Callable[[float], float | None] | None = None,
    ) -> None:
        self._market = market
        self.client_name = writer_client(writer)
        self._sleep = sleep
        self._monotonic = monotonic
        self._max_expirations = max_expirations
        self._clock = clock
        # Epoch seconds after which no request may leave, or None. The puller sets it: the cash
        # close, or a caller's earlier limit (``OptionsPuller.pull_all(latest_send=...)``). With
        # ``latest_send_exclusive`` the limit itself is already too late (the end of a window).
        self.latest_send = latest_send
        self.latest_send_exclusive = False
        # The run's cooperative time budget (``pull_all(should_continue=...)``), or None. A wait
        # here can outlast it, so it is asked again before a sleep and before the request.
        self.should_continue: Callable[[], bool] | None = None
        self._hold_until = hold_until
        self._last_request: float | None = None
        self._stopped: _options.OptionsSourceStopped | None = None
        self._withheld: _options.OptionsRequestWithheld | None = None
        self._ticker: str | None = None
        self._chain: dict[str, Any] | None = None
        self.last_no_chain = False
        self.requests_made = 0

    def _client(self) -> Any:
        if self._market is None:
            # max_retries=0: a refused call is never repeated inside the shared allowance.
            self._market = schwab_market.SchwabMarketClient(client=self.client_name, max_retries=0)
        return self._market

    def _stop(self, why: str, status: int | None) -> _options.OptionsSourceStopped:
        self._stopped = _options.OptionsSourceStopped(PROVIDER, status or 0, why)
        return self._stopped

    def _withhold(self, reason: str) -> _options.OptionsRequestWithheld:
        self._withheld = _options.OptionsRequestWithheld(PROVIDER, reason)
        log.info("Schwab options: request withheld ({why}); nothing sent", why=reason)
        return self._withheld

    def _on_time(self, moment: float) -> bool:
        """Whether a request may leave at ``moment``: a reading that is finite and not past ``latest_send``."""
        if isinstance(moment, bool) or not isinstance(moment, (int, float)) or not math.isfinite(moment):
            return False
        if self.latest_send is None:
            return True
        return moment < self.latest_send if self.latest_send_exclusive else moment <= self.latest_send

    def _clear_to_send(self) -> None:
        """Stay out of the busy part of the clock, then ask the ledger and, last, the clock. Sends nothing.

        Called for every request, after the spacing, as the last thing before it is sent. Raises
        ``OptionsRequestWithheld`` when the request must not go:

        * the busy part ends after ``latest_send``: not waited for, since the wait could only
          produce a request that is too late;
        * the clock read after any wait is past ``latest_send`` (a sleep that overran), or cannot
          be read;
        * a fresh read of the shared ledger at that reading shows a rate-limit hold: any client's
          429, one logged during the wait included;
        * the clock read once more after the ledger read, the last thing before the request, is
          past ``latest_send`` (the ledger read took time), cannot be read, or is in a busy part
          (two sleeps that both woke early, or a read that crossed into the next mark).

        The run's time budget is asked before each sleep and before that last reading; a run out of
        budget defers as it does between tickers (``_OptionsBudgetExpired``), with nothing sent.

        The ledger read is the rate-limit hold only. The writer's own 45-minute gap is asked once,
        before the run's first request (``schwab_core_block``): a second page of the same chain
        is inside that gap by construction. At most ``MAX_BUSY_WAITS`` waits are made.
        """
        read = self._clock if self._clock is not None else _wall_clock
        moment = read()
        for _ in range(MAX_BUSY_WAITS):
            if not self._on_time(moment):
                break                                   # too late already: the check below says so
            busy = chains_busy_wait(moment)
            if busy <= 0:
                break
            if not self._on_time(moment + busy):
                raise self._withhold(WITHHELD_BUSY_PAST_LATEST_SEND)
            _options._check_budget(self.should_continue)
            self._sleep(busy)
            moment = read()
        if not self._on_time(moment):
            raise self._withhold(WITHHELD_LATEST_SEND_PASSED)
        held = self._hold_until if self._hold_until is not None else schwab_rate_limit_hold_until
        if held(moment) is not None:
            raise self._withhold(WITHHELD_RATE_LIMIT_HOLD)
        _options._check_budget(self.should_continue)
        # The last reading, after everything that takes time: what the request is sent by.
        sent_at = read()
        if not self._on_time(sent_at):
            raise self._withhold(WITHHELD_LATEST_SEND_PASSED)
        if chains_busy_wait(sent_at) > 0:
            raise self._withhold(WITHHELD_BUSY_SLOT)

    def _request(self, symbol: str, first_day: date, last_day: date) -> Any:
        if self._last_request is not None:
            wait = MIN_REQUEST_INTERVAL_SECONDS - (self._monotonic() - self._last_request)
            if wait > 0:
                self._sleep(wait)
        self._clear_to_send()       # may raise OptionsRequestWithheld: nothing sent, nothing counted
        self._last_request = self._monotonic()
        self.requests_made += 1
        try:
            return self._client().option_chain(
                symbol, contractType="ALL", includeUnderlyingQuote="true", strategy="SINGLE",
                fromDate=first_day.isoformat(), toDate=last_day.isoformat(),
            )
        except (schwab_market.SchwabAuthError, schwab_market.SchwabConfigError):
            raise self._stop("not authorised (operator must re-run the login helper)", 401) from None
        except schwab_market.SchwabTransientError as exc:
            status = getattr(exc, "status", None)
            raise self._stop("rate limited" if status == 429 else "unavailable", status) from None
        except schwab_market.SchwabError as exc:
            # A 401 that survived the client's one refresh, or a 403: Schwab is refusing us. Every
            # ticker sent here is a known-optionable core name, so this is never "no chain".
            if getattr(exc, "status", None) in REFUSAL_STATUSES:
                raise self._stop("refused access", exc.status) from None
            raise

    def _page(self, chain: dict[str, Any], expiry_ts: int) -> dict[str, Any] | None:
        page = chain["pages"].get(expiry_ts)
        if page is None:
            return None
        return {"expirations": list(chain["expirations"]),
                "strikes": sorted({o["strike"] for o in page["calls"] + page["puts"]}),
                "calls": list(page["calls"]), "puts": list(page["puts"]),
                "quote": dict(chain["quote"])}

    def downloaded_expirations(self, ticker: str) -> list[int]:
        """Every expiry in ``ticker``'s download, those past ``max_expirations`` included. Requests nothing."""
        return list(self._chain["expirations"]) if self._ticker == ticker and self._chain is not None else []

    def get_options(self, ticker: str, expiry_ts: int | None = None) -> Any:
        self.last_no_chain = False
        if self._stopped is not None:
            raise self._stopped
        if self._withheld is not None:
            raise self._withheld
        if expiry_ts is not None:
            if self._ticker != ticker or self._chain is None:
                return None
            return self._page(self._chain, expiry_ts)

        self._ticker, self._chain = ticker, None
        if ticker not in _options.EQUITY_TICKERS:
            # pull_all never asks; a direct caller gets a failed fetch, not a request.
            log.warning("Schwab options {t}: not in the hand-listed core, not requested", t=ticker)
            return None
        today = _options._utc_now().astimezone(_options._EQUITY_TZ).date()
        symbol = schwab_symbol(ticker)
        bodies: list[Any] = []
        chain: dict[str, Any] | None = None
        for first_offset, last_offset in WINDOWS_DAYS:
            try:
                bodies.append(self._request(symbol, today + timedelta(days=first_offset),
                                            today + timedelta(days=last_offset)))
            except schwab_market.SchwabError as exc:
                # Another 4xx for this symbol only (bad symbol, bad request): a failed fetch.
                log.warning("Schwab options {t}: {kind} (HTTP {s})", t=ticker,
                            kind=type(exc).__name__, s=getattr(exc, "status", None))
                return None
            chain = schwab_chain_pages(bodies, ticker, today)
            if chain is None:
                log.warning("Schwab options {t}: chain body refused (not a complete chain for the symbol)", t=ticker)
                return None
            if len(chain["expirations"]) >= self._max_expirations:
                break
        if chain is None or not chain["expirations"]:
            return _options.NO_CHAIN
        if chain["skipped"]:
            log.info("Schwab options {t}: {n} non-standard or mismatched entries left out",
                     t=ticker, n=chain["skipped"])
        self._chain = chain
        return self._page(chain, chain["expirations"][0])


class SchwabFirstOptionsClient:
    """Schwab for the hand-listed core, Yahoo for every other ticker; one provider per ticker.

    A core ticker is served by Schwab only and is never retried on Yahoo. Any
    other ticker is never sent to Schwab: Yahoo serves it, as it does on the
    default path when it stands in for Cboe. Yahoo is initialised lazily (its
    crumb handshake costs two requests) and only when a non-core ticker comes
    up. A Schwab stop latches in the Schwab client and ends the run for every
    remaining ticker (``OptionsPuller.pull_all``).

    Yahoo is paced, budgeted and latched here (see the module docstring); the
    Yahoo client itself and the default path are unchanged.
    """

    is_available = True

    def __init__(
        self, schwab: SchwabOptionsClient | None = None, *, writer: str | None = None,
        sleep: Callable[[float], None] | None = None,
        monotonic: Callable[[], float] | None = None,
        now: Callable[[], float] | None = None,
        latest_send: float | None = None,
        latest_send_exclusive: bool = False,
        should_continue: Callable[[], bool] | None = None,
    ) -> None:
        self.schwab = schwab if schwab is not None else SchwabOptionsClient(writer=writer)
        # Set on whichever client serves the core, a caller's own included.
        if latest_send is not None:
            self.schwab.latest_send = latest_send
            self.schwab.latest_send_exclusive = latest_send_exclusive
        if should_continue is not None:
            self.schwab.should_continue = should_continue
        self._yahoo: Any = None
        self._active: Any = self.schwab
        self._sleep = sleep if sleep is not None else time.sleep
        self._monotonic = monotonic if monotonic is not None else time.monotonic
        # The puller's own clock, so the marker's time and the next run's read agree.
        self._now = now if now is not None else (lambda: _options._utc_now().timestamp())
        self._yahoo_last: float | None = None
        self._yahoo_limited = False
        self.yahoo_requests = 0
        # None: the module cap (YAHOO_RUN_REQUEST_BUDGET). pull_all sets it from the caller's
        # deadline when the non-core names begin (yahoo_budget_for_window).
        self.yahoo_request_budget: int | None = None
        self.provider_by_ticker: dict[str, str] = {}

    @property
    def last_no_chain(self) -> bool:
        return getattr(self._active, "last_no_chain", False) is True

    @property
    def remote_expiry_pages(self) -> bool:
        return getattr(self._active, "remote_expiry_pages", True)

    @property
    def yahoo_rate_limited(self) -> bool:
        """True once Yahoo answered 429 in this run (a chain request or the crumb handshake)."""
        return self._yahoo_limited

    def _yahoo_limit_seen(self, where: str) -> None:
        self._yahoo_limited = True
        record_yahoo_rate_limit(self._now())
        log.warning("Yahoo options: HTTP 429 ({where}); no further Yahoo request this run", where=where)

    @property
    def yahoo_budget_spent(self) -> bool:
        """True once this run has sent its budget of Yahoo requests; later names are not started."""
        budget = YAHOO_RUN_REQUEST_BUDGET if self.yahoo_request_budget is None else self.yahoo_request_budget
        return self.yahoo_requests >= budget

    def _yahoo_request(self, ticker: str, expiry_ts: int | None) -> Any:
        if self._yahoo_limited:
            return None   # the rest of the limited ticker: no request, its capture stays incomplete
        if self._yahoo_last is not None:
            wait = YAHOO_MIN_REQUEST_INTERVAL_SECONDS - (self._monotonic() - self._yahoo_last)
            if wait > 0:
                self._sleep(wait)
        self._yahoo_last = self._monotonic()
        self.yahoo_requests += 1
        page = self._yahoo.get_options(ticker, expiry_ts)
        if getattr(self._yahoo, "last_status", None) == 429:
            self._yahoo_limit_seen(f"chain request for {ticker}")
            return None
        return page

    def get_options(self, ticker: str, expiry_ts: int | None = None) -> Any:
        if expiry_ts is not None:
            if self._active is self._yahoo and self._yahoo is not None:
                return self._yahoo_request(ticker, expiry_ts)
            return self._active.get_options(ticker, expiry_ts)
        if ticker in _options.EQUITY_TICKERS:
            self._active = self.schwab
            self.provider_by_ticker[ticker] = PROVIDER
            return self.schwab.get_options(ticker)
        self.provider_by_ticker[ticker] = "yahoo"
        if self._yahoo_limited:
            # The next name after a 429: the run ends here, nothing is sent.
            raise _options.OptionsSourceStopped("yahoo", 429, "rate limited")
        if self._yahoo is None:
            self._yahoo = _options.YahooOptionsClient()
            if not self._yahoo.is_available and getattr(self._yahoo, "init_status", None) == 429:
                # Refused at the crumb handshake, the likeliest place to meet Yahoo's block.
                self._yahoo_limit_seen("crumb handshake")
        if not self._yahoo.is_available:
            self._active = self.schwab   # nothing to page through; the ticker is a failed fetch
            return None
        self._active = self._yahoo
        return self._yahoo_request(ticker, None)
