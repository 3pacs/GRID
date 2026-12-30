"""Read-only raw-close accessor for the provisional signal evaluation.

Resolved features are deliberately excluded: a feature name and its resolved
row do not prove whether the value came from ``close`` or ``adj_close``.
Only the exact yfinance raw-series field can establish the requested basis.
No network/provider call occurs here.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from math import isfinite
from typing import Optional
from zoneinfo import ZoneInfo

from evaluation.realized_outcomes import yf_symbol
from evaluation.signal_outcomes import SPLIT_REBASED_CLOSE
from evaluation.signal_outcomes import AmbiguousPriceError as _EvaluationAmbiguous
from evaluation.signal_outcomes import UncorroboratedBasisError as _EvaluationUncorroborated
from evaluation.signal_outcomes import UnsupportedInstrumentError as _EvaluationUnsupported
from evaluation.signal_outcomes import UnverifiedCutoverError as _EvaluationUnverifiedCutover

class UnsupportedInstrumentError(_EvaluationUnsupported):
    """The raw-close source or instrument cannot be established."""


class AmbiguousPriceError(_EvaluationAmbiguous, UnsupportedInstrumentError):
    """More than one distinct raw-close value exists for the selected date."""


class UncorroboratedBasisError(_EvaluationUncorroborated, AmbiguousPriceError):
    """No vintage of the selected date has a split basis that can be established."""


class UnverifiedCutoverError(_EvaluationUnverifiedCutover, UnsupportedInstrumentError):
    """No verified raw-close ingestion cutover was supplied to this accessor."""


# fill_missing_features.py maps exactly these tickers to a 24/7 crypto series
# (BTC-USD, ETH-USD, SOL-USD, TAO-USD) via the same YF:{ticker}:{field} shape
# this accessor reads. Crypto trades continuously; this accessor's exact-date
# bar matching and after-16:00-America/New_York rollover are an equity/ETF
# NYSE-session policy, not the exchange-session policy a 24/7 instrument
# actually has. Refuse the instrument class outright rather than silently
# apply the wrong session policy to it. Case-insensitive: a lowercase ticker
# (e.g. "btc-usd") is the same instrument and must be refused identically.
_CRYPTO_TICKER_PATTERN = re.compile(r"^[A-Z0-9]{2,10}-USD$", re.IGNORECASE)


@dataclass(frozen=True)
class PricePoint:
    obs_date: date
    value: float
    source_ref: str
    basis: str = "raw_close"
    # Share basis of ``value`` when ``basis`` is ``SPLIT_REBASED_CLOSE``.
    basis_date: Optional[date] = None

    @property
    def price(self) -> float:
        return self.value

    @property
    def bar_date(self) -> date:
        return self.obs_date


def _bar_date(value) -> date:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("naive bar timestamp")
        return value.astimezone(ZoneInfo("America/New_York")).date()
    if isinstance(value, date):
        return value
    raise TypeError(f"unsupported bar date type: {type(value).__name__}")


class PITPriceAccessor:
    """Select only a successful, exactly named raw-close bar visible by cutoff.

The series convention is verified in ``ingestion/yfinance_pull.py``. A
source-catalog match and exact raw_series series_id are required. The query
uses no feature_registry/resolved_series join because those tables cannot
prove the close field after multiple raw fields merge into one feature.
"""

    def __init__(self, engine, *, verified_raw_close_since: Optional[datetime] = None) -> None:
        self._engine = engine
        self._verified_raw_close_since = verified_raw_close_since

    def __call__(self, instrument: str, as_of: date) -> Optional[PricePoint]:
        from sqlalchemy import text

        # Current ingestion code passes auto_adjust=False, but historical raw
        # rows have no per-row basis/version field. A code commit timestamp is
        # not proof of when that code began producing rows. The manual CLI
        # supplies no cutover, so it refuses ambiguous legacy price history.
        verified_since = self._verified_raw_close_since
        if verified_since is None or verified_since.tzinfo is None or verified_since.utcoffset() is None:
            raise UnverifiedCutoverError("raw-close ingestion cutover is unverified")
        if not instrument or not instrument.isascii() or not all(
            c.isalnum() or c in ".-^" for c in instrument
        ):
            raise UnsupportedInstrumentError("invalid instrument identifier")
        if _CRYPTO_TICKER_PATTERN.match(instrument):
            raise UnsupportedInstrumentError(
                "crypto/24-7 instrument refused: NYSE-session exact-date bar "
                "matching does not apply to this instrument class"
            )
        if isinstance(as_of, datetime) or not isinstance(as_of, date):
            raise TypeError("as_of must be a DATE")
        series_id = f"YF:{instrument}:close"
        # End-of-day cutoff is an explicitly provisional availability rule.
        # pull_timestamp, not obs_date, establishes that a raw observation
        # was present by the evaluation date. It cannot establish a market
        # publication timestamp before the provider pull.
        cutoff = datetime.combine(as_of, time.max, ZoneInfo("America/New_York")).astimezone(timezone.utc)
        # `raw_series`'s only uniqueness constraint is on (series_id,
        # source_id, obs_date, pull_timestamp) — pull_timestamp is part of
        # the key, so a second writer under the same series_id/source_id
        # (e.g. an adjusted-close puller sharing the "yfinance" source row)
        # can insert a second, differently-valued row for the same obs_date
        # at a later pull_timestamp. Historical YF:{ticker}:close rows are
        # confirmed contaminated this way (see PRICE_SERIES_CONTRACT.md). Do
        # not just take "latest pull wins" (ORDER BY ... LIMIT 1) — compute
        # the distinct-value count for the selected date in the same query
        # and refuse if it is ambiguous, rather than picking one silently.
        sql = text("""
            WITH candidate AS (
                SELECT r.obs_date
                  FROM raw_series r
                  JOIN source_catalog s ON s.id = r.source_id
                 WHERE LOWER(s.name) = 'yfinance'
                   AND r.series_id = :series_id
                   AND r.pull_status = 'SUCCESS'
                   AND r.obs_date <= :as_of
                   AND r.pull_timestamp >= :verified_since
                   AND r.pull_timestamp <= :cutoff
                 ORDER BY r.obs_date DESC
                 LIMIT 1
            ),
            window_rows AS (
                SELECT r.value, r.series_id, r.pull_timestamp
                  FROM raw_series r
                  JOIN source_catalog s ON s.id = r.source_id
                  JOIN candidate c ON r.obs_date = c.obs_date
                 WHERE LOWER(s.name) = 'yfinance'
                   AND r.series_id = :series_id
                   AND r.pull_status = 'SUCCESS'
                   AND r.pull_timestamp >= :verified_since
                   AND r.pull_timestamp <= :cutoff
            )
            SELECT c.obs_date,
                   (SELECT w.value FROM window_rows w ORDER BY w.pull_timestamp DESC LIMIT 1),
                   (SELECT w.series_id FROM window_rows w ORDER BY w.pull_timestamp DESC LIMIT 1),
                   (SELECT w.pull_timestamp FROM window_rows w ORDER BY w.pull_timestamp DESC LIMIT 1),
                   (SELECT COUNT(DISTINCT w.value) FROM window_rows w)
              FROM candidate c
        """)
        with self._engine.connect() as conn:
            row = conn.execute(sql, {"series_id": series_id, "as_of": as_of, "verified_since": verified_since, "cutoff": cutoff}).fetchone()
        if row is None:
            return None
        obs_date, value, actual_series, pulled_at, distinct_value_count = row
        if actual_series != series_id:
            raise UnsupportedInstrumentError("raw series identity mismatch")
        if not isinstance(pulled_at, datetime) or pulled_at.tzinfo is None or pulled_at.utcoffset() is None or pulled_at < verified_since or pulled_at > cutoff:
            raise UnsupportedInstrumentError("raw pull timestamp is not verifiable")
        if distinct_value_count is None or distinct_value_count > 1:
            raise AmbiguousPriceError(
                f"multiple distinct raw-close values for {series_id} on {obs_date}; "
                "refusing rather than choosing one"
            )
        value = float(value)
        if not isfinite(value) or value <= 0:
            raise UnsupportedInstrumentError("raw close is not a positive finite price")
        return PricePoint(_bar_date(obs_date), value, f"yfinance:{series_id}")


# ── Completed-close accessor (replay + forward scoring) ─────────────────────
#
# PITPriceAccessor refuses every row until someone supplies a verified
# raw-close cutover, and its distinct-value check counts intraday pulls of
# the same label (12 different SPY values on 2026-04-15 alone), so it can
# never price history. This accessor reads through
# ``store.observations.read_completed_closes``: only captures pulled after
# the session closed count (yfinance and TIINGO raw closes), and a label
# whose completed vintages disagree -- across pulls or across the two
# sources, e.g. an adjusted-close writer sharing the series id -- is refused.
#
# Split basis. TIINGO's ``close`` is as traded; Yahoo's is split-adjusted as
# of its pull. Comparing them raw makes every label before a split look
# ambiguous (NVDA 2024-06-07: TIINGO 1208.88, yfinance pulled 2026-03-29
# 120.888) and lets a TIINGO-only history price an entry before a split
# against an exit after it (-89 % for a +9 % move). So each source is read
# separately (a pooled read loses each vintage's source), every vintage is
# rebased with ``store.observations.price_in_basis`` onto ONE share basis --
# the America/New_York date of ``evaluated_at``, using the splits GRID had
# recorded by ``evaluated_at`` -- and only then checked for agreement. Every
# PricePoint is that close in that basis (``SPLIT_REBASED_CLOSE``): splits
# only, never dividends. A label with no split between it and the basis date
# is its as-traded close, unchanged. A Yahoo vintage carrying a split GRID
# had not recorded still disagrees and is refused, never guessed.
#
# Known basis. Agreement only protects a label with two vintages. A label is
# priced only when at least one of its vintages is a TIINGO close
# (``_basis_established``): TIINGO's ``close`` is as traded by definition.
# A yfinance close is split-adjusted as of its pull, and whether Yahoo had
# already divided a close by a split it knew of -- even on the label's own
# evening, before a next-session split GRID had not recorded yet -- is the
# vendor's convention, which nothing here proves. The split ledger cannot
# prove no split was pending either: it stores only non-unit factors, so
# "no row" means "none recorded", not "checked, none", and TIINGO only writes
# split rows from pulls since 2026-11-05 (26bdbc30). So a yfinance vintage is
# rebased and must agree with the TIINGO vintage, but it never prices a label
# by itself; a label with no TIINGO close is refused
# (``UncorroboratedBasisError``, reason ``split_basis_uncorroborated``).
# Codex HOLDs on #1550: a lone 1208.88 pulled Sun 21:00 ET before NVDA's
# Monday split read as already divided (its UTC date is the ex-date), -89 %;
# a lone 120.888 pulled Fri 22:00 ET, already divided for a Monday split
# recorded later, read as as traded.

_US_TICKER_PATTERN = re.compile(r"^[A-Z][A-Z0-9]{0,5}(-[A-Z]{1,3})?$")  # trust_scorer._YF_SYMBOL_RE


# One hour after the latest regular NYSE close (16:00 ET; early closes are
# earlier). Measured on griddb 2026-11-06: single-stock closes exist only as
# TIINGO EOD pulls at ~17:30-19:30 ET on the session day (yfinance does not
# pull them), so the contract's next-NY-midnight boundary would refuse every
# single-stock close ever stored. A later vintage that disagrees still makes
# the label ambiguous.
US_CLOSE_COMPLETE_AFTER = time(17, 0)
COMPLETED_CLOSE_SOURCES: tuple[str, ...] = ("yfinance", "TIINGO")


def us_listed_close_boundary(obs_date: date) -> Optional[datetime]:
    """UTC instant after which a US-listed daily close for ``obs_date`` is complete.

    17:00 America/New_York on the session day (DST-aware), only for NYSE
    sessions; ``None`` otherwise.
    """
    from ingestion.market_calendar import is_market_open

    if not is_market_open(obs_date):
        return None
    return datetime.combine(obs_date, US_CLOSE_COMPLETE_AFTER,
                            ZoneInfo("America/New_York")).astimezone(timezone.utc)


def _basis_established(source: str) -> bool:
    """Whether a completed-close vintage's split basis is known without the vendor's convention.

    Only a TIINGO ``close`` (as traded); see the "Known basis" section comment above.
    """
    return source.lower() == "tiingo"


class CompletedCloseAccessor:
    """``(instrument, as_of) -> PricePoint | None`` over completed yfinance/TIINGO closes.

    Each instrument is loaded once -- one bounded close read per source over
    ``[start, evaluated_at]`` plus one split-book read, all as known at
    ``evaluated_at`` -- and cached; call :meth:`evict` when an instrument is
    finished to bound memory. ``reads`` counts instrument loads. Prices are on
    the share basis of ``basis_date`` (``evaluated_at``'s New York date); see
    the section comment above. A failed read raises and caches nothing.
    """

    def __init__(self, conn, *, start: date, evaluated_at: datetime) -> None:
        if evaluated_at.tzinfo is None or evaluated_at.utcoffset() is None:
            raise ValueError("evaluated_at must be timezone-aware")
        self._conn = conn
        self._start = start
        self._evaluated_at = evaluated_at
        self.basis_date: date = evaluated_at.astimezone(ZoneInfo("America/New_York")).date()
        self._cache: dict[str, tuple[list[date], list[float], list[bool], list[bool]]] = {}
        self.reads = 0

    def _load(self, instrument: str) -> tuple[list[date], list[float], list[bool], list[bool]]:
        from store.observations import (
            COMPLETED_CLOSE_REL_TOLERANCE,
            price_in_basis,
            read_completed_closes,
            read_splits,
        )

        # Same symbol namespace as the closes (``YF:{instrument}:split_factor``).
        # No try/except: an unreadable split book must not price on an unknown basis.
        splits = read_splits(self._conn, instrument, as_of_ts=self._evaluated_at)
        rebased: dict[date, list[tuple[datetime, float, bool]]] = {}
        for src in COMPLETED_CLOSE_SOURCES:
            closes = read_completed_closes(
                self._conn, f"YF:{instrument}:close",
                start=self._start, end=self.basis_date,
                boundary=us_listed_close_boundary, source=src,
                as_of_ts=self._evaluated_at,
            )
            # ``closes[d].ambiguous`` is ignored on purpose: one source's
            # vintages can straddle a split (yfinance pulled before and after
            # it). Agreement is judged below, on the rebased values.
            for d, cc in closes.items():
                for pulled, value in cc.vintages:
                    rebased.setdefault(d, []).append((pulled, price_in_basis(
                        value, d, basis_date=self.basis_date, splits=splits,
                        source=src, pull_timestamp=pulled,
                    ), _basis_established(src)))
        self.reads += 1
        dates = sorted(rebased)
        values: list[float] = []
        ambiguous: list[bool] = []
        uncorroborated: list[bool] = []
        for d in dates:
            vintages = sorted(rebased[d], key=lambda tv: tv[0])
            lo = min(v for _, v, _ in vintages)
            hi = max(v for _, v, _ in vintages)
            known = [v for _, v, ok in vintages if ok]
            values.append(known[-1] if known else vintages[-1][1])   # newest vintage of known basis
            ambiguous.append((hi - lo) / lo > COMPLETED_CLOSE_REL_TOLERANCE)
            uncorroborated.append(not known)
        return dates, values, ambiguous, uncorroborated

    def evict(self, instrument: str) -> None:
        self._cache.pop(instrument, None)

    def __call__(self, instrument: str, as_of: date) -> Optional[PricePoint]:
        from bisect import bisect_right

        if not instrument or _CRYPTO_TICKER_PATTERN.match(instrument) or not _US_TICKER_PATTERN.match(instrument):
            raise UnsupportedInstrumentError(f"not a US-listed ticker: {instrument!r}")
        if isinstance(as_of, datetime) or not isinstance(as_of, date):
            raise TypeError("as_of must be a DATE")
        if instrument not in self._cache:
            self._cache[instrument] = self._load(instrument)
        dates, values, ambiguous, uncorroborated = self._cache[instrument]
        i = bisect_right(dates, as_of) - 1
        if i < 0:
            return None
        if uncorroborated[i]:
            raise UncorroboratedBasisError(
                f"no completed YF:{instrument}:close vintage of {dates[i]} has an established "
                f"split basis (no TIINGO close; a yfinance close only corroborates)"
            )
        if ambiguous[i]:
            raise AmbiguousPriceError(
                f"completed YF:{instrument}:close vintages disagree on {dates[i]} "
                f"after rebasing to the {self.basis_date} share basis"
            )
        return PricePoint(
            dates[i], values[i],
            f"completed:YF:{instrument}:close (split basis {self.basis_date.isoformat()})",
            basis=SPLIT_REBASED_CLOSE, basis_date=self.basis_date,
        )


# ── One session's close, for readers that settle or score on a date ─────────
#
# Eight older readers (``trading/options_tracker.py`` ``_get_price_at_date``
# and ``_settlement_spot``; ``intelligence/trust_scorer.py``
# ``_get_price_near_date``; ``thesis_tracker.py`` ``_get_spy_price_near``;
# ``earnings_intel.py`` ``_get_price_near``; ``pattern_engine.py``
# ``_get_price_after``; ``event_sequence.py`` ``_get_price_series``;
# ``forensics.py`` ``_get_price_moves``) priced "the close on day D" with the
# newest ``options_daily_signals`` row dated on or before D. Nothing checked
# that the row was D's own, so a ticker with no readable row for D (its day
# hidden from these readers by ``store.options_provenance``, or simply not
# captured) was priced at an earlier day's intraday spot, ahead of any real
# close. Measured read-only on griddb 2026-12-09: of 42,761 CORRECT/WRONG
# verdicts the trust scorer stored from 2026-11-23, 26,344 were priced that
# way on the evaluation leg (16,945 of them on a hidden ticker-day).
#
# Six of the eight now share the rule below. ``_get_price_at_date`` does not:
# a recommendation settles on the expiry session's settled close
# (``evaluation.realized_outcomes.expiry_close``, #1583), and that reader is
# only its labelled fallback after the grace. ``_get_spy_price_near`` does
# not either: ``intelligence/thesis_tracker.py`` is hash-frozen
# (``.github/workflows/oct25-native-compatibility.yml``), so it keeps the old
# statement; its scoring is held by ``THESIS_SCORING_HELD``.
#
# The rule:
#
# 1. A date names one NYSE session: the latest session on or before it, at
#    most ``SESSION_MAX_GAP_DAYS`` back (a weekend plus a holiday). No older
#    session ever stands in for it.
#    A 24/7 pair (``BTC-USD``; ``BTC``, ``ETH`` and ``SOL`` name theirs, as in
#    ``evaluation.realized_outcomes``) has its own calendar: every UTC day is
#    a session and closes when that day ends. It is never priced on a New York
#    session, nor a stock on a UTC day.
# 2. :func:`session_close` says what is on record for that session:
#    ``completed`` with a value, or ``missing``, ``conflict`` or
#    ``basis_unknown`` with none. A grade, a settlement or a return uses
#    completed closes only. A price that is on record but refused is never
#    replaced by another one: no older raw row, no live fetch, no intraday
#    capture. Only ``missing`` may show that session's own
#    ``options_daily_signals`` row, and only where the output says it is one
#    (``DAILY_SIGNAL_SPOT``; today only ``forensics.py``).
# 3. A return or a series puts its prices on one share basis with the
#    recorded splits (:func:`recorded_splits`, :func:`in_basis_of`). Splits
#    recorded for something that cannot split leave it without a price.
#
# :func:`session_close_states` is the as-traded, cheap counterpart of
# ``store.observations.read_completed_closes_on_basis``: it reads no split
# book, because the trust cycle prices up to ~150,000 ticker-dates. A label
# needs a TIINGO vintage (as traded by definition, the #1550 known-basis
# rule; a Yahoo close is enough for what cannot split: 24/7 pairs, indices and
# the like; the stored-grade repair, ``scripts/regrade_stale_price_signals.py``,
# has no such exception and wants a TIINGO close), and every completed
# vintage of the label, TIINGO or yfinance, must agree with it as stored. A
# Yahoo vintage that was divided by a later split is a ``conflict``; it is
# never rebased here.

SESSION_MAX_GAP_DAYS = 4
COMPLETED_CLOSE = "completed_close"        # TIINGO close, pulled after the session closed
DAILY_SIGNAL_SPOT = "daily_signal_spot"    # that session's own intraday options capture, not a close

CLOSE_COMPLETED = "completed"              # the one status with a value
CLOSE_MISSING = "missing"                  # nothing captured after the session closed and known by then
CLOSE_CONFLICT = "conflict"                # the captures of that close disagree
CLOSE_BASIS_UNKNOWN = "basis_unknown"      # Yahoo only: whether it was divided by a split can't be told


@dataclass(frozen=True)
class SessionClose:
    """What is on record for one session's close. ``value`` is ``None`` unless ``completed``."""

    session: date
    status: str
    value: Optional[float] = None


def close_symbol(ticker: str) -> str:
    """The symbol in ``ticker``'s ``YF:{symbol}:close`` series (class shares use a dash)."""
    symbol = yf_symbol((ticker or "").strip().upper())
    return symbol if symbol == "DX-Y.NYB" else symbol.replace(".", "-")


def trades_every_day(ticker: Optional[str]) -> bool:
    """Whether ``ticker`` names a 24/7 pair, whose sessions are UTC days."""
    return ticker is not None and _CRYPTO_TICKER_PATTERN.match(close_symbol(ticker)) is not None


def _utc_day_boundary(obs_date: date) -> datetime:
    return datetime.combine(obs_date + timedelta(days=1), time.min, timezone.utc)


def session_on_or_before(
    day: date, *, max_gap_days: int = SESSION_MAX_GAP_DAYS, ticker: Optional[str] = None,
) -> Optional[date]:
    """The session a calendar date names: the latest on or before it.

    New York's calendar; ``day`` itself when ``ticker`` is a 24/7 pair.

    ``None`` when none falls within ``max_gap_days``. Calendar only: it does
    not say whether the session has closed (:func:`session_has_closed`).
    """
    from ingestion.market_calendar import is_market_open

    if trades_every_day(ticker):
        return day
    for back in range(max_gap_days + 1):
        candidate = day - timedelta(days=back)
        if is_market_open(candidate):
            return candidate
    return None


def session_has_closed(
    session: date, as_of_ts: Optional[datetime] = None, *, ticker: Optional[str] = None,
) -> bool:
    """Whether ``session``'s close was complete by ``as_of_ts`` (default now).

    17:00 New York; the end of the UTC day when ``ticker`` is a 24/7 pair.
    """
    edge = _utc_day_boundary(session) if trades_every_day(ticker) else us_listed_close_boundary(session)
    return edge is not None and edge <= (as_of_ts or datetime.now(timezone.utc))


def closed_session_on_or_before(
    day: date, as_of_ts: Optional[datetime] = None, *, max_gap_days: int = SESSION_MAX_GAP_DAYS,
    ticker: Optional[str] = None,
) -> Optional[date]:
    """The latest session on or before ``day`` that had closed by ``as_of_ts`` (default now).

    For "the last close known by then" readers: a date whose own session is
    still open names the session before it. Not for the end of a graded
    window: that is :func:`session_on_or_before`, and it waits for its close. Never more than ``max_gap_days``
    before ``day``; ``None`` otherwise. ``ticker`` picks the calendar
    (:func:`trades_every_day`); without it, New York's.
    """
    for back in range(max_gap_days + 1):
        candidate = day - timedelta(days=back)
        if session_has_closed(candidate, as_of_ts, ticker=ticker):
            return candidate
    return None


def session_close_states(
    conn, ticker: str, *, start: date, end: date, as_of_ts: Optional[datetime] = None,
) -> dict[date, SessionClose]:
    """What is on record for each session's close in ``[start, end]``, as known at ``as_of_ts``.

    The rule is in the section comment above; a completed close is as traded
    that day. A session that is not in the answer is ``missing``. Two bounded
    reads through ``store.observations.read_completed_closes``, which drops
    captures taken before the close, received after ``as_of_ts``, or not a
    positive finite number; a failed read raises.
    """
    from store.observations import COMPLETED_CLOSE_REL_TOLERANCE, cannot_split, read_completed_closes

    symbol = close_symbol(ticker)
    boundary = _utc_day_boundary if trades_every_day(ticker) else us_listed_close_boundary
    known_at = as_of_ts or datetime.now(timezone.utc)
    tiingo, yahoo = (
        read_completed_closes(conn, f"YF:{symbol}:close", start=start, end=end,
                              boundary=boundary, source=source, as_of_ts=known_at)
        for source in ("TIINGO", "yfinance")
    )
    out: dict[date, SessionClose] = {}
    for session in sorted(set(tiingo) | set(yahoo)):
        anchor = tiingo.get(session) or (yahoo[session] if cannot_split(symbol) else None)
        if anchor is None:
            out[session] = SessionClose(session, CLOSE_BASIS_UNKNOWN)
            continue
        value = anchor.latest.value
        captures = [v for closes in (tiingo, yahoo) if session in closes for _pulled, v in closes[session].vintages]
        if (max(captures) - min(captures)) / min(captures) > COMPLETED_CLOSE_REL_TOLERANCE:
            out[session] = SessionClose(session, CLOSE_CONFLICT)
        else:
            out[session] = SessionClose(session, CLOSE_COMPLETED, value)
    return out


def session_closes(
    conn, ticker: str, *, start: date, end: date, as_of_ts: Optional[datetime] = None,
) -> dict[date, float]:
    """The completed closes of :func:`session_close_states`, as traded; no other session appears."""
    states = session_close_states(conn, ticker, start=start, end=end, as_of_ts=as_of_ts)
    return {day: close.value for day, close in states.items() if close.value is not None}


def session_close(
    conn, ticker: str, session: date, *, as_of_ts: Optional[datetime] = None,
) -> SessionClose:
    """What is on record for ``session``'s close (:func:`session_close_states`)."""
    states = session_close_states(conn, ticker, start=session, end=session, as_of_ts=as_of_ts)
    return states.get(session) or SessionClose(session, CLOSE_MISSING)


def recorded_splits(
    conn, ticker: str, *, start: date, end: date, as_of_ts: Optional[datetime] = None,
) -> Optional[list]:
    """Splits of ``ticker`` effective in ``[start, end]`` and recorded by ``as_of_ts``.

    ``None`` when one is recorded for something that cannot split: its share
    basis is then unknown, so nothing may be compared across those days.
    """
    from store.observations import cannot_split, read_splits

    symbol = close_symbol(ticker)
    splits = read_splits(conn, symbol, start=start, end=end, as_of_ts=as_of_ts or datetime.now(timezone.utc))
    return None if splits and cannot_split(symbol) else splits


def in_basis_of(price: float, day: date, basis_day: date, splits: list) -> float:
    """An as-traded ``price`` of ``day``, in the shares that traded on ``basis_day``."""
    from store.observations import price_in_basis

    return price_in_basis(price, day, basis_date=basis_day, splits=splits)
