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
# 2. That session's price is its completed close when one is on record
#    (:func:`session_closes`), else the ``options_daily_signals`` row dated
#    that same session (an intraday capture; each reader's own filtered
#    query, labelled ``DAILY_SIGNAL_SPOT``), else unavailable.
#
# :func:`session_closes` is deliberately the cheap, strict subset of
# ``store.observations.read_completed_closes_on_basis``. It reads no split
# book (that read walks every chunk of ``raw_series``: 30-50 ms a ticker on
# griddb, and the trust cycle prices up to ~150,000 ticker-dates). Instead:
# a label needs a TIINGO vintage (as traded by definition, the #1550
# known-basis rule), and every completed vintage of the label, TIINGO or
# yfinance, must agree with it as stored. A Yahoo vintage that was divided
# by a later split therefore refuses the label; it is never rebased here.
# The value is the label's own as-traded close: right against a strike or
# another price of the same day. A return across a split is not corrected
# here, as it was not before.

SESSION_MAX_GAP_DAYS = 4
COMPLETED_CLOSE = "completed_close"        # TIINGO close, pulled after the session closed
DAILY_SIGNAL_SPOT = "daily_signal_spot"    # that session's own intraday options capture


def session_on_or_before(day: date, *, max_gap_days: int = SESSION_MAX_GAP_DAYS) -> Optional[date]:
    """The NYSE session a calendar date names: the latest on or before it.

    ``None`` when none falls within ``max_gap_days``. Calendar only: it does
    not say whether the session has closed (:func:`session_has_closed`).
    """
    from ingestion.market_calendar import is_market_open

    for back in range(max_gap_days + 1):
        candidate = day - timedelta(days=back)
        if is_market_open(candidate):
            return candidate
    return None


def session_has_closed(session: date, as_of_ts: Optional[datetime] = None) -> bool:
    """Whether ``session``'s close was complete (17:00 New York) by ``as_of_ts`` (default now)."""
    edge = us_listed_close_boundary(session)
    return edge is not None and edge <= (as_of_ts or datetime.now(timezone.utc))


def closed_session_on_or_before(
    day: date, as_of_ts: Optional[datetime] = None, *, max_gap_days: int = SESSION_MAX_GAP_DAYS,
) -> Optional[date]:
    """The latest session on or before ``day`` that had closed by ``as_of_ts`` (default now).

    For "the last close known by then" readers: a date whose own session is
    still open names the session before it. Never more than ``max_gap_days``
    before ``day``; ``None`` otherwise.
    """
    for back in range(max_gap_days + 1):
        candidate = day - timedelta(days=back)
        if session_has_closed(candidate, as_of_ts):
            return candidate
    return None


def session_closes(
    conn, ticker: str, *, start: date, end: date, as_of_ts: Optional[datetime] = None,
) -> dict[date, float]:
    """Completed as-traded closes of ``YF:{ticker}:close`` per session in ``[start, end]``.

    Only labels that pass the rule in the section comment above; a session
    with no such close is absent, never filled from another day. Two bounded
    reads through ``store.observations.read_completed_closes``; a failed read
    raises.
    """
    from store.observations import COMPLETED_CLOSE_REL_TOLERANCE, read_completed_closes

    known_at = as_of_ts or datetime.now(timezone.utc)
    series_id = f"YF:{ticker}:close"
    anchored = read_completed_closes(
        conn, series_id, start=start, end=end, boundary=us_listed_close_boundary,
        source="TIINGO", as_of_ts=known_at,
    )
    if not anchored:
        return {}
    yahoo = read_completed_closes(
        conn, series_id, start=start, end=end, boundary=us_listed_close_boundary,
        source="yfinance", as_of_ts=known_at,
    )
    out: dict[date, float] = {}
    for session, close in anchored.items():
        if close.ambiguous:
            continue
        value = close.latest.value
        other = yahoo.get(session)
        if other is not None and any(
            abs(v - value) / value > COMPLETED_CLOSE_REL_TOLERANCE for _pulled, v in other.vintages
        ):
            continue
        out[session] = value
    return out


def session_close(
    conn, ticker: str, session: date, *, as_of_ts: Optional[datetime] = None,
) -> Optional[float]:
    """``session``'s completed as-traded close, or ``None`` (:func:`session_closes`)."""
    return session_closes(conn, ticker, start=session, end=session, as_of_ts=as_of_ts).get(session)
