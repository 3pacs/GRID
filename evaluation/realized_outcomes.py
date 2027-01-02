"""Realized outcomes of Oracle predictions: the one home of the grading rule.

A prediction's **Realized outcome** (GLOSSARY.md) is a **Verdict** (hit /
partial / miss), **Pending**, **Held** or **No data** with a reason. This
module owns the rule that decides it -- which **Settled close** counts at the
grading instant, the return from entry on the entry's split basis, the
thresholds -- and the only write that turns a pending prediction into a
Verdict or No data.

Interface (three calls; everything else is implementation):

* :func:`realize` -- pure: one prediction, one :class:`SettledMarket`, one
  grading instant. Never raises on data; it returns Pending, Held or No data.
* :func:`grade_due_predictions` -- the live grader. Walks pending predictions
  past expiry in ``(expiry, id)`` keyset chunks, one transaction per chunk,
  and writes each Verdict / No data through a guarded ``WHERE verdict =
  'pending' RETURNING id`` update. It takes no rule: it always grades under
  :data:`LIVE_RULE`. Switching the live rule is changing that constant.
* :func:`rescore_predictions` -- a **Rescore** under a named rule, appended
  to ``oracle_prediction_rescores``; ``oracle_predictions`` is never written.
  A dry run is READ ONLY.

Seam: :class:`SettledMarket` (settled closes + the split book), with two
adapters -- :class:`PostgresSettledMarket` over ``store.observations`` and
:class:`InMemorySettledMarket` over plain dicts. An adapter may return too
much, never too little: this module re-checks settledness (17:00
America/New_York on the session date; crypto: the end of the UTC day),
receipt at or before the grading instant, nothing dated after the expiry,
and positive finite values.

Direction is read, never rewritten: BULLISH is graded as a CALL, BEARISH as
a PUT, and anything else (NEUTRAL, NONE, pending_analysis, ...) is No data
"direction not gradeable". The stored ``direction`` column is never updated.
"""

from __future__ import annotations

import json
import math
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Protocol
from zoneinfo import ZoneInfo

from loguru import logger as log
from sqlalchemy import bindparam, inspect, text
from sqlalchemy.engine import Engine

from ingestion.market_calendar import is_market_open, market_close_time
from oracle.dedup_index import MEASUREMENT_ONLY_POLICIES
from oracle.entry_price_policy import NULL_WRITE_POLICY, entry_price_score_note
from store.observations import SplitEvent, cannot_split, price_in_basis

__all__ = [
    "CloseVintage",
    "GRADEABLE_DIRECTIONS",
    "GRADEABLE_DIRECTION_SQL",
    "LIVE_RULE",
    "LONG_DIRECTION_SQL",
    "GradingRule",
    "GradingRun",
    "HISTORICAL_RULE_VERSIONS",
    "GradedPrediction",
    "InMemorySettledMarket",
    "NOTE_DIRECTION_NOT_GRADEABLE",
    "NOTE_NO_PRICE",
    "NOTE_NO_SESSION",
    "NO_DATA_TAG_OPEN",
    "PathClose",
    "PostgresSettledMarket",
    "Prediction",
    "RULES",
    "RealizedOutcome",
    "RescoreRun",
    "SettledMarket",
    "SplitEvent",
    "V2_1",
    "V3",
    "close_in_entry_basis",
    "close_series_id",
    "expiry_session_date",
    "grade_due_predictions",
    "graded_side",
    "no_data_note",
    "realize",
    "rescore_predictions",
    "session_close_utc",
    "session_settled_utc",
    "settled_closes",
    "settled_path",
    "ExpiryClose",
    "expiry_close",
    "verdict_for",
    "yf_symbol",
]

# ── Calendar ────────────────────────────────────────────────────────────────

_NY = ZoneInfo("America/New_York")
_SETTLED_NY = time(17, 0)

# Ticker -> the yfinance-style symbol of its ``YF:{symbol}:close`` series.
_YF_SYMBOLS: Mapping[str, str] = {
    "BTC": "BTC-USD",
    "ETH": "ETH-USD",
    "SOL": "SOL-USD",
    "DXY": "DX-Y.NYB",
    "BRK-B": "BRK-B",
}
_CRYPTO_SYMBOLS = frozenset({"BTC-USD", "ETH-USD", "SOL-USD"})


def yf_symbol(ticker: str) -> str:
    """The symbol of ``ticker``'s ``YF:*`` raw series."""
    return _YF_SYMBOLS.get(ticker, ticker)


def close_series_id(ticker: str) -> str:
    """The raw (unadjusted) close series for ``ticker``. Never ``adj_close``."""
    return f"YF:{yf_symbol(ticker)}:close"


def is_crypto(ticker: str) -> bool:
    return yf_symbol(ticker) in _CRYPTO_SYMBOLS


def is_trading_day(ticker: str, d: date) -> bool:
    return True if is_crypto(ticker) else is_market_open(d)


def expiry_session_date(ticker: str, expiry: date, *, lookback_days: int = 7) -> date | None:
    """The **Session** whose close is the price at ``expiry`` (never after it).

    A trading-day expiry is its own session; a weekend or NYSE-holiday expiry
    is the last session BEFORE it, within ``lookback_days`` (a longer gap is
    missing data, not a holiday).
    """
    for back in range(lookback_days + 1):
        d = expiry - timedelta(days=back)
        if is_trading_day(ticker, d):
            return d
    return None


def session_close_utc(ticker: str, d: date) -> datetime:
    """The cash-equity session close, including half-days; crypto: UTC day end."""
    if is_crypto(ticker):
        return datetime.combine(d + timedelta(days=1), time.min, timezone.utc)
    return datetime.combine(d, market_close_time(d), _NY).astimezone(timezone.utc)


def session_settled_utc(ticker: str, d: date) -> datetime:
    """Earliest receipt instant at which a vintage of ``d``'s close is settled."""
    if is_crypto(ticker):
        return session_close_utc(ticker, d)
    return datetime.combine(d, _SETTLED_NY, _NY).astimezone(timezone.utc)


# ── Direction: read, never rewritten ────────────────────────────────────────

# Stored direction -> the side it is graded as. Anything not here is No data.
_GRADED_SIDE: Mapping[str, str] = {
    "CALL": "CALL",
    "PUT": "PUT",
    "BULLISH": "CALL",
    "BEARISH": "PUT",
}
GRADEABLE_DIRECTIONS: frozenset[str] = frozenset(_GRADED_SIDE)
LONG_DIRECTIONS: frozenset[str] = frozenset(d for d, s in _GRADED_SIDE.items() if s == "CALL")


def _sql_in_list(values: Iterable[str]) -> str:
    # Fixed module constants only (never caller input): uppercase letters.
    vals = sorted(values)
    if not all(v.isalpha() and v.isupper() for v in vals):
        raise ValueError("direction constants must be plain uppercase words")
    return "(" + ", ".join("'" + v + "'" for v in vals) + ")"


# SQL ``IN`` lists for readers that filter on gradeable / long directions in
# SQL, so they see exactly the rows this module grades (no row drops out).
GRADEABLE_DIRECTION_SQL = _sql_in_list(GRADEABLE_DIRECTIONS)
LONG_DIRECTION_SQL = _sql_in_list(LONG_DIRECTIONS)


def graded_side(direction: Any) -> str | None:
    """``CALL`` / ``PUT`` for a gradeable stored direction, else ``None``."""
    return _GRADED_SIDE.get(direction) if isinstance(direction, str) else None


# ── Rules as data ───────────────────────────────────────────────────────────

@dataclass(frozen=True)
class GradingRule:
    """One versioned grading rule.

    ``combine`` says how the sources' closes for one session become one
    Settled close:

    * ``first_source``: the first source in ``sources`` order that has a
      settled close (no blending, no agreement check).
    * ``tiingo_anchored``: every settled vintage of every source is put on
      the entry's split basis; they must agree within ``tolerance``; only a
      Tiingo close establishes the date (``_v3_anchor``), Yahoo corroborates.
    """

    version: str
    sources: tuple[str, ...]
    combine: str
    tolerance: float | None
    hit_fraction: float = 0.5
    default_expected_move_pct: float = 1.0
    session_lookback_days: int = 7


# oracle_expiry_close_v2_1 (this module; same rule data as v2). The live rule
# from #1537's deploy until PR 3 of the realized-outcome module is deployed
# (Anik decided on 2026-12-05: "Yes, build PR 3"). It stays in RULES: a Rescore can still run it,
# and Verdicts and No data notes written while it was live name it.
# What it reads and decides:
# * Prices come only from raw_series through store/observations.py: SUCCESS,
#   ``YF:{symbol}:close`` (raw, unadjusted -- the basis entry_price is taken
#   on), one source per price: TIINGO first, then yfinance, per date.
# * A close counts only once its session is settled (received at or after
#   17:00 New York on its date; crypto: the end of the UTC day). For each
#   source the latest vintage received by the grading instant is the one
#   read; an intraday capture is never a close.
# * Trading-day expiry: that day's close only. Non-trading expiry: the last
#   session BEFORE the expiry (7-day lookback); never the next one.
# * Nothing dated after the expiry is read.
# * Created at or after that session's close: No data NOTE_NO_SESSION.
# * A missing close stays Pending until ``grace_days`` after the session
#   settled, then No data NOTE_NO_PRICE.
#
# Why "v2_1" and not v2: oracle_expiry_close_v2 (live 2026-11-06 .. this
# module) read the same rule through ``read_window``. The closes here come
# through ``read_completed_closes`` (PostgresSettledMarket), which also refuses
# rows whose payload says ``capture_state`` != POLICY_ELIGIBLE or another
# ``price_basis``. The read-only production parity run (2026-12-01, 45 days,
# 4,389 graded predictions) found 3 verdicts that differ: KPTI after its
# 2026-11-11 Nasdaq suspension, hit -> No data. So the moved rule carries its
# own name. v2 stays a historical name only: verdict score_notes written before
# this module say ``oracle_expiry_close_v2``, and the frozen 2026-11 rescores in
# scripts/score_oracle_trades.py stamp it. It is not in RULES and cannot be
# re-run here (its reader is not this seam).
V2_1 = GradingRule(
    version="oracle_expiry_close_v2_1",
    sources=("TIINGO", "yfinance"),
    combine="first_source",
    tolerance=None,
)

# oracle_expiry_close_v3, the LIVE_RULE in PR 3 of the realized-outcome module:
# live grading uses it from the first run after that PR is deployed (Anik
# decided on 2026-12-05, after the read-only shadow over every graded
# prediction on griddb: 98 of 2,338,212 outcomes change, all to No data
# "sources_disagree"; GRID#1556 comment 7437240292). ADR 0001 as amended
# 2026-12-03: each source is read separately, every settled vintage is put on
# the entry's split basis, and the date is No data when they still differ by
# more than 0.05% ("sources_disagree"). Only a Tiingo close establishes the
# date's split basis; a Yahoo close corroborates but never prices a date
# alone ("split_basis_uncorroborated"), the rule #1550 set for the signal
# evaluator (Anik: "Tiingo anchors"). The price is the newest Tiingo vintage on
# the entry basis. Instruments that cannot split (store.observations.
# cannot_split: indices, futures, FX, crypto, DXY) are exempt: their newest
# close from any source prices the date, after the same agreement check (Anik:
# "Yes, exempt them"). A split recorded for such a symbol contradicts the
# exemption: the date is No data "split_recorded_for_non_splitting_symbol",
# whichever source has it, Tiingo included. Session choice, lookback, creation boundary, grace and
# thresholds are v2_1's.
V3 = GradingRule(
    version="oracle_expiry_close_v3",
    sources=("TIINGO", "yfinance"),
    combine="tiingo_anchored",
    tolerance=5e-4,  # store.observations.COMPLETED_CLOSE_REL_TOLERANCE (0.05 %)
)

RULES: Mapping[str, GradingRule] = {V2_1.version: V2_1, V3.version: V3}
# The rule grade_due_predictions grades under. Switching it changes every new
# outcome from the next grading run on; earlier outcomes keep the rule they name.
LIVE_RULE: GradingRule = V3

# Earlier live rule names that appear in stored score_notes and rescores but
# are not reproducible through this module's seam.
HISTORICAL_RULE_VERSIONS: frozenset[str] = frozenset({"oracle_expiry_close_v2"})

# Stamped into score_notes whenever a split factor != 1 was applied.
SPLIT_RULE = "split_adjusted_v1"

# No-data notes. NOTE_NO_PRICE / NOTE_NO_SESSION must stay byte-equal: older
# rescore candidate queries match rows on score_notes.
NOTE_NO_PRICE = "No price data at expiry"
NOTE_NO_SESSION = "No trading session closed between creation and expiry"
NOTE_DIRECTION_NOT_GRADEABLE = "Direction not gradeable"
NOTE_SOURCES_DISAGREE = "Settled close sources disagree"
NOTE_SPLIT_BASIS_UNCORROBORATED = "No Tiingo close establishes the split basis"
NOTE_SPLIT_CONTRADICTS_NON_SPLITTING = "A split is recorded for an instrument that cannot split"
# Separates the legacy note from the rule/reason tag on a stored No data note.
# A reader that matched a legacy note by equality matches
# ``note = :legacy OR note LIKE :legacy || ' [%'`` (scripts/score_oracle_trades.py).
NO_DATA_TAG_OPEN = " ["

REASON_NO_PRICE = "no_price"
REASON_NO_SESSION = "no_session"
REASON_ENTRY_NOT_MEASURED = "entry_not_measured"
REASON_DIRECTION_NOT_GRADEABLE = "direction_not_gradeable"
REASON_SOURCES_DISAGREE = "sources_disagree"
REASON_SPLIT_BASIS_UNCORROBORATED = "split_basis_uncorroborated"
REASON_SPLIT_CONTRADICTS_NON_SPLITTING = "split_recorded_for_non_splitting_symbol"
REASON_HELD_LEGACY_ENTRY = "legacy_entry_price"
REASON_HELD_UNMARKED_NULL_ENTRY = "unmarked_null_entry_price"

STATUS_VERDICT = "verdict"
STATUS_PENDING = "pending"
STATUS_HELD = "held"
STATUS_NO_DATA = "no_data"


def _rule(rule: GradingRule | str) -> GradingRule:
    if isinstance(rule, GradingRule):
        if RULES.get(rule.version) != rule:
            raise ValueError(f"unknown grading rule {rule.version!r}")
        return rule
    if isinstance(rule, str) and rule in RULES:
        return RULES[rule]
    if rule in HISTORICAL_RULE_VERSIONS:
        raise ValueError(f"unknown grading rule {rule!r}: a historical name, not reproducible "
                         "through this seam (its reader was read_window)")
    raise ValueError(f"unknown grading rule {rule!r}")


def _clock(now: Any, name: str = "now") -> datetime:
    if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
        raise ValueError(f"{name} must be a timezone-aware datetime")
    return now.astimezone(timezone.utc)


# ── Values ──────────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class CloseVintage:
    """One received capture of one session's close, exactly as stored."""

    ticker: str
    obs_date: date
    value: float
    source: str
    received_at: datetime


@dataclass(frozen=True)
class Prediction:
    """The fields of one ``oracle_predictions`` row that grading reads."""

    id: str
    ticker: str
    direction: str | None
    entry_price: Any
    expiry: Any
    created_at: Any = None
    expected_move_pct: float | None = None
    null_write_policy: str | None = None
    model_name: str | None = None
    confidence: float | None = None
    recording_policy: str | None = None


@dataclass(frozen=True)
class RealizedOutcome:
    """What one prediction turned out to be at ``graded_at``.

    ``move_pct`` and ``pnl_pct`` are unrounded percent points; storage rounds
    them. ``evidence`` is every close vintage the outcome stands on; ``close``
    is the one that priced a Verdict (v3: the newest Tiingo vintage). ``note``
    is the legacy reason text; :attr:`stored_note` is what the writer stores.
    """

    status: str
    rule_version: str
    graded_at: datetime
    verdict: str | None = None
    reason: str | None = None
    note: str | None = None
    session_date: date | None = None
    raw_close: float | None = None
    close_in_entry_basis: float | None = None
    split_factor: float | None = None
    move_pct: float | None = None
    pnl_pct: float | None = None
    evidence: tuple[CloseVintage, ...] = ()
    close: CloseVintage | None = None

    @property
    def stored_note(self) -> str | None:
        """The ``score_notes`` text the writer stores for this outcome.

        A Verdict's note already names the rule. A No data note keeps the
        legacy reason text first (older readers match it) and appends the rule
        version, the reason code and the session, so a row closed under this
        rule is told apart from one closed under an earlier rule:
        ``No price data at expiry [oracle_expiry_close_v3, reason=no_price,
        session=2026-11-13]``.
        """
        if self.status != STATUS_NO_DATA or self.note is None:
            return self.note
        return no_data_note(self.note, self.rule_version, self.reason, self.session_date)


def no_data_note(note: str, rule_version: str, reason: str | None, session: date | None) -> str:
    """``<legacy note> [<rule>, reason=<code>[, session=<date>]]`` (see ``stored_note``)."""
    tag = f"{rule_version}, reason={reason}"
    if session is not None:
        tag += f", session={session.isoformat()}"
    return f"{note}{NO_DATA_TAG_OPEN}{tag}]"


@dataclass(frozen=True)
class GradedPrediction:
    """A Verdict this run wrote (it won the pending transition)."""

    prediction: Prediction
    outcome: RealizedOutcome


# ── Seam ────────────────────────────────────────────────────────────────────

SettledAfter = Callable[[date], datetime]


class SettledMarket(Protocol):
    """Settled closes and the split book, as known at an instant.

    An adapter may return too much (unsettled, late, other sources, dates
    outside the window) but never too little.
    """

    def close_vintages(
        self, ticker: str, *, start: date, end: date, known_at: datetime,
        settled_after: SettledAfter,
    ) -> Iterable[CloseVintage]: ...

    def split_events(self, ticker: str, *, known_at: datetime) -> Sequence[SplitEvent]: ...


class InMemorySettledMarket:
    """Plain-dict adapter: ``closes[ticker]`` vintages, ``splits[ticker]`` events."""

    def __init__(
        self,
        closes: Mapping[str, Iterable[CloseVintage]] | None = None,
        splits: Mapping[str, Iterable[SplitEvent]] | None = None,
    ) -> None:
        self._closes = {t: tuple(v) for t, v in (closes or {}).items()}
        self._splits = {t: tuple(v) for t, v in (splits or {}).items()}

    def close_vintages(
        self, ticker: str, *, start: date, end: date, known_at: datetime,
        settled_after: SettledAfter,
    ) -> Iterable[CloseVintage]:
        return [v for v in self._closes.get(ticker, ()) if start <= v.obs_date <= end]

    def split_events(self, ticker: str, *, known_at: datetime) -> Sequence[SplitEvent]:
        return self._splits.get(ticker, ())


class PostgresSettledMarket:
    """``store.observations`` adapter on one connection.

    One :func:`store.observations.read_completed_closes` call per source, so
    every vintage keeps its own source (a pooled call joins the source names
    and drops the per-vintage source). Splits come from
    :func:`store.observations.read_splits` under the ticker's ``YF`` symbol.
    Read errors propagate: grading never proceeds on an unknown split basis.
    """

    def __init__(self, conn: Any, *, sources: Sequence[str] | None = None) -> None:
        self._conn = conn
        if sources is None:
            seen: dict[str, None] = {}
            for rule in RULES.values():
                seen.update(dict.fromkeys(rule.sources))
            sources = tuple(seen)
        self._sources = tuple(sources)

    def close_vintages(
        self, ticker: str, *, start: date, end: date, known_at: datetime,
        settled_after: SettledAfter,
    ) -> Iterable[CloseVintage]:
        from store.observations import read_completed_closes

        out: list[CloseVintage] = []
        for source in self._sources:
            closes = read_completed_closes(
                self._conn, close_series_id(ticker), start=start, end=end,
                boundary=settled_after, source=source, as_of_ts=known_at,
            )
            for obs_date, close in closes.items():
                label = close.source or source
                out.extend(
                    CloseVintage(ticker, obs_date, value, label, received)
                    for received, value in close.vintages
                )
        return out

    def split_events(self, ticker: str, *, known_at: datetime) -> Sequence[SplitEvent]:
        from store.observations import read_splits

        if is_crypto(ticker):
            return ()
        return tuple(read_splits(self._conn, yf_symbol(ticker), as_of_ts=known_at))


# ── The rule ────────────────────────────────────────────────────────────────

def _as_utc(ts: Any) -> datetime | None:
    """A stored instant as aware UTC (a naive stored value is UTC)."""
    if ts is None:
        return None
    if not isinstance(ts, datetime):
        try:
            ts = datetime.fromisoformat(str(ts))
        except ValueError:
            return None
    return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)


def _as_date(v: Any) -> date:
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, date):
        return v
    return date.fromisoformat(str(v)[:10])


def _positive_finite(value: Any) -> bool:
    try:
        v = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(v) and v > 0


def _settled_after(ticker: str) -> SettledAfter:
    return lambda d: session_settled_utc(ticker, d)


def _admissible(
    vintages: Iterable[CloseVintage], ticker: str, *, start: date, end: date,
    known_at: datetime,
) -> list[CloseVintage]:
    """Vintages the adapter returned that this module may read at ``known_at``."""
    out = []
    for v in vintages:
        received = _as_utc(v.received_at)
        if v.ticker != ticker or not (start <= v.obs_date <= end) or received is None:
            continue
        if received > known_at:
            continue  # lookahead: received after the grading instant
        out.append(v if received == v.received_at else
                   CloseVintage(v.ticker, v.obs_date, v.value, v.source, received))
    return out


def _pick_first_source(
    vintages: Sequence[CloseVintage], ticker: str, d: date, rule: GradingRule,
) -> CloseVintage | None:
    """v2: per source in rule order, the latest vintage received; first settled positive wins."""
    settled = session_settled_utc(ticker, d)
    for source in rule.sources:
        mine = [v for v in vintages if v.obs_date == d and v.source.lower() == source.lower()]
        if not mine:
            continue
        latest = max(mine, key=lambda v: v.received_at)
        if latest.received_at < settled or not _positive_finite(latest.value):
            continue  # unsettled capture or unusable value: not a close
        return latest
    return None


@dataclass(frozen=True)
class _Choice:
    """One session's Settled close under a rule, or why there is none."""

    close: CloseVintage | None
    reason: str | None = None
    considered: tuple[CloseVintage, ...] = ()


def _settled_vintages(
    vintages: Sequence[CloseVintage], ticker: str, d: date, rule: GradingRule,
) -> tuple[CloseVintage, ...]:
    settled = session_settled_utc(ticker, d)
    names = {src.lower() for src in rule.sources}
    return tuple(sorted(
        (v for v in vintages
         if v.obs_date == d and v.source.lower() in names
         and v.received_at >= settled and _positive_finite(v.value)),
        key=lambda v: (v.source.lower(), v.received_at),
    ))


def _v3_anchor(considered: Sequence[CloseVintage], *, ticker: str) -> CloseVintage | None:
    """The vintage that establishes the date, else none.

    The policy of v3 (Anik, 2026-12-03): "Tiingo anchors" (#1550) -- TIINGO's
    ``close`` is as traded and a Yahoo close is adjusted as of its pull, so the
    newest Tiingo close establishes the date and Yahoo only corroborates. "Yes,
    exempt them" -- an instrument that cannot split
    (:func:`store.observations.cannot_split`: indices, futures, FX, crypto,
    DXY) has no basis to establish, so its newest close from any source does.
    A split recorded for such an instrument is refused before this is asked
    (:func:`_choose`).
    """
    tiingo = [v for v in considered if v.source.lower() == "tiingo"]
    if tiingo:
        return max(tiingo, key=lambda v: v.received_at)
    if cannot_split(yf_symbol(ticker)):
        return max(considered, key=lambda v: v.received_at)
    return None


def _lazy_splits(market: SettledMarket, ticker: str, known_at: datetime) -> Callable[[], list[SplitEvent]]:
    """The split book, read on first use only (once per call site).

    v2_1 never reads splits for a date with no settled close: an unavailable
    split store must not block a Pending or No data outcome, and a no-close row
    pays no split read.
    """
    cache: list[list[SplitEvent]] = []

    def read() -> list[SplitEvent]:
        if not cache:
            cache.append(_known_splits(market.split_events(ticker, known_at=known_at), known_at))
        return cache[0]

    return read


def _choose(
    vintages: Sequence[CloseVintage], ticker: str, d: date, rule: GradingRule, *,
    basis_date: date | None, splits: Callable[[], Sequence[SplitEvent]],
) -> _Choice:
    """The date's close under ``rule``; ``splits`` is called only once a close exists."""
    if rule.combine == "first_source":
        close = _pick_first_source(vintages, ticker, d, rule)
        return _Choice(close, considered=(close,) if close else ())
    considered = _settled_vintages(vintages, ticker, d, rule)
    if not considered:
        return _Choice(None)
    book = splits()
    if cannot_split(yf_symbol(ticker)) and book:
        # A split recorded for an instrument that cannot split contradicts the
        # shape the exemption rests on: refuse the date, whichever source has it.
        return _Choice(None, REASON_SPLIT_CONTRADICTS_NON_SPLITTING, considered)
    anchor = _v3_anchor(considered, ticker=ticker)
    if anchor is None:
        return _Choice(None, REASON_SPLIT_BASIS_UNCORROBORATED, considered)
    # Same split basis first, then agreement: a Yahoo close pulled after a split
    # differs from TIINGO's as-traded close by the ratio until both are rebased.
    rebased = [close_in_entry_basis(v, basis_date if basis_date else d, book)[0]
               for v in considered]
    lo, hi = min(rebased), max(rebased)
    if (hi - lo) / lo > rule.tolerance:
        return _Choice(None, REASON_SOURCES_DISAGREE, considered)
    return _Choice(anchor, considered=considered)


def settled_closes(
    market: SettledMarket, ticker: str, *, start: date, end: date, known_at: datetime,
    rule: GradingRule | str,
) -> dict[date, CloseVintage]:
    """The Settled close per date in ``[start, end]`` known at ``known_at``.

    For pre-trade reads (e.g. realized volatility): the per-date choice
    :func:`realize` makes under ``rule``, without a prediction. ``rule`` is
    named by the caller (no default), so a change of :data:`LIVE_RULE` never
    moves a pre-trade read with it. Values are as stored; put them on one
    split basis with :func:`close_in_entry_basis`.
    """
    known_at = _clock(known_at, "known_at")
    rule = _rule(rule)
    vintages = _admissible(
        market.close_vintages(ticker, start=start, end=end, known_at=known_at,
                              settled_after=_settled_after(ticker)),
        ticker, start=start, end=end, known_at=known_at,
    )
    splits = _lazy_splits(market, ticker, known_at)
    out: dict[date, CloseVintage] = {}
    for d in sorted({v.obs_date for v in vintages}):
        chosen = _choose(vintages, ticker, d, rule, basis_date=d, splits=splits).close
        if chosen is not None:
            out[d] = chosen
    return out


@dataclass(frozen=True)
class PathClose:
    """One session's Settled close on a fixed share basis: a point of a price path."""

    obs_date: date
    close: CloseVintage
    price: float
    split_factor: float


def settled_path(
    market: SettledMarket, ticker: str, *, start: date, end: date, known_at: datetime,
    basis_date: date | None, rule: GradingRule | str,
) -> list[PathClose]:
    """The Settled closes in ``[start, end]`` known at ``known_at``, on ``basis_date``'s share basis.

    For readers of the path between a decision and its expiry (postmortems).
    Each date is chosen exactly as :func:`settled_closes` chooses it under
    ``rule`` (named by the caller: no default, so a Yahoo-only rule is never
    picked by accident); a date with no Settled close is absent, never 0 and
    never filled. Each close is put on ``basis_date``'s share basis with the
    split book known at ``known_at``. Oldest first.
    """
    known_at = _clock(known_at, "known_at")
    rule = _rule(rule)
    if end < start:
        return []
    closes = settled_closes(market, ticker, start=start, end=end, known_at=known_at, rule=rule)
    if not closes:
        return []
    book = _known_splits(market.split_events(ticker, known_at=known_at), known_at)
    out: list[PathClose] = []
    for d in sorted(closes):
        price, factor = close_in_entry_basis(closes[d], basis_date, book)
        if _positive_finite(price):
            out.append(PathClose(d, closes[d], price, factor))
    return out


def close_in_entry_basis(
    vintage: CloseVintage, basis_date: date | None, splits: Sequence[SplitEvent],
) -> tuple[float, float]:
    """``(value on the share basis of basis_date, factor applied)``.

    ``factor`` is ``adjusted / raw`` (1.0 when no recorded split applies and
    the vintage needs no basis repair). A yfinance vintage received after a
    later split is first restored to as-traded.
    """
    raw = float(vintage.value)
    if not splits or basis_date is None or raw <= 0:
        return raw, 1.0
    adjusted = price_in_basis(
        raw, vintage.obs_date, basis_date=basis_date, splits=splits,
        source=vintage.source, pull_timestamp=vintage.received_at,
    )
    return adjusted, adjusted / raw


def _known_splits(events: Sequence[SplitEvent], known_at: datetime) -> list[SplitEvent]:
    out = []
    for e in events:
        pulled = _as_utc(e.pull_timestamp)
        if pulled is not None and pulled > known_at:
            continue
        out.append(e)
    return out


def verdict_for(
    side: str, entry: float, close: float, expected: float | None, rule: GradingRule,
) -> tuple[str, float, float]:
    """``(verdict, move_pct, pnl_pct)`` for a CALL / PUT side under ``rule``'s thresholds."""
    move = (close - entry) / entry * 100
    if side == "CALL":
        right, pnl = close > entry, move
    else:
        right, pnl = close < entry, -move
    # A stated zero is a direction-only threshold, not a missing estimate.
    exp_move = expected if expected is not None else rule.default_expected_move_pct
    if right and abs(move) >= abs(exp_move) * rule.hit_fraction:
        return "hit", move, pnl
    if right:
        return "partial", move, pnl
    return "miss", move, pnl


def _verdict_note(
    entry: float, close: CloseVintage, adjusted: float, move: float, factor: float,
    rule: GradingRule,
) -> str:
    if abs(factor - 1.0) > 1e-9:
        return (
            f"Entry ${entry:.2f} → Actual ${adjusted:.2f} ({move:+.1f}%) "
            f"[close {close.obs_date} {close.source} ${close.value:.2f} x{factor:g} split, "
            f"{rule.version}, {SPLIT_RULE}]"
        )
    return (
        f"Entry ${entry:.2f} → Actual ${close.value:.2f} ({move:+.1f}%) "
        f"[close {close.obs_date} {close.source}, {rule.version}]"
    )


def _created_basis_date(created_at: Any) -> date | None:
    created = _as_utc(created_at)
    return None if created is None else created.astimezone(_NY).date()


def realize(
    prediction: Prediction,
    market: SettledMarket,
    *,
    now: datetime,
    rule: GradingRule | str = LIVE_RULE,
    grace_days: int = 4,
) -> RealizedOutcome:
    """The Realized outcome of ``prediction`` at the grading instant ``now``.

    Pure: reads only ``market`` and never writes. Raises ``ValueError`` for a
    naive ``now``, an unknown rule or a negative ``grace_days``; data
    problems come back as Pending, Held or No data, never as exceptions
    (a failing ``market`` read propagates: it is not data).
    """
    known_at = _clock(now)
    rule = _rule(rule)
    if not isinstance(grace_days, int) or grace_days < 0:
        raise ValueError("grace_days must be a non-negative integer")

    def outcome(status: str, **kw: Any) -> RealizedOutcome:
        return RealizedOutcome(status=status, rule_version=rule.version, graded_at=known_at, **kw)

    # Entry first: a legacy or unproven entry is Held whatever the direction
    # (the historical-write hold: such a row is never closed or relabelled).
    entry_note = entry_price_score_note(prediction.entry_price)
    if entry_note is not None:
        if prediction.entry_price is None and prediction.null_write_policy == NULL_WRITE_POLICY:
            return outcome(STATUS_NO_DATA, reason=REASON_ENTRY_NOT_MEASURED, note=entry_note)
        if prediction.entry_price is None:
            return outcome(STATUS_HELD, reason=REASON_HELD_UNMARKED_NULL_ENTRY, note=entry_note)
        return outcome(STATUS_HELD, reason=REASON_HELD_LEGACY_ENTRY, note=entry_note)
    entry = float(prediction.entry_price)

    side = graded_side(prediction.direction)
    if side is None:
        return outcome(STATUS_NO_DATA, reason=REASON_DIRECTION_NOT_GRADEABLE,
                       note=NOTE_DIRECTION_NOT_GRADEABLE)

    ticker = prediction.ticker
    expiry = _as_date(prediction.expiry)
    session = expiry_session_date(ticker, expiry, lookback_days=rule.session_lookback_days)
    if session is None:
        return outcome(STATUS_NO_DATA, reason=REASON_NO_PRICE, note=NOTE_NO_PRICE)
    created = _as_utc(prediction.created_at)
    if created is not None and created >= session_close_utc(ticker, session):
        return outcome(STATUS_NO_DATA, reason=REASON_NO_SESSION, note=NOTE_NO_SESSION,
                       session_date=session)

    vintages = _admissible(
        market.close_vintages(ticker, start=session, end=session, known_at=known_at,
                              settled_after=_settled_after(ticker)),
        ticker, start=session, end=min(session, expiry), known_at=known_at,
    )
    splits = _lazy_splits(market, ticker, known_at)
    basis_date = _created_basis_date(prediction.created_at)
    choice = _choose(vintages, ticker, session, rule, basis_date=basis_date, splits=splits)
    close = choice.close
    if close is None:
        final = {REASON_SOURCES_DISAGREE: NOTE_SOURCES_DISAGREE,
                 REASON_SPLIT_CONTRADICTS_NON_SPLITTING: NOTE_SPLIT_CONTRADICTS_NON_SPLITTING}
        if choice.reason in final:  # more vintages cannot remove either finding
            return outcome(STATUS_NO_DATA, reason=choice.reason, note=final[choice.reason],
                           session_date=session, evidence=choice.considered)
        deadline = session_settled_utc(ticker, session) + timedelta(days=grace_days)
        if known_at < deadline:
            return outcome(STATUS_PENDING, session_date=session, evidence=choice.considered)
        if choice.reason == REASON_SPLIT_BASIS_UNCORROBORATED:
            return outcome(STATUS_NO_DATA, reason=REASON_SPLIT_BASIS_UNCORROBORATED,
                           note=NOTE_SPLIT_BASIS_UNCORROBORATED, session_date=session,
                           evidence=choice.considered)
        return outcome(STATUS_NO_DATA, reason=REASON_NO_PRICE, note=NOTE_NO_PRICE,
                       session_date=session)

    adjusted, factor = close_in_entry_basis(close, basis_date, splits())
    verdict, move, pnl = verdict_for(side, entry, adjusted, prediction.expected_move_pct, rule)
    return outcome(
        STATUS_VERDICT, verdict=verdict, session_date=session, raw_close=float(close.value),
        close_in_entry_basis=adjusted, split_factor=factor, move_pct=move, pnl_pct=pnl,
        note=_verdict_note(entry, close, adjusted, move, factor, rule), evidence=choice.considered,
        close=close,
    )


@dataclass(frozen=True)
class ExpiryClose:
    """The settled close an instrument expiring on ``expiry`` settles on, or why there is none.

    ``status`` is one of STATUS_VERDICT (``price`` is set), STATUS_PENDING or
    STATUS_NO_DATA (``reason`` names why), exactly as :func:`realize` decides
    for a prediction created at ``created_at`` with that expiry.
    ``split_since_basis`` (No data ``no_price`` only) says whether a split
    known at ``now`` falls after the basis date and on or before the session:
    a price read outside this rule would then be on the wrong share basis.
    """

    status: str
    session_date: date | None = None
    price: float | None = None
    split_factor: float | None = None
    reason: str | None = None
    split_since_basis: bool = False


def expiry_close(
    market: SettledMarket, ticker: str, expiry: Any, *, created_at: Any, now: datetime,
    rule: GradingRule | str, grace_days: int = 4,
) -> ExpiryClose:
    """The expiry session's Settled close, as :func:`realize` chooses it, without a verdict.

    For readers that settle something other than an oracle prediction (an
    option's intrinsic value) on the same close: the same session choice,
    creation boundary, admissible vintages, rule, grace and final refusals as
    :func:`realize`; the price is put on the share basis of ``created_at``'s
    New York date. ``rule`` is named by the caller (no default). Read errors
    propagate.
    """
    known_at = _clock(now)
    rule = _rule(rule)
    expiry = _as_date(expiry)
    session = expiry_session_date(ticker, expiry, lookback_days=rule.session_lookback_days)
    if session is None:
        return ExpiryClose(STATUS_NO_DATA, reason=REASON_NO_PRICE)
    created = _as_utc(created_at)
    if created is not None and created >= session_close_utc(ticker, session):
        return ExpiryClose(STATUS_NO_DATA, session_date=session, reason=REASON_NO_SESSION)
    vintages = _admissible(
        market.close_vintages(ticker, start=session, end=session, known_at=known_at,
                              settled_after=_settled_after(ticker)),
        ticker, start=session, end=min(session, expiry), known_at=known_at,
    )
    splits = _lazy_splits(market, ticker, known_at)
    basis_date = _created_basis_date(created_at)
    choice = _choose(vintages, ticker, session, rule, basis_date=basis_date, splits=splits)
    if choice.close is not None:
        price, factor = close_in_entry_basis(choice.close, basis_date, splits())
        return ExpiryClose(STATUS_VERDICT, session_date=session, price=price, split_factor=factor)
    if choice.reason in (REASON_SOURCES_DISAGREE, REASON_SPLIT_CONTRADICTS_NON_SPLITTING):
        return ExpiryClose(STATUS_NO_DATA, session_date=session, reason=choice.reason)
    if known_at < session_settled_utc(ticker, session) + timedelta(days=grace_days):
        return ExpiryClose(STATUS_PENDING, session_date=session)
    if choice.reason == REASON_SPLIT_BASIS_UNCORROBORATED:
        return ExpiryClose(STATUS_NO_DATA, session_date=session, reason=choice.reason)
    split_since = basis_date is not None and any(
        basis_date < e.effective_date <= session for e in splits())
    return ExpiryClose(STATUS_NO_DATA, session_date=session, reason=REASON_NO_PRICE,
                       split_since_basis=split_since)


# ── Live grading ────────────────────────────────────────────────────────────

_PENDING_DUE_SQL = """
    SELECT id, ticker, direction, entry_price, expiry, created_at,
           expected_move_pct, null_write_policy, model_name, confidence, recording_policy
    FROM oracle_predictions
    WHERE verdict = 'pending'
      AND expiry <= :today
      AND (:after_expiry IS NULL OR expiry > :after_expiry
           OR (expiry = :after_expiry AND id > :after_id))
    ORDER BY expiry, id
    LIMIT :limit
"""

_WRITE_VERDICT_SQL = """
    UPDATE oracle_predictions
    SET verdict = :verdict, actual_price = :actual_price,
        actual_move_pct = :actual_move_pct, pnl_pct = :pnl_pct,
        scored_at = NOW(), score_notes = :notes
    WHERE id = :id AND verdict = 'pending'
    RETURNING id
"""

_WRITE_NO_DATA_SQL = """
    UPDATE oracle_predictions
    SET verdict = 'no_data', scored_at = NOW(), score_notes = :notes
    WHERE id = :id AND verdict = 'pending'
    RETURNING id
"""

# One fixed statement per counter column (no SQL assembled at run time).
_MODEL_COUNTER_SQL: Mapping[str, str] = {
    "hit": """
        UPDATE oracle_models
        SET hits = hits + 1, predictions_made = predictions_made + 1,
            cumulative_pnl = cumulative_pnl + :pnl, last_updated = NOW()
        WHERE name = :model
    """,
    "partial": """
        UPDATE oracle_models
        SET partials = partials + 1, predictions_made = predictions_made + 1,
            cumulative_pnl = cumulative_pnl + :pnl, last_updated = NOW()
        WHERE name = :model
    """,
    "miss": """
        UPDATE oracle_models
        SET misses = misses + 1, predictions_made = predictions_made + 1,
            cumulative_pnl = cumulative_pnl + :pnl, last_updated = NOW()
        WHERE name = :model
    """,
}

_VERDICT_COUNTER = {"hit": "hits", "partial": "partials", "miss": "misses"}


@dataclass
class GradingRun:
    """What one :func:`grade_due_predictions` run did."""

    rule: str
    graded_at: datetime
    counts: Counter = field(default_factory=Counter)
    no_data_by_reason: Counter = field(default_factory=Counter)
    lessons_written: int = 0
    chunks: int = 0
    processed: int = 0
    complete: bool = False

    def summary(self) -> dict[str, Any]:
        """JSON-ready totals. Keeps every legacy key the Oracle callers read."""
        c = self.counts
        scored = c["hits"] + c["partials"] + c["misses"]
        return {
            "hits": c["hits"],
            "misses": c["misses"],
            "partials": c["partials"],
            "total": scored,
            "scored": scored,
            "pending_price": c["pending_price"],
            "no_data": c["no_data"],
            "no_data_by_reason": dict(sorted(self.no_data_by_reason.items())),
            "unscorable_entry_price": self.no_data_by_reason[REASON_ENTRY_NOT_MEASURED],
            "held_legacy_entry_price": c["held_legacy_entry_price"],
            "held_unmarked_null_entry_price": c["held_unmarked_null_entry_price"],
            "split_adjusted": c["split_adjusted"],
            "lost_race": c["lost_race"],
            "lessons_written": self.lessons_written,
            "processed": self.processed,
            "chunks": self.chunks,
            "rule": self.rule,
            "graded_at": self.graded_at.isoformat(),
            "complete": self.complete,
        }


def _prediction(row: Any) -> Prediction:
    (pid, ticker, direction, entry, expiry, created_at, expected,
     policy, model, confidence, *cohort) = row
    return Prediction(
        id=pid, ticker=ticker, direction=direction, entry_price=entry, expiry=expiry,
        created_at=created_at, expected_move_pct=expected, null_write_policy=policy,
        model_name=model, confidence=confidence,
        recording_policy=cohort[0] if cohort else None,
    )


def _snapshot(
    market: SettledMarket, predictions: Sequence[Prediction], known_at: datetime,
    rule: GradingRule,
) -> InMemorySettledMarket:
    """Read once, per ticker, everything ``predictions`` can need from ``market``."""
    windows: dict[str, tuple[date, date]] = {}
    for p in predictions:
        if (graded_side(p.direction) is None
                or entry_price_score_note(p.entry_price) is not None):
            continue  # realize never reads the market for these
        expiry = _as_date(p.expiry)
        start = expiry - timedelta(days=rule.session_lookback_days)
        lo, hi = windows.get(p.ticker, (start, expiry))
        windows[p.ticker] = (min(lo, start), max(hi, expiry))
    closes: dict[str, list[CloseVintage]] = {}
    splits: dict[str, Sequence[SplitEvent]] = {}
    for ticker, (start, end) in sorted(windows.items()):
        closes[ticker] = list(market.close_vintages(
            ticker, start=start, end=end, known_at=known_at,
            settled_after=_settled_after(ticker)))
        splits[ticker] = market.split_events(ticker, known_at=known_at)
    return InMemorySettledMarket(closes, splits)


def _stop(deadline: datetime | None, should_continue: Callable[[], bool] | None) -> bool:
    if deadline is not None and datetime.now(timezone.utc) >= deadline:
        return True
    return should_continue is not None and not should_continue()


def grade_due_predictions(
    engine: Engine,
    *,
    now: datetime | None = None,
    on_committed: Callable[[list[GradedPrediction]], Any] | None = None,
    chunk_size: int = 5000,
    max_rows: int | None = None,
    deadline: datetime | None = None,
    should_continue: Callable[[], bool] | None = None,
    market_factory: Callable[[Any], SettledMarket] | None = None,
) -> GradingRun:
    """Grade every pending prediction whose expiry has passed, under LIVE_RULE.

    ``now`` (default: the wall clock) is the grading instant, fixed once for
    the run. Rows are walked in ``(expiry, id)`` keyset chunks, each chunk in
    its own transaction; Pending and Held rows are counted and left as they
    are. A failed market read rolls back the current chunk and raises;
    chunks already committed stay. ``on_committed`` receives, after each
    commit, only the Verdicts this run won (an int it returns is added to
    ``lessons_written``). ``deadline`` / ``should_continue`` are checked
    between chunks; a run that stops early reports ``complete = False``.
    ``market_factory(conn)`` builds the seam adapter for each chunk's
    connection (default :class:`PostgresSettledMarket`).
    """
    known_at = _clock(now if now is not None else datetime.now(timezone.utc))
    if deadline is not None:
        deadline = _clock(deadline, "deadline")
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    rule = LIVE_RULE
    market_factory = market_factory or PostgresSettledMarket
    today = known_at.date()
    run = GradingRun(rule=rule.version, graded_at=known_at)
    cursor: tuple[Any, Any] = (None, None)

    while True:
        limit = chunk_size
        if max_rows is not None:
            limit = min(limit, max_rows - run.processed)
            if limit <= 0:
                return run  # stopped at max_rows: more may be due
        if _stop(deadline, should_continue):
            return run
        won: list[GradedPrediction] = []
        with engine.begin() as conn:
            rows = conn.execute(text(_PENDING_DUE_SQL), {
                "today": today, "limit": int(limit),
                "after_expiry": cursor[0], "after_id": cursor[1],
            }).fetchall()
            predictions = [_prediction(r) for r in rows]
            snapshot = _snapshot(market_factory(conn), predictions, known_at, rule)
            for p in predictions:
                result = realize(p, snapshot, now=known_at, rule=rule)
                _apply(conn, p, result, run, won)
        run.chunks += 1
        run.processed += len(rows)
        if won and on_committed is not None:
            written = on_committed(won)
            if isinstance(written, int) and not isinstance(written, bool):
                run.lessons_written += written
        if len(rows) < limit:
            break
        cursor = (rows[-1][4], rows[-1][0])

    run.complete = True
    log.info(
        "realized outcomes ({rule}): {h}H/{p}P/{m}M, no_data={nd}, pending={pp}, "
        "held={held}, lost_race={lr} over {n} rows",
        rule=rule.version, h=run.counts["hits"], p=run.counts["partials"],
        m=run.counts["misses"], nd=run.counts["no_data"], pp=run.counts["pending_price"],
        held=run.counts["held_legacy_entry_price"] + run.counts["held_unmarked_null_entry_price"],
        lr=run.counts["lost_race"], n=run.processed,
    )
    return run


def _apply(
    conn: Any, p: Prediction, result: RealizedOutcome, run: GradingRun,
    won: list[GradedPrediction],
) -> None:
    """The only pending -> Verdict / No data write."""
    if result.status == STATUS_PENDING:
        run.counts["pending_price"] += 1
        return
    if result.status == STATUS_HELD:
        if result.reason == REASON_HELD_UNMARKED_NULL_ENTRY:
            log.warning(
                "realized outcomes: pending row {id} has entry_price IS NULL but "
                "null_write_policy={p!r} does not prove the honest-NULL policy -- held, "
                "not closed (investigate the writer that produced this row)",
                id=p.id, p=p.null_write_policy,
            )
            run.counts["held_unmarked_null_entry_price"] += 1
        else:
            run.counts["held_legacy_entry_price"] += 1
        return
    if result.status == STATUS_NO_DATA:
        if conn.execute(text(_WRITE_NO_DATA_SQL),
                        {"id": p.id, "notes": result.stored_note}).fetchone() is None:
            run.counts["lost_race"] += 1
            return
        run.counts["no_data"] += 1
        run.no_data_by_reason[result.reason] += 1
        return
    written = conn.execute(text(_WRITE_VERDICT_SQL), {
        "id": p.id, "verdict": result.verdict, "actual_price": result.close_in_entry_basis,
        "actual_move_pct": round(result.move_pct, 2), "pnl_pct": round(result.pnl_pct, 2),
        "notes": result.stored_note,
    }).fetchone()
    if written is None:
        run.counts["lost_race"] += 1
        return
    run.counts[_VERDICT_COUNTER[result.verdict]] += 1
    if result.split_factor is not None and abs(result.split_factor - 1.0) > 1e-9:
        run.counts["split_adjusted"] += 1
    if p.recording_policy not in MEASUREMENT_ONLY_POLICIES:
        conn.execute(text(_MODEL_COUNTER_SQL[result.verdict]),
                     {"pnl": result.pnl_pct, "model": p.model_name})
    won.append(GradedPrediction(p, result))


# ── Rescore (append-only) ───────────────────────────────────────────────────

RESCORE_TABLE = "oracle_prediction_rescores"
RESCORE_SCORE_CLASS = "exploratory_hindsight"

_RESCORE_CANDIDATES_SQL = """
    SELECT p.id, p.ticker, p.direction, p.entry_price, p.expiry, p.created_at,
           p.expected_move_pct, p.null_write_policy, p.model_name, p.confidence,
           p.verdict, p.score_notes
    FROM oracle_predictions p
    WHERE p.verdict IN ('hit', 'partial', 'miss', 'no_data')
      AND (:expiry_from IS NULL OR p.expiry >= :expiry_from)
      AND (:expiry_to IS NULL OR p.expiry <= :expiry_to)
      AND (:after_expiry IS NULL OR p.expiry > :after_expiry
           OR (p.expiry = :after_expiry AND p.id > :after_id))
    ORDER BY p.expiry, p.id
    LIMIT :limit
"""
# The same candidates, limited to an explicit list of prediction ids (an
# expanding IN, so it binds the same way on PostgreSQL and SQLite).
_RESCORE_CANDIDATES_BY_ID_SQL = """
    SELECT p.id, p.ticker, p.direction, p.entry_price, p.expiry, p.created_at,
           p.expected_move_pct, p.null_write_policy, p.model_name, p.confidence,
           p.verdict, p.score_notes
    FROM oracle_predictions p
    WHERE p.verdict IN ('hit', 'partial', 'miss', 'no_data')
      AND p.id IN :ids
      AND (:expiry_from IS NULL OR p.expiry >= :expiry_from)
      AND (:expiry_to IS NULL OR p.expiry <= :expiry_to)
      AND (:after_expiry IS NULL OR p.expiry > :after_expiry
           OR (p.expiry = :after_expiry AND p.id > :after_id))
    ORDER BY p.expiry, p.id
    LIMIT :limit
"""
# More ids than this go in a script's own batches, not one IN list.
MAX_RESCORE_IDS = 50_000

# Needs migration op_rescores_no_data_20261203 (status / reason / evidence).
_RESCORE_INSERT_SQL = """
    INSERT INTO oracle_prediction_rescores (
        prediction_id, scoring_version, score_class, official,
        prior_verdict, prior_score_notes, status, verdict, reason,
        entry_price, actual_price, actual_move_pct, pnl_pct,
        price_session_date, price_source, price_pull_timestamp,
        expiry_rule, notes, evidence, rescored_at
    ) VALUES (
        :prediction_id, :scoring_version, :score_class, FALSE,
        :prior_verdict, :prior_score_notes, :status, :verdict, :reason,
        :entry_price, :actual_price, :actual_move_pct, :pnl_pct,
        :price_session_date, :price_source, :price_pull_timestamp,
        :expiry_rule, :notes, :evidence, :rescored_at
    )
    ON CONFLICT (prediction_id, scoring_version) DO NOTHING
"""
RESCORE_MIGRATION = "op_rescores_no_data_20261203"

_RESCORED_IDS_SQL = (
    "SELECT prediction_id FROM oracle_prediction_rescores WHERE scoring_version = :v"
)


def _evidence_json(result: RealizedOutcome) -> str:
    return json.dumps({
        "rule": result.rule_version,
        "graded_at": result.graded_at.isoformat(),
        "status": result.status,
        "reason": result.reason,
        "session_date": result.session_date.isoformat() if result.session_date else None,
        "close_in_entry_basis": result.close_in_entry_basis,
        "split_factor": result.split_factor,
        "vintages": [
            {"source": v.source, "obs_date": v.obs_date.isoformat(), "value": v.value,
             "received_at": _as_utc(v.received_at).isoformat()}
            for v in result.evidence
        ],
    }, sort_keys=True)


def _rescore_row(
    p: Prediction, prior_verdict: Any, prior_notes: Any, result: RealizedOutcome,
    version: str, rule: GradingRule,
) -> dict[str, Any]:
    verdict = result.status == STATUS_VERDICT
    close = result.close if verdict else None
    entry = None if entry_price_score_note(p.entry_price) else float(p.entry_price)
    return {
        "prediction_id": p.id, "scoring_version": version, "score_class": RESCORE_SCORE_CLASS,
        "prior_verdict": prior_verdict, "prior_score_notes": prior_notes,
        "status": result.status, "verdict": result.verdict,
        "reason": None if verdict else result.reason,
        "entry_price": entry,
        "actual_price": result.close_in_entry_basis if verdict else None,
        "actual_move_pct": round(result.move_pct, 4) if verdict else None,
        "pnl_pct": round(result.pnl_pct, 4) if verdict else None,
        "price_session_date": result.session_date,
        "price_source": close.source if close else None,
        "price_pull_timestamp": close.received_at if close else None,
        "expiry_rule": rule.version, "notes": result.stored_note,
        "evidence": _evidence_json(result), "rescored_at": result.graded_at,
    }


@dataclass
class RescoreRun:
    """What one :func:`rescore_predictions` run found (and appended)."""

    rule: str
    scoring_version: str
    rescored_at: datetime
    apply: bool
    counts: Counter = field(default_factory=Counter)
    transitions: Counter = field(default_factory=Counter)
    rows_appended: int = 0

    def summary(self) -> dict[str, Any]:
        return {
            "mode": "apply" if self.apply else "dry_run",
            "rule": self.rule,
            "scoring_version": self.scoring_version,
            "score_class": RESCORE_SCORE_CLASS,
            "rescored_at": self.rescored_at.isoformat(),
            "counts": dict(sorted(self.counts.items())),
            "transitions": dict(sorted(self.transitions.items())),
            "rows_appended": self.rows_appended,
        }


def rescore_predictions(
    engine: Engine,
    *,
    rule: GradingRule | str,
    scoring_version: str | None = None,
    expiry_from: date | None = None,
    expiry_to: date | None = None,
    now: datetime | None = None,
    grace_days: int = 4,
    apply: bool = False,
    chunk_size: int = 5000,
    market_factory: Callable[[Any], SettledMarket] | None = None,
    prediction_ids: Sequence[str] | None = None,
) -> RescoreRun:
    """Re-grade already graded predictions under ``rule``; project or append.

    The original row is never changed: ``oracle_predictions`` and
    ``oracle_models`` are not written. Every read shares one REPEATABLE READ,
    READ ONLY snapshot (PostgreSQL); a dry run writes nothing anywhere.
    ``apply=True`` appends one row per Verdict and per No data outcome to
    ``oracle_prediction_rescores`` (exploratory hindsight, never official;
    ON CONFLICT DO NOTHING), with ``status``, ``reason`` and ``evidence``
    (every close vintage the outcome stands on). Pending and Held outcomes
    are counted, not appended. ``apply`` needs the table in the shape
    migration ``op_rescores_no_data_20261203`` leaves (every column,
    constraint and append-only trigger, :mod:`evaluation.rescore_table`);
    otherwise the run raises before writing.

    ``prediction_ids`` limits the candidates to those ids (still only graded
    rows, still inside any expiry bounds). An id that is not a graded
    prediction is not a candidate and is not counted; the caller compares
    the counts with its own list. An empty list, or more than
    :data:`MAX_RESCORE_IDS` ids, is refused.
    """
    rule = _rule(rule)
    ids: list[str] | None = None
    if prediction_ids is not None:
        if isinstance(prediction_ids, str):
            raise ValueError("prediction_ids must be a sequence of ids, not one string")
        ids = sorted({str(i) for i in prediction_ids})
        if not ids:
            raise ValueError("prediction_ids is empty: nothing to rescore")
        if len(ids) > MAX_RESCORE_IDS:
            raise ValueError(f"prediction_ids has {len(ids)} ids; at most {MAX_RESCORE_IDS}")
    candidates = (
        text(_RESCORE_CANDIDATES_SQL) if ids is None
        else text(_RESCORE_CANDIDATES_BY_ID_SQL).bindparams(bindparam("ids", expanding=True))
    )
    known_at = _clock(now if now is not None else datetime.now(timezone.utc))
    if not isinstance(grace_days, int) or grace_days < 0:
        raise ValueError("grace_days must be a non-negative integer")
    version = scoring_version or rule.version
    market_factory = market_factory or PostgresSettledMarket
    run = RescoreRun(rule=rule.version, scoring_version=version, rescored_at=known_at,
                     apply=apply)
    pg = engine.dialect.name == "postgresql"
    cursor: tuple[Any, Any] = (None, None)
    with engine.connect() as conn:
        if pg:
            conn.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
        has_table = inspect(conn).has_table(RESCORE_TABLE)
        if apply:
            # Every postcondition of the migration, not just one column: a drifted or
            # half-applied table is never written to (evaluation.rescore_table).
            from evaluation.rescore_table import require_ready

            require_ready(conn)
        already = ({r[0] for r in conn.execute(text(_RESCORED_IDS_SQL), {"v": version})}
                   if has_table else set())
        inserts: list[dict[str, Any]] = []
        while True:
            params: dict[str, Any] = {
                "expiry_from": expiry_from, "expiry_to": expiry_to, "limit": int(chunk_size),
                "after_expiry": cursor[0], "after_id": cursor[1],
            }
            if ids is not None:
                params["ids"] = ids
            rows = conn.execute(candidates, params).fetchall()
            predictions = [_prediction(r[:10]) for r in rows]
            todo = [(p, r) for p, r in zip(predictions, rows) if p.id not in already]
            run.counts["already_rescored"] += len(predictions) - len(todo)
            snapshot = _snapshot(market_factory(conn), [p for p, _ in todo], known_at, rule)
            for p, r in todo:
                result = realize(p, snapshot, now=known_at, rule=rule, grace_days=grace_days)
                label = (result.verdict if result.status == STATUS_VERDICT
                         else f"{result.status}:{result.reason}" if result.reason else result.status)
                run.counts[label] += 1
                run.transitions[f"{r[10]}->{label}"] += 1
                if result.status in (STATUS_VERDICT, STATUS_NO_DATA):
                    inserts.append(_rescore_row(p, r[10], r[11], result, version, rule))
            if len(rows) < chunk_size:
                break
            cursor = (rows[-1][4], rows[-1][0])
        conn.rollback()
    run.counts["rows_to_append"] = len(inserts)
    if apply and inserts:
        with engine.begin() as conn:
            run.rows_appended = sum(
                conn.execute(text(_RESCORE_INSERT_SQL), row).rowcount or 0 for row in inserts)
    return run
