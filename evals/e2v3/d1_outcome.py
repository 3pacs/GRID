"""Outcome returns for forward D1 (D0 contract §10.9 rule 8, "Return basis"): pure arithmetic on raw bars.

Each return is the total return from the entry open (day +1) to the exit close (day +h), for the stock, its sector
ETF and SPY alike, from raw Tiingo daily bars (open, close, cash dividend, split factor; adjusted prices are never
read). A split or a cash dividend counts only if its ex-date is after the entry session and on or before the exit
session: one whose ex-date is the entry session is already in the entry open. A counted split multiplies the
shares held by its factor (new shares per old share), which is the same as scaling every earlier price down. A
counted cash dividend is reinvested at the close of its ex-date. So, holding one share bought at the entry open::

    shares = 1
    for each session u after the entry session, through the exit session:
        shares = shares * split_u
        shares = shares + shares * div_u / close_u
    return = shares * close_exit / open_entry - 1

Each step multiplies the position by (close_u + div_u) / (close_{u-1} / split_u), the daily return of rule 5.

Day +h is the h-th session actually held after day 0 (owner ruling 1, 2026-12-17). Sessions are counted as they
happened, never as calendar slots. The record's ``entry_date`` and ``exit_date`` are the plan, from the calendar at
D. An unscheduled closure inside the span pushes the exit one held session later and keeps the event.

The caller gives two things:
* the sessions actually held: the exchange calendar at the look (never the dates of stored bars, or a missing bar
  would move the exit), from day 0 or earlier through at least the held day +h;
* the bars it is allowed to use: for each key, the first version stored in ``d1_price_bars`` that has its receipts
  (rule 8, "Which version").

:func:`held_span` takes the first h held sessions after day 0. This module does not choose versions, read a store or
decide maturity.

A bar missing from the span makes the horizon ``UNAVAILABLE`` (``missing_bar``). That covers a SPY or sector-ETF bar
too (owner ruling 5: bars are retried until the look and the morning check flags the gaps; both happen outside this
rule). A company that stopped trading before its exit session is also ``UNAVAILABLE``, with the cause stated by a
filing stored by the look (acquired, delisted or unknown). Like any outcome exclusion, it is reported apart by cause
(rule 8; owner ruling 3). A stored bar that cannot be a raw daily
bar (no entry open, a non-positive price or split factor, a negative dividend, a value that is not a finite decimal)
is ``UNAVAILABLE`` too, as ``unreadable_bar``: the first stored version is the one used and is never replaced
(rule 8), so it cannot be priced, and one bad bar must not stop the cell's one look. Each cause is counted apart.

Arithmetic is decimal (34 significant digits), so the result does not depend on float order; it is converted to
float only for the cell's bootstrap.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Context, Decimal

from evals.e2v3.d1_stream import READ, Decision

CTX = Context(prec=34)
RESOLVED = "RESOLVED"
UNAVAILABLE = "UNAVAILABLE"
STOP_CAUSES = ("acquired", "delisted", "unknown")
MISSING_BAR = "missing_bar"
UNREADABLE_BAR = "unreadable_bar"


class BarError(ValueError):
    """A bar that cannot be a raw daily bar (a contract break by the caller, not an outcome)."""


@dataclass(frozen=True)
class Bar:
    open_price: Decimal | None
    close: Decimal
    div_cash: Decimal = Decimal(0)
    split_factor: Decimal = Decimal(1)


@dataclass(frozen=True)
class Outcome:
    """One event x horizon outcome: returns when ``RESOLVED``, a cause when ``UNAVAILABLE``."""

    prediction_id: str
    state: str
    stock: Decimal | None = None
    sector_etf: Decimal | None = None
    spy: Decimal | None = None
    cause: str | None = None
    #: The held day +h the outcome was computed to (owner ruling 1); the cell checks it against its own calendar.
    exit_session: date | None = None


def _check(bar: Bar, *, entry: bool) -> None:
    values = [bar.close, bar.div_cash, bar.split_factor] + ([bar.open_price] if entry else [])
    if any(not isinstance(v, Decimal) or not v.is_finite() for v in values):
        raise BarError("a bar value is missing or not a finite decimal")
    if bar.close <= 0 or bar.split_factor <= 0 or bar.div_cash < 0 or (entry and bar.open_price <= 0):
        raise BarError("a bar has a non-positive price or split factor, or a negative dividend")


def total_return(bars: Mapping[date, Bar], sessions: Sequence[date]) -> Decimal:
    """Total return from the open of ``sessions[0]`` to the close of ``sessions[-1]``.

    Raises ``KeyError`` (with the session) when a bar of the span is missing, :class:`BarError` for a bar that
    cannot be read."""
    if not sessions or list(sessions) != sorted(set(sessions)):
        raise ValueError("sessions must be a non-empty ascending list of distinct dates")
    first = bars[sessions[0]]
    _check(first, entry=True)
    shares = Decimal(1)
    for day in sessions[1:]:
        bar = bars[day]
        _check(bar, entry=False)
        shares = CTX.multiply(shares, bar.split_factor)
        if bar.div_cash:
            shares = CTX.add(shares, CTX.divide(CTX.multiply(shares, bar.div_cash), bar.close))
    last = bars[sessions[-1]]
    return CTX.subtract(CTX.divide(CTX.multiply(shares, last.close), first.open_price), Decimal(1))


def held_span(day0: date, horizon: int, held: Sequence[date]) -> list[date]:
    """Days +1 .. +h: the first ``horizon`` sessions of ``held`` (sessions actually held) after day 0.

    Raises ``ValueError`` when ``held`` is not ascending and distinct, does not hold day 0 (always a regular session,
    §5.1, so a calendar that starts after it would shift every exit unseen), or holds fewer than ``horizon`` sessions
    after day 0 (the horizon is not complete)."""
    if list(held) != sorted(set(held)):
        raise ValueError("held sessions must be an ascending list of distinct dates")
    if day0 not in held:
        raise ValueError("day 0 must be a held session: the calendar must start on or before day 0")
    span = [day for day in held if day > day0][:horizon]
    if len(span) != horizon:
        raise ValueError(f"fewer than {horizon} held sessions after day 0: the horizon is not complete")
    return span


def outcome(decision: Decision, held: Sequence[date], stock: Mapping[date, Bar], sector_etf: Mapping[date, Bar],
            spy: Mapping[date, Bar], *, stopped: str | None = None) -> Outcome:
    """The outcome of one read event's horizon over the sessions actually held (:func:`held_span`).

    ``stopped`` is the cause, from a filing stored by the look, when the company stopped trading before its exit
    session."""
    if decision.cls != READ:
        raise ValueError("only a read event has an outcome")
    sessions = held_span(decision.day0, decision.horizon, held)
    exit_session = sessions[-1]
    if stopped is not None:
        if stopped not in STOP_CAUSES:
            raise ValueError(f"stopped must be one of {STOP_CAUSES}")
        return Outcome(decision.prediction_id, UNAVAILABLE, cause=stopped, exit_session=exit_session)
    try:
        r_stock, r_etf, r_spy = (total_return(b, sessions) for b in (stock, sector_etf, spy))
    except KeyError:
        return Outcome(decision.prediction_id, UNAVAILABLE, cause=MISSING_BAR, exit_session=exit_session)
    except BarError:
        return Outcome(decision.prediction_id, UNAVAILABLE, cause=UNREADABLE_BAR, exit_session=exit_session)
    return Outcome(decision.prediction_id, RESOLVED, stock=r_stock, sector_etf=r_etf, spy=r_spy,
                   exit_session=exit_session)
