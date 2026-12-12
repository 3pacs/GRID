"""Offline admission contract for a future private, in-memory Schwab capture owner.

No HTTP, cache, persistence, configuration, or consumer activation. The producer
must separately validate Schwab identity and source provenance before building
an envelope. Current coverage is explicit, not inferred from the data's size.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal


@dataclass(frozen=True)
class OneMinuteScope:
    symbol: str
    session: str
    start: datetime
    end: datetime  # exclusive
    extended: bool


@dataclass(frozen=True)
class OneMinuteReceipt:
    scope: OneMinuteScope
    captured_at: datetime
    feed: Literal["schwab"] = "schwab"
    entitlement: Literal["private"] = "private"


def _window_ok(x: OneMinuteScope) -> bool:
    return (
        type(x.symbol) is str and bool(x.symbol) and type(x.extended) is bool
        and type(x.session) is str and bool(x.session)
        and _clock_ok(x.start) and _clock_ok(x.end) and x.start < x.end
    )


def _clock_ok(x: datetime) -> bool:
    return isinstance(x, datetime) and x.utcoffset() is not None


def can_share_one_minute(
    receipt: OneMinuteReceipt,
    need: OneMinuteScope,
    *,
    as_of: datetime,
    max_age: timedelta,
) -> bool:
    """Admit private provenance, coverage and receipt time; not bar completeness.

    A wider extended-hours window can satisfy a regular-hours request only
    after that consumer filters and validates its own completed bars. This
    never refreshes an old candle, rebases the capture, or admits future data.
    """
    have = receipt.scope
    if not (
        _window_ok(have) and _window_ok(need) and _clock_ok(as_of)
        and _clock_ok(receipt.captured_at) and isinstance(max_age, timedelta)
        and timedelta(0) < max_age and receipt.feed == "schwab"
        and receipt.entitlement == "private"
    ):
        return False
    return (
        have.symbol == need.symbol and have.session == need.session
        and (have.extended or not need.extended)
        and have.start <= need.start and need.end <= have.end
        and have.end <= receipt.captured_at <= as_of
        and as_of - receipt.captured_at <= max_age
    )


def project_cash_history(
    body: dict,
    receipt: OneMinuteReceipt,
    need: OneMinuteScope,
    *,
    as_of: datetime,
    max_age: timedelta,
) -> dict | None:
    """Narrow a proven private superset for the existing cash-only parser.

    Preserve duplicate and malformed-in-window observations for its validator.
    Return None for unproven provenance/scope; an empty valid projection doesn't
    imply completeness or terminate a consumer's missing-bar retry.
    """
    if need.extended or not can_share_one_minute(receipt, need, as_of=as_of, max_age=max_age):
        return None
    if type(body) is not dict or body.get("symbol") != need.symbol:
        return None
    candles = body.get("candles")
    if type(candles) is not list or len(candles) > 32_768:
        return None
    start = int(need.start.timestamp() * 1000)
    end = int(need.end.timestamp() * 1000)
    projected = [
        dict(row) for row in candles
        if type(row) is dict and type(row.get("datetime")) is int
        and start <= row["datetime"] < end
    ]
    if len(projected) > 1_500:
        return None
    return {"symbol": need.symbol, "candles": projected}
