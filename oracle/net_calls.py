"""One net call per ticker, expiry and forecast day, from the Oracle's stored forecasts.

Moved with its logic unchanged out of ``analysis/daily_layout.py`` so that the daily layout and the net-call paper record
(``scripts/net_call_record.py``) read the same rule. The record pins this file's hash in
``docs/paper_log/net-call-record-v1.json``: once that record is open, a change here stops it and needs a version 2.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any
from zoneinfo import ZoneInfo

from evaluation.realized_outcomes import graded_side

NY = ZoneInfo("America/New_York")


def _clock(value: Any) -> datetime:
    """An aware UTC clock from a datetime or an ISO string. A naive one is refused, never assumed UTC."""
    at = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    if at.utcoffset() is None:
        raise ValueError("a stored forecast has a naive created_at")
    return at.astimezone(UTC)


def _day(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    return value if isinstance(value, date) else date.fromisoformat(str(value)[:10])


@dataclass(frozen=True)
class NetCall:
    """One ticker, one expiry, one forecast day: how the models' calls net out (``net_calls``)."""

    ticker: str
    expiry: date
    made_on: date                # the New York day the forecasts were made
    up: tuple[Any, ...]          # the calls that count, one row per distinct call
    down: tuple[Any, ...]
    rows: tuple[Any, ...]        # every stored forecast behind the line, newest first
    abstained: int = 0           # models whose newest row is an abstention, after a call earlier that day
    complete: bool = True        # False when the row limit cut into this forecast day

    @property
    def net(self) -> str | None:
        n_up, n_down = len(self.up), len(self.down)
        if 3 * max(n_up, n_down) <= 2 * (n_up + n_down):
            return None
        return "UP" if n_up > n_down else "DOWN"


def net_calls(rows: list[Any], *, cut_day: date | None = None) -> list[NetCall]:
    """The stored rows as one call per ticker, expiry and forecast day. Display only.

    ``rows`` holds the abstentions too: a model's newest row in the group replaces its earlier ones (passes repeat
    through the day), so a model that changed its mind counts once, on its last side, and one whose newest row is an
    abstention has no vote. An abstention speaks for its own model, ticker, expiry and day only, and a group of
    nothing else makes no line. ``cut_day`` is the oldest day of a window the row limit cut: its lines are marked.

    One vote per idea: a model that stored both sides at one instant has no vote, and calls equal in side, entry, target and confidence are one call whichever model names they carry.
    The net side needs more than two thirds of the votes, so 1-1, 2-1, 3-2 and 51-48 all read as no net call.
    Confidences are never averaged or netted: each is one model's own claim about its own target, not a probability
    that the price rises, so only their range is shown. Models share inputs, so votes are not independent evidence."""
    groups: dict[tuple[str, date, date], list[Any]] = {}
    for r in rows:
        made_on = _clock(r.created_at).astimezone(NY).date()
        groups.setdefault((str(r.ticker), _day(r.expiry), made_on), []).append(r)
    out = []
    for (ticker, expiry, made_on), members in groups.items():
        forecasts = [r for r in members if r.direction != "NONE"]
        if not forecasts:
            continue
        called = {str(r.model_name) for r in forecasts}
        members.sort(key=lambda r: (_clock(r.created_at), str(r.id)), reverse=True)
        by_model: dict[str, list[Any]] = {}
        for r in members:
            said = by_model.setdefault(str(r.model_name), [])
            if not said or _clock(r.created_at) == _clock(said[0].created_at):
                said.append(r)
        sides: dict[str, dict[tuple, Any]] = {"CALL": {}, "PUT": {}}
        abstained = 0
        for model, said in by_model.items():
            abstained += model in called and any(r.direction == "NONE" for r in said)
            side = graded_side(said[0].direction)
            if side and all(graded_side(r.direction) == side for r in said):
                r = said[0]
                sides[side].setdefault((r.entry_price, r.target_price, r.confidence), r)
        out.append(NetCall(ticker, expiry, made_on, tuple(sides["CALL"].values()), tuple(sides["PUT"].values()),
                           tuple(r for r in members if r.direction != "NONE"), abstained, made_on != cut_day))
    # Newest forecast day first, then net calls, then the most votes on the net side: the order the record
    # supports, not a ranking by quality.
    out.sort(key=lambda c: (-c.made_on.toordinal(), c.net is None, -max(len(c.up), len(c.down)), c.ticker, c.expiry))
    return out
