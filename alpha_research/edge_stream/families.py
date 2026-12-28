"""Rule families the stream may register (the order it registers them in is
:mod:`template_queue`, which no registration's hash covers).

A family is code: its decision, direction rule, entry and exit are fixed here and its
source is hashed into every registration (``code_sha256``); a look whose family code
changed after registration is abandoned, never run on different code. The hash covers
the family's own class, the shared code in this module and the other evaluation
modules, but not the other families' classes or the ``FAMILIES`` registry: adding or
changing one family abandons no other family's registration. A new family is
a reviewed PR. Proposals from other agents (``inbox/*.json``) may only parameterise an
existing family (instruments, group, lane), and pass the same gate.

Every family hands its rule bars that end before the decision minute
(:func:`decision_bars`), and :func:`assert_no_lookahead` checks it: Polygon bars are
not GRID DB rows, so ``store/pit.py`` cannot guard them; this does.
"""

from __future__ import annotations

import ast
import hashlib
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

from . import policy as P

Bar = tuple


class LookaheadError(AssertionError):
    pass


def decision_bars(bars: list[Bar], decision_hm: str) -> list[Bar]:
    """Bars that have closed by ``decision_hm`` (a bar starting at m closes at m + 1 min)."""
    return [b for b in bars if _plus1(b[0]) <= decision_hm]


def assert_no_lookahead(bars: list[Bar], decision_hm: str) -> None:
    late = [b[0] for b in bars if _plus1(b[0]) > decision_hm]
    if late:
        raise LookaheadError(f"bars after the {decision_hm} decision: {late[:3]}")


def _plus1(hm: str) -> str:
    h, m = int(hm[:2]), int(hm[3:]) + 1
    return f"{h + m // 60:02d}:{m % 60:02d}"


def close_at(bars: list[Bar], hm: str, max_age_min: int) -> float | None:
    """Close of the last bar starting at or before ``hm`` and no more than ``max_age_min`` earlier."""
    h, m = int(hm[:2]), int(hm[3:])
    floor_m = h * 60 + m - max_age_min
    floor = f"{floor_m // 60:02d}:{floor_m % 60:02d}"
    pick = None
    for b in bars:
        if floor <= b[0] <= hm:
            pick = b
    return None if pick is None else float(pick[4])


@dataclass(frozen=True)
class IntradayMomentum:
    """IM1: the first half hour's direction predicts the last half hour's."""

    id: str = "IM1"
    version: int = 1
    mechanism: str = (
        "Market intraday momentum: the return from the prior close to 10:00 ET predicts the return over the "
        "last half hour of the session. Channels: late-informed and infrequently rebalancing traders act at the "
        "close, and hedgers of short-gamma positions (leveraged ETFs, option dealers) trade in the direction of "
        "the day's move near the close."
    )
    citation: str = (
        "Gao, Han, Li & Zhou (2018), Market intraday momentum, JFE 129(2) 394-414; "
        "Baltussen, Da, Lammers & Martens (2021), Hedging demand and market intraday momentum, JFE 142(1) 377-403"
    )
    direction_rule: str = "long when prior-close -> 10:00 ET return > 0, short when < 0, no trade when 0"
    direction_inputs: tuple[str, ...] = ("ret_prior_close_to_1000",)
    horizon: str = "intraday"
    first_hm: str = "09:59"  # bar starting 09:59 closes at 10:00
    decision_hm: str = "15:30"
    entry_hm: str = "15:29"  # entry at the close of the 15:29 bar (15:30 price)
    exit_hm: str = "15:59"   # exit at the close of the 15:59 bar (16:00 price; MOC-executable)
    max_age_min: int = 4
    max_gap_move: float = 0.25  # |move| above this between bars = a basis jump (split), session skipped
    account: str = "schwab"
    instrument_kind: str = "shares"
    exit_kind: str = "rth_bar_close"
    sides: str = "both"
    directional: bool = True
    max_fires_per_session: int = 1

    def direction(self, state: dict) -> int:
        r = state["ret_prior_close_to_1000"]
        return 1 if r > 0 else (-1 if r < 0 else 0)

    def direction_probe(self) -> tuple[dict, dict]:
        """Two states at the same clock that must give different directions (gate G2)."""
        return ({"ret_prior_close_to_1000": 0.004, "time_of_day": "15:30"},
                {"ret_prior_close_to_1000": -0.004, "time_of_day": "15:30"})

    def spec(self) -> dict:
        return {
            "decision": f"at {self.decision_hm} ET, from bars closed by then",
            "entry": f"close of the {self.entry_hm} bar (age <= {self.max_age_min} min)",
            "exit": f"close of the {self.exit_hm} bar (age <= {self.max_age_min} min)",
            "skip": "no prior full-session close, a missing 10:00/15:30/16:00 price, zero first-half-hour return",
            "net": "side x (exit/entry - 1) - (cost_per_side(entry) + cost_per_side(exit)) as a fraction",
            "always_long_net": "(exit/entry - 1) - the same costs",
        }

    def session_trade(self, prev_bars: list[Bar], bars: list[Bar], instrument: str, session: str) -> dict | None:
        prior_close = close_at(prev_bars, "15:59", self.max_age_min)
        exit_px = close_at(bars, self.exit_hm, self.max_age_min)
        if prior_close is None or exit_px is None:
            return None  # not a full pair of sessions (early close, thin instrument)
        seen = decision_bars(bars, self.decision_hm)
        assert_no_lookahead(seen, self.decision_hm)
        p1000 = close_at(seen, self.first_hm, self.max_age_min)
        entry = close_at(seen, self.entry_hm, self.max_age_min)
        if p1000 is None or entry is None:
            return None
        if abs(p1000 / prior_close - 1.0) > self.max_gap_move or abs(exit_px / entry - 1.0) > self.max_gap_move:
            return None  # a split/adjustment-basis jump between cached sessions, not a market move
        side = self.direction({"ret_prior_close_to_1000": p1000 / prior_close - 1.0})
        if side == 0:
            return None
        cost = P.cost_per_side(instrument, entry) + P.cost_per_side(instrument, exit_px)
        move = exit_px / entry - 1.0
        return {
            "session": session, "instrument": instrument, "side": side,
            "entry": entry, "exit": exit_px, "r_first": p1000 / prior_close - 1.0,
            "gross": side * move, "cost_rt": cost, "net": side * move - cost, "always_long_net": move - cost,
        }

    def needed(self, bars: list[Bar]) -> bool:
        """Presence-only check (no price compared): the session has the bars a trade needs."""
        return all(close_at(bars, hm, self.max_age_min) is not None
                   for hm in (self.first_hm, self.entry_hm, self.exit_hm))


def iso_week(day: str) -> str:
    y, w, _ = date.fromisoformat(day).isocalendar()
    return f"{y}-W{w:02d}"


def reaction_day(accepted_et: str, sessions: list[str]) -> str | None:
    """The first session whose close comes after the filing was accepted: the same day when
    accepted before 16:00 ET on a session day, else the next session. ``sessions`` ascending."""
    when = datetime.fromisoformat(accepted_et)
    day, before_close = when.date().isoformat(), when.strftime("%H:%M") < "16:00"
    for s in sessions:
        if s > day or (s == day and before_close):
            return s
    return None


@dataclass(frozen=True)
class EarningsContamination:
    """EC1: an earnings reaction the market's own move hid keeps going for three weeks."""

    id: str = "EC1"
    version: int = 1
    kind: str = "event"
    mechanism: str = (
        "Post-earnings-announcement drift is larger when investors are distracted. On a day the whole market "
        "moves hard, a company's own earnings news is under-weighted: its raw return looks small or even has "
        "the wrong sign because the market move sits on top of it. The return measured against the market on "
        "the reaction day carries the news, and the under-reaction is corrected over the following weeks. "
        "The rule trades that market-adjusted reaction only when the market moved the other way."
    )
    citation: str = (
        "Bernard & Thomas (1989), Post-earnings-announcement drift, J. Accounting Research 27 (Suppl.) 1-36; "
        "Hirshleifer, Lim & Teoh (2009), Driven to distraction: extraneous events and underreaction to earnings "
        "news, J. Finance 64(5) 2289-2325; Kottimukkalur (2019), Attention to market information and "
        "underreaction to earnings on market moving days, JFQA 54(6) 2493-2516; Brandt, Kishore, Santa-Clara & "
        "Venkatachalam (2008), Earnings announcements are full of surprises (announcement-return drift)"
    )
    direction_rule: str = (
        "long when the reaction day's stock return minus SPY's return is >= +2 % and SPY's return is <= -0.75 %; "
        "short when it is <= -2 % and SPY's return is >= +0.75 %; no trade otherwise"
    )
    direction_inputs: tuple[str, ...] = ("reaction_day_market_adjusted_return", "reaction_day_market_return")
    horizon: str = "multiday"
    residual_min: float = 0.02
    market_min: float = 0.0075
    hold_sessions: int = 15
    min_gap_days: int = 40          # one event per company per 40 days (a second 2.02 filing is the same news)
    events_lookback_days: int = 45  # filings read before the window, only to apply the 40-day rule
    warmup_days: int = 10           # daily bars read before the window, only for the prior close
    max_gap_move: float = 0.35      # a larger one-day move inside a trade = split basis jump; trade skipped
    account: str = "schwab"
    instrument_kind: str = "shares"
    exit_kind: str = "close_auction"
    sides: str = "both"
    directional: bool = True
    max_fires_per_session: int = 1
    history_start: str = "2026-01-02"        # the years before are reserved (policy prior consumption)
    forward_n_target_sessions: int = 250     # a forward look needs a year of events, not 100 sessions
    decision: str = "reaction-day close"
    entry: str = "next session open"

    @property
    def hedge(self) -> str:
        return P.HEDGE_INSTRUMENT

    def direction(self, state: dict) -> int:
        resid, market = state["reaction_day_market_adjusted_return"], state["reaction_day_market_return"]
        if resid >= self.residual_min and market <= -self.market_min:
            return 1
        if resid <= -self.residual_min and market >= self.market_min:
            return -1
        return 0

    def direction_probe(self) -> tuple[dict, dict]:
        """Two states at the same clock that must give different directions (gate G2)."""
        return ({"reaction_day_market_adjusted_return": 0.04, "reaction_day_market_return": -0.012,
                 "time_of_day": "16:00"},
                {"reaction_day_market_adjusted_return": -0.04, "reaction_day_market_return": 0.012,
                 "time_of_day": "16:00"})

    def spec(self) -> dict:
        return {
            "event": "an 8-K with Item 2.02 (SEC EDGAR submissions API), timed by its acceptance time (UTC, "
                     f"converted to Eastern); one event per company per {self.min_gap_days} days (the earliest)",
            "reaction_day": "the first session whose close is after acceptance (same day if accepted before 16:00 ET)",
            "decision": "at the reaction day's close, from that close and the prior session's close of the stock "
                        f"and {self.hedge}",
            "entry": f"open of the next session: the stock on the rule's side, {self.hedge} on the other side, "
                     "equal notional",
            "exit": f"close of the session {self.hold_sessions} sessions after the reaction day, both legs",
            "skip": "no signal; a missing bar on any session from the prior close to the exit; a one-day move "
                    f"above {self.max_gap_move:.0%} inside the trade (split basis); hold not finished inside the "
                    "window; filings of the company not readable whole",
            "net": "side x ((stock exit/entry - 1) - (hedge exit/entry - 1)) - (four per-side cost floors + "
                   "short carry on calendar days held)",
            "always_long_net": "(stock exit/entry - 1) - (hedge exit/entry - 1) - the same costs",
            "resampling_unit": "ISO week of entry (written in each trade's 'session' field)",
            "warm_up": f"reads {self.warmup_days} days of bars and {self.events_lookback_days} days of filings "
                       "before the window, as inputs only",
        }

    def event_trade(self, instrument: str, event: dict, sessions: list[str], stock: dict[str, tuple],
                    hedge: dict[str, tuple]) -> tuple[dict | None, str]:
        """(trade, "") or (None, reason). ``stock`` / ``hedge``: {day: (open, close)}; ``sessions`` ascending."""
        d0 = reaction_day(event["accepted_et"], sessions)
        if d0 is None:
            return None, "no_reaction_session"
        i = sessions.index(d0)
        if i == 0:
            return None, "no_prior_session"
        if i + self.hold_sessions >= len(sessions):
            return None, "hold_incomplete"
        prior, d1, dx = sessions[i - 1], sessions[i + 1], sessions[i + self.hold_sessions]
        # the decision is handed only the bars up to the reaction day, and checks it
        decided = self.decide({d: b for d, b in stock.items() if d <= d0},
                              {d: b for d, b in hedge.items() if d <= d0}, prior, d0)
        if isinstance(decided, str):
            return None, decided
        side, r_stock, r_market = decided
        path = sessions[i:i + self.hold_sessions + 1]
        if any(d not in stock or d not in hedge for d in path):
            return None, "missing_bars"
        closes = [stock[d][1] for d in path]
        if abs(stock[d1][0] / stock[d0][1] - 1.0) > self.max_gap_move \
                or any(abs(b / a - 1.0) > self.max_gap_move for a, b in zip(closes, closes[1:])):
            return None, "basis_jump"
        entry, exit_px = stock[d1][0], stock[dx][1]
        h_entry, h_exit = hedge[d1][0], hedge[dx][1]
        days_held = (date.fromisoformat(dx) - date.fromisoformat(d1)).days
        cost = (P.cost_per_side(instrument, entry) + P.cost_per_side(instrument, exit_px)
                + P.cost_per_side(self.hedge, h_entry) + P.cost_per_side(self.hedge, h_exit)
                + P.SHORT_CARRY_ANNUAL * days_held / 365.0)
        move = (exit_px / entry - 1.0) - (h_exit / h_entry - 1.0)
        return {
            "session": iso_week(d1), "instrument": instrument, "side": side,
            "accession": event.get("accession"), "accepted_et": event["accepted_et"],
            "reaction_day": d0, "entry_day": d1, "exit_day": dx,
            "r_stock": r_stock, "r_market": r_market, "residual": r_stock - r_market,
            "entry": entry, "exit": exit_px, "hedge_entry": h_entry, "hedge_exit": h_exit,
            "gross": side * move, "cost_rt": cost, "net": side * move - cost, "always_long_net": move - cost,
        }, ""

    def decide(self, seen_stock: dict[str, tuple], seen_hedge: dict[str, tuple], prior: str,
               d0: str) -> tuple[int, float, float] | str:
        """(side, stock return, market return) from closes up to the reaction day, or a skip reason.
        Raises :class:`LookaheadError` if handed any bar after the reaction day."""
        late = sorted(d for d in (*seen_stock, *seen_hedge) if d > d0)
        if late:
            raise LookaheadError(f"bars after the {d0} decision: {late[:3]}")
        if any(d not in seen_stock or d not in seen_hedge for d in (prior, d0)):
            return "missing_bars"
        r_stock = seen_stock[d0][1] / seen_stock[prior][1] - 1.0
        r_market = seen_hedge[d0][1] / seen_hedge[prior][1] - 1.0
        if abs(r_stock) > self.max_gap_move:
            return "basis_jump"
        side = self.direction({"reaction_day_market_adjusted_return": r_stock - r_market,
                               "reaction_day_market_return": r_market})
        return "no_signal" if side == 0 else (side, r_stock, r_market)

    def company_events(self, events: list[dict]) -> list[dict]:
        """One event per company per ``min_gap_days``: the earliest of each cluster. Ascending."""
        kept: list[dict] = []
        for e in sorted(events, key=lambda e: (e["accepted_et"], e.get("accession") or "")):
            if kept and (datetime.fromisoformat(e["accepted_et"]) - datetime.fromisoformat(kept[-1]["accepted_et"])
                         ).days < self.min_gap_days:
                continue
            kept.append(e)
        return kept

    def collect(self, instruments: list[str], start: date, end: date, daily, events) -> dict:
        """Every trade of the window ``[start, end)``: reaction day on or after ``start``, exit before
        ``end``. Returns trades, skip counts by reason, instruments left out, and the inputs read."""
        from_bars = start - timedelta(days=self.warmup_days)
        hedge_bars = daily.daily(self.hedge, from_bars, end, require_complete=True)
        hedge = {b[0]: (b[1], b[2]) for b in hedge_bars}
        sessions = sorted(hedge)
        trades, skipped, left_out, used = [], {}, {}, {"bars": {self.hedge: [list(b) for b in hedge_bars]},
                                                      "events": {}}
        for t in instruments:
            found = events.events(t, start - timedelta(days=self.events_lookback_days), end)
            if found is None:
                left_out[t] = "filings_unreadable"
                continue
            bars = daily.daily(t, from_bars, end)
            used["events"][t] = found
            used["bars"][t] = [list(b) for b in bars]
            stock = {b[0]: (b[1], b[2]) for b in bars}
            for e in self.company_events(found):
                d0 = reaction_day(e["accepted_et"], sessions)
                if d0 is None or d0 < start.isoformat():
                    continue  # before the window (read only for the 40-day rule) or not yet reacted
                trade, why = self.event_trade(t, e, sessions, stock, hedge)
                if trade is None:
                    skipped[why] = skipped.get(why, 0) + 1
                else:
                    trades.append(trade)
        trades.sort(key=lambda x: (x["entry_day"], x["instrument"]))
        return {"trades": trades, "skipped": skipped, "left_out": left_out, "used": used, "sessions": sessions}


def _minutes(hm: str) -> int:
    return int(hm[:2]) * 60 + int(hm[3:])


def _hm(minutes: int) -> str:
    return f"{minutes // 60:02d}:{minutes % 60:02d}"


def five_minute(bars: list[Bar]) -> list[tuple]:
    """1-minute RTH bars -> 5-minute bars ``(start_hm, open, high, low, close, minutes)`` on the
    09:30 grid. A 5-minute bar starting at S closes at S + 5 (its last minute bar starts at S + 4)."""
    out: dict[int, list] = {}
    for b in bars:
        m = _minutes(b[0])
        slot = 570 + (m - 570) // 5 * 5
        cur = out.get(slot)
        if cur is None:
            out[slot] = [b[1], b[2], b[3], b[4], 1]
        else:
            cur[1], cur[2], cur[3], cur[4] = max(cur[1], b[2]), min(cur[2], b[3]), b[4], cur[4] + 1
    return [(_hm(s), *v) for s, v in sorted(out.items())]


def _percentile(xs: list[float], q: float) -> float:
    """Linear-interpolation percentile (numpy's default), ``q`` in [0, 100]."""
    s = sorted(xs)
    if not s:
        raise ValueError("empty")
    pos = (len(s) - 1) * q / 100.0
    lo = int(pos)
    hi = min(lo + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (pos - lo)


def _median(xs: list[float]) -> float:
    return _percentile(xs, 50.0)


@dataclass(frozen=True)
class _RangeSpike:
    """Shared rule of RS1 (fade) and RS2 (follow): the first 5-minute bar of the session whose
    high-low range is at least ``spike_mult`` times the median range of the same clock slot over
    the prior ``lookback_sessions`` sessions. ``sign`` is +1 to follow the spike bar, -1 to fade it."""

    id: str = "RS0"
    version: int = 1
    kind: str = "window"
    sign: int = 0
    mechanism: str = ""
    citation: str = (
        "Admati & Pfleiderer (1988), A theory of intraday patterns, RFS 1(1) 3-40 (time-of-day volume and "
        "volatility); Andersen & Bollerslev (1997), Intraday periodicity and volatility persistence, JEF 4 115-158 "
        "(range normalised by its own time-of-day profile); Nagel (2012), Evaporating liquidity, RFS 25(7) "
        "2005-2039 (reversal as the price of liquidity provision); source idea: gabartuu's TradingView "
        "time-of-day range-spike scripts (X, 2026-12), untested there"
    )
    direction_inputs: tuple[str, ...] = ("spike_bar_direction",)
    horizon: str = "intraday"
    lookback_sessions: int = 60
    min_slot_sessions: int = 40     # a slot's median needs this many prior sessions with that slot
    warmup_days: int = 100          # calendar days of bars read before the window: >= 60 sessions
    spike_mult: float = 3.0
    first_slot: str = "09:30"       # spike bars start 09:30..15:20 (close 09:35..15:25)
    last_slot: str = "15:20"
    hold_min: int = 30              # entry at the open of the next bar, exit at the close 30 min later
    max_age_min: int = 4
    max_gap_move: float = 0.25
    account: str = "schwab"
    instrument_kind: str = "shares"
    exit_kind: str = "rth_bar_close"
    sides: str = "both"
    directional: bool = True
    max_fires_per_session: int = 1
    forward_n_target_sessions: int = 250
    decision: str = "close of the spike bar"
    entry: str = "open of the next minute bar"

    @property
    def direction_rule(self) -> str:
        verb = "follow" if self.sign > 0 else "fade"
        return (f"{verb} the first 5-minute bar whose range is >= {self.spike_mult}x the median range of its clock "
                f"slot over the prior {self.lookback_sessions} sessions: side = {self.sign:+d} x sign(close - open) "
                "of that bar; no trade on a doji")

    def direction(self, state: dict) -> int:
        d = state["spike_bar_direction"]
        return self.sign * (1 if d > 0 else (-1 if d < 0 else 0))

    def direction_probe(self) -> tuple[dict, dict]:
        return ({"spike_bar_direction": 1, "time_of_day": "11:00"},
                {"spike_bar_direction": -1, "time_of_day": "11:00"})

    def spec(self) -> dict:
        return {
            "bars": "5-minute bars on the 09:30 grid, built from Polygon 1-minute RTH bars",
            "spike": f"bar range (high - low) / open >= {self.spike_mult} x the median of the same slot's range over "
                     f"the prior {self.lookback_sessions} sessions (slot needs {self.min_slot_sessions}); spike bars "
                     f"start {self.first_slot}..{self.last_slot}; first spike of the session only",
            "decision": "at the spike bar's close, from bars closed by then and prior sessions only",
            "entry": "open of the minute bar starting at the spike bar's close",
            "exit": f"close of the minute bar starting {self.hold_min - 1} min after entry (age <= {self.max_age_min})",
            "skip": "no spike; a doji spike bar; missing entry/exit price; a basis jump",
            "net": "side x (exit/entry - 1) - (cost_per_side(entry) + cost_per_side(exit)) as a fraction",
            "always_long_net": "(exit/entry - 1) - the same costs",
        }

    def slot_medians(self, history: list[list[Bar]]) -> dict[str, float]:
        ranges: dict[str, list[float]] = {}
        for bars in history[-self.lookback_sessions:]:
            for b in five_minute(bars):
                if b[5] == 5 and b[1] > 0:
                    ranges.setdefault(b[0], []).append((b[2] - b[3]) / b[1])
        return {s: _median(v) for s, v in ranges.items() if len(v) >= self.min_slot_sessions}

    def window_trade(self, history: list[list[Bar]], bars: list[Bar], instrument: str, session: str) -> dict | None:
        """The session's trade, from ``history`` (prior sessions' 1-minute bars, oldest first) and the
        session's bars. Only bars closed by the decision reach the rule (checked)."""
        med = self.slot_medians(history)
        if not med:
            return None
        lo, hi = _minutes(self.first_slot), _minutes(self.last_slot)
        for fb in five_minute(bars):
            start = _minutes(fb[0])
            if not lo <= start <= hi or fb[5] != 5 or fb[0] not in med or fb[1] <= 0:
                continue
            decision_hm = _hm(start + 5)
            seen = decision_bars(bars, decision_hm)
            assert_no_lookahead(seen, decision_hm)
            last = five_minute(seen)[-1]
            if last[0] != fb[0] or (last[2] - last[3]) / last[1] < self.spike_mult * med[fb[0]]:
                continue
            side = self.direction({"spike_bar_direction": last[4] - last[1]})
            if side == 0:
                return None  # the first spike is a doji: no trade this session
            entry_bar = next((b for b in bars if b[0] == decision_hm), None)
            exit_px = close_at(bars, _hm(start + 5 + self.hold_min - 1), self.max_age_min)
            if entry_bar is None or exit_px is None:
                return None
            entry = float(entry_bar[1])
            if abs(exit_px / entry - 1.0) > self.max_gap_move:
                return None
            cost = P.cost_per_side(instrument, entry) + P.cost_per_side(instrument, exit_px)
            move = exit_px / entry - 1.0
            return {"session": session, "instrument": instrument, "side": side, "spike_slot": fb[0],
                    "spike_ratio": (last[2] - last[3]) / last[1] / med[fb[0]], "entry": entry, "exit": exit_px,
                    "gross": side * move, "cost_rt": cost, "net": side * move - cost, "always_long_net": move - cost}
        return None

    def needed(self, bars: list[Bar]) -> bool:
        """Presence only: the session has its first and last minute bars of the rule's span."""
        return close_at(bars, self.first_slot, self.max_age_min) is not None \
            and close_at(bars, "15:54", self.max_age_min) is not None


@dataclass(frozen=True)
class RangeSpikeFade(_RangeSpike):
    """RS1: a time-of-day range spike snaps back over the next half hour."""

    id: str = "RS1"
    sign: int = -1
    mechanism: str = (
        "A 5-minute bar several times wider than that time of day usually is marks a burst of one-sided demand "
        "for immediacy (a large order, a stop cascade, a hedge). Liquidity providers who absorb it are paid "
        "through a partial reversal once the burst ends, so the next half hour moves against the spike bar."
    )


@dataclass(frozen=True)
class RangeSpikeFollow(_RangeSpike):
    """RS2: a time-of-day range spike keeps going over the next half hour."""

    id: str = "RS2"
    sign: int = 1
    mechanism: str = (
        "A 5-minute bar several times wider than that time of day usually is can mark news or a large parent "
        "order being worked: informed or forced flow that is not finished, so its child orders keep pushing "
        "the price the same way over the next half hour."
    )


@dataclass(frozen=True)
class OpenExcursion:
    """OE1: a large morning run away from the open comes back by the close."""

    id: str = "OE1"
    version: int = 1
    kind: str = "window"
    mechanism: str = (
        "Overnight orders and opening-auction imbalances push the first hour away from the open; when the move "
        "is large relative to how far that hour usually runs, part of it is inventory that dealers and "
        "liquidity providers unwind into the afternoon, so the price comes back toward the open by the close."
    )
    citation: str = (
        "Heston, Korajczyk & Sadka (2010), Intraday patterns in the cross-section of stock returns, JF 65(4) "
        "1369-1407; Nagel (2012), Evaporating liquidity, RFS 25(7) 2005-2039; source idea: gabartuu's "
        "TradingView open-excursion odds scripts (X, 2026-12), untested there"
    )
    direction_rule: str = ("at 10:30 ET, x = price / session open - 1; long when x <= -q, short when x >= +q, "
                           "q = the 80th percentile of |x| at 10:30 over the prior 60 sessions")
    direction_inputs: tuple[str, ...] = ("excursion_from_open", "excursion_p80")
    horizon: str = "intraday"
    lookback_sessions: int = 60
    min_history: int = 40
    warmup_days: int = 100
    percentile: float = 80.0
    open_hm: str = "09:30"
    decision_hm: str = "10:30"
    first_hm: str = "10:29"   # bar starting 10:29 closes at 10:30: the decision price
    entry_hm: str = "10:30"   # entry at the close of the 10:30 bar (10:31 price)
    exit_hm: str = "15:54"    # exit at the close of the 15:54 bar (15:55 price)
    max_age_min: int = 4
    max_gap_move: float = 0.25
    account: str = "schwab"
    instrument_kind: str = "shares"
    exit_kind: str = "rth_bar_close"
    sides: str = "both"
    directional: bool = True
    max_fires_per_session: int = 1
    forward_n_target_sessions: int = 250

    def direction(self, state: dict) -> int:
        x, q = state["excursion_from_open"], state["excursion_p80"]
        if q <= 0:
            return 0
        return 1 if x <= -q else (-1 if x >= q else 0)

    def direction_probe(self) -> tuple[dict, dict]:
        return ({"excursion_from_open": -0.01, "excursion_p80": 0.004, "time_of_day": "10:30"},
                {"excursion_from_open": 0.01, "excursion_p80": 0.004, "time_of_day": "10:30"})

    def spec(self) -> dict:
        return {
            "decision": f"at {self.decision_hm} ET: x = close of the {self.first_hm} bar / open of the {self.open_hm} "
                        "bar - 1, from bars closed by then",
            "threshold": f"q = {self.percentile:g}th percentile of |x| at {self.decision_hm} over the prior "
                         f"{self.lookback_sessions} sessions (needs {self.min_history})",
            "entry": f"close of the {self.entry_hm} bar (age <= {self.max_age_min} min)",
            "exit": f"close of the {self.exit_hm} bar (age <= {self.max_age_min} min)",
            "skip": "|x| < q; a missing open/decision/entry/exit price; fewer prior sessions; a basis jump",
            "net": "side x (exit/entry - 1) - (cost_per_side(entry) + cost_per_side(exit)) as a fraction",
            "always_long_net": "(exit/entry - 1) - the same costs",
        }

    def excursion(self, bars: list[Bar]) -> float | None:
        seen = decision_bars(bars, self.decision_hm)
        assert_no_lookahead(seen, self.decision_hm)
        first = next((b for b in seen if b[0] == self.open_hm), None)
        px = close_at(seen, self.first_hm, self.max_age_min)
        if first is None or px is None or float(first[1]) <= 0:
            return None
        return px / float(first[1]) - 1.0

    def window_trade(self, history: list[list[Bar]], bars: list[Bar], instrument: str, session: str) -> dict | None:
        past = [x for x in (self.excursion(b) for b in history[-self.lookback_sessions:]) if x is not None]
        if len(past) < self.min_history:
            return None
        x = self.excursion(bars)
        if x is None or abs(x) > self.max_gap_move:
            return None
        q = _percentile([abs(v) for v in past], self.percentile)
        side = self.direction({"excursion_from_open": x, "excursion_p80": q})
        if side == 0:
            return None
        entry = close_at(bars, self.entry_hm, self.max_age_min)
        exit_px = close_at(bars, self.exit_hm, self.max_age_min)
        if entry is None or exit_px is None or abs(exit_px / entry - 1.0) > self.max_gap_move:
            return None
        cost = P.cost_per_side(instrument, entry) + P.cost_per_side(instrument, exit_px)
        move = exit_px / entry - 1.0
        return {"session": session, "instrument": instrument, "side": side, "excursion": x, "threshold": q,
                "entry": entry, "exit": exit_px, "gross": side * move, "cost_rt": cost,
                "net": side * move - cost, "always_long_net": move - cost}

    def needed(self, bars: list[Bar]) -> bool:
        return all(close_at(bars, hm, self.max_age_min) is not None
                   for hm in (self.open_hm, self.first_hm, self.entry_hm, self.exit_hm))


ET_ZONE = "America/New_York"


@dataclass(frozen=True)
class _DailySignal:
    """Shared harness of the daily-signal families (DP1, SK1, SK2).

    On each session d of the window the rule decides at ``decision_et`` (15:30 ET) from daily closes
    up to d-1 and from GRID series values pulled by that instant (:mod:`.series`), and trades
    ``hold_sessions`` sessions: in at d's close (closing auction), out at the close ``hold_sessions``
    sessions later. One position per instrument at a time. Trades are resampled by ISO week of entry.
    """

    id: str = "DS0"
    version: int = 1
    kind: str = "daily"
    horizon: str = "multiday"
    hold_sessions: int = 5
    sma_sessions: int = 50
    decision_et: str = "15:30"
    warmup_days: int = 100          # daily bars read before the window (>= 50 sessions + slack)
    series_lookback_days: int = 120
    stale_days: int = 7             # the newest known value must be no older than this (calendar days)
    max_gap_move: float = 0.35
    account: str = "schwab"
    instrument_kind: str = "shares"
    exit_kind: str = "close_auction"
    sides: str = "both"
    directional: bool = True
    max_fires_per_session: int = 1
    forward_n_target_sessions: int = 250
    calendar_instrument: str = "SPY"
    decision: str = "15:30 ET on the entry day, closes to the prior session"
    entry: str = "closing auction of the decision day"

    def cutoff(self, day: str) -> datetime:
        from zoneinfo import ZoneInfo

        h, m = int(self.decision_et[:2]), int(self.decision_et[3:])
        return datetime.fromisoformat(day).replace(hour=h, minute=m, tzinfo=ZoneInfo(ET_ZONE))

    @staticmethod
    def close_et(day: str) -> str:
        """NYSE cash close of ``day`` (HH:MM, New York): 13:00 on the standard early closes (July 3, the Friday
        after Thanksgiving, December 24), else 16:00. Mirrors ``ingestion.market_calendar.market_close_time``
        (a test holds them equal), kept here so the rule that skips a session is inside the family's hash."""
        d = date.fromisoformat(day)
        nov1 = date(d.year, 11, 1)
        thanksgiving = nov1 + timedelta(days=(3 - nov1.weekday()) % 7 + 21)
        if (d.month, d.day) in ((7, 3), (12, 24)) or d == thanksgiving + timedelta(days=1):
            return "13:00"
        return "16:00"

    def series_for(self, instrument: str) -> list[tuple[str, str]]:
        """``[(series_id, source_name), ...]`` the rule reads for ``instrument``."""
        raise NotImplementedError

    def signal(self, instrument: str, closes: list[float], known: dict[str, list[tuple]], day: str) -> int | str:
        """Side (+1/-1), 0 for no signal, or a skip reason. ``closes`` end at the prior session."""
        raise NotImplementedError

    def decide(self, instrument: str, closes_by_day: dict[str, float], known: dict[str, list[tuple]],
               day: str) -> int | str:
        """The decision on ``day``; raises :class:`LookaheadError` if handed a close of ``day`` or later
        or a series value dated after ``day``."""
        late = [d for d in closes_by_day if d >= day] + [o[0] for v in known.values() for o in v if o[0] > day]
        if late:
            raise LookaheadError(f"inputs on or after the {day} decision: {sorted(late)[:3]}")
        days = sorted(closes_by_day)
        if len(days) < self.sma_sessions:
            return "warmup"
        for sid, obs in known.items():
            if not obs or (date.fromisoformat(day) - date.fromisoformat(obs[-1][0])).days > self.stale_days:
                return f"stale:{sid}"
        return self.signal(instrument, [closes_by_day[d] for d in days], known, day)

    def collect(self, instruments: list[str], start: date, end: date, daily, series) -> dict:
        """Every trade of ``[start, end)``: entry day on or after ``start``, exit before ``end``."""
        cal_bars = daily.daily(self.calendar_instrument, start - timedelta(days=self.warmup_days), end,
                               require_complete=True)
        sessions = [b[0] for b in cal_bars]
        trades, skipped, left_out = [], {}, {}
        used: dict = {"bars": {}, "series": {}}
        for t in instruments:
            bars = cal_bars if t == self.calendar_instrument else \
                daily.daily(t, start - timedelta(days=self.warmup_days), end)
            used["bars"][t] = [list(b) for b in bars]
            close = {b[0]: b[2] for b in bars}
            i_next = 0
            for i, d in enumerate(sessions):
                if d < start.isoformat() or i < i_next:
                    continue
                if i + self.hold_sessions >= len(sessions):
                    break
                if self.close_et(d) <= self.decision_et:
                    # the closing auction is over before the registered decision instant (an early close):
                    # no entry that day, rather than an entry priced before the inputs it read
                    skipped["early_close"] = skipped.get("early_close", 0) + 1
                    continue
                cut = self.cutoff(d)
                full = {sid: series.known_full(sid, src,
                                               date.fromisoformat(d) - timedelta(days=self.series_lookback_days), cut)
                        for sid, src in self.series_for(t)}
                known = {sid: [(o[0], o[1]) for o in obs] for sid, obs in full.items()}
                for sid, obs in full.items():
                    # every observation the decision read, with its vintage, so the manifest covers the inputs
                    rec = used["series"].setdefault(sid, {"obs": set(), "by_day": {}})
                    rec["obs"].update(tuple(o) for o in obs)
                    rec["by_day"][d] = {"first": obs[0][0] if obs else None, "newest": obs[-1][0] if obs else None,
                                        "n": len(obs), "sha256": hashlib.sha256(
                                            repr([tuple(o) for o in obs]).encode()).hexdigest()}
                prior = {x: close[x] for x in sessions[max(0, i - self.sma_sessions):i] if x in close}
                if len(prior) < self.sma_sessions:
                    skipped["missing_bars"] = skipped.get("missing_bars", 0) + 1
                    continue
                side = self.decide(t, prior, known, d)
                if isinstance(side, str) or side == 0:
                    why = side if isinstance(side, str) else "no_signal"
                    skipped[why.split(":")[0]] = skipped.get(why.split(":")[0], 0) + 1
                    continue
                dx = sessions[i + self.hold_sessions]
                path = sessions[i:i + self.hold_sessions + 1]
                if any(x not in close for x in path):
                    skipped["missing_bars"] = skipped.get("missing_bars", 0) + 1
                    continue
                closes = [close[x] for x in path]
                if any(abs(b / a - 1.0) > self.max_gap_move for a, b in zip(closes, closes[1:])):
                    skipped["basis_jump"] = skipped.get("basis_jump", 0) + 1
                    continue
                entry, exit_px = close[d], close[dx]
                days_held = (date.fromisoformat(dx) - date.fromisoformat(d)).days
                base_cost = P.cost_per_side(t, entry) + P.cost_per_side(t, exit_px)
                cost = base_cost + (P.SHORT_CARRY_ANNUAL * days_held / 365.0 if side < 0 else 0.0)
                move = exit_px / entry - 1.0
                trades.append({"session": iso_week(d), "instrument": t, "side": side, "entry_day": d,
                               "exit_day": dx, "entry": entry, "exit": exit_px, "gross": side * move,
                               "cost_rt": cost, "net": side * move - cost, "always_long_net": move - base_cost})
                i_next = i + self.hold_sessions + 1
        trades.sort(key=lambda x: (x["entry_day"], x["instrument"]))
        for rec in used["series"].values():
            rec["obs"] = [list(o) for o in sorted(rec["obs"], key=lambda o: (o[0], o[2] or "", o[1]))]
        return {"trades": trades, "skipped": dict(sorted(skipped.items())), "left_out": left_out, "used": used,
                "sessions": sessions}


def _sma_side(closes: list[float], n: int) -> int:
    """+1 when the prior close is above its n-session average, -1 when below, 0 when equal."""
    sma = sum(closes[-n:]) / n
    return 1 if closes[-1] > sma else (-1 if closes[-1] < sma else 0)


@dataclass(frozen=True)
class DarkPoolDip(_DailySignal):
    """DP1: rising off-exchange short volume while price sits below trend is dip demand."""

    id: str = "DP1"
    mechanism: str = (
        "FINRA-reported short volume in an index ETF is mostly market makers selling to buyers off-exchange, "
        "so a rising short-volume ratio measures rising buy demand that dealers fill and then hedge. When that "
        "demand rises while the price is below its 50-session average it is dip buying the market has not yet "
        "priced; when it falls while price is above trend, demand is fading into strength."
    )
    citation: str = (
        "SqueezeMetrics (2018), Short is long: the DIX; Boehmer, Jones & Zhang (2008), Which shorts are informed?, "
        "JF 63(2) 491-527; Comerton-Forde, Jones & Putnins (2016), Shorting at close range, JFE 121(3) 546-568; "
        "source idea: tailthatwagsdog's QQQ forecast post (X, Apr 6 - Dec 7 2026), one ticker, small samples"
    )
    direction_rule: str = ("r5 = mean of the 5 newest known short-volume ratios, r5p = mean of the 5 before; long "
                           "when r5 > r5p and the prior close < its 50-session average; short when r5 < r5p and the "
                           "prior close > its 50-session average")
    direction_inputs: tuple[str, ...] = ("short_volume_ratio_r5_minus_r5p", "prior_close_vs_sma50")

    def series_for(self, instrument: str) -> list[tuple[str, str]]:
        return [(f"finra:short_volume_agg:{instrument.lower()}_ratio", "FINRA_SHORT_VOLUME")]

    def direction(self, state: dict) -> int:
        dr, trend = state["short_volume_ratio_r5_minus_r5p"], state["prior_close_vs_sma50"]
        if dr > 0 and trend < 0:
            return 1
        if dr < 0 and trend > 0:
            return -1
        return 0

    def direction_probe(self) -> tuple[dict, dict]:
        return ({"short_volume_ratio_r5_minus_r5p": 0.02, "prior_close_vs_sma50": -1, "time_of_day": "15:30"},
                {"short_volume_ratio_r5_minus_r5p": -0.02, "prior_close_vs_sma50": 1, "time_of_day": "15:30"})

    def signal(self, instrument: str, closes: list[float], known: dict[str, list[tuple]], day: str) -> int | str:
        (obs,) = known.values()
        if len(obs) < 10:
            return "short_history"
        vals = [v for _, v in obs]
        dr = sum(vals[-5:]) / 5 - sum(vals[-10:-5]) / 5
        return self.direction({"short_volume_ratio_r5_minus_r5p": dr,
                               "prior_close_vs_sma50": _sma_side(closes, self.sma_sessions)})

    def spec(self) -> dict:
        return {"decision": f"{self.decision_et} ET each session: closes to the prior session, FINRA ratios GRID had "
                            "pulled by then (series.py)",
                "signal": self.direction_rule, "entry": "closing auction of the decision day",
                "exit": f"closing auction {self.hold_sessions} sessions later", "overlap": "one position per "
                "instrument", "skip": f"newest known ratio older than {self.stale_days} days; fewer than 10 known; "
                "fewer than 50 prior closes; missing bars; a basis jump",
                "net": "side x (exit/entry - 1) - two cost floors - short carry on shorts",
                "always_long_net": "(exit/entry - 1) - the two cost floors",
                "resampling_unit": "ISO week of entry"}


@dataclass(frozen=True)
class SkewFlatten(_DailySignal):
    """SK1: a sharp fall in Cboe SKEW (crash protection sold) precedes gains; a sharp rise, losses."""

    id: str = "SK1"
    series_lookback_days: int = 420
    min_changes: int = 200
    mechanism: str = (
        "Cboe SKEW prices far out-of-the-money S&P puts against calls. Dealers who are short that protection "
        "and hedgers who buy it move it: a sharp fall means demand for crash protection was sold off, freeing "
        "the hedge-related selling and leaving buyers in control over the next week; a sharp rise means "
        "protection is being bid and the hedging flow sells into the market."
    )
    citation: str = (
        "Bollerslev & Todorov (2011), Tails, fears, and risk premia, JF 66(6) 2165-2211; Kelly & Jiang (2014), "
        "Tail risk and asset prices, RFS 27(10) 2841-2871; Garleanu, Pedersen & Poteshman (2009), Demand-based "
        "option pricing, RFS 22(10) 4259-4299; source idea: tailthatwagsdog's QQQ forecast post (X, 2026)"
    )
    direction_rule: str = ("dS5 = newest known SKEW minus the value 5 observations earlier; long when dS5 <= the 10th "
                           "percentile of dS5 over the prior 252 changes, short when dS5 >= the 90th")
    direction_inputs: tuple[str, ...] = ("skew_change_5", "skew_change_p10", "skew_change_p90")

    def series_for(self, instrument: str) -> list[tuple[str, str]]:
        return [("skew_index", "CBOE")]

    def direction(self, state: dict) -> int:
        x = state["skew_change_5"]
        if x <= state["skew_change_p10"]:
            return 1
        if x >= state["skew_change_p90"]:
            return -1
        return 0

    def direction_probe(self) -> tuple[dict, dict]:
        return ({"skew_change_5": -9.0, "skew_change_p10": -5.0, "skew_change_p90": 5.0, "time_of_day": "15:30"},
                {"skew_change_5": 9.0, "skew_change_p10": -5.0, "skew_change_p90": 5.0, "time_of_day": "15:30"})

    def signal(self, instrument: str, closes: list[float], known: dict[str, list[tuple]], day: str) -> int | str:
        (obs,) = known.values()
        vals = [v for _, v in obs]
        changes = [b - a for a, b in zip(vals, vals[5:])]
        if len(changes) < self.min_changes + 1:
            return "short_history"
        past = changes[-253:-1]
        return self.direction({"skew_change_5": changes[-1], "skew_change_p10": _percentile(past, 10.0),
                               "skew_change_p90": _percentile(past, 90.0)})

    def spec(self) -> dict:
        return {"decision": f"{self.decision_et} ET each session: Cboe SKEW values GRID had pulled by then "
                            "(series.py), closes to the prior session (trend unused)",
                "signal": self.direction_rule, "entry": "closing auction of the decision day",
                "exit": f"closing auction {self.hold_sessions} sessions later", "overlap": "one position per "
                "instrument", "skip": f"newest known SKEW older than {self.stale_days} days; fewer than "
                f"{self.min_changes} prior changes; missing bars; a basis jump",
                "net": "side x (exit/entry - 1) - two cost floors - short carry on shorts",
                "always_long_net": "(exit/entry - 1) - the two cost floors",
                "resampling_unit": "ISO week of entry",
                "not_used": "GRID's own spy/qqq/iwm_iv_skew: its method changed after 2026-11-19"}


@dataclass(frozen=True)
class PutCallSpike(_DailySignal):
    """SK2: a spike in equity put buying below trend precedes losses; a collapse above trend, gains."""

    id: str = "SK2"
    pc_lookback: int = 60
    min_history: int = 50
    mechanism: str = (
        "The Cboe equity put/call ratio counts customer option orders. Heavy put buying while the market is "
        "already below trend is hedging demand that dealers must offset by selling the underlying, which "
        "adds to the decline for several days; unusually light put buying above trend means hedges are being "
        "dropped and dealers buy back their short-stock hedges."
    )
    citation: str = (
        "Pan & Poteshman (2006), The information in option volume for future stock prices, RFS 19(3) 871-908; "
        "Garleanu, Pedersen & Poteshman (2009), Demand-based option pricing, RFS 22(10) 4259-4299; source "
        "idea: tailthatwagsdog's QQQ forecast post (X, 2026)"
    )
    direction_rule: str = ("short when the newest known equity put/call ratio >= the 90th percentile of the 60 before "
                           "it and the prior close < its 50-session average; long when <= the 10th percentile and the "
                           "prior close > its 50-session average")
    direction_inputs: tuple[str, ...] = ("pc_ratio", "pc_p10", "pc_p90", "prior_close_vs_sma50")

    def series_for(self, instrument: str) -> list[tuple[str, str]]:
        return [("equity_put_call_ratio", "CBOE")]

    def direction(self, state: dict) -> int:
        x, trend = state["pc_ratio"], state["prior_close_vs_sma50"]
        if x >= state["pc_p90"] and trend < 0:
            return -1
        if x <= state["pc_p10"] and trend > 0:
            return 1
        return 0

    def direction_probe(self) -> tuple[dict, dict]:
        return ({"pc_ratio": 0.9, "pc_p10": 0.5, "pc_p90": 0.8, "prior_close_vs_sma50": -1, "time_of_day": "15:30"},
                {"pc_ratio": 0.4, "pc_p10": 0.5, "pc_p90": 0.8, "prior_close_vs_sma50": 1, "time_of_day": "15:30"})

    def signal(self, instrument: str, closes: list[float], known: dict[str, list[tuple]], day: str) -> int | str:
        (obs,) = known.values()
        vals = [v for _, v in obs]
        past = vals[-self.pc_lookback - 1:-1]
        if len(past) < self.min_history:
            return "short_history"
        return self.direction({"pc_ratio": vals[-1], "pc_p10": _percentile(past, 10.0),
                               "pc_p90": _percentile(past, 90.0),
                               "prior_close_vs_sma50": _sma_side(closes, self.sma_sessions)})

    def spec(self) -> dict:
        return {"decision": f"{self.decision_et} ET each session: Cboe equity put/call values GRID had pulled by "
                            "then (series.py), closes to the prior session",
                "signal": self.direction_rule, "entry": "closing auction of the decision day",
                "exit": f"closing auction {self.hold_sessions} sessions later", "overlap": "one position per "
                "instrument", "skip": f"newest known ratio older than {self.stale_days} days; fewer than "
                f"{self.min_history} prior values; missing bars; a basis jump",
                "net": "side x (exit/entry - 1) - two cost floors - short carry on shorts",
                "always_long_net": "(exit/entry - 1) - the two cost floors",
                "resampling_unit": "ISO week of entry"}


FAMILIES: dict[str, object] = {"IM1": IntradayMomentum(), "EC1": EarningsContamination(),
                               "RS1": RangeSpikeFade(), "RS2": RangeSpikeFollow(), "OE1": OpenExcursion(),
                               "DP1": DarkPoolDip(), "SK1": SkewFlatten(), "SK2": PutCallSpike()}


#: Modules whose code decides a verdict. Their AST (docstrings dropped, so comments and
#: docs never abandon a registration) is hashed into every registration with numpy's
#: major.minor (the bootstrap's RNG stream). Any real change to the evaluation path —
#: rule, trade selection, readiness, data filter, costs, test — changes the hash, and an
#: open registration is then abandoned rather than judged on code it was not sealed with.
EVALUATION_MODULES = ("families", "stats", "runner", "data", "policy", "series")

#: Top-level names of this module that sit on no family's evaluation path: the registry.
#: They and every *other* family's class are left out of a family's hash, so a family
#: added, or another family changed, leaves an open registration's hash as it was.
REGISTRY_NAMES = frozenset({"FAMILIES"})


def _dropped(node: ast.AST, drop: frozenset[str]) -> bool:
    if isinstance(node, ast.ClassDef):
        return node.name in drop
    if isinstance(node, ast.Assign):
        return any(isinstance(t, ast.Name) and t.id in drop for t in node.targets)
    if isinstance(node, ast.AnnAssign):
        return isinstance(node.target, ast.Name) and node.target.id in drop
    return False


def _ast_digest(source: str, drop: frozenset[str] = frozenset()) -> str:
    tree = ast.parse(source)
    tree.body = [n for n in tree.body if not _dropped(n, drop)]
    for node in ast.walk(tree):
        body = getattr(node, "body", None)
        if isinstance(body, list) and body and isinstance(body[0], ast.Expr) \
                and isinstance(getattr(body[0], "value", None), ast.Constant) and isinstance(body[0].value.value, str):
            node.body = body[1:] or [ast.Pass()]
    return hashlib.sha256(ast.dump(tree, include_attributes=False).encode()).hexdigest()


def code_sha256(family, sources: dict[str, str] | None = None) -> str:
    """The family's evaluation-code hash. ``sources`` (module name -> source text) stands in
    for the files on disk, for tests only."""
    import numpy

    here = Path(__file__).resolve().parent
    # every class on another family's MRO that is not on this one's: other families and the base
    # classes only they share (RS1/RS2's _RangeSpike, DP1/SK1/SK2's _DailySignal)
    own = {c.__name__ for c in type(family).__mro__}
    others = frozenset(c.__name__ for f in FAMILIES.values() for c in type(f).__mro__) - own
    parts = [f"family={family.id}/v{family.version}", f"numpy={'.'.join(numpy.__version__.split('.')[:2])}",
             f"policy={P.policy_sha256()}"]
    for m in EVALUATION_MODULES:
        text = sources[m] if sources is not None and m in sources else (here / f"{m}.py").read_text()
        parts.append(f"{m}={_ast_digest(text, others | REGISTRY_NAMES if m == 'families' else frozenset())}")
    return hashlib.sha256("\n".join(parts).encode()).hexdigest()


#: Polygon's rolling window is ~728 days; a history window starts 700 days back so its
#: 10-day warm-up and a look up to two weeks later stay inside it (data.RETENTION_DAYS).
HISTORY_START_DAYS_BACK = 700


def next_weekday(d: date) -> date:
    d += timedelta(days=1)
    while d.weekday() >= 5:
        d += timedelta(days=1)
    return d


def build_proposal(item: dict, today: date, proposer: str = "template", confirms: str | None = None,
                   stage: int = 1) -> dict:
    """A full registration body (before the gate fills ``sanity``)."""
    family = FAMILIES[item["family"]]
    instruments = tuple(item["instruments"])
    lane = item["lane"]
    event = getattr(family, "kind", "session") == "event"
    if lane == "history":
        start = (today - timedelta(days=HISTORY_START_DAYS_BACK)).isoformat()
        window = {"start": max(start, getattr(family, "history_start", start)), "end": today.isoformat()}
    else:
        window = {"start": next_weekday(today).isoformat(), "end": None,
                  "n_target_sessions": min(P.FORWARD_MAX_SESSIONS,
                                           getattr(family, "forward_n_target_sessions", P.FORWARD_N_TARGET_SESSIONS)),
                  "max_sessions": P.FORWARD_MAX_SESSIONS}
    alpha_look = P.ALPHA_PER_LOOK if stage == 1 else P.CONFIRM_ALPHA
    trial = {"trial_id": "pooled", "instruments": list(instruments),
             "pooling": "all instruments' trades, resampled by ISO week of entry" if event
             else "all instruments' trades, resampled by session"}
    pid = f"{family.id}-v{family.version}:{item['group']}:{lane}:{window['start']}"
    if confirms:
        pid += f":confirms-{confirms[:12]}"
    return {
        "proposal_id": pid,
        "proposer": proposer,
        "stage": stage,
        "confirms": confirms,
        "epoch": today.year,
        "family": family.id,
        "family_version": family.version,
        "code_sha256": code_sha256(family),
        "mechanism": family.mechanism,
        "citation": family.citation,
        "lane": lane,
        "group": item["group"],
        "instruments": list(instruments),
        "horizon": family.horizon,
        "window": window,
        "decision_rule": family.spec(),
        "direction_rule": {"rule": family.direction_rule, "inputs": list(family.direction_inputs)},
        "directional": family.directional,
        "sides": family.sides,
        "account": family.account,
        "instrument_kind": family.instrument_kind,
        "exit_kind": family.exit_kind,
        "costs": {t: {"tier": P.LIQUIDITY.get(t), **P.COST_FLOORS.get(P.LIQUIDITY.get(t, ""), {})}
                  for t in instruments},
        "trials": [trial],
        "k": 1,
        "alpha_look": alpha_look,
        "alpha_trial": alpha_look / 1,
        "n_min": P.N_MIN,
        "n_side_min": P.N_SIDE_MIN,
        "max_fires_per_session": family.max_fires_per_session,
        "pass_test": "policy.pass_test",
        "evidence_bar": P.EVIDENCE_BAR,
        **({"kind": "event", "hedge": {"instrument": family.hedge, "tier": P.LIQUIDITY[family.hedge],
                                       **P.COST_FLOORS[P.LIQUIDITY[family.hedge]],
                                       "note": "equal-notional hedge leg and reaction-day market return; "
                                               "not the group under test"},
            "short_carry_annual": P.SHORT_CARRY_ANNUAL} if event else {}),
    }
