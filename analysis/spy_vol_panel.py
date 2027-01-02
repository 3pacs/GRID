"""SPY volatility measurement panel: definitions, admission checks, builder and manifest (#1132, milestone D2).

One row per NYSE session, built only from rows GRID stored: the last complete SPY option capture before the cash
close, and daily SPY bars. Pure functions: no database, no network, no writes. ``scripts/spy_vol_panel.py`` reads the
inputs and saves them, so another person can rebuild the same panel from the same file.

What a row holds
* **Implied side**, measured from one capture and the longer expiry kept from the same provider response, known once
  both were registered: at-the-forward volatility and
  25-delta skew per expiry and at fixed tenors, and the total implied variance to the end of each target window.
* **Realized side**, for each horizon ``h``: the sum of squared log returns of the next ``h`` sessions, with the
  overnight and intraday parts apart. The window opens at this session's close, after every implied value was known.
  It is available once every price it uses was received, this session's own close included.
* **Reasons** for anything not measured. A missing value is ``None`` with a reason, never zero and never carried over.

What it is not: no fills, no strategy returns, no forecast, no dealer positions. Rules and their reasons:
``docs/reference/SPY_VOL_PANEL.md``. Any change to :data:`DEFINITIONS` is a new :data:`VERSION`.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import numpy as np
from scipy.special import ndtr

from analysis.factory_options import implied_vols
from analysis.options_eod_greeks import implied_forward

VERSION = "spy-vol-panel/4"
INPUTS_SCHEMA = "spy-vol-panel-inputs/3"
SYMBOL = "SPY"

DEFINITIONS: dict[str, Any] = {
    "version": VERSION,
    "instrument": {
        "underlying": "SPY", "style": "american", "settlement": "physical delivery of SPY shares",
        "multiplier": 100,
        "multiplier_basis": "assumed: neither the multiplier nor the OCC symbol is stored with a capture",
        "not_accepted": "SPX, SPXW, XSP, QQQ or any index level in place of SPY",
    },
    "snapshot": {
        "rule": "the closing run's own capture (closing_source) completed at or before the session's cash close; in a"
                " session without one, the highest-ordinal capture completed by then",
        "closing_source": "options_closing",
        "max_lead_seconds": 600, "max_spot_age_seconds": 60, "max_quote_age_seconds": 60,
        "quote_clock": "the provider's own quote time per contract; a capture without it is excluded",
    },
    "long_expiry": {
        "rule": "the one batch from source that names the chosen capture in companion_of, with the same clocks, spot"
                " and provider, adds its expiry to that capture's; it is never the capture",
        "shape": "one expiry, at least min_days after the session, with calls and puts, that the capture lacks",
        "min_days": 35,
        "source": "options_closing_long_expiry",
        "known_at": "the later of the two registered_at values, at or before the session's cash close",
        "when_refused": "the capture is measured without it and the row counts why, apart from the outcome",
        "more_than_one": "each batch is checked by itself first; two that pass are both refused, and one that fails"
                         " never displaces one that passes",
        "not_added_to": "open interest, which stays the chosen capture's own",
    },
    "quote": {
        "bid": "above 0", "ask": "at or above the bid", "max_relative_spread": 0.5, "min_tick_spread_allowed": 0.05,
    },
    "expiry": {
        "clock": "cash close of the expiry session (13:00 New York on an early close)",
        "year_seconds": 365 * 86400, "min_pairs": 3, "max_forward_range": 0.002, "max_forward_spot_gap": 0.01,
        "min_strikes_each_side": 3,
    },
    "rate": {
        "rule": "the newest day's rate in the version GRID held at the capture's registered_at; later revisions unused",
        "stale_after_days": 7, "when_stale": "used and labelled stale; the row states the rate's day and receipt",
    },
    "implied": {
        "price": "mid of out-of-the-money quotes",
        "forward": "put-call parity at the strikes nearest the money (analysis.options_eod_greeks.implied_forward)",
        "model": "Black on that forward; European model on American options",
        "at_the_money": "total variance at strike = forward, linear in log(strike / forward) between two strikes",
        "delta": "forward delta N(d1) at each strike's own volatility; 25-delta volatility linear in delta",
        "skew": "25-delta put volatility minus 25-delta call volatility",
        "tenor": "total variance linear in calendar time between two bracketing expiries; no extrapolation",
        "tenor_days": [7, 30], "term_slope": "at-the-money volatility at 30 days minus at 7 days",
        "annualization": "ACT/365 calendar time",
    },
    "realized": {
        "horizons_sessions": [1, 5, 21],
        "window": "from this session's close to the close h sessions later",
        "return": "log((open + dividend) * split / previous close) overnight, log(close / open) intraday",
        "variance": "sum of squared close-to-close log returns; not de-meaned",
        "parts": "overnight and intraday squared sums; they differ from the total by the cross term",
        "annualization": "252 sessions", "max_unexplained_jump": 0.25,
        "receipts": "each open and close carries its own; a close counts only when received at or after its session's"
                    " close, an open at or after its session's open; the starting close is included",
    },
    "comparison": "implied total variance from the capture to the window's end against realized total variance from the"
                  " close to the window's end, both not annualized; near-matched, the starts differ by lead_seconds",
    "open_interest": "the previous session's figure; its publication time is not stored, so none is stated",
    "use": "diagnostic measurement only: no executable fills and no strategy returns",
}


def canonical(value: Any) -> bytes:
    """Stable JSON bytes; refuses NaN and infinity."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def digest(value: Any) -> str:
    return hashlib.sha256(canonical(value)).hexdigest()


def _instant(value: Any) -> datetime | None:
    """A timezone-aware instant in UTC, or None. A naive or unreadable time is never guessed."""
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        return None
    try:
        return value.astimezone(timezone.utc)
    except OverflowError:
        return None


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value) if math.isfinite(value) else None


def _positive(value: Any) -> float | None:
    number = _number(value)
    return number if number is not None and number > 0 else None


def scheduled_ex_dividend(day: date, calendar: Any) -> bool:
    """Whether ``day`` is SPY's scheduled ex-dividend session: the third Friday of March, June, September and
    December, or the session before it when that Friday is closed."""
    if day.month not in (3, 6, 9, 12):
        return False
    first = date(day.year, day.month, 1)
    friday = first + timedelta(days=(4 - first.weekday()) % 7 + 14)
    while calendar.for_date(friday) is None:
        friday -= timedelta(days=1)
    return day == friday


# ── One capture ──────────────────────────────────────────────────────────────


def select_capture(captures: Sequence[Mapping[str, Any]], closes: datetime) -> Mapping[str, Any] | None:
    """The closing run's capture completed at or before ``closes``, or without one the highest-ordinal capture that was.

    Other jobs capture SPY all day, and on some days one finishes between the closing run and the close. The closing run
    is the one made for this measurement: it runs at the same time each session and only it has a longer expiry from
    its own response. The rule sees clocks and the batch's kind only, never a quote."""
    eligible = [c for c in captures if not is_long_expiry(c) and (done := _instant(c.get("completed_at"))) is not None and done <= closes]
    closing = [c for c in eligible if c.get("source") == DEFINITIONS["snapshot"]["closing_source"]]
    return max(closing or eligible, key=lambda c: c["ordinal"], default=None)


def is_long_expiry(capture: Mapping[str, Any]) -> bool:
    """Whether this batch is the extra expiry of another capture. Such a batch never stands for a session itself."""
    return capture.get("source") == DEFINITIONS["long_expiry"]["source"] or capture.get("companion_of") is not None


def long_expiries_of(chosen: Mapping[str, Any], captures: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """The batches that name ``chosen`` as the capture they belong to."""
    return [c for c in captures if c.get("companion_of") == chosen["batch_id"]]


def long_expiry_problem(extra: Mapping[str, Any], chosen: Mapping[str, Any], closes: datetime, as_of: datetime) -> str | None:
    """Why ``extra`` can't be measured together with ``chosen``, an admitted capture, or None."""
    if extra.get("source") != DEFINITIONS["long_expiry"]["source"]:
        return "wrong_source"
    problem = capture_problem(extra, closes, as_of)
    if problem:
        return problem
    clocks = ("started_at", "completed_at", "spot_at")
    if any(_instant(extra[k]) != _instant(chosen[k]) for k in clocks) or any(
            extra.get(k) != chosen.get(k) for k in ("day", "spot", "provider")):
        return "not_the_same_response"
    expiries = {c["expiry"] for c in extra["contracts"]}
    if len(expiries) != 1 or {c["right"] for c in extra["contracts"]} != {"call", "put"}:
        return "not_one_expiry_with_calls_and_puts"
    try:
        days_out = (date.fromisoformat(min(expiries)) - date.fromisoformat(chosen["day"])).days
    except (TypeError, ValueError):
        return "expiry_unreadable"
    if days_out < DEFINITIONS["long_expiry"]["min_days"]:
        return "expiry_too_near"
    if expiries & {c["expiry"] for c in chosen["contracts"]}:
        return "expiry_already_in_the_capture"
    return None


def capture_problem(capture: Mapping[str, Any], closes: datetime, as_of: datetime) -> str | None:
    """Why this capture can't be measured, or None."""
    rules = DEFINITIONS["snapshot"]
    if capture.get("ticker") != SYMBOL:
        return "wrong_underlying"
    if capture.get("backfilled"):
        return "backfilled_capture"
    started, done, registered = (_instant(capture.get(k)) for k in ("started_at", "completed_at", "registered_at"))
    if started is None or done is None or registered is None or not started <= done <= registered:
        return "capture_clock_missing_or_out_of_order"
    if registered > as_of:
        return "registered_after_as_of"
    if registered > closes:
        return "registered_after_window_start"
    if (closes - done).total_seconds() > rules["max_lead_seconds"]:
        return "snapshot_too_early"
    if _positive(capture.get("spot")) is None:
        return "spot_missing"
    spot_at = _instant(capture.get("spot_at"))
    if spot_at is None:
        return "spot_clock_missing"
    if spot_at > done:
        return "spot_after_capture"
    if (done - spot_at).total_seconds() > rules["max_spot_age_seconds"]:
        return "spot_stale"
    contracts = capture.get("contracts") or []
    if len(contracts) != capture.get("row_count"):
        return "partial_capture"
    if any(c.get("batch_id") != capture.get("batch_id") for c in contracts):
        return "mixed_capture_generations"
    keys = [(c.get("expiry"), c.get("right"), c.get("strike")) for c in contracts]
    if len(set(keys)) != len(keys):
        return "duplicate_contract"
    if not any(_instant(c.get("quote_at")) for c in contracts):
        return "contract_quote_clock_missing"
    return None


def contract_problem(contract: Mapping[str, Any], done: datetime, calendar: Any) -> str | None:
    """Why one contract's quote is not used, or None."""
    if contract.get("right") not in ("call", "put") or _positive(contract.get("strike")) is None:
        return "invalid_contract"
    try:
        expiry = date.fromisoformat(contract["expiry"])
        session = calendar.for_date(expiry)
    except (KeyError, TypeError, ValueError):
        return "expiry_unknown"
    if session is None:
        return "expiry_not_a_session"
    if session.closes <= done:
        return "expired"
    bid, ask = _number(contract.get("bid")), _number(contract.get("ask"))
    if bid is None or ask is None:
        return "quote_missing"
    if bid < 0 or ask < 0:
        return "negative_quote"
    if bid == 0:
        return "no_bid"
    if ask < bid:
        return "crossed_quote"
    rules = DEFINITIONS["quote"]
    spread = ask - bid
    if spread > rules["min_tick_spread_allowed"] + 1e-9 and spread / (0.5 * (ask + bid)) > rules["max_relative_spread"]:
        return "wide_quote"
    quoted = _instant(contract.get("quote_at"))
    if quoted is None:
        return "quote_clock_missing"
    if quoted > done:
        return "quote_after_capture"
    if (done - quoted).total_seconds() > DEFINITIONS["snapshot"]["max_quote_age_seconds"]:
        return "stale_quote"
    return None


def arbitrage_violations(contracts: Sequence[Mapping[str, Any]]) -> int:
    """Static arbitrage that could be taken at the quoted prices, within one expiry: a vertical or a butterfly that
    pays to hold. Mids are not used: a mid that breaks convexity inside the spread is noise, not arbitrage."""
    count = 0
    for right in ("call", "put"):
        rows = sorted((c for c in contracts if c["right"] == right), key=lambda c: c["strike"])
        for low, high in zip(rows, rows[1:]):
            worth_more, worth_less = (low, high) if right == "call" else (high, low)
            count += worth_less["bid"] > worth_more["ask"] + 1e-9
        for low, mid, high in zip(rows, rows[1:], rows[2:]):
            weight = (high["strike"] - mid["strike"]) / (high["strike"] - low["strike"])
            count += mid["bid"] > weight * low["ask"] + (1 - weight) * high["ask"] + 1e-9
    return count


def _at_zero(x: np.ndarray, y: np.ndarray) -> float | None:
    """``y`` at ``x = 0``, linear between the two neighbours; None when 0 is outside ``x`` (sorted)."""
    if len(x) == 0 or x[0] > 0 or x[-1] < 0:
        return None
    return float(np.interp(0.0, x, y))


def _at_delta(deltas: np.ndarray, vols: np.ndarray, target: float) -> float | None:
    """Volatility at ``target`` absolute delta on one wing, ordered from the money outwards."""
    for i in range(len(deltas) - 1):
        near, far = deltas[i], deltas[i + 1]
        if near >= target >= far and near > far:
            return float(vols[i] + (vols[i + 1] - vols[i]) * (near - target) / (near - far))
    return None


def measure_expiry(contracts: Sequence[Mapping[str, Any]], *, spot: float, t_years: float, rate: float) -> dict[str, Any]:
    """Forward, at-the-forward total variance and 25-delta volatilities for one expiry, or ``reason``."""
    rules = DEFINITIONS["expiry"]
    out: dict[str, Any] = {"t_years": t_years, "quotes": len(contracts), "reason": None, "atm_vol": None,
                           "atm_total_variance": None, "put_25d_vol": None, "call_25d_vol": None, "skew_25d": None}
    mids: dict[float, dict[str, float]] = {}
    for c in contracts:
        mids.setdefault(c["strike"], {})[c["right"]] = 0.5 * (c["bid"] + c["ask"])
    parity = implied_forward([(k, v["call"], v["put"]) for k, v in mids.items() if len(v) == 2], t_years, rate)
    if parity is None or parity["pairs"] < rules["min_pairs"]:
        return {**out, "reason": "too_few_call_put_pairs"}
    forward = parity["forward"]
    if parity["forward_range"] / forward > rules["max_forward_range"]:
        return {**out, "reason": "forward_not_agreed"}
    if abs(forward / spot - 1) > rules["max_forward_spot_gap"]:
        return {**out, "reason": "forward_spot_mismatch"}
    out["arbitrage_violations"] = arbitrage_violations(contracts)
    if out["arbitrage_violations"]:
        return {**out, "reason": "executable_arbitrage"}
    wing = sorted((k, v["put" if k < forward else "call"], k >= forward) for k, v in mids.items()
                  if ("put" if k < forward else "call") in v)
    if not wing:
        return {**out, "reason": "too_few_strikes"}
    strikes, prices, is_call = (np.array(col) for col in zip(*wing))
    vols = implied_vols(forward * math.exp(-rate * t_years), strikes, t_years, prices, is_call, rate, 0.0)
    solved = np.isfinite(vols)
    strikes, vols, is_call = strikes[solved], vols[solved], is_call[solved].astype(bool)
    if min(int(is_call.sum()), int((~is_call).sum())) < rules["min_strikes_each_side"]:
        return {**out, "reason": "too_few_strikes"}
    x = np.log(strikes / forward)
    atm = _at_zero(x, vols ** 2 * t_years)
    if atm is None:
        return {**out, "reason": "forward_outside_strikes"}
    d1 = (-x + 0.5 * vols ** 2 * t_years) / (vols * math.sqrt(t_years))
    call_delta, put_delta = ndtr(d1), ndtr(-d1)
    put = _at_delta(put_delta[~is_call][::-1], vols[~is_call][::-1], 0.25)
    call = _at_delta(call_delta[is_call], vols[is_call], 0.25)
    out.update(atm_total_variance=atm, atm_vol=math.sqrt(atm / t_years), put_25d_vol=put, call_25d_vol=call,
               skew_25d=None if put is None or call is None else put - call)
    return out


def variance_to(end: datetime, start: datetime, curve: Sequence[tuple[datetime, float]]) -> float | None:
    """Total variance from ``start`` to ``end``: exact at an expiry, else linear in time between the two bracketing
    expiries. None without a bracket; nothing is extrapolated."""
    for (t0, w0), (t1, w1) in zip(curve, curve[1:]):
        if t0 < end < t1:
            return w0 + (w1 - w0) * (end - t0).total_seconds() / (t1 - t0).total_seconds()
    return next((w for t, w in curve if t == end and end > start), None)


def _tenor_vol(days: int, done: datetime, rows: Sequence[tuple[datetime, dict[str, Any]]], key: str) -> float | None:
    curve = [(t, row[key] ** 2 * row["t_years"]) for t, row in rows if row[key] is not None]
    w = variance_to(done + timedelta(days=days), done, curve)
    return None if w is None else math.sqrt(w * 365.0 / days)


def measure_capture(capture: Mapping[str, Any], rate: float, calendar: Any,
                    extra: Sequence[Mapping[str, Any]] = ()) -> dict[str, Any]:
    """Every implied measurement of an admitted capture, with the contracts of its admitted longer expiry (``extra``)."""
    done = _instant(capture["completed_at"])
    dropped: Counter[str] = Counter()
    by_expiry: dict[str, list[Mapping[str, Any]]] = {}
    contracts = [*capture["contracts"], *extra]
    for contract in contracts:
        problem = contract_problem(contract, done, calendar)
        if problem:
            dropped[problem] += 1
        else:
            by_expiry.setdefault(contract["expiry"], []).append(contract)
    expiries: dict[str, dict[str, Any]] = {}
    usable: list[tuple[datetime, dict[str, Any]]] = []
    for expiry in sorted(by_expiry):
        closes = calendar.for_date(date.fromisoformat(expiry)).closes
        t_years = (closes - done).total_seconds() / DEFINITIONS["expiry"]["year_seconds"]
        row = measure_expiry(by_expiry[expiry], spot=float(capture["spot"]), t_years=t_years, rate=rate)
        expiries[expiry] = row
        if row["reason"] is None:
            usable.append((closes, row))
    curve = [(t, row["atm_total_variance"]) for t, row in usable]
    tenors: dict[str, dict[str, float | None]] = {}
    for days in DEFINITIONS["implied"]["tenor_days"]:
        put, call = (_tenor_vol(days, done, usable, k) for k in ("put_25d_vol", "call_25d_vol"))
        tenors[str(days)] = {"atm_vol": _tenor_vol(days, done, usable, "atm_vol"),
                             "skew_25d": None if put is None or call is None else put - call}
    short, long = tenors["7"]["atm_vol"], tenors["30"]["atm_vol"]
    ois = [c.get("open_interest") for c in capture["contracts"]]
    return {
        "expiries": expiries, "tenors": tenors, "curve": curve,
        "term_slope_30_7": None if short is None or long is None else long - short,
        "calendar_violations": sum(b[1] < a[1] for a, b in zip(curve, curve[1:])),
        "contracts": len(contracts), "dropped_quotes": dict(sorted(dropped.items())),
        "open_interest": None if any(o is None for o in ois) else int(sum(ois)),
    }


# ── Realized side ────────────────────────────────────────────────────────────


def session_returns(day: date, previous: date, bars: Mapping[str, Mapping[str, Any]], actions: Mapping[str, Any],
                    calendar: Any) -> dict[str, Any]:
    """Overnight and intraday log returns of ``day``, or ``reason``."""
    bar, before = bars.get(day.isoformat()), bars.get(previous.isoformat())
    if bar is None or before is None:
        return {"reason": "bar_missing"}
    opened, closed, prior = _positive(bar.get("open")), _positive(bar.get("close")), _positive(before.get("close"))
    if opened is None or closed is None or prior is None:
        return {"reason": "bar_invalid"}
    if bar.get("source") != before.get("source"):
        return {"reason": "mixed_price_sources"}
    key = day.isoformat()
    paid, parted = (actions.get("dividends") or {}).get(key), (actions.get("splits") or {}).get(key)
    if paid is None and scheduled_ex_dividend(day, calendar):
        return {"reason": "dividend_amount_not_recorded"}
    dividend = 0.0 if paid is None else _number(paid.get("amount"))
    split = 1.0 if parted is None else _positive(parted.get("ratio"))
    if dividend is None or dividend < 0 or split is None:
        return {"reason": "action_invalid"}
    receipts = [_instant(action.get("received_at")) for action in (paid, parted) if action is not None]
    if None in receipts:
        return {"reason": "action_clock_missing"}
    overnight, intraday = math.log((opened + dividend) * split / prior), math.log(closed / opened)
    if max(abs(overnight), abs(intraday)) > DEFINITIONS["realized"]["max_unexplained_jump"]:
        return {"reason": "unexplained_price_jump"}
    return {"reason": None, "overnight": overnight, "intraday": intraday, "receipts": receipts}


def _receipt(bars: Mapping[str, Mapping[str, Any]], session: Any, field: str) -> tuple[datetime | None, str | None]:
    """When GRID received the ``field`` ("open" or "close") price of ``session``, or why that receipt can't be used."""
    received = _instant(bars[_session_day(session).isoformat()].get(f"{field}_received_at"))
    if received is None:
        return None, "bar_clock_missing"
    if received < (session.opens if field == "open" else session.closes):
        return None, f"bar_received_before_{field}"
    return received, None


def realized_target(index: int, horizon: int, sessions: Sequence[Any], bars: Mapping[str, Mapping[str, Any]],
                    actions: Mapping[str, Any], calendar: Any, as_of: datetime) -> dict[str, Any]:
    """Realized variance of the ``horizon`` sessions after ``sessions[index]``, or ``reason``."""
    out: dict[str, Any] = {"variance": None, "overnight": None, "intraday": None, "annualized_vol": None,
                           "window_end": None, "available_at": None, "reason": None}
    if index + horizon >= len(sessions):
        return {**out, "reason": "window_not_finished"}
    window = sessions[index: index + horizon + 1]
    out["window_end"] = window[-1].closes.isoformat()
    if window[-1].closes > as_of:
        return {**out, "reason": "window_not_finished"}
    total = overnight = intraday = 0.0
    receipts = []
    for before, session in zip(window, window[1:]):
        day = _session_day(session)
        part = session_returns(day, _session_day(before), bars, actions, calendar)
        if part["reason"]:
            return {**out, "reason": part["reason"], "reason_day": day.isoformat()}
        # The window starts at a close, so that price counts too: a late or revised one moves the availability.
        used = [(session, "open"), (session, "close")]
        for held, field in [(before, "close"), *used] if session is window[1] else used:
            received, problem = _receipt(bars, held, field)
            if problem:
                return {**out, "reason": problem, "reason_day": _session_day(held).isoformat()}
            receipts.append(received)
        receipts.extend(part["receipts"])
        total += (part["overnight"] + part["intraday"]) ** 2
        overnight += part["overnight"] ** 2
        intraday += part["intraday"] ** 2
    available = max(receipts)
    if available > as_of:
        return {**out, "reason": "input_received_after_as_of"}
    return {**out, "variance": total, "overnight": overnight, "intraday": intraday,
            "annualized_vol": math.sqrt(total * 252 / horizon), "available_at": available.isoformat()}


# ── Panel ────────────────────────────────────────────────────────────────────


def _session_day(session: Any) -> date:
    return date.fromisoformat(session.key.split(":")[1])


def capture_rate(capture: Mapping[str, Any], day: date) -> dict[str, Any] | None:
    """The rate saved with a capture, with its own clocks, or None when it is absent or was received after the capture."""
    held = capture.get("rate") or {}
    percent, received = _number(held.get("percent")), _instant(held.get("received_at"))
    try:
        rate_day = date.fromisoformat(held["day"])
    except (KeyError, TypeError, ValueError):
        return None
    if percent is None or received is None or received > _instant(capture["registered_at"]) or rate_day > day:
        return None
    age = (day - rate_day).days
    return {"value": percent / 100.0, "series": held.get("series"), "day": rate_day.isoformat(),
            "received_at": received.isoformat(), "age_days": age,
            "stale": age > DEFINITIONS["rate"]["stale_after_days"]}


def build_panel(inputs: Mapping[str, Any], calendar: Any) -> dict[str, Any]:
    """The panel and its manifest from saved inputs. Every session in the range has a row, measured or not."""
    if inputs.get("schema") != INPUTS_SCHEMA or inputs.get("ticker") != SYMBOL:
        raise ValueError(f"inputs must be {INPUTS_SCHEMA} for {SYMBOL}")
    as_of = _instant(inputs["as_of"])
    if as_of is None:
        raise ValueError("as_of must carry a timezone")
    start, end = date.fromisoformat(inputs["start"]), date.fromisoformat(inputs["end"])
    if start > end or not (calendar.covers(start) and calendar.covers(end)):
        raise ValueError("range outside the pinned session calendar")
    sessions = [s for s in calendar.sessions if _session_day(s) >= start]
    bars, actions = inputs["bars"], inputs.get("actions") or {}
    captures: dict[str, list[Mapping[str, Any]]] = {}
    for capture in inputs["captures"]:
        captures.setdefault(capture["day"], []).append(capture)

    rows = []
    for index, session in enumerate(sessions):
        day = _session_day(session)
        if day > end or session.closes > as_of:
            break
        row: dict[str, Any] = {"day": day.isoformat(), "closes": session.closes.isoformat(), "reason": None,
                               "provider": None, "features_known_at": None, "lead_seconds": None, "long_expiry": None,
                               "long_expiry_refused": {},
                               "implied": None}
        chosen = select_capture(captures.get(row["day"], []), session.closes)
        if chosen is None:
            stored = [c for c in captures.get(row["day"], []) if not is_long_expiry(c)]
            row["reason"] = "no_capture_before_close" if stored else "no_capture"
        else:
            row["provider"] = chosen.get("provider") or "not recorded"
            row["lead_seconds"] = round((session.closes - _instant(chosen["completed_at"])).total_seconds())
            row["reason"] = capture_problem(chosen, session.closes, as_of)
        rate = None
        if row["reason"] is None:
            rate = capture_rate(chosen, day)
            if rate is None:
                row["reason"] = "rate_not_available"
        curve: list[tuple[datetime, float]] = []
        if row["reason"] is None:
            used = [chosen]
            extras = long_expiries_of(chosen, captures[row["day"]])
            # Checked one by one before they are counted: a bad batch, or one that arrived after the close, must not take
            # away what was known at the close.
            problems = [long_expiry_problem(e, chosen, session.closes, as_of) for e in extras]
            good = [e for e, problem in zip(extras, problems) if problem is None]
            row["long_expiry_refused"] = _tally(p for p in problems if p is not None)
            if len(good) == 1:
                row["long_expiry"] = "used"
                used += good
            else:
                row["long_expiry"] = "more_than_one" if good else "none_usable" if extras else "none_stored"
            implied = measure_capture(chosen, rate["value"], calendar, [c for e in used[1:] for c in e["contracts"]])
            curve = implied.pop("curve")
            row.update(implied={**implied, "rate": rate},
                       features_known_at=max(_instant(c["registered_at"]) for c in used).isoformat())
            if not curve:
                row["reason"] = "no_usable_expiry"
        row["horizons"] = {}
        for horizon in DEFINITIONS["realized"]["horizons_sessions"]:
            target = realized_target(index, horizon, sessions, bars, actions, calendar, as_of)
            implied_variance, why = None, row["reason"]
            if why is None:
                if index + horizon >= len(sessions):
                    why = "window_past_calendar"
                else:
                    implied_variance = variance_to(sessions[index + horizon].closes, _instant(chosen["completed_at"]), curve)
                    why = None if implied_variance is not None else "no_expiry_at_or_around_window_end"
            row["horizons"][str(horizon)] = {"implied_variance": implied_variance, "implied_reason": why, "realized": target}
        rows.append(row)
    panel = {"schema": VERSION, "as_of": as_of.isoformat(), "rows": rows}
    panel["manifest"] = manifest(panel, inputs, calendar)
    return panel


def manifest(panel: Mapping[str, Any], inputs: Mapping[str, Any], calendar: Any) -> dict[str, Any]:
    """What was covered, what was left out and why. Counts, days and hashes only: no price, quote or volatility, so it
    can be published for a panel built from private-use captures."""
    rows = panel["rows"]
    horizons: dict[str, Any] = {}
    for key in map(str, DEFINITIONS["realized"]["horizons_sessions"]):
        cells = [r["horizons"][key] for r in rows]
        horizons[key] = {
            "implied": sum(c["implied_variance"] is not None for c in cells),
            "realized": sum(c["realized"]["variance"] is not None for c in cells),
            "both": sum(c["implied_variance"] is not None and c["realized"]["variance"] is not None for c in cells),
            "implied_reasons": _tally(c["implied_reason"] for c in cells),
            "realized_reasons": _tally(c["realized"]["reason"] for c in cells),
        }
    measured = [r for r in rows if r["reason"] is None]
    tenors = {str(d): sum(r["implied"]["tenors"][str(d)]["atm_vol"] is not None for r in measured)
              for d in DEFINITIONS["implied"]["tenor_days"]}
    dropped: Counter[str] = Counter()
    refused: Counter[str] = Counter()
    for r in measured:
        dropped.update(r["implied"]["dropped_quotes"])
        refused.update(e["reason"] for e in r["implied"]["expiries"].values() if e["reason"])
    return {
        "schema": VERSION + "-manifest", "definitions_sha256": digest(DEFINITIONS),
        "code_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "inputs_sha256": digest(inputs), "rows_sha256": digest(rows), "as_of": panel["as_of"],
        "calendar": calendar.version, "start": inputs["start"], "end": inputs["end"],
        "sessions": len(rows), "sessions_measured": len(measured),
        "excluded": {r["day"]: r["reason"] for r in rows if r["reason"]},
        "excluded_reasons": _tally(r["reason"] for r in rows),
        "providers": _tally(r["provider"] for r in rows),
        "contracts_read": sum(r["implied"]["contracts"] for r in measured),
        "dropped_quotes": dict(sorted(dropped.items())), "refused_expiries": dict(sorted(refused.items())),
        "long_expiry": _tally(r["long_expiry"] for r in rows),
        "long_expiry_refused": _tally(p for r in rows for p, n in r["long_expiry_refused"].items() for _ in range(n)),
        "stale_rates": sum(r["implied"]["rate"]["stale"] for r in measured),
        "tenors_measured": tenors, "horizons": horizons,
        "executable_quotes": False, "use": DEFINITIONS["use"],
    }


def _tally(values: Any) -> dict[str, int]:
    return dict(sorted(Counter(v for v in values if v).items()))
