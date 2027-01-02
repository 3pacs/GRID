"""The SPY volatility panel on synthetic data (#1132): known answers, admission checks and replay examples.

Every number here is invented. The chain is priced from a chosen volatility curve, so the right answer is known.
"""

from __future__ import annotations

import json
import math
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone

import numpy as np
import pytest

from analysis import spy_vol_panel as svp
from analysis.factory_options import _bs_price
from ingestion.market_calendar import LIVE_XNYS, SessionManifest

CAL = SessionManifest((LIVE_XNYS,))
RATE = 0.04
SPOT = 600.0
DAY = date(2026, 12, 7)                      # a Monday; the next sessions run to an early close on 12-24
AS_OF = datetime(2027, 2, 1, tzinfo=timezone.utc)
KNOWN = "2026-10-02T12:00:00+00:00"


def days_from(day: date, count: int) -> list[date]:
    days = [d for d in CAL.days if d >= day]
    return days[:count]


def vol_at(strike: float, forward: float, atm: float) -> float:
    """A straight skew in log-strike: puts dearer than calls."""
    return atm - 0.35 * math.log(strike / forward)


def chain(day: date, done: datetime, expiries: list[date], *, batch: str = "b1", atm: float = 0.18, spot: float = SPOT,
          half_spread: float = 0.005) -> list[dict]:
    rows = []
    for expiry in expiries:
        t = (CAL.for_date(expiry).closes - done).total_seconds() / (365 * 86400)
        forward = spot * math.exp(RATE * t)
        width = max(6.0, 4.0 * spot * atm * math.sqrt(t))
        for strike in np.arange(math.ceil(spot - width), math.floor(spot + width) + 1, 1.0):
            for right in ("call", "put"):
                price = float(_bs_price(spot, np.array([strike]), t, np.array([vol_at(strike, forward, atm)]),
                                        np.array([right == "call"]), RATE, 0.0)[0])
                bid = price - half_spread
                rows.append({"batch_id": batch, "expiry": expiry.isoformat(), "right": right, "strike": float(strike),
                             "bid": max(bid, 0.0), "ask": price + half_spread, "open_interest": 10,
                             "quote_at": (done - timedelta(seconds=4)).isoformat()})
    return rows


def capture(day: date, *, lead: int = 360, ordinal: int = 1, batch: str = "b1", expiries: list[date] | None = None,
            **kw) -> dict:
    done = CAL.for_date(day).closes - timedelta(seconds=lead)
    contracts = chain(day, done, expiries or days_from(day, 9)[1:], batch=batch, **kw)
    return {"batch_id": batch, "ticker": "SPY", "day": day.isoformat(), "ordinal": ordinal,
            "started_at": (done - timedelta(seconds=10)).isoformat(), "completed_at": done.isoformat(),
            "registered_at": (done + timedelta(seconds=1)).isoformat(), "row_count": len(contracts),
            "spot": kw.get("spot", SPOT), "spot_at": (done - timedelta(seconds=3)).isoformat(), "provider": "cboe",
            "backfilled": False, "source": "options_closing", "companion_of": None, "contracts": contracts,
            "rate": {"series": "DTB3", "day": (day - timedelta(days=3)).isoformat(), "percent": RATE * 100,
                     "received_at": (done - timedelta(days=2)).isoformat()}}


def bars(start: date, end: date, *, up: float = 0.01) -> dict:
    """Alternating overnight +up/2 and intraday +up/2, then the reverse."""
    out, close = {}, SPOT
    for i, day in enumerate(d for d in CAL.days if start <= d <= end):
        step = up / 2 if i % 2 else -up / 2
        opened = close * math.exp(step)
        close = opened * math.exp(step)
        evening = (CAL.for_date(day).closes + timedelta(hours=3)).isoformat()
        out[day.isoformat()] = {"open": opened, "close": close, "source": "tiingo", "open_received_at": evening,
                                "close_received_at": evening}
    return out


def inputs(*, start: date = DAY, end: date = DAY, captures: list[dict] | None = None, **over) -> dict:
    base = {"schema": svp.INPUTS_SCHEMA, "ticker": "SPY", "start": start.isoformat(), "end": end.isoformat(),
            "as_of": AS_OF.isoformat(), "captures": [capture(DAY)] if captures is None else captures,
            "bars": bars(date(2026, 10, 1), date(2027, 1, 29)),
            "actions": {"splits": {}, "dividends": {"2026-12-18": {"amount": 0.0, "received_at": KNOWN}}}}
    base.update(over)
    return base


def only_row(data: dict) -> dict:
    rows = svp.build_panel(data, CAL)["rows"]
    assert len(rows) == 1
    return rows[0]


# ── Known answers ────────────────────────────────────────────────────────────


def test_the_volatility_and_skew_put_in_come_back_out():
    row = only_row(inputs())
    assert row["reason"] is None
    for expiry in row["implied"]["expiries"].values():
        assert expiry["reason"] is None
        assert expiry["atm_vol"] == pytest.approx(0.18, abs=5e-4)
        # The curve falls with strike, so the 25-delta put sits above and the 25-delta call below.
        assert expiry["call_25d_vol"] < expiry["atm_vol"] < expiry["put_25d_vol"]
        t = expiry["t_years"]
        assert expiry["skew_25d"] == pytest.approx(0.35 * 2 * 0.6745 * 0.18 * math.sqrt(t), rel=0.05)


def test_a_window_ending_at_an_expiry_uses_that_expiry():
    data = inputs()
    row = only_row(data)
    done = datetime.fromisoformat(data["captures"][0]["completed_at"])
    for h in ("1", "5"):
        end = CAL.for_date(days_from(DAY, 6)[int(h)]).closes
        t = (end - done).total_seconds() / (365 * 86400)
        assert row["horizons"][h]["implied_variance"] == pytest.approx(0.18 ** 2 * t, rel=0.01)


def test_variance_between_expiries_is_linear_in_time_and_never_extrapolated():
    t0 = datetime(2026, 12, 7, 21, tzinfo=timezone.utc)
    curve = [(t0 + timedelta(days=2), 0.002), (t0 + timedelta(days=6), 0.010)]
    assert svp.variance_to(t0 + timedelta(days=3), t0, curve) == pytest.approx(0.004)
    assert svp.variance_to(t0 + timedelta(days=6), t0, curve) == 0.010
    assert svp.variance_to(t0 + timedelta(days=1), t0, curve) is None
    assert svp.variance_to(t0 + timedelta(days=7), t0, curve) is None


def test_the_horizon_past_the_last_expiry_is_unmeasured_with_its_reason():
    cell = only_row(inputs())["horizons"]["21"]
    assert cell["implied_variance"] is None
    assert cell["implied_reason"] == "no_expiry_at_or_around_window_end"
    assert cell["realized"]["variance"] is not None      # the realized side does not depend on the option chain


def test_realized_parts():
    target = only_row(inputs())["horizons"]["5"]["realized"]
    assert target["variance"] == pytest.approx(5 * 0.01 ** 2)
    assert target["overnight"] == pytest.approx(5 * 0.005 ** 2)
    assert target["intraday"] == pytest.approx(5 * 0.005 ** 2)
    assert target["annualized_vol"] == pytest.approx(0.01 * math.sqrt(252))


# ── Clocks ───────────────────────────────────────────────────────────────────


def test_features_are_known_before_the_target_window_opens():
    row = only_row(inputs())
    assert datetime.fromisoformat(row["features_known_at"]) <= datetime.fromisoformat(row["closes"])
    for cell in row["horizons"].values():
        assert cell["realized"]["available_at"] > cell["realized"]["window_end"] > row["closes"]


def test_a_capture_after_the_close_is_never_used():
    late = capture(DAY, lead=-600, ordinal=2, batch="b2", atm=0.40)
    row = only_row(inputs(captures=[capture(DAY), late]))
    assert next(iter(row["implied"]["expiries"].values()))["atm_vol"] == pytest.approx(0.18, abs=5e-4)
    assert only_row(inputs(captures=[late]))["reason"] == "no_capture_before_close"


def test_a_later_row_changes_nothing_known_earlier():
    """A corrected bar that arrives later leaves the earlier implied values alone."""
    before = only_row(inputs())
    changed = inputs()
    changed["bars"][days_from(DAY, 2)[1].isoformat()]["close"] *= 1.05
    after = only_row(changed)
    assert after["implied"] == before["implied"]
    assert after["horizons"]["1"]["implied_variance"] == before["horizons"]["1"]["implied_variance"]
    assert after["horizons"]["1"]["realized"]["variance"] != before["horizons"]["1"]["realized"]["variance"]


def test_an_unfinished_window_has_no_target():
    as_of = CAL.for_date(days_from(DAY, 3)[2]).closes + timedelta(hours=6)
    row = only_row(inputs(as_of=as_of.isoformat()))
    assert row["horizons"]["1"]["realized"]["variance"] is not None
    assert row["horizons"]["5"]["realized"] == {**row["horizons"]["5"]["realized"], "variance": None,
                                                "reason": "window_not_finished"}


@pytest.mark.parametrize("received,reason", [
    (timedelta(minutes=-30), "bar_received_before_close"),       # an intraday bar is not the day's close
    (timedelta(days=90), "input_received_after_as_of"),
])
@pytest.mark.parametrize("which", [0, 1])                        # the window's starting close, and its last one
def test_close_receipts(received, reason, which):
    data = inputs()
    day = days_from(DAY, 2)[which]
    data["bars"][day.isoformat()]["close_received_at"] = (CAL.for_date(day).closes + received).isoformat()
    target = only_row(data)["horizons"]["1"]["realized"]
    assert (target["variance"], target["reason"]) == (None, reason)


def test_a_late_open_receipt_does_not_hide_a_close_taken_before_the_close():
    data = inputs()
    day = days_from(DAY, 2)[1]
    bar, closes = data["bars"][day.isoformat()], CAL.for_date(day).closes
    bar.update(close_received_at=(closes - timedelta(minutes=30)).isoformat(),
               open_received_at=(closes + timedelta(hours=5)).isoformat())
    assert only_row(data)["horizons"]["1"]["realized"]["reason"] == "bar_received_before_close"


def test_the_open_has_its_own_receipt_rule():
    data = inputs()
    day = days_from(DAY, 2)[1]
    bar, opens = data["bars"][day.isoformat()], CAL.for_date(day).opens
    bar["open_received_at"] = (opens + timedelta(minutes=1)).isoformat()
    assert only_row(data)["horizons"]["1"]["realized"]["reason"] is None
    bar["open_received_at"] = (opens - timedelta(minutes=1)).isoformat()
    assert only_row(data)["horizons"]["1"]["realized"]["reason"] == "bar_received_before_open"


def test_a_starting_close_received_after_the_window_moves_the_availability():
    data = inputs()
    before = only_row(data)["horizons"]["5"]["realized"]
    late = CAL.for_date(days_from(DAY, 6)[5]).closes + timedelta(days=4)
    data["bars"][DAY.isoformat()]["close_received_at"] = late.isoformat()
    after = only_row(data)["horizons"]["5"]["realized"]
    assert datetime.fromisoformat(before["available_at"]) < late == datetime.fromisoformat(after["available_at"])
    assert after["variance"] == before["variance"]


@pytest.mark.parametrize("which,field", [(0, "close"), (1, "open"), (1, "close")])
@pytest.mark.parametrize("clock", [None, "2026-12-09T01:00:00"])
def test_an_unknown_price_clock_is_named_not_invented(which, field, clock):
    data = inputs()
    day = days_from(DAY, 2)[which].isoformat()
    data["bars"][day][f"{field}_received_at"] = clock
    target = only_row(data)["horizons"]["1"]["realized"]
    assert (target["reason"], target["reason_day"], target["available_at"]) == ("bar_clock_missing", day, None)


def test_the_row_states_which_rate_it_used():
    rate = only_row(inputs())["implied"]["rate"]
    assert (rate["value"], rate["series"], rate["day"], rate["age_days"], rate["stale"]) == (RATE, "DTB3", "2026-12-04", 3, False)
    assert rate["received_at"] < only_row(inputs())["features_known_at"]


def test_an_old_rate_is_labelled_and_an_unknowable_one_is_refused():
    def with_rate(**change):
        held = capture(DAY)
        held["rate"].update(change)
        return svp.build_panel(inputs(captures=[held]), CAL)
    old = with_rate(day="2026-11-27")
    assert old["rows"][0]["implied"]["rate"]["stale"] is True and old["manifest"]["stale_rates"] == 1
    for change in ({"received_at": "2026-12-08T12:00:00+00:00"}, {"received_at": None}, {"percent": None},
                   {"day": "2026-12-08"}, {"day": None}):
        assert with_rate(**change)["rows"][0]["reason"] == "rate_not_available"


# ── Replay examples named in #1132 ───────────────────────────────────────────


def broken(change) -> dict:
    held = capture(DAY)
    change(held)
    return only_row(inputs(captures=[held]))


@pytest.mark.parametrize("change,reason", [
    (lambda c: c.update(spot=None), "spot_missing"),
    (lambda c: c.update(spot=0.0), "spot_missing"),
    (lambda c: c.update(spot_at=None), "spot_clock_missing"),
    (lambda c: c.update(spot_at=(datetime.fromisoformat(c["completed_at"]) - timedelta(minutes=15)).isoformat()),
     "spot_stale"),
    (lambda c: c.update(row_count=c["row_count"] + 1), "partial_capture"),
    (lambda c: c["contracts"][0].update(batch_id="other"), "mixed_capture_generations"),
    (lambda c: c["contracts"].__setitem__(1, dict(c["contracts"][0])), "duplicate_contract"),
    (lambda c: [r.update(quote_at=None) for r in c["contracts"]], "contract_quote_clock_missing"),
    (lambda c: c.update(ticker="QQQ"), "wrong_underlying"),
    (lambda c: c.update(ticker="SPX"), "wrong_underlying"),
    (lambda c: c.update(backfilled=True), "backfilled_capture"),
    (lambda c: c.update(registered_at="2026-12-07T21:30:00+00:00"), "registered_after_window_start"),
    (lambda c: c.update(registered_at="2026-12-07T20:54:00"), "capture_clock_missing_or_out_of_order"),
])
def test_a_bad_capture_is_refused_whole(change, reason):
    row = broken(change)
    assert row["reason"] == reason
    assert row["implied"] is None and row["features_known_at"] is None
    assert all(cell["implied_variance"] is None and cell["implied_reason"] == reason for cell in row["horizons"].values())


def test_an_early_capture_does_not_stand_in_for_the_close():
    assert only_row(inputs(captures=[capture(DAY, lead=3600)]))["reason"] == "snapshot_too_early"


def test_a_stale_chain_gives_no_volatility():
    def age(c):
        for r in c["contracts"]:
            r["quote_at"] = (datetime.fromisoformat(c["completed_at"]) - timedelta(minutes=20)).isoformat()
    row = broken(age)
    assert row["reason"] == "no_usable_expiry"
    dropped = row["implied"]["dropped_quotes"]
    assert set(dropped) == {"stale_quote", "no_bid"} and sum(dropped.values()) == row["implied"]["contracts"]


@pytest.mark.parametrize("change,reason", [
    ({"bid": 5.0, "ask": 4.0}, "crossed_quote"), ({"bid": -1.0}, "negative_quote"), ({"bid": 0.0}, "no_bid"),
    ({"bid": None}, "quote_missing"), ({"bid": float("nan")}, "quote_missing"), ({"bid": 1.0, "ask": 9.0}, "wide_quote"),
    ({"quote_at": "2026-12-07T20:59:00+00:00"}, "quote_after_capture"), ({"expiry": "2026-12-25"}, "expiry_not_a_session"),
    ({"expiry": "2030-01-04"}, "expiry_unknown"), ({"expiry": "2026-12-04"}, "expired"), ({"strike": 0}, "invalid_contract"),
])
def test_quote_checks(change, reason):
    held = capture(DAY)
    contract = {**held["contracts"][20], **change}
    assert svp.contract_problem(contract, datetime.fromisoformat(held["completed_at"]), CAL) == reason


def test_a_chain_from_another_spot_is_refused():
    """The strikes imply a forward near 600; a spot of 640 belongs to another moment."""
    row = broken(lambda c: c.update(spot=640.0))
    assert {e["reason"] for e in row["implied"]["expiries"].values()} == {"forward_spot_mismatch"}


def test_quotes_that_could_be_arbitraged_are_refused_and_noise_inside_the_spread_is_not():
    def lift(c):
        r = next(r for r in c["contracts"] if r["right"] == "call" and r["strike"] == 605.0)
        r["bid"] += 1.5
        r["ask"] += 1.5
    row = broken(lift)
    first = next(iter(row["implied"]["expiries"].values()))
    assert first["reason"] == "executable_arbitrage" and first["arbitrage_violations"] > 0
    quotes = [{"right": "call", "strike": k, "bid": b, "ask": a} for k, b, a in ((1, 2.9, 3.1), (2, 2.0, 2.3), (3, 0.9, 1.1))]
    assert svp.arbitrage_violations(quotes) == 0        # the middle mid is above the line, but not after the spread


def test_expiry_day_contracts_live_until_the_close_and_roll_off_after_it():
    held = capture(DAY, expiries=days_from(DAY, 4))
    row = only_row(inputs(captures=[held]))
    assert DAY.isoformat() in row["implied"]["expiries"]
    next_day = days_from(DAY, 2)[1]
    rolled = {**held["contracts"][0], "expiry": DAY.isoformat()}
    assert svp.contract_problem(rolled, CAL.for_date(next_day).closes - timedelta(minutes=6), CAL) == "expired"


def test_daylight_saving_moves_the_utc_close_not_the_measurement():
    summer, winter = date(2026, 10, 30), date(2026, 11, 2)
    assert CAL.for_date(summer).closes.hour == 20 and CAL.for_date(winter).closes.hour == 21
    held = capture(summer)
    row = only_row(inputs(start=summer, end=summer, captures=[held]))
    done = datetime.fromisoformat(held["completed_at"])
    seconds = 3 * 86400 + 3600 + 360            # Friday close to Monday close is one hour longer this weekend
    assert (CAL.for_date(winter).closes - done).total_seconds() == seconds
    assert row["horizons"]["1"]["implied_variance"] == pytest.approx(0.18 ** 2 * seconds / (365 * 86400), rel=0.01)


def test_an_early_close_ends_the_day_at_one():
    day = date(2026, 12, 24)
    assert only_row(inputs(start=day, end=day, captures=[capture(day)]))["reason"] is None
    at_four = capture(day, lead=360 - 3 * 3600)              # 15:54 New York, after the 13:00 close
    assert only_row(inputs(start=day, end=day, captures=[at_four]))["reason"] == "no_capture_before_close"


def test_a_split_is_not_a_move():
    data = inputs()
    day = days_from(DAY, 2)[1].isoformat()
    for key, bar in data["bars"].items():
        if key >= day:
            bar["open"] /= 2
            bar["close"] /= 2
    assert only_row(data)["horizons"]["1"]["realized"]["reason"] == "unexplained_price_jump"
    data["actions"]["splits"] = {day: {"ratio": 2.0, "received_at": KNOWN}}
    assert only_row(data)["horizons"]["1"]["realized"]["variance"] == pytest.approx(0.01 ** 2)


def test_an_ex_dividend_window_waits_for_the_amount():
    day = date(2026, 12, 17)
    data = inputs(start=day, end=day, captures=[capture(day)], actions={"splits": {}, "dividends": {}})
    target = only_row(data)["horizons"]["1"]["realized"]
    assert (target["reason"], target["reason_day"]) == ("dividend_amount_not_recorded", "2026-12-18")
    bar = data["bars"]["2026-12-18"]
    bar["open"] -= 2.0
    late = "2027-01-10T12:00:00+00:00"
    data["actions"]["dividends"] = {"2026-12-18": {"amount": 2.0, "received_at": late}}
    kept = only_row(data)["horizons"]["1"]["realized"]
    assert kept["overnight"] == pytest.approx(0.005 ** 2)
    assert kept["available_at"] == late                         # the amount is a price input like any other
    data["actions"]["dividends"]["2026-12-18"]["received_at"] = None
    assert only_row(data)["horizons"]["1"]["realized"]["reason"] == "action_clock_missing"


def test_scheduled_ex_dividend_sessions():
    assert [d.isoformat() for d in CAL.days if svp.scheduled_ex_dividend(d, CAL)] == [
        "2026-12-18", "2027-03-19", "2027-06-17", "2027-09-17", "2027-12-17"]


def test_missing_and_mixed_bars():
    data = inputs()
    day = days_from(DAY, 2)[1].isoformat()
    mixed = deepcopy(data)
    mixed["bars"][day]["source"] = "yfinance"
    assert only_row(mixed)["horizons"]["1"]["realized"]["reason"] == "mixed_price_sources"
    del data["bars"][day]
    assert only_row(data)["horizons"]["1"]["realized"]["reason"] == "bar_missing"


# ── The longer expiry kept from the same response ────────────────────────────

FAR = date(2027, 1, 15)                      # 39 days out; DAY's own capture ends on 12-17


def longer(main: dict, **change) -> dict:
    """The companion batch that ``ingestion/options_long_expiry.py`` stores: same clocks, lower ordinal, registered later."""
    done = datetime.fromisoformat(main["completed_at"])
    contracts = chain(DAY, done, [FAR], batch="long")
    return {**main, "batch_id": "long", "ordinal": main["ordinal"] - 1, "source": SOURCE, "companion_of": main["batch_id"],
            "registered_at": (done + timedelta(seconds=9)).isoformat(), "row_count": len(contracts),
            "contracts": contracts, "rate": None, **change}


SOURCE = svp.DEFINITIONS["long_expiry"]["source"]


def test_the_longer_expiry_makes_the_long_window_and_tenor_measurable():
    main = capture(DAY)
    alone, both = only_row(inputs(captures=[main])), only_row(inputs(captures=[longer(main), main]))
    assert (alone["long_expiry"], both["long_expiry"]) == ("none_stored", "used")
    assert alone["implied"]["tenors"]["30"]["atm_vol"] is None and alone["horizons"]["21"]["implied_variance"] is None
    assert both["implied"]["tenors"]["30"]["atm_vol"] == pytest.approx(0.18, abs=5e-4)
    end, done = CAL.for_date(days_from(DAY, 22)[21]).closes, datetime.fromisoformat(main["completed_at"])
    assert both["horizons"]["21"]["implied_variance"] == pytest.approx(
        0.18 ** 2 * (end - done).total_seconds() / (365 * 86400), rel=0.01)
    # What the closing capture measured by itself does not move.
    assert {k: v for k, v in both["implied"]["expiries"].items() if k != FAR.isoformat()} == alone["implied"]["expiries"]
    assert both["implied"]["tenors"]["7"] == alone["implied"]["tenors"]["7"]
    assert both["horizons"]["1"] == alone["horizons"]["1"]
    assert both["implied"]["open_interest"] == alone["implied"]["open_interest"]
    # Known only once the later of the two batches was registered.
    assert datetime.fromisoformat(both["features_known_at"]) == datetime.fromisoformat(longer(main)["registered_at"])


@pytest.mark.parametrize("change,reason", [
    ({"registered_at": "2026-12-07T21:00:01+00:00"}, "registered_after_window_start"),
    ({"spot": 601.0}, "not_the_same_response"),
    ({"provider": "schwab"}, "not_the_same_response"),
    ({"completed_at": "2026-12-07T20:54:01+00:00"}, "not_the_same_response"),
    ({"row_count": 1}, "partial_capture"),
    ({"source": "options_dedicated"}, "wrong_source"),
    ({"backfilled": True}, "backfilled_capture"),
])
def test_a_longer_expiry_that_does_not_belong_is_left_out_and_named(change, reason):
    main = capture(DAY)
    alone, row = only_row(inputs(captures=[main])), only_row(inputs(captures=[longer(main, **change), main]))
    assert row == {**alone, "long_expiry": "none_usable", "long_expiry_refused": {reason: 1}}


def only(contracts: list[dict]) -> dict:
    return {"contracts": contracts, "row_count": len(contracts)}


def test_a_longer_expiry_of_the_wrong_shape_is_left_out():
    main, held = capture(DAY), longer(capture(DAY))
    done = datetime.fromisoformat(main["completed_at"])
    alone = only_row(inputs(captures=[main]))
    for contracts, reason in (
            ([c for c in held["contracts"] if c["right"] == "call"], "not_one_expiry_with_calls_and_puts"),
            (chain(DAY, done, [FAR, date(2027, 1, 22)], batch="long"), "not_one_expiry_with_calls_and_puts"),
            (chain(DAY, done, [date(2027, 1, 8)], batch="long"), "expiry_too_near")):
        row = only_row(inputs(captures=[{**held, **only(contracts)}, main]))
        assert row == {**alone, "long_expiry": "none_usable", "long_expiry_refused": {reason: 1}}
    at_35 = only_row(inputs(captures=[{**held, **only(chain(DAY, done, [DAY + timedelta(days=35)], batch="long"))}, main]))
    assert at_35["long_expiry"] == "used"
    has_it = capture(DAY, expiries=[*days_from(DAY, 9)[1:], FAR])
    assert only_row(inputs(captures=[longer(has_it), has_it]))["long_expiry_refused"] == {"expiry_already_in_the_capture": 1}


def test_a_bad_or_late_second_batch_does_not_take_away_the_good_one():
    """What was known at the close stays known: a row that arrives later changes the note beside it, not the measurement."""
    main = capture(DAY)
    good = longer(main)
    before = only_row(inputs(captures=[good, main], as_of="2026-12-07T21:00:00+00:00"))
    assert before["long_expiry"] == "used" and before["long_expiry_refused"] == {}
    held = [{**c, "batch_id": "long 2"} for c in good["contracts"]]
    late = {**good, "batch_id": "long 2", "ordinal": 7, "contracts": held, "registered_at": "2026-12-07T23:00:00+00:00"}
    for order in ([good, late, main], [late, good, main]):
        for bad, reason in ((late, "registered_after_window_start"), ({**late, "registered_at": good["registered_at"],
                                                                     "spot": 601.0}, "not_the_same_response")):
            panel = svp.build_panel(inputs(captures=[bad if c is late else c for c in order]), CAL)
            row = panel["rows"][0]
            assert row["long_expiry"] == "used" and row["long_expiry_refused"] == {reason: 1}
            assert (row["implied"], row["features_known_at"]) == (before["implied"], before["features_known_at"])
            assert panel["manifest"]["long_expiry_refused"] == {reason: 1}


def test_two_good_longer_expiries_are_both_refused():
    main = capture(DAY)
    good = longer(main)
    second = {**good, "batch_id": "long 2", "ordinal": 7, "contracts": [{**c, "batch_id": "long 2"} for c in good["contracts"]]}
    alone = only_row(inputs(captures=[main]))
    assert only_row(inputs(captures=[good, second, main])) == {**alone, "long_expiry": "more_than_one"}


def test_the_longer_expiry_never_stands_in_for_the_capture():
    """Whatever its ordinal: alone it is no capture, and it goes only with the capture it names."""
    main = capture(DAY)
    late = longer(main, ordinal=main["ordinal"] + 5)
    assert only_row(inputs(captures=[late]))["reason"] == "no_capture"
    row = only_row(inputs(captures=[main, late]))
    assert (row["reason"], row["long_expiry"]) == (None, "used")
    other = longer(main, companion_of="an earlier capture")
    assert only_row(inputs(captures=[main, other]))["long_expiry"] == "none_stored"


def test_a_later_capture_by_another_job_does_not_replace_the_closing_run():
    """On 2026-12-30 another job finished two minutes after the closing run, and the longer expiry was lost with it."""
    main = capture(DAY, ordinal=5)
    other = {**capture(DAY, ordinal=9, batch="other", lead=207), "source": "oracle_forward"}
    row = only_row(inputs(captures=[longer(main), main, other]))
    assert (row["lead_seconds"], row["long_expiry"]) == (360, "used")
    # Without a closing run by the close, the last capture of any job is used, as before the closing run existed.
    earlier = {**capture(DAY, ordinal=8, batch="earlier", lead=500), "source": "daily_scheduler"}
    after = capture(DAY, ordinal=10, lead=-60)
    for held in ([earlier, other], [earlier, other, after]):
        assert only_row(inputs(captures=held))["lead_seconds"] == 207


@pytest.mark.parametrize("change,reason", [
    ({"registered_at": "2026-12-07T21:00:01+00:00"}, "registered_after_window_start"),
    ({"spot": None}, "spot_missing"),
])
def test_a_refused_closing_run_is_not_replaced_by_a_better_capture(change, reason):
    main = capture(DAY, ordinal=5)
    other = {**capture(DAY, ordinal=9, batch="other", lead=207), "source": "oracle_forward"}
    assert only_row(inputs(captures=[other]))["reason"] is None         # usable by itself
    row = only_row(inputs(captures=[longer(main), {**main, **change}, other]))
    assert (row["reason"], row["implied"], row["features_known_at"], row["long_expiry"]) == (reason, None, None, None)


def test_an_unreadable_expiry_costs_only_the_longer_expiry():
    main = capture(DAY)
    held = longer(main)
    for bad in ("soon", None):
        row = only_row(inputs(captures=[{**held, "contracts": [{**c, "expiry": bad, "strike": i} for i, c in enumerate(held["contracts"])]}, main]))
        assert (row["reason"], row["long_expiry_refused"]) == (None, {"expiry_unreadable": 1})


def test_the_source_and_the_35_days_are_the_writers_own():
    from ingestion.options_long_expiry import CAPTURE_SOURCE, MIN_DAYS, PARENT_SOURCE

    assert svp.DEFINITIONS["snapshot"]["closing_source"] == PARENT_SOURCE
    assert (SOURCE, svp.DEFINITIONS["long_expiry"]["min_days"]) == (CAPTURE_SOURCE, MIN_DAYS)


# ── Panel and manifest ───────────────────────────────────────────────────────


def test_every_session_has_a_row_and_a_gap_stays_a_gap():
    end = days_from(DAY, 3)[2]
    first, last = capture(DAY), capture(end, batch="b3")
    panel = svp.build_panel(inputs(end=end, captures=[first, last]), CAL)
    assert [r["reason"] for r in panel["rows"]] == [None, "no_capture", None]
    made = panel["manifest"]
    assert (made["sessions"], made["sessions_measured"]) == (3, 2)
    assert made["excluded"] == {days_from(DAY, 2)[1].isoformat(): "no_capture"}
    assert made["horizons"]["1"]["both"] == 2 and made["executable_quotes"] is False


def test_replay_gives_the_same_hashes_and_a_changed_quote_does_not():
    data = inputs()
    first = svp.build_panel(data, CAL)["manifest"]
    again = svp.build_panel(json.loads(svp.canonical(data)), CAL)["manifest"]
    assert first == again
    data["captures"][0]["contracts"][30]["ask"] += 0.01
    assert svp.build_panel(data, CAL)["manifest"]["inputs_sha256"] != first["inputs_sha256"]


def test_the_manifest_holds_no_measured_number():
    """Private-use captures: the manifest may be published, so it carries counts, days, names and hashes only."""
    def leaves(value):
        for item in (value.values() if isinstance(value, dict) else value if isinstance(value, list) else [value]):
            if isinstance(item, (dict, list)):
                yield from leaves(item)
            else:
                yield item
    held = list(leaves(svp.build_panel(inputs(), CAL)["manifest"]))
    assert held and not any(isinstance(v, float) for v in held)


@pytest.mark.parametrize("over", [{"ticker": "SPX"}, {"schema": "other"}, {"as_of": "2027-02-01T00:00:00"},
                                  {"start": "2020-01-02"}, {"end": "2028-06-01"}])
def test_inputs_outside_the_contract_are_refused(over):
    with pytest.raises(ValueError):
        svp.build_panel({**inputs(), **over}, CAL)


def test_definitions_are_pinned_to_the_version():
    """Changing a definition changes what every row means: raise VERSION and this hash together."""
    assert (svp.VERSION, svp.digest(svp.DEFINITIONS)) == ("spy-vol-panel/4", PINNED)


PINNED = "c705ddaa70e7af5ba6f9d036415a86b9a5cb590d99586c2361595a6a66399edb"
