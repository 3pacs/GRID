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
            "backfilled": False, "contracts": contracts}


def bars(start: date, end: date, *, up: float = 0.01) -> dict:
    """Alternating overnight +up/2 and intraday +up/2, then the reverse."""
    out, close = {}, SPOT
    for i, day in enumerate(d for d in CAL.days if start <= d <= end):
        step = up / 2 if i % 2 else -up / 2
        opened = close * math.exp(step)
        close = opened * math.exp(step)
        out[day.isoformat()] = {"open": opened, "close": close, "source": "tiingo",
                                "received_at": (CAL.for_date(day).closes + timedelta(hours=3)).isoformat()}
    return out


def inputs(*, start: date = DAY, end: date = DAY, captures: list[dict] | None = None, **over) -> dict:
    base = {"schema": svp.INPUTS_SCHEMA, "ticker": "SPY", "start": start.isoformat(), "end": end.isoformat(),
            "as_of": AS_OF.isoformat(), "captures": [capture(DAY)] if captures is None else captures,
            "bars": bars(date(2026, 10, 1), date(2027, 1, 29)),
            "rates": [{"day": "2026-10-01", "percent": RATE * 100, "received_at": "2026-10-02T12:00:00+00:00"}],
            "actions": {"splits": {}, "dividends": {"2026-12-18": 0.0}}}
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
    """A corrected bar, a new rate and a new capture that arrive later leave the earlier implied values alone."""
    before = only_row(inputs())
    changed = inputs()
    changed["rates"].append({"day": "2026-12-08", "percent": 9.0, "received_at": "2026-12-09T12:00:00+00:00"})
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
    (timedelta(days=90), "bar_received_after_as_of"),
])
def test_bar_receipts(received, reason):
    data = inputs()
    day = days_from(DAY, 2)[1]
    data["bars"][day.isoformat()]["received_at"] = (CAL.for_date(day).closes + received).isoformat()
    assert only_row(data)["horizons"]["1"]["realized"]["reason"] == reason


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
    data["actions"]["splits"] = {day: 2.0}
    assert only_row(data)["horizons"]["1"]["realized"]["variance"] == pytest.approx(0.01 ** 2)


def test_an_ex_dividend_window_waits_for_the_amount():
    day = date(2026, 12, 17)
    data = inputs(start=day, end=day, captures=[capture(day)], actions={"splits": {}, "dividends": {}})
    target = only_row(data)["horizons"]["1"]["realized"]
    assert (target["reason"], target["reason_day"]) == ("dividend_amount_not_recorded", "2026-12-18")
    bar = data["bars"]["2026-12-18"]
    bar["open"] -= 2.0
    data["actions"]["dividends"] = {"2026-12-18": 2.0}
    kept = only_row(data)["horizons"]["1"]["realized"]
    assert kept["overnight"] == pytest.approx(0.005 ** 2)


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
    assert (svp.VERSION, svp.digest(svp.DEFINITIONS)) == ("spy-vol-panel/1", PINNED)


PINNED = "b27018589fe1b9d658a7cbf7e81f240f4381f22d6be3962ddc7f4821bbc8943b"
