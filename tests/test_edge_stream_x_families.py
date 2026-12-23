"""Edge stream: the 2026-12-16 X-post families (RS1, RS2, OE1 on minute bars with a 60-session
look-back; DP1, SK1, SK2 on daily closes and GRID series read at the decision instant)."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import numpy as np
import pytest

from alpha_research.edge_stream import families as F
from alpha_research.edge_stream import ledger as L
from alpha_research.edge_stream import policy as P
from alpha_research.edge_stream import runner as R
from alpha_research.edge_stream import sanity as S
from alpha_research.edge_stream import series as SR
from alpha_research.edge_stream import template_queue as TQ
from alpha_research.edge_stream.data import SourceError, StaticDailySource, StaticSource

TODAY = date(2026, 12, 17)  # a Thursday
NOW = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)
NEW = ("RS1", "RS2", "OE1", "DP1", "SK1", "SK2")


def weekdays(start: date, end: date) -> list[str]:
    out, d = [], start
    while d < end:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def minute_session(rng, open_px: float = 100.0, bar_range: float = 0.0004, spike: dict | None = None) -> list[tuple]:
    """390 one-minute RTH bars. ``spike``: {"slot": "11:00", "move": +0.01} makes that 5-minute bar wide."""
    bars, px = [], open_px
    for m in range(570, 960):
        hm = f"{m // 60:02d}:{m % 60:02d}"
        o = px
        step = rng.normal(0, 0.00005)
        if spike is not None:
            s = int(spike["slot"][:2]) * 60 + int(spike["slot"][3:])
            if s <= m < s + 5:
                step = spike["move"] / 5
        c = o * (1 + step)
        hi, lo = max(o, c) * (1 + bar_range / 2), min(o, c) * (1 - bar_range / 2)
        bars.append((hm, o, hi, lo, c, 1000.0))
        px = c
    return bars


def history(n: int = 70, seed: int = 3) -> list[list[tuple]]:
    rng = np.random.default_rng(seed)
    return [minute_session(rng) for _ in range(n)]


# --- shared helpers ---------------------------------------------------------------------

def test_five_minute_bars_on_the_0930_grid():
    bars = [("09:30", 10, 11, 9, 10.5, 1), ("09:31", 10.5, 12, 10, 11, 1), ("09:34", 11, 11.5, 10.8, 11.2, 1),
            ("09:35", 11.2, 11.3, 11.0, 11.1, 1)]
    fb = F.five_minute(bars)
    assert fb[0] == ("09:30", 10, 12, 9, 11.2, 3)
    assert fb[1] == ("09:35", 11.2, 11.3, 11.0, 11.1, 1)


def test_percentile_matches_numpy():
    xs = list(np.random.default_rng(1).normal(size=37))
    for q in (0, 10, 50, 80, 90, 100):
        assert F._percentile(xs, q) == pytest.approx(float(np.percentile(xs, q)))


# --- RS1 / RS2 ----------------------------------------------------------------------------

@pytest.mark.parametrize("fid,sign", [("RS1", -1), ("RS2", 1)])
def test_range_spike_trades_the_first_spike_in_its_direction(fid, sign):
    fam = F.FAMILIES[fid]
    today = minute_session(np.random.default_rng(9), spike={"slot": "11:00", "move": 0.01})
    tr = fam.window_trade(history(), today, "SPY", "2027-01-05")
    assert tr is not None and tr["spike_slot"] == "11:00" and tr["side"] == sign
    assert tr["entry"] == next(b for b in today if b[0] == "11:05")[1]  # open of the bar after the spike
    assert tr["exit"] == next(b for b in today if b[0] == "11:34")[4]   # 30 minutes later
    assert tr["net"] == pytest.approx(tr["gross"] - tr["cost_rt"])


def test_range_spike_ignores_ordinary_bars_and_dojis():
    fam = F.FAMILIES["RS1"]
    assert fam.window_trade(history(), minute_session(np.random.default_rng(9)), "SPY", "d") is None
    doji = minute_session(np.random.default_rng(9), spike={"slot": "11:00", "move": 0.0}, bar_range=0.0004)
    wide = [(b[0], b[1], b[2] * (1.01 if b[0] == "11:02" else 1), b[3], b[4], b[5]) for b in doji]
    # the wide bar's open and close are equal to within noise, but not exactly: force a true doji
    fb = [b for b in F.five_minute(wide) if b[0] == "11:00"][0]
    fixed = [(b[0], b[1], b[2], b[3], fb[1] if b[0] == "11:04" else b[4], b[5]) for b in wide]
    assert fam.window_trade(history(), fixed, "SPY", "d") is None


def test_range_spike_needs_enough_history_per_slot():
    fam = F.FAMILIES["RS2"]
    today = minute_session(np.random.default_rng(9), spike={"slot": "11:00", "move": 0.01})
    assert fam.window_trade(history(30), today, "SPY", "d") is None


def test_range_spike_decision_does_not_see_later_bars():
    fam = F.FAMILIES["RS1"]
    base = minute_session(np.random.default_rng(9), spike={"slot": "11:00", "move": 0.01})
    later_changed = [b if b[0] < "11:05" else (b[0], b[1] * 2, b[2] * 2, b[3] * 2, b[4] * 2, b[5]) for b in base]
    a = fam.window_trade(history(), base, "SPY", "d")
    b = fam.window_trade(history(), later_changed, "SPY", "d")
    assert (a["side"], a["spike_slot"]) == (b["side"], b["spike_slot"])


# --- OE1 ----------------------------------------------------------------------------------

def _drift_session(rng, x: float) -> list[tuple]:
    """A session that runs ``x`` from the open by 10:30 and flat after."""
    bars, px, o0 = [], 100.0, 100.0
    for m in range(570, 960):
        hm = f"{m // 60:02d}:{m % 60:02d}"
        o = px
        c = o0 * (1 + x * min(1.0, (m - 569) / 60)) * (1 + rng.normal(0, 0.00002))
        bars.append((hm, o, max(o, c), min(o, c), c, 1.0))
        px = c
    return bars


def test_open_excursion_fades_a_large_morning_run():
    fam = F.FAMILIES["OE1"]
    rng = np.random.default_rng(4)
    past = [_drift_session(rng, x) for x in np.linspace(-0.004, 0.004, 60)]
    down = fam.window_trade(past, _drift_session(rng, -0.01), "SPY", "d")
    up = fam.window_trade(past, _drift_session(rng, 0.01), "SPY", "d")
    assert down["side"] == 1 and up["side"] == -1
    assert down["threshold"] == pytest.approx(F._percentile([abs(fam.excursion(b)) for b in past], 80.0))
    assert fam.window_trade(past, _drift_session(rng, 0.001), "SPY", "d") is None
    assert fam.window_trade(past[:30], _drift_session(rng, -0.01), "SPY", "d") is None


# --- daily-signal families ----------------------------------------------------------------

def _cutoff_utc(day: str) -> datetime:
    return F.FAMILIES["DP1"].cutoff(day).astimezone(timezone.utc)


def test_series_value_counts_only_once_pulled_by_the_decision_instant():
    d = "2027-01-06"
    late = (datetime.fromisoformat(d).replace(hour=22, tzinfo=timezone.utc)).isoformat()  # after 15:30 ET
    early = (datetime.fromisoformat(d).replace(hour=14, tzinfo=timezone.utc)).isoformat()
    src = SR.StaticSeriesSource({"x": [("2027-01-05", 1.0, early), ("2027-01-06", 2.0, late)]})
    got = src.known("x", "S", date(2027, 1, 1), F.FAMILIES["DP1"].cutoff(d))
    assert got == [("2027-01-05", 1.0)]
    nxt = src.known("x", "S", date(2027, 1, 1), F.FAMILIES["DP1"].cutoff("2027-01-07"))
    assert nxt == [("2027-01-05", 1.0), ("2027-01-06", 2.0)]
    with pytest.raises(ValueError):
        src.known("x", "S", date(2027, 1, 1), datetime(2027, 1, 7, 15, 0))


def test_cutoff_is_1530_new_york():
    assert F.FAMILIES["SK1"].cutoff("2027-01-06").astimezone(timezone.utc).strftime("%H:%M") == "20:30"
    assert F.FAMILIES["SK1"].cutoff("2027-07-06").astimezone(timezone.utc).strftime("%H:%M") == "19:30"


def test_daily_decide_refuses_the_decision_days_close_and_later_series():
    fam = F.FAMILIES["DP1"]
    closes = {d: 100.0 for d in weekdays(date(2026, 10, 1), date(2027, 1, 6))}
    with pytest.raises(F.LookaheadError):
        fam.decide("SPY", {**closes, "2027-01-06": 100.0}, {"s": [("2027-01-05", 0.5)]}, "2027-01-06")
    with pytest.raises(F.LookaheadError):
        fam.decide("SPY", closes, {"s": [("2027-01-07", 0.5)]}, "2027-01-06")
    assert fam.decide("SPY", closes, {"s": [("2026-12-20", 0.5)]}, "2027-01-06") == "stale:s"


@pytest.mark.parametrize("ratios,trend,side", [((0.4,) * 5 + (0.5,) * 5, -1, 1), ((0.5,) * 5 + (0.4,) * 5, 1, -1),
                                               ((0.4,) * 5 + (0.5,) * 5, 1, 0)])
def test_dp1_signal(ratios, trend, side):
    fam = F.FAMILIES["DP1"]
    closes = [100.0] * 49 + [99.0 if trend < 0 else 101.0]
    obs = [(f"2027-01-{i + 1:02d}", v) for i, v in enumerate(ratios)]
    assert fam.signal("SPY", closes, {"s": obs}, "2027-01-20") == side


def test_sk1_signal_uses_prior_changes_only():
    fam = F.FAMILIES["SK1"]
    rng = np.random.default_rng(2)
    vals = list(130 + np.cumsum(rng.normal(0, 1, 300)))
    obs = [(f"d{i:04d}", v) for i, v in enumerate(vals)]
    drop = obs + [("d9999", vals[-5] - 50.0)]
    jump = obs + [("d9999", vals[-5] + 50.0)]
    assert fam.signal("SPY", [100.0] * 50, {"s": drop}, "x") == 1
    assert fam.signal("SPY", [100.0] * 50, {"s": jump}, "x") == -1
    assert fam.signal("SPY", [100.0] * 50, {"s": obs[:100]}, "x") == "short_history"


def test_sk2_signal():
    fam = F.FAMILIES["SK2"]
    past = [(f"d{i:03d}", 0.6 + 0.001 * i) for i in range(60)]
    below, above = [100.0] * 49 + [99.0], [100.0] * 49 + [101.0]
    assert fam.signal("SPY", below, {"s": past + [("z", 0.9)]}, "x") == -1
    assert fam.signal("SPY", above, {"s": past + [("z", 0.3)]}, "x") == 1
    assert fam.signal("SPY", above, {"s": past + [("z", 0.9)]}, "x") == 0
    assert fam.signal("SPY", below, {"s": past[:30] + [("z", 0.9)]}, "x") == "short_history"


def _daily_world(start: date, end: date, effect: float, seed: int = 5):
    """SPY/QQQ/IWM daily bars, a FINRA ratio per ticker that flips every 20 days, pulled at 22:00 UTC
    the next day (so a value is first usable two sessions later). ``effect`` plants drift after a
    DP1 signal."""
    rng = np.random.default_rng(seed)
    days = weekdays(start, end)
    bars, rows = {}, {}
    for t in ("SPY", "QQQ", "IWM"):
        px, out, ratio = 100.0, [], []
        for i, d in enumerate(days):
            px *= 1 + rng.normal(0, 0.005) + (effect if (i // 20) % 2 == 0 else -effect)
            out.append((d, px, px))
            v = 0.45 + (0.05 if (i // 20) % 2 == 0 else -0.05) * min(1.0, (i % 20) / 10)
            pulled = (datetime.fromisoformat(d) + timedelta(days=1)).replace(hour=22, tzinfo=timezone.utc)
            ratio.append((d, v, pulled.isoformat()))
        bars[t] = out
        rows[f"finra:short_volume_agg:{t.lower()}_ratio"] = ratio
    return StaticDailySource(bars), SR.StaticSeriesSource(rows), days


def test_daily_collect_is_point_in_time_and_one_position_at_a_time():
    fam = F.FAMILIES["DP1"]
    daily, series, _ = _daily_world(date(2026, 6, 1), date(2027, 6, 1), 0.0)
    got = fam.collect(["SPY", "QQQ", "IWM"], date(2026, 10, 1), date(2027, 5, 1), daily, series)
    assert got["trades"]
    by_t: dict[str, list] = {}
    for tr in got["trades"]:
        by_t.setdefault(tr["instrument"], []).append(tr)
        assert tr["exit_day"] < "2027-05-01" and tr["entry_day"] >= "2026-10-01"
        assert tr["session"] == F.iso_week(tr["entry_day"])
        carry = P.SHORT_CARRY_ANNUAL * (date.fromisoformat(tr["exit_day"]) - date.fromisoformat(tr["entry_day"])).days / 365
        assert tr["cost_rt"] == pytest.approx(tr["net"] * -1 + tr["gross"])
        if tr["side"] < 0:
            assert tr["cost_rt"] > carry
    for trs in by_t.values():
        for a, b in zip(trs, trs[1:]):
            assert b["entry_day"] > a["exit_day"]
    # every series value a decision used was pulled before that decision's 15:30 ET
    for rec in got["used"]["series"].values():
        for d, day in rec["by_day"].items():
            if day["n"]:
                assert day["newest"] <= (date.fromisoformat(d) - timedelta(days=1)).isoformat()
        for _obs_date, _value, pulled in rec["obs"]:
            assert pulled is not None


def test_daily_manifest_covers_every_consumed_observation():
    """Changing earlier inputs while keeping the newest one changes the manifest (Codex review, PR #1788)."""
    fam = F.FAMILIES["DP1"]
    daily, series, _ = _daily_world(date(2026, 6, 1), date(2027, 6, 1), 0.0)
    a = fam.collect(["SPY"], date(2026, 10, 1), date(2027, 5, 1), daily, series)
    sid = "finra:short_volume_agg:spy_ratio"
    rows = [list(r) for r in series._rows[sid]]
    target = next(i for i, r in enumerate(rows) if r[0] == "2026-11-02")
    rows[target][1] += 0.2                                   # one older ratio, not anyone's newest on most days
    b = fam.collect(["SPY"], date(2026, 10, 1), date(2027, 5, 1), daily,
                    SR.StaticSeriesSource({**series._rows, sid: [tuple(r) for r in rows]}))
    assert P.canonical_bytes(a["used"]) != P.canonical_bytes(b["used"])
    a_days, b_days = a["used"]["series"][sid]["by_day"], b["used"]["series"][sid]["by_day"]
    later = next(d for d, day in a_days.items() if d in b_days and day["first"] <= "2026-11-02" < day["newest"])
    assert a_days[later]["newest"] == b_days[later]["newest"] and a_days[later]["n"] == b_days[later]["n"]
    assert a_days[later]["sha256"] != b_days[later]["sha256"]


def test_daily_families_skip_early_close_entries():
    """The 13:00 auction is over before the 15:30 decision: no entry that day, and no late receipt is read."""
    fam = F.FAMILIES["DP1"]
    daily, series, _ = _daily_world(date(2026, 6, 1), date(2027, 1, 31), 0.003)
    got = fam.collect(["SPY", "QQQ", "IWM"], date(2026, 10, 1), date(2027, 1, 20), daily, series)
    half_days = {"2026-11-27", "2026-12-24"}
    assert not {tr["entry_day"] for tr in got["trades"]} & half_days
    assert got["skipped"].get("early_close", 0) >= 1   # half-days met while a position is open are not counted
    assert not set(got["used"]["series"]["finra:short_volume_agg:spy_ratio"]["by_day"]) & half_days


def test_close_et_matches_the_grid_calendar():
    from ingestion.market_calendar import is_market_open, market_close_time

    d = date(2026, 1, 1)
    while d < date(2029, 1, 1):
        if is_market_open(d):
            assert F.FAMILIES["SK1"].close_et(d.isoformat()) == market_close_time(d).strftime("%H:%M"), d
        d += timedelta(days=1)


def test_daily_look_end_to_end_through_the_runner(tmp_path):
    daily, series, _ = _daily_world(date(2026, 1, 2), date(2027, 12, 31), 0.002)
    prop = F.build_proposal({"family": "DP1", "group": "us_equity_index", "instruments": ["SPY", "QQQ", "IWM"],
                             "lane": "history"}, date(2027, 12, 1))
    prop["window"] = {"start": "2026-06-01", "end": "2027-12-01"}
    prop["policy_sha256"] = P.policy_sha256()
    look, body = R.compute_look("a" * 64, prop, None, date(2027, 12, 1), {"daily": daily, "series": series})
    assert look["verdict"] in ("PASS", "FAIL", "UNDERPOWERED", "EPISODE")
    assert look["trials"][0]["n"] > 50 and b"ISO week of entry" in body


def test_daily_family_without_a_series_source_is_deferred_not_sealed(tmp_path):
    with pytest.raises(SourceError):
        R._sources_ready(F.FAMILIES["SK1"], {"daily": StaticDailySource({})})
    with pytest.raises(SourceError):
        R._sources_ready(F.FAMILIES["SK1"], {"daily": StaticDailySource({}),
                                             "series": SR.StaticSeriesSource({}, why_not_ready="no db")})
    R._sources_ready(F.FAMILIES["SK1"], {"daily": StaticDailySource({}), "series": SR.StaticSeriesSource({})})


# --- the window look through the runner ----------------------------------------------------

def test_window_look_end_to_end_through_the_runner():
    rng = np.random.default_rng(12)
    days = weekdays(date(2026, 8, 1), date(2027, 2, 1))
    bars = {t: {d: minute_session(rng, spike={"slot": "11:00", "move": 0.01} if i % 3 == 0 and i > 70 else None)
                for i, d in enumerate(days)} for t in ("SPY", "QQQ", "IWM")}
    prop = F.build_proposal({"family": "RS1", "group": "us_equity_index", "instruments": ["SPY", "QQQ", "IWM"],
                             "lane": "history"}, date(2027, 2, 1))
    prop["window"] = {"start": "2026-12-01", "end": "2027-02-01"}
    prop["policy_sha256"] = P.policy_sha256()
    look, _ = R.compute_look("b" * 64, prop, StaticSource(bars), date(2027, 2, 1))
    assert look["trials"][0]["n"] > 0
    # the look read the 60 prior sessions as input: the warm-up reaches back past the window start
    first_needed = sorted(d for d in days if d >= "2026-12-01")[0]
    assert days.index(first_needed) >= F.FAMILIES["RS1"].lookback_sessions


# --- registration gates and hashes ---------------------------------------------------------

def _state() -> L.StreamState:
    return L.StreamState(policy=P.policy_payload(), policy_sha256=P.policy_sha256())


@pytest.mark.parametrize("fid", NEW)
def test_every_new_family_passes_the_gate_as_queued(fid):
    item = next(q for q in TQ.QUEUE if q["family"] == fid)
    prop = {**F.build_proposal(item, TODAY), "recorded_at": NOW.isoformat(), "epoch": NOW.year}
    report = S.check(prop, _state(), TODAY)
    assert S.passed(report), report
    assert prop["lane"] == "forward" and prop["window"]["start"] > TODAY.isoformat()
    assert prop["window"]["n_target_sessions"] == 250 and prop["k"] == 1


def test_new_forward_windows_run_beside_im1_but_not_on_spent_history():
    state = _state()
    for fid in NEW:
        fam = F.FAMILIES[fid]
        assert not L.conflicts(state, "us_equity_index", fam.horizon, "2027-01-04", None, "forward", fid)
        assert L.conflicts(state, "us_equity_index", fam.horizon, "2026-06-01", "2026-11-01", "history", fid)


def test_g9_refuses_an_entry_before_the_decision(monkeypatch):
    prop = {**F.build_proposal(next(q for q in TQ.QUEUE if q["family"] == "SK1"), TODAY),
            "recorded_at": NOW.isoformat(), "epoch": NOW.year}
    monkeypatch.setitem(F.FAMILIES, "SK1", F.SkewFlatten(entry="next session open"))
    assert S.check(prop, _state(), TODAY)["G9_no_lookahead"] != "ok"


def test_g11_prices_a_window_family_from_presession_sizes_only():
    rng = np.random.default_rng(7)
    days = weekdays(date(2026, 7, 1), TODAY + timedelta(days=1))
    slots = [f"{m // 60:02d}:{m % 60:02d}" for m in range(600, 900, 5)]  # a different slot each day
    bars = {t: {d: minute_session(rng, spike={"slot": slots[i % len(slots)], "move": 0.01} if i % 2 == 0 else None)
                for i, d in enumerate(days)} for t in ("SPY", "QQQ", "IWM")}
    prop = F.build_proposal(next(q for q in TQ.QUEUE if q["family"] == "RS2"), TODAY)
    m = S.breakeven_hits(prop, StaticSource(bars), TODAY)
    assert m["pooled"]["n"] >= S.PREWINDOW_MIN_TRADES
    assert m["pooled"]["to"] < prop["window"]["start"]


def test_family_hashes_are_isolated_by_base_class():
    base = {m: (F.Path(F.__file__).resolve().parent / f"{m}.py").read_text() for m in F.EVALUATION_MODULES}
    fam = base["families"]
    daily_changed = fam.replace("stale_days: int = 7", "stale_days: int = 8")
    spike_changed = fam.replace("spike_mult: float = 3.0", "spike_mult: float = 2.5")
    assert daily_changed != fam and spike_changed != fam

    def h(fid, s):
        return F.code_sha256(F.FAMILIES[fid], {**base, "families": s})

    # a change to the daily base abandons DP1/SK1/SK2 only
    for fid in ("DP1", "SK1", "SK2"):
        assert h(fid, daily_changed) != h(fid, fam)
    for fid in ("IM1", "EC1", "RS1", "RS2", "OE1"):
        assert h(fid, daily_changed) == h(fid, fam)
    # a change to the range-spike base abandons RS1/RS2 only
    for fid in ("RS1", "RS2"):
        assert h(fid, spike_changed) != h(fid, fam)
    for fid in ("IM1", "EC1", "OE1", "DP1", "SK1", "SK2"):
        assert h(fid, spike_changed) == h(fid, fam)
    # the series module decides what a daily family admits: it is hashed
    assert "series" in F.EVALUATION_MODULES
    assert F.code_sha256(F.FAMILIES["DP1"], {**base, "series": base["series"] + "\nX = 1\n"}) \
        != F.code_sha256(F.FAMILIES["DP1"], base)


def test_queue_adds_the_six_after_ec1_in_order():
    ids = [q["family"] for q in TQ.QUEUE]
    assert ids[ids.index("EC1") + 1:] == list(NEW)
