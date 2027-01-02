"""Gamma sign bound (``gamma-sign-bound/1``): synthetic books only.

Held here: a book of two-sided quotes gives the page's own net gamma as a point; a contract with no bid or no quote
is an interval that is never zero at its top and always covers every IV its inputs allow; a sign is given only when
the whole interval is on one side of zero; unqualified identity or open interest stops the book before any gamma;
and the factory never imports the module.
"""

import itertools
import math
import subprocess
import sys
import types
from datetime import timedelta
from pathlib import Path

import numpy as np
import pytest

from analysis import factory_gamma_bound as gb
from analysis import factory_options as fo

LEVELS = fo.load_levels()
DAY = "2023-03-01"
YEAR = 365.0 * 86400.0
ROOT = Path(__file__).resolve().parents[1]


def clocks(decision="15:00", mark="14:55"):
    """(decision datetime, T to 16:00 from the decision, T to 16:00 from the mark's known time), in years."""
    now = fo.et(DAY, decision)
    close = LEVELS.expiry_utc(DAY)
    known = fo.et(DAY, mark) + timedelta(minutes=1)
    return now, (close - now).total_seconds() / YEAR, (close - known).total_seconds() / YEAR


def row(side, strike, oi, iv=None, ask=None, identity_ok=True, oi_ok=True):
    return gb.BoundRow(side=side, strike=float(strike), oi=float(oi), identity_ok=identity_ok, oi_ok=oi_ok,
                       iv=iv, ask=ask)


def page_net(rows, spot, now):
    """The page's own net gamma: the pinned book's per-strike net, summed (rows without an IV are zero there)."""
    book = LEVELS.horizon_book([{"expiry": DAY, "strike": r.strike, "side": r.side, "oi": r.oi, "gamma": None,
                                 "iv": r.iv, "volume": None, "volume_src": None, "src": "gexhist"} for r in rows],
                               spot, now, "dte0", DAY)
    return sum(v["net_gex_m"] for v in book["per_strike"]), len(book["per_strike"])


def test_two_sided_book_is_the_page_point():
    spot = 400.3
    now, T, T_iv = clocks()
    rows = [row("call", k, 1000 + 37 * i, iv=0.12 + 0.002 * i) for i, k in enumerate(range(395, 411))] + \
           [row("put", k, 1500 + 41 * i, iv=0.14 + 0.002 * i) for i, k in enumerate(range(390, 406))]
    res = gb.sign_bound(rows, spot, T, T_iv)
    net, n_strikes = page_net(rows, spot, now)
    assert res["lo"] == res["hi"]
    assert res["by_source"] == {"point": len(rows), "ask_bound": 0, "model_bound": 0}
    assert res["bounded_share_of_gross_hi"] == 0.0
    assert res["lo"] == pytest.approx(net, abs=0.005 * n_strikes + 1e-9)  # the page rounds each strike to 0.01
    assert res["narrowings"] == ["two_sided_at_mid"]


@pytest.mark.parametrize("K", [380.0, 396.0, 399.0, 400.9, 402.0, 420.0])
@pytest.mark.parametrize("minutes", [5, 30, 240])
def test_upper_is_the_largest_gamma_over_the_iv_range(K, minutes):
    S, T = 400.3, minutes / (60 * 24 * 365)
    vs = np.geomspace(1e-7, 20.0, 40001)
    g = np.array([gb.gamma_at_v(LEVELS, S, K, T, v) for v in vs])
    top = gb.gamma_upper(LEVELS, S, K, T)
    assert top >= g.max() * (1 - 1e-12)
    assert top <= g.max() * (1 + 1e-4)
    for v_hi in (vs[100], vs[20000], vs[-1]):
        capped = gb.gamma_upper(LEVELS, S, K, T, v_hi)
        assert capped >= g[vs <= v_hi].max() * (1 - 1e-12)
        assert capped <= top * (1 + 1e-12)


def test_a_no_bid_contract_is_never_zero_and_widens_the_book():
    spot = 400.3
    now, T, T_iv = clocks()
    base = [row("call", k, 2000, iv=0.13) for k in range(398, 406)] + [row("put", k, 1800, iv=0.15) for k in range(395, 403)]
    nobid = row("put", 399, 3000, ask=0.05)
    g_lo, g_hi, src = gb.row_interval(LEVELS, nobid, spot, max(T, LEVELS.T_FLOOR), max(T_iv, LEVELS.T_FLOOR))
    assert (g_lo, src) == (0.0, "ask_bound") and g_hi > 0
    res = gb.sign_bound(base + [nobid], spot, T, T_iv)
    zero_filled, n_strikes = page_net(base + [nobid], spot, now)
    assert res["lo"] < res["hi"]
    tol = 0.005 * n_strikes
    assert res["lo"] - tol <= zero_filled <= res["hi"] + tol
    assert res["hi"] == pytest.approx(zero_filled, abs=tol)  # the zero-filled page sits at the top: a put adds only below
    assert res["by_source"]["ask_bound"] == 1


def test_the_ask_bound_covers_every_price_up_to_the_ask():
    spot = 400.3
    _, T, T_iv = clocks()
    T, T_iv = max(T, LEVELS.T_FLOOR), max(T_iv, LEVELS.T_FLOOR)
    for side, K in (("put", 398.0), ("call", 403.0), ("put", 392.0)):
        last = 0.0
        for ask in (0.01, 0.03, 0.1, 0.3):
            _, g_hi, src = gb.row_interval(LEVELS, row(side, K, 100, ask=ask), spot, T, T_iv)
            assert src == "ask_bound"
            assert g_hi >= last * (1 - 1e-12)  # a higher ask allows more IV, never less gamma at the top
            last = g_hi
            assert g_hi <= gb.gamma_upper(LEVELS, spot, K, T) * (1 + 1e-12)
            for p in np.linspace(ask / 50, ask, 50):
                iv = float(fo.implied_vols(spot, [K], T_iv, [p], [side == "call"], LEVELS.RATE, LEVELS.DIVY)[0])
                if math.isfinite(iv):
                    assert LEVELS.bs_gamma(spot, K, T, iv) <= g_hi * (1 + 1e-9)


def test_no_usable_quote_takes_the_model_bound():
    spot = 400.3
    _, T, T_iv = clocks()
    T, T_iv = max(T, LEVELS.T_FLOOR), max(T_iv, LEVELS.T_FLOOR)
    for r in (row("call", 404, 10), row("call", 404, 10, iv=float("nan")), row("call", 404, 10, ask=0.0),
              row("call", 404, 10, ask=1e9)):
        g_lo, g_hi, src = gb.row_interval(LEVELS, r, spot, T, T_iv)
        assert (g_lo, src) == (0.0, "model_bound")
        assert g_hi == gb.gamma_upper(LEVELS, spot, 404.0, T)
    with pytest.raises(ValueError):
        gb.row_interval(LEVELS, row("call", 404, 10, iv=0.2, ask=0.1), spot, T, T_iv)


def test_a_sign_only_when_the_whole_interval_is_on_one_side():
    spot = 400.3
    _, T, T_iv = clocks()
    calls = [row("call", k, 6000, iv=0.13) for k in range(398, 408)]
    puts = [row("put", k, 1000, iv=0.15) for k in range(392, 402)]
    small_far = row("put", 380, 50, ask=0.01)
    res = gb.sign_bound(calls + puts + [small_far], spot, T, T_iv)
    assert res["status"] == "POSITIVE" and res["reason"] is None and res["lo"] > 0
    big_near = row("put", 400, 200000)  # no quote at all, at the money
    res = gb.sign_bound(calls + puts + [big_near], spot, T, T_iv)
    assert res["status"] == "UNAVAILABLE" and res["reason"] == "interval_straddles_zero"
    assert res["lo"] < 0 < res["hi"]
    mirrored = [row("put", r.strike, r.oi, iv=r.iv) for r in calls] + [row("call", r.strike, r.oi, iv=r.iv) for r in puts]
    res = gb.sign_bound(mirrored, spot, T, T_iv)
    assert res["status"] == "NEGATIVE" and res["hi"] < 0


def test_identity_and_open_interest_are_qualified_first():
    spot = 400.3
    _, T, T_iv = clocks()
    good = [row("call", k, 6000, iv=0.13) for k in range(398, 408)]
    res = gb.sign_bound(good + [row("put", 396, 10, iv=0.15, identity_ok=False)], spot, T, T_iv)
    assert (res["status"], res["reason"], res["lo"]) == ("UNAVAILABLE", "identity_unqualified", None)
    res = gb.sign_bound(good + [row("put", 396, 10, iv=0.15, oi_ok=False)], spot, T, T_iv)
    assert (res["status"], res["reason"], res["lo"]) == ("UNAVAILABLE", "oi_unqualified", None)
    res = gb.sign_bound(good + [row("put", 396, 0, identity_ok=False, oi_ok=False)], spot, T, T_iv)
    assert res["status"] == "POSITIVE" and res["rows"] == len(good)  # no open interest: not in the book
    assert gb.sign_bound([row("call", 400, 0)], spot, T, T_iv)["reason"] == "no_book"
    assert gb.sign_bound(good, float("nan"), T, T_iv)["reason"] == "bad_inputs"
    assert gb.sign_bound(good, spot, 0.0, T_iv)["reason"] == "bad_inputs"


# --- review of f3732502: malformed rows, cancellation, near-forward peak, outward ask cap ----------------------


GOOD = [row("call", k, 6000, iv=0.13) for k in range(398, 408)]


@pytest.mark.parametrize("change, reason", [
    ({"oi": float("nan")}, "bad_inputs"), ({"oi": -1.0}, "bad_inputs"), ({"oi": float("inf")}, "bad_inputs"),
    ({"oi": True}, "bad_inputs"), ({"oi": 10.5}, "bad_inputs"), ({"oi": "10"}, "bad_inputs"), ({"oi": None}, "bad_inputs"),
    ({"side": "C"}, "identity_unqualified"), ({"side": None}, "identity_unqualified"),
    ({"strike": 0.0}, "identity_unqualified"), ({"strike": float("nan")}, "identity_unqualified"),
    ({"identity_ok": "UNKNOWN"}, "identity_unqualified"), ({"identity_ok": 1}, "identity_unqualified"),
    ({"oi_ok": "UNKNOWN"}, "oi_unqualified"), ({"oi_ok": 1}, "oi_unqualified"),
    ({"ask": 0.05}, "bad_inputs")])
def test_a_malformed_row_stops_the_book_and_is_never_dropped(change, reason):
    _, T, T_iv = clocks()
    assert gb.sign_bound(GOOD, 400.3, T, T_iv)["status"] == "POSITIVE"
    bad = row("put", 396, 10, iv=0.15)._replace(**change)
    for rows in (GOOD + [bad], [bad] + GOOD):
        res = gb.sign_bound(rows, 400.3, T, T_iv)
        assert (res["status"], res["reason"], res["lo"], res["hi"]) == ("UNAVAILABLE", reason, None, None)


def test_an_exposure_that_overflows_gives_no_sign():
    levels = types.SimpleNamespace(RATE=0.0, DIVY=0.0, T_FLOOR=1e-9, MULT=100.0, bs_gamma=lambda S, K, T, iv: iv)
    for n, iv in ((3, 5.0), (1, 50.0)):  # each exposure finite and their sum not; one exposure not finite
        res = gb.sign_bound([row("call", 400 + i, 1e308, iv=iv) for i in range(n)], 400.0, 0.001, levels=levels)
        assert (res["status"], res["reason"], res["lo"]) == ("UNAVAILABLE", "bad_inputs", None)


@pytest.mark.parametrize("other", [380.0, 385.0, 390.0, 395.0, 405.0, 410.0, 415.0, 420.0])
def test_a_book_that_cancels_exactly_has_no_sign_in_any_order(other):
    book = [row(side, k, oi, iv=iv) for side in ("call", "put") for k, oi, iv in ((400.0, 10000, 0.15), (other, 1200, 0.17))]
    for order in itertools.permutations(book):
        res = gb.sign_bound(list(order), 400.0, 0.001)
        assert (res["status"], res["reason"], res["lo"], res["hi"]) == ("UNAVAILABLE", "interval_straddles_zero", 0.0, 0.0)


def test_the_answer_does_not_depend_on_row_order():
    _, T, T_iv = clocks()
    book = [row("call", 400, 9000, iv=0.13), row("put", 399, 7000, iv=0.15), row("put", 397, 300, ask=0.05),
            row("call", 405, 200), row("put", 401, 1100, iv=0.14)]
    first = gb.sign_bound(book, 400.3, T, T_iv)
    assert all(gb.sign_bound(list(p), 400.3, T, T_iv) == first for p in itertools.permutations(book))


def test_a_net_no_larger_than_rounding_is_named_and_gives_no_sign():
    levels = types.SimpleNamespace(RATE=0.0, DIVY=0.0, T_FLOOR=1e-9, MULT=100.0, bs_gamma=lambda S, K, T, iv: iv)
    one, above = 1.0, 1.0 + 2 ** -52
    for call_iv, put_iv, sign in ((above, one, 1), (one, above, -1)):
        res = gb.sign_bound([row("call", 400, 10, iv=call_iv), row("put", 400, 10, iv=put_iv)], 400.0, 0.001, levels=levels)
        assert (res["status"], res["reason"]) == ("UNAVAILABLE", "within_rounding") and res["lo"] * sign > 0
    clear = gb.sign_bound([row("call", 400, 10, iv=1.0 + 1e-12), row("put", 400, 10, iv=one)], 400.0, 0.001, levels=levels)
    assert clear["status"] == "POSITIVE"  # the margin is rounding only: a small real net still has its sign


def test_the_peak_next_to_the_forward_is_finite_and_only_the_forward_itself_is_unbounded():
    flat = _flat_levels()
    for d in (1e-6, 1e-8, 1e-9, 1e-12):
        for K in (400.0 * (1 + d), 400.0 * (1 - d)):
            x = abs(math.log(400.0 / K))
            assert gb.peak_v(flat, 400.0, K, 0.001) == pytest.approx(x, rel=1e-6) and x > 0
            assert math.isfinite(gb.gamma_upper(flat, 400.0, K, 0.001))
    assert gb.gamma_upper(flat, 400.0, 400.0, 0.001) == math.inf
    for x in (0.01, 0.5, 3.0):  # away from the forward it is the plain formula
        want = math.sqrt(2.0 * (math.sqrt(1.0 + x * x) - 1.0))
        assert gb.peak_v(flat, 400.0 * math.exp(x), 400.0, 0.001) == pytest.approx(want, rel=1e-9)


@pytest.mark.parametrize("side, K", [("put", 398.0), ("put", 392.0), ("call", 403.0), ("call", 408.0), ("put", 400.0)])
def test_the_ask_cap_is_never_below_the_iv_that_made_the_ask(side, K):
    spot, T_iv = 400.3, 0.0002
    checked = 0
    for true_iv in np.linspace(0.05, 1.5, 200):
        ask = float(fo._bs_price(spot, K, T_iv, true_iv, side == "call", LEVELS.RATE, LEVELS.DIVY))
        if ask < 0.005:  # below half a cent there is no quote to cap with
            continue
        cap = gb.ask_iv(LEVELS, spot, K, T_iv, ask, side == "call")
        assert true_iv <= cap <= true_iv + 1e-6  # outward, and by rounding only
        checked += 1
    assert checked > 50


def test_an_ask_cap_at_the_gamma_peak_reaches_the_peak():
    spot, T = 400.3, 0.0002
    for side, K in (("put", 398.0), ("call", 403.0)):
        peak_iv = gb.peak_v(LEVELS, spot, K, T) / math.sqrt(T)
        ask = float(fo._bs_price(spot, K, T, peak_iv, side == "call", LEVELS.RATE, LEVELS.DIVY))
        top = gb.gamma_upper(LEVELS, spot, K, T)
        for a, at_peak in ((ask * 0.5, False), (ask, True), (ask * 1.5, True)):
            _, g_hi, src = gb.row_interval(LEVELS, row(side, K, 10, ask=a), spot, T, T)
            assert src == "ask_bound" and g_hi <= top * (1 + 1e-12)
            assert (g_hi >= top * (1 - 1e-12)) is at_peak


def test_an_ask_at_or_below_the_floor_price_caps_nothing_and_cannot_make_a_sign():
    S, K, T = 100.0, 101.0, 0.001
    floor = float(fo._bs_price(S, K, T, fo.IV_LO, False, LEVELS.RATE, LEVELS.DIVY))
    assert floor > 0.5  # the put is in the money, so 0.5 is under its no-arbitrage value
    for ask in (0.5, floor):
        assert gb.ask_iv(LEVELS, S, K, T, ask, False) == math.inf
        put = row("put", K, 1000, ask=ask)
        lo, hi, src = gb.row_interval(LEVELS, put, S, T, T)
        assert lo == 0.0 and src == "model_bound" and hi == pytest.approx(gb.gamma_upper(LEVELS, S, K, T), rel=1e-12)
        res = gb.sign_bound([row("call", S, 100, iv=0.2), put], S, T)
        assert (res["status"], res["reason"]) == ("UNAVAILABLE", "interval_straddles_zero")
        assert res["lo"] < 0 < res["hi"] and res["by_source"]["model_bound"] == 1


def test_point_and_model_exposures_are_the_closed_form():
    spot, T = 400.3, 0.001
    k = LEVELS.MULT * spot * spot * 0.01 / 1e6
    res = gb.sign_bound([row("put", 398, 700, iv=0.15)], spot, T)
    assert res["lo"] == res["hi"] == pytest.approx(-700 * k * LEVELS.bs_gamma(spot, 398.0, T, 0.15), rel=1e-12)
    res = gb.sign_bound([row("call", 404, 300)], spot, T)
    assert res["lo"] == 0.0 and res["hi"] == pytest.approx(300 * k * gb.gamma_upper(LEVELS, spot, 404.0, T), rel=1e-12)
    assert (res["status"], res["reason"]) == ("UNAVAILABLE", "interval_straddles_zero")


def _flat_levels():
    """The pinned book's gamma with r = q = 0, so a strike equal to spot puts the forward exactly at the strike."""
    def bs_gamma(S, K, T, iv):
        if S <= 0 or K <= 0 or T <= 0 or not iv or iv <= 0:
            return 0.0
        d1 = (math.log(S / K) + 0.5 * iv * iv * T) / (iv * math.sqrt(T))
        return math.exp(-0.5 * d1 * d1) / math.sqrt(2 * math.pi) / (S * iv * math.sqrt(T))
    return types.SimpleNamespace(RATE=0.0, DIVY=0.0, T_FLOOR=LEVELS.T_FLOOR, MULT=LEVELS.MULT, bs_gamma=bs_gamma)


def test_the_forward_at_the_strike_without_a_quote_has_no_bound():
    flat = _flat_levels()
    assert gb.peak_v(flat, 400.0, 400.0, 0.001) == 0.0
    assert gb.gamma_upper(flat, 400.0, 400.0, 0.001) == math.inf
    res = gb.sign_bound([row("call", 400, 10), row("put", 410, 10, iv=0.2)], 400.0, 0.001, levels=flat)
    assert (res["status"], res["reason"]) == ("UNAVAILABLE", "unbounded_contract")
    near = [gb.gamma_upper(LEVELS, 400.3, 400.3 * (1 + d), 0.001) for d in (1e-2, 1e-4, 1e-6)]
    assert near[0] < near[1] < near[2]  # finite next to the forward, and growing toward it


def test_the_factory_never_imports_it():
    code = ("import sys; import analysis.module_factory, analysis.module_factory_queue, analysis.factory_options; "
            "print('analysis.factory_gamma_bound' in sys.modules)")
    out = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "False"
