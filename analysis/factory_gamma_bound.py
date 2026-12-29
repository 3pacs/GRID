"""Gamma sign bound, ``gamma-sign-bound/1``: the sign of a 0DTE book's modeled dealer gamma, or UNAVAILABLE.

Status: a specification with synthetic tests only. No factory class, queue entry, run, page or schedule reads this
module, and nothing in the factory imports it (a test holds that), so the factory's code digest is unchanged by it.
It was written because quotes on expiry-day SPY books are often one-sided: a contract with open interest and no
bid has no mid, so it has no implied volatility (IV), and the page's book models it as zero gamma. The strict
reader in :mod:`analysis.factory_options` refuses such a book outright (``book_iv_incomplete``). This module asks a
narrower question instead: is the sign of the whole book's net gamma the same for every IV the inputs allow? If so
it gives that sign; if not, or if any input is unqualified, UNAVAILABLE. A missing quote is never zero.

What is fixed before any data is read (the preregistered cutoff and model):

* **Cutoff.** One decision time T. Every input is as known at T under :mod:`analysis.factory_options`' clock: open
  interest only after its publication time, a quote only from the mark at or before T minus
  :data:`~analysis.factory_options.QUOTE_LAG_MINUTES`, received by its receive cutoff, its provenance known. The
  caller applies that clock; this module takes what passed and nothing else.
* **Model.** The pinned gex book (``levels.bs_gamma``: Black-Scholes with ``levels.RATE`` and ``levels.DIVY``) and its
  two clocks as the factory uses them: an IV is inverted with the time to 16:00 ET from the mark's known time, and
  gamma is taken with the time to 16:00 ET from the decision, each floored at ``levels.T_FLOOR``. Exposure per contract:
  gamma x OI x 100 x S^2 x 0.01 / 1e6, $M per 1% move. Dealer sign assumed: calls +, puts -. The sign is an
  assumption about who holds the contracts, not an observation, and this module does not change that.
* **Spot.** S at the mark, the same spot the IV is inverted at.

Qualification first (one row is enough to stop the book). Every row's open interest must be a whole number at or
above zero (``bad_inputs``): a malformed one is never dropped as if it were zero. Then, per contract with open
interest above zero:

* ``identity_unqualified``: the contract is not affirmatively standard (root, expiry, side, strike in thousandths
  and a standard deliverable) in the store that supplied it. ``identity_ok`` must be exactly ``True``, the side
  ``call`` or ``put``, the strike finite and above zero.
* ``oi_unqualified``: its open interest has no publication time at or before T. ``oi_ok`` must be exactly ``True``.
* ``bad_inputs``: it carries both an IV and a no-bid ask, or its exposure is not finite.

Completeness and duplicate contracts are the caller's to check; this module cannot see a row it was not given.

Each qualified contract's gamma is then an interval ``[g_lo, g_hi]`` over the IVs its inputs allow:

* ``point``: a two-sided quote that passed and solved for an IV. ``g_lo = g_hi`` = the page's gamma at the mid's
  IV. This keeps the page's definition. The bid-ask width is not turned into an interval here; that is a known
  narrowing, named in every result as ``two_sided_at_mid``.
* ``ask_bound``: no bid (bid absent or zero) and an ask that passed. Nobody bids, so the value the quote allows is
  anywhere in ``[0, ask]``; a Black-Scholes price rises with IV, so the IV is anywhere in ``(0, iv(ask)]``, with
  ``iv(ask)`` inverted on the mark's clock. The interval is gamma at the decision over that IV range.
* ``model_bound``: no usable quote at all (none at the mark, stale, late, unknown provenance, crossed, ambiguous,
  or a mid or ask that does not solve). The IV is then anywhere above zero and the interval is gamma over every IV.
  It uses only S, K, T and the model constants, no quote.

Gamma over an IV range. Write ``x = ln(S/K) + (r - q)T`` and ``v = iv * sqrt(T)``; then
``gamma = exp(-qT) * phi(x/v + v/2) / (S * v)``. In ``v`` it rises to one peak at
``v* = sqrt(2 * (sqrt(1 + x^2) - 1))`` (computed as ``|x| * sqrt(2 / (sqrt(1 + x^2) + 1))``, the same number without
the cancellation that rounds it to zero next to the forward) and falls after it, and it tends to zero as ``v`` goes to zero when ``x`` is
not zero. So over ``(0, v_hi]`` the lower end is 0 and the upper end is gamma at ``min(v*, v_hi)``. When ``x`` is zero
(the forward exactly at the strike) the upper end has no bound: the book is ``unbounded_contract``.

The book. With weights ``w = OI * 100 * S^2 * 0.01 / 1e6``:
``lo = sum over calls of w * g_lo - sum over puts of w * g_hi`` and ``hi = sum over calls of w * g_hi - sum over puts
of w * g_lo``. ``POSITIVE`` only when ``lo`` is above zero, ``NEGATIVE`` only when ``hi`` is below it, each by more
than the rounding margin; otherwise ``UNAVAILABLE`` (``interval_straddles_zero``, or ``within_rounding`` when the
interval is on one side of zero by no more than the margin). A book with no row with open interest is ``no_book``.

Rounding. The sums are ``math.fsum``, so a book's answer does not depend on the order of its rows. The margin is
:data:`ROUNDING_ULPS` units in the last place of the gross upper exposure. The ask's IV cap is the upper end of the
bisection bracket, solved for the ask plus :data:`ROUNDING_ULPS` units in the last place of the larger of spot and
strike, so rounding in the price widens the range and does not narrow it. Both are practical cushions, wide against
the rounding they cover; neither is a proven interval-arithmetic enclosure.

Not claimed: that the inputs of any real session qualify (none has been checked under this rule), that the IV range
is the only uncertainty (the model, the dealer sign, the mid for two-sided quotes and open interest that changes
during the day are not bounded), or anything about returns. Changing any rule above needs a new id.
"""
from __future__ import annotations

import math
from typing import NamedTuple

from analysis import factory_options as fo

SPEC_ID = "gamma-sign-bound/1"
SOURCES = ("point", "ask_bound", "model_bound")
NARROWINGS = ("two_sided_at_mid",)
ROUNDING_ULPS = 64


class BoundRow(NamedTuple):
    """One contract of the session's own expiry, as known at the cutoff. ``iv``: the IV of a two-sided quote that
    passed, else None. ``ask``: the ask of a quote that passed with no bid, else None. Never both."""
    side: str  # "call" or "put"
    strike: float
    oi: float
    identity_ok: bool
    oi_ok: bool
    iv: float | None = None
    ask: float | None = None


def _finite_pos(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x) and x > 0


def _whole_oi(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x) and x >= 0 and x == int(x)


def gamma_at_v(levels, S: float, K: float, T: float, v: float) -> float:
    """The pinned book's gamma at ``v = iv * sqrt(T)``; ``levels.bs_gamma`` evaluated at ``iv = v / sqrt(T)``."""
    return levels.bs_gamma(S, K, T, v / math.sqrt(T))


def peak_v(levels, S: float, K: float, T: float) -> float:
    """``v*``, where gamma in ``v`` peaks. Zero when the forward is at the strike."""
    x = math.log(S / K) + (levels.RATE - levels.DIVY) * T
    return abs(x) * math.sqrt(2.0 / (math.hypot(1.0, x) + 1.0))


def gamma_upper(levels, S: float, K: float, T: float, v_hi: float = math.inf) -> float:
    """The largest gamma for any IV with ``v`` in ``(0, v_hi]``; ``inf`` when unbounded. Pure."""
    vs = peak_v(levels, S, K, T)
    if vs <= 0.0:
        return math.inf
    return gamma_at_v(levels, S, K, T, min(vs, v_hi))


def ask_iv(levels, S: float, K: float, T_iv: float, ask: float, is_call: bool) -> float:
    """An IV at or just above the one whose price equals ``ask`` on the mark's clock: the top of the IV range a no-bid
    quote allows. The upper end of the bisection bracket, for the ask plus the price's rounding slack; the midpoint
    :func:`~analysis.factory_options.implied_vols` returns can sit just below the root, which would cut the range short.

    An ask at or below the price at the bisection floor (an in-the-money ask under its no-arbitrage value) is not a
    usable cap, and neither is an ask that with its rounding slack is at or above the price at the bisection ceiling:
    both give ``inf``, so the model bound applies."""
    r, q = levels.RATE, levels.DIVY
    lo_px = float(fo._bs_price(S, K, T_iv, fo.IV_LO, is_call, r, q))
    hi_px = float(fo._bs_price(S, K, T_iv, fo.IV_HI, is_call, r, q))
    if ask <= lo_px:
        return math.inf  # no IV the model allows prices this ask, so it caps nothing
    target = ask + ROUNDING_ULPS * math.ulp(max(S, K))
    if target >= hi_px:
        return math.inf
    lo, hi = fo.IV_LO, fo.IV_HI
    for _ in range(fo.IV_ITERS):
        mid = 0.5 * (lo + hi)
        if float(fo._bs_price(S, K, T_iv, mid, is_call, r, q)) < target:
            lo = mid
        else:
            hi = mid
    return hi


def row_interval(levels, row: BoundRow, S: float, T: float, T_iv: float) -> tuple[float, float, str]:
    """``(g_lo, g_hi, source)`` for one qualified row; ``T`` the decision's clock, ``T_iv`` the mark's. Pure."""
    if row.iv is not None and row.ask is not None:
        raise ValueError("a row carries an IV from a two-sided quote or a no-bid ask, never both")
    if _finite_pos(row.iv):
        g = levels.bs_gamma(S, row.strike, T, row.iv)
        return g, g, "point"
    if _finite_pos(row.ask):
        iv_hi = ask_iv(levels, S, row.strike, T_iv, float(row.ask), row.side == "call")
        if math.isfinite(iv_hi):
            return 0.0, gamma_upper(levels, S, row.strike, T, iv_hi * math.sqrt(T)), "ask_bound"
    return 0.0, gamma_upper(levels, S, row.strike, T), "model_bound"


def sign_bound(rows: list[BoundRow], spot: float, T_years: float, T_iv_years: float | None = None,
               levels=None) -> dict:
    """The book's net gamma interval and its sign under ``gamma-sign-bound/1``. Pure.

    ``T_years`` is the time to 16:00 ET from the decision, ``T_iv_years`` from the mark's known time (default: the
    same); both are floored at ``levels.T_FLOOR`` as the factory floors them. Returns ``status`` (POSITIVE, NEGATIVE or UNAVAILABLE), ``reason`` (None or why not), ``lo`` and ``hi``
    ($M per 1% move; None when not computed), counts by source, and the share of the gross upper exposure that comes
    from bounded rows."""
    levels = levels or fo.load_levels()
    out = {"spec": SPEC_ID, "status": "UNAVAILABLE", "reason": None, "lo": None, "hi": None,
           "rows": 0, "by_source": {s: 0 for s in SOURCES}, "bounded_share_of_gross_hi": None,
           "narrowings": list(NARROWINGS)}
    if any(not _whole_oi(r.oi) for r in rows):  # before the zero filter: NaN or -1 is not "no open interest"
        out["reason"] = "bad_inputs"
        return out
    live = [r for r in rows if r.oi > 0]
    out["rows"] = len(live)
    if not live:
        out["reason"] = "no_book"
        return out
    if not _finite_pos(spot) or not _finite_pos(T_years) or not (T_iv_years is None or _finite_pos(T_iv_years)):
        out["reason"] = "bad_inputs"
        return out
    if any(r.identity_ok is not True or r.side not in ("call", "put") or not _finite_pos(r.strike) for r in live):
        out["reason"] = "identity_unqualified"
        return out
    if any(r.oi_ok is not True for r in live):
        out["reason"] = "oi_unqualified"
        return out
    T = max(T_years, levels.T_FLOOR)
    T_iv = max(T_years if T_iv_years is None else T_iv_years, levels.T_FLOOR)
    k = levels.MULT * spot * spot * 0.01 / 1e6
    lo_terms, hi_terms, gross_terms, bounded_terms = [], [], [], []
    for r in live:
        if r.iv is not None and r.ask is not None:
            out["reason"] = "bad_inputs"
            return out
        g_lo, g_hi, src = row_interval(levels, r, spot, T, T_iv)
        out["by_source"][src] += 1
        if not math.isfinite(g_hi):
            out["reason"] = "unbounded_contract"
            return out
        w = r.oi * k
        low, high = w * g_lo, w * g_hi
        if not (math.isfinite(low) and math.isfinite(high) and 0.0 <= low <= high):
            out["reason"] = "bad_inputs"
            return out
        lo_terms.append(low if r.side == "call" else -high)
        hi_terms.append(high if r.side == "call" else -low)
        gross_terms.append(high)
        if src != "point":
            bounded_terms.append(high)
    try:
        lo, hi, gross_hi, bounded_hi = map(math.fsum, (lo_terms, hi_terms, gross_terms, bounded_terms))
    except OverflowError:
        out["reason"] = "bad_inputs"
        return out
    out["lo"], out["hi"] = lo, hi
    out["bounded_share_of_gross_hi"] = bounded_hi / gross_hi if gross_hi > 0 else None
    margin = ROUNDING_ULPS * math.ulp(gross_hi)
    if lo > margin:
        out["status"] = "POSITIVE"
    elif hi < -margin:
        out["status"] = "NEGATIVE"
    else:
        out["reason"] = "within_rounding" if lo > 0 or hi < 0 else "interval_straddles_zero"
    return out
