"""
GRID — Dealer gamma exposure and hedging flow mechanics.

Implements an independent, assumed-position gamma model using a public sign
convention; the computed output is not SqueezeMetrics or another vendor feed.
Under this model, when dealers are
short gamma (negative GEX), they must hedge by buying into rallies and
selling into drops — amplifying moves. When dealers are long gamma (positive
GEX), they do the opposite — selling into rallies and buying into drops —
dampening moves.

Key outputs:
  - GEX (Gamma Exposure Index): net dealer gamma at each strike and aggregate
  - Gamma flip point: spot price where GEX crosses zero
  - Dealer delta: net delta dealers need to hedge
  - GEX profile: gamma exposure vs spot price curve
  - Gamma wall: strike with maximum absolute gamma exposure
  - Put wall: strike with the largest-magnitude PUT gamma exposure (support level)
  - Call wall: strike with the largest CALL gamma exposure (resistance level)
  - Vanna exposure: sensitivity of dealer delta to IV changes
  - Charm exposure: sensitivity of dealer delta to time decay

DEALER POSITIONING ASSUMPTION (modeled, not observed — see DEALER_CALL_SIGN /
DEALER_PUT_SIGN below):

No feed tells us what dealers actually hold; every GEX model in the industry
*assumes* a book and derives exposure from open interest against that
assumption. This module adopts the standard convention: dealers are modeled
as net LONG the calls and net SHORT the puts that retail/institutional flow
tends to buy (covered-call / put-buying-for-protection flow ends up on the
dealer's book as the opposite side). Concretely, for every strike:

  - Dealer modeled LONG a call  -> gamma is POSITIVE at that strike
    (a long option position, call or put, always has positive gamma —
    Black-Scholes gamma itself is identical for calls and puts; only the
    holder's sign differs).
  - Dealer modeled SHORT a put  -> gamma is NEGATIVE at that strike
    (any SHORT option position has negative gamma — there is no "short a
    put = positive gamma" special case; that was a bug in an earlier
    version of this docstring/module).
  - GEX = Σ(call_OI × call_gamma × 100 × spot) − Σ(put_OI × put_gamma × 100 × spot)
  - GEX > 0 at spot: dealers long gamma (dampening / pinning; "rubber band")
  - GEX < 0 at spot: dealers short gamma (amplifying; "slingshot")
  - A flip is a zero crossing, not a direction guarantee. Either side may
    have either sign, and a chain may have several crossings. The regime is
    classified from modeled GEX at the verified reference spot itself.
    Negating every term changes the regime sign but not crossing prices.

dealer_delta, vanna_exposure and charm_exposure below are derived using this
exact same per-leg sign convention (DEALER_CALL_SIGN on the call leg,
DEALER_PUT_SIGN on the put leg) — they are not independently guessed.
"""

from __future__ import annotations

import math
from datetime import date, datetime, timedelta, timezone
from itertools import pairwise
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
from loguru import logger as log
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from ingestion.market_calendar import is_market_open, last_trading_day

# GEX-6: route Black-Scholes Greeks through the canonical primitives in
# `physics/greeks/black_scholes.py` (landed in GEX-3, #79). The local _d1/_d2/
# bs_* helpers below used to be a hand-rolled duplicate; they now forward to
# the canonical module and stay only as thin shims for backward compatibility
# with any external caller still importing them by name.
from physics.greeks import black_scholes as _bs
from store.availability import unavailable
from store.options_provenance import (
    VISIBLE_BATCH_SNAPSHOTS,
    VISIBLE_CAPTURE_BATCHES,
    VISIBLE_SNAPSHOTS,
    include_schwab_rows,
    visible_sql,
)

_EQUITY_TZ = ZoneInfo("America/New_York")

# Assumed dealer-side positioning used for every modeled Greek below.
DEALER_CALL_SIGN: float = 1.0
DEALER_PUT_SIGN: float = -1.0

# Fixed gamma-flip search resolution, independent of chart point count.
FLIP_SEARCH_STEP_PCT: float = 0.001

# Marker on profiles from ``compute_latest_completed_gex_profile`` -- the
# explicit opt-in for read surfaces that serve the latest completed capture
# instead of the UTC day. ``compute_gex_profile(snap_date=None)`` is unchanged.
DEFAULT_RESOLUTION: str = "last_completed_capture"


# Strikes returned in ``per_strike``. Totals and walls use the whole chain.
PER_STRIKE_SHOWN = 30


def _utc_now() -> datetime:
    """Wall clock for chain-age and completion checks (patchable in tests)."""
    return datetime.now(timezone.utc)


# ── Black-Scholes Greeks (shims over physics/greeks/black_scholes) ───────────


def _d1(S: float, K: float, T: float, r: float, sigma: float) -> float:
    """Black-Scholes d1 — shim over physics.greeks.black_scholes.d1."""
    if T <= 0 or sigma <= 0 or S <= 0 or K <= 0:
        return 0.0
    return float(_bs.d1(S, K, T, r, sigma))


def _d2(S: float, K: float, T: float, r: float, sigma: float) -> float:
    """Black-Scholes d2 — shim over physics.greeks.black_scholes.d2."""
    if T <= 0 or sigma <= 0 or S <= 0 or K <= 0:
        return 0.0
    return float(_bs.d2(S, K, T, r, sigma))


def bs_gamma(S: float, K: float, T: float, r: float, sigma: float) -> float:
    """Gamma of an option (same for calls and puts)."""
    if T <= 0 or sigma <= 0 or S <= 0:
        return 0.0
    return float(_bs.gamma(S, K, T, r, sigma))


def bs_delta_call(S: float, K: float, T: float, r: float, sigma: float) -> float:
    """Call delta. Preserves the local intrinsic-at-expiry fallback."""
    if T <= 0 or sigma <= 0:
        return 1.0 if S > K else 0.0
    return float(_bs.delta(S, K, T, r, sigma, is_call=True))


def bs_delta_put(S: float, K: float, T: float, r: float, sigma: float) -> float:
    """Put delta = call delta − 1. Preserves the local intrinsic-at-expiry fallback."""
    if T <= 0 or sigma <= 0:
        return 0.0 if S > K else -1.0
    return float(_bs.delta(S, K, T, r, sigma, is_call=False))


def bs_vanna(S: float, K: float, T: float, r: float, sigma: float) -> float:
    """Vanna: dDelta/dVol = dVega/dSpot. Same for calls and puts."""
    if T <= 0 or sigma <= 0 or S <= 0:
        return 0.0
    return float(_bs.vanna(S, K, T, r, sigma))


def bs_charm(S: float, K: float, T: float, r: float, sigma: float, is_call: bool = True) -> float:
    """Charm: change in delta per year of calendar time passing (delta decay)."""
    if T <= 1e-6 or sigma <= 0 or S <= 0:
        return 0.0
    return float(_bs.charm(S, K, T, r, sigma, is_call=is_call))


# ── GEX Computation Engine ───────────────────────────────────────────

class DealerGammaEngine:
    """Computes aggregate dealer gamma exposure from options chain data.

    Parameters:
        db_engine: SQLAlchemy engine for reading options_snapshots.
        risk_free_rate: Annual risk-free rate (default 5%).
        include_schwab: read chains captured from Schwab too. Only an admin
            request passes True; every other caller (contributor requests,
            scanners, briefings, digests) reads non-Schwab captures only, and
            a day with a Schwab capture is then not available to it
            (``store/options_provenance.py``).
    """

    def __init__(self, db_engine: Engine, risk_free_rate: float = 0.05, *,
                 include_schwab: bool = False) -> None:
        self.engine = db_engine
        self.r = risk_free_rate
        self._include_schwab = include_schwab_rows(include_schwab)

    def compute_gex_profile(
        self,
        ticker: str,
        snap_date: date | None = None,
        spot_range_pct: float = 0.15,
        n_points: int = 50,
        capture_batch_id: str | None = None,
        *,
        cutoff: datetime | None = None,
    ) -> dict[str, Any]:
        """Compute the full GEX profile for a ticker.

        By default the chain is the latest complete capture batch for
        ``ticker``/``snap_date`` (the ``options_snapshots`` view). Passing
        ``capture_batch_id`` replays that specific registered batch from
        ``options_snapshots_all`` instead -- e.g. GEM's 10:05 NY batch after a
        later same-day scheduler capture -- and fails closed (no-data result)
        unless the batch is registered for exactly that ticker/day and all of
        its rows are present.

        Returns:
            Dictionary with:
            - gex_aggregate: float (total GEX at current spot)
            - gamma_flip: float (the GEX(spot)=0 crossing NEAREST the
              current spot — see _find_gamma_flip; None if the search grid
              finds no crossing at all)
            - gamma_flip_crossings: int (how many zero-crossings the flip
              search found in range; 0 = none, 1 = the common
              unambiguous case, 2+ = more than one nearby crossing, so
              gamma_flip is the closest of several, not the only one)
            - gamma_wall: float (strike with max |GEX|)
            - put_wall: float (strike with the largest-magnitude PUT gamma
              exposure, i.e. most negative put_gex — typically a support level)
            - call_wall: float (strike with the largest CALL gamma exposure,
              i.e. most positive call_gex — typically a resistance level)
            - dealer_delta: float (modeled net dealer-side option delta)
            - regime: str (LONG_GAMMA / SHORT_GAMMA / NEUTRAL)
            - profile: list of {spot, gex} for charting
            - per_strike: list of {strike, call_gex, put_gex, net_gex} for the
              ``PER_STRIKE_SHOWN`` strikes nearest spot, lowest strike first
            - vanna_exposure: float (aggregate vanna)
            - charm_exposure: float (aggregate charm)

            When no measured spot price exists for ``ticker``/``snap_date``,
            returns an explicit unavailable result instead (``available``:
            False, ``status``: "unavailable", ``reason``, plus the legacy
            ``error`` key some older callers still check) with every
            spot and modeled fields — regime, gamma_flip, gex_aggregate, walls,
            profile, per_strike — set to ``None``. Never a guessed number.
        """
        if snap_date is None:
            snap_date = datetime.now(timezone.utc).date()

        if capture_batch_id is None:
            chain = self._load_chain(ticker, snap_date)
        else:
            chain = self._load_chain(ticker, snap_date, capture_batch_id=capture_batch_id,
                                     cutoff=cutoff)
        if chain.empty:
            return {"error": f"No options data for {ticker} on {snap_date}", "ticker": ticker}

        chain_completed_at = chain.attrs.get("capture_completed_at")
        spot_receipt = self._get_spot_receipt(ticker, chain_completed_at)
        if spot_receipt is None:
            # Explicitly unavailable (store/availability contract); `error`
            # stays because every consumer keys on it.
            result = unavailable(
                f"no verified prior close for {ticker} available at the "
                f"{snap_date} options snapshot",
                source="spy_close_receipt",
                spot=None, regime=None, gamma_flip=None,
                gamma_flip_crossings=None, gamma_wall=None, put_wall=None,
                call_wall=None, gex_aggregate=None, gex_normalized=None,
                dealer_delta=None, vanna_exposure=None, charm_exposure=None,
                profile=None, per_strike=None,
            )
            result.update({"ticker": ticker, "error": f"No spot price for {ticker}"})
            return result
        spot = spot_receipt["price"]

        # Compute per-strike Greeks and GEX
        per_strike = self._compute_per_strike(chain, spot)

        # Aggregate GEX at the prior verified close used as reference spot
        gex_agg = sum(s["net_gex"] for s in per_strike)

        # Find gamma flip: the crossing nearest spot, plus how many
        # crossings the fine-grained scan found (ambiguity signal).
        gamma_flip, gamma_flip_crossings = self._find_gamma_flip(chain, spot, spot_range_pct)

        # Gamma/put/call walls. Under DEALER_CALL_SIGN/DEALER_PUT_SIGN,
        # call_gex is >= 0 and put_gex is <= 0 at every strike (barring an
        # empty leg, which nets to exactly 0) — so "largest call exposure"
        # is the max call_gex, and "largest put exposure" is the min
        # (most negative) put_gex. `.get("strike")` defaults to None (no
        # qualifying strike), never a fabricated 0 or spot.
        gamma_wall = max(per_strike, key=lambda s: abs(s["net_gex"]), default={}).get("strike", spot)
        put_wall = min(
            [s for s in per_strike if s["put_gex"] < 0],
            key=lambda s: s["put_gex"], default={},
        ).get("strike")
        call_wall = max(
            [s for s in per_strike if s["call_gex"] > 0],
            key=lambda s: s["call_gex"], default={},
        ).get("strike")

        # Dealer delta
        dealer_delta = sum(s.get("dealer_delta", 0) for s in per_strike)

        # Aggregate vanna and charm
        vanna_agg = sum(s.get("vanna", 0) for s in per_strike)
        charm_agg = sum(s.get("charm", 0) for s in per_strike)

        # GEX profile curve
        profile = self._compute_profile_curve(chain, spot, spot_range_pct, n_points)

        # Regime classification
        gex_normalized = gex_agg / (spot * 1e6) if spot > 0 else 0
        if gex_normalized > 0.5:
            regime = "LONG_GAMMA"
        elif gex_normalized < -0.5:
            regime = "SHORT_GAMMA"
        else:
            regime = "NEUTRAL"

        return {
            "ticker": ticker,
            "snap_date": str(snap_date),
            "chain_snap_date": chain.attrs["snap_date"].isoformat(),
            "chain_batch_id": chain.attrs["batch_id"],
            "chain_capture_ordinal": chain.attrs["capture_ordinal"],
            "chain_capture_started_at": chain.attrs["capture_started_at"].isoformat(),
            "chain_capture_completed_at": chain_completed_at.isoformat(),
            "chain_provider_regular_market_at_min": chain.attrs["provider_regular_market_at_min"].isoformat(),
            "chain_provider_regular_market_at_max": chain.attrs["provider_regular_market_at_max"].isoformat(),
            "chain_created_at": chain.attrs["created_at_min"].isoformat(),
            "chain_created_at_max": chain.attrs["created_at_max"].isoformat(),
            "spot": round(spot, 2),
            "spot_source": "spy_close_receipt",
            "spot_basis": "prior_completed_unadjusted_close",
            "spot_obs_date": spot_receipt["obs_date"].isoformat(),
            "spot_available_at": spot_receipt["available_at"].isoformat(),
            "spot_receipt_created_at": spot_receipt["receipt_created_at"].isoformat(),
            "spot_release_date": spot_receipt["release_date"].isoformat(),
            "spot_vintage_date": spot_receipt["vintage_date"].isoformat(),
            "spot_receipt_id": spot_receipt["receipt_id"],
            "estimated": True,
            "basis": "options_open_interest_with_assumed_dealer_sign_and_black_scholes",
            "gex_aggregate": round(gex_agg, 0),
            "gex_normalized": round(gex_normalized, 4),
            "gamma_flip": round(gamma_flip, 2) if gamma_flip else None,
            "gamma_flip_crossings": gamma_flip_crossings,
            "gamma_wall": round(gamma_wall, 2),
            "put_wall": round(put_wall, 2) if put_wall else None,
            "call_wall": round(call_wall, 2) if call_wall else None,
            "dealer_delta": round(dealer_delta, 0),
            "vanna_exposure": round(vanna_agg, 0),
            "charm_exposure": round(charm_agg, 0),
            "regime": regime,
            "profile": profile,
            "per_strike": [
                {k: round(v, 4) if isinstance(v, float) else v for k, v in s.items()}
                for s in sorted(
                    sorted(per_strike, key=lambda s: abs(s["strike"] - spot))[:PER_STRIKE_SHOWN],
                    key=lambda s: s["strike"],
                )
            ],
        }

    def _compute_per_strike(self, chain: pd.DataFrame, spot: float) -> list[dict]:
        """Compute GEX, delta, vanna, charm per strike.

        Aggregates CONTRACT-level Greeks — each row (one strike/expiry/
        opt_type) gets its OWN dte-derived T and its OWN IV — up to one
        output row per strike. A strike is not one option: the same strike
        commonly carries open interest across several expiries at once
        (e.g. a 1-DTE weekly and a 60-DTE monthly at the same round
        number), and gamma is extremely sensitive to T near-the-money.
        Collapsing a strike's whole multi-expiry OI onto a single
        arbitrary expiry's T (the pre-2026-09-24 bug here: `group by
        strike`, then `T = group["dte"].iloc[0]` for ALL of that strike's
        OI) badly misprices gamma and is what made put_wall/call_wall
        collapse onto the same ATM strike regardless of true positioning.

        This computation must agree with `_gex_at_spots_vectorized` (also
        per-contract, used for the gamma flip search and the profile
        curve) — see test_gex_aggregate_matches_vectorized_at_spot in
        tests/test_dealer_gamma.py, which asserts
        ``sum(net_gex for per_strike) == self._gex_at_spot(chain, spot)``
        within float tolerance. Before this fix the two could disagree
        (regime label and gamma flip effectively came from two different
        calculations) whenever any strike spanned multiple expiries.
        """
        buckets: dict[float, dict[str, float]] = {}

        valid = chain[chain["dte"] > 0]
        for row in valid.itertuples(index=False):
            T = float(row.dte) / 365.0
            if T <= 0:
                continue
            K = float(row.strike)
            iv = float(row.implied_volatility)
            if not (iv > 0):
                iv = 0.25
            oi = float(row.open_interest)
            is_call = row.opt_type == "call"

            # Dollar gamma for this contract × its own OI × 100 shares ×
            # spot, signed by the dealer-positioning convention (module
            # docstring): long calls (+), short puts (-).
            gamma = bs_gamma(spot, K, T, self.r, iv) * oi * 100.0 * spot
            sign = DEALER_CALL_SIGN if is_call else DEALER_PUT_SIGN
            gex = sign * gamma

            delta_fn = bs_delta_call if is_call else bs_delta_put
            delta = sign * delta_fn(spot, K, T, self.r, iv) * oi * 100.0

            vanna = sign * bs_vanna(spot, K, T, self.r, iv) * oi * 100.0
            charm = sign * bs_charm(spot, K, T, self.r, iv, is_call=is_call) * oi * 100.0

            b = buckets.get(K)
            if b is None:
                b = {
                    "strike": K, "call_oi": 0.0, "put_oi": 0.0,
                    "call_gex": 0.0, "put_gex": 0.0,
                    "dealer_delta": 0.0, "vanna": 0.0, "charm": 0.0,
                    "min_dte": float(row.dte),
                }
                buckets[K] = b
            else:
                b["min_dte"] = min(b["min_dte"], float(row.dte))

            if is_call:
                b["call_oi"] += oi
                b["call_gex"] += gex
            else:
                b["put_oi"] += oi
                b["put_gex"] += gex
            b["dealer_delta"] += delta
            b["vanna"] += vanna
            b["charm"] += charm

        results = [
            {
                "strike": b["strike"],
                "call_oi": b["call_oi"],
                "put_oi": b["put_oi"],
                "call_gex": b["call_gex"],
                "put_gex": b["put_gex"],
                "net_gex": b["call_gex"] + b["put_gex"],
                "dealer_delta": b["dealer_delta"],
                "vanna": b["vanna"],
                "charm": b["charm"],
                # Nearest expiry at this strike — informational only (not
                # used in any Greek above, each contract already used its
                # own dte). A strike spanning multiple expiries has no
                # single correct "dte"; the nearest one is the most
                # actionable to display.
                "dte": b["min_dte"],
            }
            for b in buckets.values()
        ]
        results.sort(key=lambda x: x["strike"])
        return results

    def _prepare_chain_arrays(self, chain: pd.DataFrame) -> tuple:
        """Pre-extract numpy arrays from chain for vectorized GEX computation.

        Returns (strikes, T_arr, iv_arr, oi_arr, sign_arr) where sign_arr is
        DEALER_CALL_SIGN (+1, dealer long gamma) for calls and
        DEALER_PUT_SIGN (-1, dealer short gamma) for puts — see the module
        docstring. Only rows with dte > 0 are included.
        """
        valid = chain[chain["dte"] > 0].copy()
        if valid.empty:
            return (np.array([]), np.array([]), np.array([]),
                    np.array([]), np.array([]))

        strikes = valid["strike"].to_numpy(dtype=np.float64)
        T_arr = valid["dte"].to_numpy(dtype=np.float64) / 365.0
        iv_arr = valid["implied_volatility"].to_numpy(dtype=np.float64)
        iv_arr = np.where(iv_arr > 0, iv_arr, 0.25)
        oi_arr = valid["open_interest"].to_numpy(dtype=np.float64)
        sign_arr = np.where(
            valid["opt_type"].to_numpy() == "call", DEALER_CALL_SIGN, DEALER_PUT_SIGN
        )
        return strikes, T_arr, iv_arr, oi_arr, sign_arr

    def _gex_at_spots_vectorized(
        self, strikes: np.ndarray, T_arr: np.ndarray,
        iv_arr: np.ndarray, oi_arr: np.ndarray,
        sign_arr: np.ndarray, spots: np.ndarray,
    ) -> np.ndarray:
        """Compute aggregate GEX at multiple spot prices using vectorized math.

        Parameters are pre-extracted chain arrays (from _prepare_chain_arrays)
        and a 1-D array of spot prices. Returns a 1-D array of GEX values,
        one per spot price.
        """
        if len(strikes) == 0:
            return np.zeros(len(spots))

        # Broadcast: spots (N,1) vs chain arrays (M,)
        S = spots[:, np.newaxis]          # (N, 1)
        K = strikes[np.newaxis, :]        # (1, M)
        T = T_arr[np.newaxis, :]          # (1, M)
        sigma = iv_arr[np.newaxis, :]     # (1, M)
        oi = oi_arr[np.newaxis, :]        # (1, M)
        sign = sign_arr[np.newaxis, :]    # (1, M)

        # Vectorized Black-Scholes gamma
        sqrt_T = np.sqrt(T)
        d1 = (np.log(S / K) + (self.r + 0.5 * sigma**2) * T) / (sigma * sqrt_T)
        pdf_d1 = np.exp(-0.5 * d1**2) / np.sqrt(2.0 * np.pi)
        gamma = pdf_d1 / (S * sigma * sqrt_T)

        # Dollar gamma per contract × OI × 100 shares × spot
        dollar_gamma = gamma * oi * 100.0 * S  # (N, M)

        # Apply dealer sign and sum across chain dimension
        gex = np.sum(sign * dollar_gamma, axis=1)  # (N,)
        return gex

    def _find_gamma_flip(
        self, chain: pd.DataFrame, spot: float, range_pct: float,
    ) -> tuple[float | None, int]:
        """Find the gamma flip: the zero-crossing of aggregate GEX(spot)
        NEAREST to the actual current ``spot``, linearly interpolated
        between the two grid points bracketing it.

        Scans a fixed-resolution grid — ``FLIP_SEARCH_STEP_PCT`` (0.1%) of
        ``spot`` per step — across ``[spot*(1-range_pct),
        spot*(1+range_pct)]``, independent of the much coarser ``n_points``
        used for the chart-oriented profile curve (``_compute_profile_curve``).
        Real chains are lumpy (per-strike open interest, not a smooth
        curve) and routinely cross zero more than once in that range.
        Returning the FIRST crossing scanning from the low end of the
        range — the previous behavior — can return a crossing far from
        where dealer positioning actually flips relative to today's spot;
        confirmed on the real 2026-09-24 SPY chain, where a coarse 50-point
        grid found a crossing at $766.21 while the true curve, scanned
        finely, whipsaws through several crossings between $762 and $765 —
        much closer to that day's $765.88 spot.

        Returns ``(flip_price, crossing_count)``:
          - ``flip_price`` is ``None`` when the scan finds no sign change
            anywhere in the range (aggregate GEX is one sign throughout).
          - ``crossing_count`` is how many sign changes the scan found — 0
            when there is none, 1 in the common single-crossing case, 2+
            when the flip is ambiguous (more than one nearby crossing, so
            a caller should not treat the single returned price as the
            only regime boundary nearby).
        """
        lo = spot * (1 - range_pct)
        hi = spot * (1 + range_pct)
        step = spot * FLIP_SEARCH_STEP_PCT
        n_points = max(round((hi - lo) / step) + 1, 2) if step > 0 else 2
        prices = np.linspace(lo, hi, n_points)

        arrays = self._prepare_chain_arrays(chain)
        gex_values = self._gex_at_spots_vectorized(*arrays, prices)

        if not np.all(np.isfinite(gex_values)):
            return None, 0

        crossings: list[float] = []
        nonzero = np.flatnonzero(gex_values != 0)
        for left, right in pairwise(nonzero):
            prev_gex, curr_gex = gex_values[left], gex_values[right]
            if np.signbit(prev_gex) == np.signbit(curr_gex):
                continue
            if right == left + 1:
                ratio = abs(prev_gex) / (abs(prev_gex) + abs(curr_gex))
                crossing = prices[left] + ratio * (prices[right] - prices[left])
            else:
                # An exact zero grid point (or a zero plateau) is a crossing
                # only when its nonzero neighbors have opposite signs.
                crossing = (prices[left + 1] + prices[right - 1]) / 2
            crossings.append(float(crossing))

        if not crossings:
            return None, 0

        nearest = min(crossings, key=lambda p: abs(p - spot))
        return nearest, len(crossings)

    def _gex_at_spot(self, chain: pd.DataFrame, spot: float) -> float:
        """Compute aggregate GEX at a hypothetical spot price."""
        arrays = self._prepare_chain_arrays(chain)
        spots = np.array([spot])
        result = self._gex_at_spots_vectorized(*arrays, spots)
        return float(result[0])

    def _compute_profile_curve(
        self, chain: pd.DataFrame, spot: float,
        range_pct: float, n_points: int,
    ) -> list[dict]:
        """GEX vs spot price curve for charting."""
        lo = spot * (1 - range_pct)
        hi = spot * (1 + range_pct)
        prices = np.linspace(lo, hi, n_points)

        arrays = self._prepare_chain_arrays(chain)
        gex_values = self._gex_at_spots_vectorized(*arrays, prices)

        return [
            {"spot": round(float(p), 2), "gex": round(float(g), 0)}
            for p, g in zip(prices, gex_values)
        ]

    def compute_latest_completed_gex_profile(self, ticker: str) -> dict[str, Any]:
        """Opt-in read: the profile of the latest completed capture, with its age.

        For read-only surfaces (``/derivatives/gex``, ``/derivatives/walls``
        without a day) whose UTC day has no chain until the once-per-session
        capture (~22:20Z). One cutoff is taken once and bound through the whole
        read: :meth:`latest_completed_capture_batch` selects one exact registered
        batch completed by the cutoff on or before the last NYSE trading day,
        and that batch is loaded through the registered-replay path, which
        re-checks its registry row count, and validated against the same cutoff
        (a batch, row or quote clock after it fails closed). ``chain_age_seconds``
        is cutoff minus the admitted batch's completion and is never negative.

        ``compute_gex_profile(snap_date=None)`` and every internal default caller
        are unchanged; this method is the only route to a prior-session chain
        without an explicit day.
        """
        cutoff = _utc_now()
        on_or_before = last_trading_day(cutoff.date())
        selected = self.latest_completed_capture_batch(ticker, on_or_before, cutoff)
        marker = {"default_resolution": DEFAULT_RESOLUTION, "chain_read_cutoff": cutoff.isoformat()}
        if selected is None:
            reason = (f"no completed options capture for {ticker} on or before "
                      f"{on_or_before} (last NYSE trading day) as of {cutoff.isoformat()}")
            result = unavailable(
                reason, source="options_capture_batches",
                snap_date=None, chain_snap_date=None, chain_batch_id=None,
                chain_age_seconds=None, spot=None, regime=None, gamma_flip=None,
                gamma_flip_crossings=None, gamma_wall=None, put_wall=None,
                call_wall=None, gex_aggregate=None, gex_normalized=None,
                dealer_delta=None, vanna_exposure=None, charm_exposure=None,
                profile=None, per_strike=None,
            )
            result.update({"ticker": ticker, "error": reason, **marker})
            return result
        day, batch_id = selected
        result = self.compute_gex_profile(ticker, day, capture_batch_id=batch_id, cutoff=cutoff)
        if result.get("error"):
            return {**result, **marker}
        completed = datetime.fromisoformat(result["chain_capture_completed_at"])
        age = (cutoff - completed).total_seconds()
        if (result.get("chain_batch_id") != batch_id
                or result.get("chain_snap_date") != day.isoformat() or age < 0):
            # Defensive: the loader already enforces both; never publish a
            # different batch or a capture from after the cutoff.
            return {"error": f"No options data for {ticker} on {day}", "ticker": ticker, **marker}
        return {**result, **marker, "chain_age_seconds": int(age)}

    def latest_completed_capture_batch(
        self, ticker: str, on_or_before: date, cutoff: datetime,
    ) -> tuple[date, str] | None:
        """Exact ``(snap_date, capture_batch_id)`` of the latest batch completed by ``cutoff``.

        Reads ``options_capture_batches`` (a row is registered once its capture
        completed): latest day on or before ``on_or_before``, then highest
        ordinal on that day, bounded by both capture completion and registry
        registration timestamps at or before ``cutoff``.
        A batch registered later than the cutoff is invisible even when it is
        the day's latest in the ``options_snapshots`` view. ``None`` when none
        qualifies or the registry cannot be read; the caller fails closed.

        Registration time is a necessary exclusion bound, not proof that the
        transaction had committed or was observable at the cutoff. This live
        selector does not establish historical point-in-time admission.

        Unless the engine admits Schwab rows, Schwab (and unknown-provider
        post-cutoff) batches are filtered out per batch
        (``VISIBLE_CAPTURE_BATCHES``), matching the per-batch rule
        ``_load_chain`` applies when replaying a specific ``capture_batch_id``
        (``VISIBLE_BATCH_SNAPSHOTS``). A verified public Yahoo/Cboe batch on a
        mixed-provider day therefore remains selectable and loadable without
        ever reading Schwab rows; a Schwab-only day falls back to the latest
        non-Schwab batch.
        """
        query = visible_sql("""
            SELECT snap_date, capture_batch_id FROM """ + VISIBLE_CAPTURE_BATCHES + """ b
            WHERE ticker = :ticker
              AND snap_date <= :on_or_before
              AND capture_completed_at <= :cutoff
              AND registered_at <= :cutoff
            ORDER BY snap_date DESC, capture_ordinal DESC
            LIMIT 1
            """, self._include_schwab)
        try:
            with self.engine.connect() as conn:
                row = conn.execute(query, {"ticker": ticker, "on_or_before": on_or_before,
                                           "cutoff": cutoff}).fetchone()
        except SQLAlchemyError:
            return None
        if not row:
            return None
        day, batch_id = row[0], row[1]
        if isinstance(day, datetime):
            day = day.date()
        if (not isinstance(day, date) or day > on_or_before
                or not isinstance(batch_id, str) or not batch_id):
            return None
        return day, batch_id

    def _load_chain(
        self, ticker: str, snap_date: date, *, capture_batch_id: str | None = None,
        cutoff: datetime | None = None,
    ) -> pd.DataFrame:
        """Load only the requested day's chain; reject mixed or late captures.

        Only one fully completed capture is eligible. A legacy or partially
        published chain without ordinal, start, batch, and completion provenance fails
        closed, as do rows mixed with an older writer.

        Default: the ``options_snapshots`` view, i.e. the latest complete
        registered batch for the ticker/day. ``capture_batch_id``: that exact
        registered batch from ``options_snapshots_all``; its registered
        ticker, day, ordinal and row count must all match or nothing loads.
        ``cutoff`` (opt-in latest-completed reads only): the read boundary the
        batch was selected at; completion, row creation and quote clocks after
        it fail closed. Without it the check uses the current clock as before.
        """
        if not is_market_open(snap_date):
            return pd.DataFrame()
        params = {"ticker": ticker, "snap_date": snap_date}
        if capture_batch_id is None:
            query = visible_sql("""
                SELECT strike, opt_type, open_interest, implied_vol AS implied_volatility,
                       expiry, (expiry - :snap_date) AS dte, created_at,
                       capture_batch_id, capture_ordinal,
                       capture_started_at, capture_completed_at, provider_regular_market_at,
                       NULL AS registered_row_count
                FROM """ + VISIBLE_SNAPSHOTS + """ s
                WHERE ticker = :ticker AND snap_date = :snap_date
                ORDER BY expiry, strike, opt_type
                """, self._include_schwab)
        else:
            if not isinstance(capture_batch_id, str) or not capture_batch_id:
                return pd.DataFrame()
            params["batch"] = capture_batch_id
            query = visible_sql("""
                SELECT s.strike, s.opt_type, s.open_interest, s.implied_vol AS implied_volatility,
                       s.expiry, (s.expiry - :snap_date) AS dte, s.created_at,
                       s.capture_batch_id, s.capture_ordinal,
                       s.capture_started_at, s.capture_completed_at,
                       s.provider_regular_market_at, b.row_count AS registered_row_count
                FROM """ + VISIBLE_BATCH_SNAPSHOTS + """ s
                JOIN """ + VISIBLE_CAPTURE_BATCHES + """ b
                  ON b.capture_batch_id = s.capture_batch_id
                 AND b.capture_ordinal = s.capture_ordinal
                 AND b.ticker = s.ticker AND b.snap_date = s.snap_date
                 AND b.capture_started_at = s.capture_started_at
                 AND b.capture_completed_at = s.capture_completed_at
                WHERE s.ticker = :ticker AND s.snap_date = :snap_date
                  AND s.capture_batch_id = :batch
                ORDER BY s.expiry, s.strike, s.opt_type
                """, self._include_schwab)
        try:
            with self.engine.connect() as conn:
                rows = conn.execute(query, params).fetchall()
        except SQLAlchemyError:
            # Until the additive migration exists, no old batch earns a
            # guessed source market date.
            return pd.DataFrame()

        if not rows:
            return pd.DataFrame()
        if capture_batch_id is not None and {row[12] for row in rows} != {len(rows)}:
            # Replay of an incompletely stored batch never loads.
            return pd.DataFrame()
        rows = [tuple(row[:12]) for row in rows]

        created = [row[6] for row in rows]
        batches = {row[7] for row in rows}
        ordinals = {row[8] for row in rows}
        starts = {row[9] for row in rows}
        completions = {row[10] for row in rows}
        quote_times = [row[11] for row in rows]
        now = cutoff if cutoff is not None else _utc_now()
        if (any(not isinstance(ts, datetime) or ts.tzinfo is None for ts in created)
                or len(batches) != 1 or not next(iter(batches))
                or len(ordinals) != 1
                or len(starts) != 1
                or len(completions) != 1):
            return pd.DataFrame()
        batch_id = next(iter(batches))
        ordinal = next(iter(ordinals))
        started_at = next(iter(starts))
        completed_at = next(iter(completions))
        try:
            UUID(batch_id)
        except (TypeError, ValueError, AttributeError):
            return pd.DataFrame()
        if not isinstance(ordinal, int) or isinstance(ordinal, bool) or ordinal <= 0:
            return pd.DataFrame()
        if (not isinstance(started_at, datetime) or started_at.tzinfo is None
                or not isinstance(completed_at, datetime) or completed_at.tzinfo is None):
            return pd.DataFrame()
        first, last = min(created), max(created)
        if cutoff is not None and last > cutoff:
            return pd.DataFrame()
        if (first.astimezone(timezone.utc).date() != snap_date
                or last.astimezone(timezone.utc).date() != snap_date
                or started_at.astimezone(timezone.utc).date() != snap_date
                or completed_at.astimezone(timezone.utc).date() != snap_date
                or started_at > completed_at or completed_at > now):
            return pd.DataFrame()
        if any(
            not isinstance(ts, datetime) or ts.tzinfo is None
            or ts.astimezone(timezone.utc).date() != snap_date
            or ts.astimezone(_EQUITY_TZ).date() != snap_date
            or ts > completed_at
            for ts in quote_times
        ):
            return pd.DataFrame()

        df = pd.DataFrame(rows, columns=["strike", "opt_type", "open_interest",
                                          "implied_volatility", "expiry", "dte",
                                          "created_at", "capture_batch_id", "capture_ordinal",
                                          "capture_started_at", "capture_completed_at",
                                          "provider_regular_market_at"])
        # Corrupt numerics invalidate the batch, rather than silently removing
        # one side of exposure and publishing a directional partial profile.
        # Legitimate zero/nonpositive OI or IV retain the existing filter below.
        # So does SQL NULL in the two nullable columns: the chain writer stores
        # NULL when the provider quotes no usable IV (ingestion/options.py),
        # which is roughly one contract in ten on every real chain. NULL means
        # "no measurement for this contract", not corruption; such a row is
        # dropped by the filter below, never the whole batch. NaN, infinities,
        # booleans and non-numeric values are still corrupt. NULL is read from
        # the raw rows because pandas turns None into NaN in a numeric column.
        stored_null = {
            "open_interest": np.array([row[2] is None for row in rows], dtype=bool),
            "implied_volatility": np.array([row[3] is None for row in rows], dtype=bool),
        }
        for column in ("strike", "open_interest", "implied_volatility"):
            values = df[column]
            if values.map(lambda value: isinstance(value, (bool, np.bool_))).any():
                return pd.DataFrame()
            numeric = pd.to_numeric(values, errors="coerce")
            usable = np.isfinite(numeric.to_numpy(dtype=float))
            if column in stored_null:
                usable = usable | stored_null[column]
            if not usable.all():
                return pd.DataFrame()
            df[column] = numeric
        if (df["strike"] <= 0).any():
            return pd.DataFrame()
        df["dte"] = df["dte"].apply(lambda x: x.days if hasattr(x, 'days') else int(x))
        df = df[(df["dte"] > 0)
                & (df["open_interest"] > 0)
                & (df["implied_volatility"] > 0)].copy()
        df.attrs.update(snap_date=snap_date, batch_id=batch_id,
                        capture_ordinal=ordinal,
                        capture_started_at=started_at,
                        capture_completed_at=completed_at,
                        provider_regular_market_at_min=min(quote_times),
                        provider_regular_market_at_max=max(quote_times),
                        created_at_min=first, created_at_max=last)
        return df

    def _get_spot_receipt(self, ticker: str, chain_completed_at: datetime | None) -> dict | None:
        """Use only a verified SPY close known before pull completion.

        The shared receipt verifier checks raw/resolved identity, the unadjusted
        price basis, the post-observation-day marker, and a four-calendar-day
        maximum age. Other tickers have no equivalent receipt contract yet.
        """
        if ticker != "SPY" or chain_completed_at is None:
            return None
        from store.astrogrid import AstroGridStore

        with self.engine.connect() as conn:
            receipt = AstroGridStore(self.engine)._verified_spy_receipt(
                conn, cutoff=chain_completed_at, mode="entry")
        if receipt is None:
            return None
        created = receipt.get("receipt_created_at")
        available = receipt.get("available_at")
        observed = receipt.get("obs_date")
        price = receipt.get("price")
        chain_day = chain_completed_at.astimezone(timezone.utc).date()
        if (not isinstance(created, datetime) or created.tzinfo is None
                or not isinstance(available, datetime) or available.tzinfo is None
                or not isinstance(observed, date)
                or not 1 <= (chain_day - observed).days <= 4
                or available < datetime.combine(
                    observed + timedelta(days=1), datetime.min.time(), timezone.utc)
                or available > chain_completed_at
                or not available <= created <= chain_completed_at
                or not isinstance(price, (int, float)) or not math.isfinite(price)
                or price <= 0
                or receipt.get("conflict_flag") is not False
                or not isinstance(receipt.get("release_date"), date)
                or not isinstance(receipt.get("vintage_date"), date)
                or receipt["release_date"] > chain_day
                or receipt["vintage_date"] > chain_day):
            return None
        return receipt

    # ── Convenience methods ──────────────────────────────────────────

    def compute_all_tickers(self, snap_date: date | None = None) -> list[dict]:
        """Run GEX analysis for all tickers with options data."""
        from ingestion.options import EQUITY_TICKERS

        results = []
        for ticker in EQUITY_TICKERS:
            try:
                result = self.compute_gex_profile(ticker, snap_date)
                if "error" not in result:
                    results.append(result)
            except Exception as exc:
                log.debug("GEX for {t} failed: {e}", t=ticker, e=str(exc))

        # Sort by absolute GEX (most significant first)
        results.sort(key=lambda r: abs(r.get("gex_aggregate", 0)), reverse=True)
        log.info("GEX computed for {n} tickers", n=len(results))
        return results

    def get_market_gex_summary(self, snap_date: date | None = None) -> dict:
        """Aggregate GEX summary across all tickers.

        Returns the macro-level dealer positioning picture:
        - Is the market in aggregate long or short gamma?
        - Where are the key support/resistance gamma walls?
        - How much vanna/charm exposure is outstanding?
        """
        results = self.compute_all_tickers(snap_date)
        if not results:
            return {"error": "No GEX data available"}

        # SPY is the market proxy
        spy = next((r for r in results if r["ticker"] == "SPY"), None)

        total_gex = sum(r["gex_aggregate"] for r in results)
        total_vanna = sum(r["vanna_exposure"] for r in results)
        total_charm = sum(r["charm_exposure"] for r in results)

        long_gamma = [r for r in results if r["regime"] == "LONG_GAMMA"]
        short_gamma = [r for r in results if r["regime"] == "SHORT_GAMMA"]

        # Label with the chain day(s) actually loaded, never the wall-clock day.
        chain_days = sorted({str(r.get("chain_snap_date") or r.get("snap_date")) for r in results})
        return {
            "snap_date": chain_days[0] if len(chain_days) == 1 else None,
            "chain_snap_dates": chain_days,
            "total_tickers": len(results),
            "aggregate_gex": round(total_gex, 0),
            "aggregate_vanna": round(total_vanna, 0),
            "aggregate_charm": round(total_charm, 0),
            "long_gamma_count": len(long_gamma),
            "short_gamma_count": len(short_gamma),
            "market_regime": spy["regime"] if spy else "UNKNOWN",
            "spy_spot": spy["spot"] if spy else None,
            "spy_gamma_flip": spy["gamma_flip"] if spy else None,
            "spy_put_wall": spy["put_wall"] if spy else None,
            "spy_call_wall": spy["call_wall"] if spy else None,
            "spy_gex": spy["gex_aggregate"] if spy else None,
            "tickers": [
                {
                    "ticker": r["ticker"],
                    "chain_snap_date": r.get("chain_snap_date"),
                    "spot": r["spot"],
                    "gex": r["gex_aggregate"],
                    "regime": r["regime"],
                    "gamma_flip": r["gamma_flip"],
                    "vanna": r["vanna_exposure"],
                    "charm": r["charm_exposure"],
                }
                for r in results
            ],
        }
