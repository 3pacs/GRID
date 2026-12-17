"""Forced-flow records: what was measured, kept apart from the assumed dealer sign and the modeled exposure
(GRID #1130 item 6; research only, no trade advice).

#1130 asks that forced-flow records "separate measured positions/flows from OI-based dealer-sign assumptions and
estimated exposures, with sensitivity to sign, spot, expiry and stale OI", and never "label inferred gamma as known
positioning". ``physics/dealer_gamma.py`` already says, in prose, that its book is assumed. This module makes that a
record: one per options capture batch, in the evidence envelope's canonical form, where each number sits under what it
is.

**Measured** (read from the capture, nothing modeled): open interest by expiry and side, the capture's own clocks, and
the verified spot receipt the profile uses. Open interest is a once-a-day count; the capture does not say which day it
counts, so its as-of is ``None`` with that basis. **Not measured**, and shown as ``None`` with a basis: trade-level
flows (who bought or sold) and dealer positioning (no feed reports dealer inventory).

**Assumed**: the dealer sign convention of ``physics/dealer_gamma.py`` (long calls, short puts), named as an
assumption, never as an observation; and the IV the engine assumes (0.25) for a contract without a positive IV, with
how many contracts and what share of open interest it covers. The risk-free rate is the engine's own default.

**Estimated**: GEX at the verified spot and its regime, computed with ``DealerGammaEngine``'s own vectorised GEX
(``_gex_at_spots_vectorized``) and its regime band, so this record and the profile cannot disagree. Labelled
``MODELED``, with ``known_positioning`` false.

**Sensitivity.** The regime is recomputed under:

* **sign**: the assumed convention, its reverse, dealers long both sides, dealers short both sides;
* **spot**: the spot moved -2, -1, +1 and +2 percent;
* **expiry**: without the nearest expiry, and the nearest expiry's share of the absolute GEX by expiry;
* **stale OI**: the nearest expiry's open interest scaled by 0.5 and 1.5. These are declared stress factors, not
  measured bounds: the capture has no volume to bound a day's change in open interest.

Each family says whether the regime ``holds`` in every case, and ``robust`` is true only when all four hold. A regime
that flips under the reversed sign is an artifact of the assumption, and the record says so rather than hide it.

**No forced flow is claimed.** ``forced_flow`` is ``None``: modeled gamma is not dealer inventory, and a calendar date
near a level is not forced buying or selling (#1130 item 5).

**Command** (read-only; one JSON line)::

    python -m analysis.forced_flow_record [--ticker SPY] [--at ISO-INSTANT]

It selects the latest capture batch completed by ``--at`` (default: now) with ``DealerGammaEngine``'s own read, loads
that batch with the same cutoff, and takes the spot receipt known before the capture completed. It writes nothing.

**Only a cutoff at the run is read.** The selector bounds a batch by its completion and registration times, which, as
its own docstring says, does not prove the batch was visible at a past cutoff. So a ``--at`` more than five minutes
from the run (before or after) is refused before anything is read: one ``REFUSED_CUTOFF_NOT_AT_RUN`` line, exit 4.
A historical record needs a selector that proves visibility, which ``physics/dealer_gamma.py`` does not have. The line's
``selection`` names the selector used. A batch or spot that is not available prints an ``UNAVAILABLE`` line and exits
3. Only SPY has a verified spot receipt today (``DealerGammaEngine._get_spot_receipt``).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import numpy as np
import pandas as pd

from analysis import evidence_envelope as E
from physics import dealer_gamma as DG

SCHEMA = "forced-flow-record/1"
RULES_VERSION = "forced-flow-record-v2"  # v2 (#1762 review): IV fills under assumed; the engine's own rate

#: ``DealerGammaEngine.compute_gex_profile``'s regime band on GEX / (spot × 1e6); a test pins the two together.
REGIME_BAND = 0.5
LONG, SHORT, NEUTRAL = "LONG_GAMMA", "SHORT_GAMMA", "NEUTRAL"

SIGN_CASES = (("ASSUMED_CONVENTION", DG.DEALER_CALL_SIGN, DG.DEALER_PUT_SIGN),
              ("REVERSED", -DG.DEALER_CALL_SIGN, -DG.DEALER_PUT_SIGN),
              ("DEALER_LONG_BOTH", 1.0, 1.0),
              ("DEALER_SHORT_BOTH", -1.0, -1.0))
SPOT_SHIFTS_PCT = ("-2", "-1", "1", "2")
STALE_OI_FACTORS = ("0.5", "1.5")

MODELED = "MODELED_FROM_OPEN_INTEREST_WITH_ASSUMED_DEALER_SIGN (physics/dealer_gamma.py)"
ASSUMED = "ASSUMED_CONVENTION_NOT_OBSERVED: no feed reports what dealers hold"
OI_BASIS = "PROVIDER_OPEN_INTEREST_IN_THE_CAPTURE_BATCH"
OI_AS_OF = "NOT_RECORDED: open interest is a once-a-day count, and the capture does not say which day it counts"
NO_FLOWS = "NOT_MEASURED: the chain has no trade-level flow (who bought or sold)"
NO_POSITIONING = "NOT_OBSERVED: dealer positioning is not reported by any source GRID reads"
STALE_BASIS = ("DECLARED_STRESS_FACTORS_NOT_MEASURED_BOUNDS: the capture has no volume to bound a day's change in "
               "open interest")
NO_FORCED_FLOW = ("NOT_CLAIMED: modeled gamma is not dealer inventory, and calendar proximity is not forced buying or "
                  "selling (#1130 items 5 and 6)")
UNAVAILABLE = "UNAVAILABLE"

#: ``DealerGammaEngine._prepare_chain_arrays`` replaces an IV that is not positive with this; a test pins the two.
IV_FILL = "0.25"
IV_FILL_BASIS = "ASSUMED_IV_FOR_A_CONTRACT_WITHOUT_A_POSITIVE_IV (DealerGammaEngine._prepare_chain_arrays)"

#: What the command's batch selection is (#1762 note 3).
SELECTION_BASIS = ("LIVE_SELECTOR: DealerGammaEngine.latest_completed_capture_batch bounds the batch by completion "
                   "and registration at or before the cutoff, read at the run; it does not prove visibility at a past "
                   "cutoff, so none is read")
AT_RUN = timedelta(minutes=5)  # how far --at may be from the run before it is refused
REFUSED = "REFUSED_CUTOFF_NOT_AT_RUN"


class RecordError(ValueError):
    """A record that cannot be built honestly (no rows, no spot, a clock without a zone)."""


def regime_of(gex: float, spot: float) -> str:
    """The regime ``DealerGammaEngine.compute_gex_profile`` gives this GEX at this spot."""
    norm = gex / (spot * 1e6) if spot > 0 else 0.0
    return LONG if norm > REGIME_BAND else SHORT if norm < -REGIME_BAND else NEUTRAL


def _dec(x: float, places: int = 0) -> str:
    """A float as a decimal string (the envelope refuses floats); never NaN or infinite."""
    if not np.isfinite(x):
        raise RecordError(f"a non-finite estimate ({x!r})")
    q = Decimal(1).scaleb(-places)
    return str(Decimal(repr(float(x))).quantize(q))


class _Chain:
    """The chain's arrays exactly as ``DealerGammaEngine`` prepares them, with each row's side and expiry."""

    def __init__(self, dge: DG.DealerGammaEngine, chain: pd.DataFrame) -> None:
        if DG.DEALER_CALL_SIGN == DG.DEALER_PUT_SIGN:
            raise RecordError("the sides cannot be told apart by the convention's signs")
        self.dge = dge
        self.strikes, self.t, self.iv, self.oi, sign = dge._prepare_chain_arrays(chain)
        if len(self.strikes) == 0:
            raise RecordError("no contract with a positive time to expiry")
        self.is_call = sign == DG.DEALER_CALL_SIGN
        self.nearest = self.t == self.t.min()

    def gex(self, spot: float, call_sign: float = DG.DEALER_CALL_SIGN, put_sign: float = DG.DEALER_PUT_SIGN,
            keep: np.ndarray | None = None, oi: np.ndarray | None = None) -> float:
        keep = np.ones(len(self.strikes), dtype=bool) if keep is None else keep
        sign = np.where(self.is_call, call_sign, put_sign)
        oi = self.oi if oi is None else oi
        out = self.dge._gex_at_spots_vectorized(self.strikes[keep], self.t[keep], self.iv[keep], oi[keep], sign[keep],
                                                np.array([spot]))
        return float(out[0])


def _case(name: str, gex: float, at_spot: float, **extra: Any) -> dict:
    return {"case": name, "gex": _dec(gex), "regime": regime_of(gex, at_spot), **extra}


def _family(cases: Sequence[Mapping[str, Any]], base: str, basis: str) -> dict:
    return {"cases": list(cases), "holds": all(c["regime"] == base for c in cases), "basis": basis}


def sensitivity(c: _Chain, spot: float) -> dict:
    """The regime under each sign, spot, expiry and stale-OI case (module docstring)."""
    base = regime_of(c.gex(spot), spot)
    sign = [_case(n, c.gex(spot, cs, ps), spot, call_sign=_dec(cs), put_sign=_dec(ps)) for n, cs, ps in SIGN_CASES]
    shifted = [(p, spot * (1 + float(Decimal(p)) / 100)) for p in SPOT_SHIFTS_PCT]
    moved = [_case(f"SPOT_{p}_PCT", c.gex(x), x, spot=_dec(x, 2)) for p, x in shifted]
    rest = ~c.nearest
    expiry = ([_case("WITHOUT_NEAREST_EXPIRY", c.gex(spot, keep=rest), spot)] if rest.any() else
              [{"case": "WITHOUT_NEAREST_EXPIRY", "gex": None, "regime": None, "basis": "ONE_EXPIRY_ONLY"}])
    by_t = [abs(c.gex(spot, keep=c.t == t)) for t in np.unique(c.t)]
    share = abs(c.gex(spot, keep=c.nearest)) / sum(by_t) if sum(by_t) > 0 else None
    stale = [_case(f"NEAREST_EXPIRY_OI_X{f}", c.gex(spot, oi=np.where(c.nearest, c.oi * float(Decimal(f)), c.oi)),
                   spot, factor=f) for f in STALE_OI_FACTORS]
    fams = {
        "sign": _family(sign, base, ASSUMED),
        "spot": _family(moved, base, "THE_VERIFIED_SPOT_MOVED_BY_FIXED_PERCENTS"),
        "expiry": {**_family(expiry, base, "THE_NEAREST_EXPIRY_REMOVED"),
                   "nearest_expiry_share_of_abs_gex": None if share is None else _dec(share, 4)},
        "stale_oi": _family(stale, base, STALE_BASIS),
    }
    return {**fams, "robust": all(f["holds"] for f in fams.values()), "baseline_regime": base}


def _aware(t: Any, what: str) -> datetime:
    if not isinstance(t, datetime) or t.tzinfo is None:
        raise RecordError(f"{what} must be an aware datetime")
    return t


def record_of(ticker: str, chain: pd.DataFrame, receipt: Mapping[str, Any], r: float | None = None) -> dict:
    """The forced-flow record of one loaded capture batch and its spot receipt (module docstring). Pure: the chain
    is ``DealerGammaEngine._load_chain``'s, the receipt ``DealerGammaEngine._get_spot_receipt``'s."""
    if chain.empty:
        raise RecordError("an empty chain")
    if not receipt or not receipt.get("price") or receipt["price"] <= 0:
        raise RecordError("no verified spot")
    a = chain.attrs
    started = _aware(a.get("capture_started_at"), "capture_started_at")
    completed = _aware(a.get("capture_completed_at"), "capture_completed_at")
    spot = float(receipt["price"])
    dge = DG.DealerGammaEngine(db_engine=None) if r is None else DG.DealerGammaEngine(db_engine=None,
                                                                                       risk_free_rate=r)
    c = _Chain(dge, chain)
    gex = c.gex(spot)
    valid = chain[chain["dte"] > 0]
    by_exp = []
    for (exp, dte), g in valid.groupby(["expiry", "dte"], sort=True):
        calls = g[g["opt_type"] == "call"]["open_interest"].sum()
        puts = g[g["opt_type"] != "call"]["open_interest"].sum()
        by_exp.append({"expiry": exp, "dte": int(dte), "call_oi": _dec(float(calls)), "put_oi": _dec(float(puts))})
    filled = ~(pd.to_numeric(valid["implied_volatility"], errors="coerce") > 0)
    total_oi = float(valid["open_interest"].sum())
    filled_oi = float(valid.loc[filled, "open_interest"].sum())
    batch = a.get("batch_id")
    body = {
        "schema": SCHEMA, "rules": RULES_VERSION, "research_only": True,
        "record_id": f"forced-flow:{ticker}:{batch}",
        "subject": {"ticker": ticker, "chain_snap_date": a.get("snap_date"), "batch_id": batch,
                    "capture_ordinal": a.get("capture_ordinal")},
        "clocks": {"capture_started": started, "capture_completed": completed,
                   "spot_available": receipt.get("available_at")},
        "measured": {
            "open_interest": {"contracts": len(valid), "total": _dec(float(valid["open_interest"].sum())),
                              "by_expiry": by_exp, "basis": OI_BASIS, "as_of": {"value": None, "basis": OI_AS_OF}},
            "spot": {"value": _dec(spot, 2), "basis": "VERIFIED_PRIOR_COMPLETED_UNADJUSTED_CLOSE",
                     "obs_date": receipt.get("obs_date"), "available_at": receipt.get("available_at"),
                     "receipt_id": receipt.get("receipt_id")},
            "flows": {"value": None, "basis": NO_FLOWS},
            "dealer_positioning": {"value": None, "basis": NO_POSITIONING},
        },
        "assumed": {"dealer_call_sign": _dec(DG.DEALER_CALL_SIGN), "dealer_put_sign": _dec(DG.DEALER_PUT_SIGN),
                    "basis": ASSUMED, "source": "physics/dealer_gamma.py DEALER_CALL_SIGN / DEALER_PUT_SIGN",
                    "iv_filled": {"value": IV_FILL, "contracts": int(filled.sum()),
                                  "oi_share": _dec(filled_oi / total_oi, 4) if total_oi > 0 else None,
                                  "basis": IV_FILL_BASIS}},
        "estimated": {"gex_at_spot": _dec(gex), "gex_normalized": _dec(gex / (spot * 1e6), 4),
                      "regime": regime_of(gex, spot), "basis": MODELED, "known_positioning": False,
                      "risk_free_rate": _dec(dge.r, 4)},
        "sensitivity": sensitivity(c, spot),
        "forced_flow": {"value": None, "basis": NO_FORCED_FLOW},
    }
    canon = E.canonical(body)
    vid = hashlib.sha256(json.dumps(canon, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
                         .encode("ascii")).hexdigest()
    return {"record_id": canon["record_id"], "version_id": vid, "body": canon}


# ------------------------------------------------------------------------------------------------ command


def read(dge: DG.DealerGammaEngine, ticker: str, at: datetime) -> tuple[pd.DataFrame | None, Mapping | None, str]:
    """The latest batch completed by ``at`` and its spot receipt, through ``DealerGammaEngine``'s own reads."""
    from ingestion.market_calendar import last_trading_day

    sel = dge.latest_completed_capture_batch(ticker, last_trading_day(at.date()), at)
    if sel is None:
        return None, None, f"no completed capture for {ticker} by {at.isoformat()}"
    day, batch = sel
    chain = dge._load_chain(ticker, day, capture_batch_id=batch, cutoff=at)
    if chain.empty:
        return None, None, f"batch {batch} did not load"
    receipt = dge._get_spot_receipt(ticker, chain.attrs.get("capture_completed_at"))
    if receipt is None:
        return chain, None, f"no verified spot for {ticker} before batch {batch} completed"
    return chain, receipt, ""


def main(argv: Sequence[str] | None = None, *, engine: Any = None, now: datetime | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--ticker", default="SPY")
    ap.add_argument("--at", help="the read's cutoff, an ISO instant with a zone (default: now)")
    args = ap.parse_args(argv)
    at = now or datetime.now(UTC)
    if args.at:
        at = datetime.fromisoformat(args.at)
        if at.tzinfo is None:
            ap.error("--at needs a zone")
    ran = datetime.now(UTC) if now is None else now
    if abs(at - ran) > AT_RUN:  # #1762 note 3: a past cutoff cannot be proven point in time, so it is not read
        print(json.dumps({"kind": "forced_flow_record", "status": REFUSED, "ticker": args.ticker,
                          "at": E.canonical({"t": at})["t"], "ran": E.canonical({"t": ran})["t"],
                          "why": SELECTION_BASIS}, sort_keys=True))
        return 4
    if engine is None:
        from analysis.d1_event_envelopes import read_engine

        engine = read_engine()
    chain, receipt, why = read(DG.DealerGammaEngine(db_engine=engine), args.ticker, at)
    if why:
        print(json.dumps({"kind": "forced_flow_record", "status": UNAVAILABLE, "ticker": args.ticker,
                          "at": E.canonical({"t": at})["t"], "why": why}, sort_keys=True))
        return 3
    rec = record_of(args.ticker, chain, receipt)
    selection = {"basis": SELECTION_BASIS}
    print(json.dumps({"kind": "forced_flow_record", "status": "OK", "at": E.canonical({"t": at})["t"],
                      "selection": selection, **rec}, sort_keys=True))
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
