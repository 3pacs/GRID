"""The ``us_equity_option_0dte`` cost class: cash per share, not a return. Pure functions, no I/O.

Units (all from ``cost_model.json``):

* quotes are USD per share of the underlying (an option premium as quoted);
* the fee is USD per share per **leg-side** (one leg opened, or one leg closed):
  0.0003, i.e. $0.03 per contract at the 100-share multiplier;
* every net is ``net_cash_per_share`` (USD per share), with
  ``net_cash_per_contract = net_cash_per_share x contract_multiplier`` beside it.

Fill rule: a short leg opens at its bid and closes at its ask; a long leg opens
at its ask and closes at its bid. Nothing ever fills at the mid. Every result is
labelled ``MODELED_BBO``: a modelled fill at the quoted bid/ask, not observed
execution (D0 section 6.3).

Two exits:

* ``quoted_close``: close every leg at a later quote line (fly-shadow/1 X1/X2,
  D2-H2's judged 15:55 exit). Fees on 2 leg-sides per leg.
* ``intrinsic_proxy``: value the structure at its intrinsic payoff at a settle
  mark S (fly-shadow/1 X3; edge6). Fees on the entry legs only. Reported, never
  judged, for a live-exit hypothesis.

Float order follows the fly-shadow/1 grader (gex ``fly_shadow.py``, blob
8cfa03b1): the credit is summed over legs in order from 0.0 and rounded to 4 dp
once, then ``round(credit - exit - n * fee, 4)``. On every synthetic edge6 row
(``tests/fixtures/e2_options/edge6_parity_synthetic.json``) this equals edge6's
own expression ``round(credit - straddle_pay + wing_pay - 4 * FEE, 4)``.

A session that cannot be priced is ``EXCLUDED_INPUT`` with a reason. It is
counted as an exclusion, never scored as a zero-P&L trade.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

CLASS = "us_equity_option_0dte"
KIND = "option_cash"
LABEL = "MODELED_BBO"
SCORED = "SCORED"
EXCLUDED_INPUT = "EXCLUDED_INPUT"
QUOTED_CLOSE = "quoted_close"
INTRINSIC_PROXY = "intrinsic_proxy"
EXCLUDE = "exclude"
IRON_FLY_LEGS = ("sc", "sp", "lc", "lp")


class OptionCostError(ValueError):
    """The cost model or the structure handed in is malformed (a contract break, not a session exclusion)."""


class _Excluded(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Leg:
    """One option leg, one contract. ``position`` is -1 (short) or +1 (long)."""

    name: str
    right: str
    strike: float
    position: int

    def __post_init__(self) -> None:
        if self.right not in ("C", "P"):
            raise OptionCostError(f"leg {self.name!r}: right must be 'C' or 'P', got {self.right!r}")
        if self.position not in (-1, 1):
            raise OptionCostError(f"leg {self.name!r}: position must be -1 (short) or +1 (long)")
        if isinstance(self.strike, bool) or not isinstance(self.strike, (int, float)) or not math.isfinite(self.strike):
            raise OptionCostError(f"leg {self.name!r}: strike must be a finite number")


# --------------------------------------------------------------------------------------- cost model


def option_class(cost_model: Mapping[str, Any]) -> dict:
    """The validated ``us_equity_option_0dte`` spec of a cost model."""
    spec = (cost_model.get("classes") or {}).get(CLASS)
    if not isinstance(spec, Mapping) or spec.get("kind") != KIND:
        raise OptionCostError(f"cost model {cost_model.get('version')!r} has no {CLASS} class of kind {KIND!r}")
    fee, mult = spec.get("fee_per_share_per_leg_side"), spec.get("contract_multiplier")
    if isinstance(fee, bool) or not isinstance(fee, (int, float)) or not math.isfinite(fee) or fee < 0:
        raise OptionCostError("fee_per_share_per_leg_side must be a finite number >= 0")
    if isinstance(mult, bool) or not isinstance(mult, int) or mult <= 0:
        raise OptionCostError("contract_multiplier must be a positive integer")
    if round(fee * mult, 10) != spec.get("fee_per_contract_per_leg_side"):
        raise OptionCostError("fee_per_contract_per_leg_side must equal fee_per_share_per_leg_side x contract_multiplier")
    if spec.get("label") != LABEL:
        raise OptionCostError(f"{CLASS} results must be labelled {LABEL}")
    return dict(spec)


def _missing_rule(spec: Mapping[str, Any], name: str) -> dict | None:
    """``None`` for the default (exclude), else the registered substitution named ``name``."""
    if name == EXCLUDE:
        return None
    registered = (spec.get("missing_exit_quote") or {}).get("registered") or {}
    if name not in registered:
        raise OptionCostError(f"missing_exit_quote {name!r} is neither 'exclude' nor registered ({sorted(registered)})")
    rule = registered[name]
    for key in ("short_pad", "long_value"):
        v = rule.get(key)
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
            raise OptionCostError(f"registered missing-quote rule {name!r}: {key} must be a finite number")
    return dict(rule)


# --------------------------------------------------------------------------------------- arithmetic


def _quote(quotes: Mapping[str, Any], name: str) -> tuple[float, float] | None:
    """``(bid, ask)`` per share, or ``None`` when absent or unreadable (non-numeric, bool or non-finite)."""
    q = quotes.get(name) if isinstance(quotes, Mapping) else None
    if not (isinstance(q, (list, tuple)) and len(q) == 2):
        return None
    if any(isinstance(x, bool) or not isinstance(x, (int, float)) or not math.isfinite(x) for x in q):
        return None
    return float(q[0]), float(q[1])


def intrinsic(right: str, strike: float, spot: float) -> float:
    return max(spot - strike, 0.0) if right == "C" else max(strike - spot, 0.0)


def _check_legs(legs: Sequence[Leg]) -> None:
    if not legs:
        raise OptionCostError("a structure needs at least one leg")
    names = [leg.name for leg in legs]
    if len(set(names)) != len(names):
        raise OptionCostError(f"leg names must be unique: {names}")


def open_credit(legs: Sequence[Leg], entry_quotes: Mapping[str, Any]) -> float:
    """Cash received per share at entry (unrounded): + bid for a short leg, - ask for a long leg, in leg order."""
    quotes = {leg.name: _quote(entry_quotes, leg.name) for leg in legs}
    missing = [leg.name for leg in legs if quotes[leg.name] is None]
    if missing:
        raise _Excluded("missing_leg:" + ",".join(missing))
    for leg in legs:
        bid, ask = quotes[leg.name]
        if (leg.position < 0 and bid <= 0) or (leg.position > 0 and ask <= 0):
            raise _Excluded("nonpositive_quote")
    credit = 0.0
    for leg in legs:
        bid, ask = quotes[leg.name]
        if leg.position < 0:
            credit += bid
        else:
            credit -= ask
    return credit


def close_cost(legs: Sequence[Leg], exit_quotes: Mapping[str, Any], *, exit_spot: float | None,
               missing: Mapping[str, Any] | None) -> tuple[float, list[str]]:
    """Cash paid per share to close (unrounded): + ask for a short leg, - bid for a long leg, in leg order.

    With ``missing`` None, any leg without a readable quote excludes the session. With a registered rule,
    such a short leg is bought back at intrinsic (at ``exit_spot``) + ``short_pad`` and such a long leg is
    sold for ``long_value``; the substituted leg names are returned.
    """
    quotes = {leg.name: _quote(exit_quotes, leg.name) for leg in legs}
    absent = [leg.name for leg in legs if quotes[leg.name] is None]
    if absent and missing is None:
        raise _Excluded("missing_exit_leg:" + ",".join(absent))
    spot_ok = not isinstance(exit_spot, bool) and isinstance(exit_spot, (int, float)) and math.isfinite(exit_spot)
    if not spot_ok and any(quotes[leg.name] is None and leg.position < 0 for leg in legs):
        raise _Excluded("no_exit_spot")
    cost = 0.0
    for leg in legs:
        q = quotes[leg.name]
        if leg.position < 0:
            cost += q[1] if q else intrinsic(leg.right, leg.strike, float(exit_spot)) + missing["short_pad"]
        else:
            cost -= q[0] if q else missing["long_value"]
    return cost, absent


def _result(spec: Mapping[str, Any], cost_model: Mapping[str, Any], exit_kind: str, *, n_legs: int,
            fee_leg_sides: int) -> dict:
    fee = float(spec["fee_per_share_per_leg_side"])
    mult = int(spec["contract_multiplier"])
    return {
        "instrument_class": CLASS, "cost_model_version": cost_model.get("version"), "execution_label": LABEL,
        "exit_kind": exit_kind, "judged_exit": exit_kind != INTRINSIC_PROXY, "status": SCORED, "reason": None,
        "legs": n_legs, "contracts_per_leg": int(spec["contracts_per_leg"]), "contract_multiplier": mult,
        "fee_per_share_per_leg_side": fee, "fee_leg_sides": fee_leg_sides,
        "fees_per_share": round(fee_leg_sides * fee, 6), "fees_per_contract": round(fee_leg_sides * fee * mult, 4),
        "credit_per_share": None, "exit_cash_per_share": None, "net_cash_per_share": None,
        "net_cash_per_contract": None, "substituted_legs": [],
    }


def _excluded(out: dict, reason: str) -> dict:
    return {**out, "status": EXCLUDED_INPUT, "reason": reason}


def _finish(out: dict, credit: float, exit_cash: float) -> dict:
    fee_total = out["fee_leg_sides"] * out["fee_per_share_per_leg_side"]
    credit_r = round(credit, 4)
    net = round(credit_r - exit_cash - fee_total, 4)
    return {**out, "credit_per_share": credit_r, "exit_cash_per_share": exit_cash, "net_cash_per_share": net,
            "net_cash_per_contract": round(net * out["contract_multiplier"], 2)}


def price_quoted_close(legs: Sequence[Leg], entry_quotes: Mapping[str, Any], exit_quotes: Mapping[str, Any],
                       cost_model: Mapping[str, Any], *, exit_spot: float | None = None,
                       missing_exit_quote: str = EXCLUDE) -> dict:
    """Open at the entry quotes, close at the exit quotes; fees on 2 leg-sides per leg."""
    spec = option_class(cost_model)
    _check_legs(legs)
    missing = _missing_rule(spec, missing_exit_quote)
    out = _result(spec, cost_model, QUOTED_CLOSE, n_legs=len(legs), fee_leg_sides=2 * len(legs))
    out["missing_exit_quote"] = missing_exit_quote
    try:
        credit = open_credit(legs, entry_quotes)
        cost, substituted = close_cost(legs, exit_quotes, exit_spot=exit_spot, missing=missing)
    except _Excluded as exc:
        return _excluded(out, exc.reason)
    return {**_finish(out, credit, cost), "substituted_legs": substituted}


def price_intrinsic_proxy(legs: Sequence[Leg], entry_quotes: Mapping[str, Any], payoff_per_share: float,
                          cost_model: Mapping[str, Any]) -> dict:
    """Open at the entry quotes, value at the structure's intrinsic payoff; fees on the entry legs only."""
    spec = option_class(cost_model)
    _check_legs(legs)
    out = _result(spec, cost_model, INTRINSIC_PROXY, n_legs=len(legs), fee_leg_sides=len(legs))
    try:
        credit = open_credit(legs, entry_quotes)
    except _Excluded as exc:
        return _excluded(out, exc.reason)
    if isinstance(payoff_per_share, bool) or not isinstance(payoff_per_share, (int, float)) \
            or not math.isfinite(payoff_per_share):
        return _excluded(out, "no_settle")
    return _finish(out, credit, float(payoff_per_share))


# --------------------------------------------------------------------------------------- the iron fly


def iron_fly_legs(K: float, wing: float) -> tuple[Leg, ...]:
    """Short the K call and K put, long the K+wing call and K-wing put (fly-shadow/1 and edge6 leg order)."""
    if isinstance(wing, bool) or not isinstance(wing, (int, float)) or not math.isfinite(wing) or wing <= 0:
        raise OptionCostError("wing must be a positive finite number")
    return (Leg("sc", "C", K, -1), Leg("sp", "P", K, -1), Leg("lc", "C", K + wing, 1), Leg("lp", "P", K - wing, 1))


def iron_fly_payoff(K: float, wing: float, S: float) -> float:
    """The fly's intrinsic value at S, in fly-shadow/1's ``settle_pay`` order. Can be 0."""
    return max(S - K, 0.0) + max(K - S, 0.0) - max(S - K - wing, 0.0) - max(K - wing - S, 0.0)


def price_iron_fly(K: float, wing: float, entry_quotes: Mapping[str, Any], cost_model: Mapping[str, Any], *,
                   exit_kind: str, exit_quotes: Mapping[str, Any] | None = None, exit_spot: float | None = None,
                   settle: float | None = None, missing_exit_quote: str = EXCLUDE) -> dict:
    """A short iron fly priced under the class. Quotes are keyed ``sc``, ``sp``, ``lc``, ``lp``.

    ``risk_per_share = wing - credit`` is recorded beside the net and never divided into it.
    """
    legs = iron_fly_legs(K, wing)
    if exit_kind == QUOTED_CLOSE:
        out = price_quoted_close(legs, entry_quotes, exit_quotes or {}, cost_model, exit_spot=exit_spot,
                                 missing_exit_quote=missing_exit_quote)
    elif exit_kind == INTRINSIC_PROXY:
        if isinstance(settle, bool) or not isinstance(settle, (int, float)) or not math.isfinite(settle):
            out = price_intrinsic_proxy(legs, entry_quotes, float("nan"), cost_model)
        else:
            out = price_intrinsic_proxy(legs, entry_quotes, iron_fly_payoff(K, wing, float(settle)), cost_model)
    else:
        raise OptionCostError(f"exit_kind must be {QUOTED_CLOSE!r} or {INTRINSIC_PROXY!r}, got {exit_kind!r}")
    credit = out["credit_per_share"]
    return {**out, "structure": "short_iron_fly", "K": float(K), "wing": float(wing),
            "risk_per_share": None if credit is None else round(wing - credit, 4)}
