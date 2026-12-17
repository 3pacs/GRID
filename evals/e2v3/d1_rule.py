"""``d1.top_minus_declare_all.v1``: §5.3's statistic for one forward D1 cell (D0 contract §10.9 rules 6-8).

A cell is one family x horizon. Its look reads exactly the events whose horizon is matured at the look (rule 7).
``matured_through`` is the last exit session whose first scheduled price capture after 20:00 New York time has run
by the look.

An event's exit session is its held day +h: the h-th session actually held after day 0, counted over the sessions
held through ``matured_through`` (owner ruling 1, 2026-12-17). It is never the logged ``exit_date``, which is the
plan at D. :func:`look_events` picks the cell's events from the log by that one clock, whatever their class, each
dated from its own day 0. So an input-excluded event enters the look (and rule 9's denominator) in the look where
its outcome would have been read (owner ruling 2).

:func:`cell` refuses an event whose held exit is later than ``matured_through``. It needs an
:class:`~evals.e2v3.d1_outcome.Outcome` for every read event, computed to that same held exit. This module computes,
over them:

* **Net excess return** of a resolved read event: ``side * (stock - sector ETF) - 2 * cost``, cost 10 bp per side.
  SPY-relative is computed the same way and reported alongside. Costs are 25 bp per side in the sensitivity. The
  reversal mirror (§5.1's control for the direction variant) uses ``-side`` and is reported, never judged.
* **The statistic**: the mean over the resolved top-quintile events (quintile 5) minus the mean over all resolved
  read events (declare-all). Every event pays the same cost, so the cost cancels in the statistic; it does not
  cancel in the top quintile's own mean, which the economic threshold reads.
* **Bootstrap**: two-way cluster ("pigeonhole") bootstrap by event week and issuer. Each replicate draws the cell's
  W event weeks with replacement and, independently, its I issuers with replacement; an event's weight is the
  number of times its week was drawn times the number of times its issuer was drawn; the replicate statistic is
  the weighted top-quintile mean minus the weighted declare-all mean. B 10 000, e2-v1's splitmix64 stream started
  at seed 20261107 (``rules.json`` says the draw order). The one-sided 0.9875 lower bound is the order statistic
  ``floor(0.0125 * (B - 1))`` of the sorted replicates. A replicate whose draw gives the top quintile no weight has
  no statistic and sorts lowest, so it can only lower the bound; their count is reported.
* **Checks** (§5.3, §10.9 rules 6, 7 and 9): at least 200 resolved top-quintile events and 60 distinct event weeks
  among them; input exclusions (``EXCLUDED`` decisions) at most 10 % of eligible events (read plus input-excluded);
  outcome exclusions (``UNAVAILABLE`` read events, every cause, reported by cause; owner ruling 3) at most 10 % of
  read events; the statistic above 0 with its lower bound above 0; the top quintile's mean net excess at least
  0.5 % at +5 or 1 % at +20.

It reports the checks and does not give a verdict: the cell's look, its trigger and the family's §5.4 verdict are
the contract's, taken outside E2. The issuer is the decision's ``issuer_cik``; within a cell, one security (its
permanent id) must always carry the same issuer, or the cell is refused, so a writer cannot split one company's
cluster unseen.

§5.1's other controls (the ±60-session placebo and the shuffled-relationship control) are absent from this version.
That is a known gap (owner ruling 4): they come as a separate rule, ``d1.controls.v1``, registered before W₀. Every
result names them under ``known_gaps``, from ``rules.json``.
"""

from __future__ import annotations

import json
import math
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import numpy as np

from evals.e2 import scoring as _v1
from evals.e2v3 import RULE_ID, STREAM, VERSION
from evals.e2v3.d1_outcome import RESOLVED, UNAVAILABLE, Outcome
from evals.e2v3.d1_stream import (
    EXCLUDED,
    NOT_ELIGIBLE,
    OUTSIDE_BELOW_FLOOR,
    OUTSIDE_NOT_LISTED,
    READ,
    Decision,
)

PACKAGE = Path(__file__).resolve().parent
BP = Decimal("0.0001")
#: Bound on replicates x events held at once (memory only; the draws do not depend on it).
CHUNK_CELLS = 2_000_000


def rules() -> dict:
    return json.loads((PACKAGE / "rules.json").read_text(encoding="utf-8"))


def rule() -> dict:
    return rules()["rules"][RULE_ID]


def event_week(day0: date) -> date:
    """The Monday of the Monday-to-Sunday week containing day 0 (rule 6)."""
    return day0 - timedelta(days=day0.weekday())


def net_excess(side: int, stock: Decimal, benchmark: Decimal, cost_bp_per_side: int) -> Decimal:
    return side * (stock - benchmark) - 2 * cost_bp_per_side * BP


def bootstrap_lower_bound(values: Sequence[float], top: Sequence[bool], weeks: Sequence[int], issuers: Sequence[int],
                          *, n_weeks: int, n_issuers: int, n_boot: int, seed: int, level: Decimal) -> dict:
    """Two-way cluster bootstrap of (weighted top mean - weighted mean); ``weeks``/``issuers`` are 0-based ids."""
    x = np.asarray(values, dtype=float)
    is_top = np.asarray(top, dtype=bool)
    wk = np.asarray(weeks, dtype=np.int64)
    iss = np.asarray(issuers, dtype=np.int64)
    n, width = len(x), n_weeks + n_issuers
    chunk = max(1, min(n_boot, CHUNK_CELLS // max(n, width)))
    stats = []
    for start in range(0, n_boot, chunk):
        rows = min(chunk, n_boot - start)
        draws = _v1.splitmix64(seed, rows * width, offset=start * width).reshape(rows, width)
        pick_w = (draws[:, :n_weeks] % np.uint64(n_weeks)).astype(np.int64)
        pick_i = (draws[:, n_weeks:] % np.uint64(n_issuers)).astype(np.int64)
        row = np.repeat(np.arange(rows), n_weeks)
        count_w = np.zeros((rows, n_weeks))
        np.add.at(count_w, (row, pick_w.ravel()), 1.0)
        row = np.repeat(np.arange(rows), n_issuers)
        count_i = np.zeros((rows, n_issuers))
        np.add.at(count_i, (row, pick_i.ravel()), 1.0)
        weight = count_w[:, wk] * count_i[:, iss]
        w_all, w_top = weight.sum(axis=1), weight[:, is_top].sum(axis=1)
        with np.errstate(invalid="ignore", divide="ignore"):
            stat = (weight[:, is_top] @ x[is_top]) / w_top - (weight @ x) / w_all
        stats.append(np.where(w_top > 0, stat, -np.inf))
    ordered = np.sort(np.concatenate(stats))
    q = (Decimal(1) - level) * (n_boot - 1)
    lb = float(ordered[math.floor(q)])
    return {"lower_bound": lb if math.isfinite(lb) else None,
            "undefined_replicates": int(np.count_nonzero(~np.isfinite(ordered)))}


def _mean(values: Sequence[Decimal]) -> float | None:
    return float(sum(values) / len(values)) if values else None


def _held_through(held: Sequence[date], matured_through: date) -> list[date]:
    if list(held) != sorted(set(held)):
        raise ValueError("held sessions must be an ascending list of distinct dates")
    if matured_through not in held:
        raise ValueError("matured_through must be a session actually held")
    return [day for day in held if day <= matured_through]


def held_exit(decision: Decision, held_through: Sequence[date]) -> date | None:
    """The event's held day +h among ``held_through`` (owner ruling 1), or ``None`` if it is not reached yet.

    Day 0 is always a regular session (§5.1): one on or before the last held session must be among them, or the
    calendar would shift the exit unseen, and ``ValueError`` is raised."""
    if not held_through or decision.day0 > held_through[-1]:
        return None
    if decision.day0 not in held_through:
        raise ValueError(f"{decision.prediction_id}: day 0 is not a held session (the calendar starts late or skips it)")
    span = [day for day in held_through if day > decision.day0][:decision.horizon]
    return span[-1] if len(span) == decision.horizon else None


def look_events(decisions: Sequence[Decision], family: str, horizon: int, matured_through: date,
                held: Sequence[date]) -> list[Decision]:
    """The cell's events a look reads, every class: those whose held day +h (``held``, the sessions actually held)
    is on or before ``matured_through`` (rule 7; owner rulings 1 and 2)."""
    through = _held_through(held, matured_through)
    return [d for d in decisions if d.cell == (family, horizon) and held_exit(d, through) is not None]


def cell(decisions: Sequence[Decision], outcomes: Mapping[str, Outcome], *, matured_through: date,
         held: Sequence[date]) -> dict:
    """The rule's result for one cell's look: counts, means, the bootstrap bound and the checks.

    ``held`` is the sessions actually held (the calendar at the look) through at least ``matured_through``."""
    spec = rule()
    cells = {d.cell for d in decisions}
    if len(cells) != 1:
        raise ValueError(f"one cell's decisions only, got {sorted(cells)}")
    ((family, horizon),) = cells
    if len({d.prediction_id for d in decisions}) != len(decisions):
        raise ValueError("a prediction id appears twice")
    through = _held_through(held, matured_through)
    exits = {d.prediction_id: held_exit(d, through) for d in decisions}
    if any(e is None for e in exits.values()):
        raise ValueError("an event's held exit session is after matured_through: it is not in this look (rule 7)")
    issuer_of: dict[str, str] = {}
    for d in decisions:
        if d.cls == READ and issuer_of.setdefault(d.perma, d.issuer_cik) != d.issuer_cik:
            raise ValueError(f"security {d.perma} carries two issuers in one cell: one company, one cluster")
    ids = {d.prediction_id for d in decisions if d.cls == READ}
    if set(outcomes) - ids:
        raise ValueError("an outcome names no read decision of this cell")
    if ids - set(outcomes):
        raise ValueError("a read decision has no outcome: a pending horizon is not in a look (rule 7)")
    if any(outcomes[i].exit_session != exits[i] for i in ids):
        raise ValueError("an outcome was not computed to its event's held exit session (owner ruling 1)")
    cost, stress = int(spec["cost_bp_per_side"]), int(spec["sensitivity_cost_bp_per_side"])
    top_q = int(spec["top_quintile"])
    boot = spec["bootstrap"]

    counts = Counter(d.cls for d in decisions)
    kinds = Counter(d.exclusion_kind for d in decisions if d.cls == EXCLUDED)
    resolved = [d for d in decisions if d.cls == READ and outcomes[d.prediction_id].state == RESOLVED]
    unavailable = Counter(outcomes[d.prediction_id].cause for d in decisions
                          if d.cls == READ and outcomes[d.prediction_id].state == UNAVAILABLE)
    counted = spec["outcome_exclusions"]["causes_counted_toward_limit"]
    if set(unavailable) - set(counted):
        raise ValueError(f"an outcome exclusion cause is not one of {counted}")
    for d in decisions:
        if d.cls == READ and outcomes[d.prediction_id].state not in (RESOLVED, UNAVAILABLE):
            raise ValueError(f"{d.prediction_id}: outcome state must be {RESOLVED} or {UNAVAILABLE}")

    def nets(c: int, bench: str) -> list[Decimal]:
        return [net_excess(d.side, outcomes[d.prediction_id].stock, getattr(outcomes[d.prediction_id], bench), c)
                for d in resolved]

    is_top = [d.quintile == top_q for d in resolved]
    sector10, sector25, spy10 = nets(cost, "sector_etf"), nets(stress, "sector_etf"), nets(cost, "spy")
    mirror10 = [-(x + 2 * cost * BP) - 2 * cost * BP for x in sector10]

    def means(xs: list[Decimal]) -> dict:
        top = [x for x, t in zip(xs, is_top) if t]
        mt, ma = _mean(top), _mean(xs)
        return {"top_quintile_mean": mt, "declare_all_mean": ma,
                "statistic": float(sum(top) / len(top) - sum(xs) / len(xs)) if top else None}

    week_keys = sorted({event_week(d.day0) for d in resolved})
    issuer_keys = sorted({d.issuer_cik for d in resolved})
    top_weeks = {event_week(d.day0) for d, t in zip(resolved, is_top) if t}
    n_top = sum(is_top)
    level = Decimal(boot["one_sided_level"])
    if n_top:
        w_ix = {k: i for i, k in enumerate(week_keys)}
        i_ix = {k: i for i, k in enumerate(issuer_keys)}
        bound = bootstrap_lower_bound([float(x) for x in sector10], is_top, [w_ix[event_week(d.day0)] for d in resolved],
                                      [i_ix[d.issuer_cik] for d in resolved], n_weeks=len(week_keys),
                                      n_issuers=len(issuer_keys), n_boot=int(boot["n_boot"]), seed=int(boot["seed"]),
                                      level=level)
    else:
        bound = {"lower_bound": None, "undefined_replicates": None}

    read_n, excluded_n = counts[READ], counts[EXCLUDED]
    eligible = read_n + excluded_n
    limit = Decimal(spec["exclusion_limit"])
    main = means(sector10)
    top10 = [x for x, t in zip(sector10, is_top) if t]
    threshold = Decimal(spec["economic_threshold"][str(horizon)])
    floors = spec["floors"]
    caps = sorted(d.median_dollar_volume for d, t in zip(resolved, is_top) if t)
    capacity = (float(Decimal(spec["capacity_share_of_median_dollar_volume"]) * _median(caps)) if caps else None)
    checks = {
        "top_quintile_events_floor": n_top >= int(floors["top_quintile_events"]),
        "top_quintile_event_weeks_floor": len(top_weeks) >= int(floors["top_quintile_event_weeks"]),
        "input_exclusions_within_limit": eligible > 0 and Decimal(excluded_n) <= limit * eligible,
        "outcome_exclusions_within_limit": read_n > 0 and Decimal(sum(unavailable[c] for c in counted))
        <= limit * read_n,
        "statistic_above_zero_with_bound_above_zero": bool(main["statistic"] is not None and main["statistic"] > 0
                                                           and bound["lower_bound"] is not None
                                                           and bound["lower_bound"] > 0),
        "economic_threshold_met": bool(top10 and sum(top10) / len(top10) >= threshold),
    }
    return {
        "e2_version": VERSION, "rule_id": RULE_ID, "stream": STREAM, "family": family, "horizon": horizon,
        "matured_through": matured_through.isoformat(),
        "counts": {"decisions": len(decisions), "read": read_n, "input_excluded": excluded_n,
                   "input_excluded_by_kind": dict(sorted(kinds.items())), "eligible": eligible,
                   "not_eligible_zero_move": counts[NOT_ELIGIBLE], "outside_not_listed": counts[OUTSIDE_NOT_LISTED],
                   "outside_below_floor": counts[OUTSIDE_BELOW_FLOOR], "resolved": len(resolved),
                   "outcome_unavailable_by_cause": dict(sorted(unavailable.items())),
                   "top_quintile_resolved": n_top, "top_quintile_event_weeks": len(top_weeks),
                   "event_weeks": len(week_keys), "issuers": len(issuer_keys),
                   "exit_moved_from_plan": sum(1 for d in decisions if exits[d.prediction_id] != d.exit_date)},
        "net_excess_vs_sector_etf": {**main, "cost_bp_per_side": cost},
        "sensitivity_cost": {**means(sector25), "cost_bp_per_side": stress},
        "net_excess_vs_spy": {**means(spy10), "cost_bp_per_side": cost},
        "reversal_mirror": {**means(mirror10), "cost_bp_per_side": cost, "judged": False},
        "bootstrap": {"method": boot["method"], "clusters": boot["clusters"], "n_boot": int(boot["n_boot"]),
                      "seed": int(boot["seed"]), "one_sided_level": str(level), **bound},
        "economic_threshold": str(threshold),
        "capacity_usd": capacity,
        "checks": checks,
        "known_gaps": spec["known_gaps"],
        "verdict": None,
        "verdict_note": "E2 reports the checks; the look, its trigger and the section 5.4 verdict are the contract's.",
    }


def _median(sorted_values: Sequence[Decimal]) -> Decimal:
    n = len(sorted_values)
    mid = n // 2
    return sorted_values[mid] if n % 2 else (sorted_values[mid - 1] + sorted_values[mid]) / 2


def as_json(result: Mapping[str, Any]) -> str:
    """Canonical JSON (no NaN or infinity), as the e2 ledger writes."""
    return json.dumps(result, sort_keys=True, separators=(",", ":"), allow_nan=False)
