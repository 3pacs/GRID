"""``d1.controls.v1``: §5.1's placebo and shuffled-relationship controls for one forward D1 cell.

They answer one question about a cell's result: would the same number have appeared without the event, or without
the company the event belongs to? Both use e2-v3's statistic (top quintile minus declare-all, net, against the sector
ETF) over the same look's events. §5.1 names the controls and sets no threshold for them, so nothing here is judged.

* **Placebo, ±60 sessions.** Each read event keeps its side, quintile and sector ETF. Its day 0 moves 60 held
  sessions back or forward, and entry, exit and returns follow from there by e2-v3's code. A +60 event whose shifted
  exit is not matured at the look is counted and never read later. No session before 2026 is read.
* **Shuffled relationship.** The only link a D1 v1 card uses is the 8-K's filer to its security. Within one day 0 the
  links are dealt out again at random: an event keeps its date, side and quintile and takes the excess return of a
  security linked to another event of that day. No further price is read, since those returns cover the same dates.

``rules.json`` fixes every number and states the choices a reviewer should check.
"""

from __future__ import annotations

import json
import math
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import date
from decimal import Decimal
from pathlib import Path

import numpy as np

from evals.e2 import scoring as _v1
from evals.e2v3 import d1_rule as R
from evals.e2v3.d1_outcome import RESOLVED, Outcome
from evals.e2v3.d1_stream import READ, Decision
from evals.e2v4 import CONTROLS_RULE_ID, VERSION

PACKAGE = Path(__file__).resolve().parent
#: Bound on shuffles x events held at once (memory only; the draws do not depend on it).
CHUNK_CELLS = 2_000_000
TIE = 1e-12


def rules() -> dict:
    return json.loads((PACKAGE / "rules.json").read_text(encoding="utf-8"))


def rule() -> dict:
    return rules()["rules"][CONTROLS_RULE_ID]


#: The placebo's shifts, in held sessions, and the earliest session it may read (``rules.json``).
SHIFTS: tuple[int, ...] = tuple(rule()["placebo"]["shifts_sessions"])
EARLIEST = date.fromisoformat(rule()["placebo"]["earliest_session"])


def shifted(decision: Decision, shift: int, held: Sequence[date]) -> Decision | None:
    """The event with its day 0 moved ``shift`` held sessions, or ``None`` when that session is not held yet.

    ``held`` must reach back far enough: a calendar that starts after a shifted day 0, or a day 0 before the
    earliest session this rule may read, is refused rather than skipped."""
    if decision.cls != READ:
        raise ValueError("only a read event has a placebo")
    at = {day: i for i, day in enumerate(held)}
    if decision.day0 not in at:
        raise ValueError(f"{decision.prediction_id}: day 0 is not a held session")
    i = at[decision.day0] + shift
    if i < 0:
        raise ValueError(f"{decision.prediction_id}: the calendar starts after its {shift} placebo day 0")
    if i >= len(held):
        return None
    if held[i] < EARLIEST:
        raise ValueError(f"{decision.prediction_id}: its {shift} placebo would read {held[i]}, a parked session")
    return replace(decision, day0=held[i])


def placebo_events(decisions: Sequence[Decision], shift: int, *, matured_through: date,
                   held: Sequence[date]) -> tuple[list[Decision], int]:
    """One arm's events (day 0 shifted, exit matured at the look) and the count of read events not matured yet."""
    through = [day for day in held if day <= matured_through]
    moved = [shifted(d, shift, held) for d in decisions if d.cls == READ]
    ready = [d for d in moved if d is not None and R.held_exit(d, through) is not None]
    return ready, len(moved) - len(ready)


def _excess(o: Outcome) -> Decimal:
    return o.stock - o.sector_etf


def _statistic(events: Sequence[Decision], outcomes: Mapping[str, Outcome]) -> dict:
    """e2-v3's means, statistic and bootstrap bound over the resolved ``events``."""
    spec = R.rule()
    cost, top_q, boot = int(spec["cost_bp_per_side"]), int(spec["top_quintile"]), spec["bootstrap"]
    done = [d for d in events if outcomes[d.prediction_id].state == RESOLVED]
    nets = [d.side * _excess(outcomes[d.prediction_id]) - 2 * cost * R.BP for d in done]
    top = [d.quintile == top_q for d in done]
    top_nets = [x for x, t in zip(nets, top, strict=True) if t]
    out = {"resolved": len(done), "top_quintile_resolved": len(top_nets),
           "event_weeks": len({R.event_week(d.day0) for d in done}),
           "outcome_unavailable_by_cause": dict(sorted(Counter(
               outcomes[d.prediction_id].cause for d in events
               if outcomes[d.prediction_id].state != RESOLVED).items())),
           "top_quintile_mean": None, "declare_all_mean": float(sum(nets) / len(nets)) if nets else None,
           "statistic": None, "lower_bound": None, "undefined_replicates": None}
    if not top_nets:
        return out
    weeks = {k: i for i, k in enumerate(sorted({R.event_week(d.day0) for d in done}))}
    issuers = {k: i for i, k in enumerate(sorted({d.issuer_cik for d in done}))}
    out["top_quintile_mean"] = float(sum(top_nets) / len(top_nets))
    out["statistic"] = float(sum(top_nets) / len(top_nets) - sum(nets) / len(nets))
    out.update(R.bootstrap_lower_bound(
        [float(x) for x in nets], top, [weeks[R.event_week(d.day0)] for d in done],
        [issuers[d.issuer_cik] for d in done], n_weeks=len(weeks), n_issuers=len(issuers),
        n_boot=int(boot["n_boot"]), seed=int(boot["seed"]), level=Decimal(boot["one_sided_level"])))
    return out


def _overlaps(events: Sequence[Decision], logged: Sequence[Decision], through: Sequence[date]) -> int:
    """How many shifted spans (day 0 to exit) hold the day 0 of another logged event of the same security."""
    days: dict[str, set[tuple[str, date]]] = {}
    for d in logged:
        if d.perma:
            days.setdefault(d.perma, set()).add((d.accession, d.day0))
    return sum(any(acc != d.accession and d.day0 <= day <= R.held_exit(d, through)
                   for acc, day in days.get(d.perma, ())) for d in events)


def placebo(decisions: Sequence[Decision], outcomes: Mapping[str, Outcome], shift: int, *,
            logged: Sequence[Decision], matured_through: date, held: Sequence[date]) -> dict:
    """One placebo arm. ``outcomes`` holds one outcome per arm event, computed from :func:`placebo_events`."""
    events, waiting = placebo_events(decisions, shift, matured_through=matured_through, held=held)
    through = [day for day in held if day <= matured_through]
    if set(outcomes) != {d.prediction_id for d in events}:
        raise ValueError(f"placebo {shift:+d}: the outcomes are not exactly the arm's events")
    for d in events:
        if outcomes[d.prediction_id].exit_session != R.held_exit(d, through):
            raise ValueError(f"placebo {shift:+d}: {d.prediction_id} was not computed to its shifted exit")
    return {"shift_sessions": shift, "judged": False, "read_events": len(events), "not_matured": waiting,
            "spans_with_another_logged_event": _overlaps(events, logged, through),
            **_statistic(events, outcomes)}


def shuffled_relationship(decisions: Sequence[Decision], outcomes: Mapping[str, Outcome]) -> dict:
    """The statistic when each event's link to its security is dealt again among the events of its day 0."""
    spec = rule()["shuffled_relationship"]
    n_shuffles, seed = int(spec["n_shuffles"]), int(spec["seed"])
    top_q = int(R.rule()["top_quintile"])
    done = sorted((d for d in decisions if d.cls == READ and outcomes[d.prediction_id].state == RESOLVED),
                  key=lambda d: (d.day0, d.prediction_id))
    per_day = Counter(d.day0 for d in done)
    out = {"judged": False, "events": len(done), "days": len(per_day),
           "events_alone_on_their_day": sum(1 for n in per_day.values() if n == 1),
           "events_on_days_no_shuffle_can_change": 0, "n_shuffles": n_shuffles, "seed": seed,
           "observed_statistic": None, "shuffled_mean": None, "share_at_or_above": None}
    top = np.array([d.quintile == top_q for d in done], dtype=bool)
    if not top.any():
        return out
    n = len(done)
    side = np.array([float(d.side) for d in done])
    excess = np.array([float(_excess(outcomes[d.prediction_id])) for d in done])
    weight = side * (top / top.sum() - 1.0 / n)  # the cost is the same for every event, so it cancels
    observed = float((weight * excess).sum())
    on_day: dict[date, list[int]] = {}
    for i, d in enumerate(done):
        on_day.setdefault(d.day0, []).append(i)
    out["events_on_days_no_shuffle_can_change"] = sum(
        len(at) for at in on_day.values() if len(set(weight[at])) == 1 or len(set(excess[at])) == 1)
    days = {k: i for i, k in enumerate(sorted(per_day))}
    group = np.array([days[d.day0] for d in done], dtype=np.uint64) << np.uint64(44)
    at_or_above, total, chunk = 0, 0.0, max(1, CHUNK_CELLS // n)
    for start in range(0, n_shuffles, chunk):
        rows = min(chunk, n_shuffles - start)
        draws = _v1.splitmix64(seed, rows * n, offset=start * n).reshape(rows, n)
        # events are already in day order, so sorting (day, draw) deals each day's links among its own events
        dealt = np.argsort(group | (draws >> np.uint64(20)), axis=1, kind="stable")
        stats = (weight * excess[dealt]).sum(axis=1)
        at_or_above += int(np.count_nonzero(stats >= observed - TIE))
        total += math.fsum(stats)
    out.update(observed_statistic=observed, shuffled_mean=total / n_shuffles,
               share_at_or_above=(1 + at_or_above) / (n_shuffles + 1))
    return out


def controls(decisions: Sequence[Decision], outcomes: Mapping[str, Outcome],
             placebo_outcomes: Mapping[int, Mapping[str, Outcome]], *, logged: Sequence[Decision],
             matured_through: date, held: Sequence[date]) -> dict:
    """Both controls for one cell's look. ``decisions`` and ``outcomes`` are exactly what e2-v3's ``cell`` was given;
    ``logged`` is every decision of the log, for the overlap count."""
    if len({d.cell for d in decisions}) != 1:
        raise ValueError("one cell's decisions only")
    if set(placebo_outcomes) != set(SHIFTS):
        raise ValueError(f"placebo outcomes must be given for the shifts {SHIFTS}")
    return {"e2_version": VERSION, "rule_id": CONTROLS_RULE_ID, "judged": False,
            "placebo": {f"{s:+d}": placebo(decisions, placebo_outcomes[s], s, logged=logged,
                                           matured_through=matured_through, held=held) for s in SHIFTS},
            "shuffled_relationship": shuffled_relationship(decisions, outcomes)}
