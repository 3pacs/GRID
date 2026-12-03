#!/usr/bin/env python3
"""Give active Oracle models without feature families real ones, or retire them. Dry-run by default.

Production on 2026-12-01: 303 of the 305 active models were made by the evolver
with ``signal_families = []``. Each one's families are derived from its signal
sources (``oracle.model_families.derive_families``: what each source measures,
kept only where the engine can read directional features now). Rules
(``oracle.roster_repair.plan_backfill``):

* derived families can vote -> ``set_families``; if other models have exactly
  the same engine inputs (families, ``signal_sources``, ``signal_filters``),
  one keeps them (a model that already has them, else the most scored) and the
  others retire as clones. Equal family sets alone never retire a model: with
  the registry on, models with different sources vote differently.
* derived families cannot vote -> ``retire`` only when that is structural (the
  sources measure nothing, or every family they map to is fully readable now
  or has no eligible feature). If a family has eligible features that are not
  readable now, or coverage is empty, the model is ``blocked`` and nothing is
  written for it.

In registry mode a model reads its families only when its sources reach no
registry row; the dry-run prints that per model (``families_shadowed_by``).

Usage (after scripts/oracle_reactivate_hand_built_models.py):

    python scripts/oracle_backfill_model_families.py --families --retire \
        --max-set-families N --max-retire M            # plan + digest, writes nothing
    python scripts/oracle_backfill_model_families.py --families --retire \
        --max-set-families N --max-retire M --apply --plan-sha <digest>

``--families`` and ``--retire`` select what is written; a clone is retired
only in the same transaction that gives its keeper the families (or when the
keeper already has them). The digest binds the selection, the caps and every
model's before-image and planned values; each run re-plans and refuses unless
the digest matches. The write locks the rows and refuses on any drift. Every
write is one transaction with an audit row
(``oracle_iterations.notes = 'operator:roster_repair:backfill:...'``) holding
each model's before-image.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from oracle import roster_repair as rr  # noqa: E402
from oracle.model_families import family_coverage  # noqa: E402


def build_plan(engine):
    with engine.connect() as conn:
        models = rr.load_models(conn)
        registry = rr.registry_reach(conn)
        scored = rr.scored_counts(conn)
    coverage = family_coverage(engine)
    return rr.plan_backfill(models, coverage, registry, scored)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--families", action="store_true", help="select: write the derived families")
    ap.add_argument("--retire", action="store_true", help="select: set the models to retire inactive")
    ap.add_argument("--max-set-families", type=int, help="cap on set_families writes (part of the digest)")
    ap.add_argument("--max-retire", type=int, help="cap on retirements (part of the digest)")
    ap.add_argument("--apply", action="store_true", help="write the selection (needs --plan-sha)")
    ap.add_argument("--plan-sha", help="the digest the dry run printed")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--limit", type=int, default=40, help="rows of each action to print (text mode)")
    args = ap.parse_args(argv)

    from db import get_engine

    engine = get_engine()
    plans = build_plan(engine)
    actions = ({"set_families"} if args.families else set()) | ({"retire"} if args.retire else set())
    caps = {"set_families": args.max_set_families, "retire": args.max_retire}
    digest = rr.plan_digest(plans, kind="backfill", actions=actions, caps=caps)
    writes = {a: sum(1 for p in plans if p.action == a) for a in sorted(actions)}
    if args.json:
        print(json.dumps({"kind": "backfill", "plan": [p.to_dict() for p in plans], "summary": rr.summarize(plans),
                          "selected": sorted(actions), "caps": {a: caps[a] for a in sorted(actions)},
                          "plan_sha": digest}, indent=2, default=str))
    else:
        shown: dict[str, int] = {}
        for p in plans:
            shown[p.action] = shown.get(p.action, 0) + 1
            if shown[p.action] > args.limit:
                continue
            shadow = p.families_shadowed_by
            print(f"{p.action:12} {p.name:32} -> {p.families_after} readable={p.features} "
                  f"directional={p.directional} scored={p.extra.get('scored', 0)}"
                  + (f" families_shadowed_by={shadow.rows} rows ({shadow.directional} directional)" if shadow else "")
                  + f"  [{p.reason}]")
        read_now = sum(1 for p in plans if p.action == "set_families" and p.families_shadowed_by is None)
        print(f"\nsummary: {rr.summarize(plans)}"
              f"\nset_families whose families the engine reads now (no registry rows): {read_now}"
              f"\nselected: {sorted(actions) or 'nothing'}; writes: {writes}; "
              f"caps: {{{', '.join(f'{a}: {caps[a]}' for a in sorted(actions))}}}"
              f"\nplan_sha: {digest}")
    for action, count in writes.items():
        if caps[action] is not None and count > caps[action]:
            print(f"\nover the cap: {action} {count} > {caps[action]}; an apply will refuse.", file=sys.stderr)
    if not args.apply:
        print("\ndry run: nothing written.", file=sys.stderr)
        return 0
    if not actions:
        print("refused: --apply needs --families and/or --retire.", file=sys.stderr)
        return 2
    if any(caps[a] is None for a in actions):
        print("refused: every selected action needs its cap (--max-set-families / --max-retire).", file=sys.stderr)
        return 2
    if args.plan_sha != digest:
        print("refused: --plan-sha does not match this plan (run the dry run again and review it).", file=sys.stderr)
        return 2
    try:
        with engine.begin() as conn:
            done = rr.apply_plans(conn, plans, kind="backfill", actions=actions, caps=caps, plan_sha=digest)
    except (rr.PlanDrift, rr.PlanRefused) as exc:
        print(f"refused, nothing written: {exc}", file=sys.stderr)
        return 3
    print(f"applied: {done}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
