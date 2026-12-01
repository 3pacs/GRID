#!/usr/bin/env python3
"""Give active Oracle models without feature families real ones, or retire them. Dry-run by default.

Production on 2026-12-01: 303 of the 305 active models were made by the evolver
with ``signal_families = []``. Each one's families are derived from its signal
sources (``oracle.model_families.derive_families``: what each source measures,
kept only where the engine can read directional features now). Rules
(``oracle.roster_repair.plan_backfill``):

* families that cannot vote (fewer than 3 readable signals or none
  directional) -> retire, with the sources that measure nothing listed;
* models that derive the same family set would vote identically whenever they
  read families, which the evolver refuses as functional clones -> the one
  with the most scored predictions keeps the set, the rest retire; a set that
  an active model with families already has is not given again.

In registry mode a model reads its families only when its sources reach no
registry row; the dry-run prints that per model (``families_shadowed_by``).

Usage, in order (after scripts/oracle_reactivate_hand_built_models.py, so the
hand-built models' family sets count as taken):

    python scripts/oracle_backfill_model_families.py            # plan + digest, writes nothing
    python scripts/oracle_backfill_model_families.py --apply-families --plan-sha <digest>
    python scripts/oracle_backfill_model_families.py --apply-retire --plan-sha <digest>

Both apply flags may be given together. Each run re-plans and refuses unless
the digest matches. Every write is one transaction with an audit row
(``oracle_iterations.notes = 'operator:roster_repair:backfill:...'``) holding
each model's previous families.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from oracle import roster_repair as rr  # noqa: E402
from oracle.model_families import family_reach  # noqa: E402


def build_plan(engine):
    with engine.connect() as conn:
        models = rr.load_models(conn)
        registry = rr.registry_reach(conn)
        scored = rr.scored_counts(conn)
    reach = family_reach(engine)
    taken = [tuple(sorted(rr.parse_list(m.get("signal_families")))) for m in models
             if m.get("active") is True and rr.parse_list(m.get("signal_families"))]
    return rr.plan_backfill(models, reach, registry, scored, taken_signatures=taken)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--apply-families", action="store_true", help="write the derived families")
    ap.add_argument("--apply-retire", action="store_true", help="set the models to retire inactive")
    ap.add_argument("--plan-sha", help="the digest the dry run printed")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--limit", type=int, default=40, help="rows of each action to print (text mode)")
    args = ap.parse_args(argv)

    from db import get_engine

    engine = get_engine()
    plans = build_plan(engine)
    digest = rr.plan_digest(plans)
    if args.json:
        print(json.dumps({"plan": [p.to_dict() for p in plans], "summary": rr.summarize(plans),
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
              f"\nplan_sha: {digest}")
    actions = ({"set_families"} if args.apply_families else set()) | ({"retire"} if args.apply_retire else set())
    if not actions:
        print("\ndry run: nothing written.", file=sys.stderr)
        return 0
    if args.plan_sha != digest:
        print("refused: --plan-sha does not match this plan (run the dry run again and review it).", file=sys.stderr)
        return 2
    try:
        with engine.begin() as conn:
            done = rr.apply_plans(conn, plans, kind="backfill", actions=actions)
    except rr.PlanDrift as exc:
        print(f"refused, nothing written: {exc}", file=sys.stderr)
        return 3
    print(f"applied: {done}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
