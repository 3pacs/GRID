#!/usr/bin/env python3
"""Preview additive family repairs for active evolver models. Never retires models.

Use --max-changes N to select a maximum write count. Inspect --json (including
every selected row and its before-image). To apply that exact plan, repeat
the cap with --apply-families --plan-sha DIGEST. A registry-backed model may
not read its fallback families; this is not proof of a directional vote.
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
    return rr.plan_backfill(models, reach, registry, scored)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--apply-families", action="store_true", help="write the derived families")
    ap.add_argument("--apply-retire", action="store_true", help="set the models to retire inactive")
    ap.add_argument("--plan-sha", help="the digest the dry run printed")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--limit", type=int, default=40, help="rows of each action to print (text mode)")
    ap.add_argument("--max-changes", type=int, default=1, help="maximum reviewed writes (default: 1); use the same cap for preview and apply")
    args = ap.parse_args(argv)
    if args.max_changes < 0:
        ap.error("--max-changes must be nonnegative")

    if args.apply_retire:
        ap.error("automatic retirement is disabled; no equivalence or completeness proof")

    from db import get_engine

    engine = get_engine()
    plans = build_plan(engine)
    kind, actions = "backfill", {"set_families"}
    digest = rr.plan_digest(plans, kind=kind, actions=actions, max_changes=args.max_changes)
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
    if not args.apply_families:
        print("\ndry run: nothing written.", file=sys.stderr)
        return 0
    if args.plan_sha != digest:
        print("refused: --plan-sha does not match this plan (run the dry run again and review it).", file=sys.stderr)
        return 2
    try:
        with engine.begin() as conn:
            done = rr.apply_plans(conn, plans, kind=kind, actions=actions, max_changes=args.max_changes, approved_digest=args.plan_sha)
    except rr.PlanDrift as exc:
        print(f"refused, nothing written: {exc}", file=sys.stderr)
        return 3
    print(f"applied: {done}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
