#!/usr/bin/env python3
"""Reactivate the Oracle's hand-built models that can vote. Dry-run unless --apply.

Anik's decision (2026-12-01): reactivate the hand-built models (``created_by =
'human'``, all inactive on 12-01) whose feature families can produce a vote,
so the forward pass has models that read features while the evolver models are
repaired. Activation is ``oracle_models.active``; the plan and its rules are in
``oracle/roster_repair.py``.

A model is reactivated only when its families give at least 3 readable signals
and one directional one, by the engine's own read (``oracle.model_families``).
In registry mode (``GRID_SIGNAL_REGISTRY=1``) the engine reads a model's
families only when its ``signal_sources`` reach no registry row; the dry-run
prints, per model, how many rows its sources reach now (``families shadowed
by``). ``--clear-sources`` sets a reactivated model's ``signal_sources`` to
``[]`` so it votes on its families, as these models did before the registry.

Usage, in order:

    python scripts/oracle_reactivate_hand_built_models.py --clear-sources --max-writes 9
        # prints the plan and its digest; writes nothing
    python scripts/oracle_reactivate_hand_built_models.py --clear-sources --max-writes 9 \
        --apply --plan-sha <digest>
        # one transaction; refuses if any row differs from the dry run's before-image

The digest binds the whole plan: each hand-built model's before-image
(identity, active flag, families, sources, filters), what it would become, the
action and the cap. ``--apply`` refuses without ``--max-writes`` or over it.

Rollback: ``--deactivate --models a,b --max-writes 2`` (dry run, then the same
with ``--apply --plan-sha``) sets them inactive again; their previous
``signal_sources`` are in the audit row
(``oracle_iterations.notes = 'operator:roster_repair:reactivate:...'``).
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from oracle import roster_repair as rr  # noqa: E402
from oracle.model_families import family_reach  # noqa: E402


def build_plan(engine, *, clear_sources: bool, names: list[str] | None, deactivate: bool):
    with engine.connect() as conn:
        models = rr.load_models(conn)
        registry = rr.registry_reach(conn)
    if names:
        missing = sorted(set(names) - {m["name"] for m in models})
        if missing:
            raise SystemExit(f"unknown model(s): {', '.join(missing)}")
        models = [m for m in models if m["name"] in set(names)]
    if deactivate:
        return rr.plan_deactivation(models, names or [])
    reach = family_reach(engine)
    return rr.plan_reactivation(
        [m for m in models if m.get("created_by") == rr.HAND_BUILT], reach, registry,
        clear_sources=clear_sources)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--clear-sources", action="store_true",
                    help="set reactivated models' signal_sources to [] so the engine reads their families")
    ap.add_argument("--models", help="comma-separated names (default: every hand-built model)")
    ap.add_argument("--deactivate", action="store_true", help="rollback: set the named hand-built models inactive")
    ap.add_argument("--max-writes", type=int, help="cap on models written (required to apply; part of the digest)")
    ap.add_argument("--apply", action="store_true", help="write the plan (needs --plan-sha from the dry-run)")
    ap.add_argument("--plan-sha", help="the digest the dry-run printed")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)
    if args.deactivate and not args.models:
        ap.error("--deactivate needs --models")

    from db import get_engine

    engine = get_engine()
    names = [n.strip() for n in args.models.split(",") if n.strip()] if args.models else None
    plans = build_plan(engine, clear_sources=args.clear_sources, names=names, deactivate=args.deactivate)
    kind = "deactivate" if args.deactivate else "reactivate"
    action = "retire" if args.deactivate else "reactivate"
    caps = {action: args.max_writes}
    digest = rr.plan_digest(plans, kind=kind, actions={action}, caps=caps)
    writes = sum(1 for p in plans if p.action == action)
    if args.json:
        print(json.dumps({"kind": kind, "plan": [p.to_dict() for p in plans], "summary": rr.summarize(plans),
                          "caps": caps, "plan_sha": digest}, indent=2, default=str))
    else:
        for p in plans:
            shadow = p.families_shadowed_by
            print(f"{p.action:10} {p.name:22} families={p.families_before} "
                  f"readable={p.features} directional={p.directional}"
                  + (f" sources {p.sources_before} -> {p.sources_after}" if p.sources_after != p.sources_before else "")
                  + (f" families_shadowed_by={shadow.rows} registry rows ({shadow.directional} directional)"
                     if shadow else "")
                  + f"  [{p.reason}]")
        print(f"\nkind: {kind}\nsummary: {rr.summarize(plans)}"
              f"\nwrites: {writes} {action} (cap {args.max_writes})\nplan_sha: {digest}")
    if args.max_writes is not None and writes > args.max_writes:
        print(f"\nover the cap: {writes} > {args.max_writes}; an apply will refuse.", file=sys.stderr)
    if not args.apply:
        print("\ndry run: nothing written.", file=sys.stderr)
        return 0
    if args.max_writes is None:
        print("refused: --apply needs --max-writes (and a dry run with the same cap).", file=sys.stderr)
        return 2
    if args.plan_sha != digest:
        print("refused: --plan-sha does not match this plan (run the dry run again and review it).", file=sys.stderr)
        return 2
    try:
        with engine.begin() as conn:
            done = rr.apply_plans(conn, plans, kind=kind, actions={action}, caps=caps, plan_sha=digest)
    except (rr.PlanDrift, rr.PlanRefused) as exc:
        print(f"refused, nothing written: {exc}", file=sys.stderr)
        return 3
    print(f"applied: {done}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
