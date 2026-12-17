"""E2 v2 command line.

    python -m evals.e2v2 verify                            # v2 manifest + the e2-v1 it builds on (exit 1 on mismatch)
    python -m evals.e2v2 manifest --write --version e2-vN  # maintainers: a new version

There is no ``run``: e2-v2 writes no ledger. The live scoreboard stays
``python -m evals.e2 run`` (e2-v1, e2-costs-v1).
"""

from __future__ import annotations

import argparse
import json
import sys


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m evals.e2v2", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("verify", help="check every pinned file against MANIFEST.sha256 (and e2-v1's)")
    man_p = sub.add_parser("manifest", help="(maintainers) regenerate MANIFEST.sha256 for a NEW version")
    man_p.add_argument("--write", action="store_true", required=True)
    man_p.add_argument("--version", required=True)
    args = parser.parse_args(argv)

    from evals.e2v2 import COST_MODEL_VERSION, VERSION, manifest, scoring

    if args.command == "manifest":
        if args.version != VERSION:
            print(f"refused: evals.e2v2.VERSION is {VERSION!r}; bump it (and cost_model.json) to {args.version!r} "
                  "first", file=sys.stderr)
            return 2
        manifest.write(args.version)
        print(json.dumps(manifest.verify(), sort_keys=True))
        return 0
    try:
        out = manifest.verify()
        out["builds_on"] = manifest.verify_builds_on()
    except manifest.ManifestError as exc:
        print(f"E2 v2 verify FAILED: {exc}", file=sys.stderr)
        return 1
    cost_version = scoring.load_cost_model().get("version")
    if cost_version != COST_MODEL_VERSION:
        print(f"E2 v2 verify FAILED: cost_model.json is {cost_version!r}, not {COST_MODEL_VERSION!r}", file=sys.stderr)
        return 1
    out["cost_model_version"] = cost_version
    print(json.dumps(out, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
