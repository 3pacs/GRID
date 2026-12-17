"""E2 v3 command line (a proposal: nothing here runs a scoreboard).

    python -m evals.e2v3 verify                            # v3 manifest + the e2-v1 it builds on (exit 1 on mismatch)
    python -m evals.e2v3 manifest --write --version e2-vN  # maintainers: a new version

There is no ``run``: e2-v3 writes no ledger and reads no log. The live scoreboard stays
``python -m evals.e2 run`` (e2-v1).
"""

from __future__ import annotations

import argparse
import json
import sys


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m evals.e2v3", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("verify", help="check every pinned file against MANIFEST.sha256 (and e2-v1's)")
    man_p = sub.add_parser("manifest", help="(maintainers) regenerate MANIFEST.sha256 for a NEW version")
    man_p.add_argument("--write", action="store_true", required=True)
    man_p.add_argument("--version", required=True)
    args = parser.parse_args(argv)

    from evals.e2v3 import STATUS, VERSION, d1_rule, manifest

    if args.command == "manifest":
        if args.version != VERSION:
            print(f"refused: evals.e2v3.VERSION is {VERSION!r}; bump it (and rules.json) to {args.version!r} first",
                  file=sys.stderr)
            return 2
        manifest.write(args.version)
        print(json.dumps(manifest.verify(), sort_keys=True))
        return 0
    try:
        out = manifest.verify()
        out["builds_on"] = manifest.verify_builds_on()
    except manifest.ManifestError as exc:
        print(f"E2 v3 verify FAILED: {exc}", file=sys.stderr)
        return 1
    rules = d1_rule.rules()
    if rules.get("version") != VERSION:
        print(f"E2 v3 verify FAILED: rules.json is {rules.get('version')!r}, not {VERSION!r}", file=sys.stderr)
        return 1
    out["status"] = STATUS
    out["approved_by"] = rules.get("approved_by")
    print(json.dumps(out, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
