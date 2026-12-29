"""Is any D0 idea ready to sign? One answer, computed from the committed evidence (#1129).

:func:`analysis.d0_admission.admission_errors` checks only rows already labelled ``ADMITTED``. On a manifest with none
it returns an empty list, which means "nothing is claimed", not "nothing is missing". The daily GRID Focus mail read
readiness from the two registered keys instead, and on 2026-12-22 to 12-25 told the owner to sign an idea that same
night while every idea was far below its sample floor.

This module asks the verifier the right question: if each supported idea were put forward today, what would it refuse,
apart from the two signatures themselves? An idea is READY_TO_SIGN only when nothing else is left. It reads repository
files, changes nothing and admits nothing: the label, the reviewer's ACCEPT and both signatures are still required.

    python -m analysis.d0_readiness              # one line per idea, for a person or a report
    python -m analysis.d0_readiness --refusals   # and every reason
    python -m analysis.d0_readiness --json
"""

from __future__ import annotations

import argparse
import copy
import json
import sys
from datetime import date
from pathlib import Path
from typing import Any

from analysis import d0_admission as A
from analysis import d0_manifest as M

ADMITTED = "ADMITTED"
READY = "READY_TO_SIGN"
NOT_READY = "NOT_READY"


def _put_forward(manifest: dict[str, Any], hid: str, today: date) -> tuple[dict[str, Any], dict[str, Any]]:
    """A copy in which only what signing itself fills in is filled in: the label, the reviewer's result and the dates."""
    trial = copy.deepcopy(manifest)
    hyp = next(h for h in trial["hypotheses"] if h["id"] == hid)
    hyp["status"] = ADMITTED
    hyp["admission"] = {"signed_at": today.isoformat()}
    reviewer = trial.get("reviewer") if isinstance(trial.get("reviewer"), dict) else {}
    trial["reviewer"] = {**reviewer, "signed": True, "signed_at": today.isoformat()}
    trial["reviewer"]["manifest_sha256"] = A.manifest_digest(trial)
    return trial, hyp


def _not_signed_yet(hid: str) -> set[str]:
    """The verifier's two answers that mean only "not signed yet": no signature, or one that does not fit today's statement.

    Everything else it says about signing stays a refusal: no ``ssh-keygen``, one that fails to run, a symlinked path.
    """
    out = set()
    for principal in A.REQUIRED_PRINCIPALS:
        sig = f"signature {hid}.{principal}.sig"
        out |= {f"{hid}: {sig} missing", f"{hid}: {sig} does not verify for {principal!r}"}
    return out


def _signer_refusals(hid: str, root: Path) -> list[str]:
    """A signer list nobody could sign against is a missing prerequisite, not a missing signature."""
    escaped = A.tree_path_errors(root, A.ALLOWED_SIGNERS, "allowed_signers")
    if escaped:  # never read through a symlink, as in the verifier
        return [f"{hid}: {e}" for e in escaped]
    lines, errs = A.parse_signers(root / A.ALLOWED_SIGNERS)
    return errs + [f"principal {p!r} has no key in allowed_signers" for p in A.REQUIRED_PRINCIPALS if not errs and p not in lines]


def _coverage(hyp: dict[str, Any], spec: dict[str, Any], root: Path) -> dict[str, Any]:
    cov = hyp.get("coverage") if isinstance(hyp.get("coverage"), dict) else {}
    body, _errs = A.receipt_json(cov.get("receipt"), root, "coverage receipt")
    return {"measured_n": cov.get("measured_n"), "floor": spec["n_floor"], "unit": spec["coverage_unit"],
            "measured_at": (body or {}).get("measured_at")}


def readiness(manifest: Any, repo_root: Path = M.REPO, today: date | None = None) -> dict[str, Any]:
    """``{"ready": [ids], "manifest_errors": [...], "ideas": {id: {state, refusals, coverage, status}}}``."""
    root, today = Path(repo_root), today or A._today()
    broken = A.structure_errors(manifest) or A.identity_errors(manifest)
    out: dict[str, Any] = {"schema": "d0-readiness/1", "as_of": today.isoformat(), "ready": [], "manifest_errors": broken, "ideas": {}}
    rows = {} if broken else {h["id"]: h for h in manifest.get("hypotheses") or []}
    for hid, spec in A.FROZEN_SPEC["hypotheses"].items():
        if hid not in rows:
            why = "the manifest cannot be read" if broken else "not in the manifest"
            out["ideas"][hid] = {"state": NOT_READY, "refusals": [why], "coverage": None, "status": None}
            continue
        row = rows[hid]
        if row.get("status") == ADMITTED and not A.admission_errors(manifest, repo_root=root, today=today):
            state, refusals = ADMITTED, []
        else:
            trial, hyp = _put_forward(manifest, hid, today)
            unsigned = _not_signed_yet(hid)
            found = [e for e in A.hypothesis_errors(hyp, trial, root, today) if e not in unsigned] + _signer_refusals(hid, root)
            refusals = list(dict.fromkeys(found))  # both principals can meet the same problem
            if A.VERIFIER_ACCEPTED is not True:
                refusals.append("the verifier is not accepted")
            state = NOT_READY if refusals else READY
        if state == READY:
            out["ready"].append(hid)
        out["ideas"][hid] = {"state": state, "refusals": refusals, "coverage": _coverage(row, spec, root), "status": row.get("status")}
    return out


def render(r: dict[str, Any], refusals: bool = False) -> str:
    lines = [f"D0 admission readiness, {r['as_of']} (committed evidence only; counts are as of their own dates)",
             f"READY TO SIGN: {', '.join(r['ready']) or 'none'}"]
    lines += [f"MANIFEST ERROR: {e}" for e in r["manifest_errors"]]
    for hid, idea in r["ideas"].items():
        cov = idea["coverage"] or {}
        count = "count not measured" if cov.get("measured_n") is None else (
            f"{cov['measured_n']} of {cov['floor']} {str(cov['unit']).replace('_', ' ')}, measured {cov['measured_at'] or 'at an unknown date'}")
        missing = f"; {len(idea['refusals'])} requirements missing" if idea["refusals"] else ""
        lines.append(f"- {hid}: {idea['state'].replace('_', ' ')}; {count}{missing}")
        if refusals:
            lines += [f"    {e}" for e in idea["refusals"]]
    if not r["ready"]:
        lines.append("Nothing can be signed. The registered keys do not make an idea ready.")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--manifest", type=Path, default=M.REPO / M.MANIFEST_PATH)
    form = ap.add_mutually_exclusive_group()
    form.add_argument("--refusals", action="store_true", help="also list every missing requirement")
    form.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    r = readiness(json.loads(a.manifest.read_text(encoding="utf-8")))
    print(json.dumps(r, indent=1) if a.json else render(r, a.refusals))
    return 1 if r["manifest_errors"] else 0


if __name__ == "__main__":
    sys.exit(main())
