"""D0 manifest checker (#1129, #1142): labels, the contract body pin and admission.

:func:`validate` is the single entry point. It checks the status labels, the owner-signed
contract body pin (:func:`contract_pin_errors`), the frozen per-hypothesis admission spec
(``d0_admission.FROZEN_SPEC``: its pin, and that the manifest's floors, levels, windows,
required inputs and blocking gaps have not drifted from it), and every ``ADMITTED`` label
through the authenticated verifier in ``analysis/d0_admission.py`` (gap G14). That verifier is
fail-closed: nothing is admitted until the reviewer has accepted it, and until the
reviewer and the operator have signed with keys registered in ``allowed_signers``.

The D0 research contract (``docs/research/d0-research-contract-v0.md`` §8) lets an
input carry ``ADMITTED`` only when all of these hold:
- the contract is signed and its body hash pinned;
- the reviewer has signed the manifest;
- the input has measured missingness;
- it has a first-availability receipt;
- its durable-visibility clock is not ``UNPROVEN``, where that clock applies;
- it has a file or query receipt.

For an input retrieved after the fact, clock 4 is a status line on the input, not a gap (owner ruling
2026-12-11 on #1129; :func:`clock4_status_line_errors`). The status line qualifies nothing.

Until the reviewer signs the manifest and the verifier exists, nothing may be
``ADMITTED``. An input label is never a hypothesis admission.

The contract body (LF bytes strictly between the ``D0-CONTRACT-BODY`` markers) was
signed by the research owner on 2026-11-14 and is pinned in
:data:`D0_CONTRACT_BODY_SHA256`, as ``analysis/gex_intraday_prereg.py`` pins its body.
Any body edit fails :func:`contract_pin_errors`. This module only reads the contract
and the manifest JSON. It never reads the database, a provider or an outcome.
"""

from __future__ import annotations

import argparse
from datetime import date
import hashlib
import json
import re
from pathlib import Path
import sys
from typing import Any

REPO = Path(__file__).resolve().parents[1]
MANIFEST_PATH = Path("docs/research/d0-coverage-manifest-v0.json")
CONTRACT_PATH = Path("docs/research/d0-research-contract-v0.md")
BODY_START = "<!-- D0-CONTRACT-BODY-BEGIN -->"
BODY_END = "<!-- D0-CONTRACT-BODY-END -->"

#: sha256 of the owner-signed contract body (revision 10, signed 2026-12-13). Any edit to the
#: body is a new contract version and needs a new pin; it is never edited to match a changed body.
D0_CONTRACT_BODY_SHA256 = "abf712c4c18ce6bfe3a3c562d9b9118d82f1aed06b5ba257d0f355c845f7c5dc"

_SHA256_RE = re.compile(r"[0-9a-f]{64}")
_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")


def _real_date(value: Any) -> bool:
    if not (isinstance(value, str) and _DATE_RE.fullmatch(value)):
        return False
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True


class ContractError(ValueError):
    """The contract file has no single, ordered pair of body markers."""


def contract_body(text: str) -> str:
    """The text strictly between the body markers, after CRLF → LF."""
    text = text.replace("\r\n", "\n")
    if text.count(BODY_START) != 1 or text.count(BODY_END) != 1:
        raise ContractError("contract needs exactly one body start and one body end marker")
    start, end = text.index(BODY_START) + len(BODY_START), text.index(BODY_END)
    if end <= start:
        raise ContractError("contract body markers are out of order")
    return text[start:end]


def body_sha256(body: str) -> str:
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


def contract_pin_errors(manifest: dict[str, Any], repo_root: Path = REPO,
                        pinned: str = D0_CONTRACT_BODY_SHA256) -> list[str]:
    """Why the committed contract body or the manifest's signature fields disagree with the pin."""
    errs: list[str] = []
    try:
        actual = body_sha256(contract_body((Path(repo_root) / CONTRACT_PATH).read_text(encoding="utf-8")))
    except (OSError, ContractError) as exc:
        return [f"contract body unreadable: {exc}"]
    if actual != pinned:
        errs.append(f"contract body sha256 {actual} != pinned {pinned} (a body edit is a new version)")
    owner = manifest.get("research_owner")
    owner = owner if isinstance(owner, dict) else {}  # a non-mapping owner has not signed
    if owner.get("signed") is True:
        if manifest.get("contract_body_sha256") != pinned:
            errs.append("manifest contract_body_sha256 does not equal the pinned body hash")
        if not _real_date(manifest.get("signed_at")):
            errs.append("manifest signed_at is not a real YYYY-MM-DD date")
    elif manifest.get("contract_body_sha256") is not None or manifest.get("signed_at") is not None:
        errs.append("manifest carries a body hash or signed_at but research_owner.signed is not true")
    h = manifest.get("contract_body_sha256")
    if h is not None and not (isinstance(h, str) and _SHA256_RE.fullmatch(h)):
        errs.append("manifest contract_body_sha256 is not a lowercase sha256 hex digest")
    return errs


#: Owner ruling of 2026-12-11 on #1129 ("make clock 4 a status line"; G13 design section 8.1, option B):
#: for an input retrieved after the fact, clock 4 is reported as a status line on the input itself. It is
#: not a gap, it never enters ``gaps`` or a hypothesis's ``blocking_gaps``, and it is not one of G13's open
#: items. A status line qualifies nothing: the clock stays ``applicable``, so the input still cannot be
#: ADMITTED (``d0_admission.input_errors``).
CLOCK4_AFTER_THE_FACT_INPUTS = ("sec.edgar.8k_acceptance", "tiingo.eod_incl_delisted",
                                "universe.liquid_us_equity_pit")
CLOCK4_STATUS_PREFIX = "clock 4: no receipt shows"
_UNMEASURED_RE = re.compile(r"\bun-?measured\b|\bnot measured\b", re.I)
_AFTER_THE_FACT_RE = re.compile(r"after[- ]the[- ]fact|retrieved after", re.I)


def _clock4_blocks(manifest: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    """``(input id, durable-visibility block)`` per well-formed input entry, in manifest order.

    Entries without a string id, a ``clocks`` mapping or a ``durable_visibility`` mapping are skipped:
    ``d0_admission.structure_errors`` and ``identity_errors`` refuse those. Nothing here raises.
    """
    out: list[tuple[str, dict[str, Any]]] = []
    inputs = manifest.get("inputs") if isinstance(manifest, dict) else None
    for inp in inputs if isinstance(inputs, list) else []:
        if not (isinstance(inp, dict) and isinstance(inp.get("id"), str)):
            continue
        clocks = inp.get("clocks")
        vis = clocks.get("durable_visibility") if isinstance(clocks, dict) else None
        out.append((inp["id"], vis if isinstance(vis, dict) else {}))
    return out


def clock4_status_lines(manifest: dict[str, Any]) -> dict[str, Any]:
    """``{input id: status line}`` for every input whose durable-visibility block carries one."""
    return {iid: vis["status_line"] for iid, vis in _clock4_blocks(manifest) if "status_line" in vis}


def clock4_status_line_errors(manifest: dict[str, Any]) -> list[str]:
    """Why the manifest does not report after-the-fact clock 4 as the owner ruled (a status line, not a gap).

    Each input entry is checked on its own, so a duplicate entry is checked too. Never raises.
    """
    errs: list[str] = []
    for iid, vis in _clock4_blocks(manifest):
        if "status_line" not in vis:
            if iid in CLOCK4_AFTER_THE_FACT_INPUTS:
                errs.append(f"{iid}: retrieved after the fact, so clock 4 needs a status line "
                            "(owner ruling 2026-12-11)")
            continue
        line = vis["status_line"]
        if not (isinstance(line, str) and line.startswith(CLOCK4_STATUS_PREFIX + " ")
                and line[len(CLOCK4_STATUS_PREFIX):].strip()):
            errs.append(f"{iid}: clock-4 status line must begin {CLOCK4_STATUS_PREFIX!r} and say what it shows")
        elif _UNMEASURED_RE.search(line):
            errs.append(f"{iid}: clock-4 status line says what no receipt shows, never 'unmeasured'")
        if vis.get("state") != "applicable":
            errs.append(f"{iid}: a clock-4 status line only accompanies an applicable, unqualified clock")
    gaps = manifest.get("gaps") if isinstance(manifest, dict) else None
    for gap in gaps if isinstance(gaps, list) else []:
        if isinstance(gap, dict) and _AFTER_THE_FACT_RE.search(str(gap.get("text") or "")):
            errs.append(f"gap {gap.get('id')}: clock 4 for inputs retrieved after the fact is a status line, "
                        "not a gap (owner ruling 2026-12-11)")
    return errs


def validate(manifest: dict[str, Any], repo_root: Path = REPO) -> list[str]:
    """Every reason the manifest is not acceptable as committed (empty list = acceptable)."""
    from analysis import d0_admission  # imported here: d0_admission imports this module

    errs: list[str] = []
    allowed = set(manifest.get("admission_status_values") or [])
    if "CANDIDATE_UNREVIEWED" not in allowed:
        errs.append("admission_status_values must include CANDIDATE_UNREVIEWED")
    for inp in manifest.get("inputs") or []:
        status = inp.get("admission_status")
        if status not in allowed:
            errs.append(f"{inp.get('id')}: admission_status {status!r} not in admission_status_values")
    errs += contract_pin_errors(manifest, repo_root=repo_root)
    errs += clock4_status_line_errors(manifest)
    errs += d0_admission.frozen_spec_errors()
    errs += d0_admission.frozen_drift_errors(manifest)
    errs += d0_admission.admission_errors(manifest, repo_root=repo_root)
    errs += d0_admission.recorded_closure_errors(manifest, repo_root=repo_root)
    return errs


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--manifest", type=Path, default=REPO / MANIFEST_PATH)
    args = ap.parse_args(argv)
    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    errs = validate(manifest)
    for e in errs:
        print(e)
    print("OK" if not errs else f"{len(errs)} error(s)")
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main())
