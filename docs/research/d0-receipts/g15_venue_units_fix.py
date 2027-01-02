"""What the venue reader's units fix changed (GRID#1129, the second review of #1674). Filings only.

The second review of #1674 hand-read the G3 refusal receipt's sample of members refused as not listed (2012-2018)
and found nearly all of them listed. Traced on the pinned evidence (sha256 33f0ee85...), two reader defects:

* equity titles read as another class: a partnership's "Common Units representing limited partner interests", a
  trust's "Shares (or Units) of Beneficial Interest", an LLC's "Shares representing limited liability company
  interests", a Swiss or Cayman company's bare "Shares", "Capital Stock";
* the rest of an exchange's name ("LLC", ", Inc.") read as a row of its own, so a table laid out by column was not
  seen as one (FHN: "Common Capital Stock" and preferred depositary shares, then "New York Stock Exchange, Inc." twice).

This script compares the evidence before and after the fix, document by document and event by event. It reads two
``venue_evidence.jsonl.gz`` files (each written by ``g15_venue_receipt.py`` from the same raw documents), G2's
``acceptance_8k.jsonl`` (sha256 checked, through ``analysis.d1_universe.load_events``), the pinned session calendar,
the G3 refusal receipts' development audit samples (accessions and tickers, committed), and the raw documents of the
validation draw (each document's 12(b) table is printed for the hand check). No price, volume, universe membership or
outcome. Holdout events are counted by status only, as ``g15_venue.result.json`` counts them.

The validation draw: seed ``VALIDATION_SEED``, up to ``PER_GROUP`` changed documents per (form, kind of change),
excluding the documents of the audit draw (``g15_venue_units_audit.handcheck.json``, drawn with seed 20261222 from the
first fix's evidence, which found two more defects, fixed before this draw). The parser was frozen for this draw.

Usage, from the repository root:
    python -B docs/research/d0-receipts/g15_venue_units_fix.py OLD_EVIDENCE NEW_EVIDENCE ACCEPTANCE_8K.jsonl RAW_DIR \\
        > g15_venue_units_fix.result.json
"""

from __future__ import annotations

import collections
import gzip
import hashlib
import json
import random
import re
import sys
from datetime import datetime, time
from pathlib import Path

sys.path.insert(0, str(Path.cwd()))
from analysis import d1_listing_venue as V  # noqa: E402
from analysis import d1_universe as U  # noqa: E402

G2_ACCEPTANCE_SHA256 = "c43ba7d55b57a7943decc8cb61052eeab95f12cd7a7d06d5a1a628a4c47c9cd3"
OLD_EVIDENCE_SHA256 = "33f0ee858fee94c808e9cb9a82f3fd371fa46251fe839755b7e6922f69706066"  # #1672's, the G3 runs' pin
REQUEST_CLOSES = 61
VALIDATION_SEED, PER_GROUP = 20261223, 4
AUDIT = Path("docs/research/d0-receipts/g15_venue_units_audit.handcheck.json")
G3_RESULTS = ("docs/research/d0-receipts/g3_refusals.result.json", "docs/research/d0-receipts/g3_refusals_run2.result.json")


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def load(path: Path) -> dict[int, list[V.Evidence]]:
    with gzip.open(path, "rt") as fh:
        return {int(o["cik"]): [V.evidence_from_json(x) for x in o["evidence"]] for o in map(json.loads, fh)}


def reading(ev: V.Evidence) -> str:
    return f"{ev.kind} {'/'.join(sorted(ev.exchanges)) or '-'} {ev.reason}".strip()


def change_kind(old: str, new: str) -> str:
    o, n = old.split(), new.split()
    if n[0] in ("REG", "REM") or (n[0] == "COVER" and n[1] != "-"):
        return "exchange set changed" if o[0] == n[0] and o[1] != "-" else "now listed/removed"
    if "OTC venue only" in new:
        return "now OTC only"
    return "now break/none/other"


def table_of(raw: Path, form: str) -> str:
    t = V.to_text(gzip.decompress(raw.read_bytes()))
    if form.startswith("10-K"):
        s = V._annual_segment(t)
    elif form == "8-K":
        s = V._table(t, V._COVER_HEAD, V._COVER_END)
    elif form.startswith("8-A"):
        s = V._table(t, V._8A_HEAD, V._8A_END) or V._table(t, V._8A_HEAD_BARE, V._8A_END)
    else:
        m = re.search(r"<descriptionClassSecurity>(.*?)</descriptionClassSecurity>", t, re.S) or re.search(
            r"(.{0,250}\(\s*description\s+of\s+class)", t, re.I | re.S)
        s = V.to_text(m.group(1)) if m else ""
    return (s or "")[:500]


def main(old_path: Path, new_path: Path, acceptance: Path, raw_dir: Path) -> dict:
    if _sha(acceptance) != G2_ACCEPTANCE_SHA256:
        raise SystemExit("acceptance_8k.jsonl is not the registered G2 file")
    if _sha(old_path) != OLD_EVIDENCE_SHA256:
        raise SystemExit("the old evidence is not #1672's venue_evidence.jsonl.gz")
    old, new = load(old_path), load(new_path)
    docs: collections.Counter = collections.Counter()
    changed = []
    for cik in sorted(set(old) | set(new)):
        a = {(e.accession, e.form): e for e in old.get(cik, [])}
        b = {(e.accession, e.form): e for e in new.get(cik, [])}
        if a.keys() != b.keys():
            raise SystemExit(f"CIK {cik}: the two evidence files do not read the same filings")
        for k in sorted(a):
            if reading(a[k]) != reading(b[k]):
                docs[(k[1].split("/")[0], reading(a[k]), reading(b[k]))] += 1
                changed.append({"cik": cik, "accession": k[0], "form": k[1], "old": reading(a[k]), "new": reading(b[k])})
    events, skipped = U.load_events(acceptance)
    cal = U.Calendar()
    moves: collections.Counter = collections.Counter()
    proof: collections.Counter = collections.Counter()
    want = {}
    for f in G3_RESULTS:
        for v in json.loads(Path(f).read_text())["audit_development_only"]["samples"].values():
            want.update({s["accession"]: s for s in v if s["reason"].startswith("VENUE_")})
    g3 = []
    for e in events:
        i = cal.session_before(e.acceptance)
        w = datetime.combine(datetime.strptime(cal.days[i + 1 - REQUEST_CLOSES], "%Y-%m-%d").date(), time(0), tzinfo=U.ET)
        so = [V.venue_status(old.get(c, []), w, e.acceptance).status for c in e.ciks]
        sn = [V.venue_status(new.get(c, []), w, e.acceptance).status for c in e.ciks]
        if len(e.ciks) == 1:
            moves[(e.window, e.family, so[0], sn[0])] += 1
        po = all(V.proof_not_listed(old.get(c, []), e.acceptance) for c in e.ciks)
        pn = all(V.proof_not_listed(new.get(c, []), e.acceptance) for c in e.ciks)
        if po != pn:
            proof[(e.window, po, pn)] += 1
        if e.accession in want and e.window == "development":
            g3.append({"accession": e.accession, "ticker": want[e.accession]["ticker"],
                       "g3_reason": want[e.accession]["reason"], "status_before": so, "status_after": sn})
    audit = json.loads(AUDIT.read_text())
    exclude = {(d["cik"], d["accession"]) for d in audit["documents"]}
    groups = collections.defaultdict(list)
    for x in changed:
        if (x["cik"], x["accession"]) not in exclude:
            groups[(x["form"].split("/")[0], change_kind(x["old"], x["new"]))].append(x)
    rng = random.Random(VALIDATION_SEED)
    draw = []
    for k in sorted(groups):
        for x in sorted(rng.sample(groups[k], min(PER_GROUP, len(groups[k]))), key=lambda x: (x["cik"], x["accession"])):
            draw.append({**x, "group": " / ".join(k), "table": table_of(raw_dir / f"{x['cik']:010d}" / f"{x['accession']}.gz",
                                                                         x["form"])})
    return {
        "receipt": "g15_venue_units_fix", "rule": V.RULE_VERSION,
        "reads": "two venue_evidence files (EDGAR filings only), G2 acceptance instants, the pinned calendar, the G3 "
                 "receipts' development audit samples, and the drawn documents' 12(b) tables. No price, volume, "
                 "universe or outcome",
        "inputs": {"old_evidence_sha256": OLD_EVIDENCE_SHA256, "new_evidence_sha256": _sha(new_path),
                   "acceptance_8k_sha256": G2_ACCEPTANCE_SHA256, "calendar": cal.version,
                   "audit_draw_sha256": _sha(AUDIT)},
        "documents_changed": sum(docs.values()),
        "documents_changed_by_reading": [{"form": f, "before": a, "after": b, "n": n} for (f, a, b), n in sorted(docs.items())],
        "single_filer_moves": [{"window": w, "family": f, "before": a, "after": b, "n": n}
                               for (w, f, a, b), n in sorted(moves.items()) if a != b],
        "single_filer_unchanged": sum(n for (w, f, a, b), n in moves.items() if a == b),
        "proof_not_listed_changes": [{"window": w, "proven_before": a, "proven_after": b, "n": n}
                                     for (w, a, b), n in sorted(proof.items())],
        "g3_development_venue_samples": sorted(g3, key=lambda s: s["accession"]),
        "validation_draw": {"seed": VALIDATION_SEED, "per_group": PER_GROUP,
                            "excludes": "the documents of the audit draw",
                            "groups": {" / ".join(k): len(v) for k, v in sorted(groups.items())}, "documents": draw},
        "skipped_rows": skipped,
    }


if __name__ == "__main__":
    print(json.dumps(main(*map(Path, sys.argv[1:5])), indent=1, sort_keys=True))
