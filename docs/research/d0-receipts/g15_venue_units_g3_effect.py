"""What the venue reader's units fix does to the sealed G3 run's development counts (GRID#1129). Filings only.

The sealed G3 refusal run (``g3_refusals_run2.result.json``) read the venue evidence #1672 pinned (sha256
33f0ee85...). Its per-event ``classes.jsonl`` (development window only, sha256 checked) gives each event's class and
reason. For every development event G3 called a member (``READ``, or ``EXCLUDED`` with a ``VENUE_*`` reason) this
script recomputes the venue status from both evidence files over the event's price request (the 61 closes ending at
the session before acceptance), as ``analysis.d1_universe_refusals`` does.

The classes file does not carry the CIKs whose link resolved. A single-filer event has one CIK, so its new class is
exact; the script checks that the old evidence reproduces the sealed class for each of them. A co-registrant event
is read over every filer CIK, before and after, and reported apart: it shows whether the fix moves it, not the
class the measurer would give it.

Kind (b) proofs need an 8-K cover from 2019-05-02, so no development event can change there (the units-fix receipt
counts proof changes by window). Holdout classes are not read.

Usage, from the repository root:
    python -B docs/research/d0-receipts/g15_venue_units_g3_effect.py OLD_EVIDENCE NEW_EVIDENCE ACCEPTANCE_8K.jsonl \\
        CLASSES.jsonl > g15_venue_units_g3_effect.result.json
"""

from __future__ import annotations

import collections
import gzip
import hashlib
import json
import sys
from datetime import datetime, time
from pathlib import Path

sys.path.insert(0, str(Path.cwd()))
from analysis import d1_listing_venue as V  # noqa: E402
from analysis import d1_universe as U  # noqa: E402

G2_ACCEPTANCE_SHA256 = "c43ba7d55b57a7943decc8cb61052eeab95f12cd7a7d06d5a1a628a4c47c9cd3"
OLD_EVIDENCE_SHA256 = "33f0ee858fee94c808e9cb9a82f3fd371fa46251fe839755b7e6922f69706066"
CLASSES_SHA256 = "33c0915e316c619e58c60cf6b191900937d04e85b9f6b2af5253de88122c975e"  # sealed run 2, development
REQUEST_CLOSES = 61


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def load(path: Path) -> dict[int, list[V.Evidence]]:
    with gzip.open(path, "rt") as fh:
        return {int(o["cik"]): [V.evidence_from_json(x) for x in o["evidence"]] for o in map(json.loads, fh)}


def venue_class(statuses: list[str]) -> str:
    if all(s == "LISTED" for s in statuses):
        return "READ"
    return "VENUE_UNKNOWN" if "UNKNOWN" in statuses else "VENUE_NOT_LISTED"


def main(old_path: Path, new_path: Path, acceptance: Path, classes: Path) -> dict:
    for path, want, name in ((acceptance, G2_ACCEPTANCE_SHA256, "acceptance_8k.jsonl"),
                             (old_path, OLD_EVIDENCE_SHA256, "the old evidence"),
                             (classes, CLASSES_SHA256, "classes.jsonl")):
        if _sha(path) != want:
            raise SystemExit(f"{name} is not the registered file")
    old, new = load(old_path), load(new_path)
    sealed = {r["accession"]: r for r in map(json.loads, classes.open())}
    events, _ = U.load_events(acceptance)
    cal = U.Calendar()
    cells: dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    moves: collections.Counter = collections.Counter()
    seen = 0
    for e in events:
        r = sealed.get(e.accession)
        if r is None:
            continue
        seen += 1
        cell = f"{r['family']}/{r['window']}"
        cells[cell][r["class"]] += 1
        before = "READ" if r["class"] == "READ" else r["reason"]
        if before != "READ" and not before.startswith("VENUE_"):
            continue
        i = cal.session_before(e.acceptance)
        w = datetime.combine(datetime.strptime(cal.days[i + 1 - REQUEST_CLOSES], "%Y-%m-%d").date(), time(0), tzinfo=U.ET)
        so = venue_class([V.venue_status(old.get(c, []), w, e.acceptance).status for c in e.ciks])
        sn = venue_class([V.venue_status(new.get(c, []), w, e.acceptance).status for c in e.ciks])
        if len(e.ciks) == 1:
            if so != before:
                raise SystemExit(f"{e.accession}: the old evidence reads {so}, the sealed run {before}")
            moves[(cell, "single filer", before, sn)] += 1
        else:
            moves[(cell, "co-registrant (every filer CIK)", before, f"{so} -> {sn}")] += 1
    if seen != len(sealed):
        raise SystemExit(f"{len(sealed) - seen} sealed events are not G2 events")
    out = {}
    for cell, c in sorted(cells.items()):
        ex, rd = c["EXCLUDED"], c["READ"]
        to_read = sum(n for (k, f, a, b), n in moves.items() if k == cell and f == "single filer" and a != "READ" and b == "READ")
        from_read = sum(n for (k, f, a, b), n in moves.items() if k == cell and f == "single filer" and a == "READ" and b != "READ")
        out[cell] = {"read": rd, "excluded": ex, "rate_sealed": round(ex / (ex + rd), 6),
                     "single_filer_to_read": to_read, "single_filer_from_read": from_read,
                     "read_after": rd + to_read - from_read, "excluded_after": ex - to_read + from_read,
                     "rate_after": round((ex - to_read + from_read) / (ex + rd), 6)}
    return {
        "receipt": "g15_venue_units_g3_effect", "rule": V.RULE_VERSION,
        "reads": "two venue_evidence files (EDGAR filings only), G2 acceptance instants, the pinned calendar, and the "
                 "sealed G3 run 2's development classes (class and reason only). No price, volume, universe or outcome",
        "inputs": {"old_evidence_sha256": OLD_EVIDENCE_SHA256, "new_evidence_sha256": _sha(new_path),
                   "acceptance_8k_sha256": G2_ACCEPTANCE_SHA256, "classes_sha256": CLASSES_SHA256,
                   "calendar": cal.version},
        "development_cells": out,
        "moves": [{"cell": k, "filers": f, "before": a, "after": b, "n": n} for (k, f, a, b), n in sorted(moves.items())],
    }


if __name__ == "__main__":
    print(json.dumps(main(*map(Path, sys.argv[1:5])), indent=1, sort_keys=True))
