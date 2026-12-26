"""G15 venue rule, stage 3: apply the rule at every D1 event and count (GRID#1129, owner ruling 2026-12-11).

Read-only and filings only. Reads:
* stage 1's ``venue_filings.jsonl.gz`` (every listing, removal and registration-change filing of every G2 filer,
  their 8-Ks from 2019-05-02 and their 10-Ks and 10-KTs from 2010), and stage 2's ``raw/`` documents with ``raw.manifest.jsonl`` (each document's sha256
  is checked before it is parsed);
* G2's ``acceptance_8k.jsonl`` (sha256 checked against its registered receipt), through ``analysis.d1_universe
  .load_events``: the D1 events, i.e. 8-K accessions accepted 2012-01-01 .. 2025-12-31 (New York date) in family
  D1-F1 or D1-F2;
* the pinned XNYS session manifest (``analysis.d1_universe.Calendar``), for each event's price-request window: the 61
  closes ending at P-1, the last session whose close is before the acceptance.

No price, return, volume, universe membership or outcome is read. Each event's status is
``analysis.d1_listing_venue.venue_status`` for each filer CIK, with the four sources, and again without the 10-K
covers (the three sources of revision 3), so the change the fourth source makes is counted event by event. The universe resolves an event to one company; this
receipt does not read the universe, so it reports single-filer events by their one CIK and co-registrant events
separately.

It also writes ``OUT_DIR/venue_evidence.jsonl.gz``: every CIK's parsed evidence (acceptance instant, kind, exchanges,
reason), the input of the G3 refusal and identity measurement (``analysis/d1_universe_refusals.py``). Its sha256 is in
the result.

Usage, from the repository root:
    python -B docs/research/d0-receipts/g15_venue_receipt.py OUT_DIR ACCEPTANCE_8K.jsonl [PREVIOUS_RESULT] \
        > g15_venue.result.json

With PREVIOUS_RESULT (the result before a parser fix), the seeded samples are not re-drawn: each keeps the documents
it was drawn and hand-checked with, now with their current readings (the review of #1674's units fix).
"""

from __future__ import annotations

import collections
import dataclasses
import gzip
import hashlib
import json
import random
import sys
from datetime import datetime, time, timezone
from pathlib import Path

sys.path.insert(0, str(Path.cwd()))
from analysis import d1_listing_venue as V  # noqa: E402
from analysis import d1_universe as U  # noqa: E402

G2_ACCEPTANCE_SHA256 = "c43ba7d55b57a7943decc8cb61052eeab95f12cd7a7d06d5a1a628a4c47c9cd3"  # g2_edgar_acceptance.result.json
REQUEST_CLOSES = 61  # analysis.d1_price_snapshot.VOL_CLOSES: the volatility window ending at P-1
# Seeded samples of parsed documents per (form, kind), each excluding the documents of the samples before it. The
# first three were hand-checked against the documents and used to find parser defects (fixed before this run; the
# design doc lists them; the third was meant as the validation sample until it found a misread, and the review of
# #1671 found more). The last is drawn after every fix and hand-checked without changing the parser, so its agreement
# is not tuned to it. It also splits 8-K covers by reading (listed / says none / OTC only / no class read as common),
# because two of those readings are what proves a company was not listed (contract revision 9 draft, 10.8 rule 4).
# A last sample draws only the two proving cover readings, 20 each, for a tighter check of what can make an event
# kind (b) (second review of #1671). Empty tables were split out of "says none" after the validation sample was
# drawn; they are pooled with it for the draw, so that sample's documents are unchanged.
SAMPLES = (("audit_sample", 20261211, 12, False), ("second_audit_sample", 20261212, 6, False),
           ("first_validation_sample", 20261213, 6, False), ("validation_sample", 20261214, 6, True),
           ("proof_sample", 20261215, 20, True), ("after_removal_sample", 20261216, 30, True),
           ("annual_audit_sample", 20261217, 6, True), ("annual_validation_sample", 20261218, 8, True))
# The 10-K cover (fourth source, operator 2026-12-11) gets its own two samples, by reading: an audit sample to find
# parser defects, then a validation sample drawn after every fix and hand-checked with the parser frozen. The earlier
# samples draw from the three sources only, so their documents are unchanged; covers now read as a break for an
# OTC row beside an exchange row were "listed" when they were drawn, and are pooled with it.
ANNUAL_SAMPLES = ("annual_audit_sample", "annual_validation_sample")
# The fifth review of #1671 found covers right after a Form 25 whose delisting footnote read as a listing; random
# samples by kind barely reach them. The last sample draws 30 of the first 8-K covers each company filed after a
# removal, any reading. Covers that speak of a delisting were readings "listed" before that fix: they are pooled with
# them for the earlier draws, so those samples' documents are unchanged.
PROOF_GROUPS = ("8-K COVER cover says none", "8-K COVER common class on an OTC venue only")
# Companies the G15 draft names (security_master CIKs for the tickers SUPN, KPTI, FNMA, FMCC, CSBB, DYNR): their
# listing evidence is printed whole, so the draft's venue statements about them rest on filings, not on Tiingo's
# venue today.
NAMED = {1356576: "SUPN", 1503802: "KPTI", 310522: "FNMA", 1026214: "FMCC", 880417: "CSBB", 1111741: "DYNR"}


def _sha(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def _accepted(s: str) -> datetime:
    return datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)


def evidence_by_cik(out: Path) -> tuple[dict[int, list[V.Evidence]], dict, list[dict]]:
    manifest = {}
    for line in (out / "raw.manifest.jsonl").read_text().splitlines():
        r = json.loads(line)
        manifest[(r["cik"], r["accession"])] = r
    by: dict[int, list[V.Evidence]] = collections.defaultdict(list)
    docs, kinds = collections.Counter(), collections.Counter()
    parsed: list[dict] = []
    ignored: dict = {}
    with gzip.open(out / "venue_filings.jsonl.gz", "rt") as fh:
        for line in fh:
            r = json.loads(line)
            if "summary" in r:
                ignored = r["summary"].get("ignored_amendments", {})
                continue
            form, at = r["form"], _accepted(r["accepted"])
            if form in V.BREAK_FORMS:
                ev = V.Evidence(at, "BREAK", reason=f"{form}: a registration change the rule does not read")
            elif form in V.REG_FORMS + V.REM_FORMS + V.COVER_FORMS + V.ANNUAL_FORMS:
                m = manifest.get((r["cik"], r["accession"]))
                if m is None:
                    if form in V.COVER_FORMS + V.ANNUAL_FORMS:
                        continue  # a cover the rule does not read (not its stretch's first)
                    raise SystemExit(f"{r['cik']} {r['accession']}: planned but never read")
                docs[(form, m["status"])] += 1
                if m["status"] != "OK":
                    ev = V.Evidence(at, "NONE" if form in V.COVER_FORMS else "BREAK",
                                    reason=f"{form}: document {m['status'].lower()}")
                else:
                    raw = gzip.decompress((out / "raw" / r["cik"] / f"{r['accession']}.gz").read_bytes())
                    if hashlib.sha256(raw).hexdigest() != m["sha256"]:
                        raise SystemExit(f"{r['cik']} {r['accession']}: document does not match its manifest sha256")
                    parse = (V.parse_8a12b if form in V.REG_FORMS else
                             V.parse_form25 if form in V.REM_FORMS else
                             V.parse_10k_cover if form in V.ANNUAL_FORMS else V.parse_8k_cover)
                    ev = parse(at, raw)
                    parsed.append({"cik": r["cik"], "accession": r["accession"], "form": form, "kind": ev.kind,
                                   "exchanges": sorted(ev.exchanges), "reason": ev.reason})
            else:
                continue
            ev = dataclasses.replace(ev, form=form, accession=r["accession"])
            kinds[(form.split("/")[0], ev.kind, ev.reason)] += 1
            by[int(r["cik"])].append(ev)
    summary = {"documents": {f"{f} {s}": n for (f, s), n in sorted(docs.items())},
               # the operator's condition: a 10-K/A counts only if shown to state the 12(b) classes as of its own
               # acceptance; nothing shows that, so none is read, and the record says which (stage 1 counts them)
               "annual_amendments_not_read": dict(sorted(ignored.items())),
               "evidence": [{"form": f, "kind": k, "reason": why, "n": n} for (f, k, why), n in sorted(kinds.items())]}
    return by, summary, parsed


def main(out: Path, acceptance: Path, frozen: dict | None = None) -> dict:
    if _sha(acceptance) != G2_ACCEPTANCE_SHA256:
        raise SystemExit("acceptance_8k.jsonl is not the registered G2 file")
    by, ev_summary, parsed = evidence_by_cik(out)
    events, skipped = U.load_events(acceptance)
    cal = U.Calendar()
    single = collections.Counter()
    reasons = collections.Counter()
    basis = collections.Counter()
    multi = collections.Counter()
    proven = collections.Counter()  # events every filer of which is proven unlisted at the acceptance (10.8 rule 4)
    moved = collections.Counter()  # single-filer events: (window, family, status with three sources, with four)
    lax_listed = collections.Counter()  # refused single-filer events a silent 10-K cover alone keeps from LISTED
    lax_by: dict[str, list] = {}
    loud = ("10-K: cover table speaks of a delisting", "10-K: common class on an exchange and an OTC venue")

    def silent_as_none(cik: str) -> list:
        if cik not in lax_by:
            lax_by[cik] = [dataclasses.replace(x, kind="NONE") if x.form in V.ANNUAL_FORMS and x.kind == "BREAK"
                           and x.reason not in loud else x for x in by.get(cik, [])]
        return lax_by[cik]
    ciks_seen, ciks_with_evidence = set(), set()
    for e in events:
        i = cal.session_before(e.acceptance)
        first = cal.days[i + 1 - REQUEST_CLOSES]
        w = datetime.combine(datetime.strptime(first, "%Y-%m-%d").date(), time(0), tzinfo=U.ET)
        ds = []
        for cik in e.ciks:
            ciks_seen.add(cik)
            if by.get(cik):
                ciks_with_evidence.add(cik)
            ds.append(V.venue_status(by.get(cik, []), w, e.acceptance))
        year = e.acceptance.astimezone(U.ET).year
        if len(ds) == 1:
            d = ds[0]
            three = V.venue_status([x for x in by.get(e.ciks[0], []) if x.form not in V.ANNUAL_FORMS], w, e.acceptance)
            moved[(e.window, e.family, three.status, d.status)] += 1
            if d.status != V.LISTED:  # if a silent 10-K cover left the state as it was, instead of breaking it
                lax = V.venue_status(silent_as_none(e.ciks[0]), w, e.acceptance)
                if lax.status == V.LISTED:
                    lax_listed[(e.window, e.family)] += 1
            single[(e.window, e.family, year, d.status)] += 1
            reasons[(e.window, d.status, d.reason.split(" (")[0])] += 1
            if d.status == V.LISTED:
                basis[(e.window, d.basis)] += 1
        else:
            st = {d.status for d in ds}
            multi[(e.window, "any_listed" if V.LISTED in st else "none_listed",
                   "all_listed" if st == {V.LISTED} else "not_all_listed")] += 1
        proofs = [V.proof_not_listed(by.get(cik, []), e.acceptance) for cik in e.ciks]
        if proofs and all(proofs):
            proven[(e.window, len(e.ciks) > 1, " / ".join(sorted(set(proofs))))] += 1
    assert all(len(c) == 10 for c, _ in ((p["cik"], 0) for p in parsed[:1])), "parsed CIKs are 10-digit strings"

    def sample(seed: int, n: int, exclude: set, by_cover_reading: bool, proof_only: bool,
               annual: bool = False) -> dict[str, list[dict]]:
        by_kind = collections.defaultdict(list)
        for p in parsed:
            if (p["form"] in V.ANNUAL_FORMS) != annual:
                continue
            if annual:  # every reading its own group, whatever the kind
                by_kind[(p["form"], f"{p['kind']} " + ("listed" if p["exchanges"] and not p["reason"] else
                                                      p["reason"].split(": ", 1)[-1]))].append(p)
                continue
            k = p["kind"]
            was_listed = p["reason"] in (V.COVER_DELISTING, V.COVER_BOTH)
            if was_listed:  # read as listed when the earlier samples were drawn
                k = "COVER"
            if by_cover_reading and k == "COVER":
                reading = "listed" if p["exchanges"] or was_listed else p["reason"]
                if reading in (V.COVER_NONE, V.COVER_EMPTY):  # pooled as drawn before the split (see SAMPLES)
                    reading = V.COVER_NONE if p["reason"] == V.COVER_NONE or not proof_only else reading
                k += " " + reading.removeprefix("8-K: ")
            by_kind[(p["form"].split("/")[0], k)].append(p)
        rng = random.Random(seed)
        out = {}
        for (f, k), v in sorted(by_kind.items()):
            if proof_only and f"{f} {k}" not in PROOF_GROUPS:
                continue
            pool = [p for p in v if (p["cik"], p["accession"]) not in exclude]
            out[f"{f} {k}"] = sorted(rng.sample(pool, min(n, len(pool))), key=lambda p: (p["cik"], p["accession"]))
        return out

    after_removal: set[tuple[str, str]] = set()  # the first 8-K cover a company filed after each removal
    for cik, evs in by.items():
        waiting = False
        for ev in sorted(evs, key=lambda x: x.accepted):
            if ev.kind == "REM":
                waiting = True
            elif waiting and ev.form in V.COVER_FORMS and ev.kind != "NONE":
                after_removal.add((f"{cik:010d}", ev.accession))
                waiting = False

    def sample_after_removal(seed: int, n: int, exclude: set) -> dict[str, list[dict]]:
        pool = [p for p in parsed if (p["cik"], p["accession"]) in after_removal
                and (p["cik"], p["accession"]) not in exclude]
        rng = random.Random(seed)
        return {"8-K first cover after a removal": sorted(rng.sample(pool, min(n, len(pool))),
                                                          key=lambda p: (p["cik"], p["accession"]))}

    samples, seen = {}, set()
    now = {(p["cik"], p["accession"]): p for p in parsed}
    for name, seed, n, by_cover in SAMPLES:
        if frozen is not None:
            # The samples were drawn and hand-checked once; a parser fix would re-draw every one of them (the pools
            # change, and one seed serves a whole sample). They keep their documents, under the group they were
            # drawn in, with each document's reading now; ``reading_changed`` marks the ones a fix moved.
            docs_ = {g: [{**now[(d["cik"], d["accession"])],
                          "reading_changed": any(now[(d["cik"], d["accession"])][k] != d[k]
                                                 for k in ("kind", "exchanges", "reason"))}
                         for d in v] for g, v in frozen[name]["documents"].items()}
            samples[name] = {**{k: v for k, v in frozen[name].items() if k != "documents"},
                             "frozen": "documents as first drawn (g15_venue.result.json before #1129's units fix)",
                             "documents": docs_}
            continue
        docs_ = (sample_after_removal(seed, n, seen) if name == "after_removal_sample" else
                 sample(seed, n, seen, by_cover, name == "proof_sample", annual=name in ANNUAL_SAMPLES))
        seen |= {(p["cik"], p["accession"]) for v in docs_.values() for p in v}
        samples[name] = {"seed": seed, "per_kind": n, "excludes": "the documents of the samples before it",
                         "documents": docs_}

    def nest(counter: collections.Counter) -> list[dict]:
        return [dict(zip(("window", "family", "year", "status"), k), n=n) for k, n in sorted(counter.items())]

    evidence_path = out / "venue_evidence.jsonl.gz"
    with gzip.GzipFile(evidence_path, "wb", mtime=0) as fh:
        for cik in sorted(by):
            fh.write((json.dumps({"cik": cik, "evidence": [V.evidence_to_json(ev) for ev in
                                                           sorted(by[cik], key=lambda x: x.accepted)]},
                                 sort_keys=True) + "\n").encode())
    return {
        "receipt": "g15_venue", "rule": V.RULE_VERSION,
        "venue_evidence": {"file": "venue_evidence.jsonl.gz (one line per CIK: its parsed evidence, in acceptance order)",
                           "sha256": _sha(evidence_path), "ciks": len(by)},
        "inputs": {"venue_filings_sha256": _sha(out / "venue_filings.jsonl.gz"),
                   "raw_manifest_sha256": _sha(out / "raw.manifest.jsonl"),
                   "acceptance_8k_sha256": G2_ACCEPTANCE_SHA256, "calendar": cal.version,
                   "code_revision": (out / "code_revision.txt").read_text().strip()},
        "reads": "EDGAR filings only (listing, removal and registration-change filings, 8-K and 10-K covers); G2 acceptance "
                 "instants, forms and items; the pinned session calendar. No price, volume, universe or outcome",
        "evidence": ev_summary,
        "events": {"d1_events": len(events), "skipped_rows": skipped,
                   "single_filer": nest(single),
                   "single_filer_reasons": [{"window": w, "status": s, "reason": r, "n": n}
                                            for (w, s, r), n in sorted(reasons.items())],
                   "single_filer_listed_basis": [{"window": w, "basis": b, "n": n} for (w, b), n in sorted(basis.items())],
                   "co_registrant": [{"window": w, "any": a, "all": b, "n": n} for (w, a, b), n in sorted(multi.items())],
                   "ciks": len(ciks_seen), "ciks_with_any_evidence": len(ciks_with_evidence),
                   "single_filer_three_to_four_sources": [
                       {"window": w, "family": f, "three_sources": a, "four_sources": b, "n": n}
                       for (w, f, a, b), n in sorted(moved.items())],
                   "refused_only_because_a_silent_10k_cover_breaks": [
                       {"window": w, "family": f, "n": n} for (w, f), n in sorted(lax_listed.items())],
                   "proven_not_listed_at_acceptance": [
                       {"window": w, "co_registrant": m, "reason": r, "n": n} for (w, m, r), n in sorted(proven.items())]},
        "named_companies": {f"{tk} (CIK {cik})": [
            {"accepted": ev.accepted.strftime("%Y-%m-%dT%H:%M:%SZ"), "kind": ev.kind, "exchanges": sorted(ev.exchanges),
             "reason": ev.reason} for ev in sorted(by.get(cik, []), key=lambda x: x.accepted) if ev.kind != "NONE"]
            for cik, tk in NAMED.items()},
        **samples,
    }


if __name__ == "__main__":
    prev = json.loads(Path(sys.argv[3]).read_text()) if len(sys.argv) > 3 else None
    print(json.dumps(main(Path(sys.argv[1]), Path(sys.argv[2]), prev), indent=1, sort_keys=True))
