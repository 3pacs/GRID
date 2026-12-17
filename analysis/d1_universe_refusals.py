"""D1 universe refusals by kind, and identity look-ahead (G3, GRID#1129; contract revision 9 draft, section 10.8).

Usage:
    python -m analysis.d1_universe_refusals measure --universe UNIVERSE.jsonl --identifiers SECURITY_MASTER.jsonl \\
        --meta TIINGO_META.json --venue VENUE_EVIDENCE.jsonl.gz --out NEW_DIR

The operator ruled on 2026-12-11 on #1129 ("Yes, all three"):

* **Ruling A (G3 refusals and contract section 5.4 rule 1).** Every D1 event the universe does not read is one of
  two kinds. **(a) Missing data:** whether the company was a member is unknown because data is missing; these count
  as exclusions under rule 1. **(b) Provably not a member:** filings accepted before the acceptance prove the filer
  had no exchange-listed common equity at the event; these are outside the universe and are not exclusions. No
  evidence either way is (a); (b) is never assumed.
* **Ruling B (identity look-ahead, section 7.7).** An event whose filer-to-price-file link depends on facts dated
  after the acceptance is EXCLUDED and counted as (a). There is no separate threshold.
* **Ruling C (contested ticker rows, operator 2026-12-12, "Yes, exclude them").** An event whose link rests on a
  conflict-flagged ``security_master`` ticker row (two companies claimed the ticker over overlapping windows, and
  the export chose the primary holder with facts that can postdate the event) is EXCLUDED as (a).

This module is the one sealed, pinned measurement of both. Each event of the sealed G3 run gets one class, decided
in this order:

1. ``OUTSIDE_NOT_LISTED`` (kind b): for **every** filer CIK, ``analysis.d1_listing_venue.proof_not_listed`` holds
   at the acceptance: an 8-K cover whose 12(b) table explicitly says "None" or shows the common class only on an OTC
   venue, with nothing listed or registered open before it and no listing filing of any kind after it (filings
   accepted strictly before the acceptance only). A state emptied by a removal is not (b):
   the state may never have held a listing made before EDGAR, and in an exchange transfer the old exchange's
   Form 25 often comes before the new exchange's 8-A12B. Neither is a cover with no row read as common. An unknown
   or merely emptied state is (a), never (b).
2. ``EXCLUDED`` with reason ``IDENTITY_LOOK_AHEAD`` (kind a): G3 linked the event to a price file, and for some
   filer CIK whose link resolved, the link fails one of these checks. Each is made with security_master facts
   dated on the session before acceptance, the last day whose facts are wholly known at A (a ticker that takes
   effect at the open after an early-morning acceptance is a later fact):
   * ``LATER_TICKER``: the file's ticker (Tiingo labels a file with its company's ticker on the last traded day) is
     not one the CIK's entity held on the session before acceptance;
   * ``OWNER_NOT_AT_A``: on that session the CIK's entity is not the file's one owner (``Identity.owner_of`` on that
     date, where G3 used the file's last traded day);
   * ``REUSED_TICKER``: another company in the company list (included or not) carries the same ticker, so which file
     was the company's at the event was settled by traded lives and owners on later last traded days;
   * ``OTHER_FILE_UNEXPLAINED_AT_A``: another company's file in the company list carries another ticker the entity
     held then, and on that session that ticker has no other owner holding a ticker at the time;
   * ``CONTESTED_TICKER_ROW`` (ruling C): the file's ticker, or any other ticker that the entity of any filer CIK
     (resolved or not: a co-registrant's own result decides whether the event links) ever held and that carries a
     file in the company list, has a ``security_master`` ticker row with ``conflict_flag`` true that is
     open on or after that session. G3 settles a file's owner on the file's last traded day (``owner_of(ticker,
     last)``), for the linked file and for every rival file under the entity's tickers, and that day is never
     before the session. A contest after the session can therefore decide the link (first review of #1676). Every
     claimant's covering row carries the flag, so a flagged row of any holder counts. This leans toward (a).
   Traded lives would need price files, which this module never opens, so the last two checks take every company
   in the list carrying the ticker, whatever its dates. They can flag a link that a point-in-time rebuild would keep.
   The other four checks look only at the CIKs whose link resolved; an unresolved co-registrant's own result can
   also rest on later facts, and that goes uncounted.
   They take ``security_master`` as exported. Links through a contested row are excluded by
   ``CONTESTED_TICKER_ROW``, but ticker windows are still not split by silences: a window can run on past the last
   filing that showed the ticker, and links resting on that stay uncounted (fifth review of #1671; revision 9 rule
   5 says so; the remedy, a point-in-time identity rebuild, is proposed only).
3. ``OUTSIDE_BELOW_FLOOR``: G3 measured the median dollar volume below the floor. Not an exclusion.
4. ``READ``: G3 ``MEMBER`` and, for every CIK whose link resolved, the venue rule shows the company listed through
   the event's price request (``venue_status``; the request is the 61 closes ending at the session before
   acceptance).
5. ``EXCLUDED`` (kind a) otherwise, with the reason: ``VENUE_UNKNOWN`` / ``VENUE_NOT_LISTED`` for a member the venue
   rule does not show listed through the request, else the G3 status (``NO_PRICE_FILE_AT_A``, ...).

The rule-1 rate of a cell is (a) / (READ + (a)). Contract section 5.3 counts it over eligible events: those not
shown to be outside the universe.

Inputs, all files (no database, no network), each checked against its sha256 pin before it is read:

* ``--universe``: the sealed G3 run's ``universe.jsonl``. Only the event fields and G3's status, perma and
  resolved CIKs are read; ``median_dollar_volume`` and ``member`` are dropped as each line is parsed.
* ``--identifiers``: the ``security_master`` export the G3 run read.
* ``--meta``: the company list the G3 run read: permanent id, ticker and the included flags only. No price.
* ``--venue``: ``venue_evidence.jsonl.gz`` from ``docs/research/d0-receipts/g15_venue_receipt.py`` (EDGAR filings).
* The XNYS session manifest pinned in ``analysis.d1_universe.CALENDAR``.

No price file, price, volume, return or outcome is read. The output is counts per family and window, a class per
**development** event (``classes.jsonl``: accession, family, window, class, reason, look-ahead checks; no value
derived from a price; the holdout is reported as counts only), and seeded audit samples drawn from the development
window only.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import random
import shutil
import subprocess
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, time
from pathlib import Path
from typing import Any, Iterable

from analysis import d1_listing_venue as V
from analysis import d1_universe as G3
from analysis import smallcap_universe as U
from intelligence.people_events_pipeline.rules import normalize_ticker

SCHEMA = "d1-universe-refusals/2"  # /2 adds ruling C (CONTESTED_TICKER_ROW); /1 is the first run (#1674)
#: The sealed G3 run's universe.jsonl (docs/research/d0-receipts/g3_universe_summary.result.json).
G3_UNIVERSE_SHA256 = "247f5fab05859d18723699e69bd40f7c802892ba64e223d45cd140231c3cae9a"
#: The security_master export that run read, and the company list (Tiingo meta) it read.
IDENTIFIERS_SHA256 = "4623bb29a4d2da283c48ec993d13a54c88d3383758d5d258b7f63eb76fc70d8a"
META_SHA256 = "a44c63ce4f08e3bb3cf822bc18898a090fea728b8cf45f0500ffd890099b8138"
#: venue_evidence.jsonl.gz as docs/research/d0-receipts/g15_venue.result.json records it.
VENUE_EVIDENCE_SHA256 = "33f0ee858fee94c808e9cb9a82f3fd371fa46251fe839755b7e6922f69706066"
REQUEST_CLOSES = 61  # analysis.d1_price_snapshot.VOL_CLOSES: the G15 price request ends at the session before A
LINKED = ("INSUFFICIENT_HISTORY", "MISSING_BAR", "BAD_BAR", "BELOW_FLOOR", "MEMBER")  # G3 statuses with a perma
LOOK_AHEAD_CHECKS = ("LATER_TICKER", "OWNER_NOT_AT_A", "REUSED_TICKER", "OTHER_FILE_UNEXPLAINED_AT_A",
                     "CONTESTED_TICKER_ROW")
CLASSES = ("READ", "EXCLUDED", "OUTSIDE_NOT_LISTED", "OUTSIDE_BELOW_FLOOR")
AUDIT_SEED, AUDIT_N = 20261211, 15
DEPENDENCIES = ("analysis/d1_listing_venue.py", "analysis/d1_universe.py", "analysis/smallcap_universe.py",
                "intelligence/people_events_pipeline/rules.py")


class RefusalMeasureError(ValueError):
    """An input this measurement cannot read whole, or an output it may not write."""


@dataclass(frozen=True)
class Row:
    """The fields of one G3 output row this measurement reads (never a value derived from a price)."""

    accession: str
    acceptance: datetime  # aware, UTC
    family: str
    window: str
    session_before: str
    window_first: str
    ciks: tuple[int, ...]
    status: str
    perma: str | None
    resolved_ciks: tuple[int, ...]


def parse_row(line: str) -> Row:
    r = json.loads(line)
    r.pop("median_dollar_volume", None)
    r.pop("member", None)
    if r.get("status") not in G3.STATUSES:
        raise RefusalMeasureError(f"{r.get('accession')}: unknown G3 status {r.get('status')!r}")
    if (r["status"] in LINKED) != (r.get("perma") is not None):
        raise RefusalMeasureError(f"{r['accession']}: perma present iff the status links a file")
    return Row(r["accession"], G3._utc(r["acceptance_utc"]), r["family"], r["window"], r["session_before"],
               r["window_first"], tuple(int(c) for c in r["ciks"]), r["status"], r.get("perma"),
               tuple(int(c) for c in r.get("resolved_ciks") or ()))


@dataclass
class Labels:
    """Every company of the company list (included or not): each permanent id's folded ticker, the ids under each
    ticker, and which ids are included (G3 links events only to included companies)."""

    of_perma: dict[str, str] = field(default_factory=dict)
    permas: dict[str, list[str]] = field(default_factory=lambda: defaultdict(list))
    included: set[str] = field(default_factory=set)

    @classmethod
    def from_companies(cls, companies: Iterable[U.Company]) -> Labels:
        out = cls()
        for c in companies:
            t = normalize_ticker(c.ticker) or ""
            out.of_perma[c.perma] = t
            if t:
                out.permas[t].append(c.perma)
            if c.included:
                out.included.add(c.perma)
        return out


def load_contested(path: Path) -> dict[str, list[tuple[str, str | None]]]:
    """Folded ticker -> the windows of its ``security_master`` ticker rows with ``conflict_flag`` true.

    Every ticker row must carry a bool ``conflict_flag``; an export without one cannot be read by ruling C."""
    out: dict[str, list[tuple[str, str | None]]] = defaultdict(list)
    with Path(path).open(encoding="utf-8") as f:
        for n, line in enumerate(f, start=1):
            r = json.loads(line)
            if r.get("t") != "si" or r.get("id_scheme") != "ticker":
                continue
            flag = r.get("conflict_flag")
            if not isinstance(flag, bool):
                raise RefusalMeasureError(f"identifiers line {n}: ticker row needs a bool conflict_flag")
            folded = normalize_ticker(r["id_value"])
            if flag and folded is not None:
                out[folded].append((r["valid_from"], r.get("valid_to")))
    return dict(out)


def look_ahead(row: Row, ident: G3.Identity, labels: Labels,
               contested: dict[str, list[tuple[str, str | None]]]) -> list[str]:
    """The look-ahead checks the event's link fails (empty: the link holds on facts dated at the acceptance)."""
    if row.perma is None:
        return []
    if row.perma not in labels.included:
        raise RefusalMeasureError(f"{row.accession}: {row.perma} is not an included company in the company list")
    label = labels.of_perma[row.perma]
    s = row.session_before
    failed: set[str] = set()
    # Ruling C: G3 settles owners on each candidate file's last traded day, which is never before s, for the
    # file's ticker and every ticker the entity ever held that has a file (first review of #1676). It does so for
    # every filer CIK with an entity, resolved or not: a co-registrant's own result decides whether the event links
    # (AMBIGUOUS_CO_REGISTRANTS), so its contested rows count too (second review of #1676).
    settled = {label}
    for cik in row.ciks:
        entity = ident.entity_of_cik.get(cik)
        if entity is not None:
            settled |= {r.ticker for r in ident.tickers.get(entity, []) if labels.permas.get(r.ticker)}
    if any(end is None or end >= s for t in settled for _, end in contested.get(t, [])):
        failed.add("CONTESTED_TICKER_ROW")
    for cik in row.resolved_ciks:
        entity = ident.entity_of_cik.get(cik)
        if entity is None:
            raise RefusalMeasureError(f"{row.accession}: resolved CIK {cik} has no security_master entity")
        # Facts are taken on the session before acceptance, not on the acceptance date: a ticker or owner that
        # takes effect at the open after an early-morning acceptance is a later fact (third review of #1671).
        held = {r.ticker for r in ident.tickers.get(entity, []) if r.holds(s)}
        if label not in held:
            failed.add("LATER_TICKER")
        if ident.owner_of(label, s) != entity:
            failed.add("OWNER_NOT_AT_A")
        if len(labels.permas.get(label, [])) > 1:
            failed.add("REUSED_TICKER")
        for t in sorted(held - {label}):
            if not labels.permas.get(t):
                continue
            owner = ident.owner_of(t, s)
            if owner is None or owner == entity or not any(r.holds(s) for r in ident.tickers.get(owner, [])):
                failed.add("OTHER_FILE_UNEXPLAINED_AT_A")
    return [c for c in LOOK_AHEAD_CHECKS if c in failed]


def request_start(row: Row, cal: G3.Calendar) -> datetime:
    """Midnight New York time at the start of the first of the 61 closes ending at the session before acceptance."""
    i = cal.days.index(row.session_before)
    if i + 1 < REQUEST_CLOSES or cal.days[i + 1 - G3.WINDOW_SESSIONS] != row.window_first:
        raise RefusalMeasureError(f"{row.accession}: window does not match the pinned calendar")
    first = datetime.strptime(cal.days[i + 1 - REQUEST_CLOSES], "%Y-%m-%d").date()
    return datetime.combine(first, time(0), tzinfo=G3.ET)


@dataclass(frozen=True)
class Decision:
    cls: str
    reason: str
    checks: tuple[str, ...] = ()


def decide(row: Row, ident: G3.Identity, labels: Labels, venue: dict[int, list[V.Evidence]],
           cal: G3.Calendar, contested: dict[str, list[tuple[str, str | None]]]) -> Decision:
    """One event's class (module docstring, steps 1 to 5)."""
    proofs = [V.proof_not_listed(venue.get(c, []), row.acceptance) for c in row.ciks]
    if proofs and all(proofs):
        return Decision("OUTSIDE_NOT_LISTED", "NOT_LISTED_AT_A: " + " / ".join(sorted(set(proofs))))
    checks = tuple(look_ahead(row, ident, labels, contested))
    if checks:
        return Decision("EXCLUDED", "IDENTITY_LOOK_AHEAD", checks)
    if row.status == "BELOW_FLOOR":
        return Decision("OUTSIDE_BELOW_FLOOR", "BELOW_FLOOR")
    if row.status == "MEMBER":
        w = request_start(row, cal)
        through = [V.venue_status(venue.get(c, []), w, row.acceptance) for c in row.resolved_ciks]
        if through and all(d.status == V.LISTED for d in through):
            return Decision("READ", "MEMBER")
        worst = V.UNKNOWN if not through or any(d.status == V.UNKNOWN for d in through) else V.NOT_LISTED
        return Decision("EXCLUDED", f"VENUE_{worst}")
    return Decision("EXCLUDED", row.status)


def summarize(rows: list[Row], decisions: list[Decision]) -> dict[str, Any]:
    cells: dict[str, dict[str, Any]] = {}
    for row, d in zip(rows, decisions):
        c = cells.setdefault(f"{row.family}/{row.window}", {
            "events": 0, **{k: 0 for k in CLASSES}, "excluded_by_reason": Counter(),
            "outside_not_listed_by_g3_status": Counter(), "identity_look_ahead_by_g3_status": Counter(),
            "identity_checks_failed": Counter(), "identity_only_reused_ticker": 0})
        c["events"] += 1
        c[d.cls] += 1
        if d.cls == "EXCLUDED":
            c["excluded_by_reason"][d.reason] += 1
        if d.cls == "OUTSIDE_NOT_LISTED":
            c["outside_not_listed_by_g3_status"][row.status] += 1
        if d.reason == "IDENTITY_LOOK_AHEAD":
            c["identity_look_ahead_by_g3_status"][row.status] += 1
            c["identity_checks_failed"].update(d.checks)
            c["identity_only_reused_ticker"] += d.checks == ("REUSED_TICKER",)
    out = {}
    for key in sorted(cells):
        c = cells[key]
        eligible = c["READ"] + c["EXCLUDED"]
        over = None if not eligible else c["EXCLUDED"] * 10 > eligible  # exact: more than 10 % of eligible events
        out[key] = {**{k: (dict(sorted(v.items())) if isinstance(v, Counter) else v) for k, v in c.items()},
                    "eligible": eligible, "rule1_exclusion_rate": round(c["EXCLUDED"] / eligible, 6) if eligible else None,
                    "rule1_over_10_percent": over}
    return out


def audit(rows: list[Row], decisions: list[Decision], labels: Labels) -> dict[str, list[dict]]:
    """Seeded samples from the development window only (the holdout is reported as counts)."""
    rng = random.Random(AUDIT_SEED)
    pools: dict[str, list[dict]] = defaultdict(list)
    for row, d in zip(rows, decisions):
        if row.window != "development":
            continue
        item = {"accession": row.accession, "ciks": [str(c) for c in row.ciks], "g3_status": row.status,
                "perma": row.perma, "ticker": labels.of_perma.get(row.perma) if row.perma else None,
                "reason": d.reason, "checks": list(d.checks)}
        if d.reason == "IDENTITY_LOOK_AHEAD":
            pools["identity_look_ahead"].append(item)
        elif d.cls == "OUTSIDE_NOT_LISTED" and row.status in ("MEMBER", "BELOW_FLOOR"):
            pools[f"outside_not_listed_g3_{row.status.lower()}"].append(item)
        elif d.reason.startswith("VENUE_"):
            pools["member_venue_" + d.reason[6:].lower()].append(item)
    return {k: sorted(rng.sample(v, min(AUDIT_N, len(v))), key=lambda x: x["accession"]) for k, v in sorted(pools.items())}


def _sha(path: Path) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _checked(path: Path, pin: str, what: str) -> Path:
    got = _sha(path)
    if got != pin:
        raise RefusalMeasureError(f"{what} sha256 {got} is not its pin {pin}")
    return path


def load_venue(path: Path) -> dict[int, list[V.Evidence]]:
    out: dict[int, list[V.Evidence]] = {}
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        for line in fh:
            r = json.loads(line)
            out[int(r["cik"])] = [V.evidence_from_json(e) for e in r["evidence"]]
    return out


def _code_revision() -> str | None:
    try:
        return subprocess.run(["git", "-C", str(Path(__file__).resolve().parents[1]), "rev-parse", "HEAD"],
                              capture_output=True, text=True, check=True).stdout.strip()  # nosec B603 B607
    except (OSError, subprocess.CalledProcessError):
        return None


def measure(universe: Path, identifiers: Path, meta: Path, venue_path: Path, out: Path,
            pins: tuple[str, str, str, str] | None = None) -> dict[str, Any]:
    """Write ``classes.jsonl`` and ``summary.json`` into ``out``, which must not exist. Returns the summary.

    ``pins`` overrides the four input pins (universe, identifiers, meta, venue); tests only."""
    pu, pi, pm, pv = pins or (G3_UNIVERSE_SHA256, IDENTIFIERS_SHA256, META_SHA256, VENUE_EVIDENCE_SHA256)
    out = Path(out).resolve()
    repo = Path(__file__).resolve().parents[1]
    tmp = out.with_name("." + out.name + ".part")
    if out.exists() or tmp.exists():
        raise RefusalMeasureError(f"{out} (or its .part) exists; a measurement is written once")
    if repo == out or repo in out.parents:
        raise RefusalMeasureError("the output directory is inside the repository")
    with _checked(universe, pu, "universe.jsonl").open(encoding="utf-8") as fh:
        rows = [parse_row(line) for line in fh]
    ident = G3.Identity(_checked(identifiers, pi, "identifiers"))
    contested = load_contested(identifiers)
    _checked(identifiers, pi, "identifiers")  # read three times; still the pinned bytes after the last read
    labels = Labels.from_companies(U.load_companies(_checked(meta, pm, "company list")))
    venue = load_venue(_checked(venue_path, pv, "venue evidence"))
    cal = G3.Calendar()
    decisions = [decide(r, ident, labels, venue, cal, contested) for r in rows]
    body = b"".join((json.dumps({"accession": r.accession, "family": r.family, "window": r.window, "class": d.cls,
                                 "reason": d.reason, "checks": list(d.checks)}, sort_keys=True) + "\n").encode()
                    for r, d in zip(rows, decisions) if r.window == "development")
    summary = {
        "schema": SCHEMA,
        "ruling": "operator 2026-12-11 on #1129, 'Yes, all three': (a) missing data counts as a section 5.4 rule 1 "
                  "exclusion; (b) provably not a member is outside the universe; no evidence either way is (a); an "
                  "identity link that depends on facts after the acceptance is EXCLUDED as (a), no separate threshold; "
                  "operator 2026-12-12 on #1129, 'Yes, exclude them': an event whose file's ticker, or another ticker "
                  "that carries a file and was ever held by the entity of any filer CIK (resolved or not), has a "
                  "conflict-flagged security_master ticker row open on or after the session before acceptance is "
                  "EXCLUDED as (a)",
        "rule": {"order": "OUTSIDE_NOT_LISTED (for every filer CIK, the last state-moving filing before A is an 8-K cover "
                          "saying None or showing the common only on an OTC venue), then "
                          "IDENTITY_LOOK_AHEAD, then OUTSIDE_BELOW_FLOOR, then READ (G3 MEMBER listed through the "
                          "61-close request), else EXCLUDED with the venue or G3 reason",
                 "rate": "rule1_exclusion_rate = EXCLUDED / (READ + EXCLUDED) per family and window",
                 "look_ahead_checks": list(LOOK_AHEAD_CHECKS), "venue_rule": V.RULE_VERSION},
        "code": {"module_sha256": _sha(Path(__file__)), "revision": _code_revision(),
                 "dependencies_sha256": {d: _sha(repo / d) for d in DEPENDENCIES}},
        "calendar": cal.version,
        "inputs": {"universe_sha256": pu, "identifiers_sha256": pi, "meta_sha256": pm, "venue_evidence_sha256": pv},
        "reads": "the sealed G3 run's event rows (status, perma, resolved CIKs; never the dollar volume), the "
                 "security_master export, the company list's ids and tickers, EDGAR listing evidence and the pinned "
                 "calendar. No price file, price, volume, return or outcome",
        "events": len(rows),
        "by_class": dict(sorted(Counter(d.cls for d in decisions).items())),
        "cells": summarize(rows, decisions),
        "classes_jsonl": "development events only (the holdout is counts only)",
        "classes_jsonl_sha256": hashlib.sha256(body).hexdigest(),
        "audit_development_only": {"seed": AUDIT_SEED, "per_pool": AUDIT_N, "samples": audit(rows, decisions, labels)},
    }
    tmp.mkdir(parents=True)
    try:
        (tmp / "classes.jsonl").write_bytes(body)
        (tmp / "summary.json").write_text(json.dumps(summary, indent=1, sort_keys=True) + "\n")
        for p in tmp.iterdir():
            os.chmod(p, 0o444)
        os.replace(tmp, out)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)  # only the .part this call made
        raise
    os.chmod(out, 0o555)
    return summary


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    m = sub.add_parser("measure")
    for flag in ("--universe", "--identifiers", "--meta", "--venue", "--out"):
        m.add_argument(flag, required=True, type=Path)
    a = ap.parse_args(argv)
    try:
        s = measure(a.universe, a.identifiers, a.meta, a.venue, a.out)
    except (RefusalMeasureError, G3.UniverseBuildError, U.UniverseError, ValueError) as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1
    print(json.dumps({"events": s["events"], "by_class": s["by_class"],
                      "rates": {k: v["rule1_exclusion_rate"] for k, v in s["cells"].items()}}, sort_keys=True))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
