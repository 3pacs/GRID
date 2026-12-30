"""The research-card screen's read side: what the D1 card record holds, for a reader (GRID #1131, item 7).

``analysis/d1_card_record.py`` appends one line per card version to ``<D1 run dir>/research_cards/runs-<date>.jsonl``.
This module reads those files and shapes them for ``GET /api/v1/research/cards``. It opens files read-only. It writes
nothing, reads no price store and no outcome, ranks nothing and recommends nothing.

**What it covers.** The newest :data:`FILES` files of the record, which is about two trading weeks; the response names
the first and last. Each card shows its last recorded version there. A version counts as recorded only once its run
ended ``OK``, as in ``d1_card_record.recorded``.

**What it refuses.** If any of those files does not verify as an unbroken chain, no card is served: a reader could not
tell what the broken record held. A last line that is still being written is not a break. It belongs to a run that has
not ended, so it is left out.

**Order.** Events with no day 0 yet, then the newest day 0, and the newest filing within a day. Cards are not ranked in
D1 v1, and the order says nothing about them.

**Stale.** The record is stale when no run has ended ``OK`` since the last regular session's 20:15 New York time, the
hour of the card timer, once :data:`GRACE` has passed.
"""

from __future__ import annotations

import json
import re
import threading
from collections import Counter
from collections.abc import Mapping
from datetime import UTC, datetime, time, timedelta
from pathlib import Path
from typing import Any

from analysis import d1_card_record as CR
from analysis import d1_research_cards as RC
from analysis import d1_selection as S
from ingestion.d1_forward import store as ST

FILES = 10
RUN_AT = time(20, 15)
#: The card unit's own time limit (90 minutes) and then some.
GRACE = timedelta(hours=2)
KINDS = (RC.CARD, RC.ABSTENTION)
#: Where the card unit keeps the record on the live host (``grid-d1-research-cards.service.template``).
DEFAULT_RUN_DIR = "/data/grid_v4/d1-forward"
CARD_ID = re.compile(r"d1-card:\d{10}-\d{2}-\d{6}")
_CIK = re.compile(r"/edgar/data/(\d+)/")

_lock = threading.Lock()
_cache: dict[Path, tuple[tuple[int, int], dict]] = {}


class RecordBroken(RuntimeError):
    """A file of the record does not verify."""


def _row(r: Mapping[str, Any]) -> dict:
    """One card version as the list shows it. A field the card does not state is ``None``."""
    b = r["body"]
    seen = (b.get("observations") or [{}])[-1]  # the newest version of the filing
    cik = _CIK.search(seen.get("url") or "")
    moved = b["already_moved"]
    mech = b["mechanism"]
    return {
        "card_id": r["card_id"], "version_id": r["version_id"], "kind": r["card_kind"], "family": mech["family"],
        "items": mech["items"], "day0": r.get("day0"), "first_public": b["catalyst"]["filing_acceptance"],
        "filer_cik": cik.group(1) if cik else None, "source_url": seen.get("url"),
        "instrument_ids": b["instrument"].get("ids") or [],
        "already_moved": {"state": moved["state"], "value": moved["value"], "basis": moved["basis"]},
        "reasons": [x["reason"] for x in b["abstention"]["reasons"]],
        "chain": [{"step": c["step"], "state": c["state"]} for c in mech["chain"]],
        "contradictions": len(mech["counterexamples"]),
        "cutoff": r["read"]["cutoff"], "supersedes": r.get("supersedes"), "run_id": r["run_id"],
        "outcome_window_opens": r.get("outcome_window_opens"),
    }


def _index(path: Path) -> dict:
    """A record file's runs that ended ``OK`` and their card versions, each with where its line is. Verified first."""
    data = path.read_bytes()
    prev, seq, at = ST.GENESIS, 0, 0
    cards: list[dict] = []
    ends: dict[str, dict] = {}
    cutoffs: dict[str, str] = {}
    for raw in data[:data.rfind(b"\n") + 1].split(b"\n")[:-1]:
        try:
            line = json.loads(raw)
            sha = line.pop("sha256")
            good = ST._line_sha(line) == sha and line["prev_sha256"] == prev and line["seq"] == seq + 1
        except (ValueError, KeyError, TypeError, AttributeError):
            good = False
        if not good:
            raise RecordBroken(f"{path.name}: line {seq + 1} does not verify")
        prev, seq = sha, seq + 1
        if line["kind"] == "card":
            cards.append({"row": _row(line), "path": path, "at": at, "size": len(raw), "sha256": sha})
        elif line["kind"] == "run_start":
            cutoffs[line["run_id"]] = line["cutoff"]
        elif line["kind"] == "run_end" and line.get("status") == "OK":
            ends[line["run_id"]] = line
        at += len(raw) + 1
    for c in cards:
        end = ends.get(c["row"]["run_id"])
        if end:
            opens = c["row"]["outcome_window_opens"]
            c["row"]["recorded_at"] = end["ended_db"]
            c["row"]["recorded_before_outcomes"] = None if opens is None else CR._t(end["ended_db"]) < CR._t(opens)
    return {"cards": [c for c in cards if c["row"]["run_id"] in ends],
            "runs": [{"run_id": i, "cutoff": cutoffs.get(i), "ended": e["ended_db"]} for i, e in ends.items()]}


def _indexed(path: Path) -> dict:
    """:func:`_index`, kept while the file is unchanged: an ended day's file never changes."""
    st = path.stat()
    stamp = (st.st_size, st.st_mtime_ns)
    with _lock:
        hit = _cache.get(path)
    if hit and hit[0] == stamp:
        return hit[1]
    got = _index(path)
    with _lock:
        _cache[path] = (stamp, got)
    return got


def _expected_since(now: datetime, cal: S.Calendar) -> datetime:
    """20:15 New York of the last regular session whose card run should have ended by ``now``."""
    day = now.astimezone(S.ET).date()
    while True:
        due = datetime.combine(day, RUN_AT, S.ET)
        if cal.is_open(day) and due + GRACE <= now:
            return due.astimezone(UTC)
        day -= timedelta(days=1)


def load(run_dir: Path, now: datetime, cal: S.Calendar | None = None) -> dict:
    """The record's state and every card's last version in the covered files. ``status`` is ``ok``, or why no card can
    be shown: ``not_initialized``, ``unreadable``, ``record_broken`` or ``empty``."""
    out: dict[str, Any] = {"status": "ok", "available": True, "reason": None, "as_of": None, "stale": None,
                           "expected_since": None, "files": None, "cards": [], "versions": {}}
    folder = Path(run_dir) / CR.PRODUCER

    def none(status: str, reason: str) -> dict:
        return {**out, "status": status, "available": False, "reason": reason}

    try:
        if not folder.is_dir():
            return none("not_initialized", "no card record on this host")
        paths = CR._files(Path(run_dir))[-FILES:]
        with _lock:
            for gone in set(_cache) - set(paths):
                del _cache[gone]
        indexes = [_indexed(p) for p in paths]
    except RecordBroken as exc:
        return none("record_broken", f"the card record does not verify ({exc}), so no card is shown")
    except OSError as exc:
        return none("unreadable", f"the card record cannot be read ({type(exc).__name__})")
    runs = [r for i in indexes for r in i["runs"]]
    if not runs:
        return none("empty", "no card run has finished yet")
    versions: dict[str, list[dict]] = {}
    for i in indexes:
        for c in i["cards"]:
            versions.setdefault(c["row"]["card_id"], []).append(c)
    last = max(runs, key=lambda r: CR._t(r["ended"]))
    since = _expected_since(now, cal or S.RegularCalendar())
    cards = sorted((v[-1] for v in versions.values()),
                   key=lambda c: (c["row"]["day0"] or "9999", c["row"]["first_public"] or "", c["row"]["card_id"]),
                   reverse=True)
    return {**out, "as_of": last["cutoff"], "last_run": last, "stale": CR._t(last["ended"]) < since,
            "expected_since": since.isoformat(), "files": {"first": paths[0].name, "last": paths[-1].name,
                                                           "count": len(paths)},
            "cards": cards, "versions": versions}


_META = ("status", "available", "reason", "as_of", "stale", "expected_since", "files")
ORDER = "events with no day 0 yet, then the newest day 0; cards are not ranked"


def page(state: Mapping[str, Any], *, kind: str | None = None, family: str | None = None, reason: str | None = None,
         contradicted: bool = False, limit: int = 50, offset: int = 0) -> dict:
    """One page of the list, with counts over every card shown by the record (not only the filtered ones)."""
    rows = [c["row"] for c in state["cards"]]
    counts = {"cards": len(rows), "by_kind": dict(sorted(Counter(r["kind"] for r in rows).items())),
              "by_family": dict(sorted(Counter(r["family"] or "UNKNOWN" for r in rows).items())),
              "by_reason": dict(Counter(x for r in rows for x in sorted(set(r["reasons"]))).most_common()),
              "contradicted": sum(r["contradictions"] > 0 for r in rows)} if state["available"] else None
    hits = [r for r in rows if (kind is None or r["kind"] == kind) and (family is None or r["family"] == family)
            and (reason is None or reason in r["reasons"]) and (not contradicted or r["contradictions"])]
    entries = hits[offset:offset + limit]
    return {**{k: state[k] for k in _META}, "research_only": True, "order": ORDER, "counts": counts,
            "entries": entries, "total": len(hits) if state["available"] else None, "limit": limit, "offset": offset,
            "has_more": offset + len(entries) < len(hits)}


def card(state: Mapping[str, Any], card_id: str) -> dict | None:
    """One card's last version in full, as recorded, with its earlier versions in the covered files."""
    versions = state["versions"].get(card_id)
    if not versions:
        return None
    last = versions[-1]
    with open(last["path"], "rb") as stream:
        stream.seek(last["at"])
        line = json.loads(stream.read(last["size"]))
    sha = line.pop("sha256", None)
    if sha != last["sha256"] or ST._line_sha(line) != sha:
        raise RecordBroken(f"{last['path'].name}: the line of {card_id} changed after it was verified")
    return {**{k: state[k] for k in _META}, "research_only": True, "card": last["row"], "body": line["body"],
            "read": line["read"], "line": {"file": last["path"].name, "seq": line["seq"], "sha256": sha},
            "versions": [{k: v["row"][k] for k in ("version_id", "kind", "cutoff", "recorded_at", "reasons")}
                         for v in versions]}
