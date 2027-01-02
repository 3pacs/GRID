"""The research-card screen's read side: what the D1 card record holds, for a reader (GRID #1131, item 7).

``analysis/d1_card_record.py`` appends one line per card version to ``<D1 run dir>/research_cards/runs-<date>.jsonl``.
This module reads those files and shapes them for ``GET /api/v1/research/cards``. It opens files read-only. It writes
nothing, reads no price store and no outcome, ranks nothing and recommends nothing.

**What it covers.** The newest :data:`FILES` files of the record, which is about two trading weeks; the response names
the first and last. Each card shows its last recorded version there. A version counts as recorded only once its run
ended ``OK``, as in ``d1_card_record.recorded``.

**What it refuses.** If any of those files does not verify as an unbroken chain, no card is served: a reader could not
tell what the broken record held. The same holds for a line that hashes but is not a card record's (:func:`_index`), a
run with two starts or two ends, a link or another thing that is not a plain file, and a file or line past its size
limit. A last line that is still being written is not a break. It belongs to a run that has not ended, so it is left
out.

**Order.** Events with no day 0 yet, then the newest day 0, and the newest filing within a day. Cards are not ranked in
D1 v1, and the order says nothing about them.

**Stale.** The record is stale when no run has ended ``OK`` since the last regular session's 20:15 New York time, the
hour of the card timer, once :data:`GRACE` has passed.
"""

from __future__ import annotations

import json
import os
import re
import stat
import threading
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, BinaryIO

from analysis import d1_card_record as CR
from analysis import d1_research_cards as RC
from analysis import d1_selection as S
from ingestion.d1_forward import store as ST

FILES = 10
RUN_AT = time(20, 15)
#: The card unit's own time limit (90 minutes) and then some.
GRACE = timedelta(hours=2)
KINDS = (RC.CARD, RC.ABSTENTION)
#: The kinds of line ``d1_card_record.record`` writes.
LINES = ("run_start", "card", "run_end")
#: A day's file holds under two thousand cards of about 5 kB. Past these a file is not one of the record's.
MAX_FILE = 64 * 1024 * 1024
MAX_LINE = 1024 * 1024
#: Where the card unit keeps the record on the live host (``grid-d1-research-cards.service.template``).
DEFAULT_RUN_DIR = "/data/grid_v4/d1-forward"
CARD_ID = re.compile(r"d1-card:\d{10}-\d{2}-\d{6}")
_CIK = re.compile(r"/edgar/data/(\d+)/")

_lock = threading.Lock()
_cache: dict[Path, tuple[tuple[int, ...], dict]] = {}


class RecordBroken(RuntimeError):
    """A file of the record does not verify."""


class RecordChanged(RuntimeError):
    """A file of the record was rewritten while it was read, twice."""


# ------------------------------------------------------------------------------------------------- the files


def _open(path: Path) -> BinaryIO:
    """The file at ``path`` itself, for reading: never through a link, and only a plain file."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise RecordBroken(f"{path.name}: not a plain file")
    return os.fdopen(fd, "rb")


def _stamp(stream: BinaryIO) -> tuple[int, ...]:
    """What identifies one state of an open file. The change time moves on every write, even one of the same size."""
    st = os.fstat(stream.fileno())
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def _snapshot(stream: BinaryIO, name: str) -> tuple[tuple[int, ...], bytes]:
    """The open file's bytes and the stamp they belong to. A file that only grew meanwhile is the record being written:
    the bytes up to its first size stand, and their chain is checked. Any other change is read once more."""
    for _ in range(2):
        before = _stamp(stream)
        if before[2] > MAX_FILE:
            raise RecordBroken(f"{name}: larger than a day's record can be")
        stream.seek(0)
        data = stream.read(before[2])
        after = _stamp(stream)
        if len(data) == before[2] and (after == before or after[2] > before[2]):
            return before, data
    raise RecordChanged(name)


# ------------------------------------------------------------------------------------------------- the lines


def _constant(name: str) -> None:
    raise ValueError(f"{name} is not a value a record holds")


def _loads(raw: bytes) -> dict:
    return json.loads(raw, parse_constant=_constant)


def _need(ok: bool) -> None:
    if not ok:
        raise ValueError("not the shape of a card record")


def _aware(value: Any) -> str:
    """``value``, when it is a time with its zone."""
    _need(isinstance(value, str) and datetime.fromisoformat(value).utcoffset() is not None)
    return value


def _text(value: Any) -> None:
    _need(isinstance(value, str))


def _count(value: Any) -> None:
    _need(isinstance(value, int) and not isinstance(value, bool))


def _number(value: Any) -> None:
    """A finite number written as text, which is how a card states one."""
    _need(isinstance(value, str))
    try:
        _need(Decimal(value).is_finite())
    except InvalidOperation:
        _need(False)


def _https(value: Any) -> None:
    _need(isinstance(value, str) and value.startswith("https://"))


@dataclass(frozen=True)
class _Maybe:
    """A field that may be absent or ``null``."""

    shape: Any


_IDS = _Maybe([_text])
_STATED = {"state": _text}
#: Every field of a card's body that the list or the view (``pwa/src/views/ResearchCards.jsx``) takes apart or prints.
#: A list of one shape is a list of that shape. A field the view starts to use belongs here too.
BODY = {
    "mechanism": {"family": _Maybe(_text), "items": _IDS, "chain": [{**_STATED, "step": _text, "because": _IDS}],
                  "counterexamples": [{"kind": _text, "ids": _IDS}]},
    "already_moved": {**_STATED, "value": _Maybe(_number), "basis": _text},
    "abstention": {"reasons": [{"reason": _text}]},
    "catalyst": {"filing_acceptance": _Maybe(_aware)},
    "instrument": {"ids": _IDS},
    "priced_in": {"value": _text, "basis": _text},
    "outcome": {"status": _text},
    "horizons": [{"label": _text}],
    "invalidation": [{**_STATED, "condition": _text, "basis": _Maybe(_text)}],
    "competing_explanations": [{**_STATED, "explanation": _text}],
    "observations": [{"version_id": _text, "url": _Maybe(_https), "first_public": _Maybe(_aware),
                      "content_sha256": _Maybe(_text)}],
    "inferred_links": _Maybe([{"link_id": _text, "kind": _text, "ids": _IDS, "known_at": _Maybe(_aware),
                               "effective": _Maybe({"value": _Maybe(_text)})}]),
    "freshness": _Maybe({"latency_us": _Maybe({k: _Maybe(_count) for k in (
        "first_public_to_retrieved", "retrieved_to_stored", "stored_to_link")})}),
}


def _check(value: Any, shape: Any) -> None:
    """``value`` has ``shape``, or ``ValueError``. Fields the shape does not name are left alone."""
    if isinstance(shape, _Maybe):
        if value is not None:
            _check(value, shape.shape)
    elif isinstance(shape, dict):
        _need(isinstance(value, dict))
        for key, part in shape.items():
            _need(key in value or isinstance(part, _Maybe))
            _check(value.get(key), part)
    elif isinstance(shape, list):
        _need(isinstance(value, list))
        for part in value:
            _check(part, shape[0])
    else:
        shape(value)


def _row(r: Mapping[str, Any]) -> dict:
    """One card version as the list shows it. A field the card does not state is ``None``."""
    b = r["body"]
    _check(b, BODY)
    _check(r, {"card_id": _text, "version_id": _text, "supersedes": _Maybe(_text), "day0": _Maybe(_text),
               "outcome_window_opens": _Maybe(_aware), "read": {"cutoff": _aware}})
    _need(CARD_ID.fullmatch(r["card_id"]) is not None and r["card_kind"] in KINDS)
    if r.get("day0") is not None:
        date.fromisoformat(r["day0"])
    seen = (b.get("observations") or [{}])[-1]  # the newest version of the filing
    cik = _CIK.search(seen.get("url") or "")
    moved = b["already_moved"]
    mech = b["mechanism"]
    return {
        "card_id": r["card_id"], "version_id": r["version_id"], "kind": r["card_kind"],
        "family": mech.get("family"), "items": mech.get("items"),
        "day0": r.get("day0"), "first_public": b["catalyst"].get("filing_acceptance"),
        "filer_cik": cik.group(1) if cik else None, "source_url": seen.get("url"),
        "instrument_ids": b["instrument"].get("ids") or [],
        "already_moved": {"state": moved["state"], "value": moved.get("value"), "basis": moved["basis"]},
        "reasons": [x["reason"] for x in b["abstention"]["reasons"]],
        "chain": [{"step": c["step"], "state": c["state"]} for c in mech["chain"]],
        "contradictions": len(mech["counterexamples"]),
        "cutoff": r["read"]["cutoff"], "supersedes": r.get("supersedes"), "run_id": r["run_id"],
        "outcome_window_opens": r.get("outcome_window_opens"),
    }


def _index(path: Path, data: bytes) -> dict:
    """A record file's runs that ended ``OK`` and their card versions, each with where its line is. Verified first.

    Every line must then be one a card run writes: this producer's, inside one open run, with the fields the screen
    shows. A record that hashes but says something else is refused as a whole, like a broken one."""
    prev, seq, at = ST.GENESIS, 0, 0
    cards: list[dict] = []
    runs: dict[str, dict] = {}
    for raw in data[:data.rfind(b"\n") + 1].split(b"\n")[:-1]:
        where = f"{path.name}: line {seq + 1}"
        if len(raw) > MAX_LINE:
            raise RecordBroken(f"{where} is longer than a card can be")
        try:
            line = _loads(raw)
            sha = line.pop("sha256")
            good = ST._line_sha(line) == sha and line["prev_sha256"] == prev and line["seq"] == seq + 1
        except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
            good = False
        if not good:
            raise RecordBroken(f"{where} does not verify")
        prev, seq = sha, seq + 1
        try:
            kind, run_id = line["kind"], line["run_id"]
            _need(line["producer"] == CR.PRODUCER and kind in LINES and isinstance(run_id, str))
            run = runs.get(run_id)
            if kind == "run_start":
                _need(run is None)
                runs[run_id] = {"run_id": run_id, "cutoff": _aware(line["cutoff"]), "ended": None, "ok": False}
            else:
                _need(run is not None and run["ended"] is None)
            if kind == "card":
                cards.append({"row": _row(line), "path": path, "at": at, "size": len(raw), "sha256": sha})
            elif kind == "run_end":
                run["ok"] = line["status"] == "OK"
                run["ended"] = _aware(line["ended_db"]) if run["ok"] else line.get("ended_db") or "not stated"
        except (ValueError, KeyError, TypeError, AttributeError):
            raise RecordBroken(f"{where} is not a line of a card run") from None
        at += len(raw) + 1
    ends = {i: r["ended"] for i, r in runs.items() if r["ok"]}
    cards = [c for c in cards if c["row"]["run_id"] in ends]
    for c in cards:
        end, opens = ends[c["row"]["run_id"]], c["row"]["outcome_window_opens"]
        c["row"]["recorded_at"] = end
        c["row"]["recorded_before_outcomes"] = None if opens is None else CR._t(end) < CR._t(opens)
    return {"cards": cards, "run_ids": set(runs),
            "runs": [{k: r[k] for k in ("run_id", "cutoff", "ended")} for r in runs.values() if r["ok"]]}


def _indexed(path: Path) -> dict:
    """:func:`_index`, kept while the file is the same one, unchanged: an ended day's file never changes."""
    with _open(path) as stream:
        with _lock:
            hit = _cache.get(path)
        if hit and hit[0] == _stamp(stream):
            return hit[1]
        stamp, data = _snapshot(stream, path.name)
    got = _index(path, data)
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
        if folder.is_symlink():
            raise RecordBroken("its folder is a link")
        if not folder.is_dir():
            return none("not_initialized", "no card record on this host")
        paths = CR._files(Path(run_dir))[-FILES:]
        with _lock:
            for gone in set(_cache) - set(paths):
                del _cache[gone]
        indexes = [_indexed(p) for p in paths]
        if sum(len(i["run_ids"]) for i in indexes) != len(set().union(*(i["run_ids"] for i in indexes))):
            raise RecordBroken("one run is in two files")
    except RecordChanged:
        return none("unreadable", "the card record changed while it was read")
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
    with _open(last["path"]) as stream:
        stream.seek(last["at"])
        raw = stream.read(last["size"])
    try:
        line = _loads(raw)
        sha = line.pop("sha256")
        good = sha == last["sha256"] and ST._line_sha(line) == sha
    except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
        good = False
    if not good:
        raise RecordBroken(f"{last['path'].name}: the line of {card_id} changed after it was verified")
    return {**{k: state[k] for k in _META}, "research_only": True, "card": last["row"], "body": line["body"],
            "read": line["read"], "line": {"file": last["path"].name, "seq": line["seq"], "sha256": sha},
            "versions": [{k: v["row"][k] for k in ("version_id", "kind", "cutoff", "recorded_at", "reasons")}
                         for v in versions]}
