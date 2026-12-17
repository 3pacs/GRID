"""A durable, append-only record of D1 research cards, written before any outcome exists (GRID #1131, item 4).

#1131's fourth acceptance item asks that every candidate, rejection and exclusion be recorded under stable ids
before outcomes. ``analysis/d1_research_cards.py`` builds the records (a ``CARD`` or an ``ABSTENTION`` per 8-K
event) but prints them, and stdout is not a record. This module writes them where the forward-D1 producers already
keep their evidence: a run record, ``<GRID_D1_RUN_DIR>/research_cards/runs-<New York date>.jsonl``, written by
``store.RunLog``. Every line is fsynced as it is written and is hash-chained to the one before it (``seq``,
``prev_sha256``, ``sha256``). The producer's run lock keeps two writers apart, and the daily morning check
already verifies every producer directory's chain, so a broken record turns that check red.

**Why a run record and not a table.** The decision log that item 4 already rests on is a run record of this same
kind. A table would need its own durable-visibility receipt: the receipt trigger names exactly three stores, and its
DDL is applied byte for byte from a pinned file, so adding a store is a reviewed migration of its own. This record
needs no DDL, no role and no grant. If a table is wanted later, the lines here are its rows, one for one.

**Lines.** A run writes ``run_start`` (the cutoff, the database clock, the accepted producers and the code
identity), one ``card`` line per new card version, and ``run_end`` (the database clock after the last line was
fsynced, the counts and ``OK``). A ``card`` line holds the card id, version id, kind, the version it supersedes,
day 0, the time the outcome window opens, and the card's canonical body and ``read`` section, as printed.

**Write once, corrections as new versions.** A card version is written only if it differs from the last version
recorded for that card. A changed card is a new line that names the version it supersedes; nothing is rewritten
or deleted. A file whose chain does not verify stops the run before it writes a line.

**Cutoffs never go back.** ``supersedes`` is record order, so it means "knew more" only if each run reads at a
cutoff no earlier than the runs before it. A run whose cutoff is earlier than the latest cutoff of a run that ended
``OK`` is refused before it writes a line (review note 2 on #1747). A replay of an earlier cutoff belongs on stdout,
without ``--record``. The same cutoff again is allowed, and writes only what changed.

**Before outcomes.** A card version counts as recorded only once its run has an ``OK`` ``run_end``; until then it
is not recorded, and the next run writes it again. Its ``recorded_at`` is that run's ``ended_db``, the database
clock after every line was on disk. It was recorded **before outcomes** when ``recorded_at`` is before the outcome
window opens: 09:30 New York of the first session after day 0. Every registered horizon enters at that open (§5.1),
so no price that any outcome reads exists before it. A card with no day 0 (an event not decided by the cutoff) has
no outcome window, and this is shown as ``None``. Reading this record reads no price and no outcome.

**Limits.** The chain shows any edit, insertion or removal inside a file, but not a cut at the end of a file
or a whole file removed. A run's ``run_end`` names its counts, so a cut inside a run shows; a cut after a run's
``run_end`` removes whole runs and does not. The record is evidence on the host's disk, as the decision log is.

**Command** (read-only; it prints what is recorded)::

    python -m analysis.d1_card_record [--run-dir DIR]

Writing is ``python -m analysis.d1_research_cards ... --record``. Running it on the live host is the owner's step.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, date, datetime, time
from pathlib import Path
from typing import Any

from analysis import d1_selection as S
from ingestion.d1_forward import store as ST

PRODUCER = "research_cards"
RECORD_VERSION = "d1-card-record-v1"
OPEN = time(9, 30)


class CardRecordError(RuntimeError):
    """The record cannot be written or read honestly (a broken chain, a cutoff after the database clock)."""


def _t(v: str) -> datetime:
    return datetime.fromisoformat(v).astimezone(UTC)


def _iso(t: datetime | None) -> str | None:
    return None if t is None else ST._iso(t)


def outcome_window_opens(day0: date | str | None, cal: S.Calendar | None = None) -> datetime | None:
    """09:30 New York of the first session after ``day0``: entry for every registered horizon (§5.1), so the
    earliest instant any outcome price can exist. None without a day 0."""
    if day0 is None:
        return None
    d = date.fromisoformat(day0) if isinstance(day0, str) else day0
    nxt = S.next_session(d, cal or S.RegularCalendar())
    return datetime.combine(nxt, OPEN, S.ET).astimezone(UTC)


def _files(root: Path) -> list[Path]:
    return sorted((Path(root) / PRODUCER).glob("runs-*.jsonl"))


def _lines(root: Path) -> tuple[list[dict], list[str]]:
    """Every line of the record, file by file in date order, and why any file does not verify (then no lines)."""
    problems: list[str] = []
    lines: list[dict] = []
    for path in _files(root):
        try:
            errs = ST.verify_chain(path)
        except (ValueError, KeyError, TypeError) as exc:  # a line that is not JSON
            errs = [f"not a run-record file: {type(exc).__name__}"]
        if errs:
            problems.append(f"{path.name}: {errs[0]}")
            continue
        lines += [json.loads(x) for x in path.read_text(encoding="ascii").splitlines() if x.strip()]
    return ([], problems) if problems else (lines, [])


def _ok_ends(lines: Sequence[Mapping[str, Any]]) -> dict[str, Mapping[str, Any]]:
    return {r["run_id"]: r for r in lines if r.get("kind") == "run_end" and r.get("status") == "OK"}


def last_cutoff(lines: Sequence[Mapping[str, Any]]) -> datetime | None:
    """The latest cutoff of a run that ended ``OK`` (None before the first one)."""
    ends = _ok_ends(lines)
    cut = [_t(r["cutoff"]) for r in lines if r.get("kind") == "run_start" and r.get("run_id") in ends]
    return max(cut) if cut else None


def recorded(root: Path) -> tuple[dict[str, list[dict]], list[str]]:
    """Every recorded card version, by card id, in record order; and the problems that withheld the record.

    A file whose chain does not verify withholds **everything**: the caller cannot tell what a broken record held.
    Lines of a run with no ``OK`` ``run_end`` are not recorded. Each version carries ``recorded_at`` (its run's
    ``ended_db``), ``outcome_window_opens`` and ``before_outcome_window`` (None with no day 0)."""
    lines, problems = _lines(root)
    if problems:
        return {}, problems
    return _versions(lines), []


def _versions(lines: Sequence[Mapping[str, Any]]) -> dict[str, list[dict]]:
    ends = _ok_ends(lines)
    out: dict[str, list[dict]] = {}
    for r in lines:
        if r.get("kind") != "card" or r.get("run_id") not in ends:
            continue
        end = ends[r["run_id"]]
        at = _t(end["ended_db"])
        opens = _t(r["outcome_window_opens"]) if r.get("outcome_window_opens") else None
        out.setdefault(r["card_id"], []).append({
            "card_id": r["card_id"], "version_id": r["version_id"], "card_kind": r["card_kind"],
            "supersedes": r.get("supersedes"), "day0": r.get("day0"), "run_id": r["run_id"],
            "line_sha256": r["sha256"], "run_end_sha256": end["sha256"],
            "recorded_at": at, "outcome_window_opens": opens,
            "before_outcome_window": None if opens is None else at < opens,
        })
    return out


def record(root: Path, records: Sequence[Mapping[str, Any]], *, run_id: str, cutoff: datetime,
           db_now: Callable[[], datetime], code: Mapping[str, Any], accepted: Sequence[str],
           cal: S.Calendar | None = None, clock: Callable[[], datetime] | None = None) -> dict:
    """Append every card version not already the last one recorded for its card (module docstring). Returns the
    counts. Raises :class:`CardRecordError` before writing any line if the record is broken, the cutoff is earlier
    than the latest recorded run's or after the database clock; ``store.Busy`` if another run holds the lock."""
    with ST.RunLog(root, PRODUCER, RECORD_VERSION, run_id, clock=clock) as log:
        lines, problems = _lines(root)  # read under the run lock
        if problems:
            raise CardRecordError("the card record does not verify: " + "; ".join(problems))
        prior = _versions(lines)
        last = last_cutoff(lines)
        if last is not None and cutoff < last:
            raise CardRecordError(f"the cutoff {cutoff.isoformat()} is earlier than the latest recorded cutoff "
                                  f"{last.isoformat()}; supersedes is record order, so cutoffs never go back")
        started = db_now()
        if cutoff > started:
            raise CardRecordError(f"the cutoff {cutoff.isoformat()} is after the database clock {started.isoformat()}")
        log.write("run_start", cutoff=_iso(cutoff), started_db=_iso(started), accepted_producers=list(accepted),
                  code=dict(code), records=len(records))
        counts: Counter = Counter()
        for r in records:
            last = (prior.get(r["card_id"]) or [None])[-1]
            if last is not None and last["version_id"] == r["version_id"]:
                counts["unchanged"] += 1
                continue
            day0 = r["body"]["catalyst"]["day0"]
            log.write("card", card_id=r["card_id"], version_id=r["version_id"], card_kind=r["kind"],
                      supersedes=None if last is None else last["version_id"], day0=day0,
                      outcome_window_opens=_iso(outcome_window_opens(day0, cal)), body=r["body"], read=r["read"])
            counts["written"] += 1
            counts["superseding" if last is not None else "new"] += 1
        ended = db_now()
        result = {"written": counts["written"], "new": counts["new"], "superseding": counts["superseding"],
                  "unchanged": counts["unchanged"]}
        log.write("run_end", started_db=_iso(started), ended_db=_iso(ended), status="OK", **result)
    return {"run_id": run_id, "recorded_at": _iso(ended), **result}


def _timing(v: Mapping[str, Any] | None) -> str:
    if v is None or v["before_outcome_window"] is None:
        return "NO_DAY0"
    return "BEFORE" if v["before_outcome_window"] else "NOT_BEFORE"


def summary(versions: Mapping[str, Sequence[Mapping[str, Any]]]) -> dict:
    """Counts only: cards, versions, each card's first version by kind and by whether it was recorded before its
    outcome window opened, and the same for each card's first version **with a day 0** (review note 1 on #1747).

    A card is usually first recorded before it is decided, with no day 0; the first dated version says whether the
    decided card was on record before its window opened. A card never dated counts ``NO_DAY0`` in both."""
    first = [v[0] for v in versions.values() if v]
    dated = [next((x for x in v if x["before_outcome_window"] is not None), None) for v in versions.values() if v]
    return {"cards": len(versions), "versions": sum(len(v) for v in versions.values()),
            "first_version_by_kind": dict(sorted(Counter(f["card_kind"] for f in first).items())),
            "first_version_vs_outcome_window": dict(sorted(Counter(_timing(f) for f in first).items())),
            "first_dated_version_vs_outcome_window": dict(sorted(Counter(_timing(d) for d in dated).items()))}


def main(argv: Iterable[str] | None = None, *, out: Any = None) -> int:
    p = argparse.ArgumentParser(prog="python -m analysis.d1_card_record", description=__doc__.split("\n")[0])
    p.add_argument("--run-dir", type=Path, default=None, help="the forward-D1 run-record root (GRID_D1_RUN_DIR)")
    a = p.parse_args(list(argv) if argv is not None else None)
    out = out or sys.stdout
    root = a.run_dir or ST.run_dir()
    versions, problems = recorded(root)
    line = {"kind": "card_record", "producer": PRODUCER, "record_version": RECORD_VERSION, "problems": problems,
            "summary": summary(versions)}
    out.write(json.dumps(line, sort_keys=True) + "\n")
    return 0 if not problems else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
