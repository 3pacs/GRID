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

**Off-host anchor (review note 3 on #1747).** On its own disk the record cannot prove it was not rewritten
whole, with every hash recomputed. So each run's end is posted through the agent hub (the ``agent-report``
wrapper), which lands it in the private vault's git history, outside the database and outside the run directory.
A post holds only the run id, the ``run_end`` sha256 and the number of card lines written: no ticker, card or
value. A run counts as handed over only when the wrapper prints its ``sent`` line for the post's slug (the
wrapper exits 0 even when it only spooled the post). This host then notes the delivery in its own run record,
``research_cards_witness``, and never posts that run again; a failed post stays pending and is posted next time.
A delivery note is this host's claim, not proof: :func:`check_anchors` compares the record's run ends with the
anchors read from the vault. A run whose anchor names another hash was rewritten after it was anchored, even if
it was posted again with its new hash (the earlier anchor still holds the old one).

The anchor proves a hash, and the time the hub received it (its ``created_at``, the hub's clock): the cards of a
run are proven recorded before their outcome window only if the hub had the run's hash before that window opened.
``--check-vault`` counts the cards whose record says "before" but whose anchor does not prove it
(``unproven_cards``): those of runs anchored too late (``anchored_late``) and those of runs not anchored at all
(``not_anchored``). It reports them and does not fail on them: a hub outage makes them too. A report that says
cards were "recorded before outcomes" should count only ``proven_before_window`` and show the rest beside it.

**Command** (it prints what is recorded, and how many run ends wait for the hub)::

    python -m analysis.d1_card_record [--run-dir DIR]
    python -m analysis.d1_card_record --witness [--reporter agent-report]   # post the pending run ends
    python -m analysis.d1_card_record --check-vault VAULT_CLONE             # compare run ends with the anchors

Writing is ``python -m analysis.d1_research_cards ... --record``. Running it on the live host is the owner's step.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tempfile
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, date, datetime, time
from pathlib import Path
from typing import Any

from analysis import d1_selection as S
from ingestion.d1_forward import store as ST

PRODUCER = "research_cards"
RECORD_VERSION = "d1-card-record-v1"
WITNESS = "research_cards_witness"  # this host's notes of run ends handed to the hub
WITNESS_AGENT = "d1-card-record"
ANCHOR_SCHEMA = "d1-card-record-anchor/1"
_ANCHOR = re.compile(r"d1-card-record-anchor/1 run_id=(\S+) run_end_sha256=([0-9a-f]{64}) written=(\d+)")
_CREATED = re.compile(r"\A---\n(?:.*\n)*?created_at: *(\S+) *\n(?:.*\n)*?---\n")  # the hub's front matter
ANCHORED, MISMATCH, UNANCHORED, UNKNOWN_RUN = "ANCHORED", "MISMATCH", "UNANCHORED", "UNKNOWN_RUN"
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


# ------------------------------------------------------------------------------------------------ off-host anchor


def run_ends(root: Path) -> tuple[list[dict], list[str]]:
    """Every run that ended ``OK``, in record order: its id, ``run_end`` sha256 and card lines written."""
    lines, problems = _lines(root)
    if problems:
        return [], problems
    return [{"run_id": r["run_id"], "run_end_sha256": r["sha256"], "written": int(r.get("written") or 0)}
            for r in lines if r.get("kind") == "run_end" and r.get("status") == "OK"], []


def slug_of(run_id: str) -> str:
    return f"card-record-{run_id}"


def anchor_line(run: Mapping[str, Any]) -> str:
    return f"{ANCHOR_SCHEMA} run_id={run['run_id']} run_end_sha256={run['run_end_sha256']} written={run['written']}"


def anchor_body(run: Mapping[str, Any]) -> str:
    """The hub post for one run end: the anchor line and what it is, nothing else (no ticker, card or value)."""
    return ("# D1 card record: run end anchor\n\n"
            f"```\n{anchor_line(run)}\n```\n\n"
            "This post is the off-host copy of one research-card run's end hash (GRID #1131). It holds no ticker, "
            "card or value. Compare it with `python -m analysis.d1_card_record --check-vault` on the host.\n")


def delivered(root: Path) -> tuple[dict[str, dict], list[str]]:
    """This host's delivery notes, by run id, and why the witness record does not verify (then no notes)."""
    problems: list[str] = []
    notes: dict[str, dict] = {}
    for path in sorted((Path(root) / WITNESS).glob("runs-*.jsonl")):
        try:
            errs = ST.verify_chain(path)
        except (ValueError, KeyError, TypeError) as exc:
            errs = [f"not a run-record file: {type(exc).__name__}"]
        if errs:
            problems.append(f"{path.name}: {errs[0]}")
            continue
        for x in path.read_text(encoding="ascii").splitlines():
            if x.strip():
                r = json.loads(x)
                if r.get("kind") == "delivered":
                    notes.setdefault(r["run_id"], r)
    return ({}, problems) if problems else (notes, [])


def pending(root: Path) -> tuple[list[dict], list[str]]:
    """Run ends with no delivery note, in record order; and the problems of either record."""
    ends, p1 = run_ends(root)
    notes, p2 = delivered(root)
    if p1 or p2:
        return [], p1 + p2
    return [r for r in ends if r["run_id"] not in notes], []


Reporter = Callable[[str, str, Path], str]


def reporter_command(cmd: str) -> Reporter:
    """A reporter that runs ``<cmd> <agent> <slug> <body>`` and returns its output, or ``""`` when it exits
    nonzero or cannot run."""

    def report(agent: str, slug: str, body: Path) -> str:
        try:
            done = subprocess.run([cmd, agent, slug, str(body)], capture_output=True, text=True, timeout=120,
                                  check=False)
        except (OSError, subprocess.SubprocessError):
            return ""
        return (done.stdout or "") + (done.stderr or "") if done.returncode == 0 else ""

    return report


def deliver(root: Path, reporter: Reporter, *, run_id: str) -> dict:
    """Post every pending run end to the hub, oldest first (module docstring). A post counts only when the
    reporter's output has its ``sent`` line for that slug; then a ``delivered`` note is written. Raises
    :class:`CardRecordError` if either record does not verify; ``store.Busy`` if another delivery runs."""
    with ST.RunLog(root, WITNESS, RECORD_VERSION, run_id) as log:
        todo, problems = pending(root)  # read under the witness lock
        if problems:
            raise CardRecordError("the card record or its witness notes do not verify: " + "; ".join(problems))
        sent, failed = [], []
        with tempfile.TemporaryDirectory() as tmp:
            for r in todo:
                slug = slug_of(r["run_id"])
                body = Path(tmp) / f"{slug}.md"
                body.write_text(anchor_body(r), encoding="ascii")
                out = reporter(WITNESS_AGENT, slug, body)
                line = next((x for x in out.splitlines() if f"agent-report sent: {WITNESS_AGENT}/{slug} " in x),
                            None)
                if line is None:
                    failed.append(r["run_id"])
                    continue
                log.write("delivered", run_id=r["run_id"], run_end_sha256=r["run_end_sha256"],
                          written=r["written"], via="hub", slug=slug, sent_line=line.strip())
                sent.append(r["run_id"])
    return {"delivered": sent, "failed": failed}


def _created_at(text: str) -> datetime | None:
    """The hub's ``created_at`` from a post's front matter (the hub's clock, not this host's); None if absent or
    not a UTC instant."""
    m = _CREATED.match(text)
    if m is None:
        return None
    try:
        t = datetime.fromisoformat(m.group(1))
    except ValueError:
        return None
    return t.astimezone(UTC) if t.tzinfo is not None else None


def parse_anchors(texts: Iterable[str]) -> list[dict]:
    """Every anchor line in ``texts`` (the vault's copies of the hub posts), with the post's hub ``created_at``."""
    out = []
    for t in texts:
        created = _created_at(t)
        out += [{"run_id": m.group(1), "run_end_sha256": m.group(2), "written": int(m.group(3)),
                 "created_at": created} for m in _ANCHOR.finditer(t)]
    return out


def _cards_by_run(root: Path) -> dict[str, list[dict]]:
    lines, _problems = _lines(root)
    out: dict[str, list[dict]] = {}
    for v in _versions(lines).values():
        for x in v:
            out.setdefault(x["run_id"], []).append(x)
    return out


def _anchor_timing(anchored_at: datetime | None, cards: Sequence[Mapping[str, Any]]) -> dict:
    """What the anchor proves about time (note 2 on #1750). The record's own clock claims a card was recorded
    before its outcome window opened; the anchor proves it only if the hub received the run end's hash before
    then. ``unproven`` counts the cards whose claim the anchor does not back (a late post, a hub outage, or a
    record written after the fact)."""
    claimed = [c for c in cards if c["before_outcome_window"]]
    proven = [c for c in claimed if anchored_at is not None and anchored_at < c["outcome_window_opens"]]
    return {"anchored_at": _iso(anchored_at), "cards": len(cards), "claimed_before_window": len(claimed),
            "proven_before_window": len(proven), "unproven": len(claimed) - len(proven)}


def check_anchors(root: Path, texts: Iterable[str]) -> dict:
    """Each OK run end against the anchors: ``ANCHORED`` (an anchor holds its hash), ``MISMATCH`` (an anchor of
    its run id holds another hash: the record changed after it was anchored) or ``UNANCHORED``; and anchors of a
    run the record does not have (``UNKNOWN_RUN``: a run removed). ``intact`` only if every run is anchored and
    nothing mismatches or is unknown."""
    ends, problems = run_ends(root)
    anchors = parse_anchors(texts)
    cards = _cards_by_run(root) if not problems else {}
    by_run: dict[str, set[str]] = {}
    for a in anchors:
        by_run.setdefault(a["run_id"], set()).add(a["run_end_sha256"])
    runs = []
    for r in ends:
        held = by_run.get(r["run_id"], set())
        state = (MISMATCH if held - {r["run_end_sha256"]} else ANCHORED if r["run_end_sha256"] in held
                 else UNANCHORED)
        # Only an ANCHORED run is timed, and every anchor of an ANCHORED run holds its current hash.
        times = [a["created_at"] for a in anchors if a["run_id"] == r["run_id"] and a["created_at"] is not None]
        at = min(times) if times and state == ANCHORED else None
        runs.append({**r, "state": state, "timing": _anchor_timing(at, cards.get(r["run_id"], []))})
    known = {r["run_id"] for r in ends}
    unknown = sorted(set(by_run) - known)
    counts = Counter(r["state"] for r in runs)
    if unknown:
        counts[UNKNOWN_RUN] = len(unknown)
    return {"problems": problems, "runs": runs, "unknown_runs": unknown, "counts": dict(sorted(counts.items())),
            "intact": not problems and not unknown and all(r["state"] == ANCHORED for r in runs),
            "unproven_cards": sum(r["timing"]["unproven"] for r in runs)}


def vault_texts(vault: Path) -> list[str]:
    """The vault's copies of this record's hub posts: ``00-Agent-Reports/<day>/d1-card-record__*``, and the same files
    after the vault's archive moved them unchanged to ``00-Agent-Reports/_Archive/<month>/<day>/``.

    Every file is read, in both places. A run posted twice is never reduced to one copy here: two anchors that differ
    must both reach :func:`check_anchors`."""
    reports = Path(vault) / "00-Agent-Reports"
    name = f"{WITNESS_AGENT}__*card-record-*.md"
    paths = {*reports.glob(f"*/{name}"), *reports.glob(f"_Archive/*/*/{name}")}
    return [p.read_text(encoding="utf-8") for p in sorted(paths)]


def main(argv: Iterable[str] | None = None, *, out: Any = None, reporter: Reporter | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m analysis.d1_card_record", description=__doc__.split("\n")[0])
    p.add_argument("--run-dir", type=Path, default=None, help="the forward-D1 run-record root (GRID_D1_RUN_DIR)")
    p.add_argument("--witness", action="store_true", help="post every pending run end to the agent hub")
    p.add_argument("--reporter", default="agent-report", help="the agent-report wrapper (default: on PATH)")
    p.add_argument("--check-vault", type=Path, default=None, help="a vault clone: compare run ends with anchors")
    a = p.parse_args(list(argv) if argv is not None else None)
    out = out or sys.stdout
    root = a.run_dir or ST.run_dir()
    versions, problems = recorded(root)
    waiting, wproblems = pending(root)
    line: dict[str, Any] = {"kind": "card_record", "producer": PRODUCER, "record_version": RECORD_VERSION,
                            "problems": problems, "summary": summary(versions),
                            "witness": {"pending": len(waiting), "problems": wproblems}}
    rc = 0 if not problems and not wproblems else 1
    if a.witness:
        try:
            run_id = f"witness-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}"
            got = deliver(root, reporter or reporter_command(a.reporter), run_id=run_id)
            line["witness"].update(got)
            rc = rc or (1 if got["failed"] else 0)
        except (CardRecordError, ST.D1StoreError) as exc:
            line["witness"]["error"] = f"{type(exc).__name__}: {exc}"
            rc = 1
    if a.check_vault is not None:
        check = check_anchors(root, vault_texts(a.check_vault))
        line["anchors"] = {k: check[k] for k in ("counts", "unknown_runs", "intact", "problems", "unproven_cards")}
        line["anchors"]["not_anchored"] = [r["run_id"] for r in check["runs"] if r["state"] != ANCHORED]
        line["anchors"]["anchored_late"] = [r["run_id"] for r in check["runs"]  # note 1 on #1752
                                            if r["state"] == ANCHORED and r["timing"]["unproven"]]
        rc = rc or (0 if check["intact"] else 1)
    out.write(json.dumps(line, sort_keys=True, default=str) + "\n")
    return rc


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
