"""Forward D1: the morning check of the previous session (GRID #1129; the follow-up of the #1722 review).

Each weekday morning (07:00 New York time, ``grid-d1-morning-check.timer``) it checks the previous weekday S. If S is
not a regular session it says so and exits 0. Otherwise it checks, reading only:

1. **collector**: ``edgar_collector status --session S`` (ruling (c)): ``OK``, or ``FAILED``/``NOT_RUN`` and why.
2. **capture**: a scheduled ``daily`` capture of S ended ``OK`` or ``PARTIAL``, with its counts
   (``session_bar_missing``, ``failed``, ...).
3. **universe run**: S's ``snapshot`` ended ``OK`` with ``before_deadline: true``, and a ``decide`` ended ``OK`` with
   ``decision_log: true``.
4. **audit**: ``qualified_versions audit-run --session S`` is trusted (the decision log's ``run_start`` rests on the
   record, with ``dirty: false``), with ``tally``'s counts.
5. **records**: ``verify-records`` finds no broken chain, for every producer's run records.
6. **units**: no ``grid-d1-*`` unit has failed (``systemctl --state=failed``), this check's own unit excepted.
7. **reconcile**: the reconcile of S's calendar day ran (``OK`` or ``PARTIAL``), with its ``missed_by_polls``.
   One failure is not red: a day the SEC announced EDGAR closed though the market was open (:func:`edgar_closed`),
   such as 2026-12-24. Check 6 then excepts the reconcile unit too, once its journal shows that same run.
   It is also red while an earlier day's reconcile is owed (``reconcile_owed``): the SEC can publish an index late,
   and a ``PARTIAL`` run is tried again.
8. **raw size**: the size of each producer's ``raw/`` directory, as ``du`` counts it. Never red.

It needs no database and no writer password: every check reads the producers' run records under the D1 run
directory (``GRID_D1_RUN_DIR``), through the same functions the producers' own CLIs call. It never takes a producer's
lock and never writes a producer's record. Its only write is one JSON line per run to
``<run dir>/checks/morning-check.jsonl``, outside every producer's directory, so no producer, ``verify-records`` or
audit ever reads it.

**Red** is any failed check 1–7, a check that could not be read (an error fails closed), or the check itself
crashing (a bad argument, an import, the run directory, the log write): that is red item ``check``, texted the same
way, with exit 1 (2 for bad arguments). On red it prints a short
summary, sends it through the host's existing phone helper (``/home/grid/bin/push-anik``: the topic stays in that
helper's own file, never here) and exits 1, so the unit reads failed. Green days are quiet unless
``--notify-green``. ``--no-alert`` prints and logs only (hand runs).
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time as _time
import traceback
from collections.abc import Callable, Iterable, Mapping
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

# Run as the unit's program, an import that fails must still text (R1 of the #1726 review): main() reports it. Imported
# as a library, it raises as usual.
try:
    from analysis import d1_selection as S
    from ingestion.d1_forward import edgar_collector as EC
    from ingestion.d1_forward import price_capture as PC
    from ingestion.d1_forward import qualified_versions as QV
    from ingestion.d1_forward import reconcile_owed as RO
    from ingestion.d1_forward import store as ST
    from ingestion.d1_forward import universe_run as UR
except Exception as _exc:
    if __name__ != "__main__":
        raise
    _IMPORT_ERROR: BaseException | None = _exc
else:
    _IMPORT_ERROR = None

CHECK_VERSION = "d1-morning-check-v1"
CHECKS_DIR = "checks"  # not a producer's directory: no producer, verify-records or audit reads it
LOG_NAME = "morning-check.jsonl"
SELF_UNIT = "grid-d1-morning-check.service"
RECONCILE_UNIT = "grid-d1-edgar-reconcile.service"
PUSH_CMD = "/home/grid/bin/push-anik"  # the host's phone helper; it reads the topic from its own file
ENDED = ("OK", "PARTIAL")
RETRY_SECONDS = 2.0  # a check that raised is read once more: a producer may be appending a line
RUN_END = '"kind":"run_end"'  # how a run_end line reads in the compact, sorted-key records

#: The recorded instants of EDGAR filings: a poll's feed page and marks, and a fetched filing's acceptance.
EDGAR_INSTANTS = ("newest", "oldest", "high_water_before", "high_water_after", "acceptance_utc")

Systemctl = Callable[[list[str]], subprocess.CompletedProcess]
Journal = Callable[[str], subprocess.CompletedProcess]


@dataclass
class Item:
    name: str
    ok: bool
    detail: str
    data: dict = field(default_factory=dict)


# --------------------------------------------------------------------------------------------- the session


def previous_weekday(today: date) -> date:
    """The weekday before ``today`` (Friday, on a Monday)."""
    d = today - timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def today_new_york(now: datetime | None = None) -> date:
    return (now or datetime.now(UTC)).astimezone(S.ET).date()


# --------------------------------------------------------------------------------------------- the checks


@dataclass(frozen=True)
class Closure:
    """A failed reconcile that had nothing to read: which run, why, and the SEC announcement."""

    run_id: str
    why: str
    source: str


def _run_ends(root: Path, producer: str) -> list[dict]:
    """A producer's ``run_end`` lines, as ``store.read_records(root, producer, ["run_end"])`` gives them, streamed.

    A capture warm-up writes about a million lines to one file (551 MB on 2026-12-16), so lines are read one at a
    time and only those that name ``"kind":"run_end"`` are parsed (the records are written with compact,
    sorted-key JSON). The parsed line's own ``kind`` still decides."""
    out: list[dict] = []
    for path in sorted((Path(root) / producer).glob("runs-*.jsonl")):
        with open(path, encoding="ascii") as fh:
            for line in fh:
                if RUN_END in line:
                    rec = json.loads(line)
                    if rec.get("kind") == "run_end":
                        out.append(rec)
    return out


def check_collector(root: Path, session: date) -> Item:
    st = EC.session_status(root, session)
    data = {"status": st.status, "reason": st.reason, "closing_run_id": st.closing_run_id}
    return Item("collector", st.status == "OK", f"{st.status}: {st.reason}" if st.reason else st.status, data)


def check_capture(root: Path, session: date) -> Item:
    runs = [r for r in _run_ends(root, PC.PRODUCER)
            if r.get("mode") == "daily" and r.get("scheduled") is True and r.get("session") == session.isoformat()]
    keep = ("run_id", "status", "started_db", "ended_db", "before_deadline", "candidates", "requested", "answered",
            "stored_new", "failed", "no_bars", "later_versions", "restated_same")
    data = {"runs": [{**{k: r.get(k) for k in keep},
                      "session_bar_missing": len(r.get("session_bar_missing") or [])} for r in runs]}
    good = [r for r in runs if r.get("status") in ENDED]
    if not runs:
        return Item("capture", False, "no scheduled daily capture of the session", data)
    if not good:
        return Item("capture", False, "no scheduled capture ended OK or PARTIAL: "
                    + ", ".join(str(r.get("status")) for r in runs), data)
    first = good[0]
    return Item("capture", True, f"{first.get('status')}: session_bar_missing "
                f"{len(first.get('session_bar_missing') or [])}, failed {first.get('failed')}, "
                f"stored_new {first.get('stored_new')} ({len(runs)} scheduled run(s))", data)


def check_universe(root: Path, session: date) -> Item:
    ends = [r for r in _run_ends(root, UR.PRODUCER) if r.get("session") == session.isoformat()]
    snaps = [r for r in ends if r.get("mode") == "snapshot"]
    decides = [r for r in ends if r.get("mode") == "decide"]
    snap_ok = [r for r in snaps if r.get("status") == "OK" and r.get("before_deadline") is True]
    log = [r for r in decides if r.get("status") == "OK" and r.get("decision_log") is True]
    data = {"snapshots": [{k: r.get(k) for k in ("run_id", "status", "before_deadline", "source", "stored_new")}
                          for r in snaps],
            "decides": [{k: r.get(k) for k in ("run_id", "status", "decision_log", "events", "counts")}
                        for r in decides]}
    why = []
    if not snap_ok:
        why.append("no OK snapshot before D" if snaps else "no snapshot")
    if not log:
        why.append("no OK decide with decision_log" if decides else "no decide")
    if why:
        return Item("universe", False, "; ".join(why), data)
    return Item("universe", True, f"snapshot before D; decision log {log[0].get('run_id')}, "
                f"events {log[0].get('events')}", data)


def check_audit(root: Path, session: date, record_path: Path | None = None) -> Item:
    rec = QV.load(record_path)
    run_id = UR.decision_log(root, session)
    start = None if run_id is None else next(
        (r for r in ST.read_records(root, UR.PRODUCER, ["run_start"]) if r.get("run_id") == run_id), None)
    why = ["no decision log"] if start is None else QV.check_decide_run(rec, start)
    tally = QV.session_tally(root, session)
    data = {"run_id": run_id, "trusted": not why, "why": why,
            "dirty": None if start is None else (start.get("code") or {}).get("dirty"),
            "tally": {k: tally.get(k) for k in ("events", "by_class", "input_exclusions")}}
    return Item("audit", not why, "trusted" if not why else "not trusted: " + "; ".join(why), data)


def producer_dirs(root: Path) -> list[Path]:
    """Every directory under the run directory that holds run records (the check's own directory never does)."""
    return sorted(p for p in Path(root).iterdir() if p.is_dir() and p.name != CHECKS_DIR and any(p.glob("runs-*.jsonl")))


def check_records(root: Path) -> Item:
    broken: dict[str, list[str]] = {}
    files = 0
    for d in producer_dirs(root):
        for path in sorted(d.glob("runs-*.jsonl")):
            files += 1
            errs = ST.verify_chain(path)
            if errs:
                broken[str(path.relative_to(root))] = errs[:5]
    data = {"files": files, "broken": broken}
    if broken:
        return Item("records", False, "broken chain: " + ", ".join(sorted(broken)), data)
    return Item("records", True, f"{files} run-record file(s), none broken", data)


def _systemctl(args: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(["systemctl", *args], capture_output=True, text=True, timeout=60, check=False)


def _journal(invocation: str) -> subprocess.CompletedProcess:
    return subprocess.run(["journalctl", f"_SYSTEMD_INVOCATION_ID={invocation}", "--no-pager", "-o", "cat"],
                          capture_output=True, text=True, timeout=60, check=False)


def _not_that_run(closure: Closure, systemctl: Systemctl, journal: Journal) -> str | None:
    """Why the reconcile unit's failed state is not shown to be ``closure``'s run (None when it is).

    A start that fails before it writes a record (a refused gate, a lock wait that ran out) leaves the records as an
    earlier run left them. So the unit's last invocation must have exited 2, as the collector does for a run that
    ended ``FAILED``, and must have printed that run's id first. The unit then catches up any day still owed
    (``reconcile_owed``): those runs must have printed ``OK``. A catch-up that failed without printing (its lock wait
    ran out, or the list could not be read) makes the unit exit 3, so it is never excused."""
    got = systemctl(["show", RECONCILE_UNIT, "-p", "InvocationID", "-p", "ExecMainCode", "-p", "ExecMainStatus"])
    show = dict(line.split("=", 1) for line in got.stdout.splitlines() if "=" in line)
    if got.returncode != 0 or not show.get("InvocationID"):
        return "its last invocation could not be read"
    if (show.get("ExecMainCode"), show.get("ExecMainStatus")) != ("1", "2"):  # 1 is CLD_EXITED
        return f"its last invocation ended with code {show.get('ExecMainCode')}, status {show.get('ExecMainStatus')}"
    log = journal(show["InvocationID"])
    printed = []
    for line in log.stdout.splitlines() if log.returncode == 0 else ():
        if line.startswith("{") and '"run_id"' in line:
            try:
                printed.append(json.loads(line))
            except ValueError:
                continue
    runs = [(r.get("run_id"), r.get("status")) for r in printed]
    if runs[:1] != [(closure.run_id, "FAILED")]:
        return "its last invocation did not print that run first"
    if any(status != "OK" for _, status in runs[1:]):
        return "its last invocation also ran an earlier day, and that run did not end OK"
    return None


def check_units(systemctl: Systemctl = _systemctl, closure: Closure | None = None,
                journal: Journal = _journal) -> Item:
    """``closure`` explains a failed reconcile unit, if the unit's last invocation was that run: reported, not red."""
    got = systemctl(["list-units", "grid-d1-*", "--all", "--state=failed", "--no-legend", "--plain"])
    if got.returncode != 0:
        return Item("units", False, f"systemctl exited {got.returncode}: {got.stderr.strip()[:200]}")
    failed = sorted({line.split()[0] for line in got.stdout.splitlines() if line.strip()} - {SELF_UNIT})
    data: dict[str, Any] = {"failed": failed}
    note = ""
    if closure and RECONCILE_UNIT in failed:
        other = _not_that_run(closure, systemctl, journal)
        if other:
            note = f" ({RECONCILE_UNIT} is not excused: {other})"
        else:
            failed.remove(RECONCILE_UNIT)
            data["excused"] = {RECONCILE_UNIT: closure.why}
    if failed:
        return Item("units", False, "failed: " + ", ".join(failed) + note, data)
    if "excused" in data:
        return Item("units", True, f"no other grid-d1 unit failed; excused: {RECONCILE_UNIT} ({closure.why})", data)
    return Item("units", True, "no grid-d1 unit failed", data)


def _index_absent(failure: Mapping[str, Any], url: str) -> bool:
    """Whether a run's failure line says the SEC refused exactly ``url`` as it refuses a file it does not have.

    The SEC answers HTTP 403, not 404, for a daily index it never published. The collector's fetcher reads every 403
    as a fair-access block, so the line alone cannot tell the two apart: :func:`edgar_closed` needs the feed too."""
    reason = str(failure.get("reason") or "")
    return failure.get("stage") == "run" and (
        (failure.get("error") == "Blocked" and reason.startswith(f"{url}: HTTP 403"))
        or (failure.get("error") == "FileNotFoundError" and reason == url))


def edgar_closed(root: Path, session: date) -> Closure | None:
    """The failed reconcile of ``session`` that had nothing to read, or None when that is not shown.

    EDGAR can be closed on a day the market trades (federal offices closed by executive order: 2026-12-24). It then
    publishes no daily form index, and the reconcile ends ``FAILED``. All of this must hold:

    - the SEC announced it: the session is in ``reconcile_owed.EDGAR_CLOSED``;
    - every reconcile of the day ended ``FAILED``, and its only failure is the day's own index URL, refused as an
      absent file is (:func:`_index_absent`);
    - no later reconcile of the day started, and each one of another day that started after it (the unit's catch-up)
      ended ``OK``, so no later run that failed or died without an end is hidden;
    - the session's collector status is ``OK``: its closing poll read the feed without a gap;
    - nothing recorded is dated on the session's New York day: no feed entry or high-water mark a poll recorded, and
      no fetched filing's acceptance (``EDGAR_INSTANTS``). The closing poll alone is not enough, because a stale page
      can move its mark back, and a feed that catches up the next morning shows a newer entry on top."""
    source = RO.EDGAR_CLOSED.get(session)
    if source is None:
        return None
    recs = ST.read_records(root, EC.PRODUCER, ["run_start", "coverage", "fetched", "failure", "run_end"])
    starts = [r for r in recs if r["kind"] == "run_start" and r.get("mode") == "reconcile"]
    ends = [r for r in recs if r["kind"] == "run_end"]
    runs = [r for r in ends if r.get("mode") == "reconcile" and r.get("day") == session.isoformat()]
    started = [r.get("run_id") for r in starts]
    if not runs or runs[-1].get("run_id") not in started:
        return None
    later = started[started.index(runs[-1].get("run_id")) + 1:]
    ended = {r.get("run_id"): (r.get("day"), r.get("status")) for r in ends}
    if any(ended.get(i, (None, None))[1] != "OK" for i in later):
        return None
    url = EC.DAILY_INDEX_URL.format(y=session.year, q=(session.month - 1) // 3 + 1, ymd=session.strftime("%Y%m%d"))
    for run_ in runs:
        failures = [r for r in recs if r["kind"] == "failure" and r.get("run_id") == run_.get("run_id")]
        if run_.get("status") != "FAILED" or len(failures) != 1 or not _index_absent(failures[0], url):
            return None
    st = EC.session_status(root, session)
    closing = [r for r in ends if r.get("mode") == "poll" and r.get("run_id") == st.closing_run_id]
    if st.status != "OK" or len(closing) != 1 or not closing[0].get("high_water_after"):
        return None
    instants = [datetime.fromisoformat(r[k]) for r in recs for k in EDGAR_INSTANTS if r.get(k)]
    if any(t.tzinfo is None for t in instants):
        return None
    newest = max((t.astimezone(S.ET) for t in instants if t.astimezone(S.ET).date() <= session), default=None)
    if newest is None or newest.date() == session:
        return None
    return Closure(str(runs[-1]["run_id"]), "EDGAR closed, as the SEC announced: no daily index, and no filing "
                   f"recorded since {newest:%Y-%m-%d %H:%M} ET", source)


def check_reconcile(root: Path, session: date) -> Item:
    """The session's own reconcile, and no earlier day's still owed."""
    item = _session_reconcile(root, session)
    got = RO.owed(root, session)
    if not got:
        return item
    owed = {"automatic": [d.isoformat() for d in got.automatic], "by_hand": [d.isoformat() for d in got.by_hand]}
    detail = item.detail
    if got.automatic:
        detail += "; still owed, tried again each run: " + ", ".join(owed["automatic"])
    if got.by_hand:
        detail += "; still owed, needs a hand run: " + ", ".join(owed["by_hand"])
    return Item(item.name, False, detail, {**item.data, "owed": owed})


def _session_reconcile(root: Path, session: date) -> Item:
    runs = [r for r in _run_ends(root, EC.PRODUCER)
            if r.get("mode") == "reconcile" and r.get("day") == session.isoformat()]
    data = {"runs": [{k: r.get(k) for k in ("run_id", "status", "index_filings", "missed_by_polls", "stored_new",
                                            "failed")} for r in runs]}
    good = [r for r in runs if r.get("status") in ENDED]
    if not good:
        closed = edgar_closed(root, session)
        if closed:
            return Item("reconcile", True, f"nothing to reconcile: {closed.why}",
                        {**data, "edgar_closed": asdict(closed)})
        return Item("reconcile", False, "no reconcile of the day" if not runs else
                    "no reconcile ended OK or PARTIAL: " + ", ".join(str(r.get("status")) for r in runs), data)
    last = good[-1]
    failed = f", failed {last.get('failed')}" if last.get("status") == "PARTIAL" else ""
    return Item("reconcile", True, f"{last.get('status')}: missed_by_polls {last.get('missed_by_polls')}{failed}",
                data)


def du_bytes(path: Path) -> int:
    """Disk use of a tree, as ``du`` counts it (allocated blocks)."""
    total = 0
    for dirpath, _dirs, files in os.walk(path):
        total += os.lstat(dirpath).st_blocks * 512
        for f in files:
            try:
                total += os.lstat(os.path.join(dirpath, f)).st_blocks * 512
            except FileNotFoundError:  # a file a producer moved meanwhile
                continue
    return total


def raw_sizes(root: Path) -> dict[str, int]:
    return {p.name: du_bytes(p / "raw") for p in sorted(Path(root).iterdir())
            if p.is_dir() and p.name != CHECKS_DIR and (p / "raw").is_dir()}


def _guarded(name: str, fn: Callable[[], Item], sleep: Callable[[float], None]) -> Item:
    """A check that raises is read once more, then fails closed (red, with the error)."""
    for attempt in (1, 2):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001 - any error is a red item, never a silent pass
            if attempt == 2:
                return Item(name, False, f"could not check: {type(exc).__name__}: {str(exc)[:200]}")
            sleep(RETRY_SECONDS)
    raise AssertionError("unreachable")


# --------------------------------------------------------------------------------------------- the run


def run(root: Path, session: date, *, cal: S.Calendar | None = None, systemctl: Systemctl = _systemctl,
        journal: Journal = _journal, record_path: Path | None = None, now: datetime | None = None,
        sleep: Callable[[float], None] = _time.sleep) -> dict:
    """Check session ``session``. Returns the day's result (the line the log gets)."""
    cal = cal or S.RegularCalendar()
    out: dict[str, Any] = {"kind": "d1_morning_check", "check_version": CHECK_VERSION,
                           "checked_at": (now or datetime.now(UTC)).isoformat(), "session": session.isoformat()}
    if not cal.is_open(session):
        return {**out, "is_session": False, "status": "not_a_session", "red": [], "items": [], "raw_bytes": {}}
    checks: list[tuple[str, Callable[[], Item]]] = [
        ("collector", lambda: check_collector(root, session)),
        ("capture", lambda: check_capture(root, session)),
        ("universe", lambda: check_universe(root, session)),
        ("audit", lambda: check_audit(root, session, record_path)),
        ("records", lambda: check_records(root)),
        ("units", lambda: check_units(systemctl, edgar_closed(root, session), journal)),
        ("reconcile", lambda: check_reconcile(root, session)),
    ]
    items = [_guarded(name, fn, sleep) for name, fn in checks]
    try:
        sizes: dict[str, int] | dict[str, str] = raw_sizes(root)
    except OSError as exc:  # informational: never red
        sizes = {"error": f"{type(exc).__name__}: {exc}"}
    red = [i.name for i in items if not i.ok]
    return {**out, "is_session": True, "status": "red" if red else "green", "red": red,
            "items": [asdict(i) for i in items], "raw_bytes": sizes}


def append_log(root: Path, result: Mapping[str, Any]) -> Path:
    """Append the day's line to ``<root>/checks/morning-check.jsonl`` (one write, then fsync)."""
    d = Path(root) / CHECKS_DIR
    d.mkdir(mode=0o700, exist_ok=True)
    path = d / LOG_NAME
    line = json.dumps(result, sort_keys=True, separators=(",", ":"), default=str) + "\n"
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)  # 0600 whatever the caller's umask
    with os.fdopen(fd, "a", encoding="utf-8") as fh:
        fh.write(line)
        fh.flush()
        os.fsync(fh.fileno())
    return path


def _mb(n: Any) -> str:
    return f"{n / 1e6:.1f} MB" if isinstance(n, int) else str(n)


def summary(result: Mapping[str, Any]) -> str:
    s = result["session"]
    if result["status"] == "not_a_session":
        return f"D1 morning check {s}: not a regular session; nothing to check."
    head = f"D1 morning check {s}: {'GREEN' if result['status'] == 'green' else 'RED (' + ', '.join(result['red']) + ')'}"
    lines = [head] + [f"  {'ok ' if i['ok'] else 'RED'} {i['name']}: {i['detail']}" for i in result["items"]]
    if result.get("raw_bytes"):
        lines.append("  raw: " + ", ".join(f"{k} {_mb(v)}" for k, v in result["raw_bytes"].items()))
    return "\n".join(lines)


def alert(result: Mapping[str, Any], text: str, *, push_cmd: str = PUSH_CMD, notify_green: bool = False,
          runner: Callable[..., subprocess.CompletedProcess] = subprocess.run) -> dict:
    """Send the summary through the host's phone helper on red (and on green with ``notify_green``)."""
    red = result["status"] == "red"
    if not red and not notify_green:
        return {"sent": False, "why": "quiet"}
    title = f"GRID D1 {result['session']}: " + ("RED " + ", ".join(result["red"]) if red else
                                                "green" if result["status"] == "green" else "not a session")
    argv = [push_cmd, "--title", title, "--priority", "high" if red else "default", "--tag",
            "warning" if red else "white_check_mark"]
    try:
        got = runner(argv, input=text, capture_output=True, text=True, timeout=120, check=False)
    except (OSError, subprocess.SubprocessError) as exc:
        return {"sent": False, "why": f"{type(exc).__name__}: {exc}"}
    if got.returncode != 0:
        return {"sent": False, "why": f"exit {got.returncode}: {(got.stderr or '').strip()[:200]}"}
    return {"sent": True}


def crash(exc: BaseException, *, root: Path | None, session: date | None, push_cmd: str, no_alert: bool,
          runner: Callable[..., subprocess.CompletedProcess] = subprocess.run, now: datetime | None = None,
          code: int = 1) -> int:
    """The check itself failed, outside the per-check guards: red, texted, logged if the log can be reached.

    Without this a crash would exit with a traceback and no text, and check 6 excludes this check's own unit, so a
    check that crashed every morning would never be reported."""
    result: dict[str, Any] = {
        "kind": "d1_morning_check", "check_version": CHECK_VERSION,
        "checked_at": (now or datetime.now(UTC)).isoformat(),
        "session": session.isoformat() if session else "unknown", "is_session": None, "status": "red",
        "red": ["check"], "raw_bytes": {},
        "items": [asdict(Item("check", False, f"the check crashed: {type(exc).__name__}: {str(exc)[:300]}"))]}
    text = summary(result)
    if no_alert:
        result["alert"] = {"sent": False, "why": "--no-alert"}
    else:
        try:
            result["alert"] = alert(result, text, push_cmd=push_cmd, runner=runner)
        except Exception as aexc:  # noqa: BLE001 - the exit below still says failed
            result["alert"] = {"sent": False, "why": f"{type(aexc).__name__}: {aexc}"}
    try:
        append_log(root if root is not None else ST.run_dir(), result)
    except Exception as lexc:  # noqa: BLE001 - the text and the exit carry it
        print(f"  log not written: {type(lexc).__name__}: {lexc}", file=sys.stderr)
    print(text)
    traceback.print_exception(exc, file=sys.stderr)
    if result["alert"].get("why") not in (None, "--no-alert"):
        print(f"  alert not sent: {result['alert']['why']}", file=sys.stderr)
    return code


def _parser(push_default: str) -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="python -m ingestion.d1_forward.morning_check", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--session", type=date.fromisoformat, help="the session to check (default: the previous "
                    "weekday, New York time)")
    ap.add_argument("--notify-green", action="store_true", help="also send a green or not-a-session summary")
    ap.add_argument("--no-alert", action="store_true", help="print and log only; send nothing")
    ap.add_argument("--push-cmd", default=push_default, help="the phone helper (default: %(default)s)")
    return ap


def main(argv: Iterable[str] | None = None, *, root: Path | None = None, systemctl: Systemctl = _systemctl,
         journal: Journal = _journal,
         runner: Callable[..., subprocess.CompletedProcess] = subprocess.run, now: datetime | None = None,
         record_path: Path | None = None, sleep: Callable[[float], None] = _time.sleep) -> int:
    raw = list(argv) if argv is not None else sys.argv[1:]
    push_default = os.environ.get("GRID_D1_PUSH_CMD", PUSH_CMD)
    try:
        args = _parser(push_default).parse_args(raw)
    except SystemExit as exc:
        if exc.code in (0, None):  # --help
            raise
        return crash(ValueError(f"bad arguments: {raw}"), root=root, session=None, push_cmd=push_default,
                     no_alert="--no-alert" in raw, runner=runner, now=now, code=2)
    session: date | None = args.session
    try:  # everything outside the per-check guards: a crash here is red too
        if _IMPORT_ERROR is not None:
            raise _IMPORT_ERROR
        root = root or ST.run_dir()
        session = session or previous_weekday(today_new_york(now))
        result = run(root, session, systemctl=systemctl, journal=journal, record_path=record_path, now=now,
                     sleep=sleep)
        text = summary(result)
    except Exception as exc:  # noqa: BLE001
        return crash(exc, root=root, session=session, push_cmd=args.push_cmd, no_alert=args.no_alert,
                     runner=runner, now=now)
    result["alert"] = ({"sent": False, "why": "--no-alert"} if args.no_alert else
                       alert(result, text, push_cmd=args.push_cmd, notify_green=args.notify_green, runner=runner))
    try:
        append_log(root, result)
    except Exception as exc:  # noqa: BLE001
        if result["alert"].get("sent"):  # the day's summary already went out: say the log failed, exit failed
            print(text)
            print(f"  log not written: {type(exc).__name__}: {exc}", file=sys.stderr)
            return 1
        return crash(exc, root=root, session=session, push_cmd=args.push_cmd, no_alert=args.no_alert,
                     runner=runner, now=now)
    print(text)
    if result["alert"].get("why") not in (None, "quiet", "--no-alert"):
        print(f"  alert not sent: {result['alert']['why']}", file=sys.stderr)
    return 1 if result["status"] == "red" else 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
