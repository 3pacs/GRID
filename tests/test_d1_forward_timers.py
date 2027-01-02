"""The forward-D1 timers (GRID #1129, plan §6 items 4, 5 and 6; ``docs/research/d1-forward-timers-v0.md``).

The templates in ``deploy/systemd/grid-d1-*`` are parsed and checked against the proposal: the commands, the New
York calendars, the gates that refuse unqualified code, the environment files, the locks and ``Persistent=``. Where
``systemd-analyze`` can compute elapses, every one over a winter and a summer week is checked in New York time. The
session checks of the capture and of the universe run are run for real, on a session, a holiday, a weekend day and a
broken import. The universe run's order (snapshot after the closing poll has ended, decide after D) is checked from
the units' ``After=`` lines and calendars.
"""

from __future__ import annotations

import re
import shlex
import shutil
import subprocess
import sys
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from ingestion.d1_forward import edgar_collector_v2 as C2
from ingestion.d1_forward import price_capture as PC
from ingestion.d1_forward import qualified_versions as QV
from ingestion.d1_forward import reconcile_owed as RO
from ingestion.d1_forward import universe_run as UR

REPO = Path(__file__).resolve().parent.parent
SYSTEMD = REPO / "deploy" / "systemd"
DOC = (REPO / "docs" / "research" / "d1-forward-timers-v0.md").read_text(encoding="utf-8")
NY = ZoneInfo("America/New_York")

PY = "/data/grid_v4/grid_venv-314/bin/python"
RELEASE = "/data/grid_v4/grid_release"
ENV_FILES = ["/home/grid/grid_v4/grid_repo/.env", "/etc/grid/d1-forward.env"]
COLLECTOR_LOCK = "/tmp/grid-d1-edgar-collector.lock"
CAPTURE_LOCK = "/tmp/grid-d1-price-capture.lock"
UNIVERSE_LOCK = "/tmp/grid-d1-universe-run.lock"
TODAY_ET = "\"$$(TZ=America/New_York /usr/bin/date -I)\""

UNITS = {
    "grid-d1-edgar-poll": {
        "version": C2.PRODUCER_VERSION,
        "run": f"/usr/bin/flock -n -E 75 {COLLECTOR_LOCK} {PY} -m ingestion.d1_forward.edgar_collector_v2 poll",
        "calendars": ["Mon..Fri *-*-* 06..18:00/15:00 America/New_York",
                      "Mon..Fri *-*-* 19:00,15,30:00 America/New_York"],
        "persistent": "false", "accuracy": "1s",
    },
    "grid-d1-edgar-closing-poll": {
        "version": C2.PRODUCER_VERSION,
        "run": f"/usr/bin/flock -w 600 {COLLECTOR_LOCK} {PY} -m ingestion.d1_forward.edgar_collector_v2 poll",
        "calendars": ["Mon..Fri *-*-* 19:45:00 America/New_York"],
        "persistent": "true", "accuracy": "1s",
    },
    "grid-d1-edgar-reconcile": {
        "version": C2.PRODUCER_VERSION,
        # yesterday, then each day still owed one; 3 when a catch-up failed
        "body": ("{ Y=\"$$(TZ=America/New_York /usr/bin/date -d yesterday -I)\"; "
                 f"/usr/bin/flock -w 1800 {COLLECTOR_LOCK} {PY} -m ingestion.d1_forward.edgar_collector_v2 "
                 "reconcile --date \"$$Y\"; F=$$?; "
                 f"O=\"$$({PY} -m ingestion.d1_forward.reconcile_owed --before \"$$Y\")\" || F=3; "
                 "for D in $$O; do "
                 f"/usr/bin/flock -w 300 {COLLECTOR_LOCK} {PY} -m ingestion.d1_forward.edgar_collector_v2 "
                 "reconcile --date \"$$D\" || F=3; done; exit \"$$F\"; }"),
        "run": (f"/usr/bin/flock -w 1800 {COLLECTOR_LOCK} {PY} -m ingestion.d1_forward.edgar_collector_v2 "
                "reconcile --date \"$$Y\""),
        "calendars": ["Tue..Sat *-*-* 06:15:00 America/New_York"],
        "persistent": "true", "accuracy": "1min",
    },
    "grid-d1-price-capture": {
        "version": PC.PRODUCER_VERSION,
        "run": f"/usr/bin/flock -n -E 75 {CAPTURE_LOCK} {PY} -m ingestion.d1_forward.price_capture daily --scheduled",
        "calendars": ["Mon..Fri *-*-* 18:10:00 America/New_York", "Mon..Fri *-*-* 19:20:00 America/New_York"],
        "persistent": "false", "accuracy": "1s",
    },
    "grid-d1-universe-snapshot": {
        "version": UR.PRODUCER_VERSION,
        "run": (f"/usr/bin/flock -w 600 {COLLECTOR_LOCK} /usr/bin/flock -w 600 {UNIVERSE_LOCK} {PY} -m "
                f"ingestion.d1_forward.universe_run snapshot --session {TODAY_ET}"),
        "calendars": ["Mon..Fri *-*-* 19:52:00 America/New_York"],
        "persistent": "false", "accuracy": "1s",
    },
    "grid-d1-universe-decide": {
        "version": UR.PRODUCER_VERSION,
        "run": (f"/usr/bin/flock -w 1800 {UNIVERSE_LOCK} {PY} -m ingestion.d1_forward.universe_run decide "
                f"--session {TODAY_ET} --qualified \"$$({PY} -m ingestion.d1_forward.qualified_versions versions)\""),
        "calendars": ["Mon..Fri *-*-* 20:01:00 America/New_York"],
        "persistent": "false", "accuracy": "1s",
    },
}
#: The units only a timer may start: a hand start could become the session's maturing capture, its one
#: security_master snapshot (taken before the closing poll), or its decision log.
REFUSE_MANUAL = {"grid-d1-price-capture", "grid-d1-universe-snapshot", "grid-d1-universe-decide"}
UNIVERSE = ("grid-d1-universe-snapshot", "grid-d1-universe-decide")


def _exec(name: str) -> str:
    """The proposed ExecStart: the gates and the producer in one shell, in the release tree's resolved directory
    (N3 of the #1709 review)."""
    u = UNITS[name]
    return (f"/bin/sh -c 'R=$$(/usr/bin/readlink -f {RELEASE}) && cd \"$$R\" && export PYTHONPATH=\"$$R\" "
            "&& /usr/bin/git diff --quiet HEAD -- "
            f"&& {PY} -m ingestion.d1_forward.qualified_versions check "
            f"&& {PY} -m ingestion.d1_forward.qualified_versions versions | /usr/bin/grep -qw {u['version']} "
            f"&& {u.get('body') or 'exec ' + u['run']}'")


def _parse(path: Path) -> dict[str, list[str]]:
    """Key → every value, comments dropped and backslash continuations joined, as systemd reads a unit."""
    out: dict[str, list[str]] = {}
    buf = ""
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not buf and (not line or line.startswith(("#", ";", "["))):
            continue
        if line.endswith("\\"):
            buf += line[:-1].strip() + " "
            continue
        line, buf = buf + line, ""
        key, _, value = line.partition("=")
        out.setdefault(key.strip(), []).append(" ".join(value.split()))
    return out


def _service(name: str) -> dict[str, list[str]]:
    return _parse(SYSTEMD / f"{name}.service.template")


def _timer(name: str) -> dict[str, list[str]]:
    return _parse(SYSTEMD / f"{name}.timer.template")


#: Not a producer: it reads the run records and has its own tests (tests/test_d1_forward_morning_check.py).
CHECKS = {"grid-d1-morning-check"}
#: Not a qualified producer either: the research-card record and its hub anchor (tests/test_d1_card_record_timer.py).
RECORDS = {"grid-d1-research-cards"}


def test_the_proposal_is_exactly_these_units_and_their_timers() -> None:
    names = {p.name for p in SYSTEMD.glob("grid-d1-*")}
    assert names == {f"{u}.{k}.template" for u in {*UNITS, *CHECKS, *RECORDS} for k in ("service", "timer")}


@pytest.mark.parametrize("name", sorted(UNITS))
def test_each_service_runs_the_proposed_command_as_a_gated_oneshot(name: str) -> None:
    u, s = UNITS[name], _service(name)
    assert s["Type"] == ["oneshot"] and s["User"] == ["grid"] and s["Group"] == ["grid"]
    assert s["WorkingDirectory"] == [RELEASE] and s["EnvironmentFile"] == ENV_FILES
    assert s["UMask"] == ["0077"]
    assert not any(e.startswith("PYTHONPATH=") for e in s["Environment"])  # never the symlink: the shell sets it
    assert s["ExecStart"] == [_exec(name)]
    assert "ExecStartPre" not in s  # separate gate processes would re-resolve the release symlink (N3)
    assert s["TimeoutStartSec"] and s["StandardOutput"] == ["journal"]
    assert "--no-raw" not in u["run"]  # raw bytes are kept (#1698 note 5)
    assert s.get("RefuseManualStart") == (["yes"] if name in REFUSE_MANUAL else None)  # N1


def test_the_gates_name_versions_the_record_qualifies() -> None:
    qualified = QV.producer_versions(QV.load())
    assert {u["version"] for u in UNITS.values()} == {C2.PRODUCER_VERSION, PC.PRODUCER_VERSION, UR.PRODUCER_VERSION}
    assert {C2.PRODUCER_VERSION, PC.PRODUCER_VERSION, UR.PRODUCER_VERSION} <= set(qualified)


def test_only_the_capture_timer_passes_scheduled_and_a_skip_is_not_a_failure() -> None:
    for name in UNITS:
        s = _service(name)
        assert ("--scheduled" in s["ExecStart"][0]) == (name == "grid-d1-price-capture")
        assert s.get("SuccessExitStatus") == (["75"] if "-E 75" in s["ExecStart"][0] else None)
    collector = [n for n in UNITS if "edgar" in n]
    assert all(COLLECTOR_LOCK in _service(n)["ExecStart"][0] for n in collector)
    assert CAPTURE_LOCK in _service("grid-d1-price-capture")["ExecStart"][0]
    assert all(UNIVERSE_LOCK in _service(n)["ExecStart"][0] for n in UNIVERSE)
    assert COLLECTOR_LOCK in _service("grid-d1-universe-snapshot")["ExecStart"][0]  # no collector run while it reads


@pytest.mark.parametrize("name", sorted(UNITS))
def test_each_timer_is_the_proposed_new_york_calendar(name: str) -> None:
    u, t = UNITS[name], _timer(name)
    assert t["OnCalendar"] == u["calendars"]
    assert t["Persistent"] == [u["persistent"]] and t["AccuracySec"] == [u["accuracy"]]
    assert t["Unit"] == [f"{name}.service"] and "RandomizedDelaySec" not in t
    assert t["WantedBy"] == ["timers.target"]


def test_no_template_carries_a_systemd_specifier_or_deploy_sync() -> None:
    for p in SYSTEMD.glob("grid-d1-*"):
        text = p.read_text(encoding="utf-8")
        body = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
        assert "%" not in body, p.name  # a specifier would be expanded by systemd
        assert "deploy-sync: managed" not in text, p.name  # never reinstalled by a deploy


# --------------------------------------------------------------------------------------------- the calendars


def _elapses(calendar: str, base: datetime, n: int) -> list[datetime]:
    out = subprocess.run([shutil.which("systemd-analyze") or "systemd-analyze", "calendar", f"--iterations={n}",
                          f"--base-time={base.strftime('%Y-%m-%d %H:%M:%S')} UTC", calendar],
                         capture_output=True, text=True, check=False, env={"TZ": "UTC", "LANG": "C"})
    if out.returncode != 0:
        pytest.skip(f"systemd-analyze cannot compute elapses here: {out.stderr.strip()[:120]}")
    # with TZ=UTC every elapse line is printed in UTC ("Next elapse: Mon 2026-01-12 11:00:00 UTC")
    got = re.findall(r"(?:Next elapse|Iteration #\d+): \w{3} (\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) UTC", out.stdout)
    return [datetime.strptime(g, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC).astimezone(NY) for g in got]


def _week(name: str, monday: date) -> list[datetime]:
    base = datetime.combine(monday, time(0), NY).astimezone(UTC) - timedelta(seconds=1)
    end = base + timedelta(days=7)
    got: list[datetime] = []
    for cal in UNITS[name]["calendars"]:
        got += [e for e in _elapses(cal, base, 400) if e.astimezone(UTC) < end]
    return sorted(got)


@pytest.mark.skipif(shutil.which("systemd-analyze") is None, reason="no systemd-analyze")
@pytest.mark.parametrize("monday", [date(2026, 1, 12), date(2026, 7, 13)], ids=["winter", "summer"])
def test_every_elapse_is_the_proposed_new_york_time_in_winter_and_summer(monday: date) -> None:
    days = [monday + timedelta(days=i) for i in range(7)]
    weekdays = days[:5]
    polls = [datetime.combine(d, time(h, m), NY) for d in weekdays for h in range(6, 20) for m in (0, 15, 30, 45)
             if (h, m) != (19, 45)]
    want = {
        "grid-d1-edgar-poll": polls,
        "grid-d1-edgar-closing-poll": [datetime.combine(d, time(19, 45), NY) for d in weekdays],
        "grid-d1-edgar-reconcile": [datetime.combine(d, time(6, 15), NY) for d in days[1:6]],
        "grid-d1-price-capture": [datetime.combine(d, t, NY) for d in weekdays for t in (time(18, 10), time(19, 20))],
        "grid-d1-universe-snapshot": [datetime.combine(d, time(19, 52), NY) for d in weekdays],
        "grid-d1-universe-decide": [datetime.combine(d, time(20, 1), NY) for d in weekdays],
    }
    for name, times in want.items():
        assert [e.replace(tzinfo=None) for e in _week(name, monday)] == [t.replace(tzinfo=None) for t in times], name
    assert len(want["grid-d1-edgar-poll"]) == 5 * 55  # 06:00..19:30 every 15 minutes


# ----------------------------------------------------------------------------------- the capture's session check


def _condition(today: str, unit: str = "grid-d1-price-capture") -> list[str]:
    """The template's ExecCondition argv, as systemd unquotes it, with today's date fixed and the venv swapped
    for this interpreter."""
    (value,) = _service(unit)["ExecCondition"]
    argv = shlex.split(value.replace("\\\\", "\\"))
    assert argv[0] == PY and argv[1] == "-c"
    now = 'datetime.now(ZoneInfo("America/New_York")).date()'
    assert now in argv[2]
    return [sys.executable, "-c", argv[2].replace(now, today)]


@pytest.mark.parametrize(("today", "code"), [
    ("date.fromisoformat('2026-12-15')", 0),   # a Tuesday session
    ("date.fromisoformat('2026-12-25')", 1),   # Christmas, a weekday that is not a session
    ("date.fromisoformat('2026-12-19')", 1),   # a Saturday
])
@pytest.mark.parametrize("unit", ["grid-d1-price-capture", *UNIVERSE])
def test_the_capture_and_the_universe_run_run_on_sessions_only(today: str, code: int, unit: str) -> None:
    argv = _condition(today, unit)
    argv[2] = argv[2].replace("from datetime import datetime", "from datetime import date, datetime")
    got = subprocess.run(argv, cwd=REPO, capture_output=True, text=True, check=False, timeout=60)
    assert got.returncode == code, got.stderr


def _run(argv: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(argv, cwd=REPO, capture_output=True, text=True, check=False, timeout=60)


@pytest.mark.parametrize(("unit", "label"), [("grid-d1-price-capture", "capture"),
                                             ("grid-d1-universe-snapshot", "snapshot"),
                                             ("grid-d1-universe-decide", "decide")])
def test_an_error_in_the_session_check_fails_the_unit_instead_of_skipping(unit: str, label: str) -> None:
    argv = _condition('datetime.now(ZoneInfo("America/New_York")).date()', unit)
    argv[2] = argv[2].replace("analysis.d1_selection", "analysis.d1_selection_missing")
    got = _run(argv)
    assert got.returncode == 255 and f"{label} condition failed" in got.stderr


@pytest.mark.parametrize("unit", ["grid-d1-price-capture", *UNIVERSE])
def test_changed_record_code_fails_the_unit_instead_of_skipping_it(tmp_path: Path, unit: str) -> None:
    # N4 of the #1709 review: the calendar is a recorded file, so the record is checked before it answers
    import json

    rec = json.loads(QV.RECORD_PATH.read_text(encoding="utf-8"))
    entry = next(e for e in rec["entries"] if e["version"] == PC.PRODUCER_VERSION)
    entry["unnamed_deciding_files"]["ingestion/market_calendar.py"] = "0" * 64  # the tree no longer matches
    bad = tmp_path / "record.json"
    bad.write_text(json.dumps(rec), encoding="utf-8")
    argv = _condition("date.fromisoformat('2026-12-25')", unit)  # a holiday: without the check, a clean skip
    argv[2] = argv[2].replace("from datetime import datetime", "from datetime import date, datetime")
    argv[2] = argv[2].replace("Q.load()", f"Q.load({str(bad)!r})")
    got = _run(argv)
    assert got.returncode == 255 and "QualificationError" in got.stderr


@pytest.mark.parametrize(("unit", "version"), [("grid-d1-price-capture", PC.PRODUCER_VERSION),
                                               ("grid-d1-universe-snapshot", UR.PRODUCER_VERSION),
                                               ("grid-d1-universe-decide", UR.PRODUCER_VERSION)])
def test_a_record_without_the_units_version_fails_the_unit(unit: str, version: str) -> None:
    argv = _condition("date.fromisoformat('2026-12-15')", unit)
    argv[2] = argv[2].replace("from datetime import datetime", "from datetime import date, datetime")
    assert f'"{version}" in' in argv[2]
    argv[2] = argv[2].replace(f'"{version}" in', '"d1-not-recorded-v9" in')
    got = _run(argv)
    assert got.returncode == 255 and "not in the record" in got.stderr


# ------------------------------------------------------------------------- the gates, in the run's own shell (N3)

STUB = """#!/bin/sh
case "$*" in
  *"qualified_versions check"*) exit "${STUB_CHECK:-0}" ;;
  *"qualified_versions versions"*) echo "${STUB_VERSIONS}"; exit 0 ;;
  *reconcile_owed*) for d in ${STUB_OWED}; do echo "$d"; done; exit "${STUB_OWED_EXIT:-0}" ;;
  *"--date ${STUB_FAIL_DATE:-never}"*) echo "RAN $*" >> "$STUB_LOG"; exit "${STUB_FAIL_CODE:-2}" ;;
  *) echo "RAN $* CWD=$(pwd -P) PYTHONPATH=$PYTHONPATH" >> "$STUB_LOG"; exit "${STUB_RUN:-0}" ;;
esac
"""


def _script(name: str, release: Path, py: Path, locks: Path) -> str:
    """The ExecStart's shell script as systemd hands it to sh (``$$`` is ``$``), with the server paths swapped."""
    (value,) = _service(name)["ExecStart"]
    argv = shlex.split(value.replace("$$", "$"))
    assert argv[:2] == ["/bin/sh", "-c"] and len(argv) == 3
    script = argv[2].replace("/tmp/grid-d1-", f"{locks}/grid-d1-")  # first: the test's own paths may be under /tmp
    return script.replace(PY, str(py)).replace(RELEASE, str(release))


@pytest.fixture()
def tree(tmp_path: Path) -> dict:
    """A clean git tree behind a symlink (the release path), a stub interpreter and a lock directory."""
    if shutil.which("git") is None or not Path("/usr/bin/flock").exists():
        pytest.skip("needs git and /usr/bin/flock")
    real = tmp_path / "release-abc123"
    real.mkdir()
    env = {"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.invalid", "GIT_COMMITTER_NAME": "t",
           "GIT_COMMITTER_EMAIL": "t@example.invalid", "PATH": "/usr/bin:/bin", "HOME": str(tmp_path)}
    (real / "f.txt").write_text("x\n")
    for cmd in (["git", "init", "-q"], ["git", "add", "f.txt"], ["git", "commit", "-qm", "c"]):
        subprocess.run(cmd, cwd=real, env=env, check=True)
    link = tmp_path / "grid_release"
    link.symlink_to(real)
    py = tmp_path / "py"
    py.write_text(STUB)
    py.chmod(0o755)
    locks = tmp_path / "locks"
    locks.mkdir()
    return {"real": real, "link": link, "py": py, "locks": locks, "log": tmp_path / "ran.log", "env": env}


def _sh(tree: dict, name: str, **stub: str) -> tuple[int, str]:
    env = {**tree["env"], "STUB_LOG": str(tree["log"]), "STUB_VERSIONS": stub.pop("versions", ",".join(
        sorted({C2.PRODUCER_VERSION, PC.PRODUCER_VERSION, UR.PRODUCER_VERSION}))),
        **{f"STUB_{k.upper()}": v for k, v in stub.items()}}
    got = subprocess.run(["/bin/sh", "-c", _script(name, tree["link"], tree["py"], tree["locks"])], env=env,
                         capture_output=True, text=True, check=False, timeout=60)
    tree["stderr"] = got.stderr
    return got.returncode, tree["log"].read_text() if tree["log"].exists() else ""


@pytest.mark.parametrize("name", sorted(UNITS))
def test_the_producer_runs_in_the_resolved_tree_after_every_gate_passes(tree: dict, name: str) -> None:
    code, ran = _sh(tree, name)
    assert code == 0, (ran, tree.get("stderr"))
    (line,) = ran.splitlines()
    assert f"CWD={tree['real'].resolve()} " in line and line.endswith(f"PYTHONPATH={tree['real'].resolve()}")
    assert UNITS[name]["run"].split(" -m ", 1)[1].split(" --date")[0].split(" --session")[0] in line


@pytest.mark.parametrize("name", sorted(UNITS))
@pytest.mark.parametrize("why", ["dirty", "check", "version"])
def test_each_gate_refuses_and_the_producer_never_runs(tree: dict, name: str, why: str) -> None:
    stub: dict[str, str] = {}
    if why == "dirty":
        (tree["real"] / "f.txt").write_text("changed\n")
    elif why == "check":
        stub["check"] = "1"
    else:
        stub["versions"] = "d1-other-v1"
    code, ran = _sh(tree, name, **stub)
    assert code == 1 and ran == ""  # a gate failure is exit 1: never 75, which the skip status would hide


def test_the_reconcile_date_is_yesterday_in_new_york(tree: dict) -> None:
    code, ran = _sh(tree, "grid-d1-edgar-reconcile")
    want = (datetime.now(NY).date() - timedelta(days=1)).isoformat()
    assert code == 0 and f"reconcile --date {want} " in ran


def _dates(ran: str) -> list[str]:
    return re.findall(r"reconcile --date (\d{4}-\d{2}-\d{2})", ran)


def _yesterday() -> str:
    return (datetime.now(NY).date() - timedelta(days=1)).isoformat()


def test_the_reconcile_runs_yesterday_first_then_the_owed_days(tree: dict) -> None:
    code, ran = _sh(tree, "grid-d1-edgar-reconcile", owed="2026-01-05 2026-01-06")
    assert code == 0 and _dates(ran) == [_yesterday(), "2026-01-05", "2026-01-06"]


@pytest.mark.parametrize(("stub", "want"), [
    ({"run": "2", "owed": ""}, 2),  # yesterday alone failed: the collector's own status
    ({"fail_date": "2026-01-05"}, 3),
    ({"fail_date": "2026-01-06"}, 3),
    ({"run": "2"}, 3),  # yesterday and the catch-ups: never 2, which the closure exception reads
    ({"owed": "", "owed_exit": "1"}, 3),  # the list could not be read
    ({"owed": "", "owed_exit": "1", "run": "2"}, 3),
])
def test_one_days_failure_fails_the_unit_but_never_stops_the_other_days(tree: dict, stub: dict, want: int) -> None:
    stub = {"owed": "2026-01-05 2026-01-06", **stub}
    code, ran = _sh(tree, "grid-d1-edgar-reconcile", **stub)
    assert code == want and _dates(ran) == [_yesterday(), *stub["owed"].split()]


def test_a_busy_lock_fails_the_unit_with_3_and_yesterday_still_ran(tree: dict) -> None:
    """A real flock: another holder takes the lock once yesterday has run, and every catch-up's wait runs out."""
    lock = tree["locks"] / "grid-d1-edgar-collector.lock"
    script = _script("grid-d1-edgar-reconcile", tree["link"], tree["py"], tree["locks"])
    assert script.count("flock -w 300 ") == 1
    script = script.replace("flock -w 300 ", "flock -w 0.2 ").replace(
        "; F=$?; ", f"; F=$?; {{ /usr/bin/flock {shlex.quote(str(lock))} /usr/bin/sleep 5 >/dev/null 2>&1 & }}; "
                    "/usr/bin/sleep 0.5; ")
    env = {**tree["env"], "STUB_LOG": str(tree["log"]), "STUB_VERSIONS": C2.PRODUCER_VERSION,
           "STUB_OWED": "2026-01-05 2026-01-06"}
    got = subprocess.run(["/bin/sh", "-c", script], env=env, capture_output=True, text=True, check=False, timeout=60)
    assert got.returncode == 3, got.stderr
    assert _dates(tree["log"].read_text()) == [_yesterday()]


def test_every_lock_wait_of_a_full_backlog_fits_the_units_timeout() -> None:
    s = _service("grid-d1-edgar-reconcile")
    first, each = (int(w) for w in re.findall(r"flock -w (\d+)", s["ExecStart"][0]))
    ends = [date(2026, 12, 7) + timedelta(days=i) for i in range(7)]
    weekdays = max(sum((e - timedelta(days=k)).weekday() < 5 for k in range(1, RO.LOOKBACK_DAYS + 1)) for e in ends)
    assert s["TimeoutStartSec"] == ["90min"] and first + each * weekdays < 90 * 60


@pytest.mark.parametrize("unit", UNIVERSE)
def test_the_universe_run_names_todays_new_york_session(tree: dict, unit: str) -> None:
    code, ran = _sh(tree, unit)
    assert code == 0 and f" --session {datetime.now(NY).date().isoformat()}" in ran


def test_decide_takes_the_records_versions_and_never_reruns(tree: dict) -> None:
    code, ran = _sh(tree, "grid-d1-universe-decide", versions="d1-a-v1,d1-universe-run-v2")
    assert code == 0 and ran.rstrip().split(" CWD=")[0].endswith("--qualified d1-a-v1,d1-universe-run-v2")
    assert all("--rerun" not in v for n in UNITS for vs in _service(n).values() for v in vs)


# ------------------------------------------------------------------------------- the universe run's order (item 6)


def _after(name: str) -> list[str]:
    return [u for v in _service(name).get("After", []) for u in v.split()]


def test_the_snapshot_starts_after_the_closing_poll_has_ended_and_decide_after_the_snapshot() -> None:
    # After= holds a unit's start job until the listed unit's running start job has finished. A oneshot's start job
    # ends when its process exits, so this is "after it ENDED", however it ended (checked on a user systemd in #1129).
    assert "grid-d1-edgar-closing-poll.service" in _after("grid-d1-universe-snapshot")
    assert {"grid-d1-edgar-closing-poll.service", "grid-d1-universe-snapshot.service",
            "grid-d1-price-capture.service"} <= set(_after("grid-d1-universe-decide"))  # a row stored after D: late
    assert "grid-d1-price-capture.service" not in _after("grid-d1-universe-snapshot")  # it reads no bar
    for name in UNIVERSE:  # ordering only: a failed closing poll or snapshot must not stop the next step
        s = _service(name)
        assert not {"Requires", "BindsTo", "Requisite", "PartOf"} & set(s), name


def _first(name: str) -> time:
    (cal,) = UNITS[name]["calendars"]
    hh, mm, ss = cal.split()[2].split(":")
    return time(int(hh), int(mm), int(ss))


def test_the_snapshot_is_after_the_closing_poll_and_before_d_and_decide_is_after_d() -> None:
    from analysis import d1_selection as S

    d = S.DEADLINE_ET
    assert d == time(20, 0)
    assert _first("grid-d1-edgar-closing-poll") < _first("grid-d1-universe-snapshot") < d
    # decide refuses before D by the database clock: a minute of margin, and never --rerun
    assert _first("grid-d1-universe-decide") == time(20, 1)
    assert UR.deadline(date(2026, 12, 16)) == datetime(2026, 12, 17, 1, 0, tzinfo=UTC)


@pytest.mark.parametrize("on", [date(2026, 7, 15), date(2026, 12, 16)], ids=["EDT", "EST"])
def test_the_universe_timers_are_outside_the_backup_window(on: date) -> None:
    # tests/test_systemd_template_invariants.py checks every zoned calendar; this is the explicit item-6 case
    for name in UNIVERSE:
        utc = datetime.combine(on, _first(name), NY).astimezone(UTC)
        assert not time(3, 30) <= utc.time() < time(10, 30), (name, utc)


def test_the_invariant_test_reads_the_universe_timers() -> None:
    import tests.test_systemd_template_invariants as INV

    for name in UNIVERSE:
        path = SYSTEMD / f"{name}.timer.template"
        assert path in INV._all_timer_units()
        INV.test_zoned_timer_oncalendar_avoids_nightly_backup_window(path)
        assert f"{name}.timer.template" not in INV.BACKUP_WINDOW_EXEMPT_ZONED
    for path in (SYSTEMD / f"{n}.service.template" for n in UNIVERSE):
        INV.test_service_template_runs_from_release_tree(path)


# ------------------------------------------------------------------------------------------------ the runbook


def test_the_runbook_gives_the_stop_lines_the_env_file_and_the_warmup() -> None:
    for name in UNITS:
        assert f"sudo systemctl disable --now {name}.timer" in DOC
        assert f"sudo systemctl disable --now {name}.timer" in (SYSTEMD / f"{name}.service.template").read_text()
    assert "GRID_D1_RUN_DIR=/data/grid_v4/d1-forward\nGRID_D1_WRITER_PASSWORD=\n" in DOC
    assert "sudo install -d -o grid -g grid -m 0700 /data/grid_v4/d1-forward" in DOC
    assert "sudo install -o root -g root -m 0600 /dev/null /etc/grid/d1-forward.env" in DOC
    assert "price_capture warmup --start <DATE>" in DOC and "max(d, date(2026, 1, 1))" in DOC
    assert "warmup" not in " ".join(v for n in UNITS for vs in _service(n).values() for v in vs)


def test_the_runbook_has_the_notes_of_the_1709_review() -> None:
    item4 = DOC.index("Item 4, the collector:")
    item5 = DOC.index("Item 5, the capture:")
    assert "grid-d1-price-capture" not in DOC[item4:item5]  # N2: each approval installs its own units
    assert "never start a service by hand" in DOC and "RefuseManualStart=yes" in DOC  # N1
    assert "**Never** `systemctl start grid-d1-price-capture.service`" in DOC
    assert "sudo systemctl stop grid-d1-edgar-poll.service" in DOC and "reads `STOPPED` and **is a gap**" in DOC
    assert "accident guard, not a security boundary" in DOC and "/proc/<pid>/environ" in DOC  # N5
    assert "LoadCredential=" in DOC
    assert "| grep -qw d1-price-capture-v1 \\\n  && sudo systemd-run" in DOC  # N6
    assert "treat the record's files as frozen for the forward\nwindow" in DOC


def test_the_runbook_installs_item_6_on_its_own_and_says_how_to_recover_a_session() -> None:
    item6 = DOC.index("Item 6, the universe run:")
    block = DOC[item6:DOC.index("No `py314.conf` drop-in is needed (§1).", item6)]
    assert "grid-d1-universe-snapshot grid-d1-universe-decide" in block  # N2: its own units only
    assert "edgar" not in block and "price-capture" not in block
    assert "sudo systemctl enable --now grid-d1-universe-snapshot.timer grid-d1-universe-decide.timer" in DOC
    assert "grid-d1-universe-snapshot grid-d1-universe-decide; do" in DOC[DOC.index("**Rollback**"):]
    # hand recovery: an explicit session, the record's versions, and never --rerun as routine
    assert "universe_run decide --session <S> --qualified" in DOC and "with **no `--rerun`**" in DOC
    assert "**Never** `systemctl start grid-d1-universe-snapshot.service`" in DOC
    # §10: the order, the timing and the dependencies the request asked for
    for heading in ("### The snapshot at 19:52, after the closing poll has ended", "### decide at 20:01",
                    "### What the run reads, and what a gap does to S",
                    "### The venue history, and whether the timer should wait for it"):
        assert heading in DOC
    assert "`After=grid-d1-edgar-closing-poll.service`" in DOC and "A late decide is still valid." in DOC


def test_the_runbook_has_the_notes_of_the_1722_review() -> None:
    from analysis import d1_selection as S

    # N1: item 6's verify checks the decision log against the record (dirty: false, trusted: true)
    verify = DOC[DOC.index("**Verify.**"):DOC.index("**Stop**")]
    assert "d1run ingestion.d1_forward.qualified_versions audit-run --session <S>" in verify
    assert "d1run ingestion.d1_forward.qualified_versions tally --session <S>" in verify
    assert '"trusted": true' in verify and "`dirty: false`" in verify
    src = Path(QV.__file__).read_text(encoding="utf-8")
    assert 'sub.add_parser("audit-run"' in src and 'sub.add_parser("tally"' in src  # the commands exist
    # N2: D is fixed at 20:00 New York time, early closes included; the first one in the window is 2026-12-24
    assert S.DEADLINE_ET == time(20, 0) and S.RegularCalendar().is_open(date(2026, 12, 24))
    assert UR.deadline(date(2026, 12, 24)) == datetime(2026, 12, 25, 1, 0, tzinfo=UTC)
    assert "**D stays 20:00 on early closes**" in DOC and "**2026-12-24**" in DOC
    # N3: B₀ is rule 2's, and the venue load works through the final span
    assert "**B₀ does not move.**" in DOC and "**The venue load works through the final span.**" in DOC
    assert "count the\n  61-session burn-in from" not in DOC
    # N4: no hand collector run before D, and the hand snapshot holds the collector lock as grid
    hand = DOC[DOC.index("## 7. Hand runs"):DOC.index("## 8.")]
    assert "**No hand collector run between 19:45 New York time and D**" in hand
    assert f"/usr/bin/flock -w 600 {COLLECTOR_LOCK} /usr/bin/flock -w 600 {UNIVERSE_LOCK}" in hand
    assert "sudo flock" not in DOC  # root cannot lock grid's files in /tmp (fs.protected_regular)
    # the follow-up and the status
    assert "a missed universe run leaves no failed unit" in DOC and "audit-run --session <yesterday>" in DOC
    assert "**all three items are installed**" in DOC and "(v0, a proposal)" not in DOC
