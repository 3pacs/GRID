"""The proposed forward-D1 timers (GRID #1129, plan §6 items 4 and 5; ``docs/research/d1-forward-timers-v0.md``).

The templates in ``deploy/systemd/grid-d1-*`` are parsed and checked against the proposal: the commands, the New
York calendars, the gates that refuse unqualified code, the environment files, the locks and ``Persistent=``. Where
``systemd-analyze`` can compute elapses, every one over a winter and a summer week is checked in New York time. The
capture's session check is run for real, on a session, a holiday, a weekend day and a broken import.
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

from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import price_capture as PC
from ingestion.d1_forward import qualified_versions as QV

REPO = Path(__file__).resolve().parent.parent
SYSTEMD = REPO / "deploy" / "systemd"
DOC = (REPO / "docs" / "research" / "d1-forward-timers-v0.md").read_text(encoding="utf-8")
NY = ZoneInfo("America/New_York")

PY = "/data/grid_v4/grid_venv-314/bin/python"
RELEASE = "/data/grid_v4/grid_release"
ENV_FILES = ["/home/grid/grid_v4/grid_repo/.env", "/etc/grid/d1-forward.env"]
COLLECTOR_LOCK = "/tmp/grid-d1-edgar-collector.lock"
CAPTURE_LOCK = "/tmp/grid-d1-price-capture.lock"

UNITS = {
    "grid-d1-edgar-poll": {
        "version": EC.PRODUCER_VERSION,
        "exec": f"/usr/bin/flock -n -E 75 {COLLECTOR_LOCK} {PY} -m ingestion.d1_forward.edgar_collector poll",
        "calendars": ["Mon..Fri *-*-* 06..18:00/15:00 America/New_York",
                      "Mon..Fri *-*-* 19:00,15,30:00 America/New_York"],
        "persistent": "false", "accuracy": "1s",
    },
    "grid-d1-edgar-closing-poll": {
        "version": EC.PRODUCER_VERSION,
        "exec": f"/usr/bin/flock -w 600 {COLLECTOR_LOCK} {PY} -m ingestion.d1_forward.edgar_collector poll",
        "calendars": ["Mon..Fri *-*-* 19:45:00 America/New_York"],
        "persistent": "true", "accuracy": "1s",
    },
    "grid-d1-edgar-reconcile": {
        "version": EC.PRODUCER_VERSION,
        "exec": (f"/bin/sh -c 'exec /usr/bin/flock -w 1800 {COLLECTOR_LOCK} {PY} -m ingestion.d1_forward.edgar_collector "
                 "reconcile --date \"$$(TZ=America/New_York date -d yesterday -I)\"'"),
        "calendars": ["Tue..Sat *-*-* 06:15:00 America/New_York"],
        "persistent": "true", "accuracy": "1min",
    },
    "grid-d1-price-capture": {
        "version": PC.PRODUCER_VERSION,
        "exec": f"/usr/bin/flock -n -E 75 {CAPTURE_LOCK} {PY} -m ingestion.d1_forward.price_capture daily --scheduled",
        "calendars": ["Mon..Fri *-*-* 18:10:00 America/New_York", "Mon..Fri *-*-* 19:20:00 America/New_York"],
        "persistent": "false", "accuracy": "1s",
    },
}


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


def test_the_proposal_is_exactly_four_units_and_their_timers() -> None:
    names = {p.name for p in SYSTEMD.glob("grid-d1-*")}
    assert names == {f"{u}.{k}.template" for u in UNITS for k in ("service", "timer")}


@pytest.mark.parametrize("name", sorted(UNITS))
def test_each_service_runs_the_proposed_command_as_a_gated_oneshot(name: str) -> None:
    u, s = UNITS[name], _service(name)
    assert s["Type"] == ["oneshot"] and s["User"] == ["grid"] and s["Group"] == ["grid"]
    assert s["WorkingDirectory"] == [RELEASE] and s["EnvironmentFile"] == ENV_FILES
    assert s["UMask"] == ["0077"] and f"PYTHONPATH={RELEASE}" in s["Environment"]
    assert s["ExecStart"] == [u["exec"]]
    assert s["ExecStartPre"] == [
        f"/usr/bin/git -C {RELEASE} diff --quiet HEAD --",
        f"{PY} -m ingestion.d1_forward.qualified_versions check",
        f"/bin/sh -c '{PY} -m ingestion.d1_forward.qualified_versions versions | grep -qw {u['version']}'",
    ]
    assert s["TimeoutStartSec"] and s["StandardOutput"] == ["journal"]
    assert "--no-raw" not in u["exec"]  # raw bytes are kept (#1698 note 5)


def test_the_gates_name_versions_the_record_qualifies() -> None:
    qualified = QV.producer_versions(QV.load())
    assert {u["version"] for u in UNITS.values()} == {EC.PRODUCER_VERSION, PC.PRODUCER_VERSION}
    assert {EC.PRODUCER_VERSION, PC.PRODUCER_VERSION} <= set(qualified)


def test_only_the_capture_timer_passes_scheduled_and_a_skip_is_not_a_failure() -> None:
    for name in UNITS:
        s = _service(name)
        assert ("--scheduled" in s["ExecStart"][0]) == (name == "grid-d1-price-capture")
        assert s.get("SuccessExitStatus") == (["75"] if "-E 75" in s["ExecStart"][0] else None)
    collector = [n for n in UNITS if "edgar" in n]
    assert all(COLLECTOR_LOCK in _service(n)["ExecStart"][0] for n in collector)
    assert CAPTURE_LOCK in _service("grid-d1-price-capture")["ExecStart"][0]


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
    }
    for name, times in want.items():
        assert [e.replace(tzinfo=None) for e in _week(name, monday)] == [t.replace(tzinfo=None) for t in times], name
    assert len(want["grid-d1-edgar-poll"]) == 5 * 55  # 06:00..19:30 every 15 minutes


# ----------------------------------------------------------------------------------- the capture's session check


def _condition(today: str) -> list[str]:
    """The template's ExecCondition argv, as systemd unquotes it, with today's date fixed and the venv swapped
    for this interpreter."""
    (value,) = _service("grid-d1-price-capture")["ExecCondition"]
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
def test_the_capture_runs_on_sessions_only(today: str, code: int) -> None:
    argv = _condition(today)
    argv[2] = argv[2].replace("from datetime import datetime", "from datetime import date, datetime")
    got = subprocess.run(argv, cwd=REPO, capture_output=True, text=True, check=False, timeout=60)
    assert got.returncode == code, got.stderr


def test_an_error_in_the_session_check_fails_the_unit_instead_of_skipping() -> None:
    argv = _condition('datetime.now(ZoneInfo("America/New_York")).date()')
    argv[2] = argv[2].replace("analysis.d1_selection", "analysis.d1_selection_missing")
    got = subprocess.run(argv, cwd=REPO, capture_output=True, text=True, check=False, timeout=60)
    assert got.returncode == 255 and "session check failed" in got.stderr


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
