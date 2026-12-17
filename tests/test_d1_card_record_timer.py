"""The research-card record's timer (GRID #1131 item 4; review note 3 on #1747): docs/research/d1-forward-timers-v0.md §12.

The unit ``deploy/systemd/grid-d1-research-cards`` and its run script ``scripts/d1_card_record_run.sh`` are checked
against the runbook: the command, the gates, the order after decide, the New York calendar, the window, and the exit
status of each step. The script runs here with a stub interpreter in a throwaway git tree, as the unit runs it.
"""

from __future__ import annotations

import re
import shlex
import shutil
import subprocess
import time as time_mod
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import pytest

from analysis import d1_card_record as CR
from tests.test_d1_forward_timers import DOC, NY, PY, RELEASE, SYSTEMD, _elapses, _parse

REPO = Path(__file__).resolve().parent.parent
NAME = "grid-d1-research-cards"
SCRIPT = REPO / "scripts" / "d1_card_record_run.sh"
LOCK = "/tmp/grid-d1-research-cards.lock"
EXEC = (f"/bin/sh -c 'R=$$(/usr/bin/readlink -f {RELEASE}) && cd \"$$R\" && export PYTHONPATH=\"$$R\" "
        "&& /usr/bin/git diff --quiet HEAD -- "
        f"&& {PY} -m ingestion.d1_forward.qualified_versions check "
        f"&& exec /usr/bin/flock -w 1800 {LOCK} /bin/sh scripts/d1_card_record_run.sh {PY}'")


def _service() -> dict[str, list[str]]:
    return _parse(SYSTEMD / f"{NAME}.service.template")


def _timer() -> dict[str, list[str]]:
    return _parse(SYSTEMD / f"{NAME}.timer.template")


# ------------------------------------------------------------------------------------------------- the unit


def test_the_service_records_then_posts_as_a_gated_oneshot_without_the_writer_password() -> None:
    s = _service()
    assert s["Type"] == ["oneshot"] and s["User"] == ["grid"] and s["Group"] == ["grid"]
    assert s["WorkingDirectory"] == [RELEASE] and s["UMask"] == ["0077"]
    # it writes no row: the service's own (read-only) database settings and the run directory, never the writer env
    assert s["EnvironmentFile"] == ["/home/grid/grid_v4/grid_repo/.env"]
    assert "GRID_D1_RUN_DIR=/data/grid_v4/d1-forward" in s["Environment"]
    assert not any(e.startswith(("PYTHONPATH=", "GRID_D1_WRITER_PASSWORD")) for e in s["Environment"])
    assert s["ExecStart"] == [EXEC] and "ExecStartPre" not in s and "ExecCondition" not in s
    assert "qualified_versions versions" not in s["ExecStart"][0]  # no gate 3: not a qualified producer
    assert "agent-report" not in s["ExecStart"][0]  # the wrapper is found on systemd's PATH, by its own name
    assert "RefuseManualStart" not in s  # a hand start after a hand decide records that session at once
    assert s["TimeoutStartSec"] == ["90min"] and s["StandardOutput"] == ["journal"]
    assert f"sudo systemctl disable --now {NAME}.timer" in (SYSTEMD / f"{NAME}.service.template").read_text()


def test_it_starts_after_decide_and_the_timer_is_2015_new_york_on_weekdays() -> None:
    after = [u for v in _service()["After"] for u in v.split()]
    assert "grid-d1-universe-decide.service" in after
    t = _timer()
    assert t["OnCalendar"] == ["Mon..Fri *-*-* 20:15:00 America/New_York"]
    assert t["Persistent"] == ["true"] and t["Unit"] == [f"{NAME}.service"] and t["WantedBy"] == ["timers.target"]
    assert "RandomizedDelaySec" not in t
    decide = _parse(SYSTEMD / "grid-d1-universe-decide.timer.template")["OnCalendar"]
    assert decide == ["Mon..Fri *-*-* 20:01:00 America/New_York"]  # before it, by the clock too


def test_the_default_reporter_is_the_wrapper_by_name() -> None:
    import inspect

    assert 'p.add_argument("--reporter", default="agent-report"' in inspect.getsource(CR.main)


@pytest.mark.skipif(shutil.which("systemd-analyze") is None, reason="no systemd-analyze")
@pytest.mark.parametrize("monday", [date(2026, 1, 12), date(2026, 7, 13)], ids=["winter", "summer"])
def test_every_elapse_is_2015_new_york_and_before_the_next_open(monday: date) -> None:
    base = datetime.combine(monday, time(0), NY).astimezone(UTC) - timedelta(seconds=1)
    got = [e for e in _elapses(_timer()["OnCalendar"][0], base, 10) if e.astimezone(UTC) < base + timedelta(days=7)]
    assert [(e.date(), e.time()) for e in got] == [(monday + timedelta(days=i), time(20, 15)) for i in range(5)]


@pytest.mark.parametrize("on", [date(2026, 7, 15), date(2026, 12, 16)], ids=["EDT", "EST"])
def test_the_timer_is_outside_the_backup_window_and_the_invariants_read_it(on: date) -> None:
    import tests.test_systemd_template_invariants as INV

    utc = datetime.combine(on, time(20, 15), NY).astimezone(UTC)
    assert not time(3, 30) <= utc.time() < time(10, 30)
    path = SYSTEMD / f"{NAME}.timer.template"
    assert path in INV._all_timer_units() and f"{NAME}.timer.template" not in INV.BACKUP_WINDOW_EXEMPT_ZONED
    INV.test_zoned_timer_oncalendar_avoids_nightly_backup_window(path)
    INV.test_service_template_runs_from_release_tree(SYSTEMD / f"{NAME}.service.template")


# ------------------------------------------------------------------------------- the run, in the unit's own shell

STUB = """#!/bin/sh
case "$*" in
  *"qualified_versions check"*) exit "${STUB_CHECK:-0}" ;;
  *"analysis.d1_edgar_headers"*)
    if /usr/bin/flock -n "$D1_EDGAR_COLLECTOR_LOCK" true; then held=no; else held=yes; fi
    echo "RAN $* LOCK_HELD=$held" >> "$STUB_LOG"
    echo '{"kind": "edgar_headers"}'
    exit "${STUB_HDR:-0}" ;;
  *"analysis.d1_research_cards"*)
    echo "RAN $* CWD=$(pwd -P) PYTHONPATH=$PYTHONPATH RUN_DIR=$GRID_D1_RUN_DIR" >> "$STUB_LOG"
    echo '{"kind": "run", "recorded": {"written": 3}}'
    echo '{"kind": "record", "record": "A-CARD-LINE"}'
    exit "${STUB_REC:-0}" ;;
  *"analysis.d1_card_record --witness"*)
    echo "RAN $*" >> "$STUB_LOG"
    echo '{"kind": "card_record", "witness": {"delivered": []}}'
    exit "${STUB_WIT:-0}" ;;
  *) echo "UNEXPECTED $*" >> "$STUB_LOG"; exit 99 ;;
esac
"""


@pytest.fixture()
def tree(tmp_path: Path) -> dict:
    """A clean git tree that holds the run script, behind a symlink (the release path), and a stub interpreter."""
    if shutil.which("git") is None or not Path("/usr/bin/flock").exists():
        pytest.skip("needs git and /usr/bin/flock")
    real = tmp_path / "release-abc123"
    (real / "scripts").mkdir(parents=True)
    shutil.copy(SCRIPT, real / "scripts" / SCRIPT.name)
    env = {"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.invalid", "GIT_COMMITTER_NAME": "t",
           "GIT_COMMITTER_EMAIL": "t@example.invalid", "PATH": "/usr/bin:/bin", "HOME": str(tmp_path),
           "TMPDIR": str(tmp_path), "GRID_D1_RUN_DIR": str(tmp_path / "runs")}
    for cmd in (["git", "init", "-q"], ["git", "add", "-A"], ["git", "commit", "-qm", "c"]):
        subprocess.run(cmd, cwd=real, env=env, check=True)
    link = tmp_path / "grid_release"
    link.symlink_to(real)
    py = tmp_path / "py"
    py.write_text(STUB)
    py.chmod(0o755)
    fake = tmp_path / "bin"
    fake.mkdir()
    (fake / "date").write_text('#!/bin/sh\nif [ "$1" = "+%H%M" ] && [ -n "${STUB_HM-}" ]; then echo "$STUB_HM"; '
                               'exit 0; fi\nexec /usr/bin/date "$@"\n')
    (fake / "date").chmod(0o755)
    (fake / "systemctl").write_text('#!/bin/sh\necho "$*" >> "$STUB_LOG.systemctl"\n'
                                    '[ -n "${STUB_UNITS-}" ] && echo "$STUB_UNITS"\nexit "${STUB_SYSTEMCTL:-0}"\n')
    (fake / "systemctl").chmod(0o755)
    env["PATH"] = f"{fake}:{env['PATH']}"
    env["D1_EDGAR_COLLECTOR_LOCK"] = str(tmp_path / "collector.lock")
    locks = tmp_path / "locks"
    locks.mkdir()
    return {"real": real, "link": link, "py": py, "locks": locks, "log": tmp_path / "ran.log", "env": env,
            "tmp": tmp_path}


def _run(tree: dict, **stub: str) -> tuple[int, list[str], str]:
    (value,) = _service()["ExecStart"]
    argv = shlex.split(value.replace("$$", "$"))
    assert argv[:2] == ["/bin/sh", "-c"] and len(argv) == 3
    script = argv[2].replace("/tmp/grid-d1-", f"{tree['locks']}/grid-d1-")
    script = script.replace(PY, str(tree["py"])).replace(RELEASE, str(tree["link"]))
    stub.setdefault("hm", "2015")  # the timer's own time unless a test says otherwise
    env = {**tree["env"], "STUB_LOG": str(tree["log"]), **{f"STUB_{k.upper()}": v for k, v in stub.items()
                                                           if k != "days"}}
    if "days" in stub:
        env["D1_CARD_WINDOW_DAYS"] = stub["days"]
    got = subprocess.run(["/bin/sh", "-c", script], env=env, capture_output=True, text=True, check=False,
                         timeout=60)
    ran = tree["log"].read_text().splitlines() if tree["log"].exists() else []
    return got.returncode, ran, got.stdout + got.stderr


def _today() -> date:
    return datetime.now(NY).date()


def _window_of(tree: dict, width: int, **stub: str) -> tuple[int, list[str], str, date, date]:
    """Run it, and read the window it recorded. Note 4 on #1750: the script reads New York's date itself, so a
    run that crosses midnight may use either day; the window must be ``width`` days back from one of them, through the
    next day."""
    before = _today()
    code, ran, out = _run(tree, **stub)
    after = _today()
    rec = [x for x in ran if "analysis.d1_research_cards" in x]
    m = re.search(r"--from (\S+) --to (\S+) ", rec[0]) if rec else None
    assert m, (ran, out)
    lo, hi = (date.fromisoformat(x) for x in m.groups())
    assert hi - lo == timedelta(days=width + 1) and hi - timedelta(days=1) in {before, after}, (lo, hi)
    return code, ran, out, lo, hi


def test_it_records_the_window_then_posts_and_prints_only_the_run_line(tree: dict) -> None:
    code, ran, out, lo, hi = _window_of(tree, 14)
    assert code == 0, out
    hdr, rec, wit = ran
    assert hdr == f"RAN -m analysis.d1_edgar_headers --from {lo} --to {hi} --sec LOCK_HELD=yes"
    assert rec.startswith(f"RAN -m analysis.d1_research_cards --from {lo} --to {hi} --record CWD=")
    assert f"CWD={tree['real'].resolve()} PYTHONPATH={tree['real'].resolve()} " in rec
    assert rec.endswith(f"RUN_DIR={tree['tmp'] / 'runs'}")
    assert wit == "RAN -m analysis.d1_card_record --witness"
    assert '"kind": "run"' in out and "A-CARD-LINE" not in out and '"witness"' in out  # the cards stay in the record
    assert [p.name for p in tree["tmp"].glob("tmp.*")] == []  # the scratch output is removed


@pytest.mark.parametrize(("hdr", "rec", "wit", "want"), [
    ("0", "1", "0", 2), ("0", "1", "1", 2), ("1", "1", "1", 2), ("0", "0", "1", 5), ("1", "0", "1", 5),
    ("1", "0", "0", 6), ("0", "0", "0", 0)])
def test_every_step_runs_whatever_failed_before_and_each_failure_has_its_status(
        tree: dict, hdr: str, rec: str, wit: str, want: int) -> None:
    code, ran, _ = _run(tree, hdr=hdr, rec=rec, wit=wit)
    assert code == want and len(ran) == 3
    assert "analysis.d1_edgar_headers" in ran[0] and "analysis.d1_research_cards" in ran[1]
    assert ran[2] == "RAN -m analysis.d1_card_record --witness"


@pytest.mark.parametrize(("hm", "sec"), [("2004", False), ("2005", True), ("2015", True), ("2359", True),
                                         ("0000", True), ("0359", True), ("0400", False), ("0559", False),
                                         ("0600", False), ("1200", False), ("1945", False), ("1959", False)])
def test_sec_is_read_only_under_the_collector_s_lock_and_outside_poll_hours(tree: dict, hm: str, sec: bool) -> None:
    # note 4 on #1751: the SEC rate is per process, so --sec shares the collector's lock when no poll is due
    code, ran, _ = _run(tree, hm=hm)
    assert code == 0
    want = r" --sec LOCK_HELD=yes" if sec else r" LOCK_HELD=no"
    assert re.fullmatch(r"RAN -m analysis\.d1_edgar_headers --from \S+ --to \S+" + want, ran[0]), ran[0]


def test_the_header_run_waits_for_the_collector_and_fails_alone_when_it_cannot_get_the_lock(tree: dict) -> None:
    script = (tree["real"] / "scripts" / SCRIPT.name).read_text()
    assert "/usr/bin/flock -w 1800 9 || exit 1" in script and ') 9>>"$LOCK" ;;' in script
    assert "LOCK=${D1_EDGAR_COLLECTOR_LOCK-/tmp/grid-d1-edgar-collector.lock}" in script
    for unit in SYSTEMD.glob("grid-d1-edgar-*.service.template"):  # the lock every collector unit takes
        assert "/tmp/grid-d1-edgar-collector.lock" in unit.read_text(), unit.name
    holder = subprocess.Popen(["/usr/bin/flock", tree["env"]["D1_EDGAR_COLLECTOR_LOCK"], "sleep", "30"])
    try:
        script_fast = script.replace("flock -w 1800", "flock -w 1")
        (tree["real"] / "scripts" / SCRIPT.name).write_text(script_fast)
        subprocess.run(["git", "commit", "-qam", "fast"], cwd=tree["real"], env=tree["env"], check=True)
        code, ran, _ = _run(tree)
        assert code == 6 and len(ran) == 2  # no header run; the record and the witness still ran
    finally:
        holder.kill()
        holder.wait()


@pytest.mark.parametrize("why", ["dirty", "check"])
def test_a_gate_refuses_and_nothing_runs(tree: dict, why: str) -> None:
    stub: dict[str, str] = {}
    if why == "dirty":
        (tree["real"] / "scripts" / SCRIPT.name).write_text("#!/bin/sh\nexit 0\n")
    else:
        stub["check"] = "1"
    code, ran, _ = _run(tree, **stub)
    assert code == 1 and ran == []


def test_the_window_can_be_set_and_a_bad_window_runs_nothing(tree: dict) -> None:
    code, ran, _, _, _ = _window_of(tree, 3, days="3")
    assert code == 0
    tree["log"].unlink()
    for bad in ("x", "", "-1", "3d"):
        code, ran, _ = _run(tree, days=bad)
        assert code == 2 and ran == [], bad


def test_a_second_run_waits_for_its_own_lock() -> None:
    (value,) = _service()["ExecStart"]
    assert f"/usr/bin/flock -w 1800 {LOCK} " in value
    assert LOCK not in {"/tmp/grid-d1-edgar-collector.lock", "/tmp/grid-d1-price-capture.lock",
                        "/tmp/grid-d1-universe-run.lock"}  # its own: it never holds up a producer


# ------------------------------------------------------------------------------------------------ the runbook


def test_the_runbook_section_installs_verifies_stops_and_rolls_back() -> None:
    sec = DOC[DOC.index("## 12. The research-card record"):]
    for line in (f"sudo install -m 0644 {NAME}.service.template /etc/systemd/system/{NAME}.service",
                 f"sudo install -m 0644 {NAME}.timer.template   /etc/systemd/system/{NAME}.timer",
                 f"sudo systemctl enable --now {NAME}.timer", f"sudo systemctl disable --now {NAME}.timer",
                 f"sudo systemctl start {NAME}.service", f"sudo rm -f /etc/systemd/system/{NAME}.timer",
                 "d1run analysis.d1_card_record", "--check-vault"):
        assert line in sec, line
    assert "no writer password" in sec and "before 09:30" in sec and "`sent` line" in sec
    assert "After a hand decide" in sec



def _venue_lock(tree: dict) -> Path:
    path = Path(tree["env"]["GRID_D1_RUN_DIR"]) / "venue_history" / ".lock"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()
    return path


@pytest.mark.parametrize("why", ["unit", "activating", "run_lock", "systemctl_fails"])
def test_no_sec_page_is_read_while_a_venue_load_runs_and_the_rest_still_runs(tree: dict, why: str) -> None:
    # #1757 review: the venue load and this step must never share SEC's rate
    stub: dict[str, str] = {}
    holder = None
    if why == "unit":
        stub["units"] = "grid-d1-venue-load-full.service loaded active running GRID D1 venue load"
    elif why == "activating":
        stub["units"] = "grid-d1-venue-load-full.service loaded activating start GRID D1 venue load"
    elif why == "systemctl_fails":
        stub["systemctl"] = "1"
    else:
        holder = subprocess.Popen(["/usr/bin/flock", str(_venue_lock(tree)), "sleep", "30"])
        for _ in range(100):  # wait until the holder has it
            if subprocess.run(["/usr/bin/flock", "-n", str(_venue_lock(tree)), "true"],
                              check=False).returncode:
                break
            time_mod.sleep(0.05)
    try:
        code, ran, out = _run(tree, **stub)
    finally:
        if holder:
            holder.kill()
            holder.wait()
    assert code == 0 and len(ran) == 3, out
    assert re.fullmatch(r"RAN -m analysis\.d1_edgar_headers --from \S+ --to \S+ LOCK_HELD=yes", ran[0]), ran[0]
    assert '"status": "SKIPPED_VENUE_LOAD_ACTIVE"' in out
    asked = Path(f"{tree['log']}.systemctl").read_text()
    assert "list-units --plain --no-legend --state=active,activating grid-d1-venue-load*" in asked


def test_a_free_venue_run_lock_and_no_venue_unit_allow_sec(tree: dict) -> None:
    lock = _venue_lock(tree)
    code, ran, out = _run(tree)
    assert code == 0 and ran[0].endswith(" --sec LOCK_HELD=yes") and "SKIPPED" not in out
    free = subprocess.run(["/usr/bin/flock", "-n", str(lock), "true"], check=False)
    assert free.returncode == 0  # left as it was


def test_outside_the_sec_hours_the_venue_load_is_not_even_asked(tree: dict) -> None:
    code, ran, out = _run(tree, hm="1200", units="grid-d1-venue-load-full.service loaded active running x")
    assert code == 0 and ran[0].endswith(" LOCK_HELD=no") and "SKIPPED" not in out
    assert not Path(f"{tree['log']}.systemctl").exists()


def test_the_rate_arithmetic_in_the_script_matches_the_module() -> None:
    from analysis import d1_edgar_headers as HD

    script = SCRIPT.read_text()
    assert "one request a second" in script and HD.SEC_INTERVAL_S == 1.0
    assert "--sec-interval" not in script  # the script takes the module's default
