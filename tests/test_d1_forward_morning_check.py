"""The forward-D1 morning check (``ingestion/d1_forward/morning_check.py``; GRID #1129, the #1722 review follow-up).

Each case builds a D1 run directory from real hash-chained run records (``store.RunLog``) for one session, then breaks
one thing. Green stays quiet, every red texts once through a mocked phone helper, an unreadable record fails closed,
and the check's own log line is never read as a producer's record. No database, network or systemd.
"""

from __future__ import annotations

import json
import subprocess
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import morning_check as MC
from ingestion.d1_forward import price_capture as PC
from ingestion.d1_forward import qualified_versions as QV
from ingestion.d1_forward import reconcile_owed as RO
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import universe_run as UR

S = date(2026, 12, 15)  # a Tuesday session; D is 2026-12-16 01:00 UTC
NOW = datetime(2026, 12, 16, 12, 0, tzinfo=UTC)  # 07:00 New York time, the morning after
REPO = Path(__file__).resolve().parent.parent
SYSTEMD = REPO / "deploy" / "systemd"


def _clock(t: datetime):
    return lambda: t


def _ok_systemctl(_args: list[str]) -> subprocess.CompletedProcess:
    return subprocess.CompletedProcess([], 0, stdout="", stderr="")


def _write_run(root: Path, producer: str, version: str, run_id: str, at: datetime, *lines: tuple[str, dict]) -> None:
    with ST.RunLog(root, producer, version, run_id, clock=_clock(at)) as log:
        for kind, fields in lines:
            log.write(kind, **fields)


def build(root: Path, *, closing: dict | None = None, capture: dict | None = None, snapshot: dict | None = None,
          decide: dict | None = None, start: dict | None = None, reconcile: dict | None = None,
          skip: tuple[str, ...] = ()) -> Path:
    """A run directory in which session S is green; each keyword overrides one run's ``run_end`` fields."""
    poll_end = {"mode": "poll", "started_db": "2026-12-16T00:45:00Z", "ended_db": "2026-12-16T00:45:07Z",
                "status": "OK", "continuous": True, **(closing or {})}
    if "closing" not in skip:
        _write_run(root, EC.PRODUCER, EC.PRODUCER_VERSION, "poll-closing", datetime(2026, 12, 16, 0, 45, tzinfo=UTC),
                   ("run_start", {"mode": "poll", "started_db": poll_end["started_db"]}), ("run_end", poll_end))
    if "capture" not in skip:
        _write_run(root, PC.PRODUCER, PC.PRODUCER_VERSION, "capture-1810", datetime(2026, 12, 15, 23, 10, tzinfo=UTC),
                   ("run_end", {"mode": "daily", "scheduled": True, "session": S.isoformat(), "status": "OK",
                                "before_deadline": True, "failed": 0, "stored_new": 5800, "session_bar_missing": ["a"],
                                **(capture or {})}))
    if "snapshot" not in skip:
        _write_run(root, UR.PRODUCER, UR.PRODUCER_VERSION, "snap", datetime(2026, 12, 16, 0, 52, tzinfo=UTC),
                   ("run_end", {"mode": "snapshot", "session": S.isoformat(), "status": "OK",
                                "before_deadline": True, **(snapshot or {})}))
    if "decide" not in skip:
        rec = QV.load()
        e = QV.entry(rec, UR.PRODUCER_VERSION)
        st = {"mode": "decide", "session": S.isoformat(), "qualified": QV.producer_versions(rec),
              "code": {"files_sha256": dict(e["named_files"]), "revision": "c" * 40, "dirty": False}, **(start or {})}
        _write_run(root, UR.PRODUCER, UR.PRODUCER_VERSION, "decide", datetime(2026, 12, 16, 1, 1, tzinfo=UTC),
                   ("run_start", st),
                   ("run_end", {"mode": "decide", "session": S.isoformat(), "status": "OK", "decision_log": True,
                                "events": 0, **(decide or {})}))
    if "reconcile" not in skip:
        _write_run(root, EC.PRODUCER, EC.PRODUCER_VERSION, "reconcile", datetime(2026, 12, 16, 11, 15, tzinfo=UTC),
                   ("run_end", {"mode": "reconcile", "day": S.isoformat(), "status": "OK", "missed_by_polls": 0,
                                "started_db": "2026-12-16T11:15:00Z", "ended_db": "2026-12-16T11:15:07Z",
                                **(reconcile or {})}))
    return root


class Pusher:
    """A stand-in for ``subprocess.run`` of the phone helper."""

    def __init__(self, code: int = 0) -> None:
        self.calls: list[tuple[list[str], str]] = []
        self.code = code

    def __call__(self, argv: list[str], **kw) -> subprocess.CompletedProcess:
        self.calls.append((argv, kw.get("input", "")))
        return subprocess.CompletedProcess(argv, self.code, stdout="", stderr="no route" if self.code else "")


def _journal_of(run_id: str = "reconcile", status: str = "FAILED", code: int = 0):
    def journal(invocation: str) -> subprocess.CompletedProcess:
        assert invocation == "inv1"
        out = ("{\n" '  "mismatches": []\n' "}\n2026-12-16 11:15:06 | INFO | config loaded\n"
               + json.dumps({"continuous": None, "run_id": run_id, "status": status}) + "\n")
        return subprocess.CompletedProcess([], code, stdout=out, stderr="")

    return journal


def _main(root: Path, *args: str, systemctl=_ok_systemctl, journal=_journal_of(),
          pusher: Pusher | None = None, sleeps: list | None = None) -> tuple[int, Pusher]:
    pusher = pusher or Pusher()
    code = MC.main(["--push-cmd", "/opt/push-test", *args], root=root, systemctl=systemctl, journal=journal, runner=pusher,
                   now=NOW,                   sleep=(sleeps.append if sleeps is not None else lambda _s: None))
    return code, pusher


def _log(root: Path) -> list[dict]:
    return [json.loads(x) for x in (root / "checks" / "morning-check.jsonl").read_text().splitlines()]


# ----------------------------------------------------------------------------------------------------- green


def test_a_green_session_is_quiet_logs_one_line_and_exits_0(tmp_path: Path, capsys) -> None:
    (build(tmp_path) / "price_capture" / "raw").mkdir()
    (tmp_path / "price_capture" / "raw" / "x.gz").write_bytes(b"x" * 10_000)
    code, pusher = _main(tmp_path)
    assert code == 0 and pusher.calls == []
    (line,) = _log(tmp_path)
    assert line["session"] == S.isoformat() and line["status"] == "green" and line["red"] == []
    assert [i["name"] for i in line["items"]] == ["collector", "capture", "universe", "audit", "records", "units",
                                                    "reconcile"]
    assert all(i["ok"] for i in line["items"]) and line["alert"] == {"sent": False, "why": "quiet"}
    items = {i["name"]: i for i in line["items"]}
    assert items["capture"]["data"]["runs"][0]["session_bar_missing"] == 1
    assert items["audit"]["data"]["dirty"] is False and items["audit"]["data"]["trusted"] is True
    assert items["reconcile"]["detail"] == "OK: missed_by_polls 0"
    assert line["raw_bytes"]["price_capture"] >= 10_000
    assert "GREEN" in capsys.readouterr().out


def test_notify_green_sends_a_green_line(tmp_path: Path) -> None:
    code, pusher = _main(build(tmp_path), "--notify-green")
    assert code == 0
    ((argv, body),) = pusher.calls
    assert argv[0] == "/opt/push-test" and "green" in argv[argv.index("--title") + 1] and "GREEN" in body


def test_the_default_session_is_the_previous_weekday_in_new_york() -> None:
    assert MC.previous_weekday(date(2026, 12, 16)) == date(2026, 12, 15)
    assert MC.previous_weekday(date(2026, 12, 21)) == date(2026, 12, 18)  # a Monday checks Friday
    assert MC.today_new_york(datetime(2026, 12, 16, 3, 0, tzinfo=UTC)) == date(2026, 12, 15)


def test_a_day_that_is_not_a_session_is_said_and_exits_0(tmp_path: Path) -> None:
    code, pusher = _main(tmp_path, "--session", "2026-12-25")
    assert code == 0 and pusher.calls == []
    (line,) = _log(tmp_path)
    assert line["status"] == "not_a_session" and line["items"] == []


# -------------------------------------------------------------------------------------------------------- red


@pytest.mark.parametrize(("why", "kw", "red", "detail"), [
    ("no closing poll", {"skip": ("closing",)}, "collector", "NOT_RUN"),
    ("closing poll ended after D", {"closing": {"ended_db": "2026-12-16T01:05:00Z"}}, "collector", "ended after D"),
    ("closing poll with a gap", {"closing": {"continuous": False}}, "collector", "FAILED"),
    ("no capture", {"skip": ("capture",)}, "capture", "no scheduled daily capture"),
    ("capture FAILED", {"capture": {"status": "FAILED"}}, "capture", "FAILED"),
    ("a hand capture only", {"capture": {"scheduled": False}}, "capture", "no scheduled daily capture"),
    ("snapshot after D", {"snapshot": {"before_deadline": False}}, "universe", "no OK snapshot before D"),
    ("no snapshot", {"skip": ("snapshot",)}, "universe", "no snapshot"),
    ("no decide", {"skip": ("decide",)}, "universe", "no decide"),
    ("decide FAILED", {"decide": {"status": "FAILED"}}, "universe", "no OK decide with decision_log"),
    ("dirty decide", {"start": {"code": {"dirty": True, "revision": "c" * 40}}}, "audit", "dirty is True"),
    ("no reconcile", {"skip": ("reconcile",)}, "reconcile", "no reconcile of the day"),
    ("reconcile FAILED", {"reconcile": {"status": "FAILED"}}, "reconcile", "FAILED"),
])
def test_each_red_texts_once_and_exits_1(tmp_path: Path, why: str, kw: dict, red: str, detail: str) -> None:
    code, pusher = _main(build(tmp_path, **kw))
    assert code == 1, why
    (line,) = _log(tmp_path)
    assert red in line["red"], (why, line["red"])
    item = next(i for i in line["items"] if i["name"] == red)
    assert not item["ok"] and detail in item["detail"], (why, item["detail"])
    ((argv, body),) = pusher.calls
    assert argv[argv.index("--priority") + 1] == "high" and red in argv[argv.index("--title") + 1]
    assert f"RED {red}" in body and line["alert"] == {"sent": True}


def test_no_decision_log_is_also_an_untrusted_audit(tmp_path: Path) -> None:
    code, _ = _main(build(tmp_path, skip=("decide",)))
    (line,) = _log(tmp_path)
    assert code == 1 and {"universe", "audit"} <= set(line["red"])
    assert next(i for i in line["items"] if i["name"] == "audit")["data"]["why"] == ["no decision log"]


def test_a_broken_chain_is_red(tmp_path: Path) -> None:
    build(tmp_path)
    path = next((tmp_path / "price_capture").glob("runs-*.jsonl"))
    rec = json.loads(path.read_text().splitlines()[0])
    rec["stored_new"] = 1  # edited after the fact: its sha256 no longer matches
    path.write_text(json.dumps(rec, sort_keys=True, separators=(",", ":")) + "\n")
    code, _ = _main(tmp_path)
    (line,) = _log(tmp_path)
    item = next(i for i in line["items"] if i["name"] == "records")
    assert code == 1 and not item["ok"] and list(item["data"]["broken"]) == [str(path.relative_to(tmp_path))]


def test_a_failed_d1_unit_is_red_but_the_checks_own_unit_is_not(tmp_path: Path) -> None:
    build(tmp_path)

    def listing(units: list[str]):
        def run(args: list[str]) -> subprocess.CompletedProcess:
            assert args[:2] == ["list-units", "grid-d1-*"] and "--state=failed" in args
            return subprocess.CompletedProcess(args, 0, stdout="".join(
                f"{u} loaded failed failed GRID forward D1\n" for u in units), stderr="")
        return run

    assert _main(tmp_path, systemctl=listing([MC.SELF_UNIT]))[0] == 0
    code, _ = _main(tmp_path, systemctl=listing(["grid-d1-universe-decide.service", MC.SELF_UNIT]))
    item = next(i for i in _log(tmp_path)[-1]["items"] if i["name"] == "units")
    assert code == 1 and item["data"]["failed"] == ["grid-d1-universe-decide.service"]


def test_an_unreadable_record_fails_closed_after_one_retry(tmp_path: Path) -> None:
    build(tmp_path)
    with open(next((tmp_path / "universe_run").glob("runs-*.jsonl")), "a") as fh:
        fh.write('{"kind":"run_end","half a line')  # not JSON
    sleeps: list = []
    code, pusher = _main(tmp_path, sleeps=sleeps)
    line = _log(tmp_path)[0]
    assert code == 1 and "universe" in line["red"] and "audit" in line["red"] and len(pusher.calls) == 1
    item = next(i for i in line["items"] if i["name"] == "universe")
    assert item["detail"].startswith("could not check: JSONDecodeError") and MC.RETRY_SECONDS in sleeps


def test_a_systemctl_error_is_red(tmp_path: Path) -> None:
    def broken(args: list[str]) -> subprocess.CompletedProcess:
        return subprocess.CompletedProcess(args, 1, stdout="", stderr="Failed to connect to bus")

    assert _main(build(tmp_path), systemctl=broken)[0] == 1
    assert "units" in _log(tmp_path)[0]["red"]


def test_a_failed_alert_is_logged_and_still_exits_1(tmp_path: Path, capsys) -> None:
    code, pusher = _main(build(tmp_path, skip=("capture",)), pusher=Pusher(code=78))
    assert code == 1 and len(pusher.calls) == 1
    assert _log(tmp_path)[0]["alert"] == {"sent": False, "why": "exit 78: no route"}
    assert "alert not sent" in capsys.readouterr().err


def test_no_alert_sends_nothing(tmp_path: Path) -> None:
    code, pusher = _main(build(tmp_path, skip=("capture",)), "--no-alert")
    assert code == 1 and pusher.calls == [] and _log(tmp_path)[0]["alert"]["why"] == "--no-alert"


# ------------------------------------------------------------------------------------- it is not a producer


def test_the_checks_log_is_never_read_as_a_producers_record(tmp_path: Path) -> None:
    build(tmp_path)
    for _ in range(2):
        assert _main(tmp_path)[0] == 0  # the second run's record check reads past the first run's log line
    assert [p.name for p in MC.producer_dirs(tmp_path)] == ["edgar_collector", "price_capture", "universe_run"]
    assert not list((tmp_path / "checks").glob("runs-*.jsonl"))  # never a producer's file name
    assert EC.main(["verify-records"], root=tmp_path) == 0  # the producers' own check is untouched
    assert len(_log(tmp_path)) == 2


def test_the_module_reads_only() -> None:
    src = (REPO / "ingestion" / "d1_forward" / "morning_check.py").read_text(encoding="utf-8")
    for word in ("writer_engine", "RunLog(", "flock", "GRID_D1_WRITER_PASSWORD", "ntfy.sh", "--rerun"):
        assert word not in src, word


# ------------------------------------------------------------------------------------------------ the units


def _parse(path: Path) -> dict[str, list[str]]:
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


def test_the_service_reads_only_without_the_writer_password_or_any_lock() -> None:
    s = _parse(SYSTEMD / "grid-d1-morning-check.service.template")
    assert s["Type"] == ["oneshot"] and s["User"] == ["grid"] and s["UMask"] == ["0077"]
    assert s["EnvironmentFile"] == ["/home/grid/grid_v4/grid_repo/.env"]  # never /etc/grid/d1-forward.env
    assert "GRID_D1_RUN_DIR=/data/grid_v4/d1-forward" in s["Environment"]
    (exec_start,) = s["ExecStart"]
    assert "flock" not in exec_start and exec_start.endswith("-m ingestion.d1_forward.morning_check'")
    assert "readlink -f /data/grid_v4/grid_release" in exec_start
    after = s["After"][0].split()
    assert {"grid-d1-edgar-reconcile.service", "grid-d1-universe-decide.service"} <= set(after)
    assert not {"Requires", "BindsTo", "Requisite", "PartOf"} & set(s)
    text = (SYSTEMD / "grid-d1-morning-check.service.template").read_text()
    assert "disable --now grid-d1-morning-check.timer" in text


def test_the_timer_is_0700_new_york_on_weekdays_and_persistent() -> None:
    t = _parse(SYSTEMD / "grid-d1-morning-check.timer.template")
    assert t["OnCalendar"] == ["Mon..Fri *-*-* 07:00:00 America/New_York"]
    assert t["Persistent"] == ["true"] and t["Unit"] == ["grid-d1-morning-check.service"]
    assert "RandomizedDelaySec" not in t and t["WantedBy"] == ["timers.target"]
    import tests.test_systemd_template_invariants as INV

    INV.test_zoned_timer_oncalendar_avoids_nightly_backup_window(SYSTEMD / "grid-d1-morning-check.timer.template")


def test_the_streamed_run_ends_are_the_stores_own(tmp_path: Path) -> None:
    build(tmp_path, decide={"note": 'a value with "kind":"run_end" in it'})
    _write_run(tmp_path, UR.PRODUCER, UR.PRODUCER_VERSION, "decoy", datetime(2026, 12, 16, 2, 0, tzinfo=UTC),
               ("failure", {"reason": '"kind":"run_end"'}))  # names run_end in a value: parsed, then dropped
    for producer in (EC.PRODUCER, PC.PRODUCER, UR.PRODUCER):
        assert MC._run_ends(tmp_path, producer) == ST.read_records(tmp_path, producer, ["run_end"])


def test_the_log_is_0600_whatever_the_umask(tmp_path: Path) -> None:
    import os

    old = os.umask(0o002)
    try:
        path = MC.append_log(tmp_path, {"kind": "d1_morning_check"})
    finally:
        os.umask(old)
    assert (path.stat().st_mode & 0o777) == 0o600 and (path.parent.stat().st_mode & 0o777) == 0o700


def test_the_runbook_installs_verifies_and_rolls_back_the_check() -> None:
    doc = (REPO / "docs" / "research" / "d1-forward-timers-v0.md").read_text(encoding="utf-8")
    sec = doc[doc.index("## 11. The morning check"):]
    for line in ("sudo install -m 0644 grid-d1-morning-check.service.template /etc/systemd/system/grid-d1-morning-check.service",
                 "sudo systemctl enable --now grid-d1-morning-check.timer",
                 "d1run ingestion.d1_forward.morning_check --no-alert",
                 "sudo systemctl disable --now grid-d1-morning-check.timer",
                 "sudo rm -f /etc/systemd/system/grid-d1-morning-check.timer /etc/systemd/system/grid-d1-morning-check.service",
                 "/data/grid_v4/d1-forward/checks/morning-check.jsonl", "/home/grid/bin/push-anik"):
        assert line in sec, line
    assert "d1-forward.env" in sec and "does not read" in sec  # no writer password


# ------------------------------------------------------------------------- R1: a crash outside the per-check guards


def _crashed(line: dict) -> None:
    assert line["status"] == "red" and line["red"] == ["check"]
    (item,) = line["items"]
    assert item["name"] == "check" and item["ok"] is False and item["detail"].startswith("the check crashed: ")


def test_an_unset_run_dir_texts_red_and_exits_1(monkeypatch, capsys) -> None:
    monkeypatch.delenv("GRID_D1_RUN_DIR", raising=False)
    monkeypatch.setattr(ST, "run_dir", lambda: (_ for _ in ()).throw(ST.D1StoreError("GRID_D1_RUN_DIR is not set")))
    pusher = Pusher()
    code = MC.main(["--push-cmd", "/opt/push-test", "--session", S.isoformat()], runner=pusher, now=NOW)
    assert code == 1
    ((argv, text),) = pusher.calls
    assert argv[:5] == ["/opt/push-test", "--title", f"GRID D1 {S}: RED check", "--priority", "high"]
    assert "GRID_D1_RUN_DIR is not set" in text and "RED check" in text
    assert "log not written" in capsys.readouterr().err  # no run dir, so no log: the text and the exit carry it


def test_a_crash_in_the_run_texts_red_logs_and_exits_1(tmp_path: Path, monkeypatch) -> None:
    build(tmp_path)
    monkeypatch.setattr(MC, "run", lambda *_a, **_k: (_ for _ in ()).throw(RuntimeError("calendar broke")))
    code, pusher = _main(tmp_path)
    assert code == 1 and len(pusher.calls) == 1 and "RuntimeError: calendar broke" in pusher.calls[0][1]
    (line,) = _log(tmp_path)
    _crashed(line)
    assert line["session"] == "2026-12-15" and line["alert"] == {"sent": True}


def test_a_failed_import_texts_red_and_exits_1(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(MC, "_IMPORT_ERROR", ImportError("no module named config"))
    code, pusher = _main(tmp_path)
    assert code == 1 and len(pusher.calls) == 1 and "ImportError: no module named config" in pusher.calls[0][1]
    _crashed(_log(tmp_path)[0])


def test_bad_arguments_text_red_and_exit_2(tmp_path: Path) -> None:
    pusher = Pusher()
    code = MC.main(["--push-cmd", "/opt/push-test", "--session", "not-a-date"], root=tmp_path, runner=pusher, now=NOW)
    assert code == 2 and len(pusher.calls) == 1 and "bad arguments" in pusher.calls[0][1]
    line = _log(tmp_path)[0]
    _crashed(line)
    assert line["session"] == "unknown"


def test_a_green_day_whose_log_cannot_be_written_texts_red(tmp_path: Path, monkeypatch) -> None:
    build(tmp_path)
    real = MC.append_log
    calls = []

    def flaky(root, result):
        calls.append(result["status"])
        if len(calls) == 1:
            raise OSError("disk full")
        return real(root, result)

    monkeypatch.setattr(MC, "append_log", flaky)
    code, pusher = _main(tmp_path)
    assert code == 1 and calls == ["green", "red"] and len(pusher.calls) == 1
    assert "OSError: disk full" in pusher.calls[0][1]


def test_a_red_day_whose_log_cannot_be_written_texts_once(tmp_path: Path, monkeypatch) -> None:
    build(tmp_path, skip=("reconcile",))
    monkeypatch.setattr(MC, "append_log", lambda *_a: (_ for _ in ()).throw(OSError("disk full")))
    code, pusher = _main(tmp_path)
    assert code == 1 and len(pusher.calls) == 1 and "RED (reconcile)" in pusher.calls[0][1]


def test_a_crash_with_no_alert_sends_nothing_and_still_exits_1(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(MC, "_IMPORT_ERROR", ImportError("x"))
    code, pusher = _main(tmp_path, "--no-alert")
    assert code == 1 and pusher.calls == []
    assert _log(tmp_path)[0]["alert"] == {"sent": False, "why": "--no-alert"}


def test_as_the_units_program_an_unset_run_dir_texts_red(tmp_path: Path) -> None:
    """The reviewer's reproduction, end to end: ``python -m`` with no run directory still texts and exits 1."""
    import os
    import sys

    got = tmp_path / "pushed.txt"
    helper = tmp_path / "push"
    helper.write_text(f'#!/bin/sh\nprintf "%s\\n" "$*" > {got}\ncat >> {got}\n')
    helper.chmod(0o700)
    env = {k: v for k, v in os.environ.items() if k != "GRID_D1_RUN_DIR"}
    env |= {"PYTHONPATH": str(REPO), "GRID_D1_PUSH_CMD": str(helper)}
    done = subprocess.run([sys.executable, "-m", "ingestion.d1_forward.morning_check", "--session", S.isoformat()],
                          cwd=tmp_path, env=env, capture_output=True, text=True, timeout=120, check=False)
    assert done.returncode == 1, done.stderr[-2000:]
    sent = got.read_text()
    assert f"GRID D1 {S}: RED check" in sent and "the check crashed" in sent


# ------------------------------------------------------------------------------- EDGAR closed on a trading day

INDEX_URL = "https://www.sec.gov/Archives/edgar/daily-index/2026/QTR4/form.20261215.idx"
BLOCKED = {"stage": "run", "error": "Blocked", "reason": f"{INDEX_URL}: HTTP 403 (SEC fair-access block); stopping"}
STILL = {"high_water_after": "2026-12-15T02:50:09.000000Z"}  # 21:50 New York time on the 14th


SHOWN = "InvocationID=inv1\nExecMainCode=1\nExecMainStatus=2\n"
SEC = "https://www.sec.gov/announcement"


@pytest.fixture
def announced(monkeypatch) -> None:
    """S, an ordinary trading day, as if the SEC had announced EDGAR closed on it."""
    monkeypatch.setitem(RO.EDGAR_CLOSED, S, SEC)


def _failed(*units: str, shown: str = SHOWN, code: int = 0):
    def systemctl(args: list[str]) -> subprocess.CompletedProcess:
        if args[0] == "show":
            assert args[1] == MC.RECONCILE_UNIT
            return subprocess.CompletedProcess([], code, stdout=shown, stderr="")
        return subprocess.CompletedProcess([], 0, stdout="".join(f"{u} loaded failed failed x\n" for u in units),
                                           stderr="")

    return systemctl


_reconcile_failed_unit = _failed(MC.RECONCILE_UNIT)


def _reconcile(root: Path, *failures: dict, day: date = S, status: str = "FAILED", run_id: str = "reconcile",
               at: datetime = datetime(2026, 12, 16, 11, 15, tzinfo=UTC)) -> None:
    _write_run(root, EC.PRODUCER, EC.PRODUCER_VERSION, run_id, at,
               ("run_start", {"mode": "reconcile", "day": day.isoformat(), "started_db": at.isoformat()}),
               *(("failure", f) for f in failures),
               ("run_end", {"mode": "reconcile", "day": day.isoformat(), "status": status, "started_db": at.isoformat(),
                            "ended_db": at.isoformat()}))


def _closed(root: Path, *failures: dict, closing: dict | None = None) -> Path:
    build(root, closing=STILL if closing is None else closing, skip=("reconcile",))
    _reconcile(root, *(failures or (BLOCKED,)))
    return root


@pytest.mark.parametrize("failure", [BLOCKED, {"stage": "run", "error": "FileNotFoundError", "reason": INDEX_URL}])
def test_a_day_edgar_was_closed_is_green_and_says_so(announced, tmp_path: Path, failure: dict) -> None:
    code, pusher = _main(_closed(tmp_path, failure), systemctl=_reconcile_failed_unit)
    assert code == 0 and pusher.calls == []
    (line,) = _log(tmp_path)
    items = {i["name"]: i for i in line["items"]}
    why = "EDGAR closed, as the SEC announced: no daily index, and no filing recorded since 2026-12-14 21:50 ET"
    assert items["reconcile"]["detail"] == f"nothing to reconcile: {why}"
    assert items["reconcile"]["data"]["runs"][0]["status"] == "FAILED"  # the record is shown as it is
    assert items["reconcile"]["data"]["edgar_closed"]["source"] == SEC
    assert items["units"]["data"] == {"failed": [], "excused": {MC.RECONCILE_UNIT: why}}


@pytest.mark.parametrize(("why", "failures", "closing"), [
    ("a filing was disseminated that day", (BLOCKED,), {"high_water_after": "2026-12-15T05:00:00.000000Z"}),
    ("the closing poll had a gap", (BLOCKED,), {**STILL, "continuous": False}),
    ("the closing poll failed", (BLOCKED,), {**STILL, "status": "FAILED"}),
    ("no high-water mark", (BLOCKED,), {"high_water_after": None}),
    ("a high-water mark with no zone", (BLOCKED,), {"high_water_after": "2026-12-14T02:50:09"}),
    ("another day's index", ({**BLOCKED, "reason": BLOCKED["reason"].replace("1215", "1214")},), None),
    ("a filing's page refused", ({**BLOCKED, "reason": "https://www.sec.gov/x: HTTP 403"},), None),
    ("another missing file", ({"stage": "run", "error": "FileNotFoundError", "reason": "https://x.test/"},), None),
    ("a server error", ({**BLOCKED, "error": "BackfillError", "reason": f"{INDEX_URL}: HTTP 503"},), None),
    ("a 403 text from another error", ({**BLOCKED, "error": "BackfillError"},), None),
    ("another stage", ({**BLOCKED, "stage": "receipt"},), None),
    ("a second failure", (BLOCKED, {"stage": "receipt", "error": "X", "reason": "y"}), None),
])
def test_anything_less_than_a_closed_edgar_stays_red(announced, tmp_path: Path, why: str, failures: tuple, closing) -> None:
    code, _ = _main(_closed(tmp_path, *failures, closing=closing), systemctl=_reconcile_failed_unit)
    (line,) = _log(tmp_path)
    assert code == 1 and {"units", "reconcile"} <= set(line["red"]), why


def test_a_closed_edgar_excuses_only_the_reconcile_unit(announced, tmp_path: Path) -> None:
    code, _ = _main(_closed(tmp_path), systemctl=_failed(MC.RECONCILE_UNIT, "grid-d1-edgar-poll.service"))
    (line,) = _log(tmp_path)
    assert code == 1 and line["red"] == ["units"]
    assert next(i for i in line["items"] if i["name"] == "units")["data"]["failed"] == ["grid-d1-edgar-poll.service"]


def test_a_later_reconcile_owns_the_units_failed_state(announced, tmp_path: Path) -> None:
    _closed(tmp_path)
    _reconcile(tmp_path, BLOCKED, day=date(2026, 12, 14), run_id="later", at=datetime(2026, 12, 16, 11, 40, tzinfo=UTC))
    assert MC.edgar_closed(tmp_path, S) is None


@pytest.mark.parametrize("day", [S, date(2026, 12, 14)])
def test_a_later_reconcile_that_died_without_an_end_is_not_excused(announced, tmp_path: Path, day: date) -> None:
    _closed(tmp_path)
    _write_run(tmp_path, EC.PRODUCER, EC.PRODUCER_VERSION, "died", datetime(2026, 12, 16, 11, 40, tzinfo=UTC),
               ("run_start", {"mode": "reconcile", "day": day.isoformat(), "started_db": "2026-12-16T11:40:00Z"}))
    code, _ = _main(tmp_path, systemctl=_reconcile_failed_unit)
    assert code == 1 and {"units", "reconcile"} <= set(_log(tmp_path)[0]["red"])


@pytest.mark.parametrize("seen", ["newest", "oldest", "high_water_before", "high_water_after"])
def test_a_filing_an_earlier_poll_saw_that_day_is_not_undone_by_a_stale_closing_page(announced, tmp_path: Path,
                                                                                    seen: str) -> None:
    at = "2026-12-15T21:30:00.000000Z"  # 16:30 New York time on S; the closing poll's mark is back on the 14th
    end = {"mode": "poll", "started_db": "2026-12-15T21:45:00Z", "ended_db": "2026-12-15T21:45:07Z", "status": "OK",
           "continuous": True}
    _write_run(tmp_path, EC.PRODUCER, EC.PRODUCER_VERSION, "poll-1645", datetime(2026, 12, 15, 21, 45, tzinfo=UTC),
               ("run_start", {"mode": "poll", "started_db": end["started_db"],
                              **({seen: at} if seen == "high_water_before" else {})}),
               ("coverage", {"continuous": True, **({seen: at} if seen in ("newest", "oldest") else {})}),
               ("run_end", {**end, **({seen: at} if seen == "high_water_after" else {})}))
    code, _ = _main(_closed(tmp_path), systemctl=_reconcile_failed_unit)
    assert code == 1 and {"units", "reconcile"} <= set(_log(tmp_path)[0]["red"])


@pytest.mark.parametrize(("accepted", "closed"), [("2026-12-15T21:30:00.000000Z", False),
                                                    ("2026-12-16T04:59:59.000000Z", False),  # 23:59:59 on S
                                                    ("2026-12-16T11:00:10.000000Z", True)])
def test_a_feed_that_catches_up_the_next_morning_shows_edgar_was_open(announced, tmp_path: Path, accepted: str,
                                                                      closed: bool) -> None:
    _closed(tmp_path)
    newest = "2026-12-16T11:00:30.000000Z"  # the page's newest entry is the new day's; the filing under it may be S's
    _write_run(tmp_path, EC.PRODUCER, EC.PRODUCER_VERSION, "poll-0600", datetime(2026, 12, 16, 11, 0, tzinfo=UTC),
               ("run_start", {"mode": "poll", "started_db": "2026-12-16T11:00:00Z"}),
               ("coverage", {"continuous": True, "newest": newest}),
               ("fetched", {"accession": "0000000000-26-000001", "form": "8-K", "acceptance_utc": accepted}),
               ("run_end", {"mode": "poll", "started_db": "2026-12-16T11:00:00Z", "ended_db": "2026-12-16T11:01:00Z",
                            "status": "OK", "continuous": True, "high_water_after": newest}))
    assert (MC.edgar_closed(tmp_path, S) is not None) is closed


def test_the_next_days_filings_do_not_hide_a_closed_day(announced, tmp_path: Path) -> None:
    _closed(tmp_path)
    _write_run(tmp_path, EC.PRODUCER, EC.PRODUCER_VERSION, "poll-0600", datetime(2026, 12, 16, 11, 0, tzinfo=UTC),
               ("run_start", {"mode": "poll", "started_db": "2026-12-16T11:00:00Z"}),
               ("coverage", {"continuous": True, "newest": "2026-12-16T11:00:30.000000Z"}),
               ("run_end", {"mode": "poll", "started_db": "2026-12-16T11:00:00Z", "ended_db": "2026-12-16T11:01:00Z",
                            "status": "OK", "continuous": True, "high_water_after": "2026-12-16T11:00:30.000000Z"}))
    assert "since 2026-12-14 21:50 ET" in MC.edgar_closed(tmp_path, S).why


def test_a_reconcile_unit_that_has_not_failed_is_not_reported_as_excused(announced, tmp_path: Path) -> None:
    code, _ = _main(_closed(tmp_path))
    items = {i["name"]: i for i in _log(tmp_path)[0]["items"]}
    assert code == 0 and items["units"]["detail"] == "no grid-d1 unit failed"
    assert items["units"]["data"] == {"failed": []}


def test_a_day_with_an_earlier_reconcile_that_ran_is_not_a_closed_day(announced, tmp_path: Path) -> None:
    build(tmp_path, closing=STILL)  # its reconcile of S ended OK, so the SEC did publish the index
    _reconcile(tmp_path, BLOCKED, run_id="again", at=datetime(2026, 12, 16, 11, 40, tzinfo=UTC))
    assert MC.edgar_closed(tmp_path, S) is None


def test_a_reconcile_that_ran_is_not_a_closed_day(announced, tmp_path: Path) -> None:
    _closed(tmp_path)
    _reconcile(tmp_path, status="PARTIAL", run_id="again", at=datetime(2026, 12, 16, 11, 40, tzinfo=UTC))
    assert MC.edgar_closed(tmp_path, S) is None
    code, _ = _main(tmp_path, systemctl=_reconcile_failed_unit)
    assert code == 1 and _log(tmp_path)[0]["red"] == ["units"]


def test_the_same_records_on_a_day_the_sec_did_not_announce_stay_red(tmp_path: Path) -> None:
    code, _ = _main(_closed(tmp_path), systemctl=_reconcile_failed_unit)
    assert code == 1 and _log(tmp_path)[0]["red"] == ["units", "reconcile"]


def test_a_reconcile_that_ended_partial_is_not_a_closed_day_whatever_it_logged(announced, tmp_path: Path) -> None:
    build(tmp_path, closing=STILL, skip=("reconcile",))
    _reconcile(tmp_path, BLOCKED, status="PARTIAL")
    assert MC.edgar_closed(tmp_path, S) is None


def test_every_listed_closure_is_a_session_with_its_sec_announcement() -> None:
    assert date(2026, 12, 24) in RO.EDGAR_CLOSED
    for day, url in RO.EDGAR_CLOSED.items():
        assert MC.S.RegularCalendar().is_open(day) and url.startswith("https://www.sec.gov/")


@pytest.mark.parametrize(("why", "systemctl", "journal"), [
    ("a gate refused a later start", _failed(MC.RECONCILE_UNIT, shown=SHOWN.replace("Status=2", "Status=1")), None),
    ("killed", _failed(MC.RECONCILE_UNIT, shown=SHOWN.replace("Code=1", "Code=2")), None),
    ("no invocation", _failed(MC.RECONCILE_UNIT, shown="InvocationID=\nExecMainCode=1\nExecMainStatus=2\n"), None),
    ("systemctl show failed", _failed(MC.RECONCILE_UNIT, code=1), None),
    ("another run", _reconcile_failed_unit, _journal_of("other")),
    ("another status", _reconcile_failed_unit, _journal_of(status="PARTIAL")),
    ("the journal failed", _reconcile_failed_unit, _journal_of(code=1)),
    ("an empty journal", _reconcile_failed_unit, lambda _i: subprocess.CompletedProcess([], 0, stdout="", stderr="")),
])
def test_the_unit_is_excused_only_for_the_run_it_last_made(announced, tmp_path: Path, why: str, systemctl,
                                                           journal) -> None:
    code, _ = _main(_closed(tmp_path), systemctl=systemctl, journal=journal or _journal_of())
    (line,) = _log(tmp_path)
    assert code == 1 and line["red"] == ["units"], why  # the day itself is still explained
    units = next(i for i in line["items"] if i["name"] == "units")
    assert units["data"] == {"failed": [MC.RECONCILE_UNIT]} and "is not excused" in units["detail"]


def test_an_earlier_reconcile_that_failed_otherwise_is_not_hidden(announced, tmp_path: Path) -> None:
    build(tmp_path, closing=STILL, skip=("reconcile",))
    _reconcile(tmp_path, {"stage": "run", "error": "OperationalError", "reason": "x"}, run_id="first")
    _reconcile(tmp_path, BLOCKED, at=datetime(2026, 12, 16, 11, 40, tzinfo=UTC))
    assert MC.edgar_closed(tmp_path, S) is None


# --------------------------------------------------------------------------- an earlier day still owed a reconcile


def test_an_earlier_day_whose_index_came_late_stays_red_until_it_is_reconciled(tmp_path: Path) -> None:
    monday = date(2026, 12, 14)
    _reconcile(tmp_path, BLOCKED, day=monday, run_id="monday", at=datetime(2026, 12, 15, 11, 15, tzinfo=UTC))
    build(tmp_path)  # S itself is green
    code, pusher = _main(tmp_path)
    line = _log(tmp_path)[0]
    item = next(i for i in line["items"] if i["name"] == "reconcile")
    assert code == 1 and line["red"] == ["reconcile"] and len(pusher.calls) == 1
    assert item["detail"] == "OK: missed_by_polls 0; still owed, tried again each run: 2026-12-14"
    assert item["data"]["owed"] == {"automatic": ["2026-12-14"], "by_hand": []}
    _reconcile(tmp_path, day=monday, status="OK", run_id="caught-up", at=datetime(2026, 12, 16, 11, 14, tzinfo=UTC))
    assert _main(tmp_path)[0] == 0


def _journal_runs(*runs: tuple[str, str]):
    out = "\n".join(json.dumps({"run_id": r, "status": s}) for r, s in runs)
    return lambda _i: subprocess.CompletedProcess([], 0, stdout=out, stderr="")


@pytest.mark.parametrize(("runs", "green"), [
    ((("reconcile", "FAILED"), ("caught-up", "OK")), True),
    ((("reconcile", "FAILED"), ("caught-up", "PARTIAL")), False),
    ((("reconcile", "FAILED"), ("caught-up", "FAILED")), False),
    ((("caught-up", "OK"), ("reconcile", "FAILED")), False),
])
def test_a_catch_up_after_a_closed_day_is_excused_only_when_it_ended_ok(announced, tmp_path: Path, runs: tuple,
                                                                       green: bool) -> None:
    code, _ = _main(_closed(tmp_path), systemctl=_reconcile_failed_unit, journal=_journal_runs(*runs))
    assert (code == 0) is green
    assert _log(tmp_path)[0]["red"] == ([] if green else ["units"])


def test_a_debt_older_than_the_units_reach_stays_red_and_asks_for_a_hand_run(tmp_path: Path) -> None:
    old = date(2026, 11, 30)
    _reconcile(tmp_path, BLOCKED, day=old, run_id="old", at=datetime(2026, 12, 1, 11, 15, tzinfo=UTC))
    for i in range(1, (S - old).days):
        _reconcile(tmp_path, day=old + timedelta(days=i), status="OK", run_id=f"ok-{i}",
                   at=datetime(2026, 12, 1, 11, 15, tzinfo=UTC) + timedelta(days=i))
    build(tmp_path)
    code, _ = _main(tmp_path)
    item = next(i for i in _log(tmp_path)[0]["items"] if i["name"] == "reconcile")
    assert code == 1 and item["detail"] == "OK: missed_by_polls 0; still owed, needs a hand run: 2026-11-30"
    assert item["data"]["owed"] == {"automatic": [], "by_hand": ["2026-11-30"]}


def test_a_partial_reconcile_of_the_session_says_how_many_failed(tmp_path: Path) -> None:
    build(tmp_path, reconcile={"status": "PARTIAL", "failed": 2, "missed_by_polls": 5})
    _main(tmp_path)
    item = next(i for i in _log(tmp_path)[0]["items"] if i["name"] == "reconcile")
    assert item["ok"] is True and item["detail"] == "PARTIAL: missed_by_polls 5, failed 2"


@pytest.mark.parametrize(("status", "code", "red"), [
    ("OK", "2", []),  # the closed day, then a catch-up that ended OK: nothing hidden
    ("OK", "3", ["units"]),  # another catch-up failed without printing: its lock wait ran out
    ("FAILED", "3", ["units", "reconcile"]),
    ("PARTIAL", "3", ["units", "reconcile"]),
])
def test_a_closed_day_beside_a_catch_up_hides_no_failed_attempt(announced, tmp_path: Path, status: str, code: str,
                                                              red: list) -> None:
    monday = date(2026, 12, 14)
    _reconcile(tmp_path, BLOCKED, day=monday, run_id="monday", at=datetime(2026, 12, 15, 11, 15, tzinfo=UTC))
    _closed(tmp_path)
    _reconcile(tmp_path, day=monday, status=status, run_id="caught-up", at=datetime(2026, 12, 16, 11, 16, tzinfo=UTC))
    unit = _failed(MC.RECONCILE_UNIT, shown=SHOWN.replace("ExecMainStatus=2", f"ExecMainStatus={code}"))
    _main(tmp_path, systemctl=unit, journal=_journal_runs(("reconcile", "FAILED"), ("caught-up", status)))
    assert _log(tmp_path)[0]["red"] == red
