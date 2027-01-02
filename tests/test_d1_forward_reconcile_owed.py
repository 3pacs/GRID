"""The days whose reconcile is still owed (``ingestion/d1_forward/reconcile_owed.py``; GRID #1129).

Real hash-chained run records (``store.RunLog``) in a temporary run directory. No database or network.
"""

from __future__ import annotations

import subprocess
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import edgar_collector_v2 as C2
from ingestion.d1_forward import reconcile_owed as RO
from ingestion.d1_forward import store as ST

REPO = Path(__file__).resolve().parent.parent


def _run(root: Path, day: str, status: str | None = "OK", mode: str = "reconcile") -> None:
    """One recorded run for ``day``; ``status`` None is a run that died without an end."""
    at = datetime.combine(date.fromisoformat(day), datetime.min.time(), UTC) + timedelta(days=1, hours=11)
    with ST.RunLog(root, EC.PRODUCER, EC.PRODUCER_VERSION, f"{mode}-{day}-{status}", clock=lambda: at) as log:
        log.write("run_start", mode=mode, day=day)
        if status:
            log.write("run_end", mode=mode, day=day, status=status)


def _owed(root: Path, before: str) -> list[str]:
    return [d.isoformat() for d in RO.owed(root, date.fromisoformat(before)).automatic]


def test_the_late_index_of_2026_12_29_is_owed_until_a_reconcile_of_it_ends(tmp_path: Path) -> None:
    for day, status in (("2026-12-21", "OK"), ("2026-12-22", "OK"), ("2026-12-23", "OK"), ("2026-12-24", "FAILED"),
                        ("2026-12-25", "FAILED"), ("2026-12-28", "OK"), ("2026-12-29", "FAILED")):
        _run(tmp_path, day, status)
    # the announced closure (12-24) and Christmas have no index; the weekend has none either
    assert _owed(tmp_path, "2026-12-30") == ["2026-12-29"]
    _run(tmp_path, "2026-12-30")
    assert _owed(tmp_path, "2026-12-31") == ["2026-12-29"]  # the next day's own OK run does not hide it
    _run(tmp_path, "2026-12-29", "OK")
    assert _owed(tmp_path, "2026-12-31") == []


@pytest.mark.parametrize(("status", "owed"), [("OK", []), ("PARTIAL", ["2026-12-15"]), ("FAILED", ["2026-12-15"]),
                                              (None, ["2026-12-15"])])
def test_only_a_run_that_ended_ok_reconciles_a_day(tmp_path: Path, status: str | None, owed: list) -> None:
    _run(tmp_path, "2026-12-14")
    _run(tmp_path, "2026-12-15", status)
    assert _owed(tmp_path, "2026-12-16") == owed


def test_a_first_reconcile_that_died_without_an_end_is_owed(tmp_path: Path) -> None:
    _run(tmp_path, "2026-12-15", None)
    assert _owed(tmp_path, "2026-12-16") == ["2026-12-15"]


def test_a_day_with_no_run_at_all_is_owed_oldest_first(tmp_path: Path) -> None:
    _run(tmp_path, "2026-12-14")
    _run(tmp_path, "2026-12-16")
    assert _owed(tmp_path, "2026-12-19") == ["2026-12-15", "2026-12-17", "2026-12-18"]


def test_nothing_is_owed_before_the_first_recorded_reconcile_or_without_one(tmp_path: Path) -> None:
    assert _owed(tmp_path, "2026-12-16") == []
    _run(tmp_path, "2026-12-15", mode="poll")
    assert _owed(tmp_path, "2026-12-17") == []
    _run(tmp_path, "2026-12-16")
    assert _owed(tmp_path, "2026-12-17") == []


def test_the_cap_bounds_the_retries_and_never_the_debt(tmp_path: Path) -> None:
    _run(tmp_path, "2026-12-01", "FAILED")
    for i in range(1, 60):
        _run(tmp_path, (date(2026, 12, 1) + timedelta(days=i)).isoformat())
    late = date(2026, 12, 1)
    assert RO.owed(tmp_path, date(2026, 12, 15)) == RO.Owed((late,), ())
    assert RO.owed(tmp_path, date(2026, 12, 16)) == RO.Owed((), (late,))
    assert RO.owed(tmp_path, date(2027, 1, 29)) == RO.Owed((), (late,))
    _run(tmp_path, "2026-12-01", "OK")
    assert not RO.owed(tmp_path, date(2027, 1, 29))


def test_the_collectors_own_partial_run_is_owed_through_the_next_day_until_it_ends_ok(tmp_path: Path,
                                                                                    monkeypatch) -> None:
    """Real v2 reconciles, with the database and the SEC stubbed: a filing that fails once, then is stored."""
    clock = {"now": datetime(2026, 12, 16, 11, 15, tzinfo=UTC)}
    fails = {"0000999001-26-000001"}
    monkeypatch.setattr(ST, "db_now", lambda _e: clock["now"])
    monkeypatch.setattr(EC, "known_accessions", lambda _e, _a: set())
    monkeypatch.setattr(EC, "parse_daily_index", lambda _raw: [("0000999001-26-000001", "8-K", "0000999001")])
    monkeypatch.setattr(C2, "collect", lambda _e, _f, _l, todo, raw_dir: ([], [(a, s) for a, _, s in todo if a in fails]))

    def reconcile(day: date) -> dict:
        clock["now"] += timedelta(minutes=1)
        return C2.reconcile(None, lambda _url: b"", tmp_path, day, keep_raw=False)

    first = reconcile(date(2026, 12, 15))
    assert (first["status"], first["failed"]) == ("PARTIAL", 1)
    assert _owed(tmp_path, "2026-12-16") == ["2026-12-15"]
    fails.clear()
    assert reconcile(date(2026, 12, 16))["status"] == "OK"
    assert _owed(tmp_path, "2026-12-17") == ["2026-12-15"]  # the next day's OK run does not pay for it
    assert reconcile(date(2026, 12, 15))["status"] == "OK"
    assert _owed(tmp_path, "2026-12-17") == []


def test_edgar_is_open_on_good_friday_and_closed_on_veterans_day(tmp_path: Path) -> None:
    _run(tmp_path, "2027-03-25")
    assert _owed(tmp_path, "2027-03-29") == ["2027-03-26"]
    _run(tmp_path, "2027-11-10")
    assert _owed(tmp_path, "2027-11-13")[-1] == "2027-11-12"
    assert "2027-11-11" not in _owed(tmp_path, "2027-11-13")


def test_the_units_command_prints_the_days_alone_on_stdout(tmp_path: Path) -> None:
    # the unit's shell reads stdout as the list of days: a log line there would become a date
    _run(tmp_path, "2026-11-02", "FAILED")
    for i in range(1, 43):
        _run(tmp_path, (date(2026, 11, 2) + timedelta(days=i)).isoformat())
    env = {"PATH": "/usr/bin:/bin", "GRID_D1_RUN_DIR": str(tmp_path), "TESTING": "true", "DB_PASSWORD": "testpass",
           "GRID_JWT_SECRET": "test-secret-ci", "PYTHONPATH": str(REPO), "HOME": str(tmp_path)}
    got = subprocess.run([sys.executable, "-m", "ingestion.d1_forward.reconcile_owed", "--before", "2026-12-17"],
                         cwd=REPO, env=env, capture_output=True, text=True, timeout=120, check=False)
    assert got.returncode == 0, got.stderr[-500:]
    assert got.stdout == "2026-12-15\n2026-12-16\n"
    assert "needs a hand run: 2026-11-02" in got.stderr
