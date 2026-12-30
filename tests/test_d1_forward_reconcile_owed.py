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
    return [d.isoformat() for d in RO.owed_days(root, date.fromisoformat(before))]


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


@pytest.mark.parametrize(("status", "owed"), [("OK", []), ("PARTIAL", []), ("FAILED", ["2026-12-15"]),
                                              (None, ["2026-12-15"])])
def test_only_a_run_that_ended_ok_or_partial_reconciles_a_day(tmp_path: Path, status: str | None, owed: list) -> None:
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


def test_a_day_older_than_the_lookback_is_left_to_a_hand_run(tmp_path: Path) -> None:
    _run(tmp_path, "2026-12-01", "FAILED")
    got = RO.owed_days(tmp_path, date(2026, 12, 16))
    assert got[0] == date(2026, 12, 16) - timedelta(days=RO.LOOKBACK_DAYS)
    assert date(2026, 12, 1) in RO.owed_days(tmp_path, date(2026, 12, 15))


def test_edgar_is_open_on_good_friday_and_closed_on_veterans_day(tmp_path: Path) -> None:
    _run(tmp_path, "2027-03-25")
    assert _owed(tmp_path, "2027-03-29") == ["2027-03-26"]
    _run(tmp_path, "2027-11-10")
    assert _owed(tmp_path, "2027-11-13")[-1] == "2027-11-12"
    assert "2027-11-11" not in _owed(tmp_path, "2027-11-13")


def test_the_units_command_prints_the_days_alone_on_stdout(tmp_path: Path) -> None:
    # the unit's shell reads stdout as the list of days: a log line there would become a date
    _run(tmp_path, "2026-12-14")
    env = {"PATH": "/usr/bin:/bin", "GRID_D1_RUN_DIR": str(tmp_path), "TESTING": "true", "DB_PASSWORD": "testpass",
           "GRID_JWT_SECRET": "test-secret-ci", "PYTHONPATH": str(REPO), "HOME": str(tmp_path)}
    got = subprocess.run([sys.executable, "-m", "ingestion.d1_forward.reconcile_owed", "--before", "2026-12-17"],
                         cwd=REPO, env=env, capture_output=True, text=True, timeout=120, check=False)
    assert got.returncode == 0, got.stderr[-500:]
    assert got.stdout == "2026-12-15\n2026-12-16\n"
