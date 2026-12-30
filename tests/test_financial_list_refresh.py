"""Hermes' rebuild step for lists whose SEC data moved (GRID #1990).

The rebuild itself runs against real PostgreSQL in
``tests/test_sec_financial_periods_pg.py``.
"""
from __future__ import annotations

import threading
from datetime import date, timedelta
from unittest.mock import MagicMock

import pytest

from intelligence import financial_list_refresh as flr
from scripts import hermes_operator as ho
from scripts.hermes_health import OperatorState
from store import financial_generation as gen


@pytest.fixture(autouse=True)
def fresh_step(monkeypatch):
    monkeypatch.setattr(ho, "_FINANCIAL_LIST_REFRESH", {"token": 0, "not_before": None})


def run_step(dry_run=False):
    result: dict = {}
    ho._run_financial_list_refresh_step(MagicMock(), OperatorState(), dry_run, result)
    return result


def test_quiet_cycle_reports_nothing_and_checks_again_next_cycle(monkeypatch):
    refresh = MagicMock(return_value={"failed": False})
    monkeypatch.setattr(flr, "refresh_stale_lists", refresh)
    assert run_step() == {} and run_step() == {}
    assert refresh.call_count == 2


def test_dry_run_does_not_rebuild(monkeypatch):
    refresh = MagicMock()
    monkeypatch.setattr(flr, "refresh_stale_lists", refresh)
    assert run_step(dry_run=True) == {}
    refresh.assert_not_called()


def test_failure_waits_before_the_next_try_and_success_clears_the_wait(monkeypatch):
    refresh = MagicMock(return_value={"failed": True, "fundamental_divergence": {"status": "failed"}})
    monkeypatch.setattr(flr, "refresh_stale_lists", refresh)
    assert run_step()["financial_list_refresh"]["failed"] is True
    assert run_step() == {}
    assert refresh.call_count == 1
    ho._FINANCIAL_LIST_REFRESH["not_before"] -= timedelta(
        minutes=ho.FINANCIAL_LIST_REFRESH_BACKOFF_MINUTES + 1)
    refresh.return_value = {"failed": False}
    run_step()
    assert refresh.call_count == 2
    assert ho._FINANCIAL_LIST_REFRESH["not_before"] is None


def test_timed_out_worker_is_told_to_stop(monkeypatch):
    seen, release = {}, threading.Event()

    def slow(_engine, *, should_continue, **_kwargs):
        seen["go"] = should_continue
        release.wait(5)
        return {"failed": False}

    monkeypatch.setattr(flr, "refresh_stale_lists", slow)
    monkeypatch.setattr(ho, "FINANCIAL_LIST_REFRESH_TIMEOUT_SECONDS", 0.2)
    try:
        assert run_step()["financial_list_refresh"] == {"failed": True}
        assert seen["go"]() is False
        assert ho._FINANCIAL_LIST_REFRESH["not_before"] is not None
    finally:
        release.set()


DAY = date(2026, 12, 30)


@pytest.mark.parametrize("built, status, waiting", [
    ({}, "withheld", ["Energy", "Tech"]),
    ({"Tech": (True, "t")}, "partial", ["Energy"]),
    ({"Tech": (True, "t"), "Energy": (False, "e")}, "partial", ["Energy"]),
    # The sector map changed after the build: same data, other companies.
    ({"Tech": (True, "t"), "Energy": (True, "old")}, "partial", ["Energy"]),
    ({"Tech": (True, "t"), "Energy": (True, "e")}, "current", []),
])
def test_list_status_tells_waiting_from_nothing_qualified(monkeypatch, built, status, waiting):
    monkeypatch.setattr(flr, "expected_scopes", lambda _name: {"Tech": "t", "Energy": "e"})
    monkeypatch.setattr(flr, "list_build_state", lambda *_: {
        k: {"current": current, "scope_id": sid, "as_of": DAY, "rows_served": 3} for k, (current, sid) in built.items()})
    got = flr.list_status(None, "x")
    assert (got["status"], got["sectors_waiting"]) == (status, waiting)
    assert (got["reason"] is None) == (not waiting)
    assert got["rows_total"] == 3 * (2 - len(waiting))
    assert got["newest_as_of"] == (None if status == "withheld" else "2026-12-30")


def test_scope_is_the_same_for_the_same_companies():
    assert gen.scope_id(["NVDA", "amd ", "nvda", ""]) == gen.scope_id(["AMD", "NVDA"])
    assert gen.scope_id(["NVDA"]) != gen.scope_id(["NVDA", "AMD"])


def test_every_sector_has_a_scope_for_both_lists():
    from analysis.sector_map import SECTOR_MAP
    assert set(flr.expected_scopes("sector_health_snapshots")) == set(SECTOR_MAP)
    assert set(flr.expected_scopes("fundamental_divergence")) <= set(SECTOR_MAP)
    with pytest.raises(ValueError):
        flr.expected_scopes("other")


def test_a_stopped_rebuild_is_neither_rebuilt_nor_a_failure(monkeypatch):
    from intelligence import fundamental_divergence as fd
    states = iter([["Tech"], []])
    monkeypatch.setattr(flr, "list_status", lambda *_: {"sectors_waiting": next(states)})
    stop = MagicMock(return_value=True)
    snapshot = MagicMock(return_value={"written": 1, "aborted_stale": True})
    monkeypatch.setattr(fd, "snapshot_all", snapshot)
    out = flr.refresh_stale_lists(MagicMock(), as_of=DAY, snapshot_date=DAY,
                                  computed_at=MagicMock(), should_continue=stop)
    assert out["fundamental_divergence"]["status"] == "stopped" and out["failed"] is False
    assert snapshot.call_args.kwargs["should_continue"] is stop


def test_one_list_failing_does_not_stop_the_other(monkeypatch):
    from datetime import datetime, timezone
    from intelligence import fundamental_divergence as fd
    from intelligence import sector_health as sh
    states = iter([["Tech"], ["Tech"], []])
    monkeypatch.setattr(flr, "list_status", lambda *_: {"sectors_waiting": next(states)})
    monkeypatch.setattr(fd, "snapshot_all", MagicMock(side_effect=RuntimeError("price load")))
    health = MagicMock(return_value={"snapshots_written": 1})
    monkeypatch.setattr(sh, "snapshot_all_sectors", health)
    out = flr.refresh_stale_lists(MagicMock(), as_of=date(2026, 12, 30), snapshot_date=date(2026, 12, 30),
                                  computed_at=datetime(2026, 12, 30, tzinfo=timezone.utc))
    assert out["failed"] is True
    assert out["fundamental_divergence"]["status"] == "failed"
    assert out["sector_health_snapshots"]["status"] == "rebuilt"
    assert health.call_args.kwargs["sectors"] == ["Tech"]
