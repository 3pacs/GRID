"""Schwab mode: one capture of SPY's chain in the last minutes of the regular session.

Pins (2026-12-08):

* ``scripts/run_options_closing.py`` runs only in schwab mode, on a session day,
  inside the closing window of that day's own cash close (full day or half day),
  and touches no provider, database or lock otherwise;
* a run is one subset ``pull_all`` for the closing tickers under its own writer
  label: one Schwab call, no Yahoo name, no cursor, no catalog publication, and
  the dedicated-timer hand-off never applies to it;
* the shared-ledger hold and the owner's writer policy stop it like any
  secondary writer, with exit 0;
* the unit and timer templates are what the install note says.

Offline: every client is a stand-in; every state file is under tmp_path.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from ingestion import options, options_schwab
from ingestion.market_calendar import is_market_open, market_close_time
from scripts import run_options_closing as roc
from tests.test_options_dedicated_timer import SYSTEMD, _schwab_env, _seconds, _setup, _unit
from tests.test_options_schwab_provider import SESSION_NOW, _body

NY = ZoneInfo("America/New_York")
FULL_DAY = date(2026, 11, 5)       # a Thursday; SESSION_NOW's day (the stand-in chain is dated to it)
HALF_DAY = date(2026, 11, 27)      # the Friday after Thanksgiving: 13:00 close
HOLIDAY = date(2026, 11, 26)       # Thanksgiving
SATURDAY = date(2026, 11, 7)


def _ny(day: date, hour: int, minute: int, second: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, second, tzinfo=NY).astimezone(timezone.utc)


IN_WINDOW = _ny(FULL_DAY, 15, 54)


@pytest.fixture(autouse=True)
def _state(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(options, "_utc_now", lambda: SESSION_NOW)            # the puller's clock, 15:30 New York
    monkeypatch.setenv("GRID_OPTIONS_YAHOO_HOLD_FILE", str(tmp_path / "hold.json"))
    monkeypatch.setenv("GRID_OPTIONS_CLOSING_LOCK_FILE", str(tmp_path / "closing.lock"))
    monkeypatch.setenv("GRID_OPTIONS_TAIL_CURSOR_DIR", str(tmp_path))
    monkeypatch.delenv("GRID_OPTIONS_AUTOMATIC_WRITER_POLICY", raising=False)
    monkeypatch.setattr(options_schwab.time, "sleep", lambda _s: None)


def _main(capsys: pytest.CaptureFixture[str], moment: datetime = IN_WINDOW,
          engine: Any = None) -> tuple[int, dict[str, Any]]:
    rc = roc.main([], engine=engine if engine is not None else object(), now=lambda: moment)
    line = [ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("OPTIONS_CLOSING ")][-1]
    return rc, json.loads(line.removeprefix("OPTIONS_CLOSING "))


def _no_writer(monkeypatch: pytest.MonkeyPatch, why: str) -> None:
    monkeypatch.setattr(options, "OptionsPuller", lambda **_kw: pytest.fail(why))


# ── the fixture days are what the tests say they are ─────────────────────


def test_the_calendar_days_used_here() -> None:
    assert is_market_open(FULL_DAY) and market_close_time(FULL_DAY).hour == 16
    assert is_market_open(HALF_DAY) and market_close_time(HALF_DAY).hour == 13
    assert not is_market_open(HOLIDAY) and not is_market_open(SATURDAY)
    assert SESSION_NOW.astimezone(NY).date() == FULL_DAY


# ── refusals: nothing is touched ─────────────────────────────────────────


@pytest.mark.parametrize("env", [
    {"GRID_OPTIONS_PRIMARY_PROVIDER": None},
    {"GRID_OPTIONS_PRIMARY_PROVIDER": "cboe"},
    {"GRID_OPTIONS_PRIMARY_PROVIDER": "yahoo"},
    {"GRID_OPTIONS_SCHWAB_READERS": None},
    {"GRID_OPTIONS_SCHWAB_READERS": "everyone"},
], ids=lambda e: ",".join(f"{k.removeprefix('GRID_OPTIONS_')}={v}" for k, v in e.items()))
def test_the_runner_refuses_outside_schwab_mode(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
                                                tmp_path: Path, env: dict) -> None:
    _schwab_env(monkeypatch)
    for key, value in env.items():
        if value is None:
            monkeypatch.delenv(key, raising=False)
        else:
            monkeypatch.setenv(key, value)
    _no_writer(monkeypatch, "no writer outside schwab mode")
    rc, out = _main(capsys)
    assert rc == 0 and out["status"] == "REFUSED" and out["reason"].startswith("not in schwab mode")
    assert not (tmp_path / "closing.lock").exists()                           # no lock, no state touched


def test_the_selector_must_confirm_schwab(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    _schwab_env(monkeypatch)
    monkeypatch.setattr(options, "options_primary_provider", lambda: "cboe")
    _no_writer(monkeypatch, "selector said cboe")
    rc, out = _main(capsys)
    assert (rc, out["reason"]) == (0, "not in schwab mode: the provider selector did not choose schwab")


def test_the_dedicated_timer_flag_is_not_needed(monkeypatch: pytest.MonkeyPatch) -> None:
    _schwab_env(monkeypatch, flag=None)
    assert roc.refusal(IN_WINDOW) is None


@pytest.mark.parametrize(("moment", "reason"), [
    (_ny(FULL_DAY, 15, 51, 59), "outside the closing window"),     # one second early
    (_ny(FULL_DAY, 15, 58, 1), "outside the closing window"),      # one second late
    (_ny(FULL_DAY, 15, 2), "outside the closing window"),          # the daily scheduler's winter slot
    (_ny(FULL_DAY, 12, 54), "outside the closing window"),         # the half-day firing on a full day
    (_ny(FULL_DAY, 16, 0, 1), "outside the closing window"),       # after the close
    (_ny(HALF_DAY, 15, 54), "outside the closing window"),         # the full-day firing on a half day
    (_ny(HOLIDAY, 15, 54), "not a session day"),
    (_ny(SATURDAY, 15, 54), "not a session day"),
], ids=["early", "late", "15:02", "12:54-full-day", "post-close", "15:54-half-day", "holiday", "saturday"])
def test_the_runner_refuses_outside_the_closing_window(monkeypatch: pytest.MonkeyPatch,
                                                       capsys: pytest.CaptureFixture[str], tmp_path: Path,
                                                       moment: datetime, reason: str) -> None:
    _schwab_env(monkeypatch)
    _no_writer(monkeypatch, "outside the window")
    rc, out = _main(capsys, moment)
    assert rc == 0 and out["status"] == "REFUSED" and out["reason"].startswith(reason)
    assert not (tmp_path / "closing.lock").exists()


@pytest.mark.parametrize("moment", [
    _ny(FULL_DAY, 15, 52), _ny(FULL_DAY, 15, 54), _ny(FULL_DAY, 15, 58),
    _ny(HALF_DAY, 12, 52), _ny(HALF_DAY, 12, 54), _ny(HALF_DAY, 12, 58),
], ids=["15:52", "15:54", "15:58", "half-12:52", "half-12:54", "half-12:58"])
def test_the_window_is_eight_to_two_minutes_before_that_days_close(monkeypatch: pytest.MonkeyPatch,
                                                                   moment: datetime) -> None:
    _schwab_env(monkeypatch)
    assert roc.refusal(moment) is None
    opens, shuts = roc.window(moment)
    close = options_schwab.regular_session(moment.astimezone(NY).date())[1]
    assert (close - opens, close - shuts) == (timedelta(minutes=8), timedelta(minutes=2))
    assert not options_schwab.schwab_post_session(shuts)                      # the window ends inside the session


def test_the_window_follows_daylight_saving() -> None:
    summer = _ny(date(2026, 7, 6), 15, 54)                                    # 19:54Z in July
    assert summer.hour == 19 and IN_WINDOW.hour == 20
    opens, shuts = roc.window(summer)
    assert opens <= summer <= shuts


def test_every_closing_ticker_is_a_schwab_core_name(monkeypatch: pytest.MonkeyPatch) -> None:
    assert roc.CLOSING_TICKERS == ("SPY",)
    assert set(roc.CLOSING_TICKERS) <= set(options.EQUITY_TICKERS)
    _schwab_env(monkeypatch)
    monkeypatch.setattr(roc, "CLOSING_TICKERS", ("SPY", "ACIU"))               # a Yahoo-served name
    assert roc.refusal(IN_WINDOW) == "a closing ticker is not a Schwab core name"


def test_a_second_run_while_one_holds_the_lock_does_nothing(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    _schwab_env(monkeypatch)
    _no_writer(monkeypatch, "lock is held")
    held = roc._acquire(tmp_path / "closing.lock")
    assert held is not None
    try:
        rc, out = _main(capsys)
    finally:
        roc._release(held)
    assert (rc, out["status"], out["reason"]) == (0, "REFUSED", "another closing run holds the lock")
    assert oct((tmp_path / "closing.lock").stat().st_mode & 0o777) == "0o600"


# ── the run ──────────────────────────────────────────────────────────────


def test_the_call_is_one_subset_pull_under_its_own_writer(monkeypatch: pytest.MonkeyPatch,
                                                          capsys: pytest.CaptureFixture[str]) -> None:
    _schwab_env(monkeypatch)
    seen: dict[str, Any] = {}

    class Puller:
        def __init__(self, db_engine: Any) -> None:
            seen["engine"] = db_engine

        def pull_all(self, **kwargs: Any) -> options.OptionsPullResults:
            seen.update(kwargs)
            return options.OptionsPullResults([{"ticker": "SPY", "status": "FAILED", "rows_inserted": 0,
                                                "error": "x"}], full_universe=False)

    monkeypatch.setattr(options, "OptionsPuller", Puller)
    engine = object()
    rc, out = _main(capsys, engine=engine)
    assert seen == {"engine": engine, "tickers": ["SPY"], "capture_source": "options_closing"}
    assert rc == 1 and out["status"] == "FAILED"                              # the unit shows red
    assert out["writer"] == "options_closing" and out["tickers"] == ["SPY"]
    assert out["items"] == [{"ticker": "SPY", "status": "FAILED", "reason": None, "provider": None,
                             "rows_inserted": 0}]


def test_a_run_is_one_schwab_call_and_nothing_else(monkeypatch: pytest.MonkeyPatch,
                                                   capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    _schwab_env(monkeypatch, flag="1")                                        # even with the dedicated timer declared
    env = _setup(monkeypatch, _body())                                        # core = ["KO"], a Yahoo tail exists
    monkeypatch.setattr(roc, "CLOSING_TICKERS", ("KO",))
    rc, out = _main(capsys)
    assert rc == 0 and out["status"] != "FAILED", out
    assert [item["status"] for item in out["items"]] == ["SUCCESS"]
    assert out["items"][0]["rows_inserted"] > 0
    assert [symbol for symbol, _params in env.market.calls] == ["KO"]          # one Schwab call
    assert env.yahoo.calls == []                                              # no Yahoo name
    assert env.catalyst_calls == []                                           # an explicit list: no universe read
    assert env.writers == ["options_closing"]                                 # its own per-writer Schwab gap
    assert env.published == []                                                # a subset never publishes freshness
    assert not options_schwab.tail_cursor_file("options_closing").exists()    # no cursor
    assert options.dedicated_timer_handoff("options_closing") is None         # never handed off


def test_a_ledger_hold_skips_the_capture_and_exits_zero(monkeypatch: pytest.MonkeyPatch,
                                                        capsys: pytest.CaptureFixture[str]) -> None:
    _schwab_env(monkeypatch)
    env = _setup(monkeypatch, block="schwab_capture_hold")
    monkeypatch.setattr(roc, "CLOSING_TICKERS", ("KO",))
    rc, out = _main(capsys)
    assert rc == 0, out
    assert env.market.calls == [] and env.yahoo.calls == []                   # nothing requested
    assert [(item["status"], item["reason"]) for item in out["items"]] == [("SKIPPED", "schwab_capture_hold")]


# ── the owner's writer policy ────────────────────────────────────────────


def test_policy_unset_lets_it_run_and_passes_no_writer(monkeypatch: pytest.MonkeyPatch,
                                                       capsys: pytest.CaptureFixture[str]) -> None:
    _schwab_env(monkeypatch)
    env = _setup(monkeypatch, _body())
    monkeypatch.setattr(roc, "CLOSING_TICKERS", ("KO",))
    calls: list[dict[str, Any]] = []
    real = options.automatic_options_capture_guard

    def guard(engine: Any, **kwargs: Any) -> Any:
        calls.append(kwargs)
        return real(engine, **kwargs)

    monkeypatch.setattr(options, "automatic_options_capture_guard", guard)
    rc, _out = _main(capsys)
    assert rc == 0 and calls == [{}] and len(env.market.calls) == 1            # judged as a secondary writer


@pytest.mark.parametrize(("policy", "reason"), [
    ("daily_scheduler", "writer policy: daily_scheduler_owns_options"),
    ("typo", "writer policy: invalid_options_writer_policy"),
])
def test_a_refusing_policy_stops_it(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
                                    policy: str, reason: str) -> None:
    _schwab_env(monkeypatch)
    monkeypatch.setenv("GRID_OPTIONS_AUTOMATIC_WRITER_POLICY", policy)
    _no_writer(monkeypatch, "the policy refused")

    class Engine:
        def connect(self) -> Any:
            raise RuntimeError("observation unavailable")                     # a failed look never grants permission

    rc, out = _main(capsys, engine=Engine())
    assert (rc, out["status"], out["reason"]) == (0, "REFUSED", reason)


# ── the unit templates ───────────────────────────────────────────────────


def test_the_service_template_is_a_bounded_unprivileged_oneshot() -> None:
    text = (SYSTEMD / "grid-options-closing.service.template").read_text(encoding="utf-8")
    unit = dict(_unit("grid-options-closing.service.template"))
    assert unit["Type"] == "oneshot" and unit["User"] == "grid"
    assert unit["WorkingDirectory"] == "/data/grid_v4/grid_release"
    assert unit["EnvironmentFile"] == "/home/grid/grid_v4/grid_repo/.env"
    assert unit["ExecStart"] == ("/data/grid_v4/grid_venv-314/bin/python "
                                 "/data/grid_v4/grid_release/scripts/run_options_closing.py")
    assert "RuntimeMaxSec" not in unit
    assert unit["NoNewPrivileges"] == "yes" and unit["KillMode"] == "control-group"
    keys = [k for k, _v in _unit("grid-options-closing.service.template")]
    assert not {"ExecStartPre", "ExecStartPost", "ExecStopPost", "ExecStop", "PermissionsStartOnly",
                "Group", "SupplementaryGroups", "AmbientCapabilities"} & set(keys)
    assert not unit["ExecStart"].startswith(("+", "!", "-", "@", ":"))
    assert "# deploy-sync: managed" in text
    assert "TEMPLATE — NOT INSTALLED" in text.splitlines()[0]


def test_the_timer_fires_inside_the_window_of_each_close_and_the_unit_ends_before_it() -> None:
    pairs = _unit("grid-options-closing.timer.template")
    calendars = [v for k, v in pairs if k == "OnCalendar"]
    assert calendars == ["Mon..Fri *-*-* 15:54:00 America/New_York", "Mon..Fri *-*-* 12:54:00 America/New_York"]
    timeout = timedelta(seconds=_seconds(dict(_unit("grid-options-closing.service.template"))["TimeoutStartSec"]))
    for spec, day in zip(calendars, (FULL_DAY, HALF_DAY), strict=True):
        hour, minute = (int(x) for x in spec.split()[2].split(":")[:2])
        fires = _ny(day, hour, minute)
        opens, shuts = roc.window(fires)
        assert opens < fires < shuts                                          # with room on both sides
        assert fires + timeout < options_schwab.regular_session(day)[1]       # a stuck run is dead by the close
    timer = dict(pairs)
    assert timer["Persistent"] == "false" and timer["Unit"] == "grid-options-closing.service"
    assert timer["RandomizedDelaySec"] == "0" and timer["WantedBy"] == "timers.target"


@pytest.mark.skipif(shutil.which("systemd-analyze") is None, reason="systemd-analyze not installed")
def test_the_timer_calendars_parse() -> None:
    for spec in ("Mon..Fri *-*-* 15:54:00 America/New_York", "Mon..Fri *-*-* 12:54:00 America/New_York"):
        done = subprocess.run(["systemd-analyze", "calendar", spec], capture_output=True, text=True, timeout=30)
        assert done.returncode == 0, done.stderr
        assert f"Normalized form: {spec}" in done.stdout
