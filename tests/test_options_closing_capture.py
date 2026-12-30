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
* a 429 hold that ends inside the window is waited out (2026-12-11): nothing is
  requested while it stands, the puller still asks the ledger itself, and a
  hold that outlasts the window is a skip as before;
* request time is not source time (review of 2026-12-09): the window is
  checked again at the request boundary and on the response, and a stale,
  delayed or undated source is refused before anything is registered, so the
  day's earlier capture stays the latest;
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

from ingestion import options, options_schwab, schwab_usage
from ingestion.market_calendar import is_market_open, market_close_time
from scripts import run_options_closing as roc
from tests.test_options_dedicated_timer import SYSTEMD, _schwab_env, _seconds, _setup, _unit
from tests import test_options_schwab_provider as provider_tests
from tests.test_options_schwab_provider import SESSION_NOW, _body

NY = ZoneInfo("America/New_York")
FULL_DAY = date(2026, 11, 5)       # a Thursday; SESSION_NOW's day (the stand-in chain is dated to it)
HALF_DAY = date(2026, 11, 27)      # the Friday after Thanksgiving: 13:00 close
HOLIDAY = date(2026, 11, 26)       # Thanksgiving
SATURDAY = date(2026, 11, 7)


def _ny(day: date, hour: int, minute: int, second: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, second, tzinfo=NY).astimezone(timezone.utc)


IN_WINDOW = _ny(FULL_DAY, 15, 54)


def _ms(moment: datetime) -> int:
    return int(moment.timestamp() * 1000)


def _fresh(received: datetime = IN_WINDOW, age: float = 2.0, **over: Any) -> dict[str, Any]:
    """The stand-in chain with its underlying's last trade ``age`` seconds before ``received``."""
    body = _body(**over)
    if isinstance(body.get("underlying"), dict):
        traded = _ms(received - timedelta(seconds=age))
        body["underlying"] = {**body["underlying"], "tradeTime": traded, "quoteTime": traded + 500}
    return body


def _quote(body: dict[str, Any], day: date = FULL_DAY) -> Any:
    """What the real Schwab conversion hands the puller for ``body``."""
    return options_schwab.schwab_chain_pages([body], "KO", day)["quote"]


@pytest.fixture(autouse=True)
def _state(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(options, "_utc_now", lambda: IN_WINDOW)              # the puller's clock, 15:54 New York
    monkeypatch.setattr(provider_tests, "SESSION_NOW", IN_WINDOW)            # the stand-in database's clock too
    monkeypatch.setenv("GRID_OPTIONS_YAHOO_HOLD_FILE", str(tmp_path / "hold.json"))
    monkeypatch.setenv("GRID_OPTIONS_CLOSING_LOCK_FILE", str(tmp_path / "closing.lock"))
    monkeypatch.setenv("GRID_OPTIONS_TAIL_CURSOR_DIR", str(tmp_path))
    monkeypatch.delenv("GRID_OPTIONS_AUTOMATIC_WRITER_POLICY", raising=False)
    monkeypatch.setattr(options_schwab.time, "sleep", lambda _s: None)
    # No test reads this machine's own call ledger: no hold stands unless a test says so.
    monkeypatch.setattr(options_schwab, "schwab_rate_limit_hold_until", lambda *_a, **_kw: None)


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
    assert seen == {"engine": engine, "tickers": ["SPY"], "capture_source": "options_closing",
                    "source_gate": roc.source_refusal, "publish_gate": roc.first_schwab_batch_refusal,
                    "latest_send": _ny(FULL_DAY, 15, 58),                     # the window's end, for a run that did not
                    "latest_send_exclusive": True}                            # wait: a request must leave before it
    assert rc == 1 and out["status"] == "FAILED"                              # the unit shows red
    assert out["writer"] == "options_closing" and out["tickers"] == ["SPY"]
    assert out["items"] == [{"ticker": "SPY", "status": "FAILED", "reason": None, "provider": None,
                             "rows_inserted": 0}]


def test_a_run_is_one_schwab_call_and_nothing_else(monkeypatch: pytest.MonkeyPatch,
                                                   capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    _schwab_env(monkeypatch, flag="1")                                        # even with the dedicated timer declared
    env = _setup(monkeypatch, _fresh())                                       # core = ["KO"], a Yahoo tail exists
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
    env = _setup(monkeypatch, _fresh())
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


# ── request time is not source time ──────────────────────────────────────

# What the day already holds: the afternoon's Schwab capture.
EARLIER = {"batch_id": "the 14:23 capture", "source": "options_dedicated", "spot_provider": "schwab"}
# Or, on a day Schwab was not the afternoon's provider, a capture ordinary readers can see.
YAHOO_EARLIER = {"batch_id": "the 14:23 capture", "source": "options_smart", "spot_provider": "yahoo"}
DAY_QUESTION = "schwab_pb.snap_date = :snap_date"


def _answer_from_batches(monkeypatch: pytest.MonkeyPatch, db: Any) -> list[str]:
    """The fake database answers "is a Schwab batch registered today" from the batches it holds.

    Returns the statements it was sent, in order.
    """
    asked: list[str] = []
    real = db.execute

    def execute(statement: Any, params: dict | None = None) -> Any:
        sql = str(statement)
        asked.append(sql)
        if DAY_QUESTION in sql:
            hit = any(batch.get("spot_provider") == "schwab" for batch in db.batches)
            return provider_tests._Result((1,) if hit else None)
        return real(statement, params)

    monkeypatch.setattr(db, "execute", execute)
    return asked


def _day(monkeypatch: pytest.MonkeyPatch, held: list[dict[str, Any]], *answers: Any) -> Any:
    env = _setup(monkeypatch, *answers)
    monkeypatch.setattr(roc, "CLOSING_TICKERS", ("KO",))
    env.puller.engine.batches.extend(dict(batch) for batch in held)
    env.asked = _answer_from_batches(monkeypatch, env.puller.engine)
    return env


def _seeded(monkeypatch: pytest.MonkeyPatch, *answers: Any) -> Any:
    return _day(monkeypatch, [EARLIER], *answers)


def _untouched(env: Any) -> bool:
    db = env.puller.engine
    return db.batches == [EARLIER] and db.rows == [] and db.signals == [] and env.published == []


def test_the_diagnostic_labels_each_time_with_its_own_zone(monkeypatch: pytest.MonkeyPatch) -> None:
    _schwab_env(monkeypatch)
    want = ("outside the closing window (15:52:00 to 15:58:00 New York, 20:52:00Z to 20:58:00Z; now 21:05:00Z)")
    late = _ny(FULL_DAY, 16, 5)
    assert roc.refusal(late) == want
    assert roc.refusal(late.astimezone(NY)) == want                           # a New York-zoned clock: same text
    assert roc.refusal(_ny(HALF_DAY, 13, 5)) == (
        "outside the closing window (12:52:00 to 12:58:00 New York, 17:52:00Z to 17:58:00Z; now 18:05:00Z)")


def test_a_start_that_outlasts_the_window_requests_nothing(monkeypatch: pytest.MonkeyPatch,
                                                           capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    """In the window when it starts; the policy read returns after the window shut. Nothing is requested."""
    _schwab_env(monkeypatch)
    env = _seeded(monkeypatch, _fresh(_ny(FULL_DAY, 15, 58, 30)))             # a chain that would itself pass
    clock = {"now": _ny(FULL_DAY, 15, 57, 50)}
    monkeypatch.setattr(options, "_utc_now", lambda: clock["now"])

    def slow_guard(_engine: Any, **_kw: Any) -> None:
        clock["now"] = _ny(FULL_DAY, 15, 58, 30)                              # 40 s spent on the lock, engine and policy
        return None

    monkeypatch.setattr(options, "automatic_options_capture_guard", slow_guard)
    rc = roc.main([], engine=object(), now=lambda: clock["now"])
    out = json.loads([ln for ln in capsys.readouterr().out.splitlines()
                      if ln.startswith("OPTIONS_CLOSING ")][-1].removeprefix("OPTIONS_CLOSING "))
    assert (rc, out["status"]) == (0, "REFUSED")
    assert out["reason"].startswith("at the request boundary: outside the closing window")
    assert env.market.calls == [] and env.writers == []                       # no request, no gap consumed
    assert _untouched(env)                                                    # the earlier capture is still the latest
    assert roc._acquire(tmp_path / "closing.lock") is not None                # and the lock was given back


@pytest.mark.parametrize(("over", "age", "received", "reason"), [
    ({}, 2.0, IN_WINDOW, None),
    ({}, 30.0, IN_WINDOW, None),                                              # exactly the bound
    ({}, -5.0, IN_WINDOW, None),                                              # the provider's clock 5 s ahead
    ({}, 30.5, IN_WINDOW, "closing_source_stale"),
    ({}, 900.0, IN_WINDOW, "closing_source_stale"),                           # a 15-minute delayed feed, unflagged
    ({}, 24 * 3600.0, IN_WINDOW, "closing_source_undated"),                   # yesterday's trade
    ({}, -5.5, IN_WINDOW, "closing_source_ahead_of_clock"),
    ({"isDelayed": True}, 2.0, IN_WINDOW, "closing_source_delayed"),
    ({}, 2.0, _ny(FULL_DAY, 15, 51, 59), "closing_response_outside_window"),
    ({}, 2.0, _ny(FULL_DAY, 15, 58, 1), "closing_response_outside_window"),   # the response came back late
    ({}, 2.0, _ny(FULL_DAY, 16, 0, 1), "closing_response_outside_window"),
], ids=["fresh", "30s", "5s-ahead", "30.5s", "15min", "yesterday", "5.5s-ahead", "isDelayed", "early", "late", "closed"])
def test_the_source_rule(over: dict[str, Any], age: float, received: datetime, reason: str | None) -> None:
    assert roc.source_refusal(_quote(_fresh(received, age, **over)), received) == reason


def test_the_source_rule_refuses_what_it_cannot_read() -> None:
    good = _quote(_fresh())
    assert roc.source_refusal(good, IN_WINDOW) is None
    delayed_underlying = _fresh()
    delayed_underlying["underlying"]["delayed"] = True
    assert roc.source_refusal(_quote(delayed_underlying), IN_WINDOW) == "closing_source_delayed"
    no_time = _fresh()
    no_time["underlying"]["tradeTime"] = None
    assert roc.source_refusal(_quote(no_time), IN_WINDOW) == "closing_source_undated"
    for broken, reason in [
        (None, "closing_source_not_schwab"), ("quote", "closing_source_not_schwab"),
        ({"regularMarketPrice": 70.2, "regularMarketTime": IN_WINDOW.timestamp()}, "closing_source_not_schwab"),  # Yahoo's shape
        ({**good, "clockMetadata": {**good["clockMetadata"], "provider": "cboe"}}, "closing_source_not_schwab"),
        ({**good, "clockMetadata": {k: v for k, v in good["clockMetadata"].items() if k != "provider_delayed"}},
         "closing_source_delayed"),                                           # no flag is not "not delayed"
        ({**good, "clockMetadata": {**good["clockMetadata"], "provider_delayed": None}}, "closing_source_delayed"),
        ({**good, "clockMetadata": {**good["clockMetadata"], "underlying_trade_in_regular_session": False}},
         "closing_source_undated"),
        ({**good, "regularMarketTime": None}, "closing_source_undated"),
        ({**good, "regularMarketTime": True}, "closing_source_undated"),
        ({**good, "regularMarketTime": float("nan")}, "closing_source_undated"),
        ({**good, "regularMarketTime": "1794000000"}, "closing_source_undated"),
        ({**good, "regularMarketTime": 1e300}, "closing_source_undated"),
    ]:
        assert roc.source_refusal(broken, IN_WINDOW) == reason, broken


def test_the_bounds_are_the_measured_ones() -> None:
    assert (roc.MAX_SOURCE_AGE, roc.MAX_SOURCE_AHEAD) == (timedelta(seconds=30), timedelta(seconds=5))


@pytest.mark.parametrize(("body", "reason"), [
    (_fresh(age=31.0), "closing_source_stale"),
    (_fresh(age=1800.0), "closing_source_stale"),                             # the 15:24 trade the puller alone admits
    (_fresh(isDelayed=True), "closing_source_delayed"),
    ({**_fresh(), "underlying": {**_fresh()["underlying"], "tradeTime": None}}, "closing_source_undated"),
], ids=["stale", "half-hour-old", "delayed", "missing-time"])
def test_a_refused_source_publishes_nothing_and_keeps_the_earlier_capture(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], body: dict[str, Any], reason: str) -> None:
    _schwab_env(monkeypatch)
    env = _seeded(monkeypatch, body)
    rc, out = _main(capsys)
    assert rc == 0, out
    assert [(item["status"], item["reason"], item["rows_inserted"]) for item in out["items"]] == [("SKIPPED", reason, 0)]
    assert out["source_refused"] == [reason] and out["status"] == "SKIPPED"
    assert len(env.market.calls) == 1                                         # it was asked, once
    assert _untouched(env)                                                    # nothing registered, nothing published


def test_the_puller_alone_would_have_published_that_stale_chain(monkeypatch: pytest.MonkeyPatch) -> None:
    """The control: the same half-hour-old chain, pulled with no gate, is registered. The gate is what stops it."""
    _schwab_env(monkeypatch)
    env = _seeded(monkeypatch, _fresh(age=1800.0))
    results = env.puller.pull_all(tickers=["KO"], capture_source="options_closing")
    assert [r["status"] for r in results] == ["SUCCESS"]
    assert [b["source"] for b in env.puller.engine.batches] == ["options_dedicated", "options_closing"]


def test_a_fresh_source_is_published_under_the_closing_label(monkeypatch: pytest.MonkeyPatch,
                                                            capsys: pytest.CaptureFixture[str]) -> None:
    _schwab_env(monkeypatch)
    env = _seeded(monkeypatch, _fresh())
    rc, out = _main(capsys)
    assert rc == 0 and out["source_refused"] == [] and [i["status"] for i in out["items"]] == ["SUCCESS"], out
    db = env.puller.engine
    assert [b["source"] for b in db.batches] == ["options_dedicated", "options_closing"]
    assert db.batches[1]["spot_market_at"] == IN_WINDOW - timedelta(seconds=2)  # the source's time, not the request's
    assert json.loads(db.batches[1]["clock_metadata"])["provider_delayed"] is False
    assert db.rows and db.signals


def test_a_response_that_arrives_after_the_window_is_not_published(monkeypatch: pytest.MonkeyPatch,
                                                                   capsys: pytest.CaptureFixture[str]) -> None:
    """Requested inside the window; the provider answers after it shut. The chain itself is fresh."""
    _schwab_env(monkeypatch)
    late = _ny(FULL_DAY, 15, 58, 20)
    env = _seeded(monkeypatch, _fresh(late))
    clock = {"now": _ny(FULL_DAY, 15, 57, 55)}
    monkeypatch.setattr(options, "_utc_now", lambda: clock["now"])
    real = env.market.option_chain

    def slow_chain(symbol: str, **params: Any) -> Any:
        clock["now"] = late
        return real(symbol, **params)

    monkeypatch.setattr(env.market, "option_chain", slow_chain)
    rc = roc.main([], engine=object(), now=lambda: clock["now"])
    out = json.loads([ln for ln in capsys.readouterr().out.splitlines()
                      if ln.startswith("OPTIONS_CLOSING ")][-1].removeprefix("OPTIONS_CLOSING "))
    assert rc == 0 and out["source_refused"] == ["closing_response_outside_window"], out
    assert _untouched(env)


def test_no_other_writer_is_given_a_gate(monkeypatch: pytest.MonkeyPatch) -> None:
    _schwab_env(monkeypatch)
    env = _setup(monkeypatch, _fresh(), _fresh())
    seen: list[dict[str, Any]] = []
    real = env.puller._pull_ticker

    def recorder(ticker: str, today: str, **kwargs: Any) -> Any:
        seen.append(kwargs)
        return real(ticker, today, **kwargs)

    monkeypatch.setattr(env.puller, "_pull_ticker", recorder)
    env.puller.pull_all(tickers=["KO"], capture_source="gem_daily")
    env.puller.pull_all(tickers=["KO"], capture_source="options_closing", source_gate=roc.source_refusal,
                        publish_gate=roc.first_schwab_batch_refusal)
    assert "source_gate" not in seen[0] and seen[1]["source_gate"] is roc.source_refusal
    assert "publish_gate" not in seen[0] and seen[1]["publish_gate"] is roc.first_schwab_batch_refusal


# ── it is never the day's first Schwab batch ─────────────────────────────
#
# A day with a Schwab batch is hidden from ordinary readers. On a day that has
# none, this capture would be the batch that hides it: a row they could read
# would vanish, and their queries would answer from an older date.

@pytest.mark.parametrize("held", [[YAHOO_EARLIER], []], ids=["another provider's capture", "no capture at all"])
def test_it_will_not_be_the_days_first_schwab_batch(monkeypatch: pytest.MonkeyPatch,
                                                    capsys: pytest.CaptureFixture[str],
                                                    held: list[dict[str, Any]]) -> None:
    _schwab_env(monkeypatch)
    env = _day(monkeypatch, held, _fresh())
    rc, out = _main(capsys)
    db = env.puller.engine
    assert rc == 0 and out["publish_refused"] == [roc.FIRST_SCHWAB_BATCH] and out["source_refused"] == [], out
    assert out["items"] == [{"ticker": "KO", "status": "SKIPPED", "reason": roc.FIRST_SCHWAB_BATCH,
                             "provider": "schwab", "rows_inserted": 0}]
    assert db.batches == held and db.rows == [] and db.signals == [] and env.published == []
    assert not any("INSERT INTO" in sql for sql in env.asked)                  # the transaction wrote nothing
    assert [symbol for symbol, _params in env.market.calls] == ["KO"]          # the one call was made, then refused


def test_the_puller_alone_would_have_been_that_first_batch(monkeypatch: pytest.MonkeyPatch) -> None:
    """The control: the same day, pulled with no publish gate, gets its first Schwab batch."""
    _schwab_env(monkeypatch)
    env = _day(monkeypatch, [YAHOO_EARLIER], _fresh())
    results = env.puller.pull_all(tickers=["KO"], capture_source="options_closing", source_gate=roc.source_refusal)
    assert [r["status"] for r in results] == ["SUCCESS"]
    assert [b["spot_provider"] for b in env.puller.engine.batches] == ["yahoo", "schwab"]


def test_the_day_is_asked_under_its_lock_and_before_the_first_insert(monkeypatch: pytest.MonkeyPatch,
                                                                     capsys: pytest.CaptureFixture[str]) -> None:
    _schwab_env(monkeypatch)
    env = _seeded(monkeypatch, _fresh())
    rc, out = _main(capsys)
    assert rc == 0 and out["publish_refused"] == [] and [i["status"] for i in out["items"]] == ["SUCCESS"], out
    where = {name: next(i for i, sql in enumerate(env.asked) if marker in sql) for name, marker in (
        ("lock", "pg_advisory_xact_lock"), ("question", DAY_QUESTION), ("insert", "INSERT INTO"))}
    assert where["lock"] < where["question"] < where["insert"], where
    assert sum(DAY_QUESTION in sql for sql in env.asked) == 1


def test_the_question_is_the_readers_own_predicate() -> None:
    from store import options_provenance as provenance

    sent: list[tuple[Any, dict[str, Any]]] = []

    class Conn:
        def __init__(self, row: Any) -> None:
            self.row = row

        def execute(self, statement: Any, params: dict[str, Any]) -> Any:
            sent.append((statement, params))
            return provider_tests._Result(self.row)

    assert provenance.schwab_batch_on_day(Conn((1,)), "SPY", "2026-12-08") is True
    assert provenance.schwab_batch_on_day(Conn(None), "SPY", "2026-12-08") is False
    statement, params = sent[0]
    assert provenance._SCHWAB_BATCH in str(statement) and provenance._SCHWAB_BATCH in provenance.VISIBLE_DAILY_SIGNALS
    assert "schwab_pb.ticker = :ticker AND schwab_pb.snap_date = :snap_date" in str(statement)
    assert statement.compile().params["schwab_from"] == provenance.SCHWAB_POSSIBLE_FROM.isoformat()
    assert params == {"ticker": "SPY", "snap_date": "2026-12-08"}
    assert roc.first_schwab_batch_refusal(Conn((1,)), "SPY", "2026-12-08") is None
    assert roc.first_schwab_batch_refusal(Conn(None), "SPY", "2026-12-08") == roc.FIRST_SCHWAB_BATCH


# ── the ledger's 429 hold is waited out inside the window ────────────────

FIRED = _ny(FULL_DAY, 15, 54, 2)                 # when the timer's run reaches the ledger (2026-12-11: 20:54:02Z)
HOLD = timedelta(seconds=options_schwab.RATE_LIMIT_HOLD_SECONDS)
# A refusal whose hold ends 73 s after the timer's run reads the ledger: the shape of 2026-12-11 (then a 429 at
# 15:45:15 under the 10-minute hold; under the 2-minute hold of 2026-12-12 the same shape is a 429 at 15:53:15).
HELD_AT = FIRED + timedelta(seconds=73) - HOLD
_REAL_HOLD_UNTIL = options_schwab.schwab_rate_limit_hold_until
_REAL_CAPTURE_HOLD = options_schwab.schwab_capture_hold


class _Clock:
    """A clock that only a sleep moves."""

    def __init__(self, start: datetime) -> None:
        self.now, self.sleeps = start, []

    def __call__(self) -> datetime:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += timedelta(seconds=seconds)


def _refused(ledger: Path, moment: datetime, client: str = "gex-watch/quote") -> None:
    assert schwab_usage.record(ledger, client, "GET", "/chains", 429, moment.timestamp())


def _ledger(ledger: Path) -> Any:
    return lambda epoch: _REAL_HOLD_UNTIL(epoch, usage_dir=ledger)


def _puller_asks(ledger: Path) -> Any:
    """The puller's own question, answered from the same ledger (``schwab_core_block`` without the close cut-off)."""
    return lambda now, *, writer=None: _REAL_CAPTURE_HOLD(now.timestamp(), writer=writer, usage_dir=ledger,
                                                          configured=lambda: True)


def _run(capsys: pytest.CaptureFixture[str], clock: _Clock) -> tuple[int, dict[str, Any]]:
    rc = roc.main([], engine=object(), now=clock, sleep=clock.sleep)
    line = [ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("OPTIONS_CLOSING ")][-1]
    return rc, json.loads(line.removeprefix("OPTIONS_CLOSING "))


def test_the_hold_end_is_the_newest_429_plus_the_hold_and_the_pullers_check_agrees(tmp_path: Path) -> None:
    def until(moment: datetime) -> float | None:
        return _REAL_HOLD_UNTIL(moment.timestamp(), usage_dir=tmp_path)

    def puller(moment: datetime) -> str | None:
        return _REAL_CAPTURE_HOLD(moment.timestamp(), writer="options_closing", usage_dir=tmp_path,
                                  configured=lambda: True)

    assert until(FIRED) is None and puller(FIRED) is None                     # no ledger yet
    schwab_usage.record(tmp_path, "gex-watch/quote", "GET", "/quotes", 200, FIRED.timestamp() - 5)
    schwab_usage.record(tmp_path, "gex-watch/quote", "GET", "/quotes", "net", FIRED.timestamp() - 4)
    assert until(FIRED) is None and puller(FIRED) is None                     # only a 429 holds
    first = HELD_AT
    _refused(tmp_path, first)
    end = first + HOLD
    assert until(FIRED) == end.timestamp() and puller(FIRED) == "schwab_recent_rate_limit"
    # The two agree at every moment around the end, and the puller is free at the moment the runner resumes.
    for offset in (-HOLD.total_seconds(), -1.0, -0.001, 0.0, 0.001, 1.0, 2.0, 600.0):
        moment = end + timedelta(seconds=offset)
        assert (until(moment) is not None) == (puller(moment) == "schwab_recent_rate_limit") == (offset <= 0), offset
    assert puller(end + roc.HOLD_RELEASE_MARGIN) is None
    _refused(tmp_path, first - timedelta(minutes=3), "record_gamma_time")     # an older one changes nothing
    assert until(FIRED) == end.timestamp()
    newer = first + timedelta(seconds=30)
    _refused(tmp_path, newer, "grid-options/smart_scheduler")                 # the newest one decides, whoever drew it
    assert until(FIRED) == (newer + HOLD).timestamp()
    not_a_directory = tmp_path / "file"
    not_a_directory.write_text("x")
    assert _REAL_HOLD_UNTIL(FIRED.timestamp(), usage_dir=not_a_directory) is None   # unreadable reads as empty


def test_a_run_with_no_hold_waits_for_nothing(tmp_path: Path) -> None:
    clock = _Clock(FIRED)
    assert roc.await_rate_limit_hold(clock, clock.sleep, _ledger(tmp_path)) == {
        "outcome": "none", "reads": 1, "waits": 0, "waited_seconds": 0.0, "hold_through": None}
    assert clock.sleeps == [] and clock.now == FIRED


# The six sessions of 2026-12-02 to 12-11 on which a 429 fell in the ten minutes before 15:54 New York
# (20:54Z): the times the ledger holds, as minutes and seconds past 15:00 New York. Under the 10-minute hold each
# of them held the run (five could be waited out, 12-09 could not). Under the 2-minute hold none does.
@pytest.mark.parametrize("refusals", [
    [(45, 5)],                                     # 12-03
    [(45, 3), (46, 30)],                           # 12-04
    [(45, 2)],                                     # 12-07
    [(50, 0)],                                     # 12-09: at ten minutes, through 16:00:00, after the window
    [(45, 9)],                                     # 12-10
    [(45, 15)],                                    # 12-11, the first real run: skipped 73 s before that hold ended
], ids=["12-03", "12-04", "12-07", "12-09", "12-10", "12-11"])
def test_the_six_sessions_the_ten_minute_hold_caught_are_free_under_two(tmp_path: Path,
                                                                         refusals: list[tuple[int, int]]) -> None:
    for minute, second in refusals:
        _refused(tmp_path, _ny(FULL_DAY, 15, minute, second))
    newest = _ny(FULL_DAY, 15, *refusals[-1])
    assert newest + timedelta(minutes=10) > FIRED >= newest + HOLD            # held at ten minutes, over at two
    clock = _Clock(FIRED)
    assert roc.await_rate_limit_hold(clock, clock.sleep, _ledger(tmp_path)) == {
        "outcome": "none", "reads": 1, "waits": 0, "waited_seconds": 0.0, "hold_through": None}
    assert clock.sleeps == [] and _puller_asks(tmp_path)(FIRED, writer="options_closing") is None


@pytest.mark.parametrize("ago", [0.0, 1.0, 47.0, 119.0, 120.0], ids=lambda ago: f"{ago:g}s-before")
def test_a_hold_that_stands_when_the_run_reads_the_ledger_is_waited_out(tmp_path: Path, ago: float) -> None:
    """Any refusal of the last two minutes: the run sleeps to that hold's end plus the margin and is free there."""
    refused = FIRED - timedelta(seconds=ago)
    _refused(tmp_path, refused)
    through = refused + HOLD
    clock = _Clock(FIRED)
    got = roc.await_rate_limit_hold(clock, clock.sleep, _ledger(tmp_path))
    resume = through + roc.HOLD_RELEASE_MARGIN
    assert got == {"outcome": "ended", "reads": 2, "waits": 1, "waited_seconds": (resume - FIRED).total_seconds(),
                   "hold_through": through.strftime("%Y-%m-%dT%H:%M:%SZ")}
    assert clock.sleeps == [(resume - FIRED).total_seconds()] and clock.now == resume
    opens, shuts = roc.window(FIRED)
    assert opens <= resume <= shuts - roc.LAST_START_BEFORE_SHUT               # the request starts inside the window
    assert _puller_asks(tmp_path)(resume, writer="options_closing") is None   # and the puller is free then


def test_a_refusal_late_in_the_window_still_outlasts_it(tmp_path: Path) -> None:
    """Read at 15:56:00, a 429 of 15:55:40 holds through 15:57:40: past the last start, so no wait and a skip."""
    read_at = _ny(FULL_DAY, 15, 56)
    _refused(tmp_path, _ny(FULL_DAY, 15, 55, 40))
    clock = _Clock(read_at)
    got = roc.await_rate_limit_hold(clock, clock.sleep, _ledger(tmp_path))
    assert got == {"outcome": "outlasts_window", "reads": 1, "waits": 0, "waited_seconds": 0.0,
                   "hold_through": "2026-11-05T20:57:40Z"}
    assert clock.sleeps == [] and clock.now == read_at
    assert _puller_asks(tmp_path)(read_at, writer="options_closing") == "schwab_recent_rate_limit"


def test_the_wait_works_in_a_half_days_window(tmp_path: Path) -> None:
    _refused(tmp_path, _ny(HALF_DAY, 12, 53, 15))
    clock = _Clock(_ny(HALF_DAY, 12, 54, 2))
    assert roc.await_rate_limit_hold(clock, clock.sleep, _ledger(tmp_path))["outcome"] == "ended"
    assert clock.now == _ny(HALF_DAY, 12, 55, 17)


def test_the_last_start_a_wait_may_produce(tmp_path: Path) -> None:
    """Resuming 30 s before the window shuts is waited for; one second later is not."""
    limit = roc.window(FIRED)[1] - roc.LAST_START_BEFORE_SHUT
    assert limit == _ny(FULL_DAY, 15, 57, 30)
    for late_by, outcome in ((0, "ended"), (1, "outlasts_window")):
        ledger = tmp_path / str(late_by)
        refused = limit - roc.HOLD_RELEASE_MARGIN - HOLD + timedelta(seconds=late_by)   # 15:55:28, 15:55:29
        _refused(ledger, refused)
        read_at = refused + timedelta(seconds=5)                              # a run reading again after an earlier wait
        clock = _Clock(read_at)
        assert roc.await_rate_limit_hold(clock, clock.sleep, _ledger(ledger))["outcome"] == outcome
        assert clock.now == (limit if outcome == "ended" else read_at)


def test_a_429_logged_during_the_wait_is_waited_out_too_while_it_fits(tmp_path: Path) -> None:
    """The hold is shorter than the window now, so a second refusal moves the end and the run waits again."""
    assert HOLD < roc.WINDOW_OPENS_BEFORE_CLOSE - roc.WINDOW_SHUTS_BEFORE_CLOSE
    _refused(tmp_path, HELD_AT)
    clock = _Clock(FIRED)

    def sleep(seconds: float) -> None:
        if not clock.sleeps:
            _refused(tmp_path, clock.now + timedelta(seconds=20))             # gex-watch is refused again at 15:54:22
        clock.sleep(seconds)

    got = roc.await_rate_limit_hold(clock, sleep, _ledger(tmp_path))
    assert got == {"outcome": "ended", "reads": 3, "waits": 2, "waited_seconds": 142.0,
                   "hold_through": "2026-11-05T20:56:22Z"}
    assert clock.sleeps == [75.0, 67.0] and clock.now == _ny(FULL_DAY, 15, 56, 24)
    assert _puller_asks(tmp_path)(clock.now, writer="options_closing") is None


def test_refusals_that_keep_arriving_end_the_wait_once_one_outlasts_the_window(tmp_path: Path) -> None:
    _refused(tmp_path, HELD_AT)
    clock = _Clock(FIRED)
    later = iter([_ny(FULL_DAY, 15, 55, 16), _ny(FULL_DAY, 15, 57, 0)])       # one drawn during each wait

    def sleep(seconds: float) -> None:
        _refused(tmp_path, next(later))
        clock.sleep(seconds)

    got = roc.await_rate_limit_hold(clock, sleep, _ledger(tmp_path))
    assert got == {"outcome": "outlasts_window", "reads": 3, "waits": 2, "waited_seconds": 196.0,
                   "hold_through": "2026-11-05T20:59:00Z"}
    assert clock.sleeps == [75.0, 121.0]                                      # two waits, not a third
    assert _puller_asks(tmp_path)(clock.now, writer="options_closing") == "schwab_recent_rate_limit"


def test_a_clock_that_leaves_the_window_during_the_wait_is_reported(tmp_path: Path) -> None:
    _refused(tmp_path, HELD_AT)
    clock = _Clock(FIRED)

    def suspended(seconds: float) -> None:
        clock.sleep(seconds + 400)                                            # the host slept through the window

    got = roc.await_rate_limit_hold(clock, suspended, _ledger(tmp_path))
    assert got["outcome"] == "window_shut" and got["reads"] == 1 and got["waited_seconds"] == 475.0


def test_the_wait_is_bounded_when_holds_keep_being_read() -> None:
    clock = _Clock(_ny(FULL_DAY, 15, 52))
    got = roc.await_rate_limit_hold(clock, clock.sleep, lambda epoch: epoch + 1)   # always one more second
    assert got["outcome"] == "still_held" and got["reads"] == got["waits"] == roc.MAX_HOLD_READS
    assert clock.sleeps == [3.0] * roc.MAX_HOLD_READS                         # the end plus the margin, each time


def test_a_pause_is_never_shorter_than_the_margin() -> None:
    clock = _Clock(FIRED)
    ends = iter([FIRED.timestamp() - 50, None])                               # an end already past (a stand-in's)
    assert roc.await_rate_limit_hold(clock, clock.sleep, lambda _epoch: next(ends))["outcome"] == "ended"
    assert clock.sleeps == [roc.HOLD_RELEASE_MARGIN.total_seconds()]


@pytest.mark.parametrize("end", [float("nan"), float("inf"), float("-inf"), 1e40, True, "20:55", [1.0]],
                         ids=repr)
def test_an_end_that_cannot_be_read_is_not_waited_for(end: Any) -> None:
    clock = _Clock(FIRED)
    got = roc.await_rate_limit_hold(clock, clock.sleep, lambda _epoch: end)
    assert got["outcome"] == "outlasts_window" and clock.sleeps == []


def test_a_held_run_waits_and_then_makes_its_one_call(monkeypatch: pytest.MonkeyPatch,
                                                      capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    """2026-12-11's shape: a hold that ends 73 s after the run reads the ledger. It waits 75 s and captures at 15:55:17."""
    _schwab_env(monkeypatch)
    ledger = tmp_path / "usage"
    _refused(ledger, HELD_AT)
    resume = _ny(FULL_DAY, 15, 55, 17)
    env = _seeded(monkeypatch, _fresh(resume))
    clock = _Clock(FIRED)
    monkeypatch.setattr(options, "_utc_now", clock)
    monkeypatch.setattr(provider_tests, "SESSION_NOW", resume)                # the stand-in database's clock
    monkeypatch.setattr(options_schwab, "schwab_rate_limit_hold_until", _ledger(ledger))
    monkeypatch.setattr(options_schwab, "schwab_core_block", _puller_asks(ledger))   # the puller reads the same ledger
    events: list[Any] = []
    real_chain, real_guard = env.market.option_chain, options.automatic_options_capture_guard

    def sleep(seconds: float) -> None:
        assert roc._acquire(roc.lock_file()) is None                          # the lock is held while it waits
        events.append(("sleep", seconds))
        clock.sleep(seconds)

    def guard(engine: Any, **kwargs: Any) -> Any:
        events.append("policy")
        return real_guard(engine, **kwargs)

    def chain(symbol: str, **params: Any) -> Any:
        events.append(("chain", clock.now))
        return real_chain(symbol, **params)

    monkeypatch.setattr(options, "automatic_options_capture_guard", guard)
    monkeypatch.setattr(env.market, "option_chain", chain)
    rc = roc.main([], engine=object(), now=clock, sleep=sleep)
    out = json.loads([ln for ln in capsys.readouterr().out.splitlines()
                      if ln.startswith("OPTIONS_CLOSING ")][-1].removeprefix("OPTIONS_CLOSING "))
    assert rc == 0 and [item["status"] for item in out["items"]] == ["SUCCESS"], out
    assert events == [("sleep", 75.0), "policy", ("chain", resume)]           # waited first; one call, after the hold
    assert out["hold_wait"] == {"outcome": "ended", "reads": 2, "waits": 1, "waited_seconds": 75.0,
                                "hold_through": "2026-11-05T20:55:15Z"}
    db = env.puller.engine
    assert [b["source"] for b in db.batches] == ["options_dedicated", "options_closing"]
    assert db.batches[1]["spot_market_at"] == resume - timedelta(seconds=2)
    held = roc._acquire(roc.lock_file())                                      # and the lock is free afterwards
    assert held is not None
    roc._release(held)


def test_without_the_wait_that_same_run_is_skipped(monkeypatch: pytest.MonkeyPatch,
                                                   capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    """The control: the run as it was before the wait, which is what happened on 2026-12-11."""
    _schwab_env(monkeypatch)
    ledger = tmp_path / "usage"
    _refused(ledger, HELD_AT)
    env = _seeded(monkeypatch, _fresh(_ny(FULL_DAY, 15, 55, 17)))
    clock = _Clock(FIRED)
    monkeypatch.setattr(options, "_utc_now", clock)
    monkeypatch.setattr(options_schwab, "schwab_core_block", _puller_asks(ledger))
    monkeypatch.setattr(roc, "await_rate_limit_hold", lambda *_a, **_kw: {"outcome": "none", "waits": 0})
    rc, out = _run(capsys, clock)
    assert rc == 0 and [(i["status"], i["reason"]) for i in out["items"]] == [("SKIPPED", "schwab_recent_rate_limit")]
    assert env.market.calls == [] and _untouched(env) and "hold_wait" not in out


def test_a_hold_that_outlasts_the_window_is_a_skip_as_before(monkeypatch: pytest.MonkeyPatch,
                                                             capsys: pytest.CaptureFixture[str],
                                                             tmp_path: Path) -> None:
    _schwab_env(monkeypatch)
    ledger = tmp_path / "usage"
    _refused(ledger, _ny(FULL_DAY, 15, 55, 40))                               # through 15:57:40, past the last start
    env = _seeded(monkeypatch, _fresh())
    clock = _Clock(_ny(FULL_DAY, 15, 56))
    monkeypatch.setattr(options, "_utc_now", clock)
    monkeypatch.setattr(options_schwab, "schwab_rate_limit_hold_until", _ledger(ledger))
    monkeypatch.setattr(options_schwab, "schwab_core_block", _puller_asks(ledger))
    rc, out = _run(capsys, clock)
    assert rc == 0 and [(i["status"], i["reason"]) for i in out["items"]] == [("SKIPPED", "schwab_recent_rate_limit")]
    assert out["hold_wait"] == {"outcome": "outlasts_window", "reads": 1, "waits": 0, "waited_seconds": 0.0,
                                "hold_through": "2026-11-05T20:57:40Z"}
    assert clock.sleeps == [] and env.market.calls == [] and _untouched(env)


def test_a_run_that_is_not_held_reports_as_it_always_did(monkeypatch: pytest.MonkeyPatch,
                                                         capsys: pytest.CaptureFixture[str]) -> None:
    _schwab_env(monkeypatch)
    _seeded(monkeypatch, _fresh())
    clock = _Clock(IN_WINDOW)
    rc, out = _run(capsys, clock)
    assert rc == 0 and [item["status"] for item in out["items"]] == ["SUCCESS"], out
    assert "hold_wait" not in out and clock.sleeps == []


def test_a_429_between_the_wait_and_the_request_still_stops_the_request(monkeypatch: pytest.MonkeyPatch,
                                                                         capsys: pytest.CaptureFixture[str],
                                                                         tmp_path: Path) -> None:
    """The wait decides nothing: the puller asks the ledger itself, immediately before the request."""
    _schwab_env(monkeypatch)
    ledger = tmp_path / "usage"
    _refused(ledger, HELD_AT)
    env = _seeded(monkeypatch, _fresh(_ny(FULL_DAY, 15, 55, 17)))
    clock = _Clock(FIRED)
    monkeypatch.setattr(options, "_utc_now", clock)
    monkeypatch.setattr(options_schwab, "schwab_rate_limit_hold_until", _ledger(ledger))
    monkeypatch.setattr(options_schwab, "schwab_core_block", _puller_asks(ledger))

    def guard(_engine: Any, **_kw: Any) -> None:
        _refused(ledger, clock.now - timedelta(seconds=1))                    # refused again as the wait ended
        return None

    monkeypatch.setattr(options, "automatic_options_capture_guard", guard)
    rc, out = _run(capsys, clock)
    assert rc == 0 and [(i["status"], i["reason"]) for i in out["items"]] == [("SKIPPED", "schwab_recent_rate_limit")]
    assert out["hold_wait"]["outcome"] == "ended" and env.market.calls == [] and _untouched(env)


def test_the_policy_and_the_request_boundary_are_asked_after_the_wait(monkeypatch: pytest.MonkeyPatch,
                                                                      capsys: pytest.CaptureFixture[str],
                                                                      tmp_path: Path) -> None:
    _schwab_env(monkeypatch)
    ledger = tmp_path / "usage"
    _refused(ledger, HELD_AT)
    monkeypatch.setattr(options_schwab, "schwab_rate_limit_hold_until", _ledger(ledger))
    _no_writer(monkeypatch, "a refused run builds no puller")
    # The owner's policy refuses: the run waited, then stopped there.
    clock = _Clock(FIRED)
    monkeypatch.setattr(options, "automatic_options_capture_guard",
                        lambda _engine, **_kw: {"status": "REFUSED", "reason": "policy says no"})
    rc, out = _run(capsys, clock)
    assert (rc, out["status"], out["reason"]) == (0, "REFUSED", "writer policy: policy says no")
    assert out["hold_wait"]["outcome"] == "ended" and clock.sleeps == [75.0]
    # The host slept through the window while the run waited: the request boundary refuses.
    clock = _Clock(FIRED)
    monkeypatch.setattr(options, "automatic_options_capture_guard", lambda _engine, **_kw: None)
    rc = roc.main([], engine=object(), now=clock, sleep=lambda seconds: clock.sleep(seconds + 400))
    out = json.loads([ln for ln in capsys.readouterr().out.splitlines()
                      if ln.startswith("OPTIONS_CLOSING ")][-1].removeprefix("OPTIONS_CLOSING "))
    assert (rc, out["status"]) == (0, "REFUSED")
    assert out["reason"].startswith("at the request boundary: outside the closing window")
    assert out["hold_wait"]["outcome"] == "window_shut"


# The limit is on the start, not only on the plan (review of 2026-12-11).

LAST_START = _ny(FULL_DAY, 15, 57, 30)           # the window shuts 15:58:00; LAST_START_BEFORE_SHUT is 30 s
LATE_REASON = "at the request boundary: after a waited hold, later than the last start a wait may produce"
PLANNED_FROM = LAST_START - timedelta(seconds=90)


def _planned_for_the_last_start(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, sent_at: datetime) -> tuple[Any, _Clock]:
    """A hold that ends so that the wait plans its wake for 15:57:30 exactly, and a chain fresh at ``sent_at``.

    The run reads the ledger at 15:56:00 (PLANNED_FROM): under the 2-minute hold only a refusal after 15:55:28 can
    plan a wake that late, so this is a run that had already waited once or started late.
    """
    _schwab_env(monkeypatch)
    ledger = tmp_path / "usage"
    _refused(ledger, LAST_START - roc.HOLD_RELEASE_MARGIN - HOLD)             # 15:55:28: through 15:57:28
    env = _seeded(monkeypatch, _fresh(sent_at))
    clock = _Clock(PLANNED_FROM)
    monkeypatch.setattr(options, "_utc_now", clock)
    monkeypatch.setattr(provider_tests, "SESSION_NOW", sent_at)
    monkeypatch.setattr(options_schwab, "schwab_rate_limit_hold_until", _ledger(ledger))
    monkeypatch.setattr(options_schwab, "schwab_core_block", _puller_asks(ledger))
    return env, clock


def _policy_takes(monkeypatch: pytest.MonkeyPatch, clock: _Clock, seconds: float) -> None:
    def guard(_engine: Any, **_kw: Any) -> None:
        clock.now += timedelta(seconds=seconds)                               # the engine and the policy read took time
        return None

    monkeypatch.setattr(options, "automatic_options_capture_guard", guard)


def test_the_late_start_rule() -> None:
    assert roc.late_start_after_wait(LAST_START) is None                      # the limit itself is allowed
    assert roc.late_start_after_wait(LAST_START - timedelta(minutes=3)) is None
    late = "after a waited hold, later than the last start a wait may produce"
    assert roc.LATE_START_AFTER_WAIT == late
    for moment in (LAST_START + timedelta(microseconds=1), LAST_START + timedelta(seconds=8),
                   _ny(FULL_DAY, 15, 58), _ny(FULL_DAY, 16, 5), _ny(SATURDAY, 15, 55)):
        assert roc.late_start_after_wait(moment) == late, moment              # one fixed text, whatever the moment
    assert roc.late_start_after_wait(_ny(HALF_DAY, 12, 57, 30)) is None       # a half day's own window
    assert roc.late_start_after_wait(_ny(HALF_DAY, 12, 57, 31)) == late


def test_a_waited_run_that_reaches_the_boundary_at_the_exact_limit_makes_its_call(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    env, clock = _planned_for_the_last_start(monkeypatch, tmp_path, LAST_START)
    _policy_takes(monkeypatch, clock, 0.0)
    rc, out = _run(capsys, clock)
    assert rc == 0 and [item["status"] for item in out["items"]] == ["SUCCESS"], out
    assert clock.sleeps == [90.0] and clock.now == LAST_START                 # woke at 15:57:30 and sent then
    assert [symbol for symbol, _params in env.market.calls] == ["KO"]
    assert out["hold_wait"]["outcome"] == "ended" and out["hold_wait"]["waits"] == 1


@pytest.mark.parametrize("took", [0.001, 8.0, 29.0], ids=["1ms", "8s", "29s"])
def test_a_waited_run_the_policy_read_carries_past_the_limit_requests_nothing(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path, took: float) -> None:
    """Planned wake 15:57:30, in time. The policy read then takes time: 15:57:38 is inside the window, and too late."""
    env, clock = _planned_for_the_last_start(monkeypatch, tmp_path, LAST_START + timedelta(seconds=took))
    _policy_takes(monkeypatch, clock, took)
    rc, out = _run(capsys, clock)
    assert roc.refusal(clock.now) is None                                     # the window's own check would let it through
    assert (rc, out["status"], out["reason"]) == (0, "REFUSED", LATE_REASON)
    assert env.market.calls == [] and _untouched(env)                         # zero calls
    assert out["hold_wait"] == {"outcome": "ended", "reads": 2, "waits": 1, "waited_seconds": 90.0,
                                "hold_through": "2026-11-05T20:57:28Z"}       # the telemetry is kept


@pytest.mark.parametrize("overshoot", [0.001, 5.0], ids=["1ms", "5s"])
def test_a_sleep_that_overruns_the_planned_wake_requests_nothing(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path, overshoot: float) -> None:
    woke = LAST_START + timedelta(seconds=overshoot)
    env, clock = _planned_for_the_last_start(monkeypatch, tmp_path, woke)
    _policy_takes(monkeypatch, clock, 0.0)
    rc = roc.main([], engine=object(), now=clock, sleep=lambda seconds: clock.sleep(seconds + overshoot))
    out = json.loads([ln for ln in capsys.readouterr().out.splitlines()
                      if ln.startswith("OPTIONS_CLOSING ")][-1].removeprefix("OPTIONS_CLOSING "))
    assert clock.now == woke and roc.refusal(woke) is None
    assert (rc, out["status"], out["reason"]) == (0, "REFUSED", LATE_REASON)
    assert env.market.calls == [] and _untouched(env)
    assert out["hold_wait"]["outcome"] == "ended" and out["hold_wait"]["waits"] == 1


def test_the_boundary_asks_both_rules_of_one_reading_of_the_clock(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    """A clock that moves at every reading: the limit is judged at the reading the window check used."""
    env, clock = _planned_for_the_last_start(monkeypatch, tmp_path, LAST_START)
    _policy_takes(monkeypatch, clock, 0.0)
    asked: list[datetime] = []
    real_refusal, real_late = roc.refusal, roc.late_start_after_wait
    monkeypatch.setattr(roc, "refusal", lambda moment: asked.append(moment) or real_refusal(moment))
    monkeypatch.setattr(roc, "late_start_after_wait", lambda moment: asked.append(moment) or real_late(moment))
    rc, out = _run(capsys, clock)
    assert rc == 0 and [item["status"] for item in out["items"]] == ["SUCCESS"], out
    assert len(asked) == 3 and asked[1] is asked[2]                           # start; then the boundary, both rules


def test_a_run_that_never_waited_may_still_start_up_to_the_windows_end(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    """No-hold behaviour is as it was: 15:57:50 is past the waited limit and inside the window."""
    _schwab_env(monkeypatch)
    late = _ny(FULL_DAY, 15, 57, 50)
    env = _seeded(monkeypatch, _fresh(late))
    clock = _Clock(late)
    monkeypatch.setattr(options, "_utc_now", clock)
    monkeypatch.setattr(provider_tests, "SESSION_NOW", late)
    monkeypatch.setattr(roc, "late_start_after_wait", lambda _moment: pytest.fail("a run that never waited is not asked"))
    rc, out = _run(capsys, clock)
    assert rc == 0 and [item["status"] for item in out["items"]] == ["SUCCESS"], out
    assert "hold_wait" not in out and clock.sleeps == [] and len(env.market.calls) == 1
    # A hold that was read and not waited for is not a waited run either: the puller skips it, as before.
    ledger = tmp_path / "usage"
    _refused(ledger, late - timedelta(seconds=10))                            # through 15:59:40
    monkeypatch.setattr(options_schwab, "schwab_rate_limit_hold_until", _ledger(ledger))
    monkeypatch.setattr(options_schwab, "schwab_core_block", _puller_asks(ledger))
    rc, out = _run(capsys, clock)
    assert rc == 0 and [(i["status"], i["reason"]) for i in out["items"]] == [("SKIPPED", "schwab_recent_rate_limit")]
    assert out["hold_wait"]["waits"] == 0 and len(env.market.calls) == 1      # no further call


def test_the_latest_waited_start_fits_the_window_and_the_units_time_limit() -> None:
    fires = _ny(FULL_DAY, 15, 54)
    shuts = roc.window(fires)[1]
    latest = shuts - roc.LAST_START_BEFORE_SHUT
    slowest_measured = timedelta(seconds=20.6)                                # run_options_closing.py, the window's note
    assert latest + slowest_measured < shuts                                  # its response is received in the window
    timeout = timedelta(seconds=_seconds(dict(_unit("grid-options-closing.service.template"))["TimeoutStartSec"]))
    assert latest + 3 * slowest_measured < fires + timeout                    # and the unit does not end it first
    assert timedelta(0) < roc.HOLD_RELEASE_MARGIN < roc.LAST_START_BEFORE_SHUT


# ── the request is cleared again at the moment it is sent (2026-12-12) ───
#
# The Schwab client holds a /chains request back while the clock is in its busy part
# (ingestion/options_schwab.chains_busy_wait). So the limit the boundary applied goes with the request: the client
# asks it again of the clock it reads immediately before sending, with a fresh read of the ledger.

SHUTS = _ny(FULL_DAY, 15, 58)


class _Sender:
    """Make ``_setup``'s stand-in Schwab client send by ``clock``: its wall clock, its sleep and its ledger read."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, clock: _Clock, *, ledger: Path | None = None,
                 late: float = 0.0, during: Any = None) -> None:
        self.client = options_schwab.SchwabOptionsClient()                    # the stand-in every run is handed
        self.clock, self.late, self.during = clock, late, during
        self.sleeps: list[float] = []
        monkeypatch.setattr(options_schwab, "_wall_clock", lambda: clock.now.timestamp())
        monkeypatch.setattr(self.client, "_sleep", self.sleep)
        if ledger is not None:
            monkeypatch.setattr(self.client, "_hold_until", _ledger(ledger))

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        if self.during is not None:
            self.during()
        self.clock.now += timedelta(seconds=seconds + self.late)
        self.late = 0.0


def _sending_at(monkeypatch: pytest.MonkeyPatch, started: datetime, sent: datetime) -> tuple[Any, _Clock]:
    """A run whose clock starts at ``started``, on a day with an earlier Schwab batch, and a chain fresh at ``sent``."""
    _schwab_env(monkeypatch)
    env = _seeded(monkeypatch, _fresh(sent))
    clock = _Clock(started)
    monkeypatch.setattr(options, "_utc_now", clock)
    monkeypatch.setattr(provider_tests, "SESSION_NOW", sent)
    return env, clock


def _skipped_with_nothing_sent(env: Any, sender: _Sender, rc: int, out: dict[str, Any], reason: str) -> bool:
    assert (rc, out["status"]) == (0, "SKIPPED"), out
    assert [(item["status"], item["reason"]) for item in out["items"]] == [("SKIPPED", reason)]
    assert out["request_withheld"] == [reason]
    assert env.market.calls == [] and sender.client.requests_made == 0        # no network call, none counted
    return _untouched(env)


@pytest.mark.parametrize(("started", "slept", "sent"), [
    (FIRED, [13.0], _ny(FULL_DAY, 15, 54, 15)),                               # the timer's own run: 15:54:02
    (_ny(FULL_DAY, 15, 55, 17), [23.0], _ny(FULL_DAY, 15, 55, 40)),           # a five-minute mark
    (_ny(FULL_DAY, 15, 56, 30), [], _ny(FULL_DAY, 15, 56, 30)),               # outside the busy part: at once
    (_ny(FULL_DAY, 15, 57, 59), [], _ny(FULL_DAY, 15, 57, 59)),               # the last second of the window
], ids=["15:54:02", "15:55:17", "15:56:30", "15:57:59"])
def test_a_run_in_the_window_is_sent_outside_the_busy_part_and_makes_its_one_call(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
        started: datetime, slept: list[float], sent: datetime) -> None:
    env, clock = _sending_at(monkeypatch, started, sent)
    sender = _Sender(monkeypatch, clock)
    rc, out = _run(capsys, clock)
    assert rc == 0 and [item["status"] for item in out["items"]] == ["SUCCESS"], out
    assert sender.sleeps == slept and clock.now == sent and clock.sleeps == []
    assert [symbol for symbol, _params in env.market.calls] == ["KO"] and sender.client.requests_made == 1
    assert sender.client.latest_send == SHUTS.timestamp()                     # the window's end went with the request
    assert out["request_withheld"] == [] and "hold_wait" not in out
    assert [b["source"] for b in env.puller.engine.batches] == ["options_dedicated", "options_closing"]


def test_a_run_at_the_windows_last_instant_sends_nothing(monkeypatch: pytest.MonkeyPatch,
                                                         capsys: pytest.CaptureFixture[str]) -> None:
    """15:58:00 exactly passes the window's own check. A request must leave before the window's end."""
    env, clock = _sending_at(monkeypatch, SHUTS, SHUTS)
    sender = _Sender(monkeypatch, clock)
    assert roc.refusal(SHUTS) is None
    rc, out = _run(capsys, clock)
    assert sender.client.latest_send == SHUTS.timestamp() and sender.client.latest_send_exclusive is True
    assert _skipped_with_nothing_sent(env, sender, rc, out, "schwab_latest_send_passed")
    assert sender.sleeps == [] and clock.now == SHUTS                         # and it did not wait to find that out


def test_a_run_half_a_second_before_the_windows_end_still_sends(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """15:57:59.5 is before the end and outside the busy part: sent at once. At the end itself it is not (above)."""
    env, clock = _sending_at(monkeypatch, SHUTS - timedelta(seconds=0.5), SHUTS - timedelta(seconds=0.5))
    sender = _Sender(monkeypatch, clock)
    rc, out = _run(capsys, clock)
    assert rc == 0 and [item["status"] for item in out["items"]] == ["SUCCESS"], out
    assert sender.sleeps == [] and len(env.market.calls) == 1


@pytest.mark.parametrize("late", [50.001, 60.0], ids=["1ms-past-the-window", "10s-past"])
def test_a_senders_sleep_that_overruns_the_window_sends_nothing(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], late: float) -> None:
    """15:57:05, a wait of 10 s planned to end at 15:57:15. The sleep overruns past 15:58:00."""
    env, clock = _sending_at(monkeypatch, _ny(FULL_DAY, 15, 57, 5), SHUTS)
    sender = _Sender(monkeypatch, clock, late=late)
    rc, out = _run(capsys, clock)
    assert sender.sleeps == [10.0] and clock.now > SHUTS
    assert _skipped_with_nothing_sent(env, sender, rc, out, "schwab_latest_send_passed")


def test_a_sleep_that_overruns_inside_the_window_still_sends(monkeypatch: pytest.MonkeyPatch,
                                                             capsys: pytest.CaptureFixture[str]) -> None:
    woke = _ny(FULL_DAY, 15, 57, 55)
    env, clock = _sending_at(monkeypatch, _ny(FULL_DAY, 15, 57, 5), woke)
    sender = _Sender(monkeypatch, clock, late=40.0)
    rc, out = _run(capsys, clock)
    assert rc == 0 and [item["status"] for item in out["items"]] == ["SUCCESS"], out
    assert sender.sleeps == [10.0] and clock.now == woke and len(env.market.calls) == 1


def test_a_waited_run_keeps_the_waits_own_limit_at_the_moment_it_sends(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    """A hold through 15:57:01 is waited out; the run resumes at 15:57:03 and is held back to 15:57:15.

    That sleep overruns to 15:57:35: inside the window, and later than the last start a wait may produce.
    """
    ledger = tmp_path / "usage"
    refused_at = _ny(FULL_DAY, 15, 57, 1) - HOLD
    _refused(ledger, refused_at)
    env, clock = _sending_at(monkeypatch, max(FIRED, refused_at + timedelta(seconds=1)), LAST_START)
    monkeypatch.setattr(options_schwab, "schwab_rate_limit_hold_until", _ledger(ledger))
    monkeypatch.setattr(options_schwab, "schwab_core_block", _puller_asks(ledger))
    sender = _Sender(monkeypatch, clock, ledger=ledger, late=20.0)
    rc, out = _run(capsys, clock)
    assert out["hold_wait"]["outcome"] == "ended" and out["hold_wait"]["waits"] == 1
    assert sender.client.latest_send == LAST_START.timestamp()                # 15:57:30, not the window's end
    assert sender.client.latest_send_exclusive is False                       # and 15:57:30 itself may still send
    assert sender.sleeps == [12.0] and clock.now == _ny(FULL_DAY, 15, 57, 35) and roc.refusal(clock.now) is None
    assert _skipped_with_nothing_sent(env, sender, rc, out, "schwab_latest_send_passed")


def test_that_waited_run_sends_when_its_sleep_wakes_on_time(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    ledger = tmp_path / "usage"
    refused_at = _ny(FULL_DAY, 15, 57, 1) - HOLD
    _refused(ledger, refused_at)
    sent = _ny(FULL_DAY, 15, 57, 15)
    env, clock = _sending_at(monkeypatch, max(FIRED, refused_at + timedelta(seconds=1)), sent)
    monkeypatch.setattr(options_schwab, "schwab_rate_limit_hold_until", _ledger(ledger))
    monkeypatch.setattr(options_schwab, "schwab_core_block", _puller_asks(ledger))
    sender = _Sender(monkeypatch, clock, ledger=ledger)
    rc, out = _run(capsys, clock)
    assert rc == 0 and [item["status"] for item in out["items"]] == ["SUCCESS"], out
    assert sender.sleeps == [12.0] and clock.now == sent and len(env.market.calls) == 1
    assert out["hold_wait"]["outcome"] == "ended" and out["request_withheld"] == []


def test_a_429_logged_while_the_sender_waits_sends_nothing(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    """Free at 15:55:02, so the runner waits for nothing. Another client is refused at 15:55:20, during the
    sender's 38 s. At 15:55:40 the ledger is read again and nothing is sent."""
    ledger = tmp_path / "usage"
    env, clock = _sending_at(monkeypatch, _ny(FULL_DAY, 15, 55, 2), _ny(FULL_DAY, 15, 55, 40))
    monkeypatch.setattr(options_schwab, "schwab_rate_limit_hold_until", _ledger(ledger))
    monkeypatch.setattr(options_schwab, "schwab_core_block", _puller_asks(ledger))
    sender = _Sender(monkeypatch, clock, ledger=ledger,
                     during=lambda: _refused(ledger, _ny(FULL_DAY, 15, 55, 20)))
    rc, out = _run(capsys, clock)
    assert sender.sleeps == [38.0] and clock.now == _ny(FULL_DAY, 15, 55, 40)
    assert "hold_wait" not in out                                             # no hold stood when the run began
    assert _skipped_with_nothing_sent(env, sender, rc, out, "schwab_recent_rate_limit")


def test_without_that_refusal_the_same_run_makes_its_call(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    ledger = tmp_path / "usage"
    sent = _ny(FULL_DAY, 15, 55, 40)
    env, clock = _sending_at(monkeypatch, _ny(FULL_DAY, 15, 55, 2), sent)
    monkeypatch.setattr(options_schwab, "schwab_rate_limit_hold_until", _ledger(ledger))
    monkeypatch.setattr(options_schwab, "schwab_core_block", _puller_asks(ledger))
    sender = _Sender(monkeypatch, clock, ledger=ledger)
    rc, out = _run(capsys, clock)
    assert rc == 0 and [item["status"] for item in out["items"]] == ["SUCCESS"], out
    assert sender.sleeps == [38.0] and clock.now == sent and len(env.market.calls) == 1


def test_a_slow_ledger_read_carries_a_waited_run_past_its_limit_and_nothing_is_sent(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    """A hold through 15:57:13 is waited out; the run resumes at 15:57:15, outside the busy part, with 15 s to
    spare. The sender's own ledger read returns clear at 15:57:30.1. Nothing is sent."""
    ledger = tmp_path / "usage"
    refused_at = _ny(FULL_DAY, 15, 57, 13) - HOLD
    _refused(ledger, refused_at)
    env, clock = _sending_at(monkeypatch, max(FIRED, refused_at + timedelta(seconds=1)), LAST_START)
    monkeypatch.setattr(options_schwab, "schwab_rate_limit_hold_until", _ledger(ledger))
    monkeypatch.setattr(options_schwab, "schwab_core_block", _puller_asks(ledger))
    sender = _Sender(monkeypatch, clock, ledger=ledger)
    real = sender.client._hold_until

    def slow(epoch: float) -> float | None:
        answer = real(epoch)
        clock.now += timedelta(seconds=15.1)
        return answer

    monkeypatch.setattr(sender.client, "_hold_until", slow)
    rc, out = _run(capsys, clock)
    assert out["hold_wait"]["outcome"] == "ended" and sender.sleeps == []
    assert clock.now == LAST_START + timedelta(seconds=0.1) and roc.refusal(clock.now) is None
    assert _skipped_with_nothing_sent(env, sender, rc, out, "schwab_latest_send_passed")


def test_that_run_sends_when_the_ledger_read_returns_at_the_limit(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    ledger = tmp_path / "usage"
    refused_at = _ny(FULL_DAY, 15, 57, 13) - HOLD
    _refused(ledger, refused_at)
    env, clock = _sending_at(monkeypatch, max(FIRED, refused_at + timedelta(seconds=1)), LAST_START)
    monkeypatch.setattr(options_schwab, "schwab_rate_limit_hold_until", _ledger(ledger))
    monkeypatch.setattr(options_schwab, "schwab_core_block", _puller_asks(ledger))
    sender = _Sender(monkeypatch, clock, ledger=ledger)
    real = sender.client._hold_until

    def slow(epoch: float) -> float | None:
        answer = real(epoch)
        clock.now += timedelta(seconds=15)
        return answer

    monkeypatch.setattr(sender.client, "_hold_until", slow)
    rc, out = _run(capsys, clock)
    assert rc == 0 and [item["status"] for item in out["items"]] == ["SUCCESS"], out
    assert clock.now == LAST_START and len(env.market.calls) == 1             # 15:57:30 itself is allowed


def test_a_half_days_window_end_goes_with_the_request(monkeypatch: pytest.MonkeyPatch,
                                                      capsys: pytest.CaptureFixture[str]) -> None:
    _schwab_env(monkeypatch)
    seen: dict[str, Any] = {}

    class Puller:
        def __init__(self, db_engine: Any) -> None:
            pass

        def pull_all(self, **kwargs: Any) -> options.OptionsPullResults:
            seen.update(kwargs)
            return options.OptionsPullResults([], full_universe=False)

    monkeypatch.setattr(options, "OptionsPuller", Puller)
    _main(capsys, moment=_ny(HALF_DAY, 12, 54))
    assert seen["latest_send"] == _ny(HALF_DAY, 12, 58) and seen["latest_send_exclusive"] is True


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


# ── schwab mode reaches the unit through its own drop-in ─────────────────
#
# grid-svr sets the options provider per unit, not in ``.env``: grid-scheduler
# and grid-hermes each carry ``zz-options-provider-schwab.conf``. The closing
# unit loads only ``.env``. Installed without the same drop-in it is refused as
# "not in schwab mode" at every firing and captures nothing, which is what the
# owner's first dry check on the server showed (2026-12-11). These tests hold
# the drop-in, what it does to the runner, and its place in the install note.

DROP_IN = "grid-options-closing.service.d/zz-options-provider-schwab.conf"
SCHWAB_MODE = [("Environment", "GRID_OPTIONS_PRIMARY_PROVIDER=schwab"),
               ("Environment", "GRID_OPTIONS_SCHWAB_READERS=admin-only")]


def _closing_install_note() -> str:
    readme = (SYSTEMD / "README.md").read_text(encoding="utf-8")
    section = readme[readme.index("## `grid-options-closing.{service,timer}`"):readme.index("## `GRID_ORACLE_SCHWAB")]
    return section[section.index("### Install (owner decision)"):section.index("### Roll back")]


def test_the_drop_in_sets_schwab_mode_and_nothing_else() -> None:
    assert _unit(DROP_IN) == SCHWAB_MODE
    sections = [line.strip() for line in (SYSTEMD / DROP_IN).read_text(encoding="utf-8").splitlines()
                if line.strip().startswith("[")]
    assert sections == ["[Service]"]


def test_the_base_unit_does_not_set_schwab_mode_itself() -> None:
    # Were the mode written into the unit, switching schwab mode off on the server
    # (removing the drop-ins) would leave this one unit still calling Schwab.
    text = (SYSTEMD / "grid-options-closing.service.template").read_text(encoding="utf-8")
    assert not any("GRID_OPTIONS_" in value for _key, value in _unit("grid-options-closing.service.template"))
    assert DROP_IN in text                                                    # and its header names the drop-in


def test_without_the_drop_in_the_runner_is_refused_and_with_it_only_the_window_is_left(
        monkeypatch: pytest.MonkeyPatch) -> None:
    moment = _ny(FULL_DAY, 10, 0)                                             # a session day, hours before the window
    for key in ("GRID_OPTIONS_PRIMARY_PROVIDER", "GRID_OPTIONS_SCHWAB_READERS"):
        monkeypatch.delenv(key, raising=False)                                # a unit with .env alone
    assert roc.refusal(moment) == "not in schwab mode: GRID_OPTIONS_PRIMARY_PROVIDER is not schwab"
    for _key, assignment in _unit(DROP_IN):                                   # what the drop-in adds
        name, _, value = assignment.partition("=")
        monkeypatch.setenv(name, value)
    reason = roc.refusal(moment)
    assert reason is not None and reason.startswith("outside the closing window")
    assert roc.refusal(_ny(FULL_DAY, 15, 54)) is None                         # and at the firing, nothing refuses


def test_each_setting_of_the_drop_in_is_needed(monkeypatch: pytest.MonkeyPatch) -> None:
    moment = _ny(FULL_DAY, 15, 54)
    for missing in ("GRID_OPTIONS_PRIMARY_PROVIDER", "GRID_OPTIONS_SCHWAB_READERS"):
        for _key, assignment in _unit(DROP_IN):
            name, _, value = assignment.partition("=")
            monkeypatch.setenv(name, value)
        monkeypatch.delenv(missing)
        reason = roc.refusal(moment)
        assert reason is not None and reason.startswith("not in schwab mode") and missing in reason


def test_the_install_note_puts_the_drop_in_in_place_and_proves_it_before_the_timer_is_enabled() -> None:
    note = _closing_install_note()
    installed = "/etc/systemd/system/grid-options-closing.service.d/zz-options-provider-schwab.conf"
    order = [note.index("deploy/systemd/grid-options-closing.service.d/zz-options-provider-schwab.conf"),
             note.index(installed),
             note.index("sudo systemctl daemon-reload"),
             note.index("sudo systemctl start grid-options-closing.service"),
             note.index('echo "PROVED: the installed unit is in schwab mode"'),
             note.index("Only after `PROVED`, enable:"),
             note.index("sudo systemctl enable --now grid-options-closing.timer")]
    assert order == sorted(order) and len(set(order)) == len(order)
    assert note.count("systemctl enable") == 1                                # one place enables it, the last
    assert "sudo install -d -m 0755 /etc/systemd/system/grid-options-closing.service.d" in note


def test_the_dry_check_in_the_install_note_supplies_what_the_drop_in_supplies() -> None:
    note = _closing_install_note()
    dry = note[:note.index("Then install the units and the drop-in")]
    for _key, assignment in _unit(DROP_IN):
        assert assignment in dry
    assert "scripts/run_options_closing.py" in dry and '"outside the closing window' in dry


# The proof that the installed unit is in schwab mode (Codex's hold of 2026-12-11):
# a ``journalctl -n 5 | grep`` could accept an older refusal, and a hand start
# inside a closing window is a real request. The block in the install note is
# run here against stand-ins for systemctl, journalctl, sudo and date.

EXPECTED_RECORD = ('OPTIONS_CLOSING {"reason": "outside the closing window (15:52:00 to 15:58:00 New York, '
                   '20:52:00Z to 20:58:00Z; now 13:31:37Z)", "status": "REFUSED"}')
NOT_SCHWAB_RECORD = ('OPTIONS_CLOSING {"reason": "not in schwab mode: GRID_OPTIONS_PRIMARY_PROVIDER is not schwab", '
                     '"status": "REFUSED"}')
NOT_A_SESSION_RECORD = 'OPTIONS_CLOSING {"reason": "not a session day (2026-12-12)", "status": "REFUSED"}'
INSTALLED_DROP_IN = "/etc/systemd/system/grid-options-closing.service.d/zz-options-provider-schwab.conf"

_STUBS = {
    "sudo": 'exec "$@"\n',
    "date": '[ "${TZ:-}" = America/New_York ] && [ "$1" = +%H ] && echo "$NY_HOUR" || echo 23\n',
    "systemctl": (
        'echo "systemctl $*" >> "$CALLS"\n'
        'case "$1" in\n'
        '  is-active)  echo "$TIMER_ACTIVE";  [ "$TIMER_ACTIVE" = active ] ;;\n'
        '  is-enabled) echo "$TIMER_ENABLED"; [ "$TIMER_ENABLED" = enabled ] ;;\n'
        '  show)       echo "DropInPaths=$DROP_INS" ;;\n'
        '  start)      cp "$AFTER_START" "$JOURNAL_NEW" ;;\n'
        'esac\n'),
    "journalctl": (
        'case " $* " in\n'
        '  *" --show-cursor "*) echo "Dec 11 some earlier line"; [ -n "$CURSOR" ] && echo "-- cursor: $CURSOR" ;;\n'
        '  *" --sync "*) : ;;\n'
        '  *" -u grid-options-closing.service "*)\n'
        '      case " $* " in *" --after-cursor=$CURSOR "*) : ;; *) cat "$JOURNAL_OLD" ;; esac\n'   # unscoped: the old lines too
        '      cat "$JOURNAL_NEW" 2>/dev/null ;;\n'
        'esac\n'
        'exit 0\n'),
}


def _proof_block() -> str:
    note = _closing_install_note()
    start = note.index("```bash\n", note.index("Paste as one block.")) + len("```bash\n")
    return note[start:note.index("```", start)]


def _run_proof(tmp_path: Path, *, fresh: list[str], hour: str = "08", active: str = "inactive",
               enabled: str = "disabled", drop_ins: str = INSTALLED_DROP_IN, cursor: str = "s=abc;i=1") -> tuple[str, bool]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in _STUBS.items():
        stub = bin_dir / name
        stub.write_text("#!/bin/bash\n" + body, encoding="utf-8")
        stub.chmod(0o755)
    (tmp_path / "old").write_text(EXPECTED_RECORD + "\n", encoding="utf-8")   # yesterday's refusal, already in the journal
    (tmp_path / "after").write_text("".join(line + "\n" for line in fresh), encoding="utf-8")
    env = {"PATH": f"{bin_dir}:/usr/bin:/bin", "CALLS": str(tmp_path / "calls"), "NY_HOUR": hour,
           "TIMER_ACTIVE": active, "TIMER_ENABLED": enabled, "DROP_INS": drop_ins, "CURSOR": cursor,
           "JOURNAL_OLD": str(tmp_path / "old"), "JOURNAL_NEW": str(tmp_path / "new"),
           "AFTER_START": str(tmp_path / "after")}
    done = subprocess.run(["bash", "-c", _proof_block()], env=env, capture_output=True, text=True, timeout=30)
    calls = (tmp_path / "calls").read_text(encoding="utf-8") if (tmp_path / "calls").exists() else ""
    return done.stdout.strip().splitlines()[-1], "systemctl start grid-options-closing.service" in calls


def test_the_proof_passes_on_exactly_one_fresh_refusal_for_the_window(tmp_path: Path) -> None:
    verdict, started = _run_proof(tmp_path, fresh=["2026-12-11 08:31:37 | INFO | options-closing: outside the closing window",
                                                   EXPECTED_RECORD])
    assert verdict == "PROVED: the installed unit is in schwab mode" and started


@pytest.mark.parametrize("fresh", [
    [],                                              # nothing fresh: yesterday's refusal must not stand in for it
    [EXPECTED_RECORD, EXPECTED_RECORD],              # a duplicate
    [NOT_SCHWAB_RECORD],                             # the drop-in is not in effect
    [NOT_A_SESSION_RECORD],                          # a non-session day
    ['OPTIONS_CLOSING {"status": "OK", "tickers": ["SPY"]}'],   # it ran: this was inside a window
], ids=["empty", "duplicate", "not-schwab", "non-session", "ran"])
def test_the_proof_stops_on_an_empty_stale_duplicate_or_different_record(tmp_path: Path, fresh: list[str]) -> None:
    verdict, started = _run_proof(tmp_path, fresh=fresh)
    assert verdict == "STOP: leave the timer disabled" and started


@pytest.mark.parametrize("state", [
    {"hour": "12"}, {"hour": "15"},                  # noon New York or later: a window may be open
    {"active": "active"}, {"enabled": "enabled"},    # the timer must still be off
    {"drop_ins": "/etc/systemd/system/grid-options-closing.service.d/other.conf"}, {"drop_ins": ""},
    {"cursor": ""},                                  # no journal cursor: fail closed
], ids=lambda s: ",".join(f"{k}={v or 'none'}" for k, v in s.items()))
def test_the_proof_does_not_start_the_unit_unless_every_precondition_holds(tmp_path: Path, state: dict) -> None:
    verdict, started = _run_proof(tmp_path, fresh=[EXPECTED_RECORD], **state)
    assert verdict == "STOP: leave the timer disabled" and not started


def test_the_proof_reads_only_this_unit_after_its_own_cursor() -> None:
    block = _proof_block()
    assert 'journalctl -u grid-options-closing.service --after-cursor="$cursor"' in block
    assert "journalctl -n 5" not in _closing_install_note()                   # the unbounded read is gone
    assert block.index("--show-cursor") < block.index("systemctl start") < block.index("--after-cursor")
    assert "\n)\n[ $? -eq 0 ] &&" in block                                    # joined with && the shell would ignore set -e


def test_the_install_note_says_when_the_proof_may_be_run_and_that_mode_off_needs_this_unit_too() -> None:
    note = " ".join(_closing_install_note().replace("\n> ", "\n").split())  # the quoted block, unwrapped
    assert "use a trading day before noon New York time" in note
    assert "Do not run this test on a non-session day or in the eligible capture window." in note
    assert "Require exactly one fresh record" in note and "Leave the timer disabled." in note
    readme = (SYSTEMD / "README.md").read_text(encoding="utf-8")
    section = " ".join(readme[readme.index("## `grid-options-closing.{service,timer}`"):
                              readme.index("## `GRID_ORACLE_SCHWAB")].split())
    assert "Switching schwab mode off on the server does not reach this unit by itself." in section
    assert "is a required step of the mode-off runbook" in section
    assert "required step of the mode-off runbook" in " ".join((SYSTEMD / DROP_IN).read_text(encoding="utf-8").split())


# ── Who can read what the closing capture writes ─────────────────────────
#
# The capture overwrites SPY's ``options_daily_signals`` row, spot included,
# at about 15:54 New York. That is not the official close. Eight functions use
# the row's spot as a close, a settlement or an outcome price. They read the
# table through ``VISIBLE_DAILY_SIGNALS`` with no Schwab flag, and a day with a
# Schwab batch is hidden there, so they cannot see the row this writer leaves.
# These tests hold the three links of that chain: the closing batch is a
# Schwab batch; a Schwab batch hides the day; each of the eight reads only the
# filtered relation. A reader that starts to read the table raw, or to ask for
# Schwab days, fails here and has to be looked at again.

CLOSE_PRICE_READERS = (
    ("trading/options_tracker.py", "_get_price_at_date"),
    ("trading/options_tracker.py", "_settlement_spot"),
    ("intelligence/trust_scorer.py", "_get_price_near_date"),
    ("intelligence/thesis_tracker.py", "_get_spy_price_near"),
    ("intelligence/earnings_intel.py", "_get_price_near"),
    ("intelligence/pattern_engine.py", "_get_price_after"),
    ("intelligence/event_sequence.py", "_get_price_series"),
    ("intelligence/forensics.py", "_get_price_moves"),
)


def _function_source(path: str, name: str) -> str:
    import ast

    text = (Path(roc.__file__).resolve().parent.parent / path).read_text()
    found = [node for node in ast.walk(ast.parse(text))
             if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name]
    assert len(found) == 1, (path, name, len(found))
    return ast.get_source_segment(text, found[0]) or ""


def _reads_the_signals_only_filtered(source: str) -> bool:
    """No unfiltered read. Since GRID#1601 most of the eight read no signal row at all."""
    import re

    raw = re.search(r"(?:FROM|JOIN)\s+options_daily_signals\b", source, re.IGNORECASE)
    return raw is None and "include_schwab" not in source


def test_the_closing_batch_is_registered_as_a_schwab_batch(monkeypatch: pytest.MonkeyPatch,
                                                         capsys: pytest.CaptureFixture[str]) -> None:
    _schwab_env(monkeypatch)
    env = _seeded(monkeypatch, _fresh())
    rc, _out = _main(capsys)
    batch = env.puller.engine.batches[1]
    assert rc == 0 and batch["source"] == "options_closing"
    assert batch["spot_provider"] == "schwab" and json.loads(batch["clock_metadata"])["provider"] == "schwab"


def test_a_schwab_batch_hides_that_days_signal_row_from_ordinary_readers() -> None:
    from store import options_provenance as provenance

    relation = provenance.VISIBLE_DAILY_SIGNALS
    assert "NOT EXISTS (SELECT 1 FROM options_capture_batches schwab_pb" in relation
    assert "schwab_pb.ticker = schwab_v.ticker AND schwab_pb.snap_date = schwab_v.signal_date" in relation
    assert "COALESCE(schwab_pb.spot_provider, '') = 'schwab'" in relation
    assert provenance.visible_sql("SELECT 1").text == "SELECT 1"  # no flag: nothing is widened


@pytest.mark.parametrize(("path", "name"), CLOSE_PRICE_READERS)
def test_a_reader_that_prices_a_close_cannot_see_a_schwab_day(path: str, name: str) -> None:
    assert _reads_the_signals_only_filtered(_function_source(path, name)), (path, name)


def test_the_reader_check_catches_a_raw_read_and_a_schwab_flag() -> None:
    filtered = 'conn.execute(visible_sql("SELECT spot_price FROM " + VISIBLE_DAILY_SIGNALS + " ods"))'
    assert _reads_the_signals_only_filtered(filtered)
    assert not _reads_the_signals_only_filtered('conn.execute(text("SELECT spot_price FROM options_daily_signals"))')
    assert not _reads_the_signals_only_filtered(filtered.replace("))", "), include_schwab=True)"))
    assert not _reads_the_signals_only_filtered('text("SELECT 1 FROM " + VISIBLE_DAILY_SIGNALS + " v JOIN options_daily_signals o ON TRUE")')
