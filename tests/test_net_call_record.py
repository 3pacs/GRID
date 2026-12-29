"""The net-call paper record: what a call is, that it is logged before what it is judged on, that it can't be changed, and the one look."""
from __future__ import annotations

import json
import os
import re
import shutil
from collections import namedtuple
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pytest
from sqlalchemy import text

from scripts import net_call_record as n
from tests.test_daily_layout import _pred, engine  # noqa: F401

NY = ZoneInfo("America/New_York")
SHA = "a" * 40
MON, TUE, FRI = date(2027, 1, 4), date(2027, 1, 5), date(2027, 1, 8)
Row = namedtuple("Row", "id created_at ticker direction target_price entry_price expiry confidence model_name abstention_kind")


def at(day: date, hour: int, minute: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=NY).astimezone(UTC)


def row(model: str, side: str, day: date = MON, hour: int = 9, minute: int = 35, ticker: str = "SPY", kind: str | None = None, conf: float = 0.6) -> Row:
    none = side == "NONE"
    return Row(f"{ticker}-{model}-{side}-{hour}{minute}", at(day, hour, minute), ticker, side, None if none else 700.0 + len(model), None if none else 690.0,
               day + timedelta(days=1), None if none else conf, model, kind)


def votes(up: int, down: int, **kw) -> list[Row]:
    return [row("u" * (i + 1), "CALL", **kw) for i in range(up)] + [row("d" * (i + 1), "PUT", **kw) for i in range(down)]


@pytest.fixture
def world(tmp_path, monkeypatch):
    """A repository whose registration keeps its record in ``tmp_path`` and asks for three judged sessions."""
    reg = json.loads((n.REPO / n.REGISTRATION).read_text())
    reg.update(log_dir=str(tmp_path / "log"), judged_sessions=3)
    repo = tmp_path / "repo"
    old = os.umask(0o077)                                        # as the command line sets it
    for path in {*reg["pinned"], *(k.split("::")[0] for k in reg["pinned_code"])}:
        (repo / path).parent.mkdir(parents=True, exist_ok=True)
        (repo / path).write_bytes((n.REPO / path).read_bytes())
    (repo / n.REGISTRATION).write_text(json.dumps(reg))

    class World:
        log_dir, now, rows, gone = tmp_path / "log", at(MON, 8), votes(5, 1) + votes(1, 5, ticker="QQQ"), set()
        slow = timedelta(0)

        def clock(self):
            return self.now

        def forecasts(self, day):
            self.now += self.slow
            return [r._replace(created_at=r.created_at + (day - MON), expiry=day + timedelta(days=1)) for r in self.rows]

        def closes(self, ticker, first, last, known_at):
            assert known_at == self.now
            return {d: {"price": 100.0 + d.day, "source": "TIINGO", "received_at": at(d, 20, 12).isoformat()} for d in (first, last) if (ticker, d) not in self.gone}

        def open(self):
            return n.start(self.log_dir, SHA, self.clock, "elsewhere, weekly", repo)

        def run(self, *when):
            if when:
                self.now = at(*when)
            return n.run(self.log_dir, self.forecasts, self.closes, SHA, self.clock, repo)["did"]

        def status(self, **kw):
            return n.status(self.log_dir, self.now, repo=repo, **kw)

        def records(self):
            return [json.loads(x) for x in (self.log_dir / "net_call_record_v1.jsonl").read_text().splitlines()]

    w = World()
    w.repo = repo
    yield w
    os.umask(old)


REG = json.loads((n.REPO / n.REGISTRATION).read_text())


# --- the registration ---


def test_the_registered_files_are_the_ones_here():
    """A failure here names pinned code that changed. Before the record is opened: ``python -m scripts.net_call_record pin``, then
    review the rules page. Once it is open the change stops it: undo the change, or make a version 2."""
    n.load_registration()


def test_a_changed_rule_stops_the_record(world):
    world.open()
    with open(world.repo / "oracle/net_calls.py", "a") as fh:
        fh.write("# a note nobody depends on\n")
    world.run(MON, 9)
    path = world.repo / "oracle/net_calls.py"
    path.write_text(path.read_text().replace("<= 2 * (n_up", "<= 1 * (n_up"))
    with pytest.raises(n.Refused, match="not the registered code: oracle/net_calls.py::NetCall$"):
        world.run(MON, 15, 31)


@pytest.mark.parametrize("path, old, new", [
    ("evaluation/realized_outcomes.py", "tolerance=5e-4", "tolerance=5e-3"),
    ("store/observations.py", "COMPLETED_CLOSE_REL_TOLERANCE = ", "COMPLETED_CLOSE_REL_TOLERANCE = 2 * "),
    ("scripts/move_size_study.py", "(1 - j / (lags + 1))", "1"),
    ("oracle/entry_price_policy.py", "ABSTENTION_NO_QUALIFIED_QUOTE = ", "ABSTENTION_NO_QUALIFIED_QUOTE = 'x' + ")])
def test_a_changed_helper_in_another_file_stops_it(world, path, old, new):
    file = world.repo / path
    assert old in file.read_text()
    file.write_text(file.read_text().replace(old, new))
    with pytest.raises(n.Refused, match=f"not the registered code: .*{path}::"):
        world.open()


def test_repinning_after_the_opening_does_not_help(world):
    world.open()
    path = world.repo / n.REGISTRATION
    path.write_text(path.read_text().replace('"alpha": 0.05', '"alpha": 0.5'))
    with pytest.raises(n.Refused, match="does not add up"):
        world.run(MON, 15, 31)


def test_the_rules_page_states_the_registered_numbers():
    page = (n.REPO / "docs/paper_log/net-call-record-v1-preregistration.md").read_text()
    assert f"**{REG['judged_sessions']} judged sessions**" in page and f"fewer than {REG['bar']['sessions_off_usual_side']} sessions" in page
    assert "up to 30 minutes before the close" in page and "between 30 and 10 minutes" in page and "0.02 %" in page
    assert "every 7 days" in page and REG["anchor_copy_days"] == 7
    assert (REG["cutoff_minutes_before_close"], REG["logged_by_minutes_before_close"], REG["cost"]) == (30, 10, 0.0002)


# --- one call ---


@pytest.mark.parametrize("up, down, call, conviction, strong", [
    (5, 1, "UP", 0.666667, True), (1, 5, "DOWN", 0.666667, True), (3, 1, "UP", 0.5, False), (2, 1, "NONE", None, False), (1, 1, "NONE", None, False),
    (2, 0, "UP", 1.0, False), (3, 0, "UP", 1.0, True), (0, 0, "NONE", None, False)])
def test_net_call_and_conviction(up, down, call, conviction, strong):
    got = n.one_call(votes(up, down), REG)
    assert (got["call"], got["conviction"], got["strong"], got["votes_up"], got["votes_down"]) == (call, conviction, strong, up, down)


def test_a_missing_quote_does_not_cancel_a_vote_and_a_changed_mind_does():
    called = [row("m", "CALL")]
    assert n.one_call([*called, row("m", "NONE", hour=11, kind="no_qualified_quote")], REG)["call"] == "UP"
    assert n.one_call([*called, row("m", "NONE", hour=11, kind="no_direction")], REG)["call"] == "NONE"


def test_the_entry_names_and_hashes_every_row():
    rows = votes(3, 0)
    got = n.one_call(rows, REG)
    assert got["row_ids"] == [r.id for r in rows]
    assert n.one_call([rows[0]._replace(confidence=0.61), *rows[1:]], REG)["rows_sha256"] != got["rows_sha256"]


@pytest.mark.parametrize("field, value", [
    ("id", "other"), ("ticker", "QQQ"), ("model_name", "other"), ("direction", "PUT"), ("abstention_kind", "no_direction"), ("expiry", FRI),
    ("created_at", at(MON, 9, 36)), ("entry_price", 691.0), ("target_price", 705.0), ("confidence", 0.61)])
def test_the_hash_covers_every_field_the_call_rests_on(field, value):
    assert n.canonical(n._seen(row("m", "CALL"))) != n.canonical(n._seen(row("m", "CALL")._replace(**{field: value})))


def test_only_the_abstention_reason_differs_and_both_call_and_hash_change():
    a, b = ([row("m", "CALL"), row("m", "NONE", hour=11, kind=k)] for k in ("no_qualified_quote", "no_direction"))
    a, b = n.one_call(a, REG), n.one_call(b, REG)
    assert (a["call"], b["call"]) == ("UP", "NONE") and a["row_ids"] == b["row_ids"] and a["rows_sha256"] != b["rows_sha256"]


@pytest.mark.parametrize("bad", [{"confidence": float("nan")}, {"confidence": 1.2}, {"entry_price": 0.0}, {"target_price": float("inf")}])
def test_a_model_with_an_impossible_number_has_no_vote_and_is_named(bad):
    rows = [*votes(3, 0), row("odd", "PUT")._replace(**bad), row("odd", "PUT", hour=11)]
    got = n.one_call(rows, REG)
    assert (got["votes_up"], got["votes_down"], got["models_left_out"], got["stored_rows"]) == (3, 0, ["odd"], 5)
    n.canonical(got)


def test_the_query_takes_only_the_days_registered_forecasts(engine):  # noqa: F811
    day = TUE
    tomorrow = day + timedelta(days=1)
    _pred(engine, made=at(day, 9, 35), expiry=tomorrow, private=True, model="kept")
    _pred(engine, made=at(day, 15, 30), expiry=tomorrow, ticker="QQQ", model="kept_at_the_cutoff")
    _pred(engine, made=at(day, 15, 30) + timedelta(seconds=1), expiry=tomorrow, model="late")
    _pred(engine, made=at(MON, 15), expiry=tomorrow, model="day_before")
    _pred(engine, made=at(day, 9, 35), expiry=tomorrow, horizon=90, model="other_horizon")
    _pred(engine, made=at(day, 9, 35), expiry=tomorrow, ticker="IWM", model="other_ticker")
    with engine.begin() as c:
        c.execute(text("UPDATE oracle_predictions SET recording_policy = 'legacy' WHERE model_name = 'day_before'"))
        rows = n.read_forecasts(c, day, REG)
    assert {r.model_name for r in rows} == {"kept", "kept_at_the_cutoff"}


# --- logged before what it is judged on ---


def test_a_call_is_logged_inside_its_window_with_its_time(world):
    world.open()
    assert world.run(MON, 15, 29) == ["nothing due"]
    assert world.run(MON, 15, 31) == ["call 2027-01-04"]
    rec = world.records()[-1]
    assert rec["cutoff"] < rec["read_at"] <= rec["logged_at"] == at(MON, 15, 31).isoformat() and rec["calls"]["SPY"]["call"] == "UP" and rec["calls"]["QQQ"]["call"] == "DOWN"
    assert world.run(MON, 15, 36) == ["nothing due"]


@pytest.mark.parametrize("when", [(MON, 15, 50), (MON, 21, 30), (TUE, 12, 31)])
def test_a_late_session_is_missed_and_never_filled(world, when):
    world.open()
    assert world.run(*when) == ["missed 2027-01-04"]
    assert "calls" not in world.records()[-1]


def test_a_read_that_outlasts_the_window_saves_nothing(world):
    world.open()
    world.slow = timedelta(minutes=5)
    with pytest.raises(n.Refused, match="window closed"):
        world.run(MON, 15, 46)
    world.slow = timedelta(0)
    assert world.run(MON, 15, 55) == ["missed 2027-01-04"]


def test_no_result_is_read_before_the_next_close_has_settled(world):
    world.open()
    world.run(MON, 15, 31)
    assert world.run(TUE, 15, 31) == ["call 2027-01-05"]
    assert world.run(TUE, 16, 59) == ["nothing due"]
    assert world.run(TUE, 21, 30) == ["outcome 2027-01-04"]
    rec = world.records()[-1]
    assert rec["complete"] and rec["closes"]["SPY"]["2027-01-05"]["price"] == 105.0


def test_a_call_waits_for_no_result(world):
    world.open()
    for day in (MON, TUE):
        world.run(day, 15, 31)
    world.closes = None                                          # reading prices would fail
    assert world.run(TUE + timedelta(days=1), 15, 31) == ["call 2027-01-06"]


def test_friday_is_logged_and_not_judged(world):
    assert not n.judged(FRI, REG) and not n.judged(date(2027, 11, 24), REG) and n.judged(MON, REG)
    world.now = at(FRI, 8)
    world.open()
    world.run(FRI, 15, 31)
    assert world.records()[-1]["judged"] is False
    assert world.run(date(2027, 1, 11), 9) == ["nothing due"]


def test_a_half_day_has_an_earlier_window():
    assert n.window(date(2026, 12, 24), REG) == (at(date(2026, 12, 24), 12, 30), at(date(2026, 12, 24), 12, 50))


def test_the_registered_calendar_is_grids_today():
    """If this fails the exchange changed a day. An open record skips it; the registered list stays as it is (rules page, Calendar)."""
    day, last = date.fromisoformat(REG["calendar"]["first"]), date.fromisoformat(REG["calendar"]["last"])
    while day <= last:
        assert n.is_session(day, REG) == n.is_market_open(day), day
        assert not n.is_session(day, REG) or n.as_registered(day, REG), day
        day += timedelta(days=1)
    with pytest.raises(n.Refused, match="outside the registered calendar"):
        n.is_session(day, REG)


@pytest.mark.parametrize("change", ["closed", "closes early"])
def test_a_session_the_exchange_changed_gets_no_call(world, monkeypatch, change):
    world.open()
    if change == "closed":
        monkeypatch.setattr(n, "is_market_open", lambda d: d != MON)
    else:
        monkeypatch.setattr(n, "market_close_time", lambda d: time(13))
    assert world.run(MON, 15, 31) == ["missed 2027-01-04"]
    assert "calendar" in world.records()[-1]["why"]
    assert world.status()["judged_sessions_needed"] == 3


def test_a_price_that_never_comes_is_given_up_on_and_said(world):
    world.open()
    world.run(MON, 15, 31)
    world.gone = {("QQQ", TUE)}
    assert "outcome 2027-01-04" not in world.run(TUE, 21, 30)
    assert "outcome 2027-01-04" in world.run(TUE + timedelta(days=11), 21, 30)
    assert world.status()["no_price"] == ["2027-01-04"]


# --- it can't be changed ---


@pytest.mark.parametrize("harm", ["edit", "remove", "cut the end"])
def test_a_changed_entry_is_found(world, harm):
    world.open()
    for day in (MON, TUE):
        world.run(day, 15, 31)
    path = world.log_dir / "net_call_record_v1.jsonl"
    lines = path.read_text().splitlines(keepends=True)
    if harm == "edit":
        lines[1] = lines[1].replace('"call":"UP"', '"call":"DOWN"')
    del lines[{"edit": len(lines), "remove": 1, "cut the end": 2}[harm]:{"edit": len(lines), "remove": 2, "cut the end": 3}[harm]]
    path.write_text("".join(lines))
    with pytest.raises(n.Refused, match="does not add up"):
        world.run(TUE, 21, 30)


def test_one_opening_in_one_place(world):
    world.open()
    with pytest.raises(n.Refused, match="already"):
        world.open()
    with pytest.raises(n.Refused, match="there is one record"):
        n.start(world.log_dir.parent / "second", SHA, world.clock, "elsewhere", world.repo)


def test_a_copy_in_another_folder_is_refused(world):
    world.open()
    copy = world.log_dir.parent / "copy"
    shutil.copytree(world.log_dir, copy)
    world.log_dir = copy
    for step in (world.run, world.status):
        with pytest.raises(n.Refused, match="there is one record"):
            step()


@pytest.mark.parametrize("name", [".", "net_call_record_v1.jsonl", "net_call_record_v1.anchors.jsonl"])
def test_a_record_others_can_read_is_refused(world, name):
    world.open()
    (world.log_dir / name).chmod(0o755)
    for step in (world.run, world.status):
        with pytest.raises(n.Refused, match="closed to everyone else"):
            step()


def test_no_opening_without_a_place_for_the_copies(world):
    with pytest.raises(n.Refused, match="another machine"):
        n.start(world.log_dir, SHA, world.clock, " ", world.repo)
    assert not world.log_dir.exists()
    world.open()
    assert world.records()[0]["anchor_copies"] == "elsewhere, weekly"


def test_a_torn_line_is_set_aside(world):
    world.open()
    with open(world.log_dir / "net_call_record_v1.jsonl", "ab") as fh:
        fh.write(b'{"kind":"ca')
    assert world.run(MON, 15, 31) == ["call 2027-01-04"]


# --- the one look ---


def test_the_verdict_comes_once_after_the_registered_sessions(world):
    world.open()
    for i in range(4):
        world.run(MON + timedelta(days=i), 15, 31)
        assert world.status()["verdict"] is None
        world.run(MON + timedelta(days=i), 21, 30)
    assert [r["kind"] for r in world.records()].count("verdict") == 1
    assert world.status()["verdict"]["support"] == {"asked": 3, "scored": 3, "missed": 0, "no_price": 0}
    assert world.run(FRI, 15, 31) == ["nothing: the verdict is in"]


def test_status_shows_counts_no_score_and_a_stopped_job(world):
    world.open()
    world.run(MON, 15, 31)
    world.run(TUE, 21, 30)
    world.now = at(TUE + timedelta(days=1), 16)
    got = world.status()
    assert got["behind"] == ["2027-01-06"] and got["results_in"] == 1 and got["missed"] == ["2027-01-05"]
    assert not re.search(r"price|mean|right|close", json.dumps({k: v for k, v in got.items() if k != "no_price"}))


def judged_record(position: np.ndarray, move: np.ndarray, drop: int = 0) -> dict:
    reg = {**REG, "judged_sessions": len(position)}
    days = n.judged_sessions(at(date(2026, 12, 28), 8), reg)
    records: list[dict] = []
    for i, d in enumerate(days):
        if i < drop:
            records.append({"kind": "missed", "session": d.isoformat(), "judged": True})
            continue
        records.append({"kind": "call", "session": d.isoformat(), "judged": True, "calls": {
            t: {"call": {1: "UP", -1: "DOWN", 0: "NONE"}[int(position[i, j])], "strong": bool(position[i, j]) and i % 2 == 0} for j, t in enumerate(reg["tickers"])}})
        records.append({"kind": "outcome", "session": d.isoformat(), "complete": True, "closes": {
            t: {d.isoformat(): {"price": 100.0}, (d + timedelta(days=1)).isoformat(): {"price": 100.0 * (1 + move[i, j])}} for j, t in enumerate(reg["tickers"])}})
    return n.verdict(records, days, reg)


def moves(seed: int = 3, drift: float = 0.0) -> np.ndarray:
    rng = np.random.default_rng(seed)
    return np.repeat(rng.normal(drift, 0.01, (250, 1)), 2, axis=1) + rng.normal(0, 0.002, (250, 2))


def test_a_rule_with_skill_wins_and_a_coin_does_not():
    move, rng = moves(), np.random.default_rng(5)
    right = np.repeat(rng.random((250, 1)) < 0.7, 2, axis=1)
    assert judged_record(np.where(right, np.sign(move), -np.sign(move)), move)["all_calls"]["reading"] == "WINNER"
    assert judged_record(rng.choice([-1, 1], (250, 2)), move)["all_calls"]["reading"] == "NOT SHOWN TO WIN"


def test_always_up_in_a_rising_market_is_no_winner():
    got = judged_record(np.ones((250, 2)), moves(drift=0.004))
    assert got["all_calls"]["reading"].startswith("CANNOT TELL") and got["all_calls"]["net_mean"] > 0


def test_skill_that_costs_more_than_it_earns_is_no_winner():
    move = moves() * 0.01
    got = judged_record(np.sign(move), move)["all_calls"]
    assert got["p_holm"] < 0.01 and got["reading"] == "NOT SHOWN TO WIN"


def test_a_market_that_never_moved_can_not_be_told():
    coin = np.random.default_rng(5).choice([-1, 1], (250, 2))
    got = judged_record(coin, np.zeros((250, 2)))
    assert got["all_calls"]["varied_enough"] and got["all_calls"]["p"] == 1.0 and got["all_calls"]["t"] is None
    assert got["all_calls"]["reading"] == "CANNOT TELL: its results do not vary, so there is nothing to test"
    json.dumps(got, allow_nan=False)


@pytest.mark.parametrize("x", [np.zeros(250), np.full(250, 0.01), 0.01 + np.random.default_rng(1).normal(0, 1e-15, 250), np.array([0.01, np.nan] * 125),
                               np.array([0.01, np.inf] * 125), np.ones(3)])
def test_nothing_to_test_gives_no_t(x):
    assert n.timing_t(x, 5) is None


def test_the_t_is_the_registered_one_otherwise():
    x = np.random.default_rng(1).normal(0.001, 0.01, 250)
    assert n.timing_t(x, 5) == n.newey_west_t(x, 5)


def test_too_few_sessions_give_no_score():
    assert set(judged_record(np.ones((250, 2)), moves(), drop=26)) == {"result", "support"}
    assert judged_record(np.ones((250, 2)), moves(), drop=25)["result"] == "JUDGED"


# --- no orders, nobody else's view ---


def test_it_can_place_no_order_and_nothing_serves_it():
    source = (n.REPO / "scripts/net_call_record.py").read_text()
    assert not re.search(r"trading\.|paper_engine|INSERT|UPDATE |DELETE", source)
    for root in ("api", "astrogrid_api", "intelligence", "orchestration", "pwa/src"):
        for path in Path(n.REPO / root).rglob("*.[pj]*"):
            if path.suffix in (".py", ".js", ".jsx") and "node_modules" not in path.parts:
                assert "net_call_record" not in path.read_text(encoding="utf-8", errors="ignore"), path


def test_the_timer_fires_inside_both_windows():
    unit = (n.REPO / "deploy/systemd/grid-net-call-record.timer.template").read_text()
    for day, hour in ((MON, 15), (date(2026, 12, 24), 12)):
        minutes = re.search(rf"^OnCalendar=Mon..Fri \*-\*-\* {hour}:([\d,]+):00 America/New_York$", unit, re.MULTILINE).group(1)
        first, last = n.window(day, REG)
        assert all(first < at(day, hour, int(m)) < last for m in minutes.split(","))
