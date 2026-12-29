"""scripts/move_size_forward.py: a forecast is saved before the next open or not at all, everything registered is counted, and the
scores come from what was saved. Made-up prices only; no result file and no database is read."""
from __future__ import annotations

import hashlib
import json
import math
import shutil
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pytest

from analysis import move_size as ms
from analysis.research_forward_log import lf_sha256
from scripts import move_size_forward as fwd

REPO = Path(__file__).resolve().parents[1]
SHA = "a" * 40
NAMES = ["SPY", "QQQ", "AAA", "BBB", "CCC", "DDD"]


def at(day: str, hour: int, minute: int = 0) -> datetime:
    return fwd._at(day, hour, minute)


class World:
    """A copy of the pinned files with a short registration, a price table, and a clock the test turns."""

    def __init__(self, tmp: Path, **changes):
        self.repo, self.dir, self.now = tmp / "repo", tmp / "log", at("2027-01-29", 21)
        for p in (*fwd.CODE, "docs/research/move-size/frozen-v2.json", "docs/research/move-size-forward-1-protocol.md"):
            (self.repo / p).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(REPO / p, self.repo / p)
        self.reg = {**json.loads((REPO / fwd.REGISTRATION).read_text()), "log_dir": str(self.dir), "history_from": "2021-06-01",
                    "last_forecast": "2027-02-12", "verdict_on": "2027-02-23", "stocks": NAMES[2:], **changes}
        self.write_registration()
        self.days = fwd.sessions(date(2021, 6, 1), date(2027, 3, 5))
        rng = np.random.default_rng(7)
        n, k = len(self.days), len(NAMES)
        fear = np.exp(np.cumsum(rng.normal(0, 0.06, n)) * 0.3)
        fear = np.clip(fear / fear.mean(), 0.4, 3)
        step = rng.normal(0, 0.01, (n, k)) * fear[:, None]
        close = 100 * np.exp(np.cumsum(step, axis=0))
        open_ = close * np.exp(-step * 0.7)
        wide = np.exp(np.abs(rng.normal(0, 0.004, (n, k))) * fear[:, None])
        self.px = {"open": open_, "high": np.maximum(open_, close) * wide, "low": np.minimum(open_, close) / wide, "close": close}
        self.vix, self.rows, self.gone, self.late, self.vix_at, self.reads = 16 * fear, [], set(), {}, {}, 0

    def write_registration(self):
        (self.repo / fwd.REGISTRATION).write_text(json.dumps(self.reg))

    def clock(self) -> datetime:
        return self.now

    def read(self, names, first, last):
        self.reads += 1
        out = []
        for i, d in enumerate(self.days):
            if not first <= d <= last:
                continue
            for j, n in enumerate(NAMES):
                pulled = self.late.get((n, d), at(d, 20, 10))
                if n in names and (n, d) not in self.gone and pulled <= self.now:
                    out += [(f"YF:{n}:{f}", d, float(x[i, j]), pulled) for f, x in self.px.items()]
                    out.append((f"YF:{n}:adj_close", d, float(self.px["close"][i, j]), pulled))
            seen = self.vix_at.get(d, at(d, 18, 5))
            if ("VIX", d) not in self.gone and seen <= self.now:
                out.append(("CBOE:VIX", d, float(self.vix[i]), seen))
        return out + [r for r in self.rows if first <= r[1] <= last and r[3] <= self.now]

    def receipt(self, **changes):
        return {"number": 9, "merged_at": "2027-01-10T12:00:00Z", "merge_commit_sha": SHA, "base": {"repo": {"full_name": "3pacs/GRID"}}, **changes}

    def open(self, **changes):
        return fwd.start(self.dir, self.read, self.receipt(**changes), SHA, self.clock, self.repo)

    def run(self, day: str | None = None, hour: int = 21):
        if day:
            self.now = at(day, hour)
        return fwd.run(self.dir, self.read, self.clock, self.repo)

    def status(self):
        return fwd.status(self.dir, self.now, repo=self.repo)

    def through(self, last: str, skip: tuple = ()):
        for d in self.days:
            if "2027-02-01" <= d <= last and d not in skip:
                self.run(d)

    def log(self) -> list[dict]:
        return [json.loads(x) for x in (self.dir / "move_size_forward_1.jsonl").read_text().splitlines()]

    def of(self, kind: str) -> list[dict]:
        return [r for r in self.log() if r["kind"] == kind]


@pytest.fixture
def world(tmp_path):
    return World(tmp_path)


# --- the committed registration -----------------------------------------------------------------------------------------------------


def test_the_registration_in_the_repository_adds_up():
    reg, _ = fwd.load_registration()
    days = fwd.sessions(date.fromisoformat(reg["first_forecast"]), date.fromisoformat(reg["verdict_on"]))
    assert days.index(reg["last_forecast"]) == 83 and days[88] == "2027-06-08" and days[-1] == days[93]
    assert len(reg["stocks"]) == 503 and reg["etfs"] == ["SPY", "QQQ"] and reg["judged_horizons"] == [1, 5]
    fwd.refuse_overlap(reg, "2026-12-22", [])


def test_the_registered_days_are_kept_from_every_other_exam(tmp_path, monkeypatch):
    shutil.copy(REPO / fwd.REGISTRATION, tmp_path / "forward-1.json")
    monkeypatch.setattr(fwd.study, "RECEIPTS", tmp_path)
    assert fwd.study.reserved_through() == "2027-06-15"
    for first in ("2027-01-05", "2027-06-15"):
        with pytest.raises(SystemExit, match="reserved"):
            fwd.study.open_exam(None, {"exam": "other", "first": first})
    assert not list(tmp_path.glob("receipt-*"))


# --- opening ------------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("changes, why", [
    ({"merged_at": "2027-01-30T12:00:00Z"}, "in the future"),
    ({"merged_at": None}, "not GitHub's record"),
    ({"merged_at": "soon"}, "not GitHub's record"),
    ({"merge_commit_sha": "b" * 40}, "not the commit"),
    ({"base": {"repo": {"full_name": "someone/else"}}}, "another repository"),
])
def test_a_start_time_that_github_does_not_vouch_for_is_refused(world, changes, why):
    with pytest.raises(fwd.Refused, match=why):
        world.open(**changes)
    assert not world.dir.exists() and world.reads == 0


def test_opening_after_the_first_open_is_refused(world, monkeypatch):
    world.now = at("2027-02-01", 9, 30)
    with pytest.raises(fwd.Refused, match="has begun"):
        world.open()
    assert world.reads == 0
    world.now, real = at("2027-02-01", 9, 29), fwd.self_check

    def slow(spec):
        world.now = at("2027-02-01", 9, 30)
        return real(spec)

    monkeypatch.setattr(fwd, "self_check", slow)                                    # the reading took it past the open
    with pytest.raises(fwd.Refused, match="has begun"):
        world.open()
    assert not (world.dir / "move_size_forward_1.jsonl").exists()


def test_it_does_not_open_on_prices_that_would_not_carry_it(world):
    ready = fwd.check(world.read, world.clock, world.repo)
    assert ready["ready"] and not world.dir.exists() and ready["session"] == "2027-01-29" and ready["without_a_forecast"] == []
    world.gone = {("AAA", d) for d in world.days if d < "2026-01-01"}                # too little history for one of four stocks
    ready = fwd.check(world.read, world.clock, world.repo)
    assert not ready["ready"] and ready["without_a_forecast"] == ["AAA"] and ready["short_history"] == ["AAA"]
    with pytest.raises(fwd.Refused, match="1 of 4 stocks have no complete forecast"):
        world.open()
    world.gone = {("SPY", "2027-01-20")}
    with pytest.raises(fwd.Refused, match="^SPY has no"):
        world.open()
    world.gone, late = set(), [d for d in world.days if d < "2027-01-29"][-7:]
    world.vix_at = {d: fwd.deadline(d) for d in late}
    with pytest.raises(fwd.Refused, match="VIX was stored too late on 7 of the last 60"):
        world.open()
    world.vix_at.popitem()
    assert world.open()["ready"]["vix_late"] == late[:-1]


@pytest.mark.parametrize("other, why", [
    ({"id": "another-name", "first_forecast": "2027-02-23", "verdict_on": "2027-04-01"}, "another-name has reserved"),
    ({"id": "another-name", "first_forecast": "2027-01-04", "verdict_on": "2027-02-01"}, "another-name has reserved"),
])
def test_days_another_test_reserved_are_refused(world, other, why):
    (world.repo / fwd.REGISTRATION).with_name("forward-2.json").write_text(json.dumps(other))
    with pytest.raises(fwd.Refused, match=why):
        world.open()
    assert not world.dir.exists()


def test_spent_days_are_refused(world, monkeypatch):
    monkeypatch.setattr(fwd.study, "spent_through", lambda: "2027-02-01")
    with pytest.raises(fwd.Refused, match="already spent"):
        world.open()


@pytest.mark.parametrize("changes, why", [
    ({"first_forecast": "2027-01-30"}, "not a trading day"),
    ({"last_forecast": "2027-02-17"}, "before the last judged outcome"),
    ({"stocks": ["AAA", "AAA"]}, "twice"),
])
def test_a_registration_that_does_not_add_up_is_refused(tmp_path, changes, why):
    with pytest.raises(fwd.Refused, match=why):
        World(tmp_path, **changes).open()


def test_a_test_is_opened_once_and_in_one_place(world, tmp_path):
    head = world.open()
    assert head["merge"]["merged_at"] == "2027-01-10T12:00:00Z" and head["base_last"] == "2027-01-14"
    with pytest.raises(fwd.Refused, match="already been opened"):
        world.open()
    with pytest.raises(fwd.Refused, match="keeps one log"):
        fwd.start(tmp_path / "second", world.read, world.receipt(), SHA, world.clock, world.repo)


def test_a_crash_while_opening_leaves_nothing_that_counts(world, monkeypatch):
    with monkeypatch.context() as m:
        m.setattr(fwd.ForwardLog, "append_locked", lambda *_: 1 / 0)
        with pytest.raises(ZeroDivisionError):
            world.open()
    with pytest.raises(fwd.Refused, match="has not been opened"):
        world.run("2027-02-01")
    world.now = at("2027-01-29", 21)
    world.open()
    assert world.run("2027-02-01")["did"] == "saved the forecast"


# --- what a price is ----------------------------------------------------------------------------------------------------------------


def test_history_is_put_on_one_footing_and_bad_jumps_are_blanked():
    days = fwd.sessions(date(2026, 1, 5), date(2026, 1, 14))
    bulk = at("2026-01-08", 20)
    rows = []
    close = [100.0, 99.0, 50.0, 51.0, 25.0, 26.0, 60.0, 61.0]                 # 2:1 on day 2 (inside one pull), 2:1 on day 4, a bad price on day 6
    adj = [49.5, 49.0, 50.0, 51.0, 25.0, 26.0, 60.0, 61.0]                    # the first four pulled together: a dividend and a split are in them
    for i, d in enumerate(days):
        p = max(bulk, at(d, 20))
        rows += [(f"YF:AAA:{f}", d, close[i], p) for f in fwd.FIELDS] + [("YF:AAA:adj_close", d, adj[i], p)]
    rows += [("YF:AAA:split_factor", days[2], 2.0, bulk), ("YF:AAA:split_factor", days[4], 2.0, at(days[4], 8))]
    a, left_out = fwd.base_arrays(fwd.by_day(rows, at("2026-01-20", 9)), ["AAA", "ZZZ"], days[0], days[-1])
    steps = np.diff(np.log(a["adj"][:, 0]))
    want = [math.log(x) for x in (49 / 49.5, 50 / 49, 51 / 50, 50 / 51, 26 / 25)]
    assert steps[:5] == pytest.approx(want)
    assert left_out == {"jumps_blanked": {"AAA": [days[6]]}, "short_history": ["AAA", "ZZZ"]}
    assert np.isnan(a["open"][6, 0]) and np.isnan(a["close"][:, 1]).all()


def test_a_price_pulled_before_the_close_or_after_now_does_not_exist():
    day, now = "2027-02-02", at("2027-02-02", 21)
    rows = [("YF:AAA:close", day, 1.0, at(day, 15, 59)), ("YF:BBB:close", day, 2.0, now + timedelta(seconds=1)),
            ("YF:CCC:close", day, 3.0, at(day, 16)), ("YF:CCC:close", day, 4.0, at(day, 20)), ("YF:DDD:close", day, math.nan, at(day, 20))]
    assert {k: v[day][0] for k, v in fwd.by_day(rows, now).items() if v} == {"YF:CCC:close": 4.0}


def test_a_split_is_not_a_move(world):
    i, old = world.days.index("2027-02-03"), world.days.index("2025-03-03")
    for x in world.px.values():
        x[i:, 2] /= 10
        x[old:, 2] /= 4
    world.rows.append(("YF:AAA:split_factor", "2025-03-03", 4.0, at("2025-03-03", 20, 10)))
    world.open()
    world.rows.append(("YF:AAA:split_factor", "2027-02-03", 10.0, at("2027-02-03", 20, 10)))
    world.through("2027-02-04")
    p = fwd.panel(fwd.load_base(world.dir, world.log()[0]["base_sha256"]), world.log(), "2027-02-04")
    assert np.nanmax(np.abs(p["r"])) < 20 and np.isfinite(p["r"][1:]).all()


# --- the evening run ----------------------------------------------------------------------------------------------------------------


def test_a_forecast_is_saved_once_and_uses_no_later_price(world):
    world.open()
    assert world.run("2027-02-01")["did"] == "saved the forecast"
    first = world.log()
    world.run("2027-02-01", 22)
    assert world.log() == first
    i = world.days.index("2027-02-01")
    v, r = ms.daily_variance(*(world.px[k] for k in fwd.FIELDS), world.px["close"])
    f = ms.forecast(v[:i + 1], r[:i + 1], world.vix[:i + 1], ms.Spec("log", "har_vix_down", 1000))
    saved = world.of("forecast")[0]
    assert saved["session"] == "2027-02-01" and saved["run_at"] < saved["deadline"]
    for h in ms.HORIZONS:
        for j, n in enumerate(NAMES):
            assert saved["forecasts"][n][str(h)][:2] == pytest.approx([f[h]["variance"][-1, j], f[h]["half"][-1, j]], rel=1e-9)
            y, move = ms.future_sum(v[:i + 1], h)[:, j], ms.future_sum(r[:i + 1], h)[:, [j]]
            plain = h * world.vix[:i + 1] ** 2 / 252
            past = np.array([np.std(r[t - 19:t + 1, j], ddof=1) ** 2 * h if t > 20 else np.nan for t in range(i + 1)])

            def scaled(x, y=y, h=h):
                return x[-1] * np.nanmean((y / x)[-630 - h:-h])

            rule = plain if n in ("SPY", "QQQ") else ms.trailing_scale(plain[:, None], y[:, None], h)[:, 0]
            assert rule[-1] == pytest.approx(plain[-1] if n in ("SPY", "QQQ") else scaled(plain))
            want = [rule[-1], ms.ranges(move, rule[:, None], h)[-1, 0], past[-1], scaled(past)]
            assert [fwd._number(x) for x in saved["forecasts"][n][str(h)][2:]] == pytest.approx(want, rel=1e-9)


def test_before_the_first_day_prices_are_kept_and_no_forecast_is(tmp_path):
    w = World(tmp_path)
    w.now = at("2027-01-27", 21)
    w.open()
    out = w.run("2027-01-28")
    assert out["did"] == "saved prices" and out["names_with_a_forecast"] == 6 and not w.of("forecast")


def test_the_evening_waits_for_prices_and_the_morning_takes_what_is_there(world):
    world.open()
    world.gone |= {("AAA", "2027-02-01"), ("VIX", "2027-02-01")}
    assert world.run("2027-02-01")["did"] == "waiting" and len(world.log()) == 1
    assert world.run("2027-02-02", 8)["did"] == "saved the forecast"
    saved = world.of("forecast")[0]
    assert saved["session"] == "2027-02-01" and saved["vix_carried"] is True
    assert saved["forecasts"]["AAA"]["1"][0] is None and saved["forecasts"]["BBB"]["1"][0] is not None


def test_a_price_that_is_late_on_opening_day_is_not_lost(world, monkeypatch):
    monkeypatch.setattr(fwd, "ENOUGH_NAMES", 0.7)
    world.late[("AAA", "2027-01-29")] = at("2027-02-01", 7)
    world.open()
    world.run("2027-02-01")
    assert world.of("forecast")[0]["forecasts"]["AAA"]["1"][0] is not None


def test_a_price_that_comes_three_sessions_late_still_counts(world, monkeypatch):
    world.open()
    monkeypatch.setattr(fwd, "ENOUGH_NAMES", 0.7)
    world.late[("AAA", "2027-02-01")] = at("2027-02-04", 12)
    world.through("2027-02-04")
    got = [r["forecasts"]["AAA"]["1"][0] is not None for r in world.of("forecast")]
    assert got == [False, False, False, True] and "2027-02-01" in world.of("bars")[-1]["rows"]["AAA"]


def test_prices_are_read_back_to_the_last_run_however_long_ago(tmp_path):
    w = World(tmp_path)
    w.now = at("2026-11-02", 21)
    w.open(merged_at="2026-11-01T12:00:00Z")
    w.run("2027-02-01")
    assert w.of("forecast")[0]["forecasts"]["SPY"]["21"][0] is not None
    p = fwd.panel(fwd.load_base(w.dir, w.log()[0]["base_sha256"]), w.log(), "2027-02-01")
    assert np.isfinite(p["v"][1:]).all()


def test_a_session_missed_is_marked_and_never_filled_in(world):
    world.open()
    world.run("2027-02-01")
    n = len(world.log())
    assert world.run("2027-02-03", 9)["did"] == "saved the forecast"                        # Tuesday's evening was missed, its morning was not
    assert world.run("2027-02-03", 10)["did"].startswith("nothing") and world.run("2027-02-04", 12)["did"].startswith("nothing")
    assert world.status()["behind"] == ["2027-02-03"]
    world.run("2027-02-04")
    world.run("2027-02-05")
    assert world.status()["behind"] == []
    assert [r["session"] for r in world.of("missed")] == ["2027-02-03"] and len(world.log()) > n
    assert [r["session"] for r in world.of("forecast")] == ["2027-02-01", "2027-02-02", "2027-02-04", "2027-02-05"]
    held = {d for r in world.of("bars") for d in r["rows"]["AAA"]}
    assert "2027-02-03" in held                                                              # its prices still count as outcomes


def test_work_that_ends_after_the_open_saves_nothing(world, monkeypatch):
    world.open()
    real = fwd.forecast_last

    def slow(*a):
        world.now = at("2027-02-02", 9, 30)
        return real(*a)

    monkeypatch.setattr(fwd, "forecast_last", slow)
    before = world.log()
    with pytest.raises(fwd.Refused, match="market opened"):
        world.run("2027-02-02", 9)
    assert world.log() == before


def test_eight_runs_at_once_save_one_forecast(world):
    world.open()
    world.now = at("2027-02-01", 21)
    with ThreadPoolExecutor(8) as ex:
        list(ex.map(lambda _: world.run(), range(8)))
    assert len(world.of("forecast")) == 1 and len(world.of("bars")) == 1


def test_a_crash_in_the_middle_of_an_anchor_costs_nothing(world):
    world.open()
    path = world.dir / "move_size_forward_1.anchors.jsonl"
    whole = path.read_bytes()
    for torn in (b'{"head_sha', whole + b'{"head_sha'):                              # the header's own anchor, then the first run's
        path.write_bytes(torn)
        assert world.run("2027-02-01" if torn == b'{"head_sha' else "2027-02-02")["recovered"]
    assert [r["session"] for r in world.of("forecast")] == ["2027-02-01", "2027-02-02"]


@pytest.mark.parametrize("left", ["half a header", "a header and no anchor", "nothing"])
def test_an_opening_that_crashed_can_be_done_again(world, left):
    world.open()
    log, anchors = world.dir / "move_size_forward_1.jsonl", world.dir / "move_size_forward_1.anchors.jsonl"
    anchors.unlink()
    if left != "a header and no anchor":
        log.write_bytes(log.read_bytes()[:50] if left == "half a header" else b"")
    with pytest.raises(fwd.Refused):
        world.run("2027-02-01")
    world.now = at("2027-01-30", 12)
    world.open()
    assert world.run("2027-02-01")["did"] == "saved the forecast"
    anchors.unlink()
    with pytest.raises(fwd.Refused, match="already been opened"):                   # with a forecast in it, it is never set aside
        world.now = at("2027-01-30", 12)
        world.open()


def test_a_crash_in_the_middle_of_a_line_costs_nothing(world):
    world.open()
    world.run("2027-02-01")
    path = world.dir / "move_size_forward_1.jsonl"
    whole = path.read_bytes()
    path.write_bytes(whole + b'{"kind":"forecast","sess')
    assert world.run("2027-02-02")["recovered"]
    assert path.read_bytes().startswith(whole) and next(world.dir.glob("torn-*")).read_bytes() == b'{"kind":"forecast","sess'
    assert [r["session"] for r in world.of("forecast")] == ["2027-02-01", "2027-02-02"]


# --- tampering ----------------------------------------------------------------------------------------------------------------------


def test_changed_history_log_code_or_registration_is_refused(world):
    world.open()
    world.run("2027-02-01")
    base, log = world.dir / "base.npz", world.dir / "move_size_forward_1.jsonl"
    code, reg = world.repo / "ingestion/market_calendar.py", world.repo / fwd.REGISTRATION
    for path, change, why in ((base, lambda b: b + b"x", "base.npz"), (log, lambda b: b.replace(b'"vix_carried":false', b'"vix_carried":true'), "add up"),
                              (log, lambda b: b[:b.rstrip().rfind(b"\n") + 1], "add up"), (code, lambda b: b + b"\n# x\n", "not the code"),
                              (reg, lambda b: b.replace(b'"scored_share": 0.9', b'"scored_share": 0.1'), "add up"),
                              (world.repo / "analysis/move_size.py", lambda b: b + b"\n# x\n", "not the registered file")):
        was = path.read_bytes()
        assert change(was) != was
        path.write_bytes(change(was))
        with pytest.raises(fwd.Refused, match=why):
            world.run("2027-02-02")
        path.write_bytes(was)
    assert world.run("2027-02-02")["did"] == "saved the forecast"


def test_packages_that_change_the_model_are_refused(world, monkeypatch):
    world.open()
    real = ms.forecast

    def other(*a, **k):
        return {h: {x: y * (1 + 1e-6) for x, y in f.items()} for h, f in real(*a, **k).items()}

    monkeypatch.setattr(ms, "forecast", other)
    with pytest.raises(fwd.Refused, match="packages"):
        world.run("2027-02-01")


def test_the_self_check_is_finite_and_repeats():
    a = fwd.self_check(ms.Spec("log", "har_vix_down", 1000))
    assert len(a) == 12 and np.isfinite(a).all() and a == fwd.self_check(ms.Spec("log", "har_vix_down", 1000))


def test_audit_recomputes_a_saved_forecast_from_the_lines_before_it(world):
    world.open()
    world.late[("AAA", "2027-02-01")] = at("2027-02-02", 12)                       # after its forecast, in time for its outcome
    world.run("2027-02-02", 8)
    world.run("2027-02-02")
    for d in ("2027-02-01", "2027-02-02"):
        assert fwd.audit(world.dir, d, world.repo) == {"session": d, "same_prices": True, "same_forecasts": True}
    with pytest.raises(fwd.Refused, match="no forecast"):
        fwd.audit(world.dir, "2027-02-03", world.repo)


# --- the one look -------------------------------------------------------------------------------------------------------------------


def test_the_verdict_comes_on_its_day_once_and_status_shows_no_score_before(world, monkeypatch):
    world.gone |= {("DDD", d) for d in world.days}                                  # registered, and never a price
    world.reg["bar"] = {**world.reg["bar"], "scored_share": 0.7}
    world.write_registration()
    with monkeypatch.context() as m:
        m.setattr(fwd, "ENOUGH_NAMES", 0.7)
        assert world.open()["ready"]["without_a_forecast"] == ["DDD"]
    for d in world.days:
        if "2027-02-01" <= d < "2027-02-23":
            assert world.run(d)["did"] == "waiting"                                 # one name of six is missing: the morning run takes it
            world.now = fwd.deadline(d) - timedelta(hours=1)
            world.run()
    st = world.status()
    assert st["forecasts"] == 10 and st["verdict"] is None and not st["missed"] and not st["behind"]
    world.now = fwd.deadline("2027-02-23") - timedelta(hours=1)
    assert world.run()["did"] == "wrote the verdict"
    v = world.status()["verdict"]
    assert v["result"] == "JUDGED" and v["support"]["names_never_scored"] == ["DDD"]
    assert v["support"]["by_horizon"]["5"] == {"asked": 60, "eligible": 60, "scored": 50, "stocks_scored_share": 0.75, "SPY_scored": 10, "QQQ_scored": 10}
    assert v["support"]["by_horizon"]["21"]["scored"] == v["support"]["by_horizon"]["21"]["eligible"] == 0      # none is over by the verdict
    assert v["not_judged"]["21_sessions"]["stocks_scored_share_of_eligible"] is None
    n = len(world.log())
    assert world.run("2027-02-24")["did"] == "nothing: the verdict is in" and len(world.log()) == n


def test_too_little_saved_gives_no_score(world):
    world.open()
    world.through("2027-02-22", skip=("2027-02-03", "2027-02-04"))
    world.run("2027-02-23")
    v = world.of("verdict")[0]
    assert v["result"] == "INCOMPLETE" and set(v) >= {"why", "support"} and "stocks" not in v and "SPY" not in v
    assert v["support"]["sessions_saved"] == 8 and v["support"]["sessions_asked"] == 10


NOTICE = "https://www.nyse.com/trader-update/history#1"
PAGE = "<html><style>p {{}}</style><p>The New York Stock Exchange will be <b>closed</b> on Thursday,\n{} to honor a national day of mourning.</p>"


def record(world, day: str, said: str, source: str = NOTICE, page: str = PAGE, by: str = "A. Reader") -> dict:
    return fwd.closure(world.dir, day, source, page.format(said).encode(), by, world.clock, world.repo)


def test_an_outage_of_every_source_is_missing_data_and_no_closure(world):
    world.open()
    out = ("2027-02-04", "2027-02-09")
    world.gone |= {(n, d) for n in (*NAMES, "VIX") for d in out}
    world.through("2027-02-22", skip=out)
    world.run("2027-02-23")
    v = world.of("verdict")[0]
    assert v["result"] == "INCOMPLETE" and v["support"]["closed"] == [] and v["support"]["sessions_asked"] == 10 and v["support"]["sessions_saved"] == 8
    assert v["support"]["by_horizon"]["1"]["asked"] == 60 and [r["session"] for r in world.of("missed")] == list(out)


def test_a_closure_the_exchange_announced_is_no_session(world):
    world.open()
    world.gone |= {(n, "2027-02-04") for n in (*NAMES, "VIX")}
    world.through("2027-02-03")
    world.now = at("2027-02-04", 12)
    got = record(world, "2027-02-04", "February 4, 2027")
    assert got["run_at"] == world.now.isoformat() and got["source"] == NOTICE and got["prev_sha256"] and got["checked_by"] == "A. Reader"
    assert "closed on Thursday, February 4, 2027 to honor" in got["notice_says"]
    assert hashlib.sha256((world.dir / got["notice_file"]).read_bytes()).hexdigest() == got["notice_sha256"]
    for d in world.days:
        if "2027-02-04" < d <= "2027-02-22":
            world.run(d)
    assert [c["session"] for c in world.status()["closures"]] == ["2027-02-04"]
    world.run("2027-02-23")
    v = world.of("verdict")[0]
    assert v["support"]["closed"] == ["2027-02-04"] and v["support"]["sessions_asked"] == v["support"]["sessions_saved"] == 9
    assert v["result"] == "JUDGED" and v["support"]["by_horizon"]["5"]["scored"] == 54
    assert all(x[0] is not None for r in world.of("forecast") for f in r["forecasts"].values() for x in f.values())
    with pytest.raises(fwd.Refused, match="verdict is in"):
        record(world, "2027-02-23", "February 23, 2027")


def test_a_closure_needs_the_right_place_day_and_reader(world):
    world.open()
    world.gone |= {(n, "2027-02-02") for n in (*NAMES, "VIX")}
    world.run("2027-02-01")
    world.now = at("2027-02-02", 12)
    before, said = world.log(), "February 2, 2027"
    for day, k, why in (("2027-02-02", {"source": "http://www.nyse.com/a"}, "notice itself"), ("2027-02-02", {"source": "https://nyse.com.example.org/a"}, "notice itself"),
                        ("2027-02-02", {"source": "https://notnyse.com/a"}, "notice itself"), ("2027-02-02", {"source": "https://www.nyse.com/"}, "notice itself"),
                        ("2027-02-02", {"by": " "}, "whoever checked"), ("2027-02-06", {}, "not a session"), ("2027-01-14", {}, "not a session"), ("2027-02-01", {}, "was open")):
        with pytest.raises(fwd.Refused, match=why):
            record(world, day, said, **k)
    assert world.log() == before and not list(world.dir.glob("closure-*"))
    record(world, "2027-02-02", said)
    with pytest.raises(fwd.Refused, match="already recorded"):
        record(world, "2027-02-02", said)


@pytest.mark.parametrize("page, ok", [
    ("Markets will be closed Tuesday, February 2, 2027.", True), ("The Exchange will not open on Feb. 2, 2027.", True), ("Market closure: 02/02/2027", True),
    ("NYSE closed 2027-02-02", True), ("All markets closed on 2 February 2027", True), ("The market will close on February 2nd, 2027 in tribute.", True),
    ("The market will be closed on February 3, 2027.", False), ("Closed on February 2, 2026.", False), ("Closed on February 22, 2027.", False),
    ("Closed 12/02/2027.", False), ("Fee change effective February 2, 2027.", False), ("The market will close early, at 1:00 p.m., on February 2, 2027.", False),
    ("The market will close at 1:00 p.m. on February 2, 2027.", False), ("Early closing: February 2, 2027", False),
    ("As announced early today, the market is closed on February 2, 2027.", True),
    ("Closed for Good Friday. " + "x " * 200 + "Fee filing of February 2, 2027.", False), ("<script>closed February 2, 2027</script>Welcome", False), ("", False)])
def test_the_notice_has_to_say_the_market_is_closed_that_very_day(page, ok):
    assert (fwd._notice_says_closed(page.encode(), "2027-02-02") is not None) is ok


def test_a_notice_about_another_day_takes_nothing_out(world):
    world.open()
    world.gone |= {(n, "2027-02-02") for n in (*NAMES, "VIX")}
    world.run("2027-02-01")
    world.now = at("2027-02-02", 12)
    before = world.log()
    with pytest.raises(fwd.Refused, match="does not say"):
        record(world, "2027-02-02", "January 9, 2025")
    assert world.log() == before


def test_nothing_is_taken_out_once_the_next_session_has_opened(world):
    world.open()
    world.gone |= {(n, "2027-02-02") for n in (*NAMES, "VIX")}
    world.run("2027-02-01")
    world.now = at("2027-02-03", 9, 30)
    with pytest.raises(fwd.Refused, match="stays in the count"):
        record(world, "2027-02-02", "February 2, 2027")
    world.now -= timedelta(seconds=1)
    assert record(world, "2027-02-02", "February 2, 2027")["session"] == "2027-02-02"


@pytest.mark.parametrize("came", ["AAA", "VIX"])
def test_a_price_that_turns_up_for_a_closed_day_voids_the_closure(world, came):
    world.open()
    world.gone |= {(n, "2027-02-02") for n in (*NAMES, "VIX")}
    world.run("2027-02-01")
    world.now = at("2027-02-02", 12)
    record(world, "2027-02-02", "February 2, 2027")
    base = fwd.load_base(world.dir, world.log()[0]["base_sha256"])
    assert fwd.panel(base, world.log(), "2027-02-03")["closed"] == ["2027-02-02"]
    world.gone.discard((came, "2027-02-02"))
    world.run("2027-02-03")
    p = fwd.panel(base, world.log(), "2027-02-03")
    assert p["closed"] == [] and p["days"][-2] == "2027-02-02"


def test_with_no_price_at_all_nothing_is_saved(world):
    world.open()
    world.gone |= {(n, "2027-02-01") for n in NAMES}
    assert world.run("2027-02-02", 8)["did"] == "waiting" and not world.of("forecast")


def test_the_last_outcome_needs_its_last_session(world):
    world.open()
    world.gone |= {(n, "2027-02-22") for n in NAMES}                                # the fifth session after 2027-02-12 is 2027-02-22
    assert fwd.sessions(date(2027, 2, 13), date(2027, 2, 22))[-1] == "2027-02-22" and len(fwd.sessions(date(2027, 2, 13), date(2027, 2, 22))) == 5
    world.through("2027-02-19")
    world.run("2027-02-23")
    by = world.of("verdict")[0]["support"]["by_horizon"]
    assert by["1"]["scored"] == 60 and by["5"]["scored"] == 54


def _made_up(names: list[str], days: list[str], model: float, rule: float, half: float, seed: int = 3):
    """Outcomes with a known variance path, and saved forecasts that are off by known factors."""
    rng = np.random.default_rng(seed)
    n, k = len(days) + 30, len(names)
    axis = fwd.sessions(date.fromisoformat(days[0]), date.fromisoformat(days[0]) + timedelta(days=400))[:n]
    true = np.exp(np.sin(np.arange(n) / 9))[:, None] * np.ones((1, k))
    r = rng.normal(0, 1, (n, k)) * np.sqrt(true)
    v = true * np.exp(rng.normal(-0.005, 0.1, (n, k)))
    p = {"days": axis, "names": names, "v": v, "r": r, "closed": []}
    recs = []
    for i, d in enumerate(days):
        f = {}
        for j, name in enumerate(names):
            f[name] = {}
            for h in ms.HORIZONS:
                t = float(true[i + 1:i + 1 + h, j].sum())
                noise = float(np.exp(rng.normal(0, 0.02)))
                f[name][str(h)] = [t * model * noise, half * 1.2816 * math.sqrt(t), t * rule * noise, 1.2816 * math.sqrt(t), t * 3, t * 2.5]
        recs.append({"kind": "forecast", "session": d, "vix_carried": False, "forecasts": f})
    return p, recs


def _judge(**k):
    reg = {**json.loads((REPO / fwd.REGISTRATION).read_text()), "stocks": [f"S{i}" for i in range(40)]}
    days = fwd.sessions(date.fromisoformat(reg["first_forecast"]), date.fromisoformat(reg["last_forecast"]))
    p, recs = _made_up([*reg["etfs"], *reg["stocks"]], days, **k)
    return p, recs, reg


def test_a_forecast_known_to_be_better_passes_and_one_known_to_be_worse_does_not():
    good = fwd.verdict(*_judge(model=1.0, rule=1.5, half=1.0))
    assert good["stocks"]["pass"] and good["stocks"]["offer"] == "model" and good["SPY"]["offer"] == "model"
    assert good["stocks"]["range"]["held"] == pytest.approx(0.8, abs=0.02) and good["stocks"]["median_error_cut"]["rule"] > 0.5
    bad = fwd.verdict(*_judge(model=4.0, rule=1.0, half=1.0))
    assert not bad["stocks"]["pass"] and bad["stocks"]["offer"] is None and bad["SPY"]["offer"] == "rule"
    same = fwd.verdict(*_judge(model=1.0, rule=1.0, half=1.0))
    assert same["stocks"]["pass"] and same["stocks"]["offer"].startswith("rule or model") and same["SPY"]["offer"] == "rule"


@pytest.mark.parametrize("half, held", [(0.6, False), (1.0, True), (1.6, False)])
def test_ranges_that_are_too_narrow_or_too_wide_fail(half, held):
    v = fwd.verdict(*_judge(model=1.0, rule=1.5, half=half))
    assert v["stocks"]["checks"]["range_held"] is held and v["stocks"]["pass"] is held


def test_endless_ranges_do_not_count_as_hits():
    p, recs, reg = _judge(model=1.0, rule=1.5, half=1.0)
    for r in recs[:10]:
        for n in reg["stocks"]:
            r["forecasts"][n]["1"][1] = "inf"
    v = fwd.verdict(p, recs, reg)["stocks"]
    assert v["range"]["endless_share"] == pytest.approx(10 / 168) and v["checks"]["few_endless_ranges"] is False and not v["pass"]
    assert v["range"]["held"] == pytest.approx(0.8, abs=0.005)


def _scaled(reg, recs, who, column, by, hs=("1", "5"), days=slice(None)):
    k = fwd.SAVED.index(column)
    for r in recs[days]:
        for n in who(reg):
            for h in hs:
                r["forecasts"][n][h][k] *= by


@pytest.mark.parametrize("change, check", [
    ({"column": "grid", "by": 1 / 3}, "error_cut_vs_grid"), ({"column": "grid_scaled", "by": 1 / 2.5}, "error_cut_vs_grid_scaled"),
    ({"column": "model", "by": 9.0, "days": slice(42, None)}, "better_in_both_halves")])
def test_each_error_gate_can_fail_the_stocks(change, check):
    p, recs, reg = _judge(model=1.0, rule=1.5, half=1.0)
    _scaled(reg, recs, lambda g: g["stocks"], **change)
    v = fwd.verdict(p, recs, reg)["stocks"]
    assert v["checks"][check] is False and not v["pass"]


def test_the_headline_is_the_median_stock():
    p, recs, reg = _judge(model=1.0, rule=1.5, half=1.0)
    clean = fwd.verdict(p, recs, reg)["stocks"]["median_error_cut"]["grid"]
    _scaled(reg, recs, lambda g: g["stocks"][:4], "model", 1e-3)
    assert fwd.verdict(p, recs, reg)["stocks"]["median_error_cut"]["grid"] == pytest.approx(clean, abs=0.01)


def test_the_second_measure_can_fail_the_stocks():
    p, recs, reg = _judge(model=1.0, rule=1.5, half=1.0)
    p["r"] = p["r"] * 2.2                                                            # squared returns now say GRID's larger estimates were right
    v = fwd.verdict(p, recs, reg)["stocks"]
    assert v["checks"]["second_measure_agrees"] is False and v["checks"]["error_cut_vs_grid"] and not v["pass"]


def test_too_many_days_on_old_vix_give_no_score():
    p, recs, reg = _judge(model=1.0, rule=1.5, half=1.0)
    for r in recs[:8]:
        r["vix_carried"] = True
    assert fwd.verdict(p, recs, reg)["result"] == "JUDGED"
    recs[8]["vix_carried"] = True
    v = fwd.verdict(p, recs, reg)
    assert v["result"] == "INCOMPLETE" and "stocks" not in v


def test_gaps_in_spy_cost_only_spy_its_verdict():
    p, recs, reg = _judge(model=1.0, rule=1.5, half=1.0)
    for r in recs[:9]:
        r["forecasts"]["SPY"]["5"][0] = None
    v = fwd.verdict(p, recs, reg)
    assert v["SPY"]["result"] == "INCOMPLETE" and "offer" not in v["SPY"] and v["stocks"]["pass"]


@pytest.mark.parametrize("column, by, offer", [("model_half", 0.4, None), ("model_half", 3.0, None), ("rule_half", 0.4, "model")])
def test_spys_ranges_decide_what_fits_spy(column, by, offer):
    p, recs, reg = _judge(model=1.0, rule=1.5, half=1.0)
    _scaled(reg, recs, lambda g: ["SPY"], column, by)
    v = fwd.verdict(p, recs, reg)["SPY"]
    assert v["fit"][column.split("_")[0]] is False and (v["offer"] or None) == (offer or ("rule" if v["fit"]["rule"] else None))


def test_the_model_has_to_beat_the_rule_at_both_horizons():
    p, recs, reg = _judge(model=1.0, rule=1.5, half=1.0)
    _scaled(reg, recs, lambda g: g["stocks"], "rule", 1 / 1.5, hs=("5",))
    v = fwd.verdict(p, recs, reg)["stocks"]
    assert v["pass"] and v["model_beats_rule"]["p_holm"]["1"] < 0.05 and v["offer"].startswith("rule or model")


def test_the_session_test_is_newey_west_with_five_lags_and_holm():
    rng = np.random.default_rng(5)
    noise = np.convolve(rng.normal(0, 1, 90), np.ones(6) / 6, "valid")[:84, None]
    s = {h: {"rule": noise * 0.3 + m, "model": np.zeros((84, 1)), "wild": np.zeros((84, 1), bool), "ok": np.ones((84, 1), bool)} for h, m in ((1, 0.08), (5, 0.06))}
    got = fwd._beats(s, np.array([True]), "model", "rule", [1, 5])
    ps = []
    for h in (1, 5):
        x = s[h]["rule"][:, 0]
        e = x - x.mean()
        var = (e @ e + 2 * sum((1 - k / 6) * (e[k:] @ e[:-k]) for k in range(1, 6))) / 84
        assert got["t"][str(h)] == pytest.approx(x.mean() / math.sqrt(var / 84))
        ps.append(math.erfc(got["t"][str(h)] / math.sqrt(2)) / 2)
    lo, hi = sorted(ps)
    assert sorted(got["p_holm"].values()) == pytest.approx([2 * lo, max(2 * lo, hi)])


def test_one_unrecorded_split_does_not_decide_the_comparison_with_the_rule():
    p, recs, reg = _judge(model=1.0, rule=1.5, half=1.0)
    clean = fwd.verdict(p, recs, reg)["stocks"]
    p["v"][40, 5], p["r"][40, 5] = 1e4 * math.log(10) ** 2, -100 * math.log(10)
    v = fwd.verdict(p, recs, reg)["stocks"]
    assert v["pass"] and v["offer"] == "model" and v["model_beats_rule"]["jumps_left_out"] == 6
    assert v["model_beats_rule"]["t"]["1"] == pytest.approx(clean["model_beats_rule"]["t"]["1"], rel=0.05)


def test_a_stock_that_vanishes_stays_in_the_count():
    p, recs, reg = _judge(model=1.0, rule=1.5, half=1.0)
    for j in range(2, 5):
        p["v"][:, j] = np.nan
    v = fwd.verdict(p, recs, reg)
    assert v["support"]["names_never_scored"] == ["S0", "S1", "S2"] and v["support"]["by_horizon"]["1"]["stocks_scored_share"] == pytest.approx(37 / 40)
    s = {h: fwd._one_horizon(p, recs, [r["session"] for r in recs], h) for h in ms.HORIZONS}
    assert fwd._cut(s, np.arange(42) == 2, "model", "grid", [1, 5])[0] == 0.0
    p["v"][:, 5:8] = np.nan
    assert fwd.verdict(p, recs, reg)["result"] == "INCOMPLETE"


def test_21_session_outcomes_still_running_are_no_missing_data():
    p, recs, reg = _judge(model=1.0, rule=1.5, half=1.0)
    n = p["days"].index(reg["verdict_on"]) + 1
    p.update(days=p["days"][:n], v=p["v"][:n], r=p["r"][:n])
    v = fwd.verdict(p, recs, reg)
    assert v["not_judged"]["21_sessions"]["sessions_eligible"] == 73 and v["not_judged"]["21_sessions"]["stocks_scored_share_of_eligible"] == 1.0
    by = v["support"]["by_horizon"]
    assert by["21"] == {"asked": 84 * 42, "eligible": 73 * 42, "scored": 73 * 42, "stocks_scored_share": pytest.approx(73 / 84), "SPY_scored": 73, "QQQ_scored": 73}
    assert by["1"]["eligible"] == by["5"]["eligible"] == 84 * 42


def test_a_verdict_is_written_as_plain_json():
    got = fwd._plain(fwd.verdict(*_judge(model=1.0, rule=1.5, half=1.0)))
    assert json.loads(json.dumps(got, allow_nan=False)) == got
    assert fwd._plain({"a": np.float64("nan"), 5: [np.bool_(True), math.inf]}) == {"a": None, "5": [True, None]}


# --- clocks and queries -------------------------------------------------------------------------------------------------------------


def test_the_deadline_is_the_next_open_in_new_york():
    assert fwd.deadline("2027-02-12") == datetime(2027, 2, 16, 14, 30, tzinfo=timezone.utc)            # over Presidents' Day
    assert fwd.deadline("2027-03-12") == datetime(2027, 3, 15, 13, 30, tzinfo=timezone.utc)            # over the clock change
    assert fwd.last_session(at("2027-02-16", 17, 59)) == "2027-02-12" and fwd.last_session(at("2027-02-16", 18)) == "2027-02-16"


def test_the_queries_only_read_and_ask_for_one_source():
    class Conn:
        def __init__(self):
            self.asked = []

        def execute(self, q, params):
            self.asked.append((str(q), params))
            return self

        def scalar(self):
            return 5

        def fetchall(self):
            return [("CBOE:VIX", date(2027, 2, 1), 16, at("2027-02-01", 18))] if self.asked[-1][1]["ids"] == ["CBOE:VIX"] else []

    conn = Conn()
    assert fwd.read_rows(conn, [f"N{i}" for i in range(60)], "2027-02-01", "2027-02-02") == [("CBOE:VIX", "2027-02-01", 16.0, at("2027-02-01", 18))]
    prices = [(q, p) for q, p in conn.asked if "raw_series" in q]
    assert len(prices) == 4 and len(prices[0][1]["ids"]) == 6 * fwd.BATCH
    for q, p in prices:
        assert q.startswith("SELECT") and "pull_status = 'SUCCESS'" in q and "source_id = :src" in q and p["src"] == 5


def test_the_pinned_hashes_ignore_line_endings():
    assert lf_sha256(b"a\r\nb") == lf_sha256(b"a\nb")
