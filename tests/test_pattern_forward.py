"""The past-patterns forward test: which saved rows count, the single look, and the score."""

from __future__ import annotations

import json
import math
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from analysis import pattern_forward as pf
from intelligence import pattern_library as pl
from intelligence import universe_ranker as ur

REG = pf.load_registration()          # refuses when a pinned file changed
SMALL = {**REG, "weeks": 6, "min_names": 2, "max_lost_weeks": 1, "hac_lag_weeks": 1}
SUNDAY = date.fromisoformat(REG["first_sunday"])
DUE = datetime.fromisoformat(REG["verdict_at"])
STORED = datetime(2027, 1, 24, 6, 30, tzinfo=timezone.utc)      # when the first Sunday's sweep row was stored


def by_week(*gains: float | None) -> dict[int, float]:
    return {w: g for w, g in enumerate(gains) if g is not None}


def test_the_registration_is_the_check_that_runs() -> None:
    """A change to the check or its readers ends the trial: register a new one."""
    assert (REG["trial"], REG["rule_sha256"]) == (pl.TRIAL_ID, pl.rule_sha256())
    assert REG["horizon_days"] in pl.FORWARD_HORIZONS_DAYS
    assert pl.ESTIMATE_ON_HOLD
    assert REG["trigger"] == ur.TRIGGER_WEEKLY_SWEEP
    days = pf.registered_days(REG)
    assert {d.weekday() for d in days} == {6} and (len(days), days[-1]) == (26, date(2027, 7, 18))
    # Every outcome has ended, with a week to spare, when the look opens.
    assert DUE.date() - days[-1] >= timedelta(days=REG["horizon_days"] + pl.FORWARD_GRACE_DAYS)


def test_the_hash_covers_everything_the_check_reaches(monkeypatch: pytest.MonkeyPatch) -> None:
    sources = pl.rule_sources()
    assert {"intelligence.pattern_library", "intelligence.hypothesis_trials.load_completed_closes",
            "store.observations.read_window_known_at", "store.observations._WINDOW_SQL",
            "store.observations.price_in_basis", "store.observations.cumulative_split_factor",
            "evaluation.prices.us_listed_close_boundary", "evaluation.prices.US_CLOSE_COMPLETE_AFTER",
            "ingestion.market_calendar.trading_days_between", "ingestion.market_calendar.market_holidays",
            "tiingo_symbol_contract.is_foreign_tiingo_row", "oracle.uncertainty._wilson_interval"} <= set(sources)
    assert "ingestion.market_calendar.SPECIAL_CLOSURES" not in sources
    # A neighbour the check never calls can change; a function three calls down can't.
    assert "store.observations.read_latest_n" not in sources
    for name in ("store.observations.cumulative_split_factor", "ingestion.market_calendar.is_weekend"):
        monkeypatch.setattr(pl, "rule_sources", lambda n=name: {**sources, n: sources[n] + " "})
        pl.rule_sha256.cache_clear()
        assert pl.rule_sha256() != REG["rule_sha256"]
    monkeypatch.undo()
    pl.rule_sha256.cache_clear()


def test_only_the_scheduled_job_marks_its_row() -> None:
    marked = [p for p in ("intelligence", "api", "scripts", "analysis", "ingestion")
              for f in (pf.REPO / p).rglob("*.py") if "TRIGGER_WEEKLY_SWEEP" in f.read_text(encoding="utf-8")
              for p in [f.relative_to(pf.REPO).as_posix()]]
    assert sorted(marked) == ["intelligence/scheduler.py", "intelligence/universe_ranker.py"]
    assert "persist_ranking(engine, report, trigger=TRIGGER_WEEKLY_SWEEP)" in (
        pf.REPO / "intelligence/scheduler.py").read_text(encoding="utf-8")


def test_a_changed_pinned_file_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "reg.json"
    path.write_text(json.dumps({**REG, "pinned": {"analysis/pattern_forward.py": "0" * 64}}))
    with pytest.raises(pf.Refused, match="not the registered file"):
        pf.load_registration(path)


def decision(record_id: int, ticker: str, day: date = SUNDAY, similar: float = 0.6, ordinary: float = 0.5,
             row: dict[str, Any] | None = None, **report: Any) -> dict[str, Any]:
    """A stored weekly decision, saved in the first hours of its New York day."""
    return {"id": record_id, "ticker": ticker, "caller": REG["caller"], "record_sha256": f"{record_id:064x}",
            "recorded_at": datetime(day.year, day.month, day.day, 6, tzinfo=timezone.utc),
            "report": {
                "trial": REG["trial"], "rule_sha256": REG["rule_sha256"], "query_date": day.isoformat(),
                "query_state": {"coverage": 1.0},
                "base_rates": {"7": {"win_pct": similar, "n_analogs": 50}},
                "ordinary_rates": {"7": {"win_pct": ordinary, "n_analogs": 1200}}, **report}, **(row or {})}


@pytest.mark.parametrize(("change", "why"), [
    ({"trial": "past-patterns-forward/2"}, "another version of the check"),
    ({"rule_sha256": "0" * 64}, "another version of the check"),
    ({"query_date": "2027-01-23"}, "made for another day"),
    ({"query_state": {"coverage": 0.75}}, "a market input was missing"),
    ({"query_state": None}, "a market input was missing"),
    ({"base_rates": {"7": {"win_pct": 0.6, "n_analogs": 39}}}, "too few past prices"),
    ({"base_rates": {"7": {"win_pct": {"nonfinite": "nan"}, "n_analogs": 50}}}, "too few past prices"),
    ({"ordinary_rates": {"7": {"win_pct": 0.5, "n_analogs": 249}}}, "too few past prices"),
    ({"ordinary_rates": None}, "too few past prices"),
    ({"row": {"ticker": "B"}}, "not the sweep's decision"),
    ({"row": {"caller": "api_conviction_top"}}, "not the sweep's decision"),
    ({"row": {"recorded_at": STORED + timedelta(seconds=1)}}, "not saved during the sweep"),    # same day, after the run
    ({"row": {"recorded_at": STORED - timedelta(hours=2)}}, "not saved during the sweep"),
    ({"row": {"recorded_at": STORED + timedelta(days=1)}}, "not saved during the sweep"),
    ({"row": {"report": None}}, "no pattern report"),
])
def test_a_decision_outside_the_rules_says_why(change: dict[str, Any], why: str) -> None:
    assert isinstance(pf.forecast_of("A", SUNDAY, decision(1, "A"), STORED, REG), pf.Forecast)
    assert pf.forecast_of("A", SUNDAY, decision(1, "A", **change), STORED, REG) == why


def test_a_week_is_exactly_the_decisions_its_sweep_lists() -> None:
    stored = {i: decision(i, t) for i, t in ((1, "A"), (2, "B"), (9, "Z"))}   # Z: not in the run
    week = pf.week_of(SUNDAY, {"id": 7, "stored_at": STORED, "decision_ids": {"A": 1, " b ": 2, "C": None, "D": 4}},
                      stored, REG)
    assert [(f.ticker, f.record_id) for f in week.forecasts] == [("A", 1), ("B", 2)]
    assert (week.run_id, week.names_in_run, week.left_out) == (7, 4, {"decision not stored": 2})
    assert pf.week_of(SUNDAY, None, stored, REG) == pf.Week(SUNDAY)


def weeks(n: int = 6, names: int = 2, similar: float = 0.6) -> list[pf.Week]:
    return [pf.Week(SUNDAY + timedelta(weeks=w), w + 1, names, tuple(
        pf.Forecast(f"T{i}", 100 * w + i, "a" * 64, similar, 0.5) for i in range(names))) for w in range(n)]


def outcomes_of(cohort: list[pf.Week], *falls: int) -> dict[int, bool]:
    return {f.record_id: f.record_id not in falls for w in cohort for f in w.forecasts}


def test_the_weekly_gain_is_over_the_ordinary_share() -> None:
    cohort = weeks(similar=0.7)
    result = pf.score(cohort, outcomes_of(cohort, 200), SMALL)
    up = 0.5**2 - 0.3**2
    gains = [w["gain"] for w in result["weeks"]]
    assert gains == pytest.approx([up, up, (up + 0.5**2 - 0.7**2) / 2, up, up, up])
    assert result["mean_gain"] == pytest.approx(sum(gains) / 6)


@pytest.mark.parametrize(("similar", "decision_"), [(0.5, "NO_PASS"), (0.2, "NO_PASS"), (0.9, "PASS")])
def test_only_a_better_forecast_passes(similar: float, decision_: str) -> None:
    cohort = weeks(names=3, similar=similar)
    assert pf.score(cohort, outcomes_of(cohort, 0), SMALL)["decision"] == decision_


def test_neighbouring_weeks_that_move_together_lower_the_robust_t() -> None:
    together, apart = [1.0] * 6 + [-0.5] * 6, [1.0, -0.5] * 6
    (plain, robust), (same_plain, higher) = pf.t_values(by_week(*together), 4), pf.t_values(by_week(*apart), 4)
    assert plain == pytest.approx(same_plain)
    assert robust < plain < higher
    assert pf.t_values(by_week(*apart), 0) == pytest.approx((plain, plain))
    assert plain == pytest.approx(0.25 / math.sqrt(0.75**2 * 12 / 11 / 12))
    assert pf.t_values(by_week(*[0.0] * 5), 4) == (0.0, 0.0)


def test_the_weeks_around_a_lost_one_are_two_apart() -> None:
    """Gains 1, lost, 3, 2 (mean 2): only weeks 2 and 3 are neighbours, only 0 and 2 are two apart."""
    plain, robust = pf.t_values(by_week(1.0, None, 3.0, 2.0), 2)
    assert plain == pytest.approx(2 / math.sqrt((1 + 1 + 0) / 2 / 3))
    lag_1, lag_2 = 1.0 * 0.0, -1.0 * 1.0                       # by calendar week, each over n - 1 = 2
    assert robust == pytest.approx(2 / math.sqrt((1 + 2 * (2 / 3 * lag_1 + 1 / 3 * lag_2) / 2) / 3))
    squeezed = pf.t_values(by_week(1.0, 3.0, 2.0), 2)          # what dropping the lost week would say
    assert squeezed[0] == pytest.approx(plain) and squeezed[1] != pytest.approx(robust)


def test_the_score_keeps_a_lost_week_in_its_place(monkeypatch: pytest.MonkeyPatch) -> None:
    cohort, seen = weeks(), []
    cohort[2] = pf.Week(cohort[2].day)
    monkeypatch.setattr(pf, "t_values", lambda gains, lag: seen.append(sorted(gains)) or (0.0, 0.0))
    pf.score(cohort, outcomes_of(cohort), SMALL)
    assert seen == [[0, 1, 3, 4, 5]]


def test_both_t_values_must_reach_the_bar(monkeypatch: pytest.MonkeyPatch) -> None:
    cohort = weeks()
    for values, passed in (((9.0, 1.7), "NO_PASS"), ((1.7, 9.0), "NO_PASS"), ((1.8, 1.8), "PASS")):
        monkeypatch.setattr(pf, "t_values", lambda gains, lag, v=values: v)
        assert pf.score(cohort, outcomes_of(cohort), SMALL)["decision"] == passed


def test_lost_weeks_are_listed_and_too_many_decide_nothing() -> None:
    cohort = weeks(names=20)
    cohort[1] = pf.Week(cohort[1].day)                                 # no sweep
    result = pf.score(cohort, outcomes_of(cohort, 0), SMALL)
    assert result["weeks_counted"] == 5 and result["decision"] == "PASS"
    rose = outcomes_of(cohort, 0)
    for i in range(3):                                                 # 85 % of a week's outcomes
        del rose[200 + i]
    result = pf.score(cohort, rose, SMALL)
    assert [w["not_counted"] for w in result["weeks"]] == [None, "no sweep", "too few outcomes", None, None, None]
    assert result["weeks"][2]["without_outcome"] == 3
    assert result["decision"] == "INSUFFICIENT" and "mean_gain" not in result


class Look:
    """``write_verdict`` with its reads replaced, noting whether outcomes were read."""

    def __init__(self, tmp_path: Path, cohort: list[pf.Week]) -> None:
        self.dir, self.cohort, self.reads = tmp_path / "log", cohort, 0
        self.reg = {**SMALL, "log_dir": str(self.dir)}

    def __call__(self, now: datetime = DUE, word: str = "link", fail: bool = False) -> dict[str, Any]:
        def outcomes(_engine: Any, cohort: list[pf.Week], _reg: Any) -> dict[int, bool]:
            claim = json.loads((self.dir / "claim.json").read_text())   # written before this read
            assert claim["cohort_sha256"] == pf.cohort_digest(cohort)
            assert claim["base_sessions"][:2] == ["2027-01-22", "2027-01-29"]
            self.reads += 1
            if fail:
                raise RuntimeError("interrupted")
            return outcomes_of(cohort, 0)
        return pf.write_verdict(None, self.reg, now, word, cohort=lambda *_: self.cohort, outcomes=outcomes)


def test_the_look_is_claimed_first_and_made_once(tmp_path: Path) -> None:
    look = Look(tmp_path, weeks())
    with pytest.raises(pf.Refused, match="no verdict before"):
        look(now=DUE - timedelta(seconds=1))
    with pytest.raises(pf.Refused, match="owner's word"):
        look(word=" ")
    assert not look.dir.exists() and look.reads == 0
    result = look()
    assert json.loads((look.dir / "verdict.json").read_text()) == json.loads(json.dumps(result))
    with pytest.raises(pf.Refused, match="spent"):
        look()
    assert look.reads == 1


def test_an_interrupted_look_is_spent(tmp_path: Path) -> None:
    look = Look(tmp_path, weeks())
    with pytest.raises(RuntimeError, match="interrupted"):
        look(fail=True)
    with pytest.raises(pf.Refused, match="spent"):
        look()
    assert look.reads == 1 and not (look.dir / "verdict.json").exists()


def test_two_claims_at_once_leave_one(tmp_path: Path) -> None:
    pf._write_once(tmp_path / "claim.json", {"by": "first"})
    with pytest.raises(pf.Refused, match="spent"):
        pf._write_once(tmp_path / "claim.json", {"by": "second"})
    assert json.loads((tmp_path / "claim.json").read_text()) == {"by": "first"}


def test_too_few_weeks_reads_no_outcome(tmp_path: Path) -> None:
    look = Look(tmp_path, weeks()[:4] + weeks(6, names=1)[4:])
    assert look()["decision"] == "INSUFFICIENT"
    assert look.reads == 0


def test_a_changed_check_is_refused_before_the_claim(tmp_path: Path) -> None:
    look = Look(tmp_path, weeks())
    look.reg["rule_sha256"] = "0" * 64
    with pytest.raises(pf.Refused, match="not the registered ones"):
        look()
    assert not look.dir.exists()


def test_outcomes_use_the_prices_held_at_the_registered_instant(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: dict[str, tuple[list[date], datetime]] = {}

    def windows(_engine: Any, ticker: str, dates: list[date], horizons: tuple[int, ...], *, as_of_ts: datetime):
        asked[ticker] = (dates, as_of_ts)
        if ticker == "T2":
            raise pl.PriceHistoryUnavailable("none")
        move = 0.5 if ticker == "T0" else 0.6     # 0.5 % is not a rise past the threshold
        return {d: {7: pl.ForwardWindow(move, d + timedelta(days=7))} for d in dates}

    monkeypatch.setattr(pl, "read_forward_returns", windows)
    assert pf.read_outcomes(None, weeks(1, names=3), REG) == {0: False, 1: True}
    assert asked["T0"] == ([date(2027, 1, 22)], DUE)    # the Friday before
