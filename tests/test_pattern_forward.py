"""The past-patterns forward test: which saved weeks count, when it may be scored, and the score."""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from analysis import pattern_forward as pf
from intelligence import pattern_library as pl

REG = pf.load_registration()
SUNDAY = date(2027, 1, 3)
SMALL = {**REG, "weeks": 3, "min_names": 2}


def row(record_id: int, ticker: str, day: date, similar: float = 0.6, ordinary: float = 0.5,
        **report: Any) -> dict[str, Any]:
    """A stored weekly decision, saved an hour into its New York day."""
    return {"id": record_id, "ticker": ticker,
            "recorded_at": datetime(day.year, day.month, day.day, 6, tzinfo=timezone.utc),
            "report": {
                "trial": REG["trial"], "rule_sha256": REG["rule_sha256"], "query_date": day.isoformat(),
                "query_state": {"coverage": 1.0},
                "base_rates": {"7": {"win_pct": similar, "n_analogs": 50}},
                "ordinary_rates": {"7": {"win_pct": ordinary, "n_analogs": 1200}}, **report}}


def weeks_of(n: int, names: int = 2, **kw: Any) -> list[dict[str, Any]]:
    return [row(100 * w + i, f"T{i}", SUNDAY + timedelta(weeks=w), **kw) for w in range(n) for i in range(names)]


def test_the_registration_is_the_check_that_runs() -> None:
    """Changing a setting of the check needs a new trial id and registration."""
    assert REG["trial"] == pl.TRIAL_ID
    assert REG["rule_sha256"] == pl.rule_sha256()
    assert REG["horizon_days"] in pl.FORWARD_HORIZONS_DAYS
    assert pl.ESTIMATE_ON_HOLD


@pytest.mark.parametrize("change", [
    {"trial": "past-patterns-forward/2"},
    {"rule_sha256": "0" * 64},
    {"query_state": {"coverage": 0.75}},
    {"query_state": None},
    {"query_date": "2027-01-02"},                                     # saved a day later
    {"base_rates": {"7": {"win_pct": 0.6, "n_analogs": 39}}},
    {"base_rates": {"7": {"win_pct": {"nonfinite": "nan"}, "n_analogs": 50}}},
    {"base_rates": {}},
    {"ordinary_rates": {"7": {"win_pct": 0.5, "n_analogs": 249}}},
    {"ordinary_rates": None},
])
def test_a_decision_outside_the_rules_is_not_a_forecast(change: dict[str, Any]) -> None:
    assert pf.forecast_of(row(1, "A", SUNDAY), REG) is not None
    assert pf.forecast_of(row(1, "A", SUNDAY, **change), REG) is None


def test_a_decision_before_the_registration_or_without_a_report_is_not() -> None:
    assert pf.forecast_of(row(1, "A", date(2026, 12, 27)), REG) is None
    assert pf.forecast_of({**row(1, "A", SUNDAY), "report": None}, REG) is None


def test_a_week_is_its_first_full_day_and_each_name_counts_once() -> None:
    third = SUNDAY + timedelta(weeks=2)
    rows = [
        row(1, "Z", date(2026, 12, 31)),                               # same week, one name: no sweep
        row(2, "A", SUNDAY), row(3, "B", SUNDAY), row(4, "A", SUNDAY, similar=0.9),
        row(5, "C", SUNDAY + timedelta(weeks=1)),                      # too few names
        *[row(10 + i, t, third - timedelta(days=1)) for i, t in enumerate("AB")],
        *[row(20 + i, t, third) for i, t in enumerate("ABC")],         # a second sweep that week
    ]
    weeks = pf.registered_weeks(rows, SMALL)
    assert [[f.record_id for f in w] for w in weeks] == [[2, 3], [10, 11]]


def test_only_the_registered_number_of_weeks_counts() -> None:
    assert [w[0].day for w in pf.registered_weeks(weeks_of(5), SMALL)] == [
        SUNDAY + timedelta(weeks=i) for i in range(3)]


def test_the_score_is_the_gain_over_the_ordinary_share_by_week() -> None:
    weeks = pf.registered_weeks(weeks_of(3, similar=0.7), SMALL)
    everyone = {f.record_id: True for w in weeks for f in w}
    everyone[weeks[2][0].record_id] = False
    result = pf.score(weeks, everyone, SMALL)
    up = 0.5**2 - 0.3**2
    assert [w["gain"] for w in result["weeks"]] == pytest.approx([up, up, (up + 0.5**2 - 0.7**2) / 2])
    assert result["passed"] is (result["t"] >= REG["t_needed"])


@pytest.mark.parametrize(("similar", "passed"), [(0.5, False), (0.2, False), (0.9, True)])
def test_only_a_better_forecast_passes(similar: float, passed: bool) -> None:
    rows = [row(100 * w + i, f"T{i}", SUNDAY + timedelta(weeks=w), similar=similar)
            for w in range(8) for i in range(3)]
    weeks = pf.registered_weeks(rows, {**SMALL, "weeks": 8})
    rose = {f.record_id: not (i == 0 and j == 0) for i, w in enumerate(weeks) for j, f in enumerate(w)}
    assert pf.score(weeks, rose, SMALL)["passed"] is passed


def test_a_week_without_outcomes_gives_no_score() -> None:
    weeks = pf.registered_weeks(weeks_of(3), SMALL)
    rose = {f.record_id: True for w in weeks[:2] for f in w}
    with pytest.raises(pf.NotDue, match="0 of 2 outcomes"):
        pf.score(weeks, rose, SMALL)


def test_the_verdict_waits_for_its_day_and_is_written_once(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    stored = weeks_of(2)
    monkeypatch.setattr(pf, "read_rows", lambda engine, reg: stored)
    reads: list[int] = []

    def outcomes(_engine: Any, weeks: list[list[pf.Forecast]], *_: Any) -> dict[int, bool]:
        reads.append(1)
        return {f.record_id: True for w in weeks for f in w}

    out = tmp_path / "verdict.json"

    def verdict(day: date) -> dict[str, Any]:
        return pf.write_verdict(None, out, SMALL, datetime(day.year, day.month, day.day, 15, tzinfo=timezone.utc), outcomes)

    due = SUNDAY + timedelta(weeks=2, days=REG["wait_days"])
    with pytest.raises(pf.NotDue, match="2 of 3 weeks saved"):
        verdict(due)
    stored += [row(900 + i, f"T{i}", SUNDAY + timedelta(weeks=2)) for i in range(2)]
    with pytest.raises(pf.NotDue, match=f"verdict from {due}"):
        verdict(due - timedelta(days=1))
    assert not reads                      # no outcome is read before the day
    assert verdict(due)["trial"] == json.loads(out.read_text())["trial"]
    with pytest.raises(pf.NotDue, match="written once"):
        verdict(due)
    assert len(reads) == 1


def test_outcomes_run_from_the_session_before_the_forecast(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: dict[str, list[date]] = {}

    def windows(_engine: Any, ticker: str, dates: list[date], horizons: tuple[int, ...], *, as_of_ts: datetime):
        asked[ticker] = dates
        if ticker == "T2":
            raise pl.PriceHistoryUnavailable("none")
        move = 0.5 if ticker == "T0" else 0.6     # 0.5 % is not a rise past the threshold
        return {d: {7: pl.ForwardWindow(move, d + timedelta(days=7))} for d in dates}

    monkeypatch.setattr(pl, "read_forward_returns", windows)
    weeks = pf.registered_weeks(weeks_of(1, names=3), SMALL)
    assert pf.read_outcomes(None, weeks, REG, datetime.now(timezone.utc)) == {0: False, 1: True}
    assert asked["T0"] == [date(2026, 12, 31)]    # Jan 1 is a holiday
