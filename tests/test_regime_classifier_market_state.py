"""The classifier reads credit, volatility, trend and curve from the market-state record (#1305).

Held here:

1. A regression fixture from the stored 2026-11-19 inputs: the state vector alone called HY tight, the curve
   inverted and momentum bullish, with stress normal. With the market-state row, none of those.
2. An input the record does not hold as ``ok`` is missing. It is never taken from the state vector instead.
3. The join is by received time (#1191): a row written after the decision time is not read.
4. The served payload names the market-state row's date and each input's source and status.
"""
from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import create_engine, text

from analysis import desk_brief_sources as brief
from intelligence.regime import classifier as C
from intelligence.regime import market_state as MS
from intelligence.regime import market_state_reader as R
from intelligence.regime.state_vector import DIM_NAMES, StateVector

DAY = date(2026, 11, 19)

# The stored state vector for 2026-11-19 (regime_state_vectors, read 2026-12-12).
SV_20261119 = {
    "vix_level": 0.5769, "vix_percentile": 0.9067, "yield_curve_level": -0.7899, "yield_curve_dir": -0.0055,
    "fed_funds_level": 0.8607, "fed_funds_dir": 0.25, "hy_spread_level": -0.6994, "hy_spread_dir": 0.77,
    "ig_spread_level": -0.698, "unemployment_level": -0.7682, "unemployment_dir": 0.0,
    "industrial_prod_yoy": 0.0216, "capacity_util": -0.2162, "m2_growth": 0.0552, "breakeven_5y": 2.23,
    "consumer_sentiment": -2.2501, "initial_claims": -0.4738, "fed_net_liq_level": 0.0634,
    "fed_net_liq_chg": -0.352, "spy_momentum": 1.0409, "spy_rsi": -0.6131, "real_fed_funds": 1.65,
    "crossref_divergence": 0.1742, "insider_sentiment": 0.4004,
}
# The seven readings of the stored market-state row for session 2026-11-19 (market_state_daily, read 2026-12-12).
MS_20261119 = {
    "vix": {"status": "ok", "obs_date": "2026-11-18", "value": 24.56, "robust_z": 3.201155, "percentile": 0.928571, "label": "high"},
    "vix_term": {"status": "ok", "obs_date": "2026-11-18", "value": 1.011116, "robust_z": 2.568977, "percentile": 0.964286, "label": "high"},
    "hy_spread": {"status": "ok", "obs_date": "2026-11-18", "value": 3.47, "robust_z": 3.597284, "percentile": 0.996032, "label": "high"},
    "ig_spread": {"status": "ok", "obs_date": "2026-11-18", "value": 0.93, "robust_z": 3.64225, "percentile": 0.978175, "label": "high"},
    "yield_curve": {"status": "ok", "obs_date": "2026-11-18", "value": 0.27, "robust_z": 0.168623, "percentile": 0.562698, "label": "normal"},
    "spy_vs_50d": {"status": "ok", "obs_date": "2026-11-18", "value": -0.042371, "robust_z": -2.95446, "percentile": 0.02381, "label": "low"},
    "spy_vs_200d": {"status": "ok", "obs_date": "2026-11-18", "value": -0.003202, "robust_z": -3.055321, "percentile": 0.047619, "label": "low"},
}


def _sv(values: dict | None = None, day: date = DAY) -> StateVector:
    values = SV_20261119 if values is None else values
    vals = tuple(values.get(name) for name in DIM_NAMES)
    return StateVector(as_of_date=day, values=vals, completeness=sum(v is not None for v in vals) / len(vals),
                       stale_dimensions=())


def _inputs(readings: dict | None = None, *, row: date = DAY, decision: date = DAY, **over) -> C.MarketStateInputs:
    readings = {k: dict(v) for k, v in (MS_20261119 if readings is None else readings).items()}
    for name, change in over.items():
        if change is None:
            readings.pop(name, None)
        else:
            readings[name] = {**readings.get(name, {}), **change}
    return C.MarketStateInputs(decision_date=decision, row_date=row,
                               computed_at=datetime(2026, 11, 20, 23, 15, 41, tzinfo=UTC),
                               rule="market-state/1", readings=readings)


def _axis(result: C.RegimeClassification, axis: str) -> C.RegimeLabel:
    return next(label for label in result.labels if label.axis == axis)


def _drivers(result: C.RegimeClassification) -> set[str]:
    return {d for label in result.labels for d in label.drivers}


_REAL_CLASSIFY = C.classify_regime


# ── 1. The 2026-11-19 regression fixture ─────────────────────────────────


def test_the_state_vector_alone_mislabels_2026_11_19():
    """The fixture bites: this is what was served on 2026-11-21."""
    result = C.classify_regime(_sv())
    assert result.composite_label == "NEUTRAL | HOLDING | LATE_CYCLE | NORMAL | CREDIBLE"
    assert {"tight_hy_spread", "inverted_curve", "bullish_momentum"} <= _drivers(result)
    assert result.market_state is None
    assert result.to_dict()["input_basis"] == "state_vector"


def test_with_the_market_state_row_2026_11_19_is_stressed_not_inverted_not_tight():
    result = C.classify_regime(_sv(), market_state=_inputs())
    drivers = _drivers(result)
    assert _axis(result, "stress_level").label == "stress"
    assert {"vix_extreme", "vix_above_vix3m", "hy_blowout", "ig_stress", "extreme_fear"} <= drivers
    assert "inverted_curve" not in drivers
    assert _axis(result, "economic_cycle").label != "late_cycle"
    assert "tight_hy_spread" not in drivers and "wide_hy_spread" in drivers
    assert "bullish_momentum" not in drivers and "spy_below_50d_and_200d" in drivers
    assert _axis(result, "risk_appetite").label == "risk_off"
    assert result.composite_label == "RISK_OFF | HOLDING | MIXED | STRESS | CREDIBLE"


def test_the_axes_the_record_does_not_cover_are_unchanged():
    plain, with_record = C.classify_regime(_sv()), C.classify_regime(_sv(), market_state=_inputs())
    for axis in ("monetary_policy", "data_credibility"):
        assert _axis(plain, axis) == _axis(with_record, axis)


# ── 2. Missing is missing ────────────────────────────────────────────────

# A state vector that would shout on every record-covered input if it were consulted.
LOUD_SV = {**SV_20261119, "vix_level": 4.0, "vix_percentile": 0.99, "hy_spread_level": 4.0, "ig_spread_level": 4.0,
           "yield_curve_level": -3.0, "spy_momentum": 0.8}


@pytest.mark.parametrize("status", ["stale", "no_baseline", "unavailable", "error", None, 1])
def test_an_input_that_is_not_ok_is_missing_and_the_state_vector_is_not_used_instead(status):
    bad = {name: {"status": status} for name in C.MARKET_STATE_VARIABLES}
    result = C.classify_regime(_sv(LOUD_SV), market_state=_inputs(**bad))
    assert _axis(result, "stress_level") == C.RegimeLabel("stress_level", "unknown", 0.0, ())
    risk = _axis(result, "risk_appetite")
    assert set(risk.drivers) <= {"oversold_rsi", "overbought_rsi"}        # only the RSI, which the record lacks
    assert "inverted_curve" not in _drivers(result) and "steep_curve" not in _drivers(result)
    served = result.to_dict()["market_state"]["inputs"]
    assert all(entry["used"] is False for entry in served.values())


def test_absent_readings_are_missing():
    result = C.classify_regime(_sv(LOUD_SV), market_state=_inputs({}))
    assert _axis(result, "stress_level").label == "unknown"
    assert set(_axis(result, "risk_appetite").drivers) <= {"oversold_rsi", "overbought_rsi"}
    assert not _drivers(result) & {"inverted_curve", "steep_curve"}
    assert result.to_dict()["input_basis"] == "state_vector (market-state inputs missing)"
    served = result.to_dict()["market_state"]["inputs"]
    assert {entry["status"] for entry in served.values()} == {"absent"}


@pytest.mark.parametrize("value", [None, float("nan"), float("inf"), "3.47", True])
def test_an_ok_reading_without_a_finite_value_is_missing(value):
    ms = _inputs(hy_spread={"value": value})
    assert ms.value("hy_spread") is None and ms.z("hy_spread") is None
    assert ms.to_dict()["inputs"]["hy_spread"]["used"] is False
    assert "hy_blowout" not in _drivers(C.classify_regime(_sv(), market_state=ms))


def test_a_reading_without_a_z_still_gives_its_value_but_no_z_rule_fires():
    ms = _inputs(vix={"robust_z": None}, yield_curve={"robust_z": None, "value": 0.9})
    assert ms.value("vix") == 24.56 and ms.z("vix") is None
    drivers = _drivers(C.classify_regime(_sv(), market_state=ms))
    assert not drivers & {"vix_extreme", "vix_elevated", "vix_suppressed", "high_vix", "low_vix", "steep_curve"}


def test_one_stale_input_drops_only_that_input():
    ms = _inputs(hy_spread={"status": "stale"})
    result = C.classify_regime(_sv(), market_state=ms)
    assert "hy_blowout" not in _drivers(result) and "wide_hy_spread" not in _drivers(result)
    assert {"vix_extreme", "ig_stress"} <= _drivers(result)
    served = result.to_dict()["market_state"]["inputs"]
    assert served["hy_spread"] == {"source": "market_state_daily", "status": "stale", "used": False,
                                   "obs_date": "2026-11-18", "value": 3.47, "robust_z": 3.597284, "label": "high"}
    assert served["vix"]["used"] is True


def test_trend_needs_both_distances():
    assert "spy_below_50d_and_200d" not in _drivers(C.classify_regime(_sv(), market_state=_inputs(spy_vs_200d=None)))
    mixed = C.classify_regime(_sv(), market_state=_inputs(spy_vs_200d={"value": 0.02}))
    assert not _drivers(mixed) & {"spy_below_50d_and_200d", "spy_above_50d_and_200d"}
    above = C.classify_regime(_sv(), market_state=_inputs(spy_vs_50d={"value": 0.01}, spy_vs_200d={"value": 0.02}))
    assert "spy_above_50d_and_200d" in _drivers(above)


# ── Cut-offs ─────────────────────────────────────────────────────────────


@pytest.mark.parametrize("z, driver", [(2.0, "vix_extreme"), (1.999, "vix_elevated"), (1.0, "vix_elevated"),
                                        (0.999, None), (-0.999, None), (-1.0, "vix_suppressed")])
def test_vix_stress_cut_offs_sit_on_the_record_label_bands(z, driver):
    quiet = {name: {"robust_z": 0.0, "percentile": 0.5} for name in ("vix_term", "hy_spread", "ig_spread")}
    ms = _inputs(vix={"robust_z": z, "percentile": 0.5}, vix_term={"value": 0.9, "robust_z": 0.0},
                 hy_spread=quiet["hy_spread"], ig_spread=quiet["ig_spread"])
    stress = _axis(C.classify_regime(_sv(), market_state=ms), "stress_level")
    assert set(stress.drivers) == ({driver} if driver else set())


@pytest.mark.parametrize("spread, z, inverted, steep", [
    (-0.01, 0.0, True, False), (0.0, 3.0, False, False), (0.27, 0.168623, False, False),
    (0.27, 1.0, False, True), (0.27, 0.999, False, False), (-0.5, 2.0, True, False),
])
def test_inversion_is_the_sign_of_the_spread_and_steep_needs_a_positive_spread_above_normal(spread, z, inverted, steep):
    low_ue = {**SV_20261119, "unemployment_level": -1.0}
    high_ue = {**SV_20261119, "unemployment_level": 1.0}
    ms = _inputs(yield_curve={"value": spread, "robust_z": z})
    late = _axis(C.classify_regime(_sv(low_ue), market_state=ms), "economic_cycle")
    early = _axis(C.classify_regime(_sv(high_ue), market_state=ms), "economic_cycle")
    assert (late.label == "late_cycle") is inverted
    assert (early.label == "early_cycle") is steep


@pytest.mark.parametrize("term, fires", [(1.0, False), (1.000001, True), (0.94, False)])
def test_vix_term_fires_only_above_one(term, fires):
    ms = _inputs(vix_term={"value": term})
    assert ("vix_above_vix3m" in _drivers(C.classify_regime(_sv(), market_state=ms))) is fires


@pytest.mark.parametrize("z, driver", [(1.0, "wide_hy_spread"), (0.999, None), (-0.999, None), (-1.0, "tight_hy_spread")])
def test_hy_risk_cut_offs_and_signs(z, driver):
    risk = _axis(C.classify_regime(_sv(), market_state=_inputs(hy_spread={"robust_z": z})), "risk_appetite")
    assert ({"wide_hy_spread", "tight_hy_spread"} & set(risk.drivers)) == ({driver} if driver else set())


@pytest.mark.parametrize("z, driver", [(2.0, "hy_blowout"), (1.0, "hy_wide"), (0.5, None), (-1.0, "hy_compressed")])
def test_hy_stress_cut_offs(z, driver):
    stress = _axis(C.classify_regime(_sv(), market_state=_inputs(hy_spread={"robust_z": z})), "stress_level")
    assert ({"hy_blowout", "hy_wide", "hy_compressed"} & set(stress.drivers)) == ({driver} if driver else set())


@pytest.mark.parametrize("pct, driver", [(0.29, "vix_low_percentile"), (0.3, None), (0.7, None), (0.71, "vix_high_percentile")])
def test_the_vix_percentile_counts_toward_risk_appetite(pct, driver):
    risk = _axis(C.classify_regime(_sv(), market_state=_inputs(vix={"percentile": pct})), "risk_appetite")
    assert ({"vix_low_percentile", "vix_high_percentile"} & set(risk.drivers)) == ({driver} if driver else set())


def _only(**readings) -> C.MarketStateInputs:
    return _inputs({name: {"status": "ok", "obs_date": "2026-11-18", **r} for name, r in readings.items()})


@pytest.mark.parametrize("readings, label, confidence", [
    # one input scoring +0.5: above the 0.4 cut
    ({"vix": {"value": 20.0, "robust_z": 1.5}}, "stress", 0.5),
    # two inputs scoring 0.5 + 0.3 = 0.8 over 2 = 0.4: not above the cut
    ({"vix": {"value": 20.0, "robust_z": 1.5}, "ig_spread": {"value": 1.0, "robust_z": 1.5}}, "normal", 0.4),
    ({"vix": {"value": 12.0, "robust_z": -1.5}}, "complacency", 1.0),
])
def test_the_stress_label_cut_is_0_4(readings, label, confidence):
    stress = _axis(C.classify_regime(_sv(), market_state=_only(**readings)), "stress_level")
    assert (stress.label, stress.confidence) == (label, pytest.approx(confidence))


# ── Row age ──────────────────────────────────────────────────────────────


def _read(session: date, variables: dict | None = None, problem: str | None = None) -> R.DecisionRead:
    if problem is not None:
        return R.DecisionRead(None, problem)
    return R.DecisionRead(R.DecisionRecord(
        session=session, computed_at=datetime(2026, 11, 20, 23, 15, tzinfo=UTC), rule="market-state/3",
        record={"variables": MS_20261119 if variables is None else variables}, from_archive=False, superseded_at=None))


# 2026-11-19 is a Thursday. Sessions behind it: 11-18 one, 11-17 two, 11-16 three.
@pytest.mark.parametrize("row, sessions, used", [
    (date(2026, 11, 19), 0, True), (date(2026, 11, 18), 1, True), (date(2026, 11, 17), 2, True),
    (date(2026, 11, 16), 3, False), (date(2026, 10, 19), 23, False),
])
def test_a_row_too_many_sessions_behind_the_decision_date_is_not_used(row, sessions, used):
    ms = C.MarketStateInputs.from_read(_read(row), DAY)
    assert (ms.value("vix") is not None) is used
    assert (ms.problem is None) is used
    assert ms.row_date == row                                # the row is still named
    assert ms.to_dict()["max_record_age_sessions"] == 2
    if not used:
        assert ms.problem == f"record for {row} is {sessions} sessions behind the decision date {DAY} (limit 2)"


def _newest_written_row(day: date, days: tuple[date, ...]) -> date:
    """The newest row the writer has stored before its evening run on ``day``: the timer runs on weekdays and
    targets the last session before the run's own day."""
    run = day - timedelta(days=1)
    while run.weekday() >= 5:
        run -= timedelta(days=1)
    return max(d for d in days[-400:] if d < run) if days[-1] < run else max(d for d in days if d < run)


def test_the_limit_admits_the_newest_row_on_every_day_of_the_write_schedule():
    """Replay of the schedule on the pinned calendar, weekends and every holiday of 2026-2027 included."""
    _, _, days, _ = MS.xnys_sessions()
    day, worst, checked = date(2026, 1, 5), 0, 0
    while day <= date(2027, 12, 31):
        row = _newest_written_row(day, days)
        ms = C.MarketStateInputs.from_read(_read(row), day)
        assert ms.problem is None, (day, row, ms.problem)
        worst = max(worst, MS.sessions_after(row, day)[0])
        checked += 1
        day += timedelta(days=1)
    assert worst == C.MAX_RECORD_AGE_SESSIONS == 2 and checked == 726


@pytest.mark.parametrize("day", [date(2026, 12, 29), date(2027, 1, 5), date(2027, 1, 20), date(2027, 11, 29)])
def test_days_after_a_holiday_keep_their_inputs(day):
    """Four of the days the first review of #1679 found dropped under a 4-calendar-day limit."""
    _, _, days, _ = MS.xnys_sessions()
    row = _newest_written_row(day, days)
    assert (day - row).days == 5
    result = C.classify_regime(_sv(day=day), market_state=C.MarketStateInputs.from_read(_read(row), day))
    assert _axis(result, "stress_level").label == "stress"


def test_one_missed_nightly_run_leaves_the_inputs_missing():
    _, _, days, _ = MS.xnys_sessions()
    day = date(2026, 12, 9)                                   # a Wednesday with no holiday near
    stale_row = max(d for d in days if d < _newest_written_row(day, days))
    ms = C.MarketStateInputs.from_read(_read(stale_row), day)
    assert "3 sessions behind" in ms.problem and ms.readings == {}


def test_a_decision_date_outside_the_pinned_calendar_is_a_named_problem():
    ms = C.MarketStateInputs.from_read(_read(date(2028, 1, 3)), date(2028, 1, 4))
    assert ms.readings == {} and ms.problem.startswith("record age not countable (ValueError)")


def test_a_row_after_the_decision_date_is_not_used():
    ms = C.MarketStateInputs.from_read(_read(DAY + timedelta(days=1)), DAY)
    assert ms.readings == {} and "after the decision date" in ms.problem


@pytest.mark.parametrize("read, problem", [
    (R.DecisionRead(None, None), "no market-state record was written by the decision time"),
    (R.DecisionRead(None, "read failed (OperationalError)"), "read failed (OperationalError)"),
])
def test_no_row_means_every_record_input_is_missing(read, problem):
    ms = C.MarketStateInputs.from_read(read, DAY)
    assert ms.problem == problem and ms.row_date is None
    result = C.classify_regime(_sv(LOUD_SV), market_state=ms)
    assert _axis(result, "stress_level").label == "unknown"
    assert result.to_dict()["market_state"]["problem"] == problem


def test_a_record_without_variables_is_a_problem():
    ms = C.MarketStateInputs.from_read(_read(DAY, variables=[]), DAY)
    assert ms.problem == "record has no variables" and ms.readings == {}


def test_only_the_classifier_variables_are_kept_from_a_row():
    ms = C.MarketStateInputs.from_read(_read(DAY, variables={**MS_20261119, "dix": {"status": "ok", "value": 0.4}}), DAY)
    assert set(ms.readings) == set(C.MARKET_STATE_VARIABLES)


# ── 4. The served payload ────────────────────────────────────────────────


def test_the_payload_names_the_row_date_and_each_input_source():
    payload = C.classify_regime(_sv(), market_state=_inputs()).to_dict()
    assert payload["input_basis"] == "market_state_record+state_vector"
    assert payload["market_state"]["inputs_used"] == 7
    block = payload["market_state"]
    assert block["source"] == "market_state_daily"
    assert (block["decision_date"], block["row_date"], block["rule"]) == ("2026-11-19", "2026-11-19", "market-state/1")
    assert block["computed_at"] == "2026-11-20T23:15:41+00:00"
    assert block["problem"] is None and block["from_archive"] is False
    assert set(block["inputs"]) == set(C.MARKET_STATE_VARIABLES)
    for entry in block["inputs"].values():
        assert entry["source"] == "market_state_daily" and entry["status"] == "ok" and entry["used"] is True
        assert entry["obs_date"] == "2026-11-18"
    json.dumps(payload)


def test_history_classification_keeps_the_market_state_block():
    class _NoHistory:
        def connect(self):
            raise RuntimeError("no database")

    result = C.classify_regime_with_history(_NoHistory(), _sv())
    assert result.market_state is None


def test_classification_with_history_keeps_the_market_state_block(monkeypatch):
    history = [_sv(day=DAY - timedelta(days=i)) for i in range(60, 0, -1)]
    monkeypatch.setattr(C, "load_cached_vectors", lambda engine: history)
    monkeypatch.setattr(C, "classify_regime", lambda sv, market_state=None: _REAL_CLASSIFY(sv, _inputs()))
    result = C.classify_regime_with_history(object(), _sv())
    assert result.market_state is not None and result.market_state["row_date"] == "2026-11-19"
    assert result.historical_frequency == 1.0


# ── 3. The as-of read ────────────────────────────────────────────────────


def _engine(tmp_path, rows: dict[str, str]):
    """``rows``: session -> computed_at as stored (naive UTC)."""
    eng = create_engine(f"sqlite:///{tmp_path / 'ms.db'}")
    MS.ensure_table(eng)
    with eng.begin() as c:
        for day, computed in rows.items():
            c.execute(text("INSERT INTO market_state_daily (as_of_date, rule, record, computed_at) "
                           "VALUES (:d, 'market-state/3', :r, :c)"),
                      {"d": day, "r": json.dumps({"variables": MS_20261119, "tag": day}), "c": computed})
    return eng


ROWS = {"2026-11-18": "2026-11-19 23:15:00", "2026-11-19": "2026-11-20 23:15:00"}


def test_the_brief_and_the_classifier_bind_the_same_statements():
    assert brief._MS_ASOF_SQL is R.DECISION_ASOF_SQL
    assert brief._MS_SQL is R.DECISION_CURRENT_SQL


@pytest.mark.parametrize("known_at, session", [
    ("2026-11-20T23:14:59+00:00", "2026-11-18"),     # the 11-19 row is not written yet
    ("2026-11-20T23:15:00+00:00", "2026-11-19"),     # written at exactly the decision time
    ("2026-11-21T07:37:00+00:00", "2026-11-19"),
    ("2026-11-19T23:14:59+00:00", None),             # nothing written yet
])
def test_a_row_is_read_only_once_it_was_written(tmp_path, known_at, session):
    read = R.read_decision_record(_engine(tmp_path, ROWS), on_or_before=DAY, known_at=datetime.fromisoformat(known_at))
    assert read.problem is None
    assert (read.record.session.isoformat() if read.record else None) == session


def test_a_session_after_the_decision_date_is_never_read(tmp_path):
    eng = _engine(tmp_path, ROWS)
    read = R.read_decision_record(eng, on_or_before=date(2026, 11, 18), known_at=datetime(2026, 12, 1, tzinfo=UTC))
    assert read.record.session == date(2026, 11, 18)


def test_a_replaced_version_is_read_from_the_archive_while_it_stood(tmp_path):
    eng = _engine(tmp_path, ROWS)
    with eng.begin() as c:
        c.execute(text("INSERT INTO market_state_daily_revisions (as_of_date, rule, record, computed_at, "
                       "computed_at_by_trigger, superseded_at, superseded_by_xid, operation, reason, run_tag, attributed) "
                       "SELECT as_of_date, rule, record, computed_at, 1, '2026-11-25 04:00:00', '1', 'UPDATE', "
                       "'test', 'test-run', TRUE FROM market_state_daily WHERE as_of_date = '2026-11-19'"))
        c.execute(text("UPDATE market_state_daily SET record = :r, computed_at = '2026-11-25 04:00:00' "
                       "WHERE as_of_date = '2026-11-19'"), {"r": json.dumps({"variables": {}, "tag": "revised"})})
    before = R.read_decision_record(eng, on_or_before=DAY, known_at=datetime(2026, 11, 21, tzinfo=UTC))
    assert before.record.from_archive is True and before.record.record["tag"] == "2026-11-19"
    assert before.record.superseded_at == datetime(2026, 11, 25, 4, 0, tzinfo=UTC)
    after = R.read_decision_record(eng, on_or_before=DAY, known_at=datetime(2026, 11, 25, 4, 0, tzinfo=UTC))
    assert after.record.from_archive is False and after.record.record["tag"] == "revised"


@pytest.mark.parametrize("known_at, session", [
    ("2026-11-20T23:14:59+00:00", "2026-11-18"), ("2026-11-20T23:15:00+00:00", "2026-11-19"),
    ("2026-11-19T23:14:59+00:00", None),
])
def test_without_the_archive_table_the_time_predicate_still_holds(tmp_path, known_at, session):
    eng = _engine(tmp_path, ROWS)
    with eng.begin() as c:
        c.execute(text("DROP TABLE market_state_daily_revisions"))
    read = R.read_decision_record(eng, on_or_before=DAY, known_at=datetime.fromisoformat(known_at))
    assert read.problem is None
    assert (read.record.session.isoformat() if read.record else None) == session


def test_a_failing_archive_read_falls_back_to_the_current_table(tmp_path):
    eng = _engine(tmp_path, ROWS)
    with eng.begin() as c:
        c.execute(text("DROP TABLE market_state_daily_revisions"))
        c.execute(text("CREATE TABLE market_state_daily_revisions (id INTEGER PRIMARY KEY)"))
    read = R.read_decision_record(eng, on_or_before=DAY, known_at=datetime(2026, 11, 20, 23, 14, 59, tzinfo=UTC))
    assert read.record.session == date(2026, 11, 18) and read.archive_checked is False


def test_a_version_is_not_read_from_the_archive_at_the_instant_it_was_superseded(tmp_path):
    eng = _engine(tmp_path, {"2026-11-19": "2026-11-20 23:15:00"})
    with eng.begin() as c:
        c.execute(text("INSERT INTO market_state_daily_revisions (as_of_date, rule, record, computed_at, "
                       "computed_at_by_trigger, superseded_at, superseded_by_xid, operation, reason, run_tag, attributed) "
                       "SELECT as_of_date, rule, record, computed_at, 1, '2026-11-25 04:00:00', '1', 'DELETE', "
                       "'test', 'test-run', TRUE FROM market_state_daily"))
        c.execute(text("DELETE FROM market_state_daily"))
    at = R.read_decision_record(eng, on_or_before=DAY, known_at=datetime(2026, 11, 25, 4, 0, tzinfo=UTC))
    assert at.record is None
    just_before = R.read_decision_record(eng, on_or_before=DAY, known_at=datetime(2026, 11, 25, 3, 59, 59, tzinfo=UTC))
    assert just_before.record.from_archive is True


def test_the_read_needs_an_aware_clock_and_names_a_failed_read(tmp_path):
    with pytest.raises(ValueError):
        R.read_decision_record(_engine(tmp_path, ROWS), on_or_before=DAY, known_at=datetime(2026, 11, 21))
    empty = create_engine(f"sqlite:///{tmp_path / 'empty.db'}")
    read = R.read_decision_record(empty, on_or_before=DAY, known_at=datetime(2026, 11, 21, tzinfo=UTC))
    assert read.record is None and read.problem == "read failed (OperationalError)"


def test_a_row_whose_record_is_not_an_object_is_a_problem(tmp_path):
    eng = _engine(tmp_path, {})
    with eng.begin() as c:
        c.execute(text("INSERT INTO market_state_daily (as_of_date, rule, record, computed_at) "
                       "VALUES ('2026-11-19', 'market-state/3', '[1]', '2026-11-20 23:15:00')"))
    read = R.read_decision_record(eng, on_or_before=DAY, known_at=datetime(2026, 11, 21, tzinfo=UTC))
    assert read.record is None and read.problem == "stored record is not a JSON object"


def test_read_market_state_inputs_joins_by_the_decision_time(tmp_path):
    eng = _engine(tmp_path, ROWS)
    early = C.read_market_state_inputs(eng, DAY, known_at=datetime(2026, 11, 20, 12, 0, tzinfo=UTC))
    assert early.row_date == date(2026, 11, 18) and early.problem is None and early.value("vix") == 24.56
    late = C.read_market_state_inputs(eng, DAY, known_at=datetime(2026, 11, 21, 7, 37, tzinfo=UTC))
    assert late.row_date == DAY
    live = C.read_market_state_inputs(eng, DAY)                    # default clock: now
    assert live.row_date == DAY


def test_read_market_state_inputs_never_raises():
    class _Broken:
        def connect(self):
            raise RuntimeError("down")

    ms = C.read_market_state_inputs(_Broken(), DAY)
    assert ms.problem == "read failed (RuntimeError)" and ms.readings == {}


def test_the_served_paths_pass_the_market_state_inputs(monkeypatch):
    """/regime and the regime_analogs precompute both classify with the row read for the vector's date."""
    import inspect

    from api.routers import intelligence_regime as router
    from intelligence import api_precompute

    for fn in (router.get_regime, api_precompute.build_regime_analogs):
        src = inspect.getsource(fn)
        assert "classify_regime(sv, market_state=read_market_state_inputs(engine, sv.as_of_date))" in src
    history = inspect.getsource(router.get_regime_history)
    assert "classify_regime(sv)" in history and '"input_basis": "state_vector"' in history
