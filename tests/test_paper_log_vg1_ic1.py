"""VG1 / IC1 forward paper log: pins, the look gate, point-in-time inputs and the arithmetic.

Synthetic panels only; the database is never touched (loaders are tested against patched readers).
"""
from __future__ import annotations

import math
import shutil
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import numpy as np
import pytest

from paper_log import vg1_ic1 as M

START = date(2026, 12, 21)                     # a Monday session after the registration date
EARLY = datetime(2027, 6, 1, 15, tzinfo=UTC)
LATE = datetime(2028, 3, 1, 15, tzinfo=UTC)


def _received(d: date) -> datetime:
    """23:00 UTC on the label day: after the 17:00 ET close boundary, before the next-session 09:00 ET cutoff."""
    return datetime.combine(d, time(23, 0), tzinfo=UTC)


def _panel(seed: int = 7, first: date = date(2025, 6, 1), last: date = date(2028, 6, 30)) -> M.Panel:
    rng = np.random.default_rng(seed)
    days = M.sessions(first, last)
    closes = 500.0 * np.exp(np.cumsum(rng.normal(0.0003, 0.01, len(days))))
    vix = np.round(16 + 4 * np.sin(np.arange(len(days)) / 30.0) + rng.normal(0, 1.5, len(days)), 2)
    icorr = np.round(30 + 6 * np.sin(np.arange(len(days)) / 30.0) + rng.normal(0, 2.0, len(days)), 2)

    def vint(values: np.ndarray) -> dict[date, list[tuple[datetime, float]]]:
        return {d: [(_received(d), float(x))] for d, x in zip(days, values)}

    return M.Panel(close=vint(closes), high=vint(closes * 1.006), low=vint(closes * 0.993),
                   vix=vint(vix), icorr=vint(icorr))


def _replace(panel: M.Panel, **series: dict) -> M.Panel:
    base = {k: dict(getattr(panel, k)) for k in ("close", "high", "low", "vix", "icorr")}
    for k, upd in series.items():
        base[k].update(upd)
    return M.Panel(**base)


# ── pins ─────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("which", ["vg1", "ic1"])
def test_pin_matches_body(which: str) -> None:
    assert M.check_prereg(which) == {"vg1": M.VG1_BODY_SHA256, "ic1": M.IC1_BODY_SHA256}[which]


@pytest.mark.parametrize("which", ["vg1", "ic1"])
def test_pin_refuses_an_edited_body(which: str, tmp_path: Path) -> None:
    rel = {"vg1": M.VG1_PREREG_PATH, "ic1": M.IC1_PREREG_PATH}[which]
    (tmp_path / rel).parent.mkdir(parents=True)
    shutil.copy(M.REPO / rel, tmp_path / rel)
    text = (tmp_path / rel).read_text(encoding="utf-8")
    (tmp_path / rel).write_text(text.replace("250 valid sessions", "200 valid sessions", 1), encoding="utf-8")
    with pytest.raises(M.PreregError):
        M.check_prereg(which, tmp_path)


def test_header_outside_markers_is_not_pinned(tmp_path: Path) -> None:
    rel = M.VG1_PREREG_PATH
    (tmp_path / rel).parent.mkdir(parents=True)
    text = (M.REPO / rel).read_text(encoding="utf-8")
    (tmp_path / rel).write_text("Note added later.\n" + text, encoding="utf-8")
    assert M.check_prereg("vg1", tmp_path) == M.VG1_BODY_SHA256


def test_starts_are_the_first_session_after_the_merge_date() -> None:
    # #1789 merged 2026-12-22 18:25 New York time; the owner set START on 2026-12-22.
    assert M.VG1_START == M.IC1_START == date(2026, 12, 23) == M.next_session(date(2026, 12, 22))


# ── the look gate ────────────────────────────────────────────────────────────

@pytest.mark.parametrize("which", ["vg1", "ic1"])
def test_not_started_counts_nothing_and_refuses(which: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(M, "VG1_START", None)
    monkeypatch.setattr(M, "IC1_START", None)
    st = M.status(which, _panel(), start=None, evaluated_at=LATE)
    assert st["started"] is False and st["valid"] == 0
    evaluate = M.evaluate_vg1 if which == "vg1" else M.evaluate_ic1
    with pytest.raises(M.NotStarted):
        evaluate(_panel(), evaluated_at=LATE)         # module START is None


def test_start_must_be_a_session_after_registration() -> None:
    with pytest.raises(ValueError):
        M.status("vg1", _panel(), start=date(2026, 12, 1), evaluated_at=LATE)
    with pytest.raises(ValueError):
        M.status("vg1", _panel(), start=date(2026, 12, 25), evaluated_at=LATE)   # Christmas


@pytest.mark.parametrize("which", ["vg1", "ic1"])
def test_refuses_outcomes_before_the_evaluation_date(which: str, monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*_a, **_k):
        raise AssertionError("an outcome was computed before the look")

    for name in ("realized_vol", "max_drawdown_5", "range_5", "ols_nw", "ic1_null_p"):
        monkeypatch.setattr(M, name, boom)
    panel = _panel()
    st = M.status(which, panel, start=START, evaluated_at=EARLY)
    assert st["started"] and 0 < st["valid"] < M.EVAL_N and not st["evaluable"]
    # Counts only: nothing that summarizes an outcome.
    assert set(st) == {"hypothesis", "started", "start", "evaluated_at", "sessions", "valid", "pending", "excluded",
                       "needed", "evaluable", "stop_rule"}
    evaluate = M.evaluate_vg1 if which == "vg1" else M.evaluate_ic1
    with pytest.raises(M.NotEvaluable) as err:
        evaluate(panel, start=START, evaluated_at=EARLY)
    assert err.value.status["valid"] == st["valid"]


def test_stop_rule_blocks_the_look() -> None:
    panel = _panel()
    days = M.sessions(START, START + timedelta(days=60))[:30]
    panel = _replace(panel, vix={d: [] for d in days[:5]})       # 5 of the first 30 excluded > 10%
    st = M.status("vg1", panel, start=START, evaluated_at=LATE)
    assert st["stop_rule"] == {"checked_on": 30, "cohort": 30, "excluded": 5, "resolved": True, "triggered": True}
    with pytest.raises(M.NotEvaluable):
        M.evaluate_vg1(panel, start=START, evaluated_at=LATE)


def test_stop_rule_cohort_is_fixed_while_outcomes_are_pending() -> None:
    """Sessions 1-30 clean, VIX missing on 31-34: those later exclusions never enter the cohort, at any date."""
    days = M.sessions(START, START + timedelta(days=140))
    panel = _replace(_panel(), vix={d: [] for d in days[30:34]})
    for k in range(35, 90, 3):
        evaluated_at = datetime.combine(days[k], time(15), tzinfo=UTC)
        rule = M.status("vg1", panel, start=START, evaluated_at=evaluated_at)["stop_rule"]
        assert rule["cohort"] == 30 and rule["excluded"] == 0 and rule["triggered"] is False
    late = M.status("vg1", panel, start=START, evaluated_at=LATE)["stop_rule"]
    assert late == {"checked_on": 30, "cohort": 30, "excluded": 0, "resolved": True, "triggered": False}


def test_stop_rule_fires_before_the_cohort_resolves_and_stays_fired() -> None:
    """Exclusions are final, so 4 among the first 30 trigger the rule while later cohort sessions are pending."""
    days = M.sessions(START, START + timedelta(days=140))
    panel = _replace(_panel(), vix={d: [] for d in days[:4]})
    early = datetime.combine(days[8], time(15), tzinfo=UTC)
    rule = M.status("vg1", panel, start=START, evaluated_at=early)["stop_rule"]
    assert rule["triggered"] is True and rule["resolved"] is False
    assert M.status("vg1", panel, start=START, evaluated_at=LATE)["stop_rule"]["triggered"] is True


# ── point in time ────────────────────────────────────────────────────────────

def test_cutoff_is_next_session_0900_new_york() -> None:
    assert M.cutoff(date(2026, 12, 24)) == datetime(2026, 12, 28, 14, 0, tzinfo=UTC)   # EST, after Xmas
    assert M.cutoff(date(2027, 7, 1)) == datetime(2027, 7, 2, 13, 0, tzinfo=UTC)       # EDT


def test_held_ignores_late_vintages_and_flags_disagreement() -> None:
    d = date(2027, 3, 1)
    cut = M.cutoff(d)
    v = {d: [(cut - timedelta(hours=10), 100.0), (cut + timedelta(minutes=1), 120.0)]}
    assert M.held(v, d, cut) == 100.0
    v2 = {d: [(cut - timedelta(hours=10), 100.0), (cut - timedelta(hours=1), 100.2)]}
    assert M.held(v2, d, cut, tol=M.CLOSE_REL_TOL) == M.AMBIGUOUS
    assert M.held(v2, d, cut) == 100.2
    assert M.held({}, d, cut) is None


def test_tercile_bounds_use_only_prior_sessions() -> None:
    panel = _panel()
    eval_at = datetime(2027, 2, 15, 15, tzinfo=UTC)
    dec = [d for d in M.vg1_decisions(panel, START, eval_at) if d.status != "excluded"]
    t = dec[10].day
    base = dec[10].features
    days = M.sessions(t, t + timedelta(days=90))
    # Change t and everything after it: the bounds at t do not move; gap_t does.
    later = {"close": {d: [(_received(d), 1.5 * panel.close[d][0][1])] for d in days},
             "vix": {d: [(_received(d), 60.0 + k)] for k, d in enumerate(days)}}
    moved = next(d for d in M.vg1_decisions(_replace(panel, **later), START, eval_at) if d.day == t)
    assert (moved.features["q1"], moved.features["q2"]) == (base["q1"], base["q2"])
    assert moved.features["gap"] != base["gap"]
    # A prior vintage received after C(t) is not held at t.
    prior = M.sessions(t - timedelta(days=60), t - timedelta(days=1))[-5]
    late = {prior: panel.vix[prior] + [(M.cutoff(t) + timedelta(seconds=1), 99.0)]}
    late_dec = next(d for d in M.vg1_decisions(_replace(panel, vix=late), START, eval_at) if d.day == t)
    assert (late_dec.features["q1"], late_dec.features["q2"]) == (base["q1"], base["q2"])
    # Prior values received in time do move the bounds.
    on_time = {d: [(_received(d), 1.0)] for d in M.sessions(t - timedelta(days=150), t - timedelta(days=1))}
    in_dec = next(d for d in M.vg1_decisions(_replace(panel, vix=on_time), START, eval_at) if d.day == t)
    assert (in_dec.features["q1"], in_dec.features["q2"]) != (base["q1"], base["q2"])


def test_crowded_flag_uses_prior_252_percentiles() -> None:
    panel = _panel()
    eval_at = datetime(2027, 2, 15, 15, tzinfo=UTC)
    dec = next(d for d in M.ic1_decisions(panel, START, eval_at) if d.status != "excluded")
    t = dec.day
    all_days = M.sessions(date(2025, 6, 1), t)
    prior = all_days[-1 - M.TRAIL:-1]
    vix_prior = np.array([panel.vix[d][0][1] for d in prior])
    ic_prior = np.array([panel.icorr[d][0][1] for d in prior])
    assert dec.features["vix_p20"] == pytest.approx(np.percentile(vix_prior, 20))
    assert dec.features["icorr_p20"] == pytest.approx(np.percentile(ic_prior, 20))
    # Setting t's own values far below the bounds makes it crowded without moving the bounds.
    low = _replace(panel, vix={t: [(_received(t), 1.0)]}, icorr={t: [(_received(t), 1.0)]})
    got = next(d for d in M.ic1_decisions(low, START, eval_at) if d.day == t)
    assert got.features["crowded"] is True
    assert got.features["vix_p20"] == dec.features["vix_p20"]
    assert got.features["icorr_p20"] == dec.features["icorr_p20"]
    high = _replace(panel, icorr={t: [(_received(t), 99.0)]}, vix={t: [(_received(t), 1.0)]})
    assert next(d for d in M.ic1_decisions(high, START, eval_at) if d.day == t).features["crowded"] is False


# ── arithmetic ───────────────────────────────────────────────────────────────

def test_realized_vol_and_rolling_rv() -> None:
    closes = [100.0, 101.0, 99.0, 102.0, 103.5]
    r = np.diff(np.log(closes))
    expected = math.sqrt(252) * math.sqrt(sum((x - r.mean()) ** 2 for x in r) / (len(r) - 1))
    assert M.realized_vol(closes) == pytest.approx(expected)
    series = np.array(100 * np.exp(np.cumsum(np.random.default_rng(1).normal(0, 0.01, 40))))
    rv = M.rolling_rv(series)
    assert np.all(np.isnan(rv[:M.RV_WINDOW]))
    for j in range(M.RV_WINDOW, len(series)):
        assert rv[j] == pytest.approx(M.realized_vol(series[j - M.RV_WINDOW:j + 1]))
    holed = series.copy()
    holed[25] = np.nan
    rv2 = M.rolling_rv(holed)
    assert np.isnan(rv2[25:25 + M.RV_WINDOW + 1]).all() and np.isfinite(rv2[24])


def test_mdd5_and_rng5() -> None:
    lows = [99.0, 97.5, 98.0, 96.0, 99.5]
    highs = [101.0, 100.0, 102.5, 99.0, 100.5]
    assert M.max_drawdown_5(100.0, lows) == pytest.approx(-0.04)
    assert M.range_5(highs, lows) == pytest.approx(math.log(102.5 / 96.0))


def test_tercile_of_boundaries() -> None:
    assert M.tercile_of(1.0, 1.0, 2.0) == "bottom"
    assert M.tercile_of(2.0, 1.0, 2.0) == "middle"
    assert M.tercile_of(2.0001, 1.0, 2.0) == "top"


def test_newey_west_and_p() -> None:
    rng = np.random.default_rng(3)
    x = rng.normal(size=300)
    y = 0.5 + 2.0 * x + rng.normal(size=300)
    X = np.column_stack([np.ones(300), x])
    beta, se = M.ols_nw(y, X, lags=0)
    assert beta == pytest.approx(np.polyfit(x, y, 1)[::-1])
    e = y - X @ beta
    hc0 = np.linalg.inv(X.T @ X) @ (X.T * e**2) @ X @ np.linalg.inv(X.T @ X)
    assert se == pytest.approx(np.sqrt(np.diag(hc0)))
    assert M.ols_nw(y, X, lags=21)[1][1] > 0
    assert M.one_sided_p(0.0, 1.0) == pytest.approx(0.5)
    assert M.one_sided_p(1.6448536, 1.0) == pytest.approx(0.05, abs=1e-6)
    assert math.isnan(M.one_sided_p(1.0, 0.0))


def test_moving_block_indices() -> None:
    idx = M.mbb_indices(23, 5, 50, np.random.default_rng(0))
    assert idx.shape == (50, 23) and idx.min() >= 0 and idx.max() <= 22
    assert np.all(np.diff(idx[:, :5], axis=1) == 1)


# ── exclusions ───────────────────────────────────────────────────────────────

def test_exclusions_are_counted_with_reasons() -> None:
    panel = _panel()
    s = M.sessions(START, START + timedelta(days=200))
    stale = s[60:65]
    upd = {
        "close": {s[40]: [], s[41]: [(_received(s[41]), 500.0), (_received(s[41]) + timedelta(minutes=5), 510.0)]},
        "vix": {s[50]: [], **{d: [(_received(d), 17.77)] for d in stale}},
        "icorr": {s[70]: [(M.cutoff(s[70]) + timedelta(hours=1), 30.0)]},     # received too late
        "low": {s[80]: []},
    }
    panel = _replace(panel, **upd)
    vg = M.status("vg1", panel, start=START, evaluated_at=LATE)
    ic = M.status("ic1", panel, start=START, evaluated_at=LATE)
    assert vg["excluded"]["missing_close"] == 1 and vg["excluded"]["ambiguous_close"] == 1
    assert vg["excluded"]["missing_vix"] == 1 and vg["excluded"]["stale_vix"] == 1
    # A missing close also blocks RV20 for the sessions after it (those not excluded first for another reason)
    # and the outcome of the 21 before it.
    assert vg["excluded"]["short_history"] >= M.RV_WINDOW - 2
    assert vg["excluded"]["missing_outcome"] >= M.VG1_H
    assert ic["excluded"]["missing_icorr"] == 1 and ic["excluded"]["stale_vix"] == 1
    assert ic["excluded"]["missing_outcome"] == M.IC1_H
    assert "missing_icorr" not in vg["excluded"]
    for st in (vg, ic):
        assert st["valid"] + st["pending"] + sum(st["excluded"].values()) == st["sessions"]


def test_pending_sessions_are_not_exclusions() -> None:
    st = M.status("vg1", _panel(), start=START, evaluated_at=EARLY)
    assert 0 < st["pending"] <= M.VG1_H
    assert "horizon_open" not in st["excluded"]


# ── the look ─────────────────────────────────────────────────────────────────

def test_vg1_look_on_the_first_250_valid_sessions() -> None:
    panel = _panel()
    out = M.evaluate_vg1(panel, start=START, evaluated_at=LATE,
                         regimes=lambda days: {d: ("LONG_GAMMA" if i % 2 else "SHORT_GAMMA")
                                               for i, d in enumerate(days)})
    assert out["n"] == M.EVAL_N and out["h_a"]["verdict"] in {"PASS", "FAIL", "INCONCLUSIVE"}
    assert set(out["by_regime"]) == {"LONG_GAMMA", "SHORT_GAMMA"}
    tb = out["report_a_b"]["by_tercile"]
    assert out["h_a"]["top_minus_bottom_vrp_fwd"] == pytest.approx(tb["top"]["mean_vrp_fwd"]
                                                                   - tb["bottom"]["mean_vrp_fwd"])
    later = M.evaluate_vg1(panel, start=START, evaluated_at=LATE + timedelta(days=60))
    assert later["window"] == out["window"] and later["h_a"] == out["h_a"]


def test_vg1_outcome_arithmetic_matches_the_definitions() -> None:
    panel = _panel()
    out = M.evaluate_vg1(panel, start=START, evaluated_at=LATE)
    sample = [d for d in M.vg1_decisions(panel, START, LATE) if d.status == "valid"][:M.EVAL_N]
    assert out["window"] == [sample[0].day.isoformat(), sample[-1].day.isoformat()]
    by: dict[str, list[tuple[float, float]]] = {"bottom": [], "middle": [], "top": []}
    for d in sample:
        c = [panel.close[d.day][0][1]] + [panel.close[x][0][1] for x in d.outcome_days]
        assert len(c) == M.VG1_H + 1
        rv_fwd = math.sqrt(252) * np.std(np.diff(np.log(c)), ddof=1)
        by[d.features["tercile"]].append((d.features["vix"] / 100 - rv_fwd, math.log(c[-1] / c[0])))
    for name, rows in by.items():
        got = out["report_a_b"]["by_tercile"][name]
        assert got["n"] == len(rows)
        assert got["mean_vrp_fwd"] == pytest.approx(np.mean([v for v, _ in rows]))
        assert got["mean_r21"] == pytest.approx(np.mean([r for _, r in rows]))


def test_vg1_gap_matches_its_definition() -> None:
    panel = _panel()
    d = next(x for x in M.vg1_decisions(panel, START, LATE) if x.status == "valid")
    days = M.sessions(date(2025, 6, 1), d.day)
    c = [panel.close[x][0][1] for x in days[-(M.RV_WINDOW + 1):]]
    rv20 = math.sqrt(252) * np.std(np.diff(np.log(c)), ddof=1)
    assert d.features["rv20"] == pytest.approx(rv20)
    assert d.features["gap"] == pytest.approx(panel.vix[d.day][0][1] / 100 - rv20)


def test_ic1_look_and_its_inconclusive_rule() -> None:
    panel = _panel()
    out = M.evaluate_ic1(panel, start=START, evaluated_at=LATE)
    assert out["n"] == M.EVAL_N
    t = out["test"]
    assert t["n_crowded"] > 0 and math.isfinite(t["one_sided_p"])
    if t["n_crowded"] < M.IC1_MIN_CROWDED:
        assert t["verdict"] == "INCONCLUSIVE"
    assert out["report"]["n_crowded"] + out["report"]["n_not_crowded"] == M.EVAL_N
    assert set(out["by_vix_tercile"]) == {"bottom", "middle", "top"}
    again = M.evaluate_ic1(panel, start=START, evaluated_at=LATE)
    assert again["test"] == t


def test_ic1_null_p_detects_a_planted_effect() -> None:
    rng = np.random.default_rng(11)
    flag = rng.random(250) < 0.2
    hit = np.where(flag, rng.random(250) < 0.6, rng.random(250) < 0.1)
    d = hit[flag].mean() - hit[~flag].mean()
    assert M.ic1_null_p(flag, hit, d) < 0.01
    hit0 = rng.random(250) < 0.15
    p0 = M.ic1_null_p(flag, hit0, hit0[flag].mean() - hit0[~flag].mean())
    assert 0.0 < p0 <= 1.0


# ── read-only loaders (patched readers; no database) ─────────────────────────

def test_load_panel_filters_source_and_receipt(monkeypatch: pytest.MonkeyPatch) -> None:
    from store import observations as obs

    d = date(2027, 3, 1)
    now = datetime(2027, 3, 5, tzinfo=UTC)
    calls: list[str] = []

    def fake_completed(conn, series_id, **kw):
        calls.append(series_id)
        assert kw["as_of_ts"] == now and kw["boundary"] is not None
        return {d: obs.CompletedClose(series_id, d, ((_received(d), 500.0),), "yfinance", False)}

    def fake_vintages(conn, series_id, **kw):
        return [obs.Observation(series_id, d, 17.0, datetime(2027, 3, 1, 22), "CBOE"),
                obs.Observation(series_id, d, 18.0, datetime(2027, 3, 1, 23), "other"),
                obs.Observation(series_id, d, 19.0, datetime(2027, 3, 6, 1), "CBOE")]

    monkeypatch.setattr(obs, "read_completed_closes", fake_completed)
    monkeypatch.setattr(obs, "read_vintages", fake_vintages)
    p = M.load_panel(object(), "ic1", start=date(2027, 3, 2), evaluated_at=now)
    assert sorted(calls) == ["YF:SPY:close", "YF:SPY:high", "YF:SPY:low"]
    assert p.vix[d] == [(datetime(2027, 3, 1, 22, tzinfo=UTC), 17.0)]
    assert p.icorr[d] == [(datetime(2027, 3, 1, 22, tzinfo=UTC), 17.0)]
    assert p.close[d] == [(_received(d), 500.0)]


def test_load_panel_refuses_a_truncated_read(monkeypatch: pytest.MonkeyPatch) -> None:
    from store import observations as obs

    monkeypatch.setattr(obs, "read_completed_closes", lambda *a, **k: {})
    monkeypatch.setattr(obs, "read_vintages", lambda *a, **k: [None] * M.VINTAGE_LIMIT)
    with pytest.raises(RuntimeError):
        M.load_panel(object(), "vg1", start=date(2027, 3, 2), evaluated_at=datetime(2027, 3, 5, tzinfo=UTC))


def test_gamma_regimes_reads_the_record_as_it_stood(monkeypatch: pytest.MonkeyPatch) -> None:
    from intelligence.regime import market_state_reader as R

    t1, t2, t3 = date(2027, 3, 1), date(2027, 3, 2), date(2027, 3, 3)
    seen: list[tuple[date, datetime]] = []

    def fake(engine, *, on_or_before, known_at):
        seen.append((on_or_before, known_at))
        rec = {t1: R.DecisionRecord(t1, known_at, "r", {"gamma_state": {"status": "ok", "regime": "SHORT_GAMMA"}},
                                    False, None),
               t2: R.DecisionRecord(t1, known_at, "r", {"gamma_state": {"status": "ok", "regime": "LONG_GAMMA"}},
                                    False, None),
               t3: R.DecisionRecord(t3, known_at, "r", {"gamma_state": {"status": "stale", "regime": "NEUTRAL"}},
                                    False, None)}[on_or_before]
        return R.DecisionRead(rec)

    monkeypatch.setattr(R, "read_decision_record", fake)
    got = M.gamma_regimes(object())([t1, t2, t3])
    assert got == {t1: "SHORT_GAMMA", t2: M.UNAVAILABLE, t3: M.UNAVAILABLE}
    assert [k for _, k in seen] == [M.cutoff(t1), M.cutoff(t2), M.cutoff(t3)]
