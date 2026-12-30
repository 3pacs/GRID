"""E2 v3 (proposal): the forward D1 rule and decision-log format (D0 contract §10.9 rule 8).

* **Fixed to the contract.** Every parameter in ``rules.json`` equals the signed text: B 10 000, seed 20261107,
  one-sided 0.9875, 10 bp per side with 25 bp sensitivity, floors 200 / 60, the 10 % limit, the economic
  thresholds, and the stream's ``prereg_sha256`` is revision 10's signed body.
* **Return basis.** Total return from the entry open to the exit close on raw bars; splits and dividends by
  ex-date; the same as rule 5's daily-return chain.
* **Log format.** Clocks, first-id-wins, quarantine, and every field of a read decision.
* **Statistic and bootstrap.** Hand-computed means, the cost cancelling in the statistic, the vectorised bootstrap
  equal to a slow reference, determinism, and the checks.
* **A proposal, not activated.** Own released entry with ``approved_by`` PENDING; e2-v1 and e2-v2 unchanged; no
  ledger writer, no file written, no ``run``.
"""

from __future__ import annotations

import ast
import itertools
import json
import math
import subprocess
import sys
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import numpy as np
import pytest

from analysis import d1_forward_universe as FU
from evals import released
from evals.e2 import manifest as v1_manifest
from evals.e2 import scoring as v1_scoring
from evals.e2v3 import (
    BUILDS_ON_MANIFEST_SHA256,
    RULE_ID,
    STATUS,
    STREAM,
    VERSION,
    manifest,
)
from evals.e2v3 import d1_outcome as O
from evals.e2v3 import d1_rule as R
from evals.e2v3 import d1_stream as T

REPO = Path(__file__).resolve().parents[1]
CONTRACT = REPO / "docs" / "research" / "d0-research-contract-v0.md"
APPLIED = REPO / "docs" / "research" / "d0-contract-revision-10.applied.json"
BP = "a" * 64
D = Decimal

# --------------------------------------------------------------------------------------------- fixtures


def _sessions(start: date, n: int) -> list[date]:
    out, day = [], start
    while len(out) < n:
        if day.weekday() < 5:
            out.append(day)
        day += timedelta(days=1)
    return out


def _rec(acc: str = "0000320193-27-000001", *, horizon: int = 5, day0: date = date(2027, 3, 1), cls: str = T.READ,
         run_at: str | None = None, **call):
    span = _sessions(day0 + timedelta(days=1), horizon)
    if cls == T.READ:
        call = {"side": 1, "strength": "1.5", "quintile": 5, "breakpoints_sha256": BP, "issuer_cik": "0000320193",
                "linked_ciks": ["0000320193"], "sector_etf": "XLK", "median_dollar_volume": "25000000",
                "perma": f"P{call.get('issuer_cik', '0000320193')}", **call}
    return T.record(accession=acc, family="D1-F1", horizon=horizon, day0=day0, entry_date=span[0],
                    exit_date=span[-1], run_at=run_at or T.deadline(day0).isoformat(), cls=cls, **call)


def _dec(**kw) -> T.Decision:
    return T.parse(_rec(**kw))


def _flat(sessions: list[date], open_: str = "100", close: str = "100") -> dict:
    return {s: O.Bar(D(open_), D(close)) for s in sessions}


def _out(d: T.Decision, state: str, stock=None, sector=None, spy=None, cause=None) -> O.Outcome:
    """An outcome computed to the planned exit (every weekday held, as in the fixtures' calendar)."""
    return O.Outcome(d.prediction_id, state, stock, sector, spy, cause, exit_session=d.exit_date)


def _weekdays(start: date, end: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end - start).days + 1)
            if (start + timedelta(days=i)).weekday() < 5]


# ------------------------------------------------------------------------------- fixed to the signed contract


def test_parameters_are_the_contracts():
    text = CONTRACT.read_text(encoding="utf-8")
    assert "B 10 000, seed 20261107" in text and "one-sided 1 − 0.05/4 = 0.9875" in text
    assert "Costs 10 bp per side; 25 bp" in text and "≥ 200 events in the top quintile and ≥ 60 distinct event weeks" in text
    assert "top-quintile mean net excess ≥ 0.5 % at +5 or ≥ 1 % at +20" in text
    spec = R.rule()
    assert spec["bootstrap"]["n_boot"] == 10000 and spec["bootstrap"]["seed"] == 20261107
    assert spec["bootstrap"]["one_sided_level"] == "0.9875" == str(1 - D("0.05") / 4)
    assert spec["bootstrap"]["clusters"] == ["event_week", "issuer_cik"]
    assert (spec["cost_bp_per_side"], spec["sensitivity_cost_bp_per_side"]) == (10, 25)
    assert spec["floors"] == {"top_quintile_events": 200, "top_quintile_event_weeks": 60}
    assert spec["exclusion_limit"] == "0.10" and spec["economic_threshold"] == {"5": "0.005", "20": "0.01"}
    assert spec["top_quintile"] == 5


def test_the_stream_is_registered_on_revision_10s_signed_body():
    stream = R.rules()["streams"][STREAM]
    applied = json.loads(APPLIED.read_text(encoding="utf-8"))
    assert (applied["contract"], applied["revision"]) == ("d0-contract-v0", 10)
    assert stream["prereg_sha256"] == applied["body_sha256"]
    assert stream["format"] == T.FORMAT == "e2-stream-v1" and stream["rule_id"] == RULE_ID
    assert stream["adapter"] is None and stream["horizons"] == list(T.HORIZONS) == [5, 20]
    assert stream["disclosure"] == "sealed_until_look"
    assert T.header(stream["prereg_sha256"], "2027-01-04T01:00:00+00:00") == {
        "kind": "header", "format": "e2-stream-v1", "stream": STREAM, "prereg_sha256": applied["body_sha256"],
        "run_at": "2027-01-04T01:00:00+00:00"}


def test_classes_and_kinds_are_the_producers():
    assert T.CLASSES == FU.CLASSES and T.KINDS == FU.KINDS
    assert (T.READ, T.EXCLUDED, T.NOT_ELIGIBLE) == (FU.READ, FU.EXCLUDED, FU.NOT_ELIGIBLE)


def test_the_rules_file_is_a_pending_proposal():
    rules = R.rules()
    assert rules["version"] == VERSION == "e2-v3" and rules["status"] == STATUS == "PROPOSAL"
    assert rules["approved_by"].startswith("Anik (owner) signed off 2026-12-17 at the reviewed head e453b645")


def test_the_owner_rulings_of_2026_12_17_are_recorded_and_are_not_the_sign_off():
    rules = R.rules()
    rulings = rules["owner_rulings"]
    assert rulings["date"] == "2026-12-17" and "yes all 5" in rulings["by"]
    assert "approved_by stays PENDING" in rulings["what"]  # at adoption; the sign-off came after the last review
    spec = R.rule()
    assert "owner ruling 1" in spec["sessions"] and "owner rulings 1 and 2" in spec["look_membership"]
    assert "owner ruling 3" in spec["outcome_exclusions"]["note"] and "owner ruling 5" in spec["benchmark_bars"]
    assert all("d1.controls.v1" in gap and "owner ruling 4" in gap for gap in spec["known_gaps"].values())


# ------------------------------------------------------------------------------------------- return basis


S5 = _sessions(date(2027, 3, 2), 5)


def test_no_action_is_close_over_open():
    bars = _flat(S5)
    bars[S5[-1]] = O.Bar(None, D("110"))
    bars[S5[0]] = O.Bar(D("100"), D("101"))
    assert O.total_return(bars, S5) == D("0.1")


def test_a_split_inside_the_span_multiplies_the_shares():
    bars = {s: O.Bar(D("100"), D("100")) for s in S5[:2]} | {s: O.Bar(None, D("50")) for s in S5[2:]}
    bars[S5[2]] = O.Bar(None, D("50"), split_factor=D("2"))
    assert O.total_return(bars, S5) == 0


def test_a_split_or_dividend_on_the_entry_session_is_already_in_the_open():
    bars = _flat(S5)
    bars[S5[0]] = O.Bar(D("100"), D("100"), div_cash=D("5"), split_factor=D("2"))
    assert O.total_return(bars, S5) == 0


def test_a_dividend_is_reinvested_at_its_ex_date_close():
    bars = _flat(S5)
    bars[S5[2]] = O.Bar(None, D("98"), div_cash=D("2"))
    for s in S5[3:]:
        bars[s] = O.Bar(None, D("98"))
    # 1 share -> 1 + 2/98 shares at 98: value 100, then flat at 98 per share.
    assert abs(O.total_return(bars, S5)) < D("1e-30")
    bars[S5[-1]] = O.Bar(None, D("99"))
    assert abs(O.total_return(bars, S5) - (O.CTX.divide(D(100) * 99, D(98) * 100) - 1)) < D("1e-28")


def test_a_dividend_on_the_exit_session_counts():
    bars = _flat(S5)
    bars[S5[-1]] = O.Bar(None, D("100"), div_cash=D("1"))
    assert O.total_return(bars, S5) == D("0.01")


def test_the_return_equals_rule_5s_daily_return_chain():
    rng = np.random.default_rng(7)
    bars = {S5[0]: O.Bar(D("40.10"), D("40.50"))}
    prev = D("40.50")
    for s in S5[1:]:
        close = D(str(round(float(prev) * (1 + rng.normal(0, 0.02)), 2)))
        split = D("3") if s == S5[2] else D("1")
        close = close / split if split != 1 else close
        div = D("0.37") if s == S5[3] else D("0")
        bars[s] = O.Bar(None, close, div, split)
        prev = close
    chain = O.CTX.divide(bars[S5[0]].close, bars[S5[0]].open_price)
    for a, b in itertools.pairwise(S5):
        chain *= (bars[b].close + bars[b].div_cash) / (bars[a].close / bars[b].split_factor)
    assert abs(O.total_return(bars, S5) - (chain - 1)) < D("1e-25")


def test_a_missing_bar_is_unavailable_and_bad_bars_are_refused():
    d = _dec()
    span = _sessions(d.entry_date, 5)
    full = _flat(span)
    gap = dict(full)
    del gap[span[3]]
    held = [d.day0, *span]
    out = O.outcome(d, held, full, full, gap)  # a missing SPY bar, as written (owner ruling 5)
    assert (out.state, out.cause, out.stock, out.exit_session) == (O.UNAVAILABLE, O.MISSING_BAR, None, span[-1])
    out = O.outcome(d, held, full, gap, full)  # and a sector-ETF bar
    assert (out.cause, out.exit_session) == (O.MISSING_BAR, span[-1])
    for cause in O.STOP_CAUSES:
        out = O.outcome(d, held, full, full, full, stopped=cause)
        assert (out.state, out.cause, out.exit_session) == (O.UNAVAILABLE, cause, span[-1])
    with pytest.raises(ValueError):
        O.outcome(d, held, full, full, full, stopped="bankrupt")
    for bad in (O.Bar(D(0), D(1)), O.Bar(D(1), D(-1)), O.Bar(D(1), D(1), split_factor=D(0)),
                O.Bar(D(1), D(1), div_cash=D(-1)), O.Bar(None, D(1)), O.Bar(D("NaN"), D(1))):
        with pytest.raises(O.BarError):
            O.total_return({**full, span[0]: bad}, span)


def test_the_span_is_the_first_h_held_sessions_after_day_0():
    d = _dec()
    span = _sessions(d.entry_date, 5)
    full = _flat(span + [span[-1] + timedelta(days=7)])
    for wrong in ([d.day0, *span[:4]], [d.day0] + [span[0]] * 5, [d.day0, *reversed(span)]):
        with pytest.raises(ValueError):
            O.outcome(d, wrong, full, full, full)
        with pytest.raises(ValueError, match="ascending|not complete"):
            O.held_span(d.day0, 5, wrong)
    # a calendar that starts after day 0 (or skips it) would shift every exit: refused (day 0 is a session, §5.1)
    for late_start in (span + [span[-1] + timedelta(days=7)], [d.day0 - timedelta(days=3), *span]):
        with pytest.raises(ValueError, match="day 0"):
            O.held_span(d.day0, 5, late_start)
    span = [d.day0, *span]
    with pytest.raises(ValueError):
        O.outcome(_dec(cls=T.EXCLUDED, exclusion_kind="late"), span, full, full, full)
    out = O.outcome(d, span, full, _flat(span, close="101"), _flat(span, close="99"))
    assert (out.state, out.stock, out.sector_etf, out.spy) == (O.RESOLVED, 0, D("0.01"), D("-0.01"))
    assert out.exit_session == d.exit_date == span[-1]
    span = span[1:]
    # sessions on or before day 0, and after day +h, are not in the span
    wide = _weekdays(d.day0 - timedelta(days=10), d.exit_date + timedelta(days=10))
    assert O.held_span(d.day0, 5, wide) == span
    assert O.outcome(d, wide, full, full, full).exit_session == d.exit_date


def test_day_h_is_the_h_th_session_actually_held():
    """Owner ruling 1 (2026-12-17): count sessions that happened, never calendar slots."""
    d = _dec()  # day 0 Monday 2027-03-01; planned span Tue 03-02 .. Mon 03-08
    closed = date(2027, 3, 4)
    held = [day for day in _weekdays(d.day0, date(2027, 3, 12)) if day != closed]
    assert O.held_span(d.day0, 5, held) == [date(2027, 3, 2), date(2027, 3, 3), date(2027, 3, 5), date(2027, 3, 8),
                                            date(2027, 3, 9)]
    stock = _flat(_weekdays(d.day0, date(2027, 3, 12)))
    stock[closed] = O.Bar(D(100), D(100), div_cash=D(50))  # a bar in a slot not held is never read
    stock[date(2027, 3, 8)] = O.Bar(D(100), D(105))
    stock[date(2027, 3, 9)] = O.Bar(D(100), D(110))
    out = O.outcome(d, held, stock, stock, _flat(held))
    assert (out.state, out.exit_session, out.stock, out.spy) == (O.RESOLVED, date(2027, 3, 9), D("0.1"), 0)
    assert d.exit_date == date(2027, 3, 8)  # the logged plan is unchanged
    # a closure on the planned entry moves the entry too
    no_entry = [day for day in held if day != date(2027, 3, 2)]
    stock[date(2027, 3, 3)] = O.Bar(D(50), D(100))
    assert O.held_span(d.day0, 5, no_entry)[0] == date(2027, 3, 3)
    late = O.outcome(d, no_entry, stock, stock, stock)  # 03-03 open 50 to 03-10 close 100
    assert (late.exit_session, late.stock) == (date(2027, 3, 10), D(1))


def test_a_closure_moves_every_class_into_the_same_later_look():
    """Owner rulings 1 and 2: an input-excluded event enters the look its outcome would have been read in."""
    r = _dec(acc="0000000001-27-000001", issuer_cik="0000000001", linked_ciks=["0000000001"])
    x = _dec(acc="0000000002-27-000002", cls=T.EXCLUDED, exclusion_kind="late")
    held = [day for day in _weekdays(MON, date(2027, 3, 12)) if day != date(2027, 3, 4)]
    planned, moved = r.exit_date, date(2027, 3, 9)
    assert planned == x.exit_date == date(2027, 3, 8)
    assert R.look_events([r, x], "D1-F1", 5, planned, held) == []
    assert R.look_events([r, x], "D1-F1", 5, moved, held) == [r, x]
    outcomes = {r.prediction_id: O.outcome(r, held, *[_flat(held)] * 3)}
    out = R.cell([r, x], outcomes, matured_through=moved, held=held)
    assert (out["counts"]["read"], out["counts"]["input_excluded"], out["counts"]["exit_moved_from_plan"]) == (1, 1, 2)
    with pytest.raises(ValueError, match="not in this look"):
        R.cell([r, x], outcomes, matured_through=planned, held=held)
    with pytest.raises(ValueError, match="held exit"):  # an outcome computed over the plan, not the held sessions
        R.cell([r, x], {r.prediction_id: _out(r, O.RESOLVED, D(0), D(0), D(0))}, matured_through=moved, held=held)
    with pytest.raises(ValueError, match="actually held"):
        R.cell([r, x], outcomes, matured_through=date(2027, 3, 4), held=held)
    with pytest.raises(ValueError, match="day 0 is not a held session"):  # a calendar that starts late
        R.cell([r, x], outcomes, matured_through=moved, held=held[1:])
    with pytest.raises(ValueError, match="day 0 is not a held session"):
        R.look_events([r, x], "D1-F1", 5, moved, held[1:])
    assert R.look_events([r, x], "D1-F1", 5, date(2027, 2, 26), [date(2027, 2, 26), *held]) == []  # day 0 later
    with pytest.raises(ValueError, match="ascending"):
        R.look_events([r, x], "D1-F1", 5, moved, list(reversed(held)))
    plain = R.cell([r, x], {r.prediction_id: _out(r, O.RESOLVED, D(0), D(0), D(0))}, matured_through=planned,
                   held=_weekdays(MON, planned))
    assert plain["counts"]["exit_moved_from_plan"] == 0


# ------------------------------------------------------------------------------------------- log format


def test_a_read_decision_round_trips():
    d = _dec()
    assert (d.prediction_id, d.family, d.horizon, d.cls, d.side, d.quintile) == (
        f"{STREAM}:0000320193-27-000001:+5", "D1-F1", 5, T.READ, 1, 5)
    assert d.decided_at == datetime(2027, 3, 2, 1, 0, tzinfo=UTC)  # 20:00 EST
    assert (d.strength, d.median_dollar_volume, d.issuer_cik, d.sector_etf) == (
        D("1.5"), D("25000000"), "0000320193", "XLK")
    summer = _dec(day0=date(2027, 7, 1))
    assert summer.decided_at == datetime(2027, 7, 2, 0, 0, tzinfo=UTC)  # 20:00 EDT


@pytest.mark.parametrize("edit", [
    lambda r: r.update(rule_id="e2.direction.v1"),
    lambda r: r["call"].update(kind="direction"),
    lambda r: r["target"].update(instrument_class="us_equity_large_cap"),
    lambda r: r.update(family="D1-F3"),
    lambda r: r["horizon"].update(sessions=10, label="+10"),
    lambda r: r["horizon"].update(label="+20"),
    lambda r: r.update(prediction_id="d1_forward_v1:other"),
    lambda r: r["horizon"].update(entry_date=r["horizon"]["day0"]),
    lambda r: r["horizon"].update(exit_date="2027-03-01"),
    lambda r: r["horizon"].update(decided_at="2027-03-01T20:00:00+00:00"),
    lambda r: r["horizon"].update(decided_at="2027-03-01T20:00:00"),
    lambda r: r.update(run_at="2027-03-02 01:00"),
    lambda r: r["call"].update({"class": "MAYBE"}),
    lambda r: r["call"].update(side=0),
    lambda r: r["call"].update(side=True),
    lambda r: r["call"].update(quintile=6),
    lambda r: r["call"].update(quintile=True),
    lambda r: r["call"].update(strength="0"),
    lambda r: r["call"].update(strength=1.5),
    lambda r: r["call"].update(strength="Infinity"),
    lambda r: r["call"].update(issuer_cik="0000000001"),
    lambda r: r["call"].update(linked_ciks=[]),
    lambda r: r["call"].update(linked_ciks=["320193"], issuer_cik="320193"),
    lambda r: r["call"].update(breakpoints_sha256="A" * 64),
    lambda r: r["call"].update(sector_etf=""),
    lambda r: r.update(sector="XLF"),
    lambda r: r["target"].update(instrument=None),
    lambda r: r["call"].update(median_dollar_volume="-1"),
    lambda r: r["call"].update(accession="0000320193-27-1"),
])
def test_a_malformed_record_is_refused(edit):
    rec = _rec()
    edit(rec)
    with pytest.raises(T.RecordError):
        T.parse(rec)


def test_other_classes_carry_only_their_kind():
    ex = _dec(cls=T.EXCLUDED, exclusion_kind="sic")
    assert (ex.cls, ex.exclusion_kind, ex.side, ex.quintile) == (T.EXCLUDED, "sic", None, None)
    with pytest.raises(T.RecordError):
        _dec(cls=T.EXCLUDED, exclusion_kind="other")
    ne = _dec(cls=T.NOT_ELIGIBLE)
    assert (ne.cls, ne.exclusion_kind, ne.side) == (T.NOT_ELIGIBLE, None, None)


def test_the_reader_keeps_the_first_id_and_refuses_bad_clocks():
    day0 = date(2027, 3, 1)
    d = T.deadline(day0)
    first = _rec(run_at=(d + timedelta(minutes=1)).isoformat())
    bad_first = _rec("0000320193-27-000002")
    bad_first["call"]["side"] = 0
    records = [
        T.header("x" * 64, d.isoformat()),
        first,
        _rec(run_at=(d + timedelta(minutes=2)).isoformat(), side=-1),  # same id: ignored
        bad_first,  # malformed: quarantined, its id consumed
        _rec("0000320193-27-000002"),  # a later valid record cannot replace it
        _rec("0000320193-27-000003", run_at=(d - timedelta(seconds=1)).isoformat()),  # before D
        _rec("0000320193-27-000004", run_at=T.entry_open(date(2027, 3, 2)).isoformat()),  # at the entry
        _rec("0000320193-27-000005", run_at=(T.entry_open(date(2027, 3, 2)) - timedelta(seconds=1)).isoformat()),
        {"kind": "prediction", "prediction_id": 7},  # unreadable id: quarantined
    ]
    got = T.read(records)
    assert [x.accession for x in got.decisions] == ["0000320193-27-000001", "0000320193-27-000005"]
    assert got.decisions[0].side == 1
    assert got.activity() == {"records": 9, "decisions": 2, "quarantined_records": 2, "duplicate_ids_ignored": 2,
                              "logged_before_deadline_refused": 1, "logged_at_or_after_entry_refused": 1}
    assert [q["line_index"] for q in got.quarantined] == [3, 8]


def test_a_writer_record_is_canonical_json():
    rec = _rec()
    assert json.loads(json.dumps(rec, sort_keys=True, allow_nan=False)) == rec
    assert rec["call"]["accession"] == "0000320193-27-000001" and "perma" not in rec["call"]


# --------------------------------------------------------------------------------- statistic and bootstrap


def _cell(spec: list[tuple], horizon: int = 5) -> tuple[list[T.Decision], dict]:
    """spec rows: (accession number, day0, cik, quintile, side, stock, sector, spy)."""
    decisions, outcomes = [], {}
    for n, day0, cik, q, side, stock, sector, spy in spec:
        d = _dec(acc=f"{cik}-27-{n:06d}", horizon=horizon, day0=day0, quintile=q, side=side, issuer_cik=cik,
                 linked_ciks=[cik])
        decisions.append(d)
        outcomes[d.prediction_id] = _out(d, O.RESOLVED, D(stock), D(sector), D(spy))
    return decisions, outcomes


MON = date(2027, 3, 1)


def _look(decisions, outcomes):
    """A cell's look matured through its last exit session, every weekday held."""
    cut = max(d.exit_date for d in decisions)
    return R.cell(decisions, outcomes, matured_through=cut, held=_weekdays(min(d.day0 for d in decisions), cut))


def test_means_statistic_and_costs_by_hand():
    decisions, outcomes = _cell([
        (1, MON, "0000000001", 5, 1, "0.05", "0.01", "0.02"),
        (2, MON + timedelta(days=7), "0000000002", 5, -1, "-0.03", "0.00", "0.02"),
        (3, MON, "0000000003", 1, 1, "0.00", "0.01", "0.00"),
        (4, MON + timedelta(days=14), "0000000001", 3, -1, "0.02", "0.00", "0.00"),
    ])
    out = _look(decisions, outcomes)
    nets = [0.04 - 0.002, 0.03 - 0.002, -0.01 - 0.002, -0.02 - 0.002]
    main = out["net_excess_vs_sector_etf"]
    assert main["top_quintile_mean"] == pytest.approx((nets[0] + nets[1]) / 2)
    assert main["declare_all_mean"] == pytest.approx(sum(nets) / 4)
    assert main["statistic"] == pytest.approx((nets[0] + nets[1]) / 2 - sum(nets) / 4)
    stress = out["sensitivity_cost"]
    assert stress["statistic"] == pytest.approx(main["statistic"])  # the cost cancels in the statistic
    assert stress["top_quintile_mean"] == pytest.approx(main["top_quintile_mean"] - 0.003)
    spy = out["net_excess_vs_spy"]
    assert spy["top_quintile_mean"] == pytest.approx((0.03 + 0.05) / 2 - 0.002)  # not the sector's 0.033
    c = out["counts"]
    assert (c["read"], c["resolved"], c["top_quintile_resolved"], c["top_quintile_event_weeks"], c["event_weeks"],
            c["issuers"]) == (4, 4, 2, 2, 3, 3)
    assert out["capacity_usd"] == pytest.approx(250000.0)
    assert out["checks"]["economic_threshold_met"] is True  # 0.033 >= 0.005
    assert out["checks"]["top_quintile_events_floor"] is False and out["verdict"] is None
    R.as_json(out)  # finite, canonical


def test_exclusions_are_counted_and_limited():
    decisions, outcomes = _cell([(i, MON, f"{i:010d}", 5 if i % 5 == 0 else 2, 1, "0.01", "0", "0")
                                 for i in range(1, 19)])
    lost = _dec(acc="0000000099-27-000099", issuer_cik="0000000099", linked_ciks=["0000000099"])
    gone = _dec(acc="0000000098-27-000098", issuer_cik="0000000098", linked_ciks=["0000000098"])
    outcomes[lost.prediction_id] = _out(lost, O.UNAVAILABLE, cause=O.MISSING_BAR)
    outcomes[gone.prediction_id] = _out(gone, O.UNAVAILABLE, cause="delisted")
    others = [_dec(acc=f"0000000077-27-{i:06d}", cls=T.EXCLUDED, exclusion_kind=k) for i, k in
              enumerate(("late", "late", "sic"))]
    others += [_dec(acc="0000000066-27-000001", cls=T.NOT_ELIGIBLE),
               _dec(acc="0000000066-27-000002", cls=T.OUTSIDE_BELOW_FLOOR),
               _dec(acc="0000000066-27-000003", cls=T.OUTSIDE_NOT_LISTED)]
    out = _look(decisions + [lost, gone] + others, outcomes)
    c = out["counts"]
    assert (c["read"], c["input_excluded"], c["eligible"], c["resolved"]) == (20, 3, 23, 18)
    assert c["input_excluded_by_kind"] == {"late": 2, "sic": 1}
    assert c["outcome_unavailable_by_cause"] == {"delisted": 1, "missing_bar": 1}
    assert (c["not_eligible_zero_move"], c["outside_below_floor"], c["outside_not_listed"]) == (1, 1, 1)
    assert out["checks"]["input_exclusions_within_limit"] is False  # 3 > 2.3
    assert out["checks"]["outcome_exclusions_within_limit"] is True  # 2 <= 2.0
    # The input limit is 10 % of eligible (read + input-excluded), not of read: 2 of 21 is within, 2 of 19 read is not.
    kept = decisions[:17] + [lost, gone]
    two = _look(kept + others[:2] + others[3:], {d.prediction_id: outcomes[d.prediction_id] for d in kept})
    assert (two["counts"]["read"], two["counts"]["eligible"]) == (19, 21)
    assert two["checks"]["input_exclusions_within_limit"] is True
    outcomes[decisions[0].prediction_id] = _out(decisions[0], O.UNAVAILABLE, cause="unknown")
    assert _look(decisions + [lost, gone] + others, outcomes)["checks"]["outcome_exclusions_within_limit"] is False


def test_a_cell_refuses_mixed_cells_pending_and_foreign_outcomes():
    decisions, outcomes = _cell([(1, MON, "0000000001", 5, 1, "0.01", "0", "0")])
    with pytest.raises(ValueError, match="one cell"):
        _look(decisions + [_dec(acc="0000000002-27-000002", horizon=20)], outcomes)
    with pytest.raises(ValueError, match="pending"):
        _look(decisions, {})
    with pytest.raises(ValueError, match="names no read decision"):
        _look(decisions, {**outcomes, "x": outcomes[decisions[0].prediction_id]})
    with pytest.raises(ValueError, match="twice"):
        _look(decisions * 2, outcomes)
    bad = {decisions[0].prediction_id: _out(decisions[0], "PENDING")}
    with pytest.raises(ValueError, match="state"):
        _look(decisions, bad)


def _reference(x, top, weeks, issuers, W, I, B, seed, level):
    """The bootstrap written as plain loops, from rules.json's words."""
    stats = []
    for b in range(B):
        draws = [int(v) for v in v1_scoring.splitmix64(seed, W + I, offset=b * (W + I))]
        cw = [0] * W
        ci = [0] * I
        for v in draws[:W]:
            cw[v % W] += 1
        for v in draws[W:]:
            ci[v % I] += 1
        w = [cw[weeks[j]] * ci[issuers[j]] for j in range(len(x))]
        wt = sum(wj for wj, t in zip(w, top) if t)
        if wt == 0:
            stats.append(-math.inf)
            continue
        stats.append(sum(wj * xj for wj, xj, t in zip(w, x, top) if t) / wt
                     - sum(wj * xj for wj, xj in zip(w, x)) / sum(w))
    stats.sort()
    return stats[math.floor((1 - level) * (B - 1))], sum(1 for s in stats if s == -math.inf)


def test_the_bootstrap_equals_the_reference_and_is_deterministic(monkeypatch):
    rng = np.random.default_rng(11)
    n, W, I = 40, 7, 9
    x = list(rng.normal(0, 0.03, n))
    top = [bool(v) for v in rng.integers(0, 5, n) == 0]
    top[0] = True
    weeks, issuers = list(rng.integers(0, W, n)), list(rng.integers(0, I, n))
    weeks[:W], issuers[:I] = range(W), range(I)
    for B in (1, 37, 400):
        monkeypatch.setattr(R, "CHUNK_CELLS", 3 * n)  # several chunks: the draws must not depend on chunking
        got = R.bootstrap_lower_bound(x, top, weeks, issuers, n_weeks=W, n_issuers=I, n_boot=B, seed=20261107,
                                      level=D("0.9875"))
        lb, undefined = _reference(x, top, weeks, issuers, W, I, B, 20261107, 0.9875)
        assert got["undefined_replicates"] == undefined
        assert (got["lower_bound"] is None) == (lb == -math.inf)
        if got["lower_bound"] is not None:
            assert got["lower_bound"] == pytest.approx(lb, abs=1e-15)
    a = R.bootstrap_lower_bound(x, top, weeks, issuers, n_weeks=W, n_issuers=I, n_boot=500, seed=20261107,
                                level=D("0.9875"))
    b = R.bootstrap_lower_bound(x, top, weeks, issuers, n_weeks=W, n_issuers=I, n_boot=500, seed=20261108,
                                level=D("0.9875"))
    assert a == R.bootstrap_lower_bound(x, top, weeks, issuers, n_weeks=W, n_issuers=I, n_boot=500,
                                        seed=20261107, level=D("0.9875"))
    assert a["lower_bound"] != b["lower_bound"]


def test_a_replicate_with_no_top_weight_sorts_lowest():
    # One top event, alone in its week and with its own issuer, among many weeks: most replicates miss it.
    x = [1.0] + [0.0] * 20
    top = [True] + [False] * 20
    weeks = [0] + [1 + i % 10 for i in range(20)]
    issuers = [0] + [1 + i for i in range(20)]
    out = R.bootstrap_lower_bound(x, top, weeks, issuers, n_weeks=11, n_issuers=21, n_boot=200, seed=20261107,
                                  level=D("0.9875"))
    assert out["lower_bound"] is None and out["undefined_replicates"] > 2


def test_the_cell_bootstrap_uses_the_rules_seed_and_b(monkeypatch):
    seen = {}
    real = R.bootstrap_lower_bound

    def spy(*a, **kw):
        seen.update(kw)
        return real(*a, **{**kw, "n_boot": 50})

    monkeypatch.setattr(R, "bootstrap_lower_bound", spy)
    decisions, outcomes = _cell([(i, MON + timedelta(days=7 * (i % 3)), f"{i % 4 + 1:010d}", 5 if i % 2 else 1, 1,
                                  "0.01" if i % 2 else "0", "0", "0") for i in range(1, 9)])
    out = _look(decisions, outcomes)
    assert (seen["n_boot"], seen["seed"], seen["level"], seen["n_weeks"], seen["n_issuers"]) == (
        10000, 20261107, D("0.9875"), 3, 4)
    assert out["bootstrap"]["n_boot"] == 10000 and out["bootstrap"]["seed"] == 20261107


def test_a_clear_effect_passes_the_statistical_check_and_noise_alone_does_not():
    rows = []
    rng = np.random.default_rng(3)
    for i in range(400):
        q = 5 if i % 5 == 0 else 1 + i % 4
        x = (0.02 if q == 5 else 0.0) + rng.normal(0, 0.002)
        rows.append((i, MON + timedelta(days=7 * (i % 80)), f"{i % 150 + 1:010d}", q, 1, f"{x:.6f}", "0", "0"))
    decisions, outcomes = _cell(rows)
    out = _look(decisions, outcomes)
    assert out["counts"]["top_quintile_resolved"] == 80 and out["bootstrap"]["undefined_replicates"] == 0
    assert out["checks"]["statistic_above_zero_with_bound_above_zero"] is True
    assert 0 < out["bootstrap"]["lower_bound"] < out["net_excess_vs_sector_etf"]["statistic"]
    flat = [(i, d, c, q, s, "0.01", "0", "0") for i, d, c, q, s, *_ in rows]
    decisions, outcomes = _cell(flat)
    out = _look(decisions, outcomes)
    assert out["net_excess_vs_sector_etf"]["statistic"] == pytest.approx(0, abs=1e-15)
    assert out["checks"]["statistic_above_zero_with_bound_above_zero"] is False


def test_floors_count_top_quintile_events_and_their_weeks():
    rows = [(i, MON + timedelta(days=7 * (i % 60)), f"{i % 50 + 1:010d}", 5, 1, "0.01", "0", "0")
            for i in range(200)]
    decisions, outcomes = _cell(rows)
    checks = _look(decisions, outcomes)["checks"]
    assert checks["top_quintile_events_floor"] and checks["top_quintile_event_weeks_floor"]
    decisions, outcomes = _cell(rows[:199])
    assert _look(decisions, outcomes)["checks"]["top_quintile_events_floor"] is False
    friday = [(i, MON + timedelta(days=7 * (i % 59) + (4 if i % 2 else 0)), f"{i % 50 + 1:010d}", 5, 1, "0.01", "0",
               "0") for i in range(200)]
    decisions, outcomes = _cell(friday)  # a Friday day 0 is in its Monday's week: 59 weeks
    assert _look(decisions, outcomes)["counts"]["top_quintile_event_weeks"] == 59
    # Weeks with only lower-quintile events do not count toward the 60.
    mixed = rows[:200] + [(1000 + i, MON + timedelta(days=7 * (60 + i)), "0000000999", 1, 1, "0", "0", "0")
                          for i in range(5)]
    narrow = [(i, MON + timedelta(days=7 * (i % 58)), c, q, s, a, b, e) for i, _, c, q, s, a, b, e in rows]
    decisions, outcomes = _cell(narrow + mixed[200:])
    out = _look(decisions, outcomes)
    assert (out["counts"]["event_weeks"], out["counts"]["top_quintile_event_weeks"]) == (63, 58)
    assert out["checks"]["top_quintile_event_weeks_floor"] is False


def test_event_week_is_monday_to_sunday():
    assert R.event_week(date(2027, 3, 1)) == R.event_week(date(2027, 3, 7)) == date(2027, 3, 1)
    assert R.event_week(date(2027, 3, 8)) == date(2027, 3, 8)


def test_the_economic_threshold_is_per_horizon():
    decisions, outcomes = _cell([(1, MON, "0000000001", 5, 1, "0.008", "0", "0")], horizon=20)
    out = _look(decisions, outcomes)
    assert out["economic_threshold"] == "0.01" and out["checks"]["economic_threshold_met"] is False
    decisions, outcomes = _cell([(1, MON, "0000000001", 5, 1, "0.008", "0", "0")], horizon=5)
    assert _look(decisions, outcomes)["checks"]["economic_threshold_met"] is True
    decisions, outcomes = _cell([(1, MON, "0000000001", 5, 1, "0.007", "0", "0")], horizon=5)
    out = _look(decisions, outcomes)  # net exactly 0.005: the threshold is "at least"
    assert out["checks"]["economic_threshold_met"] is True
    decisions, outcomes = _cell([(1, MON, "0000000001", 5, 1, "0.0069999", "0", "0")], horizon=5)
    assert _look(decisions, outcomes)["checks"]["economic_threshold_met"] is False


def test_a_positive_statistic_with_a_bound_at_or_below_zero_does_not_pass():
    rng = np.random.default_rng(5)
    rows = [(i, MON + timedelta(days=7 * (i % 12)), f"{i % 9 + 1:010d}", 5 if i % 5 == 0 else 2, 1,
             f"{rng.normal(0.004 if i % 5 == 0 else 0, 0.05):.6f}", "0", "0") for i in range(120)]
    decisions, outcomes = _cell(rows)
    out = _look(decisions, outcomes)
    assert out["net_excess_vs_sector_etf"]["statistic"] > 0
    assert out["bootstrap"]["lower_bound"] is not None and out["bootstrap"]["lower_bound"] <= 0
    assert out["checks"]["statistic_above_zero_with_bound_above_zero"] is False


def test_the_entry_cutoff_is_the_0930_opening_auction():
    assert T.entry_open(date(2027, 3, 2)) == datetime(2027, 3, 2, 14, 30, tzinfo=UTC)
    assert T.entry_open(date(2027, 7, 2)) == datetime(2027, 7, 2, 13, 30, tzinfo=UTC)


def test_a_look_reads_every_class_by_one_maturity_clock():
    early = [_dec(acc="0000000001-27-000001", issuer_cik="0000000001", linked_ciks=["0000000001"]),
             _dec(acc="0000000002-27-000002", cls=T.EXCLUDED, exclusion_kind="late")]
    late = [_dec(acc="0000000003-27-000003", day0=MON + timedelta(days=7), issuer_cik="0000000003",
                 linked_ciks=["0000000003"]),
            _dec(acc="0000000004-27-000004", day0=MON + timedelta(days=7), cls=T.EXCLUDED, exclusion_kind="sic"),
            _dec(acc="0000000005-27-000005", horizon=20, day0=MON - timedelta(days=42))]  # exits before the cut
    cut = early[0].exit_date
    assert late[2].exit_date <= cut
    held = _weekdays(MON - timedelta(days=60), cut + timedelta(days=30))
    picked = R.look_events(early + late, "D1-F1", 5, cut, held)
    assert picked == early  # the excluded event enters with the read one; later exits and the +20 cell do not
    span = _sessions(early[0].entry_date, 5)
    resolved = {early[0].prediction_id: O.outcome(early[0], [MON, *span], *[_flat(span)] * 3)}
    out = R.cell(picked, resolved, matured_through=cut, held=held)
    assert (out["counts"]["read"], out["counts"]["input_excluded"], out["matured_through"]) == (1, 1, cut.isoformat())
    with pytest.raises(ValueError, match="not in this look"):
        R.cell(early + late[1:2], resolved, matured_through=cut, held=held)


def test_one_security_carries_one_issuer_in_a_cell():
    decisions, outcomes = _cell([(1, MON, "0000000001", 5, 1, "0.01", "0", "0")])
    other = _dec(acc="0000000002-27-000002", issuer_cik="0000000002", linked_ciks=["0000000001", "0000000002"],
                 perma="P0000000001")
    outcomes[other.prediction_id] = _out(other, O.UNAVAILABLE, cause="unknown")
    with pytest.raises(ValueError, match="two issuers"):
        _look(decisions + [other], outcomes)
    same = _dec(acc="0000000002-27-000003", issuer_cik="0000000001", linked_ciks=["0000000001", "0000000002"],
                perma="P0000000001")
    outcomes = {**{k: v for k, v in outcomes.items() if k != other.prediction_id},
                same.prediction_id: _out(same, O.RESOLVED, D("0.02"), D(0), D(0))}
    assert _look(decisions + [same], outcomes)["counts"]["issuers"] == 1


def test_an_unreadable_stored_bar_is_unavailable_not_a_stopped_look():
    d = _dec()
    span = _sessions(d.entry_date, 5)
    full = _flat(span)
    bad = {**full, span[2]: O.Bar(None, D("-1"))}
    out = O.outcome(d, [d.day0, *span], full, bad, full)
    assert (out.state, out.cause, out.exit_session) == (O.UNAVAILABLE, O.UNREADABLE_BAR, span[-1])
    no_open = {**full, span[0]: O.Bar(None, D("100"))}
    assert O.outcome(d, [d.day0, *span], no_open, full, full).cause == O.UNREADABLE_BAR


def test_the_reversal_mirror_is_reported_and_not_judged():
    decisions, outcomes = _cell([
        (1, MON, "0000000001", 5, 1, "0.05", "0.01", "0"),
        (2, MON, "0000000002", 1, -1, "0.01", "0.00", "0"),
    ])
    out = _look(decisions, outcomes)
    mirror = out["reversal_mirror"]
    assert mirror["judged"] is False
    assert mirror["top_quintile_mean"] == pytest.approx(-0.04 - 0.002)
    assert mirror["declare_all_mean"] == pytest.approx((-0.04 + 0.01) / 2 - 0.002)
    assert mirror["statistic"] == pytest.approx(-out["net_excess_vs_sector_etf"]["statistic"])
    assert "reversal_mirror" not in str(out["checks"])


def test_the_absent_controls_are_named_as_a_known_gap():
    """Owner ruling 4: the placebo and shuffled controls come later, as d1.controls.v1, before W0."""
    decisions, outcomes = _cell([(1, MON, "0000000001", 5, 1, "0.05", "0.01", "0")])
    out = _look(decisions, outcomes)
    assert set(out["known_gaps"]) == {"placebo_60_sessions", "shuffled_relationship"}
    assert out["known_gaps"] == R.rule()["known_gaps"]
    assert not {"placebo", "shuffled"} & {k.split("_")[0] for k in out}


def test_every_outcome_exclusion_cause_counts_toward_the_limit():
    """Owner ruling 3: stopped trading is an outcome exclusion (rule 8), reported apart by cause."""
    counted = R.rule()["outcome_exclusions"]["causes_counted_toward_limit"]
    assert sorted(counted) == sorted((*O.STOP_CAUSES, O.MISSING_BAR, O.UNREADABLE_BAR))
    rows = [(n, MON, f"{n:010d}", 5, 1, "0.01", "0", "0") for n in range(1, 11)]
    for cause in counted:
        decisions, outcomes = _cell(rows)
        for d in decisions[:2]:
            outcomes[d.prediction_id] = _out(d, O.UNAVAILABLE, cause=cause)
        out = _look(decisions, outcomes)
        assert out["counts"]["outcome_unavailable_by_cause"] == {cause: 2}
        assert out["checks"]["outcome_exclusions_within_limit"] is False  # 2 of 10 read events > 10 %
    decisions, outcomes = _cell(rows)
    outcomes[decisions[0].prediction_id] = _out(decisions[0], O.UNAVAILABLE, cause="bankrupt")
    with pytest.raises(ValueError, match="not one of"):
        _look(decisions, outcomes)


# ------------------------------------------------------------------------------ a proposal, not activated


def test_e2v3_is_its_own_released_pending_version():
    info = manifest.verify()
    assert info["version"] == VERSION
    entry = released.latest_entry("e2", path="evals/e2v3")
    assert entry["version"] == VERSION and entry["manifest_sha256"] == info["manifest_sha256"]
    assert entry["approved_by"].startswith("Anik (owner) signed off 2026-12-17") and "e453b645" in entry["approved_by"]
    assert released.latest_entry("e2", path="evals/e2")["version"] == "e2-v1"
    assert released.latest_entry("e2", path="evals/e2v2")["version"] == "e2-v2"


def test_live_e2_v1_is_unchanged_and_the_timer_runs_it():
    assert v1_manifest.verify()["manifest_sha256"] == BUILDS_ON_MANIFEST_SHA256
    assert manifest.verify_builds_on()["manifest_sha256"] == BUILDS_ON_MANIFEST_SHA256
    unit = (REPO / "deploy" / "systemd" / "grid-e2-scoreboard.service.template").read_text(encoding="utf-8")
    assert "-m evals.e2 run" in unit and "e2v3" not in unit


def test_e2v3_has_no_ledger_writer_writes_nothing_and_imports_no_moving_code():
    forbidden = {"evals.e2.chain", "evals.e2.board", "evals.e2.witness", "evals.e2.records", "evals.e2.adapters"}
    for path in manifest.PACKAGE.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            mods: set[str] = set()
            if isinstance(node, ast.ImportFrom):
                mods = {node.module or ""} | {f"{node.module}.{a.name}" for a in node.names}
            elif isinstance(node, ast.Import):
                mods = {a.name for a in node.names}
            assert not {m for m in mods if m.startswith(tuple(forbidden))}, f"{path.name}: {sorted(mods)}"
            assert not {m for m in mods if m.split(".")[0] in ("analysis", "ingestion", "store", "sqlalchemy")}, (
                f"{path.name} imports code outside the frozen package: {sorted(mods)}")
            if isinstance(node, ast.Call) and getattr(node.func, "attr", None) in ("write_text", "write_bytes", "open"):
                raise AssertionError(f"{path.name} writes or opens a file")
            if isinstance(node, ast.Name) and node.id == "open":
                raise AssertionError(f"{path.name} opens a file")
    main = (manifest.PACKAGE / "__main__.py").read_text(encoding="utf-8")
    assert "def run" not in main and '"run"' not in main


def test_verify_command_reports_the_pending_proposal():
    proc = subprocess.run([sys.executable, "-m", "evals.e2v3", "verify"], cwd=REPO, capture_output=True, text=True,
                          check=False)
    assert proc.returncode == 0, proc.stderr
    out = json.loads(proc.stdout)
    assert (out["version"], out["status"]) == ("e2-v3", "PROPOSAL")
    assert out["approved_by"].startswith("Anik (owner) signed off 2026-12-17 at the reviewed head e453b645")
