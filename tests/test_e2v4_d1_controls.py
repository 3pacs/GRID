"""E2 v4 (proposal): ``d1.controls.v1`` and the reader of the forward D1 log (GRID #1131; D0 contract §5.1, §10.9).

* **Controls.** The placebo shifts held sessions, keeps side, quintile and fund, waits for maturity and never reads a
  parked session. The shuffle deals links only within a day, equals a slow reference and finds a planted link.
* **Reader.** The log's chain, header and clock bound; the window; late events counted; rule 7's capture clock and
  trigger; one cluster per security; and a whole look whose cell part is exactly e2-v3's.
* **A proposal.** Its own released entry, pending; e2-v1 to e2-v3 unchanged; nothing in the package writes.
"""

from __future__ import annotations

import ast
import json
import math
import subprocess
import sys
from collections import defaultdict
from dataclasses import replace
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import numpy as np
import pytest

from analysis import d1_forward_rules as FR
from analysis import d1_ranking as K
from evals import released
from evals.e2 import chain, scoring
from evals.e2v3 import STREAM
from evals.e2v3 import d1_outcome as O
from evals.e2v3 import d1_rule as R
from evals.e2v3 import d1_stream as T
from evals.e2v4 import BUILDS_ON, STATUS, VERSION, manifest
from evals.e2v4 import d1_controls as C
from evals.e2v4 import d1_reader as DR
from evals.e2v4 import source_log as SL

REPO = Path(__file__).resolve().parents[1]
CONTRACT = (REPO / "docs/research/d0-research-contract-v0.md").read_text(encoding="utf-8")
D = Decimal
BPS = ["0.25", "0.5", "1", "2"]
W0 = date(2027, 3, 1)


def weekdays(start: date, n: int) -> list[date]:
    out, day = [], start
    while len(out) < n:
        if day.weekday() < 5:
            out.append(day)
        day += timedelta(days=1)
    return out


HELD = weekdays(date(2026, 11, 2), 600)
AT = {day: i for i, day in enumerate(HELD)}


def receipt(**kw) -> dict:
    return {"schema": DR.WINDOW_SCHEMA, "family": "D1-F1", "w0": W0.isoformat(), "sealed_session": "2027-02-26",
            "breakpoints": BPS, "breakpoints_sha256": DR.breakpoints_sha256(kw.get("family", "D1-F1"), BPS),
            "prereg_sha256": DR.prereg_sha256(), "owner_approval": "yes, open it (test)", **kw}


WINDOW = DR.Window.from_receipt(receipt())
STRENGTH = {1: "0.1", 2: "0.3", 3: "0.7", 4: "1.5", 5: "2.5"}


def rec(n: int, day0: date, *, cik: int | None = None, quintile: int = 5, side: int = 1, horizon: int = 5,
        cls: str = T.READ, **call) -> dict:
    i = AT[day0]
    if cls == T.READ:
        cik10 = f"{cik or n:010d}"
        call = {"side": side, "strength": STRENGTH[quintile], "quintile": quintile,
                "breakpoints_sha256": WINDOW.breakpoints_sha256, "issuer_cik": cik10, "linked_ciks": [cik10],
                "sector_etf": "XLK", "median_dollar_volume": "25000000", "perma": f"P{cik or n}", **call}
    return T.record(accession=f"0000000001-27-{n:06d}", family="D1-F1", horizon=horizon, day0=day0,
                    entry_date=HELD[i + 1], exit_date=HELD[i + horizon], run_at=T.deadline(day0).isoformat(), cls=cls,
                    **call)


def dec(*a, **kw) -> T.Decision:
    return T.parse(rec(*a, **kw))


def out(d: T.Decision, stock: str, etf: str = "0", held=HELD) -> O.Outcome:
    return O.Outcome(d.prediction_id, O.RESOLVED, D(stock), D(etf), D(0), exit_session=O.held_span(d.day0, d.horizon, held)[-1])


# --------------------------------------------------------------------------------------------------- placebo


def test_the_rule_states_the_contracts_controls_and_parameters():
    assert "the same issuers on\n  dates shifted by ±60 sessions; (c) shuffled-relationship control" in CONTRACT
    assert C.SHIFTS == (-60, 60) and C.rule()["judged"] is False
    boot = R.rule()["bootstrap"]
    shuffle = C.rule()["shuffled_relationship"]
    assert (shuffle["n_shuffles"], shuffle["seed"]) == (boot["n_boot"], boot["seed"]) == (10000, 20261107)
    assert C.EARLIEST == date(2026, 1, 1)


@pytest.mark.parametrize("shift", C.SHIFTS)
def test_a_placebo_moves_day_0_by_held_sessions_and_nothing_else(shift):
    d = dec(1, HELD[200], side=-1, quintile=4)
    held = [x for x in HELD if x != HELD[230] and x != HELD[170]]  # an unscheduled closure on each side
    got = C.shifted(d, shift, held)
    assert held.index(got.day0) - held.index(d.day0) == shift
    assert replace(got, day0=d.day0) == d


def test_a_placebo_is_refused_before_the_calendar_or_in_a_parked_year_and_waits_when_not_held():
    d = dec(1, HELD[100])
    assert C.shifted(d, 60, HELD[:160]) is None
    with pytest.raises(ValueError, match="calendar starts after"):
        C.shifted(d, -60, HELD[41:])
    early = weekdays(date(2025, 11, 3), 80)
    with pytest.raises(ValueError, match="parked"):
        C.shifted(replace(d, day0=early[70]), -60, early)
    with pytest.raises(ValueError, match="only a read event"):
        C.shifted(dec(2, HELD[100], cls=T.NOT_ELIGIBLE), 60, HELD)


def test_a_placebo_event_enters_only_when_its_shifted_exit_is_matured():
    d, x = dec(1, HELD[100]), dec(2, HELD[100], cls=T.EXCLUDED, exclusion_kind="late")
    assert C.placebo_events([d, x], 60, matured_through=HELD[164], held=HELD) == ([], 1)
    ready, waiting = C.placebo_events([d, x], 60, matured_through=HELD[165], held=HELD)
    assert [e.day0 for e in ready] == [HELD[160]] and waiting == 0


def test_a_placebo_arm_is_e2v3s_statistic_on_the_shifted_events():
    rows = [(1, 100, 5, 1, "0.05"), (2, 107, 1, -1, "0.02"), (3, 112, 5, 1, "-0.01"), (4, 112, 3, 1, "0.03")]
    events = [dec(n, HELD[i], quintile=q, side=s) for n, i, q, s, _ in rows]
    arm, _ = C.placebo_events(events, 60, matured_through=HELD[300], held=HELD)
    outcomes = {d.prediction_id: out(d, r[4], "0.01") for d, r in zip(arm, rows, strict=True)}
    got = C.placebo(events, outcomes, 60, logged=events, matured_through=HELD[300], held=HELD)
    whole = R.cell(arm, outcomes, matured_through=HELD[300], held=HELD)
    assert got["statistic"] == whole["net_excess_vs_sector_etf"]["statistic"]
    assert got["top_quintile_mean"] == whole["net_excess_vs_sector_etf"]["top_quintile_mean"]
    assert got["declare_all_mean"] == whole["net_excess_vs_sector_etf"]["declare_all_mean"]
    assert got["lower_bound"] == whole["bootstrap"]["lower_bound"]
    assert got["judged"] is False and got["read_events"] == 4 and got["spans_with_another_logged_event"] == 0


def test_a_placebo_counts_exclusions_and_the_same_companys_next_event():
    d = dec(1, HELD[100], cik=7)
    nxt = dec(2, HELD[163], cik=7, quintile=2)  # about a quarter later, inside the +60 span
    other = dec(3, HELD[163], cik=8, quintile=2)
    arm, _ = C.placebo_events([d], 60, matured_through=HELD[300], held=HELD)
    o = O.Outcome(d.prediction_id, O.UNAVAILABLE, cause=O.MISSING_BAR, exit_session=HELD[165])
    got = C.placebo([d], {d.prediction_id: o}, 60, logged=[d, nxt, other], matured_through=HELD[300], held=HELD)
    assert arm[0].day0 == HELD[160] and got["spans_with_another_logged_event"] == 1
    assert got["outcome_unavailable_by_cause"] == {O.MISSING_BAR: 1} and got["statistic"] is None
    apart = C.placebo([d], {d.prediction_id: o}, 60, logged=[d, other], matured_through=HELD[300], held=HELD)
    assert apart["spans_with_another_logged_event"] == 0


def test_a_placebo_refuses_outcomes_of_the_real_dates():
    d = dec(1, HELD[100])
    with pytest.raises(ValueError, match="shifted exit"):
        C.placebo([d], {d.prediction_id: out(d, "0.1")}, 60, logged=[d], matured_through=HELD[300], held=HELD)
    with pytest.raises(ValueError, match="not exactly the arm's events"):
        C.placebo([d], {}, 60, logged=[d], matured_through=HELD[300], held=HELD)


# --------------------------------------------------------------------------------------------------- shuffle


def _random_cell(n: int, per_day: int, linked: bool, seed: int = 3):
    rng = np.random.default_rng(seed)
    events, outcomes = [], {}
    for k in range(n):
        q, side = int(rng.integers(1, 6)), int(rng.choice([-1, 1]))
        d = dec(k + 1, HELD[100 + k // per_day], quintile=q, side=side)
        drift = 0.04 * side * (q == 5) if linked else 0.0
        events.append(d)
        outcomes[d.prediction_id] = out(d, f"{drift + rng.normal(0, 0.02):.6f}", f"{rng.normal(0, 0.01):.6f}")
    return events, outcomes


def test_the_shuffle_equals_a_slow_reference(monkeypatch):
    events, outcomes = _random_cell(23, 4, linked=True)
    spec = C.rule()
    monkeypatch.setattr(C, "rule", lambda: {**spec, "shuffled_relationship": {**spec["shuffled_relationship"],
                                                                              "n_shuffles": 40}})
    monkeypatch.setattr(C, "CHUNK_CELLS", 23 * 7)  # chunks must not change a draw
    got = C.shuffled_relationship(list(reversed(events)), outcomes)
    done = sorted(events, key=lambda d: (d.day0, d.prediction_id))
    draws = scoring.splitmix64(20261107, 40 * 23)
    ex = [float(outcomes[d.prediction_id].stock - outcomes[d.prediction_id].sector_etf) for d in done]

    def stat(links):
        nets = [d.side * ex[j] for d, j in zip(done, links, strict=True)]
        top = [x for d, x in zip(done, nets, strict=True) if d.quintile == 5]
        return sum(top) / len(top) - sum(nets) / len(nets)

    stats = []
    for b in range(40):
        links, by_day = {}, defaultdict(list)
        for i, d in enumerate(done):
            by_day[d.day0].append(i)
        for members in by_day.values():
            dealt = sorted(members, key=lambda i: (int(draws[b * 23 + i]) >> 20, i))
            links.update(zip(members, dealt, strict=True))
        stats.append(stat([links[i] for i in range(23)]))
    observed = stat(range(23))
    assert got["observed_statistic"] == pytest.approx(observed, abs=1e-12)
    assert got["shuffled_mean"] == pytest.approx(math.fsum(stats) / 40, abs=1e-12)
    assert got["share_at_or_above"] == (1 + sum(s >= observed - 1e-12 for s in stats)) / 41


def test_the_shuffle_finds_a_planted_link_and_not_an_absent_one():
    events, outcomes = _random_cell(400, 10, linked=True)
    got = C.shuffled_relationship(events, outcomes)
    assert got["share_at_or_above"] < 0.001 and abs(got["shuffled_mean"]) < got["observed_statistic"] / 4
    assert got["observed_statistic"] == pytest.approx(
        R.cell(events, outcomes, matured_through=HELD[300], held=HELD)["net_excess_vs_sector_etf"]["statistic"])
    events, outcomes = _random_cell(400, 10, linked=False)
    assert 0.01 < C.shuffled_relationship(events, outcomes)["share_at_or_above"] < 0.99


def test_an_event_alone_on_its_day_is_not_shuffled_and_an_empty_top_quintile_has_no_statistic():
    events, outcomes = _random_cell(12, 1, linked=True)
    got = C.shuffled_relationship(events, outcomes)
    assert got["events_alone_on_their_day"] == got["events"] == 12 and got["share_at_or_above"] == 1.0
    assert got["shuffled_mean"] == pytest.approx(got["observed_statistic"])
    assert got["events_on_days_no_shuffle_can_change"] == 12
    # two days of two: on the first both events carry the same return, so only the second can move the statistic
    pair = [dec(n, HELD[100 + n // 3], quintile=q) for n, q in ((1, 5), (2, 1), (3, 5), (4, 1))]
    returns = {d.prediction_id: out(d, r) for d, r in zip(pair, ("0.1", "0.1", "0.2", "0.3"), strict=True)}
    got = C.shuffled_relationship(pair, returns)
    assert (got["events_alone_on_their_day"], got["events_on_days_no_shuffle_can_change"]) == (0, 2)
    d = dec(1, HELD[100], quintile=2)
    got = C.shuffled_relationship([d], {d.prediction_id: out(d, "0.1")})
    assert got["observed_statistic"] is None and got["share_at_or_above"] is None


# --------------------------------------------------------------------------------------------------- the window


def test_the_window_receipt_must_open_a_window():
    assert (WINDOW.family, WINDOW.w0) == ("D1-F1", W0)
    for bad, why in (({"schema": "x"}, "schema"), ({"family": "D1-F3"}, "family"), ({"owner_approval": " "}, "owner"),
                     ({"sealed_session": W0.isoformat()}, "after the sealing"), ({"prereg_sha256": "0" * 64}, "prereg"),
                     ({"breakpoints": ["1", "1", "2", "3"]}, "strictly"), ({"breakpoints": [1, 2, 3, 4]}, "strings"),
                     ({"breakpoints": ["NaN", "1", "2", "3"]}, "finite"), ({"breakpoints": ["1", "2", "3", "x"]}, "decimal"),
                     ({"breakpoints": ["0.2", "0.5", "1", "2"]}, "does not hash")):
        with pytest.raises(ValueError, match=why):
            DR.Window.from_receipt(receipt(**bad))


def test_the_quintile_is_the_rankings():
    rng = np.random.default_rng(1)
    floats = [float(b) for b in BPS]
    for x in [*rng.uniform(0, 3, 200).tolist(), *floats]:
        assert WINDOW.quintile(D(repr(x))) == K.quintile(x, floats)


# --------------------------------------------------------------------------------------------------- the log


def _on_disk(path: Path) -> list[dict]:
    """A receipt per line, each just after its own record's time."""
    return [{"through_sha256": SL.sha256_hex(line), "completed_db": json.loads(line).get("run_at", "2027-01-01T00:00:00+00:00")}
            for line in path.read_bytes().splitlines()[1:]]


def _write(path: Path, records, *, prereg: str | None = None) -> Path:
    previous, lines = None, []
    for r in [T.header(prereg or DR.prereg_sha256(), T.deadline(HELD[90]).isoformat()), *records]:
        line = SL.canonical({**r, "prev_sha256": previous})
        previous = SL.sha256_hex(line)
        lines.append(line)
    path.write_bytes(b"\n".join(lines) + b"\n")
    return path


def test_the_log_is_read_to_the_instant_and_a_broken_or_absent_one_is_refused(tmp_path):
    path = _write(tmp_path / "log.jsonl", [rec(1, HELD[100]), rec(2, HELD[101])])
    log = DR.load(path, T.deadline(HELD[100]), _on_disk(path))
    assert [d.day0 for d in log.decisions] == [HELD[100]] and log.activity["records_after_now"] == 1
    with pytest.raises(SL.ChainError, match="no decision log"):
        DR.load(tmp_path / "none.jsonl", T.deadline(HELD[100]), [])
    with pytest.raises(SL.ChainError, match="prereg"):
        DR.load(_write(tmp_path / "other.jsonl", [], prereg="0" * 64), T.deadline(HELD[100]), [])
    raw = path.read_bytes()
    path.write_bytes(raw.replace(b'"side":1', b'"side":-1', 1))
    with pytest.raises(SL.ChainError):
        DR.load(path, T.deadline(HELD[101]), [])
    path.write_bytes(raw[:-30])  # a torn last line
    with pytest.raises(SL.ChainError):
        DR.load(path, T.deadline(HELD[101]), [])


def test_the_chain_check_agrees_with_e2_v1s(tmp_path):
    """e2-v1's module may not be imported outside its package, so this version has its own copy of the check."""
    records = [rec(1, HELD[100]), rec(2, HELD[101])]
    good = _write(tmp_path / "log.jsonl", records)
    pin = DR.prereg_sha256()
    pairs = SL.verify(good, prereg_sha256=pin)
    assert pairs == chain.verify_source_chain(good, prereg_sha256=pin) and len(pairs) == 3
    grown = tmp_path / "grown.jsonl"
    grown.write_bytes(SL.extend([], [T.header(pin, T.deadline(HELD[90]).isoformat())]))
    for r in records:
        grown.write_bytes(grown.read_bytes() + SL.extend(SL.verify(grown, prereg_sha256=pin), [r]))
    assert grown.read_bytes() == good.read_bytes()
    raw = good.read_bytes()
    lines = raw.splitlines(keepends=True)
    for bad in (lines[0] + lines[2], lines[1] + lines[0], raw.replace(b'"side":1', b'"side": 1', 1),
                lines[0] + b"[]\n", lines[0] + b"{\n", raw.replace(b'"side":1', b'"side":-1', 1), raw + lines[2]):
        good.write_bytes(bad)
        for check, error in ((SL.verify, SL.ChainError), (chain.verify_source_chain, chain.ChainError)):
            with pytest.raises(error):
                check(good, prereg_sha256=pin)
    good.write_bytes(raw[:-1])  # an unfinished last line: the next record would be glued to it
    with pytest.raises(SL.ChainError, match="not finished"):
        SL.verify(good, prereg_sha256=pin)


def test_a_security_whose_cik_changes_stays_one_cluster(tmp_path):
    a, b = rec(1, HELD[100], cik=7), rec(2, HELD[160], cik=9, perma="P7")
    path = _write(tmp_path / "log.jsonl", [a, b])
    log = DR.load(path, T.deadline(HELD[160]), _on_disk(path))
    assert [d.issuer_cik for d in log.decisions] == ["0000000007"] * 2 and log.issuers_rekeyed == 1
    raw = [T.parse(a), T.parse(b)]
    with pytest.raises(ValueError, match="two issuers"):  # what e2-v3 would do with the log as written
        R.cell(raw, {d.prediction_id: out(d, "0") for d in raw}, matured_through=HELD[300], held=HELD)


# --------------------------------------------------------------------------------------------------- maturity


def _capture(day: date, hour: int, **kw) -> dict:
    at = datetime.combine(day, datetime.min.time(), tzinfo=T.NEW_YORK) + timedelta(hours=hour)
    return {"run_id": "r", "mode": "daily", "scheduled": True, "status": "OK", "started_db": at.isoformat(),
            "ended_db": (at + timedelta(minutes=20)).isoformat(), **kw}


def test_maturity_is_rule_7s_capture_clock():
    held, now = HELD[:110], T.deadline(HELD[120])
    s, nxt = HELD[100], HELD[101]
    assert DR.matured_through([], held, now) is None
    assert DR.matured_through([_capture(nxt, 18)], held, now) == s
    assert DR.matured_through([_capture(s, 19)], held, now) == HELD[99]
    assert DR.matured_through([_capture(nxt, 18, status="PARTIAL")], held, now) == s
    for bad in ({"status": "FAILED"}, {"scheduled": False}, {"mode": "warmup"}):
        assert DR.matured_through([_capture(nxt, 18, **bad)], held, now) is None
    running = _capture(nxt, 18)
    assert DR.matured_through([running], held, datetime.fromisoformat(running["started_db"])) is None


def test_maturity_agrees_with_the_producers_rule():
    class Weekdays:
        def is_open(self, day):
            return day.weekday() < 5

    records = [_capture(HELD[90 + k], h, status=st) for k, h, st in
               ((1, 18, "OK"), (2, 18, "FAILED"), (3, 21, "OK"), (5, 18, "PARTIAL"), (6, 19, "FAILED"))]
    captures = [FR.Capture.from_record(r) for r in records]
    now = T.deadline(HELD[120])
    want = [d for d in HELD[80:110] if FR.maturing_capture(captures, d, Weekdays()) is not None]
    assert DR.matured_through(records, HELD[80:110], now) == max(want)


# --------------------------------------------------------------------------------------------------- a cell's events


def test_a_look_takes_the_window_the_matured_and_the_late():
    before, inside, unmatured = dec(1, HELD[80]), dec(2, HELD[100]), dec(3, HELD[104])
    other_horizon = dec(4, HELD[100], horizon=20)
    assert before.day0 < W0 <= inside.day0
    stored = [DR.StoredEvent(inside.accession, "D1-F1", inside.day0), DR.StoredEvent("0000000001-27-000090", "D1-F1", HELD[99]),
              DR.StoredEvent("0000000001-27-000091", "D1-F1", HELD[80]), DR.StoredEvent("0000000001-27-000092", "D1-F2", HELD[99]),
              DR.StoredEvent("0000000001-27-000093", "D1-F1", HELD[104])]
    events, added = DR.cell_events([before, inside, unmatured, other_horizon], WINDOW, 5, stored=stored,
                                   matured=HELD[107], held=HELD)
    assert added == {"before_window": 1, "not_in_log_counted_late": 1}
    assert [(e.accession[-2:], e.cls, e.exclusion_kind) for e in events] == [("02", T.READ, None), ("90", T.EXCLUDED, "late")]
    got = R.cell(events, {inside.prediction_id: out(inside, "0")}, matured_through=HELD[107], held=HELD)
    assert (got["counts"]["eligible"], got["counts"]["input_excluded_by_kind"]) == (2, {"late": 1})
    assert got["counts"]["exit_moved_from_plan"] == 0


def test_a_bucket_the_window_never_set_is_refused():
    for bad in ({"quintile": 4}, {"breakpoints_sha256": "b" * 64}):
        d = replace(dec(1, HELD[100]), **bad)
        with pytest.raises(ValueError, match="sealed breakpoints"):
            DR.cell_events([d], WINDOW, 5, stored=[], matured=HELD[200], held=HELD)


# --------------------------------------------------------------------------------------------------- the trigger


def test_the_power_count_is_the_contracts():
    assert "When n_T = n_A / 5, that needs n_T ≥ 644 at either horizon" in CONTRACT
    assert "At a top-quintile share of 0.1" in CONTRACT and "the count is n_T ≥ 724" in CONTRACT
    for h in (5, 20):
        assert DR.powered(644, 3220, h) and not DR.powered(643, 3215, h)
        assert DR.powered(724, 7240, h) and not DR.powered(723, 7230, h)
        assert not DR.powered(0, 100, h)


def _many(n_top: int, n_rest: int, weeks: int) -> list[T.Decision]:
    """``n_top`` top-quintile events over ``weeks`` weeks from W0, and ``n_rest`` others."""
    first = AT[W0]
    return [dec(k + 1, HELD[first + 5 * (k % weeks)], quintile=5 if k < n_top else 1) for k in range(n_top + n_rest)]


def _all_bars(events, matured) -> dict[str, set[date]]:
    return DR.bars_needed(events, matured=matured, held=HELD, placebo=False)


@pytest.mark.parametrize(("n_top", "n_rest", "weeks", "state", "failing"), [
    (210, 20, 60, "MET", set()), (199, 20, 60, "WAITING", {"top_quintile_events"}),
    (210, 20, 59, "WAITING", {"top_quintile_event_weeks"}), (210, 1000, 60, "WAITING", {"power"})])
def test_the_trigger_needs_all_three_counts(n_top, n_rest, weeks, state, failing):
    events = _many(n_top, n_rest, weeks)
    matured = HELD[AT[W0] + 5 * 61]
    got = DR.trigger(events, WINDOW, 5, matured=matured, held=HELD, stored_bars=_all_bars(events, matured))
    assert got["state"] == state and {k for k, ok in got["met"].items() if not ok} == failing


def test_the_trigger_leaves_out_a_horizon_with_a_bar_missing_and_stops_after_156_weeks():
    events = _many(200, 20, 60)
    matured = HELD[AT[W0] + 5 * 61]
    bars = _all_bars(events, matured)
    assert DR.trigger(events, WINDOW, 5, matured=matured, held=HELD, stored_bars=bars)["state"] == "MET"
    bars[events[0].perma].discard(O.held_span(events[0].day0, 5, HELD)[2])
    got = DR.trigger(events, WINDOW, 5, matured=matured, held=HELD, stored_bars=bars)
    assert got["state"] == "WAITING" and got["matured_top_quintile_events"] == 199
    assert got["read_events_waiting_for_a_bar"] == 1
    late = weekdays(date(2026, 11, 2), 900)
    after = next(d for d in late if d > W0 + timedelta(weeks=156))
    on = max(d for d in late if d <= W0 + timedelta(weeks=156))
    full = _all_bars(events, matured)
    assert DR.trigger(events, WINDOW, 5, matured=on, held=late, stored_bars=full)["state"] == "MET"
    assert DR.trigger(events, WINDOW, 5, matured=after, held=late, stored_bars=full)["state"] == "STOP_UNDERPOWERED"


# --------------------------------------------------------------------------------------------------- the look


def _bars(ids, days, rate) -> dict[str, dict[date, O.Bar]]:
    """Each id's price grows by ``rate(id)`` a session, open to close."""
    return {i: {day: O.Bar(D(100), D(100) * (1 + D(rate(i)))) for day in days} for i in ids}


def test_a_look_is_e2v3s_cell_with_the_controls_beside_it():
    events = [dec(1, HELD[100]), dec(2, HELD[100], quintile=1), dec(3, HELD[107], quintile=2, side=-1),
              dec(4, HELD[107], cls=T.EXCLUDED, exclusion_kind="sic")]
    matured = HELD[140]  # the +60 spans (day 160 on) are not matured, the -60 ones are
    need = DR.bars_needed(events, matured=matured, held=HELD, placebo=True)
    assert set(need) == {"P1", "P2", "P3", "XLK", "SPY"}
    assert need["P1"] == {*HELD[101:106], *HELD[41:46]}
    bars = _bars(["P1", "P2", "P3", "XLK", "SPY"], HELD, {"P1": "0.03", "P2": "0.01", "P3": "0", "XLK": "0", "SPY": "0"}.get)
    got = DR.look(events, events, matured=matured, held=HELD, bars=bars, stopped=lambda d: None)
    outcomes = {d.prediction_id: O.outcome(d, HELD, bars[d.perma], bars["XLK"], bars["SPY"]) for d in events[:3]}
    assert got["cell"] == R.cell(events, outcomes, matured_through=matured, held=HELD)
    minus, plus = got["controls"]["placebo"]["-60"], got["controls"]["placebo"]["+60"]
    assert (minus["read_events"], minus["resolved"], minus["not_matured"]) == (3, 3, 0)
    assert (plus["read_events"], plus["not_matured"], plus["statistic"]) == (0, 3, None)
    assert minus["statistic"] == pytest.approx(got["cell"]["net_excess_vs_sector_etf"]["statistic"])  # same drift every day
    assert got["controls"]["shuffled_relationship"]["events_alone_on_their_day"] == 1
    assert got["cell"]["verdict"] is None and not got["controls"]["judged"]
    json.dumps(got, allow_nan=False)


def test_a_stopped_company_is_named_only_when_its_own_bar_is_missing():
    d = dec(1, HELD[100])
    bars = _bars(["P1", "XLK", "SPY"], HELD, lambda i: "0")
    asked = []

    def stopped(x):
        asked.append(x.prediction_id)
        return "acquired"

    def cause(b):
        return DR.look([d], [d], matured=HELD[140], held=HELD, bars=b, stopped=stopped)["cell"]["counts"][
            "outcome_unavailable_by_cause"]

    assert cause(bars) == {} and asked == []
    no_fund = {**bars, "XLK": {k: v for k, v in bars["XLK"].items() if k != HELD[103]}}
    assert cause(no_fund) == {O.MISSING_BAR: 1} and asked == []
    no_stock = {**bars, "P1": {k: v for k, v in bars["P1"].items() if k != HELD[103]}}
    assert cause(no_stock) == {"acquired": 1} and asked


# --------------------------------------------------------------------------------------------------- a proposal


def test_e2v4_is_its_own_pending_version_and_the_others_are_unchanged():
    info = manifest.verify()
    rules = C.rules()
    entry = released.latest_entry("e2", path="evals/e2v4")
    assert info["version"] == VERSION == rules["version"] == entry["version"] == "e2-v4"
    assert entry["manifest_sha256"] == info["manifest_sha256"]
    assert rules["status"] == STATUS == "PROPOSAL"
    assert rules["approved_by"].startswith("PENDING") and entry["approved_by"].startswith("PENDING")
    assert rules["streams"][STREAM]["activated"] is False
    assert manifest.verify_builds_on() == BUILDS_ON
    assert {released.latest_entry("e2", path=f"evals/{p}")["version"] for p in ("e2", "e2v2", "e2v3")} == {
        "e2-v1", "e2-v2", "e2-v3"}


def test_e2v4_writes_nothing_and_imports_no_moving_code():
    for path in manifest.PACKAGE.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            mods = ({node.module or ""} if isinstance(node, ast.ImportFrom)
                    else {a.name for a in node.names} if isinstance(node, ast.Import) else set())
            assert not {m for m in mods if m.split(".")[0] in ("analysis", "ingestion", "store", "sqlalchemy")}, path.name
            if isinstance(node, ast.Call):
                assert getattr(node.func, "attr", getattr(node.func, "id", "")) not in (
                    "open", "write_text", "write_bytes", "Ledger"), path.name
    done = subprocess.run([sys.executable, "-m", "evals.e2v4", "verify"], cwd=REPO, capture_output=True, text=True,
                          check=False)
    assert done.returncode == 0, done.stderr
    assert json.loads(done.stdout)["approved_by"].startswith("PENDING")
    assert "e2v4" not in "".join(p.read_text(encoding="utf-8") for p in (REPO / "deploy/systemd").rglob("*") if p.is_file())


