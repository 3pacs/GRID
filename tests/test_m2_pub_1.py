"""M2-PUB-1 study code (analysis/m2_pub_1.py) on fixtures: the registered S3 canaries and fixtures, the cells and the
decision list. No publication, verdict, outcome or price is read: every input here is made up.
"""

from __future__ import annotations

import hashlib
import json
import re
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from analysis import m2_d1_custody as CUST
from analysis import m2_pub_1 as P
from evals.e2v3.d1_outcome import Bar

ROOT = Path(__file__).resolve().parents[1]
REC = json.loads((ROOT / "docs" / "research" / "m2-pub-1-registration.json").read_text(encoding="utf-8"))
CAL = P.load_calendar()
SHA = "a" * 64


def utc(*a: int) -> datetime:
    return datetime(*a, tzinfo=UTC)


# ── fixtures ────────────────────────────────────────────────────────────────────────────────────────────────────

def run(rid: int, day: date, *, graded_at: datetime | None = None, sup: int | None = None, models=("m1",)) -> P.Run:
    return P.Run(rid, day, f"{rid:064x}", SHA, graded_at or utc(2027, 7, 10, 11, 35), sup,
                 {"model": P.GRADER_VERSION, "extraction_models": list(models)})


def receipts_ok(heads: dict[date, P.Run]) -> dict[date, P.DayReceipts]:
    return {d: P.DayReceipts(True, {"state": "WRITTEN", "ingest_confirmation": {
        "run_id": h.run_id, "review_sha256": h.review_sha256}}) for d, h in heads.items()}


def thesis_horizon(stated: datetime) -> datetime:
    d = P.ny_date(stated) + timedelta(days=3)
    while d not in CAL.closes:
        d += timedelta(days=1)
    return CAL.closes[d]


def ident(row_id: int, r: P.Run, *, stated: datetime | None = None, channel="thesis_snapshots", ctype="direction",
          instrument="SPY", sha: str | None = None, pub="thesis_snapshots:1", horizon="thesis") -> P.ClaimIdentity:
    stated = stated or datetime.combine(r.publication_day, datetime.min.time(), tzinfo=UTC).replace(hour=14)
    h = thesis_horizon(stated) if horizon == "thesis" else horizon
    return P.ClaimIdentity(row_id, r.run_id, r.publication_day, channel, pub, sha or f"{row_id:064x}", ctype,
                           instrument, stated, h)


def outcome(row_id: int, verdict="confirmed", pct: float | None = 1.2, thesis="bullish", root_cause=None,
            evidence=None) -> P.ClaimOutcome:
    ev = evidence if evidence is not None else (
        [{"source": "grader", "observed": f"{pct:+.3f}% 2027-01-04 -> 2027-01-08; band ±0.5%"}] if pct is not None else [])
    return P.ClaimOutcome(row_id, verdict, ev, root_cause, thesis, None)


def select(runs: list[P.Run], extra_main: list[P.Run] = (), receipts=None) -> P.Selection:
    heads = {r.publication_day: r for r in runs}
    return P.select_days(runs, P.R - timedelta(seconds=5), [*runs, *extra_main], P.R + timedelta(seconds=1),
                         receipts if receipts is not None else receipts_ok(heads))


def make_rows(sel: P.Selection, pairs: list[tuple[P.ClaimIdentity, P.ClaimOutcome]]) -> list[P.Row]:
    idents, _ = P.frozen_set(sel, [i for i, _ in pairs])
    return P.derive_rows(sel, idents, {o.row_id: o for _, o in pairs})


def flat_bars(first: date, last: date, close="100", revised=False) -> dict[date, CUST.FundBar]:
    return {d: CUST.FundBar("SPY", d, "VISIBLE", Bar(Decimal(close), Decimal(close)), revised=revised)
            for d in CAL.sessions if first <= d <= last}


DAYS = [d for d in CAL.sessions if P.COHORT_FROM <= d <= P.COHORT_TO]


# ── the code matches the registered record ──────────────────────────────────────────────────────────────────────

def test_constants_are_the_registered_values() -> None:
    rec, dates = REC["record"], REC["dates"]
    assert hashlib.sha256((ROOT / "docs/research/m2-pub-1-registration.json").read_bytes()).hexdigest() == P.RECORD_SHA256
    assert P.load_record()["id"] == "M2-PUB-1"
    assert P.R.isoformat().replace("+00:00", "Z") == rec["read_instant_R"] == dates["R"]
    assert P.W0.isoformat() == dates["W0"]
    assert (P.COHORT_FROM.isoformat(), P.COHORT_TO.isoformat()) == (rec["cohort"]["published_ny_date_from"],
                                                                     rec["cohort"]["published_ny_date_to"])
    assert len(DAYS) == rec["cohort"]["sessions"] == 123
    assert list(P.CHANNELS) == rec["cohort"]["channels"]
    assert (P.GRADER_VERSION, P.EXTRACTION_VERSION) == (rec["frozen_setup"]["grader"], rec["frozen_setup"]["extraction_version"])
    u = rec["uncertainty_S5"]
    assert P.B == u["B"] and P.SEEDS == u["seeds"] and u["bh_family"]["members"] == ["C1a", "C1b"]
    assert P.BH_Q == u["bh_family"]["q"]
    assert (P.COST_BP, P.COST_SENSITIVITY_BP) == (rec["costs_S4"]["C1b_bp_per_position"], rec["costs_S4"]["sensitivity_bp"])
    c1b = next(c for c in rec["cells"] if c["id"] == "C1b")
    assert P.C1B_GO_BP == c1b["economic_threshold_bp"]
    c2 = next(c for c in rec["cells"] if c["id"] == "C2")
    assert list(P.C2_CELLS) == c2["cells"] and len(P.C2_CELLS) == c2["m"]
    ms = rec["min_sample"]
    assert P.FLOORS["C1a"] == (ms["C1a"]["days"], ms["C1a"]["iso_weeks"])
    assert P.FLOORS["C1b"] == (ms["C1b"]["days_with_position"], ms["C1b"]["iso_weeks"])
    assert (P.C2_FLOOR_CLAIMS, P.C2_FLOOR_DAYS) == (ms["C2"]["claims_per_cell"], ms["C2"]["days_per_cell"])
    assert P.C3_FLOOR == ms["C3"]["per_cell"]
    b = rec["budget_S4_section4"]
    assert P.BUDGET == {"run_rows": b["run_rows"], "claim_rows": b["claim_rows_expected"], "spy_bars": b["spy_bars"],
                        "market_state_records": b["market_state_records"], "receipt_files": b["receipt_files"],
                        "runtime_min": b["runtime_max_min"], "output_mb": b["output_max_mb"]}
    assert P.CLAIM_ROWS_CAP == b["claim_rows_cap"]
    assert abs(P.C2_Z - 2.773) < 1e-3


def test_band_and_matrix_are_the_graders() -> None:
    src = (ROOT / "scripts" / "grade_publication_review.py").read_text(encoding="utf-8")
    assert re.search(r"^DIRECTION_BAND_PCT = 0\.5\b", src, re.MULTILINE) and P.DIRECTION_BAND_PCT == 0.5
    assert re.search(r'^GRADER_VERSION = "' + re.escape(P.GRADER_VERSION) + '"', src, re.MULTILINE)
    assert P.direction_verdict("bullish", "bearish") == "refuted"
    assert P.direction_verdict("neutral", "bullish") == "partially_confirmed"


# ── S3 canaries ─────────────────────────────────────────────────────────────────────────────────────────────────

def test_canary_k2_fed_a_close_after_stated_at_raises() -> None:
    stated = utc(2027, 1, 7, 15, 0)                        # 10:00 ET on a session: baseline is the 6th
    base = CAL.baseline_session(stated)
    assert base == date(2027, 1, 6)
    closes = [(date(2026, 12, 31), 100.0), (date(2027, 1, 4), 101.0), (date(2027, 1, 5), 101.0), (base, 102.0)]
    assert P.k2_direction_from_closes(closes, base, stated, CAL) == "bullish"
    with pytest.raises(ValueError, match="LOOKAHEAD"):      # store.pit's assert_no_lookahead
        P.k2_direction_from_closes([*closes, (date(2027, 1, 7), 90.0)], base, stated, CAL)
    with pytest.raises(P.LookaheadError):                  # same session date, close not yet complete
        P.k2_direction_from_closes(closes, base, CAL.closes[base] - timedelta(minutes=1), CAL)


def test_canary_c1b_entry_at_or_before_stated_at_raises(monkeypatch) -> None:
    r = run(1, date(2027, 1, 5))
    stated = CAL.closes[date(2027, 1, 5)]                  # stated exactly at the close: entry is the next session
    assert CAL.entry_session(stated) == date(2027, 1, 6)
    sel = select([r])
    rows = make_rows(sel, [(ident(1, r, stated=stated), outcome(1))])
    monkeypatch.setattr(P.Calendar, "entry_session", lambda self, at: date(2027, 1, 5))
    with pytest.raises(P.LookaheadError):
        P.c1b(rows, flat_bars(date(2027, 1, 4), date(2027, 1, 20)), CAL)


# ── S3 fixtures ─────────────────────────────────────────────────────────────────────────────────────────────────

def test_run_committed_after_r_never_enters_the_frozen_set() -> None:
    early, late = run(1, DAYS[0]), run(2, DAYS[0], sup=1)   # the superseding run is first seen after R
    sel = select([early], extra_main=[late])
    assert sel.heads[DAYS[0]].run_id == 1
    assert sel.run_visibility == {1: "VISIBLE", 2: "VISIBILITY_UNKNOWN"}
    with pytest.raises(P.StudyError, match="after R"):
        P.select_days([early], P.R + timedelta(seconds=1), [early], P.R + timedelta(seconds=2), {})
    with pytest.raises(P.StudyError, match="before R"):
        P.select_days([early], P.R - timedelta(seconds=1), [early], P.R - timedelta(microseconds=1), {})


def test_witnessed_run_missing_from_the_registered_read_is_not_frozen() -> None:
    r = run(1, DAYS[0])
    sel = P.select_days([r], P.R - timedelta(seconds=5), [], P.R + timedelta(seconds=1), receipts_ok({DAYS[0]: r}))
    assert sel.heads == {} and sel.day_status[DAYS[0]] == "DAY_INELIGIBLE"
    assert sel.day_reason[DAYS[0]] == "RUN_VANISHED"


def test_head_graded_before_the_horizon_is_not_assessed() -> None:
    r = run(1, DAYS[0], graded_at=utc(2027, 1, 5, 11, 35))
    sel = select([r])
    rows = make_rows(sel, [(ident(1, r), outcome(1, verdict="unresolved", pct=None))])
    assert rows[0].state == "NOT_ASSESSED" and rows[0].state not in P.ST.MATURED_DENOMINATOR


def test_duplicate_claim_in_one_publication_counts_once() -> None:
    r = run(1, DAYS[0])
    sel = select([r])
    a, b = ident(1, r, sha="c" * 64), ident(2, r, sha="c" * 64)
    kept, manifest = P.frozen_set(sel, [a, b])
    assert [c.row_id for c in kept] == [1] and manifest["duplicate_claims"] == 1
    assert manifest["sha256"] == hashlib.sha256(P.canonical({k: v for k, v in manifest.items() if k != "sha256"})).hexdigest()


def test_missing_endpoint_after_the_horizon_is_unavailable_and_scores_zero_in_both_arms() -> None:
    r = run(1, DAYS[0])
    sel = select([r])
    rows = make_rows(sel, [(ident(1, r), outcome(1, verdict="unresolved", pct=None)),
                           (ident(2, r, pub="thesis_snapshots:2"), outcome(2, verdict="confirmed", pct=-1.0,
                                                                          thesis="bearish"))])
    assert [x.state for x in rows] == ["UNAVAILABLE", "CONFIRMED"]
    res = P.c1a(rows)
    # UNAVAILABLE: s = 0, K1 = 0 -> d = 0, in the denominator. CONFIRMED bearish on a -1 % move: s 1, K1 refuted 0.
    assert res.rows == 2 and res.day_values[DAYS[0]] == pytest.approx((0.0 + 1.0) / 2)


def test_control_unparseable_is_dropped_from_both_arms_and_counted() -> None:
    r = run(1, DAYS[0])
    sel = select([r])
    rows = make_rows(sel, [(ident(1, r), outcome(1, evidence=[{"source": "grader", "observed": "garbled"}]))])
    res = P.c1a(rows)
    assert res.rows == 0 and res.control_unparseable == 1 and res.day_values == {}


def test_partial_scores_half_and_zero_in_the_sensitivity() -> None:
    r = run(1, DAYS[0])
    sel = select([r])
    rows = make_rows(sel, [(ident(1, r), outcome(1, verdict="partially_confirmed", pct=0.2))])
    res = P.c1a(rows)   # thesis bullish, move flat: s 0.5; K1 bullish on flat: partial 0.5
    assert res.day_values[DAYS[0]] == 0.0 and res.day_values_partial_zero[DAYS[0]] == 0.0


def test_second_stored_spy_version_leaves_c1b_unchanged() -> None:
    r = run(1, DAYS[1])
    sel = select([r])
    rows = make_rows(sel, [(ident(1, r), outcome(1))])
    clean = flat_bars(DAYS[0], DAYS[10])
    entry = CAL.entry_session(rows[0].ident.stated_at)
    clean[entry + timedelta(days=1) if entry + timedelta(days=1) in clean else entry] = CUST.FundBar(
        "SPY", entry, "VISIBLE", Bar(Decimal(100), Decimal(100)))
    revised = {d: CUST.FundBar(b.ticker, d, b.state, b.bar, revised=True) for d, b in clean.items()}
    a, b = P.c1b(rows, clean, CAL), P.c1b(rows, revised, CAL)
    assert a.day_values == b.day_values and b.counts["REVISED_BAR_REPORTED"] > 0


def test_d1_capture_gap_is_unavailable_price_and_counts_toward_rule_1() -> None:
    runs = [run(i + 1, d) for i, d in enumerate(DAYS[:8])]
    sel = select(runs)
    rows = make_rows(sel, [(ident(i + 1, r), outcome(i + 1)) for i, r in enumerate(runs)])
    bars = flat_bars(DAYS[0], DAYS[-1])
    gap = CAL.entry_session(rows[0].ident.stated_at)
    del bars[gap]
    res = P.c1b(rows, bars, CAL)
    assert res.counts[CUST.UNAVAILABLE_PRICE] >= 1
    a = P.c1a(rows)
    excl = P.exclusion_shares(sel, rows, a, res)
    assert excl["unavailable_price"] > P.EXCLUSION_LIMIT
    conf = {"C1a": {"verdict": "PASS", "mean": 0.1}, "C1b": {"verdict": "PASS", "mean": 0.01}}
    got = P.decide(excl, conf, {"hold_budget": False})
    assert got["rule"] == 1 and "unavailable_price" in got["why"]


def test_c1b_reads_spy_only_from_w0_through_the_custody_path() -> None:
    r = run(1, DAYS[0])
    sel = select([r])
    rows = make_rows(sel, [(ident(1, r), outcome(1))])
    seen = {}

    class Eng:
        def execution_options(self, **kw):
            return self

        @contextmanager
        def connect(self):
            yield self

        def execute(self, *a, **k):
            class R:
                def mappings(self):
                    return self

                def one(self):
                    return {"cu": "grid_research", "su": "grid_research", "cu_super": False, "su_super": False,
                            "ro": "on", "cu_writer": False, "su_writer": False}
            return R()

    def reader(engine, ids, first, last, sessions, at, accepted):
        seen.update(ids=ids, first=first, at=at)
        return {}
    got = P.spy_bars(Eng(), rows, CAL, reader=reader, accepted=["p"])
    assert seen["ids"] == ("SPY",) and seen["first"] >= P.W0 and seen["at"] == P.R
    assert all(b.state == CUST.UNAVAILABLE_PRICE for b in got.values())


def test_c1b_net_of_costs_side_and_neutral() -> None:
    runs = [run(1, DAYS[1]), run(2, DAYS[2])]
    sel = select(runs)
    rows = make_rows(sel, [(ident(1, runs[0]), outcome(1, thesis="bearish", pct=-1.0)),
                           (ident(2, runs[1]), outcome(2, thesis="neutral", pct=0.1))])
    bars = flat_bars(DAYS[0], DAYS[20])
    res = P.c1b(rows, bars, CAL)
    assert res.positions == 1 and res.counts["NEUTRAL_NO_TRADE"] == 1
    assert res.day_values[DAYS[1]] == pytest.approx(-0.0006)          # flat price, bearish: 0 - 6 bp
    assert res.day_values_sensitivity[DAYS[1]] == pytest.approx(-0.0012)


# ── days ────────────────────────────────────────────────────────────────────────────────────────────────────────

def test_day_eligibility_needs_both_receipts_bound_to_the_head() -> None:
    r1, r2, r3, r4 = (run(i + 1, DAYS[i]) for i in range(4))
    rc = {DAYS[0]: P.DayReceipts(False, {"state": "WRITTEN", "ingest_confirmation": {"run_id": 1, "review_sha256": r1.review_sha256}}),
          DAYS[1]: P.DayReceipts(True, {"state": "WRITTEN", "ingest_confirmation": {"run_id": 99, "review_sha256": r2.review_sha256}}),
          DAYS[2]: P.DayReceipts(True, {"state": "FAILED", "ingest_confirmation": {"run_id": 3, "review_sha256": r3.review_sha256}}),
          DAYS[3]: P.DayReceipts(True, {"state": "UNCHANGED", "ingest_confirmation": {"run_id": 4, "review_sha256": r4.review_sha256}})}
    sel = select([r1, r2, r3, r4], receipts=rc)
    assert [sel.day_status[d] for d in DAYS[:4]] == ["DAY_INELIGIBLE"] * 3 + ["ELIGIBLE"]


def test_two_heads_fork_the_day() -> None:
    sel = select([run(1, DAYS[0]), run(2, DAYS[0])])
    assert sel.day_status[DAYS[0]] == "DAY_FORKED" and DAYS[0] not in sel.heads


@pytest.mark.parametrize(("bad", "held"), [(12, False), (13, True)])
def test_ten_percent_hold_on_ineligible_days(bad, held) -> None:
    runs = [run(i + 1, d) for i, d in enumerate(DAYS)]
    rc = receipts_ok({r.publication_day: r for r in runs})
    for d in DAYS[:bad]:
        rc[d] = P.DayReceipts(False, None)
    sel = select(runs, receipts=rc)
    excl = P.exclusion_shares(sel, [], P.c1a([]), P.c1b([], {}, CAL))
    assert excl["cohort_days"] == 123 and excl["days_ineligible_or_forked"] == pytest.approx(bad / 123)
    conf = {"C1a": {"verdict": "PASS", "mean": 0.1}, "C1b": {"verdict": "PASS", "mean": 0.01}}
    assert (P.decide(excl, conf, {"hold_budget": False})["rule"] == 1) is held


def test_cohort_days_are_sessions_plus_dates_with_a_publication() -> None:
    saturday = date(2027, 1, 9)
    assert saturday not in CAL.closes
    sel = select([run(1, DAYS[0]), run(2, saturday)])
    assert sel.day_status[saturday] == "ELIGIBLE" and sel.day_status[date(2027, 1, 10)] == "NO_PUBLICATION"
    assert sel.day_status[DAYS[1]] == "DAY_INELIGIBLE" and sel.day_reason[DAYS[1]] == "NO_PUBLICATION_ON_SESSION"
    assert sum(1 for s in sel.day_status.values() if s != "NO_PUBLICATION") == 124


# ── frozen set before any verdict read ──────────────────────────────────────────────────────────────────────────

class _Res:
    def __init__(self, rows):
        self._rows = rows

    def mappings(self):
        return self

    def one(self):
        return self._rows[0]

    def __iter__(self):
        return iter(self._rows)


class StoreEngine:
    """A fake primary: answers the clock, the runs list, identities and outcomes; logs every statement."""

    def __init__(self, txn: datetime, runs: list[dict], idents: list[dict], outcomes: list[dict]):
        self.txn, self.runs, self.idents, self.outcomes, self.log = txn, runs, idents, outcomes, []

    def execution_options(self, **kw):
        assert kw.get("postgresql_readonly") is True
        return self

    @contextmanager
    def connect(self):
        yield self

    def execute(self, stmt, params=None):
        sql = str(stmt)
        self.log.append(sql.split()[1] if "clock_timestamp" not in sql else "CLOCK")
        if "clock_timestamp" in sql:
            return _Res([{"clk": self.txn, "txn": self.txn, "replica": False}])
        if "FROM publication_review_runs" in sql:
            self.log[-1] = "RUNS"
            return _Res(self.runs)
        if sql.startswith("SELECT id, verdict"):
            self.log[-1] = "OUTCOMES"
            return _Res([o for o in self.outcomes if o["id"] in params["ids"]])
        self.log[-1] = "IDENTITIES"
        return _Res([i for i in self.idents if i["run_id"] in params["ids"]])


def test_frozen_set_is_written_before_any_verdict_is_read() -> None:
    r = run(1, DAYS[0])
    runs = [{"id": 1, "publication_day": DAYS[0], "review_sha256": r.review_sha256, "packet_sha256": SHA,
             "graded_at": r.graded_at, "supersedes_run_id": None, "grader": {"extraction_models": ["m1"]}}]
    idents = [{"id": 5, "run_id": 1, "publication_day": DAYS[0], "channel": "thesis_snapshots",
               "publication_id": "thesis_snapshots:1", "claim_sha256": "d" * 64, "claim_type": "direction",
               "instrument": "SPY", "stated_at": utc(2027, 1, 4, 14), "horizon_end": utc(2027, 1, 7, 21)}]
    outs = [{"id": 5, "verdict": "confirmed", "evidence": [], "root_cause": None, "thesis_direction": "bullish",
             "actual_direction": "bullish"}]
    eng = StoreEngine(P.R + timedelta(seconds=1), runs, idents, outs)
    written = []

    def write_frozen(manifest):
        assert "OUTCOMES" not in eng.log
        written.append(manifest)
    _sel, frozen, manifest, got = P.read_at_r(eng, witness_runs=[r], witness_at=P.R - timedelta(seconds=5),
                                             receipts=receipts_ok({DAYS[0]: r}), write_frozen=write_frozen)
    assert written == [manifest] and [c.row_id for c in frozen] == [5] and set(got) == {5}
    assert eng.log == ["CLOCK", "RUNS", "IDENTITIES", "OUTCOMES"]


def test_registered_read_refuses_a_snapshot_before_r_and_witness_after_r() -> None:
    eng = StoreEngine(P.R - timedelta(seconds=1), [], [], [])
    with pytest.raises(P.StudyError, match="before R"):
        P.read_at_r(eng, witness_runs=[], witness_at=P.R - timedelta(seconds=5), receipts={}, write_frozen=lambda m: None)
    with pytest.raises(P.StudyError, match="after R"):
        P.witness_read(StoreEngine(P.R + timedelta(seconds=1), [], [], []))


# ── C2, uncertainty, decisions ──────────────────────────────────────────────────────────────────────────────────

def test_wilson_on_effective_n_matches_the_record() -> None:
    _lo, hi = P.wilson_interval(0.01 * 250, 250, z=P.C2_Z)
    assert hi == pytest.approx(0.0472, abs=5e-4)             # n 500, DE 2, true 1 %
    _lo, hi = P.wilson_interval(0.01 * 125, 125, z=P.C2_Z)
    assert hi == pytest.approx(0.0755, abs=5e-4)             # n 250, DE 2


def test_design_effect() -> None:
    assert P.design_effect({1: [0, 0, 0], 2: [1, 1, 1], 3: [0, 0, 0], 4: [1, 1, 1]}) == pytest.approx(3.0)
    assert P.design_effect({1: [0, 1], 2: [0, 1], 3: [1, 0]}) == 1.0            # floored at 1
    assert P.design_effect({1: [0, 1, 0]}) == 1.0


def test_c2_cells_floor_unknown_and_verdict() -> None:
    runs = [run(i + 1, d) for i, d in enumerate(DAYS[:70])]
    sel = select(runs)
    pairs = []
    rid = 0
    for r in runs:
        for k in range(8):
            rid += 1
            stated = datetime.combine(r.publication_day, datetime.min.time(), tzinfo=UTC).replace(hour=15)
            pairs.append((ident(rid, r, stated=stated, channel="market_briefings", ctype="data_quality",
                                instrument="^VIX", pub=f"market_briefings:{rid}", horizon=stated + timedelta(minutes=1)),
                          outcome(rid, verdict="confirmed", evidence=[], thesis=None)))
    rows = make_rows(sel, pairs)
    out = P.c2(rows)
    assert out["^VIX"]["matured"] == 560 and out["^VIX"]["verdict"] == "PASS"
    assert out["C2-ALL"]["matured"] == 560 and out["^GSPC"]["verdict"] == "UNDERPOWERED"
    assert set(out) == set(P.C2_CELLS)


def test_block_bootstrap_is_seeded_and_one_sided() -> None:
    days = {d: (0.2 if i % 2 else -0.05) for i, d in enumerate(DAYS[:120])}
    a = P.block_bootstrap(days, seed=P.SEEDS["C1a"], b=2000)
    b = P.block_bootstrap(days, seed=P.SEEDS["C1a"], b=2000)
    assert a == b and a["n_weeks"] >= 20 and 0 <= a["p_one_sided"] <= 1 and a["mean"] > 0


def test_confirmatory_verdicts_floor_and_bh() -> None:
    few = {d: 0.5 for d in DAYS[:50]}
    many_pos = {d: 0.3 + (0.01 if i % 3 else -0.02) for i, d in enumerate(DAYS[:110])}
    v = P.confirmatory_verdicts(few, many_pos)
    assert v["C1a"]["verdict"] == "UNDERPOWERED" and v["C1b"]["verdict"] == "PASS"
    v = P.confirmatory_verdicts(many_pos, {d: -x for d, x in many_pos.items()})
    assert (v["C1a"]["verdict"], v["C1b"]["verdict"]) == ("PASS", "FAIL")


@pytest.mark.parametrize(("a", "b", "mean_b", "expect"), [
    ("PASS", "PASS", 0.0020, ("GO", 4)),
    ("PASS", "PASS", 0.0010, ("HOLD", 5)),     # below +15 bp
    ("FAIL", "FAIL", -0.001, ("RETIRE", 3)),
    ("PASS", "FAIL", 0.0, ("HOLD", 5)),        # disagreeing
    ("UNDERPOWERED", "PASS", 0.0020, ("HOLD", 2)),
])
def test_decision_list_first_match(a, b, mean_b, expect) -> None:
    excl = {k: 0.0 for k in ("days_ineligible_or_forked", "not_assessed", "unavailable", "control_unparseable",
                             "unavailable_price", "unknown")}
    got = P.decide(excl, {"C1a": {"verdict": a, "mean": 0.1}, "C1b": {"verdict": b, "mean": mean_b}},
                   {"hold_budget": False})
    assert (got["decision"], got["rule"]) == expect


@pytest.mark.parametrize("key", ["not_assessed", "unavailable", "control_unparseable", "unavailable_price"])
def test_each_exclusion_above_ten_percent_holds(key) -> None:
    excl = {k: 0.0 for k in ("days_ineligible_or_forked", "not_assessed", "unavailable", "control_unparseable",
                             "unavailable_price", "unknown")}
    excl[key] = 0.11
    assert P.decide(excl, {}, {"hold_budget": False}) == {"decision": "HOLD", "rule": 1, "why": [key]}
    excl[key] = 0.10
    excl["unknown"] = 0.011
    assert P.decide(excl, {}, {"hold_budget": False})["why"] == ["unknown"]


def test_budget_overrun_is_hold_budget() -> None:
    b = P.budget_check({"run_rows": 1401})
    assert b["hold_budget"] and P.decide({}, {}, b)["decision"] == "HOLD_BUDGET"
    assert not P.budget_check({"run_rows": 1400})["hold_budget"]


def test_regime_of() -> None:
    rec = {"variables": {"vix": {"status": "ok", "label": "above"}, "spy_vs_200d": {"status": "ok", "value": -0.02}}}
    assert P.regime_of(rec) == {"vix": "high", "spy_vs_200d": "at_or_below"}
    assert P.regime_of(None) == {"vix": "REGIME_UNKNOWN", "spy_vs_200d": "REGIME_UNKNOWN"}


def test_c3_out_of_setup_and_buckets() -> None:
    r1, r2 = run(1, DAYS[0], models=("m1",)), run(2, DAYS[1], models=("m2",))
    sel = select([r1, r2])
    stated = utc(2027, 1, 4, 14)
    pairs = [(ident(1, r1, stated=stated, channel="market_briefings", ctype="level", instrument="QQQ",
                    pub="market_briefings:1", horizon=CAL.closes[date(2027, 1, 4)]), outcome(1, thesis=None)),
             (ident(2, r2, stated=utc(2027, 1, 5, 14), channel="market_diary", ctype="direction", instrument="QQQ",
                    pub="market_diary:2", horizon=CAL.closes[date(2027, 1, 12)]), outcome(2, thesis=None))]
    out = P.c3(make_rows(sel, pairs), sel)
    assert out["pinned_extraction_models"] == ["m1"] and out["out_of_setup"] == 1
    assert list(out["cells"]) == ["level|close"]


def test_analyse_runs_end_to_end_on_fixtures() -> None:
    runs = [run(i + 1, d) for i, d in enumerate(DAYS[:12])]
    sel = select(runs)
    rows = make_rows(sel, [(ident(i + 1, r), outcome(i + 1)) for i, r in enumerate(runs)])
    out = P.analyse(P.Inputs(sel, rows, flat_bars(DAYS[0], DAYS[-1]), CAL))
    assert out["decision"]["decision"] == "HOLD" and out["C1"]["C1a"]["verdict"] == "UNDERPOWERED"
    assert json.loads(P.result_json(out))["study"] == "M2-PUB-1"


# ── review notes on #1785 (ACCEPT_WITH_NOTES at 6bfaa5ac) ───────────────────────────────────────────────────────

def test_grader_receipt_must_bind_the_heads_review_sha256_too() -> None:
    r = run(1, DAYS[0])
    good = {"state": "WRITTEN", "ingest_confirmation": {"run_id": 1, "review_sha256": r.review_sha256}}
    other = {"state": "WRITTEN", "ingest_confirmation": {"run_id": 1, "review_sha256": "e" * 64}}
    assert select([r], receipts={DAYS[0]: P.DayReceipts(True, good)}).day_status[DAYS[0]] == "ELIGIBLE"
    sel = select([r], receipts={DAYS[0]: P.DayReceipts(True, other)})
    assert sel.day_status[DAYS[0]] == "DAY_INELIGIBLE" and sel.day_reason[DAYS[0]] == "RECEIPTS_DO_NOT_BIND_HEAD"


def _c2_rows(refuted_by_day: dict[int, int]) -> list[P.Row]:
    runs = [run(i + 1, d) for i, d in enumerate(DAYS[:70])]
    sel = select(runs)
    pairs, rid = [], 0
    for i, r in enumerate(runs):
        stated = datetime.combine(r.publication_day, datetime.min.time(), tzinfo=UTC).replace(hour=15)
        for k in range(8):
            rid += 1
            verdict = "refuted" if k < refuted_by_day.get(i, 0) else "confirmed"
            pairs.append((ident(rid, r, stated=stated, channel="market_briefings", ctype="data_quality",
                                instrument="^VIX", pub=f"market_briefings:{rid}", horizon=stated + timedelta(minutes=1)),
                          outcome(rid, verdict=verdict, evidence=[], thesis=None)))
    return make_rows(sel, pairs)


def test_c2_design_effect_changes_the_verdict() -> None:
    spread = P.c2(_c2_rows({d: 1 for d in range(10)}))["^VIX"]        # 10 refuted, one a day
    clustered = P.c2(_c2_rows({0: 5, 1: 5}))["^VIX"]                    # the same 10, on two days
    assert spread["refuted"] == clustered["refuted"] == 10 and spread["matured"] == clustered["matured"] == 560
    assert spread["design_effect"] == 1.0 and spread["verdict"] == "PASS"
    assert clustered["design_effect"] > 4 and clustered["n_effective"] < 150
    assert clustered["wilson"][1] > P.C2_REFUTED_LIMIT and clustered["verdict"] == "HOLD_QUALITY"


def test_budget_overrun_at_the_read_is_hold_budget_not_an_abort() -> None:
    many = [{"id": i, "publication_day": DAYS[i % 100], "review_sha256": f"{i:064x}", "packet_sha256": SHA,
             "graded_at": utc(2027, 7, 10), "supersedes_run_id": None, "grader": {}} for i in range(1, 1402)]
    eng = StoreEngine(P.R + timedelta(seconds=1), many, [], [])
    written = []
    with pytest.raises(P.BudgetExceeded) as got:
        P.read_at_r(eng, witness_runs=[], witness_at=P.R - timedelta(seconds=5), receipts={},
                    write_frozen=written.append)
    assert not isinstance(got.value, P.StudyError) and got.value.used == {"run_rows": 1401}
    assert written == [] and "OUTCOMES" not in eng.log
    res = P.hold_budget_result(got.value)
    assert res["decision"] == {"decision": "HOLD_BUDGET", "rule": 0, "why": "run rows above twice the budget"}
    assert res["budget"]["over_2x"] == ["run_rows"] and res["budget"]["hold_budget"]


def test_claim_rows_above_the_cap_is_hold_budget_before_any_verdict(monkeypatch) -> None:
    r = run(1, DAYS[0])
    runs = [{"id": 1, "publication_day": DAYS[0], "review_sha256": r.review_sha256, "packet_sha256": SHA,
             "graded_at": r.graded_at, "supersedes_run_id": None, "grader": {}}]
    idents = [{"id": i, "run_id": 1, "publication_day": DAYS[0], "channel": "market_briefings",
               "publication_id": f"market_briefings:{i}", "claim_sha256": f"{i:064x}", "claim_type": "level",
               "instrument": "QQQ", "stated_at": utc(2027, 1, 4, 14), "horizon_end": None} for i in range(1, 12)]
    monkeypatch.setattr(P, "CLAIM_ROWS_CAP", 10)
    eng = StoreEngine(P.R + timedelta(seconds=1), runs, idents, [])
    written = []
    with pytest.raises(P.BudgetExceeded) as got:
        P.read_at_r(eng, witness_runs=[r], witness_at=P.R - timedelta(seconds=5),
                    receipts=receipts_ok({DAYS[0]: r}), write_frozen=written.append)
    assert got.value.used == {"run_rows": 1, "claim_rows": 11} and written == [] and "OUTCOMES" not in eng.log
    assert P.hold_budget_result(got.value)["decision"]["decision"] == "HOLD_BUDGET"


# ── the run script (scripts/m2_pub_1_study.py), with every read faked ───────────────────────────────────────────

def _script():
    import importlib.util
    spec = importlib.util.spec_from_file_location("m2_pub_1_study", ROOT / "scripts" / "m2_pub_1_study.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class OptEngine:
    def __init__(self, opts=None):
        self.opts = dict(opts or {})

    def execution_options(self, **kw):
        return OptEngine({**self.opts, **kw})

    @contextmanager
    def connect(self):
        yield self


def test_script_records_hold_budget_and_keeps_the_witness(monkeypatch, tmp_path) -> None:
    S = _script()
    r = run(1, DAYS[0])
    monkeypatch.setattr(P, "witness_read", lambda engine: ([r], P.R - timedelta(seconds=20)))

    def overrun(*a, **k):
        raise P.BudgetExceeded({"run_rows": 1401}, "run rows above twice the budget")
    monkeypatch.setattr(P, "read_at_r", overrun)
    res = S.study(OptEngine(), tmp_path, calendar=CAL, code={"tree_sha256": "t"}, packet_root=tmp_path,
                  review_root=tmp_path, sleep_until=lambda t: None)
    assert res["decision"]["decision"] == "HOLD_BUDGET"
    assert json.loads((tmp_path / "result.json").read_text())["decision"]["rule"] == 0
    assert json.loads((tmp_path / "witness.json").read_text())["runs"][0]["run_id"] == 1
    assert not (tmp_path / "frozen-set.json").exists()


def test_script_reads_market_state_and_k2_through_read_only_engines(monkeypatch, tmp_path) -> None:
    S = _script()
    r = run(1, DAYS[0])
    sel = select([r])
    pairs = [(ident(1, r), outcome(1))]
    idents, manifest = P.frozen_set(sel, [i for i, _ in pairs])
    monkeypatch.setattr(P, "witness_read", lambda engine: ([r], P.R - timedelta(seconds=20)))

    def fake_read(engine, *, write_frozen, **k):
        write_frozen(manifest)
        return sel, idents, manifest, {o.row_id: o for _, o in pairs}
    monkeypatch.setattr(P, "read_at_r", fake_read)
    monkeypatch.setattr(P, "spy_bars", lambda engine, rows, cal: flat_bars(DAYS[0], DAYS[10]))
    seen = {}

    def read_window(conn, *a, **k):
        seen["k2"] = conn.opts
        return []

    def read_decision_record(engine, **k):
        seen["state"] = engine.opts

        class Got:
            record = None
        return Got()
    res = S.study(OptEngine(), tmp_path, calendar=CAL, code={"tree_sha256": "t"}, packet_root=tmp_path,
                  review_root=tmp_path, sleep_until=lambda t: None, read_window=read_window,
                  read_decision_record=read_decision_record)
    assert seen["k2"]["postgresql_readonly"] is True and seen["state"]["postgresql_readonly"] is True
    assert "0.3 %" in res["C1"]["C1a"]["K2_persistence"]["disclosed_limit"]
    assert (tmp_path / "frozen-set.json").exists() and (tmp_path / "result.json").exists()
