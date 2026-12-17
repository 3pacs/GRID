"""Completed-close readers put every vintage on one share basis before judging agreement.

#1550 fixed ``evaluation.prices.CompletedCloseAccessor``: TIINGO's ``close``
is as traded, Yahoo's is split-adjusted as of its pull, so a pooled
agreement check on stored values refuses good labels around a split and a
single-source history prices an entry and an exit on different share
counts. The same pooled read was left in three readers; this file pins the
fix in each, through ``store.observations.read_completed_closes_on_basis``:

* ``trading.options_recommender.underlying_momentum`` -- a ratio, so any one
  basis gives the same number; read on ``run_date``'s basis.
* ``intelligence.hypothesis_trials.load_completed_closes`` (``ticker_closes``)
  -- the share basis of ``evaluated_at``'s New York date, the rule #1550 and
  ADR 0001 (#1537) set for grading.
* ``scripts.close_backfill_universe.eligible_closes`` -- each label's
  as-traded close: ``ticker_metrics_daily`` is a per-date fact table, and an
  as-traded close stays true after later splits.

Worked example: NVDA 10-for-1, effective Monday 2024-06-10. As traded:
06-05 1224.40, 06-06 1209.98, 06-07 1208.88, 06-10 121.79, 06-11 120.91,
06-12 125.20, 06-14 131.88. A yfinance pull after the split stores the
pre-split labels divided by 10 (06-07: 120.888).

Local fakes only: no network, no database.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

import scripts.close_backfill_universe as backfill
from evaluation.prices import COMPLETED_CLOSE_SOURCES, us_listed_close_boundary
from intelligence import hypothesis_trials as ht
from store.observations import read_completed_closes_on_basis
from trading.options_recommender import underlying_momentum

NY = ZoneInfo("America/New_York")
SPLIT = date(2024, 6, 10)
AS_TRADED = {
    date(2024, 6, 3): 1150.00, date(2024, 6, 4): 1164.37, date(2024, 6, 5): 1224.40,
    date(2024, 6, 6): 1209.98, date(2024, 6, 7): 1208.88, date(2024, 6, 10): 121.79,
    date(2024, 6, 11): 120.91, date(2024, 6, 12): 125.20, date(2024, 6, 13): 129.61,
    date(2024, 6, 14): 131.88,
}


def ny(d: date, hh: int, mm: int = 0) -> datetime:
    return datetime(d.year, d.month, d.day, hh, mm, tzinfo=NY)


def evening(d: date) -> datetime:
    """A completed-close pull: 19:30 New York on the label day."""
    return ny(d, 19, 30)


class FakeDB:
    """Answers the per-source raw_series window SQL and the split-book SQL."""

    def __init__(self) -> None:
        self.raw: list[dict] = []
        self.splits: list[dict] = []
        self.close_reads: list[dict] = []
        self.split_reads: list[dict] = []
        self.fail_split_reads = False

    def add_close(self, d: date, value: float, pulled: datetime, *, source: str = "TIINGO",
                  ticker: str = "NVDA") -> None:
        self.raw.append({"sid": f"YF:{ticker}:close", "od": d, "val": value, "pulled": pulled, "src": source})

    def add_split(self, effective: date, ratio: float, pulled: datetime, *, ticker: str = "NVDA",
                  source: str = "TIINGO") -> None:
        self.splits.append({"sid": f"YF:{ticker}:split_factor", "od": effective, "val": ratio,
                            "pulled": pulled, "src": source})

    def tiingo_history(self, through: date, *, ticker: str = "NVDA") -> None:
        for d, v in AS_TRADED.items():
            if d <= through:
                self.add_close(d, v, evening(d), ticker=ticker)

    def execute(self, stmt, params=None):
        sql = str(stmt)
        p = dict(params or {})
        if "FROM raw_series" in sql and str(p.get("sid", "")).endswith(":split_factor"):
            self.split_reads.append(p)
            if self.fail_split_reads:
                raise RuntimeError("split book read failed")
            rows = [r for r in self.splits
                    if r["sid"] == p["sid"] and p["ok"] == "SUCCESS"
                    and (p["start"] is None or r["od"] >= p["start"])
                    and (p["end"] is None or r["od"] <= p["end"])
                    and (p["as_of_ts"] is None or r["pulled"] <= p["as_of_ts"])]
            rows.sort(key=lambda r: (r["od"], -r["pulled"].timestamp()))
            return SimpleNamespace(fetchall=lambda: [(r["od"], r["val"], r["pulled"], r["src"]) for r in rows])
        if "FROM raw_series" in sql:
            self.close_reads.append(p)
            rows = [r for r in self.raw
                    if r["sid"] == p["sid"] and p["ok"] == "SUCCESS"
                    and r["src"].lower() == p["source"].lower()
                    and (p["start"] is None or r["od"] >= p["start"])
                    and (p["as_of"] is None or r["od"] <= p["as_of"])
                    and (p["as_of_ts"] is None or r["pulled"] <= p["as_of_ts"])]
            rows.sort(key=lambda r: (r["od"], -r["pulled"].timestamp()))
            return SimpleNamespace(fetchall=lambda: [(r["od"], r["val"], r["pulled"], r["src"], None) for r in rows])
        raise AssertionError(f"unexpected SQL: {sql[:80]}")


def _nvda_db(*, split_recorded: datetime = ny(date(2024, 6, 7), 20)) -> FakeDB:
    db = FakeDB()
    db.add_split(SPLIT, 10.0, split_recorded)
    return db


def _yahoo_repull(db: FakeDB, labels: list[date], pulled: datetime) -> None:
    """A yfinance pull after the split: pre-split labels stored divided by 10."""
    for d in labels:
        db.add_close(d, AS_TRADED[d] / 10.0 if d < SPLIT else AS_TRADED[d], pulled, source="yfinance")


# ── the shared reader ────────────────────────────────────────────────────────

def _read(db: FakeDB, *, basis_date: date | None, as_of_ts: datetime, start=date(2024, 6, 3),
          end=date(2024, 6, 14)):
    return read_completed_closes_on_basis(
        db, "NVDA", start=start, end=end, boundary=us_listed_close_boundary,
        sources=COMPLETED_CLOSE_SOURCES, as_of_ts=as_of_ts, basis_date=basis_date,
    )


def test_reader_agrees_across_sources_after_rebasing_onto_one_stated_basis():
    db = _nvda_db()
    db.tiingo_history(date(2024, 6, 14))
    _yahoo_repull(db, [date(2024, 6, 7), date(2024, 6, 14)], evening(date(2024, 6, 14)))
    out = _read(db, basis_date=date(2024, 6, 14), as_of_ts=ny(date(2024, 6, 14), 21))
    assert not out[date(2024, 6, 7)].ambiguous
    assert out[date(2024, 6, 7)].value == pytest.approx(120.888)
    assert out[date(2024, 6, 7)].basis_date == date(2024, 6, 14)
    assert out[date(2024, 6, 7)].sources == "TIINGO+yfinance"
    assert out[date(2024, 6, 14)].value == pytest.approx(131.88)
    # one close read per source, one split read, all fenced at as_of_ts
    assert [r["source"] for r in db.close_reads] == list(COMPLETED_CLOSE_SOURCES)
    assert len(db.split_reads) == 1
    assert all(r["as_of_ts"] == ny(date(2024, 6, 14), 21) for r in db.close_reads + db.split_reads)


def test_reader_as_traded_basis_undoes_yahoos_adjustment_per_label():
    db = _nvda_db()
    _yahoo_repull(db, [date(2024, 6, 7), date(2024, 6, 10)], evening(date(2024, 6, 14)))
    out = _read(db, basis_date=None, as_of_ts=ny(date(2024, 6, 14), 21))
    assert out[date(2024, 6, 7)].value == pytest.approx(1208.88)
    assert out[date(2024, 6, 7)].basis_date == date(2024, 6, 7)
    assert out[date(2024, 6, 10)].value == pytest.approx(121.79)
    # Late Yahoo pulls alone have no established basis: rebased, but not usable.
    assert out[date(2024, 6, 7)].uncorroborated and not out[date(2024, 6, 7)].usable


def test_reader_genuine_disagreement_after_rebasing_is_ambiguous():
    db = _nvda_db()
    db.tiingo_history(date(2024, 6, 14))
    db.add_close(date(2024, 6, 7), 110.0, evening(date(2024, 6, 14)), source="yfinance")  # 1100 rebased
    out = _read(db, basis_date=date(2024, 6, 14), as_of_ts=ny(date(2024, 6, 14), 21))
    assert out[date(2024, 6, 7)].ambiguous


def test_reader_split_not_recorded_by_as_of_is_not_applied_and_yahoo_vintage_disagrees():
    db = _nvda_db(split_recorded=ny(date(2024, 6, 20), 12))     # recorded after as_of_ts
    db.tiingo_history(date(2024, 6, 14))
    _yahoo_repull(db, [date(2024, 6, 7)], evening(date(2024, 6, 14)))
    out = _read(db, basis_date=date(2024, 6, 14), as_of_ts=ny(date(2024, 6, 14), 21))
    assert out[date(2024, 6, 7)].ambiguous                      # refused, never guessed
    assert out[date(2024, 6, 10)].value == pytest.approx(121.79)


def test_reader_failed_split_read_raises_and_naive_as_of_refuses():
    db = _nvda_db()
    db.tiingo_history(date(2024, 6, 14))
    db.fail_split_reads = True
    with pytest.raises(RuntimeError, match="split book"):
        _read(db, basis_date=date(2024, 6, 14), as_of_ts=ny(date(2024, 6, 14), 21))
    with pytest.raises(ValueError, match="timezone-aware"):
        _read(_nvda_db(), basis_date=None, as_of_ts=datetime(2024, 6, 14, 21))


# ── options_recommender: 5-session momentum ─────────────────────────────────

RUN = date(2024, 6, 12)                     # window 06-05 .. 06-12, split on 06-10
AT_RUN = ny(RUN, 21)


def _momentum_db() -> FakeDB:
    """TIINGO as traded each evening; yfinance each evening, plus one yfinance
    history re-pull on 06-11 that stores 06-05..06-07 divided by 10."""
    db = _nvda_db()
    db.tiingo_history(RUN)
    for d, v in AS_TRADED.items():
        if d <= RUN:
            db.add_close(d, v, evening(d) .replace(minute=45), source="yfinance")
    _yahoo_repull(db, [date(2024, 6, 5), date(2024, 6, 6), date(2024, 6, 7)], evening(date(2024, 6, 11)))
    return db


def test_momentum_across_a_split_is_measured_not_refused():
    m = underlying_momentum(_momentum_db(), "NVDA", RUN, as_of_ts=AT_RUN)
    assert m.momentum is not None, m.reason      # pooled check said "ambiguous (vintages disagree)"
    assert m.momentum == pytest.approx(125.20 / 122.44 - 1.0)
    assert (m.start, m.end) == (date(2024, 6, 5), RUN)


def test_momentum_genuine_disagreement_still_skips():
    db = _momentum_db()
    db.add_close(date(2024, 6, 6), 100.0, evening(date(2024, 6, 11)), source="yfinance")  # 1000, not 1209.98
    m = underlying_momentum(db, "NVDA", RUN, as_of_ts=AT_RUN)
    assert m.momentum is None and "ambiguous" in m.reason and "2024-06-06" in m.reason


def test_momentum_does_not_see_vintages_or_splits_pulled_after_the_decision():
    db = _momentum_db()
    db.add_close(RUN, 999.0, ny(RUN, 22), source="TIINGO")       # pulled after AT_RUN: invisible
    db.add_split(date(2024, 6, 11), 2.0, ny(RUN, 22))           # recorded after AT_RUN: not applied
    m = underlying_momentum(db, "NVDA", RUN, as_of_ts=AT_RUN)
    assert m.momentum == pytest.approx(125.20 / 122.44 - 1.0)
    assert all(r["as_of_ts"] == AT_RUN for r in db.close_reads + db.split_reads)


# ── hypothesis_trials: ticker closes on evaluated_at's share basis ──────────

EVAL = ny(date(2024, 6, 14), 21)


def test_ticker_closes_cross_a_split_on_one_share_basis():
    db = _nvda_db()
    db.tiingo_history(date(2024, 6, 14))                        # TIINGO only: the usual single-stock case
    closes = ht.load_completed_closes(db, "NVDA", date(2024, 6, 3), date(2024, 6, 14), EVAL)
    assert closes[date(2024, 6, 7)] == pytest.approx(120.888)   # was 1208.88: -89 % for a +9 % move
    assert closes[date(2024, 6, 14)] / closes[date(2024, 6, 7)] - 1.0 == pytest.approx(0.0909, abs=1e-4)


def test_ticker_closes_agree_across_sources_after_rebasing():
    db = _nvda_db()
    db.tiingo_history(date(2024, 6, 14))
    _yahoo_repull(db, [date(2024, 6, 5), date(2024, 6, 7)], evening(date(2024, 6, 13)))
    closes = ht.load_completed_closes(db, "NVDA", date(2024, 6, 3), date(2024, 6, 14), EVAL)
    assert closes[date(2024, 6, 7)] == pytest.approx(120.888)   # was dropped as ambiguous
    assert closes[date(2024, 6, 5)] == pytest.approx(122.44)


def test_ticker_closes_drop_a_genuine_disagreement():
    db = _nvda_db()
    db.tiingo_history(date(2024, 6, 14))
    db.add_close(date(2024, 6, 7), 110.0, evening(date(2024, 6, 13)), source="yfinance")
    closes = ht.load_completed_closes(db, "NVDA", date(2024, 6, 3), date(2024, 6, 14), EVAL)
    assert date(2024, 6, 7) not in closes and date(2024, 6, 6) in closes


def test_ticker_closes_lookahead_fence():
    db = _nvda_db(split_recorded=ny(date(2024, 6, 20), 12))     # split recorded after EVAL
    db.tiingo_history(date(2024, 6, 14))
    db.add_close(date(2024, 6, 14), 500.0, ny(date(2024, 6, 15), 9))   # pulled after EVAL
    closes = ht.load_completed_closes(db, "NVDA", date(2024, 6, 3), date(2024, 6, 14), EVAL)
    assert closes[date(2024, 6, 7)] == pytest.approx(1208.88)   # no split known yet: as traded
    assert closes[date(2024, 6, 14)] == pytest.approx(131.88)
    assert all(r["as_of_ts"] == EVAL for r in db.close_reads + db.split_reads)


# ── close_backfill_universe: as-traded per label ────────────────────────────

def test_backfill_fills_the_as_traded_close_not_yahoos_adjusted_one():
    db = _nvda_db()
    db.tiingo_history(date(2024, 6, 14))
    _yahoo_repull(db, [date(2024, 6, 6), date(2024, 6, 7), date(2024, 6, 10)], evening(date(2024, 6, 14)))
    rows, ambiguous, uncorroborated = backfill.eligible_closes(db, "NVDA", date(2024, 6, 3), date(2024, 6, 14), EVAL)
    assert (ambiguous, uncorroborated) == (0, 0)
    by_day = {d: round(v, 2) for d, v, _s in rows}
    assert [by_day[d] for d in (date(2024, 6, 6), date(2024, 6, 7), date(2024, 6, 10))] == [
        1209.98, 1208.88, 121.79]


def test_backfill_withholds_yahoo_only_late_pulls_as_uncorroborated():
    db = _nvda_db()
    _yahoo_repull(db, [date(2024, 6, 6), date(2024, 6, 7), date(2024, 6, 10)], evening(date(2024, 6, 14)))
    rows, ambiguous, uncorroborated = backfill.eligible_closes(db, "NVDA", date(2024, 6, 3), date(2024, 6, 14), EVAL)
    assert rows == [] and (ambiguous, uncorroborated) == (0, 3)


def test_backfill_both_sources_agree_once_on_the_as_traded_basis():
    db = _nvda_db()
    db.tiingo_history(date(2024, 6, 14))
    _yahoo_repull(db, [date(2024, 6, 7)], evening(date(2024, 6, 14)))
    rows, ambiguous, _uncorroborated = backfill.eligible_closes(db, "NVDA", date(2024, 6, 3), date(2024, 6, 14), EVAL)
    by_day = {d: (v, s) for d, v, s in rows}
    assert ambiguous == 0                                        # was 1: 06-07 withheld
    assert by_day[date(2024, 6, 7)][0] == pytest.approx(1208.88)
    assert by_day[date(2024, 6, 7)][1] == "TIINGO+yfinance"


def test_backfill_withholds_a_genuine_disagreement():
    db = _nvda_db()
    db.tiingo_history(date(2024, 6, 14))
    db.add_close(date(2024, 6, 7), 110.0, evening(date(2024, 6, 14)), source="yfinance")
    rows, ambiguous, _uncorroborated = backfill.eligible_closes(db, "NVDA", date(2024, 6, 3), date(2024, 6, 14), EVAL)
    assert ambiguous == 1 and date(2024, 6, 7) not in {d for d, _v, _s in rows}


def test_backfill_lookahead_unrecorded_split_withholds_yahoo_adjusted_label():
    db = _nvda_db(split_recorded=ny(date(2024, 6, 20), 12))
    db.tiingo_history(date(2024, 6, 14))
    _yahoo_repull(db, [date(2024, 6, 7)], evening(date(2024, 6, 14)))
    db.add_close(date(2024, 6, 13), 1.0, ny(date(2024, 6, 15), 9), source="yfinance")   # after EVAL
    rows, ambiguous, _uncorroborated = backfill.eligible_closes(db, "NVDA", date(2024, 6, 3), date(2024, 6, 14), EVAL)
    by_day = {d: v for d, v, _s in rows}
    assert ambiguous == 1 and date(2024, 6, 7) not in by_day
    assert by_day[date(2024, 6, 13)] == pytest.approx(129.61)
    assert all(r["as_of_ts"] == EVAL for r in db.close_reads + db.split_reads)


# ── a lone Yahoo vintage whose basis nothing binds (Codex hold on #1552) ────
#
# Two single-source inputs the agreement check cannot catch, because there is
# no second vintage to disagree with:
#
# A. Pulled before the split took effect, but on a UTC date after it: Friday
#    06-07's close pulled Sunday 06-09 21:00 New York (Monday 01:00 UTC) is
#    still 1208.88, unadjusted. Reading the pull's UTC date as "Yahoo had
#    already divided by 10" multiplies it back to 12088.80.
# B. Already adjusted, split not recorded by ``as_of_ts``, TIINGO absent:
#    06-07 stored as 120.888 with no split to undo it, so it reads as traded.
#
# Neither may reach a caller as a usable close: backfill does not fill it,
# a trial does not score on it, momentum does not measure across it.

SUNDAY_PULL = ny(date(2024, 6, 9), 21)          # 2024-06-10 01:00 UTC


def _refused(out, d: date) -> bool:
    return d not in out or not out[d].usable


def _lone_yahoo_presplit(*, through: date, lone: date) -> FakeDB:
    """A: split recorded; TIINGO everywhere but ``lone``; ``lone`` only from a
    Sunday-night yfinance pull that still holds the as-traded close."""
    db = _nvda_db()
    for d, v in AS_TRADED.items():
        if d <= through and d != lone:
            db.add_close(d, v, evening(d))
    db.add_close(lone, AS_TRADED[lone], SUNDAY_PULL, source="yfinance")
    return db


def _lone_yahoo_unrecorded(*, through: date, lone: date, pulled: datetime) -> FakeDB:
    """B: split recorded only after the decision; ``lone`` only from a yfinance
    pull that already divided it by 10."""
    db = _nvda_db(split_recorded=ny(date(2024, 6, 20), 12))
    for d, v in AS_TRADED.items():
        if d <= through and d != lone:
            db.add_close(d, v, evening(d))
    db.add_close(lone, AS_TRADED[lone] / 10.0, pulled, source="yfinance")
    return db


@pytest.mark.parametrize("basis_date", [None, date(2024, 6, 14)])
def test_reader_refuses_lone_presplit_yahoo_pulled_before_the_split_took_effect(basis_date):
    db = _lone_yahoo_presplit(through=date(2024, 6, 14), lone=date(2024, 6, 7))
    out = _read(db, basis_date=basis_date, as_of_ts=EVAL)
    assert _refused(out, date(2024, 6, 7))      # was 12088.80 (None) / 1208.88 (06-14), unambiguous
    assert not out[date(2024, 6, 6)].ambiguous  # TIINGO labels around it are untouched


@pytest.mark.parametrize("basis_date", [None, date(2024, 6, 14)])
def test_reader_refuses_lone_adjusted_yahoo_when_the_split_is_not_recorded(basis_date):
    db = _lone_yahoo_unrecorded(through=date(2024, 6, 14), lone=date(2024, 6, 7),
                                pulled=evening(date(2024, 6, 14)))
    out = _read(db, basis_date=basis_date, as_of_ts=EVAL)
    assert _refused(out, date(2024, 6, 7))      # was 120.888, unambiguous


def test_backfill_does_not_fill_a_lone_yahoo_close_whose_basis_is_unbound():
    for db in (_lone_yahoo_presplit(through=date(2024, 6, 14), lone=date(2024, 6, 7)),
               _lone_yahoo_unrecorded(through=date(2024, 6, 14), lone=date(2024, 6, 7),
                                      pulled=evening(date(2024, 6, 14)))):
        rows, _ambiguous, uncorroborated = backfill.eligible_closes(db, "NVDA", date(2024, 6, 3), date(2024, 6, 14), EVAL)
        by_day = {d: v for d, v, _s in rows}
        assert date(2024, 6, 7) not in by_day   # was 12088.80 / 120.888 written as the as-traded close
        assert uncorroborated == 1
        assert by_day[date(2024, 6, 6)] == pytest.approx(1209.98)


def test_trial_does_not_score_on_a_lone_yahoo_close_whose_basis_is_unbound():
    for db in (_lone_yahoo_presplit(through=date(2024, 6, 14), lone=date(2024, 6, 7)),
               _lone_yahoo_unrecorded(through=date(2024, 6, 14), lone=date(2024, 6, 7),
                                      pulled=evening(date(2024, 6, 14)))):
        closes = ht.load_completed_closes(db, "NVDA", date(2024, 6, 3), date(2024, 6, 14), EVAL)
        assert date(2024, 6, 7) not in closes   # A: 1208.88 vs 131.88 scored -89 % for a +9 % move


def test_momentum_does_not_measure_across_a_lone_yahoo_close_whose_basis_is_unbound():
    for db in (_lone_yahoo_presplit(through=RUN, lone=date(2024, 6, 5)),
               _lone_yahoo_unrecorded(through=RUN, lone=date(2024, 6, 5),
                                      pulled=evening(date(2024, 6, 11)))):
        m = underlying_momentum(db, "NVDA", RUN, as_of_ts=AT_RUN)
        assert m.momentum is None, m.momentum  # A: 125.20 / 1224.40 - 1 = -89.8 %
        assert "2024-06-05" in m.reason


def test_reader_refuses_lone_yahoo_pulled_the_evening_before_a_recorded_split():
    db = _nvda_db()
    db.add_close(date(2024, 6, 7), 1208.88, ny(date(2024, 6, 7), 22), source="yfinance")
    out = _read(db, basis_date=None, as_of_ts=EVAL)
    assert _refused(out, date(2024, 6, 7))      # Yahoo may or may not have divided it yet


def test_ordinary_same_session_yahoo_close_alone_is_not_priced():
    """Control under the TIINGO-only rule: no split anywhere near, pulled on
    the session's own evening, still refused alone -- the split ledger cannot
    show that none was pending at the pull."""
    db = _nvda_db()
    for d in (date(2024, 6, 11), date(2024, 6, 12)):
        db.add_close(d, AS_TRADED[d], evening(d), source="yfinance")
    out = _read(db, basis_date=date(2024, 6, 12), as_of_ts=EVAL)
    assert _refused(out, date(2024, 6, 11)) and _refused(out, date(2024, 6, 12))
    assert out[date(2024, 6, 12)].uncorroborated and not out[date(2024, 6, 12)].ambiguous


def test_ordinary_same_session_yahoo_close_beside_tiingo_prices_exactly_as_tiingo_alone():
    with_yahoo, tiingo_only = _nvda_db(), _nvda_db()
    for db in (with_yahoo, tiingo_only):
        db.tiingo_history(date(2024, 6, 14))
    for d in (date(2024, 6, 11), date(2024, 6, 12)):
        with_yahoo.add_close(d, AS_TRADED[d], evening(d).replace(minute=45), source="yfinance")  # newest pull
    a = _read(with_yahoo, basis_date=date(2024, 6, 12), as_of_ts=EVAL)
    b = _read(tiingo_only, basis_date=date(2024, 6, 12), as_of_ts=EVAL)
    for d in (date(2024, 6, 11), date(2024, 6, 12)):
        assert a[d].usable and a[d].sources == "TIINGO+yfinance"
        assert a[d].value == b[d].value


def test_reader_late_yahoo_beside_tiingo_is_bound_and_a_disagreement_still_refuses():
    db = _nvda_db()
    db.add_close(date(2024, 6, 7), 1208.88, evening(date(2024, 6, 7)))                       # TIINGO
    db.add_close(date(2024, 6, 7), 120.888, evening(date(2024, 6, 14)), source="yfinance")  # late, newest
    out = _read(db, basis_date=date(2024, 6, 14), as_of_ts=EVAL)
    assert out[date(2024, 6, 7)].usable and out[date(2024, 6, 7)].value == pytest.approx(120.888)
    db.add_close(date(2024, 6, 7), 110.0, ny(date(2024, 6, 14), 20), source="yfinance")
    out = _read(db, basis_date=date(2024, 6, 14), as_of_ts=EVAL)
    assert out[date(2024, 6, 7)].ambiguous and not out[date(2024, 6, 7)].usable


# ── C: same-session pull, already adjusted, split recorded later (Codex 6165517813) ──
#
# Friday 06-07's close pulled Friday 22:00 New York, the same session's
# evening, but Yahoo has already divided it by Monday's 10:1 (120.888). The
# split is recorded only on 06-20, after the decision, and TIINGO is absent.
# A same-session pull is no proof of as-traded basis when the split ledger
# could not yet have known about the split.

FRIDAY_LATE = ny(date(2024, 6, 7), 22)


def _same_friday_adjusted(*, through: date) -> FakeDB:
    return _lone_yahoo_unrecorded(through=through, lone=date(2024, 6, 7), pulled=FRIDAY_LATE)


@pytest.mark.parametrize("basis_date", [None, date(2024, 6, 14)])
def test_reader_refuses_same_friday_adjusted_yahoo_with_split_recorded_later(basis_date):
    out = _read(_same_friday_adjusted(through=date(2024, 6, 14)), basis_date=basis_date, as_of_ts=EVAL)
    assert _refused(out, date(2024, 6, 7))      # was 120.888, taken as the as-traded close


def test_callers_do_not_use_a_same_friday_adjusted_yahoo_close():
    rows, _ambiguous, uncorroborated = backfill.eligible_closes(
        _same_friday_adjusted(through=date(2024, 6, 14)), "NVDA", date(2024, 6, 3), date(2024, 6, 14), EVAL)
    assert date(2024, 6, 7) not in {d for d, _v, _s in rows} and uncorroborated == 1
    closes = ht.load_completed_closes(
        _same_friday_adjusted(through=date(2024, 6, 14)), "NVDA", date(2024, 6, 3), date(2024, 6, 14), EVAL)
    assert date(2024, 6, 7) not in closes
    m = underlying_momentum(_same_friday_adjusted(through=RUN), "NVDA", RUN, as_of_ts=AT_RUN)
    assert m.momentum is None and "2024-06-07" in m.reason


# ── exemption: instruments that cannot split (Anik 2026-12-03, "Accept now, exempt later") ──

from store.observations import basis_established, cannot_split  # noqa: E402


@pytest.mark.parametrize(("symbol", "exempt"), [
    ("^VIX", True), ("^GSPC", True), ("CL=F", True), ("cl=f", True), ("EURUSD=X", True),
    ("BTC-USD", True), ("ETH-USD", True), ("SOL-USD", True), ("DX-Y.NYB", True), ("dx-y.nyb", True),
    ("NVDA", False), ("BRK-B", False), ("ATD.TO", False), ("MOG.A", False), ("", False), (None, False),
    # oracle tickers are not Yahoo symbols: BTC/ETH are mini-trust ETFs, SOL is ReneSola, DXY unmapped
    ("BTC", False), ("ETH", False), ("SOL", False), ("DXY", False),
])
def test_cannot_split_is_symbol_shape_only(symbol, exempt):
    assert cannot_split(symbol) is exempt


def test_basis_established_tiingo_always_yahoo_only_for_a_clean_non_splitting_symbol():
    split = [object()]
    assert basis_established("TIINGO") and basis_established("tiingo", symbol="NVDA", splits=split)
    assert not basis_established("yfinance") and not basis_established("yfinance", symbol="NVDA")
    assert basis_established("yfinance", symbol="CL=F") and basis_established("YFinance", symbol="BTC-USD")
    assert not basis_established("yfinance", symbol="CL=F", splits=split)   # contradiction: fail closed


@pytest.mark.parametrize("source", ["", "  ", None, "polygon", "schwab", "unknown", "yahoo", "TIINGO_IEX"])
def test_basis_established_exemption_is_yfinance_only(source):
    # Codex HOLD on #1554 (review 6167618930): a blank or unknown provider
    # never establishes basis, even for a symbol that cannot split.
    assert not basis_established(source, symbol="CL=F")
    assert not basis_established(source, symbol="DX-Y.NYB")


def test_reader_unknown_source_close_of_a_non_splitting_symbol_is_refused():
    db = FakeDB()
    for i, d in enumerate(sorted(AS_TRADED)):
        db.add_close(d, 80.0 + i, evening(d), source="polygon", ticker="CL=F")
    # The reader refuses the provider before any close is priced (second layer
    # behind basis_established's own refusal).
    for sources in (("polygon",), ("",), ("yfinance", "polygon")):
        with pytest.raises(ValueError, match="yfinance/TIINGO sources"):
            read_completed_closes_on_basis(
                db, "CL=F", start=date(2024, 6, 3), end=date(2024, 6, 14),
                boundary=us_listed_close_boundary, sources=sources, as_of_ts=EVAL, basis_date=None)


def _crude_db(*, through: date) -> FakeDB:
    """CL=F: yfinance only (TIINGO's CL=F rows are Colgate and never read)."""
    db = FakeDB()
    for i, d in enumerate(sorted(AS_TRADED)):
        if d <= through:
            db.add_close(d, 80.0 + i, evening(d), source="yfinance", ticker="CL=F")
    return db


def test_reader_yahoo_only_non_splitting_instrument_is_usable():
    out = read_completed_closes_on_basis(
        _crude_db(through=date(2024, 6, 14)), "CL=F", start=date(2024, 6, 3), end=date(2024, 6, 14),
        boundary=us_listed_close_boundary, sources=COMPLETED_CLOSE_SOURCES, as_of_ts=EVAL,
        basis_date=date(2024, 6, 14))
    assert out and all(c.usable for c in out.values())
    assert out[date(2024, 6, 14)].value == pytest.approx(89.0)


def test_reader_non_splitting_symbol_with_a_recorded_split_fails_closed():
    db = _crude_db(through=date(2024, 6, 14))
    # A yfinance split row: TIINGO's CL=F rows are Colgate's and are never read.
    db.add_split(SPLIT, 10.0, ny(date(2024, 6, 7), 20), ticker="CL=F", source="yfinance")
    out = read_completed_closes_on_basis(
        db, "CL=F", start=date(2024, 6, 3), end=date(2024, 6, 14),
        boundary=us_listed_close_boundary, sources=COMPLETED_CLOSE_SOURCES, as_of_ts=EVAL, basis_date=None)
    assert out and all(c.uncorroborated and not c.usable for c in out.values())


def test_momentum_restored_for_a_yahoo_only_future():
    m = underlying_momentum(_crude_db(through=RUN), "CL=F", RUN, as_of_ts=AT_RUN)
    # window 06-05 .. 06-12: the 3rd and 8th sessions, closes 82 and 87
    assert m.momentum == pytest.approx(87.0 / 82.0 - 1.0), m.reason


def test_exemption_does_not_reach_a_yahoo_only_stock():
    db = _crude_db(through=RUN)
    for r in db.raw:
        r["sid"] = "YF:NVDX:close"
    m = underlying_momentum(db, "NVDX", RUN, as_of_ts=AT_RUN)
    assert m.momentum is None and "no TIINGO close" in m.reason


def test_momentum_restored_for_yahoo_only_crypto_and_dollar_index():
    for symbol in ("BTC-USD", "DX-Y.NYB"):
        db = _crude_db(through=RUN)
        for r in db.raw:
            r["sid"] = f"YF:{symbol}:close"
        m = underlying_momentum(db, symbol, RUN, as_of_ts=AT_RUN)
        assert m.momentum == pytest.approx(87.0 / 82.0 - 1.0), (symbol, m.reason)
