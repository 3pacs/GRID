"""analysis/m2_d1_custody.py: the five custody conditions of ruling 7820736898, on fixtures.

No database is needed: the PostgreSQL proof of condition 2 is ``tests/test_m2_d1_custody_pg.py``. No bar is read.
"""

from __future__ import annotations

import re
from contextlib import contextmanager
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from analysis import m2_d1_custody as C
from evals.e2v3.d1_outcome import Bar
from ingestion.d1_forward import reader as D1R

V = D1R.V  # the reader's statuses; analysis.d1_visibility is reserved for the producers and the reader

W0 = date(2027, 1, 4)
AT = datetime(2027, 7, 15, 12, 0, tzinfo=UTC)
S = [date(2027, 1, 4), date(2027, 1, 5), date(2027, 1, 6), date(2027, 1, 7)]


class _Result:
    def __init__(self, row):
        self._row = row

    def mappings(self):
        return self

    def one(self):
        return self._row


class FakeEngine:
    """Counts connections; answers the role probe with ``role``."""

    def __init__(self, role=None):
        self.role = {"cu_writer": False, "su_writer": False,
                     **(role or {"cu": "grid_research", "su": "grid_research", "cu_super": False, "su_super": False,
                                 "ro": "on"})}
        self.connects = 0
        self.options = {}

    def execution_options(self, **kw):
        self.options.update(kw)
        return self

    @contextmanager
    def connect(self):
        self.connects += 1
        yield self

    def execute(self, stmt, params=None):
        return _Result(self.role)


def _read(rows, status=V.VISIBLE, stored=None):
    return D1R.Read("k", status, tuple(rows), tuple(stored if stored is not None else rows))


def _row(row_id, close, open_=None, div=0, split=1):
    return {"row_id": row_id, "open": open_, "close": close, "div_cash": div, "split_factor": split}


# ── conditions 1 and 3: what may be asked for ──────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("ids", [["TLT"], ["SPY", "QQQ"], ["SPY-PERMA-0001"], ["spy"], [None]])
def test_non_fund_request_raises_before_any_query(ids) -> None:
    eng = FakeEngine()
    calls = []
    with pytest.raises(C.CustodyError, match="condition 1"):
        C.read_fund_bars(eng, ids, S, at=AT, w0=W0, accepted=["p"], reader=lambda *a: calls.append(a))
    assert eng.connects == 0 and calls == []


@pytest.mark.parametrize(("first", "w0"), [(date(2027, 1, 3), W0), (date(2025, 12, 31), date(2025, 6, 1))])
def test_request_before_w0_or_2026_raises(first, w0) -> None:
    eng = FakeEngine()
    with pytest.raises(C.CustodyError, match="condition 3"):
        C.read_fund_bars(eng, ["SPY"], [first, *S], at=AT, w0=w0, accepted=["p"], reader=lambda *a: {})
    assert eng.connects == 0


def test_custody_never_imports_the_reserved_visibility_module() -> None:
    src = (Path(C.__file__)).read_text(encoding="utf-8")
    assert not re.search(r"(import|from analysis) .*d1_visibility\b", src)
    assert C.VISIBLE == V.VISIBLE == "VISIBLE"


def test_twelve_funds_are_the_capture_list() -> None:
    assert C.FUNDS == ("SPY", "XLB", "XLC", "XLE", "XLF", "XLI", "XLK", "XLP", "XLRE", "XLU", "XLV", "XLY")
    assert C.check_request(["XLU", "SPY", "SPY"], W0, W0) == ("SPY", "XLU")


# ── condition 2: engine, role, version ──────────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("role", [
    {"cu": "grid_d1_writer", "su": "grid_d1_writer", "cu_super": False, "su_super": False, "ro": "on"},
    {"cu": "grid_research", "su": "grid_d1_writer", "cu_super": False, "su_super": False, "ro": "on"},
    {"cu": "postgres", "su": "postgres", "cu_super": True, "su_super": True, "ro": "on"},
    {"cu": "grid_research", "su": "postgres", "cu_super": False, "su_super": True, "ro": "on"},
    {"cu": "grid_research", "su": "grid_research", "cu_super": False, "su_super": False, "ro": "off"},
    {"cu": "grid_research", "su": "grid_research", "cu_super": False, "su_super": False, "ro": "on",
     "cu_writer": True},
    {"cu": "grid_research", "su": "grid_research", "cu_super": False, "su_super": False, "ro": "on",
     "su_writer": True},
])
def test_writer_superuser_or_writable_transaction_is_refused(role) -> None:
    calls = []
    with pytest.raises(C.CustodyError, match="condition 2"):
        C.read_fund_bars(FakeEngine(role), ["SPY"], S, at=AT, w0=W0, accepted=["p"],
                         reader=lambda *a: calls.append(a))
    assert calls == []


def test_reads_go_through_a_read_only_engine_and_the_reader_signature() -> None:
    eng, seen = FakeEngine(), {}

    def reader(engine, ids, first, last, sessions, at, accepted):
        seen.update(engine=engine, ids=ids, first=first, last=last, sessions=list(sessions), at=at, accepted=accepted)
        return {"SPY": {d: _read([_row(10 + i, "100")]) for i, d in enumerate(S)}}
    got = C.read_fund_bars(eng, ["SPY"], S, at=AT, w0=W0, accepted=["prod-1"], reader=reader)
    assert eng.options == {"postgresql_readonly": True}
    assert seen["ids"] == ("SPY",) and seen["first"] == S[0] and seen["last"] == S[-1] and seen["accepted"] == ["prod-1"]
    assert all(b.state == "VISIBLE" for b in got["SPY"].values())


def test_first_stored_is_rows0_of_a_visible_key_never_read_one() -> None:
    revised = _read([_row(7, "101"), _row(9, "999")])
    assert revised.one is None and revised.exclusion  # the reader's own view of a revised key
    fb = C.first_stored("SPY", S[0], revised)
    assert fb.state == "VISIBLE" and fb.bar.close == Decimal(101) and fb.revised


def test_a_later_stored_version_not_yet_visible_is_reported() -> None:
    fb = C.first_stored("SPY", S[0], _read([_row(7, "101")], stored=[_row(7, "101"), _row(8, "102")]))
    assert fb.bar.close == Decimal(101) and fb.revised


@pytest.mark.parametrize("read", [None, _read([], status=D1R.MISSING), _read([_row(1, "1")], status=V.UNPROVEN),
                                  _read([_row(1, "1")], status=V.INCONSISTENT)])
def test_anything_but_a_visible_key_is_unavailable_price(read) -> None:
    fb = C.first_stored("SPY", S[0], read)
    assert fb.state == C.UNAVAILABLE_PRICE and fb.bar is None


# ── returns ─────────────────────────────────────────────────────────────────────────────────────────────────────

def _bars(spec):
    return {d: C.FundBar("SPY", d, "VISIBLE", Bar(open_price=Decimal(o), close=Decimal(c), div_cash=Decimal(dv),
                                                  split_factor=Decimal(sp)))
            for d, (o, c, dv, sp) in spec.items()}


def test_close_to_close_with_dividend_after_entry_and_none_on_entry() -> None:
    bars = _bars({S[0]: ("99", "100", "5", "1"), S[1]: ("100", "100", "1", "1"), S[2]: ("100", "102", "0", "1")})
    tr = C.close_to_close_return(bars, S[0], S[2], S)
    # entry-day dividend ignored; the S[1] dividend is reinvested at its close: 1.01 shares x 102 / 100
    assert tr == Decimal("1.01") * Decimal(102) / Decimal(100) - 1


def test_split_after_entry_counts() -> None:
    bars = _bars({S[0]: ("100", "100", "0", "1"), S[1]: ("50", "50", "0", "2")})
    assert C.close_to_close_return(bars, S[0], S[1], S) == Decimal(0)


def test_a_gap_gives_no_return() -> None:
    bars = _bars({S[0]: ("100", "100", "0", "1"), S[2]: ("100", "101", "0", "1")})
    bars[S[1]] = C.FundBar("SPY", S[1], C.UNAVAILABLE_PRICE)
    assert C.close_to_close_return(bars, S[0], S[2], S) is None


def test_exit_must_follow_entry() -> None:
    with pytest.raises(ValueError):
        C.close_to_close_return({}, S[1], S[1], S)
