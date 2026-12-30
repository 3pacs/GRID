"""Forward-D1 price capture (GRID #1129): the pure parts of ``ingestion/d1_forward/price_capture.py`` and rule 7's
maturing capture in ``analysis/d1_forward_rules.py``. No network, no database."""

from __future__ import annotations

import gzip
import hashlib
import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from analysis import d1_forward_rules as R
from analysis import d1_selection as S
from analysis import d1_visibility as V
from analysis import smallcap_universe as U
from ingestion.d1_forward import price_capture as PC
from tests.d1_forward_support import (
    TIINGO_HEADER,
    FakeTiingo,
    WeekdayCalendar,
    tiingo_line,
)

CAL = WeekdayCalendar()
P1, P2, P3, P4 = "US000000000101", "US000000000102", "US000000000103", "US000000000104"
META = [
    {"permaTicker": P1, "ticker": "alfa", "name": "Alfa Corp", "isActive": True, "isADR": False, "sector": ""},
    {"permaTicker": P2, "ticker": "brav", "name": "Bravo Holdings ADR", "isActive": True, "isADR": True},
    {"permaTicker": P3, "ticker": "char", "name": "Charlie Inc", "isActive": False, "isADR": False},
    {"permaTicker": P4, "ticker": "delt-u", "name": "Delta Acquisition Corp - Units", "isActive": True,
     "isADR": False},
]


def et(*a: int) -> datetime:
    return datetime(*a, tzinfo=S.ET)


# ------------------------------------------------------------------------------------------------ sessions


@pytest.mark.parametrize(("now", "want"), [
    (et(2027, 3, 3, 18, 0), date(2027, 3, 3)),     # 18:00 on a session: that session
    (et(2027, 3, 3, 17, 59), date(2027, 3, 2)),    # before 18:00: the session before
    (et(2027, 3, 3, 2, 0), date(2027, 3, 2)),
    (et(2027, 3, 6, 12, 0), date(2027, 3, 5)),     # Saturday: Friday
    (et(2027, 3, 8, 9, 0), date(2027, 3, 5)),      # Monday morning: Friday
])
def test_the_capture_session_is_the_last_whose_1800_has_passed(now, want):
    assert PC.capture_session(now.astimezone(UTC), CAL) == want


def test_sessions_between_and_the_deadline():
    assert PC.sessions_between(date(2027, 3, 4), date(2027, 3, 9), CAL) == [
        date(2027, 3, 4), date(2027, 3, 5), date(2027, 3, 8), date(2027, 3, 9)]
    assert PC.deadline(date(2027, 3, 4)) == et(2027, 3, 4, 20, 0).astimezone(UTC)


# ------------------------------------------------------------------------------------------------ company list


def test_company_records_keep_the_served_fields_and_tag():
    recs = PC.company_records(json.dumps(META).encode())
    assert recs[0] == {"t": "tc", "permaTicker": P1, "ticker": "alfa", "name": "Alfa Corp", "isActive": True,
                       "isADR": False}
    assert all(set(r) == {"t", *PC.COMPANY_FIELDS} for r in recs)
    got = {c.perma: c for c in PC.companies(recs)}
    assert [p for p, c in got.items() if c.included and c.active] == [P1]
    assert got[P1].ticker == "ALFA" and not got[P2].included and not got[P4].included and not got[P3].active


@pytest.mark.parametrize("bad", [
    [],
    [META[0], META[0]],
    [{**META[0], "permaTicker": "US1"}],
    [{**META[0], "isActive": 1}],
    [{**META[0], "ticker": ["alfa"]}],
    ["not an object"],
])
def test_company_records_refuse_a_bad_list(bad):
    with pytest.raises(U.UniverseError):
        PC.company_records(json.dumps(bad).encode())


def test_the_snapshot_row_hashes_its_canonical_body_and_is_deterministic():
    recs = PC.company_records(json.dumps(META).encode())
    t = datetime(2027, 3, 3, 23, 1, tzinfo=UTC)
    a = PC.snapshot_row(recs, date(2027, 3, 3), t)
    b = PC.snapshot_row(list(reversed(recs)) + recs[:1], date(2027, 3, 3), t)
    assert a == b  # read order and a repeated record never change the version
    body = gzip.decompress(a["body"])
    assert body == V.snapshot_body(recs) and a["body_sha256"] == hashlib.sha256(body).hexdigest()
    assert a["n_records"] == 4 and a["kind"] == "company_list"
    assert a["source_query_sha256"] == hashlib.sha256(PC.SOURCE_QUERY.encode()).hexdigest()


# ------------------------------------------------------------------------------------------------ bars


def _file(*lines: str) -> bytes:
    return ("\n".join([TIINGO_HEADER, *lines]) + "\n").encode()


def test_bars_are_read_exactly_from_the_served_text():
    raw = _file(tiingo_line(date(2027, 3, 2), "10.10", "9.95", "1500", "0.0", "1.0"),
                tiingo_line(date(2027, 3, 3), "21.0300", "", "0", "0.25", "2.0"))
    a, b = PC.parse_bars(raw, date(2027, 3, 1), date(2027, 3, 3))
    assert (a.session, a.open, a.close, a.volume) == (date(2027, 3, 2), Decimal("9.95"), Decimal("10.10"),
                                                       Decimal(1500))
    assert b.open is None and b.close == Decimal("21.0300") and b.div_cash == Decimal("0.25")
    assert b.split_factor == Decimal("2.0") and b.volume == 0
    row = PC.bar_row(P1, b, "a" * 64, datetime(2027, 3, 3, 23, tzinfo=UTC))
    assert V.row_sha256("d1_price_bars", row) == V.row_sha256("d1_price_bars", {**row, "close": Decimal("21.03")})


def test_a_blank_close_is_read_as_none():
    raw = _file(tiingo_line(date(2027, 3, 2), "", "9.95"))
    assert PC.parse_bars(raw, date(2027, 3, 1), date(2027, 3, 3))[0].close is None


@pytest.mark.parametrize("raw", [
    _file(tiingo_line(date(2027, 3, 4), "10")),                                   # after the range
    _file(tiingo_line(date(2027, 3, 3), "10"), tiingo_line(date(2027, 3, 2), "10")),  # out of order
    _file("2027-03-02,10,10,10,10,,10,10,10,10,,0,1"),                            # blank volume
    b"date,close\n2027-03-02,10\n",                                                # not Tiingo's daily file
    _file(tiingo_line(date(2027, 3, 2), "1e999")),                                 # not finite
])
def test_a_file_that_is_not_the_daily_file_is_refused(raw):
    with pytest.raises((U.UniverseError, ValueError)):
        PC.parse_bars(raw, date(2027, 3, 1), date(2027, 3, 3))


def test_also_entries_are_checked():
    got = PC.parse_also([{"id": P1, "from": "2027-02-01"}, {"id": "XLRE", "from": "2026-12-01"}])
    assert [(t.id, t.first, t.kind) for t in got] == [(P1, date(2027, 2, 1), "also"), ("XLRE", date(2026, 12, 1),
                                                                                        "also")]
    with pytest.raises(PC.CaptureError, match="forward floor"):
        PC.parse_also([{"id": P1, "from": "2025-12-31"}])
    with pytest.raises(PC.CaptureError, match="not a permanent id"):
        PC.parse_also([{"id": "spy|x", "from": "2027-02-01"}])


def test_no_price_before_the_forward_floor_is_ever_asked_for(tmp_path: Path):
    fake = FakeTiingo(META, {})
    with pytest.raises(PC.CaptureError, match="forward floor"):
        PC.capture(object(), fake, tmp_path, mode="warmup", start=date(2025, 12, 31))
    with pytest.raises(PC.CaptureError, match="forward floor"):
        PC.capture(object(), fake, tmp_path, mode="warmup", start=None)
    with pytest.raises(PC.CaptureError, match="unknown mode"):
        PC.capture(object(), fake, tmp_path, mode="history")
    assert fake.asked == [] and PC.FORWARD_FLOOR == date(2026, 1, 1)


def test_the_funds_are_the_sector_table_and_spy():
    assert sorted(PC.FUNDS) == ["SPY", "XLB", "XLC", "XLE", "XLF", "XLI", "XLK", "XLP", "XLRE", "XLU", "XLV", "XLY"]


# ------------------------------------------------------------------------------------------------ rule 7


def _cap(run: str, started: datetime, status: str = "OK", mode: str = "daily", scheduled: bool = True) -> R.Capture:
    return R.Capture(run, mode, started.astimezone(UTC), status, scheduled)


def test_the_maturing_capture_is_the_first_daily_run_after_2000_on_the_exit_session():
    caps = [
        _cap("a", et(2027, 3, 3, 18, 10)),                    # before 20:00 on the exit session
        _cap("b", et(2027, 3, 3, 21, 0), "FAILED"),          # failed: matures nothing
        _cap("c", et(2027, 3, 4, 9, 0), mode="warmup"),      # not a daily capture
        _cap("h", et(2027, 3, 4, 10, 0), scheduled=False),   # started by hand: not a scheduled capture
        _cap("e", et(2027, 3, 4, 19, 20)),
        _cap("d", et(2027, 3, 4, 18, 10), "PARTIAL"),        # stored only some bars: it has run
    ]
    assert R.maturing_capture(caps, date(2027, 3, 3), CAL).run_id == "d"
    assert R.maturing_capture(caps[:4], date(2027, 3, 3), CAL) is None
    with pytest.raises(ValueError, match="not a regular session"):
        R.maturing_capture(caps, date(2027, 3, 6), CAL)


def test_a_capture_reads_back_from_its_run_end_record():
    rec = {"run_id": "x", "mode": "daily", "started_db": "2027-03-04T23:10:00.000000Z", "status": "OK"}
    assert R.Capture.from_record(rec) == R.Capture("x", "daily", datetime(2027, 3, 4, 23, 10, tzinfo=UTC), "OK")
    assert R.Capture.from_record({**rec, "scheduled": True}).scheduled is True
    assert R.Capture.from_record({**rec, "scheduled": "yes"}).scheduled is False  # only a JSON true counts


def test_also_ids_are_deduplicated_keeping_the_earliest_start():
    a = PC.Target("SPY", date(2027, 3, 1), "fund")
    b = PC.Target("SPY", date(2027, 1, 4), "also")
    c = PC.Target("XLB", date(2027, 3, 1), "fund")
    assert PC.unique_targets([a, c, b]) == [PC.Target("SPY", date(2027, 1, 4), "fund"), c]


def test_the_list_is_read_exactly_as_the_pinned_small_cap_module_reads_it(tmp_path: Path):
    meta = tmp_path / "meta.json"
    meta.write_text(json.dumps(META))
    assert PC.companies_from_rows(META) == U.load_companies(meta)
    assert PC.companies(PC.company_records(json.dumps(META).encode())) == U.load_companies(meta)
