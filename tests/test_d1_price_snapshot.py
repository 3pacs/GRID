"""The G15 input snapshot boundary (review finding 3 on #1584): no price after day 0 enters a D1 input.

Synthetic payloads only; no provider, database or outcome is read.
"""

from __future__ import annotations

from datetime import date

import pytest

from analysis import d1_price_snapshot as P
from analysis import d1_selection as S

CAL = S.RegularCalendar()
PREV, DAY0 = date(2015, 3, 9), date(2015, 3, 10)  # Monday, Tuesday


def _sessions(start: date, end: date) -> list[date]:
    out, d = [], start
    while d <= end:
        if CAL.is_open(d):
            out.append(d)
        d = date.fromordinal(d.toordinal() + 1)
    return out


def _payload(req: P.InputRequest, end: date | None = None, scale: float = 1.0) -> list[dict]:
    days = _sessions(req.start, end or req.day0)
    return [{"date": f"{d.isoformat()}T00:00:00.000Z", "close": 10.0 + i, "adjClose": (10.0 + i) * scale,
             "divCash": 0.0, "splitFactor": 1.0} for i, d in enumerate(days)]


@pytest.fixture
def req() -> P.InputRequest:
    return P.input_request("US000000000042", "ABC", PREV, DAY0)


def test_request_ends_at_day0_and_covers_the_volatility_window(req: P.InputRequest) -> None:
    assert req.end == DAY0
    assert req.params()["endDate"] == "2015-03-10"
    window = _sessions(req.start, PREV)
    assert len(window) == P.VOL_CLOSES and window[-1] == PREV


def test_a_payload_ending_at_day0_is_usable(req: P.InputRequest) -> None:
    assert P.payload_errors(req, _payload(req), "US000000000042") == []


def test_any_price_after_day0_is_refused(req: P.InputRequest) -> None:
    later = _payload(req, end=date(2015, 4, 10))  # the +5 and +20 session closes are outcome prices
    errs = P.payload_errors(req, later, "US000000000042")
    assert errs and all("after day 0" in e for e in errs)
    assert len(errs) == len(_sessions(date(2015, 3, 11), date(2015, 4, 10)))


def test_one_extra_session_is_enough_to_refuse(req: P.InputRequest) -> None:
    rows = _payload(req) + [{"date": "2015-03-11", "close": 1.0, "adjClose": 1.0, "divCash": 0.0, "splitFactor": 1.0}]
    assert any("2015-03-11 is after day 0" in e for e in P.payload_errors(req, rows, "US000000000042"))


def test_payload_for_another_company_on_the_same_ticker_is_refused(req: P.InputRequest) -> None:
    errs = P.payload_errors(req, _payload(req), "US000000000099")
    assert any("permanent id" in e for e in errs)


def test_request_needs_a_permanent_id() -> None:
    with pytest.raises(ValueError, match="permanent id"):
        P.input_request("", "ABC", PREV, DAY0)


@pytest.mark.parametrize("prev, day0", [(DAY0, DAY0), (DAY0, PREV), (date(2015, 3, 8), DAY0)])
def test_request_refuses_bad_sessions(prev: date, day0: date) -> None:
    with pytest.raises(ValueError):
        P.input_request("US000000000042", "ABC", prev, day0)


@pytest.mark.parametrize("mutate, needle", [
    (lambda rows: rows.__setitem__(0, {**rows[0], "adjClose": float("nan")}), "adjClose"),
    (lambda rows: rows.__setitem__(0, {**rows[0], "adjClose": 0.0}), "adjClose"),
    (lambda rows: rows.append(dict(rows[-1])), "duplicate date"),
    (lambda rows: rows.append({**rows[-1], "date": "2015-03-07"}), "not a regular session"),
    (lambda rows: rows.pop(), "no row for 2015-03-10"),
    (lambda rows: rows.insert(0, {**rows[0], "date": "2014-01-02"}), "before the window start"),
])
def test_payload_defects_are_refused(req: P.InputRequest, mutate, needle: str) -> None:
    rows = _payload(req)
    mutate(rows)
    assert any(needle in e for e in P.payload_errors(req, rows, "US000000000042"))


def test_digest_is_keyed_by_permanent_id_and_order_free(req: P.InputRequest) -> None:
    other = P.input_request("US000000000099", "ABC", PREV, DAY0)
    a = P.snapshot_digest([(req, _payload(req)), (other, _payload(other, scale=2.0))])
    b = P.snapshot_digest([(other, list(reversed(_payload(other, scale=2.0)))), (req, _payload(req))])
    assert a == b
    swapped = P.snapshot_digest([(req, _payload(req, scale=2.0)), (other, _payload(other))])
    assert swapped != a


def test_ratio_is_invariant_to_a_later_uniform_adjustment(req: P.InputRequest) -> None:
    # A dividend or split after day 0 multiplies every earlier adjClose by one factor (exception §2.3).
    assert P.day0_ratio(req, _payload(req)) == pytest.approx(P.day0_ratio(req, _payload(req, scale=0.9731)), rel=1e-12)
