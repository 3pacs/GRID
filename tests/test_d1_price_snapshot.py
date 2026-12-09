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
    pid = "US000000000042"
    assert P.day0_ratio(req, _payload(req), pid) == pytest.approx(
        P.day0_ratio(req, _payload(req, scale=0.9731), pid), rel=1e-12)


def test_ratio_is_refused_unless_the_payload_is_usable(req: P.InputRequest) -> None:
    # Review of #1584 (N2, probe Q3): a duplicate day-0 row or a post-day-0 row must never feed the ratio.
    rows = _payload(req)
    rows.append({**rows[-1], "adjClose": 999.0})
    with pytest.raises(ValueError, match="duplicate date"):
        P.day0_ratio(req, rows, "US000000000042")
    with pytest.raises(ValueError, match="after day 0"):
        P.day0_ratio(req, _payload(req, end=date(2015, 4, 10)), "US000000000042")
    with pytest.raises(ValueError, match="permanent id"):
        P.day0_ratio(req, _payload(req), "US000000000099")


def test_day0_is_the_first_or_second_session_after_p_prev() -> None:
    # Review of #1584 (N2, probe Q2): §5.1 puts day 0 one or two sessions after P-1, never further.
    assert P.input_request("US000000000042", "ABC", date(2015, 3, 9), date(2015, 3, 10)).day0 == date(2015, 3, 10)
    assert P.input_request("US000000000042", "ABC", date(2015, 3, 6), date(2015, 3, 10)).day0 == date(2015, 3, 10)
    for prev in (date(2015, 3, 5), date(2014, 3, 10)):
        with pytest.raises(ValueError, match="first or second session"):
            P.input_request("US000000000042", "ABC", prev, date(2015, 3, 10))


@pytest.mark.parametrize("raw, ok", [
    ("2015-03-10", True), ("2015-03-10T00:00:00.000Z", True),
    ("2015-03-10junk", False), ("2015-03-10 00:00", False), ("2015-3-10", False), (None, False),
])
def test_row_dates_are_strict_iso(raw: object, ok: bool) -> None:
    assert (P._row_date({"date": raw}) is not None) is ok


def test_only_canonical_fields_are_kept_and_hashed(req: P.InputRequest) -> None:
    # Review of #1584 (N3, probe Q4): the stored snapshot is exactly the hashed rows.
    base = _payload(req)
    raw = [{**r, "open": 1.0, "high": 2.0, "low": 0.5, "volume": 123, "adjOpen": 1.0} for r in base]
    kept = P.canonical_payload(list(reversed(raw)))
    assert all(tuple(r) == P.PAYLOAD_FIELDS for r in kept)
    assert kept == P.canonical_payload(base)
    assert [r["date"] for r in kept] == sorted(r["date"] for r in base)
    assert P.snapshot_digest([(req, raw)]) == P.snapshot_digest([(req, kept)])


def test_the_day0_rule_is_per_request_not_per_snapshot() -> None:
    # Review of #1584 (N1, probes Q1/Q1b): a later event of the same issuer legitimately holds an
    # earlier event's +5 and +20 closes in its own window, because they are in its past. The rule
    # is that no event's request holds a price after its own day 0; outcomes come from the outcome
    # read, never from this snapshot.
    pid = "US000000000042"
    e1 = P.input_request(pid, "ABC", PREV, DAY0)
    # Contract §5.1 horizons: entry is the open of the session after day 0; exits +5 and +20 sessions later.
    entry, plus5, plus20 = date(2015, 3, 11), date(2015, 3, 18), date(2015, 4, 9)
    assert len(_sessions(entry, plus5)) == 6 and len(_sessions(entry, plus20)) == 21
    e2 = P.input_request(pid, "ABC", date(2015, 6, 4), date(2015, 6, 5))  # one quarter later
    rows = _payload(e2)
    assert P.payload_errors(e2, rows, pid) == []
    assert {entry.isoformat(), plus5.isoformat(), plus20.isoformat()} <= {r["date"][:10] for r in rows}
    assert any("after day 0" in e for e in P.payload_errors(e1, _payload(e1, end=plus20), pid))
