"""The G15 input snapshot boundary (review finding 3 on #1584): no price after day 0 enters a D1 input.

Synthetic payloads only; no provider, database or outcome is read.
"""

from __future__ import annotations

from datetime import date

import hashlib
import json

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
    # Review of #1587, note 1: a "T" followed by anything but midnight is not a served date.
    ("2015-03-10Tjunk", False), ("2015-03-10T12:00:00.000Z", False), ("2015-03-10T00:00:00Z", True),
    ("+015-03-10", False), ("2015-03-1\u0661", False),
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
    assert [r["date"] for r in kept] == sorted(r["date"][:10] for r in base)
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


# --- The named generation (exception §2.2): rows come from a sealed price file, fenced to the request. ---

def _file_text(req: P.InputRequest, end: date, blank_on: date | None = None, before: int = 30) -> str:
    """A synthetic generation price file from ``before`` sessions ahead of the window to ``end``."""
    first = date.fromordinal(req.start.toordinal() - before)
    lines = [P.FILE_HEADER]
    for i, d in enumerate(_sessions(first, end)):
        c = 10.0 + i
        if d == blank_on:
            lines.append(f"{d.isoformat()},,{c},{c},{c},1000,,{c},{c},{c},1000,0.0,1.0")
        else:
            lines.append(f"{d.isoformat()},{c},{c},{c},{c},1000,{c},{c},{c},{c},1000,0.0,1.0")
    return "\n".join(lines) + "\n"


def test_file_rows_are_fenced_to_the_request(req: P.InputRequest) -> None:
    # The file holds the +5 and +20 closes and earlier history; only the request's rows come out.
    rows = P.file_input_rows(req, _file_text(req, end=date(2015, 4, 10)))
    dates = [r["date"] for r in rows]
    assert dates[0] == req.start.isoformat() and dates[-1] == DAY0.isoformat()
    assert len(rows) == P.VOL_CLOSES + 1
    assert tuple(rows[0]) == P.PAYLOAD_FIELDS
    assert P.payload_errors(req, rows, "US000000000042") == []
    assert P.day0_ratio(req, rows, "US000000000042") == pytest.approx(rows[-1]["adjClose"] / rows[-2]["adjClose"])


def test_lines_outside_the_request_are_never_parsed(req: P.InputRequest) -> None:
    # A malformed line after day 0 or before the window cannot raise or leak: it is skipped unparsed.
    text = _file_text(req, end=DAY0)
    text = text.replace(P.FILE_HEADER + "\n", P.FILE_HEADER + "\n2009-01-02,garbage\n") + "2015-03-11,not,a,row\n"
    rows = P.file_input_rows(req, text)
    assert P.payload_errors(req, rows, "US000000000042") == []


def test_a_blank_price_inside_the_request_is_refused_not_hidden(req: P.InputRequest) -> None:
    rows = P.file_input_rows(req, _file_text(req, end=DAY0, blank_on=PREV))
    errs = P.payload_errors(req, rows, "US000000000042")
    assert any("2015-03-09" in e or "row" in e for e in errs)
    assert any("adjClose is missing" in e for e in errs) and any("close is missing" in e for e in errs)
    with pytest.raises(ValueError):
        P.day0_ratio(req, rows, "US000000000042")


def test_a_file_from_another_source_is_refused(req: P.InputRequest) -> None:
    with pytest.raises(ValueError, match="unexpected header"):
        P.file_input_rows(req, "date,close,adjClose\n2015-03-10,1,1\n")
    with pytest.raises(ValueError, match="unexpected header"):
        P.file_input_rows(req, "")


def test_a_short_line_inside_the_request_is_refused(req: P.InputRequest) -> None:
    text = _file_text(req, end=DAY0).replace(f"{DAY0.isoformat()},", f"{DAY0.isoformat()},1,2\n#", 1)
    rows = P.file_input_rows(req, text)
    assert any("adjClose is missing" in e for e in P.payload_errors(req, rows, "US000000000042"))


@pytest.mark.parametrize("field, value, needle", [
    ("divCash", None, "divCash is missing"), ("divCash", -0.1, "divCash is missing"),
    ("splitFactor", 0.0, "splitFactor is missing"), ("splitFactor", float("inf"), "splitFactor is missing"),
    ("close", None, "close is missing"),
])
def test_action_fields_and_close_must_be_readable(req: P.InputRequest, field: str, value, needle: str) -> None:
    # Review of #1587, note 3: the action fields that identify a dividend or split are required, not optional.
    rows = _payload(req)
    rows[3] = {**rows[3], field: value}
    assert any(needle in e for e in P.payload_errors(req, rows, "US000000000042"))


def test_canonical_rows_normalise_dates(req: P.InputRequest) -> None:
    # Review of #1587, note 3: the same row served as JSON or read from the file hashes the same.
    served = _payload(req)
    as_file = [{**r, "date": r["date"][:10]} for r in served]
    assert P.canonical_payload(served) == P.canonical_payload(as_file)
    assert P.snapshot_digest([(req, served)]) == P.snapshot_digest([(req, as_file)])


def test_digest_names_the_generation(req: P.InputRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    a = P.snapshot_digest([(req, _payload(req))])
    monkeypatch.setattr(P, "GENERATION", "g-0000000000000000")
    assert P.snapshot_digest([(req, _payload(req))]) != a


def test_named_version_constants() -> None:
    assert P.GENERATION == "g-55610e7331c3126c"
    assert len(P.PANEL_MANIFEST_SHA256) == 64 and int(P.PANEL_MANIFEST_SHA256, 16) >= 0
    assert P.FILE_HEADER.split(",")[0] == "date" and {"adjClose", "divCash", "splitFactor"} <= set(P.FILE_HEADER.split(","))


# --- Review of #1645 (finding 6): line splitting, unreadable dates, a complete window; finding 7: the pin. ---

def test_only_newline_separates_lines(req: P.InputRequest) -> None:
    # str.splitlines() would also split on \x1e and similar: a crafted physical line dated after day 0 could
    # then yield an in-window row. Splitting on "\n" only keeps that whole line after day 0, so it is skipped.
    text = _file_text(req, end=DAY0) + "2015-03-11,1,1,1,1,1,1,1,1,1,1,0.0,1.0\x1e2015-03-10,9,9,9,9,1,9,9,9,9,1,0.0,1.0\n"
    rows = P.file_input_rows(req, text)
    assert [r["date"] for r in rows].count(DAY0.isoformat()) == 1
    assert P.payload_errors(req, rows, "US000000000042") == []


@pytest.mark.parametrize("bad", ["garbage", " 2015-03-05,1,1,1,1,1,1,1,1,1,1,0.0,1.0", "2015-3-5,1"])
def test_a_line_with_no_readable_date_is_refused(req: P.InputRequest, bad: str) -> None:
    rows = P.file_input_rows(req, _file_text(req, end=DAY0) + bad + "\n")
    assert any("no ISO date" in e for e in P.payload_errors(req, rows, "US000000000042"))


def test_a_gap_in_the_volatility_window_is_refused(req: P.InputRequest) -> None:
    rows = [r for r in _payload(req) if r["date"][:10] != "2015-02-02"]
    errs = P.payload_errors(req, rows, "US000000000042")
    assert errs == ["payload has no row for 2015-02-02"]


def _manifest(entries: dict) -> bytes:
    return json.dumps({"complete": True, "files": entries}, indent=2).encode()


def test_generation_file_errors_checks_the_pin_and_the_file(monkeypatch: pytest.MonkeyPatch) -> None:
    body = b"date,close\n"
    entry = {"prices/US000000000042.csv": {"bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()}}
    mbytes = _manifest(entry)
    assert P.generation_file_errors(mbytes, "prices/US000000000042.csv", body) == [
        "the manifest is not the named generation's (sha256 differs from PANEL_MANIFEST_SHA256)"]
    monkeypatch.setattr(P, "PANEL_MANIFEST_SHA256", hashlib.sha256(mbytes).hexdigest())
    assert P.generation_file_errors(mbytes, "prices/US000000000042.csv", body) == []
    assert P.generation_file_errors(mbytes, "prices/US000000000042.csv", body + b"x") == [
        "prices/US000000000042.csv: size differs from the manifest",
        "prices/US000000000042.csv: sha256 differs from the manifest"]
    assert P.generation_file_errors(mbytes, "prices/US000000000099.csv", body) == [
        "the named generation's manifest does not list prices/US000000000099.csv"]


def test_the_skipped_session_before_a_second_session_day0_is_required() -> None:
    # Review N1 on #1645 at 46cb564e: when day 0 is the second session after P-1, the session in between
    # (before O, not used by the ranking) must be in the rows, so the rows and the digest cannot depend on
    # whether a caller kept it, and its divCash/splitFactor count toward the §2.7 ex-date report.
    req2 = P.input_request("US000000000042", "ABC", PREV, date(2015, 3, 11))
    skipped = date(2015, 3, 10)
    assert P.required_sessions(req2) == [*_sessions(req2.start, PREV), skipped, date(2015, 3, 11)]
    full = _payload(req2)
    assert P.payload_errors(req2, full, "US000000000042") == []
    without = [r for r in full if r["date"][:10] != skipped.isoformat()]
    assert P.payload_errors(req2, without, "US000000000042") == ["payload has no row for 2015-03-10"]
    rows = P.file_input_rows(req2, _file_text(req2, end=date(2015, 3, 20)))
    assert [r["date"][:10] for r in rows][-2:] == ["2015-03-10", "2015-03-11"]
    assert P.payload_errors(req2, rows, "US000000000042") == []


def test_required_sessions_for_a_first_session_day0_is_window_then_day0(req: P.InputRequest) -> None:
    assert P.required_sessions(req) == [*_sessions(req.start, PREV), DAY0]


@pytest.mark.parametrize("p_prev, day0, between", [
    (date(2015, 4, 2), date(2015, 4, 6), []),                      # Good Friday 2015 between: day 0 is the first session
    (date(2015, 4, 2), date(2015, 4, 7), [date(2015, 4, 6)]),      # ... and the second
    (date(2015, 11, 25), date(2015, 11, 30), [date(2015, 11, 27)]),  # Thanksgiving, then the day after, skipped
    (date(2012, 10, 26), date(2012, 10, 31), []),                    # the 2012-10-29/30 closure: day 0 first session
    (date(2012, 10, 26), date(2012, 11, 1), [date(2012, 10, 31)]),   # ... and the second
])
def test_required_sessions_step_over_holidays(p_prev: date, day0: date, between: list[date]) -> None:
    r = P.input_request("US000000000042", "ABC", p_prev, day0)
    assert P.required_sessions(r)[-len(between) - 1:] == [*between, day0]
    text = _file_text(r, end=date(2015, 12, 31))
    rows = P.file_input_rows(r, text)
    assert [x["date"][:10] for x in rows] == [d.isoformat() for d in P.required_sessions(r)]
    assert P.payload_errors(r, rows, "US000000000042") == []
