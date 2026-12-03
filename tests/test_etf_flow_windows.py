"""``store.etf_flow_windows``: the one read of ETF flow over a window (slice F, PR 1).

Tested at the module's interface against a real SQLite ``raw_series`` shaped
like production (``tests/thirteenf_holdings_support``): the session window
across a holiday, a late vintage left out by ``as_of`` / ``as_of_ts``, the id
tiebreak, the unit label, and identical outputs for the readers moved onto it
(``etf_flow_evidence.known_5d_flows`` and the institutional layer's ETF flow
proxy, plus the market and BTC ETF nodes that still call ``known_5d_flows``).

The "before" readers are frozen verbatim below from main a2ab80d2 so the
parity tests compare against the code this PR replaced, not against itself.
"""

from __future__ import annotations

import itertools
import os
from collections.abc import Iterable
from datetime import date, datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, make_url, text

from analysis.money_flow_engine import etf_flow_evidence, layer_crypto, layer_institutional, layer_market
from analysis.money_flow_engine.types import FlowNode
from store import etf_flow_windows as w
from store.observations import MixedSourceError, Observation, read_window_known_at
from tests import thirteenf_holdings_support as s

SOURCE_ID = 7  # INSTITUTIONAL_FLOWS in the fixture's source_catalog
OTHER_SOURCE_ID = 8

THANKSGIVING = date(2026, 11, 26)
NOV20, NOV23, NOV24, NOV25, NOV27, NOV30 = (
    date(2026, 11, 20), date(2026, 11, 23), date(2026, 11, 24), date(2026, 11, 25),
    date(2026, 11, 27), date(2026, 11, 30),
)


@pytest.fixture()
def engine():
    return s.make_sqlite_engine()


def _store(engine, series_id: str, obs_date: date, value: float, pulled: datetime,
           status: str = "SUCCESS", source_id: int = SOURCE_ID) -> None:
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO raw_series (series_id, source_id, obs_date, value, raw_payload, pull_status, "
            "pull_timestamp) VALUES (:sid, :src, :d, :v, '{}', :st, :ts)"),
            {"sid": series_id, "src": source_id, "d": obs_date, "v": value, "st": status, "ts": pulled})


def _morning_after(d: date, minute: int = 10) -> datetime:
    """The writer's morning slot (05:35 UTC) the day after ``d``; naive = UTC, as griddb."""
    return datetime.combine(d + timedelta(days=1), datetime.min.time()).replace(hour=5, minute=minute)


def _read(engine, **kwargs: Any) -> w.EtfFlowWindow:
    with engine.connect() as conn:
        return w.read_etf_flow_window(conn, **kwargs)


# ── The window counts exchange sessions ────────────────────────────────────


def test_a_session_window_reaches_past_a_holiday_not_a_calendar_span():
    assert THANKSGIVING.weekday() == 3                          # the market is closed that Thursday
    # Five sessions ending Monday 30 November: 30, 27, 25, 24, 23. Five
    # calendar days would stop at the 26th.
    assert w.session_window_start(NOV30, 5) == NOV23
    assert w.session_window_start(NOV27, 2) == NOV25            # skips Thanksgiving
    assert w.session_window_start(date(2026, 11, 28), 1) == NOV27   # a Saturday ends on Friday's session


def test_a_session_window_reads_the_dates_inside_it_and_not_before(engine):
    for d in (NOV20, NOV23, NOV24, NOV25, NOV27, NOV30):
        _store(engine, "ETF_FLOW:SPY:5d", d, float(d.day), _morning_after(d))

    window = _read(engine, as_of=NOV30, sessions=5)

    assert window.start == NOV23 and window.sessions == 5
    assert [v.obs_date for v in window.by_ticker["SPY"]] == [NOV23, NOV24, NOV25, NOV27]   # 30th not held yet
    assert window.latest()["SPY"].value == 27.0


@pytest.mark.parametrize("sessions", [0, -1, 2001])
def test_a_session_count_out_of_range_is_refused(sessions):
    with pytest.raises(ValueError, match="sessions"):
        w.session_window_start(NOV30, sessions)


def test_exactly_one_window_bound_is_required(engine):
    with pytest.raises(ValueError, match="exactly one"):
        _read(engine, as_of=NOV30)
    with pytest.raises(ValueError, match="exactly one"):
        _read(engine, as_of=NOV30, sessions=5, start=NOV20)


# ── One vintage rule ───────────────────────────────────────────────────────


def _first_seen_403_then_revised_to_490(engine) -> None:
    _store(engine, "ETF_FLOW:SPY:5d", NOV20, 403.0, datetime(2026, 11, 20, 15, 0))
    _store(engine, "ETF_FLOW:SPY:5d", NOV20, 490.0, datetime(2026, 11, 24, 5, 10))
    _store(engine, "ETF_FLOW:SPY:5d", NOV23, 380.0, datetime(2026, 11, 25, 5, 10))   # first received the 25th


def test_a_late_vintage_and_a_late_date_are_left_out_by_as_of(engine):
    _first_seen_403_then_revised_to_490(engine)

    before = _read(engine, as_of=NOV23, sessions=5, tickers=["SPY"])
    (held,) = before.by_ticker["SPY"]
    assert (held.obs_date, held.value, held.known_at) == (NOV20, 403.0, NOV20)

    after = _read(engine, as_of=NOV24, sessions=5, tickers=["SPY"])
    (held,) = after.by_ticker["SPY"]                             # the 23rd was not received until the 25th
    assert (held.obs_date, held.value, held.known_at) == (NOV20, 490.0, NOV24)

    later = _read(engine, as_of=NOV25, sessions=5, tickers=["SPY"])
    assert [(v.obs_date, v.value) for v in later.by_ticker["SPY"]] == [(NOV20, 490.0), (NOV23, 380.0)]


def test_as_of_ts_answers_what_was_held_at_that_instant(engine):
    _first_seen_403_then_revised_to_490(engine)
    utc = timezone.utc

    at_five = _read(engine, as_of=NOV24, sessions=5, as_of_ts=datetime(2026, 11, 24, 5, 0, tzinfo=utc))
    at_ten_past = _read(engine, as_of=NOV24, sessions=5, as_of_ts=datetime(2026, 11, 24, 5, 10, tzinfo=utc))

    assert at_five.latest()["SPY"].value == 403.0
    assert at_ten_past.latest()["SPY"].value == 490.0
    with pytest.raises(ValueError, match="timezone-aware"):
        _read(engine, as_of=NOV24, sessions=5, as_of_ts=datetime(2026, 11, 24, 5, 0))


def test_failed_and_partial_rows_are_never_values(engine):
    _store(engine, "ETF_FLOW:SPY:5d", NOV23, 100.0, _morning_after(NOV23))
    _store(engine, "ETF_FLOW:SPY:5d", NOV23, 0.0, _morning_after(NOV23, minute=20), status="FAILED")
    _store(engine, "ETF_FLOW:SPY:5d", NOV24, 7.0, _morning_after(NOV24), status="PARTIAL")
    _store(engine, "ETF_FLOW:QQQ:5d", NOV24, 0.0, _morning_after(NOV24), status="FAILED")

    window = _read(engine, as_of=NOV27, sessions=5)

    assert list(window.by_ticker) == ["SPY"]                    # QQQ has only a failure: not discovered
    assert [(v.obs_date, v.value) for v in window.by_ticker["SPY"]] == [(NOV23, 100.0)]


@pytest.mark.parametrize("values,expected", [((1.0, 2.0), 2.0), ((2.0, 1.0), 1.0)],
                         ids=["higher_value_inserted_last", "lower_value_inserted_last"])
def test_vintages_pulled_at_the_same_instant_resolve_to_the_higher_id(engine, values, expected):
    same_instant = _morning_after(NOV23)
    for value in values:
        _store(engine, "ETF_FLOW:SPY:5d", NOV23, value, same_instant)

    assert _read(engine, as_of=NOV27, sessions=5).latest()["SPY"].value == expected


def test_a_second_source_fails_closed(engine):
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO source_catalog (id, name) VALUES (:i, 'SOMEONE_ELSE')"),
                     {"i": OTHER_SOURCE_ID})
    _store(engine, "ETF_FLOW:SPY:5d", NOV23, 1.0, _morning_after(NOV23))
    _store(engine, "ETF_FLOW:SPY:5d", NOV24, 2.0, _morning_after(NOV24), source_id=OTHER_SOURCE_ID)

    with pytest.raises(MixedSourceError):
        _read(engine, as_of=NOV27, sessions=5)


# ── Units and metrics ──────────────────────────────────────────────────────


def test_every_value_names_its_unit(engine):
    for metric, value in (("5d", 500.0), ("20d", 2_000.0), ("accel", -40.0)):
        _store(engine, f"ETF_FLOW:SPY:{metric}", NOV23, value, _morning_after(NOV23))

    for metric in w.METRICS:
        window = _read(engine, as_of=NOV27, sessions=5, metric=metric)
        (held,) = window.by_ticker["SPY"]
        assert window.unit == held.unit == w.UNITS[metric]
        assert held.metric == metric and held.observation.series_id == f"ETF_FLOW:SPY:{metric}"
        assert "unsigned dollar volume" in window.unit and "USD" in window.unit
        assert window.vintage_rule == w.VINTAGE_RULE
    assert _read(engine, as_of=NOV27, sessions=5, metric="accel").latest()["SPY"].value == -40.0
    assert w.UNITS["5d"] != w.UNITS["20d"] != w.UNITS["accel"]


def test_an_unknown_metric_is_refused(engine):
    with pytest.raises(ValueError, match="metric"):
        _read(engine, as_of=NOV27, sessions=5, metric="1d")
    with pytest.raises(ValueError, match="metric"):
        w.series_id("SPY", "flow")


def test_discovery_reads_only_the_asked_metric(engine):
    _store(engine, "ETF_FLOW:SPY:20d", NOV23, 9.0, _morning_after(NOV23))
    _store(engine, "ETF_FLOW:QQQ:5d", NOV23, 5.0, _morning_after(NOV23))

    assert list(_read(engine, as_of=NOV27, sessions=5).by_ticker) == ["QQQ"]
    assert list(_read(engine, as_of=NOV27, sessions=5, metric="20d").by_ticker) == ["SPY"]


# ── Every argument is checked before the calendar or the database ──────────
#
# The cutoff rule is store.observations.known_at_cutoff, the one the
# per-series read applies. The window read applies it up front, so its answer
# does not depend on whether any series exists.

UTC = timezone.utc
# One populated ETF (SPY 5d); an ETF with no rows (XLK); a metric nothing has.
_WINDOW_CASES: dict[str, dict[str, Any]] = {
    "empty tickers": {"tickers": []},
    "tickers with no series": {"tickers": ["XLK"]},
    "nothing discovered": {"metric": "20d"},
    "populated": {"tickers": ["SPY"]},
    "populated, discovered": {},
}
_OUT_OF_RANGE_TS: list[Any] = [
    datetime(2026, 11, 25, 0, 0, tzinfo=UTC),               # exactly the end of as_of's UTC day
    datetime(2026, 11, 25, 5, 10, tzinfo=UTC),              # the next morning
    datetime(2026, 11, 24, 20, 0, tzinfo=timezone(timedelta(hours=-5))),   # 01:00Z on the 25th
    datetime(2026, 11, 24, 5, 0),                           # naive
    NOV24,                                                  # a date, not an instant
]
_TICKER_ARGS = pytest.mark.parametrize("tickers", [None, [], ["SPY"]], ids=["discover", "empty", "SPY"])


def _window_args(case: str) -> dict[str, Any]:
    return {"as_of": NOV24, "sessions": 5, **_WINDOW_CASES[case]}


def _per_series_error(as_of_ts: Any) -> str:
    """What the per-series reader says about this cutoff, on a series that does exist."""
    engine = s.make_sqlite_engine()
    _first_seen_403_then_revised_to_490(engine)
    with engine.connect() as conn, pytest.raises(ValueError) as exc:
        read_window_known_at(conn, "ETF_FLOW:SPY:5d", as_of=NOV24, lag=None, as_of_ts=as_of_ts)
    return str(exc.value)


@pytest.mark.parametrize("as_of_ts", _OUT_OF_RANGE_TS, ids=repr)
def test_an_out_of_range_as_of_ts_is_refused_alike_whatever_the_window_holds(engine, as_of_ts):
    _first_seen_403_then_revised_to_490(engine)
    expected = _per_series_error(as_of_ts)

    for case in _WINDOW_CASES:
        with pytest.raises(ValueError) as exc:
            _read(engine, **_window_args(case), as_of_ts=as_of_ts)
        assert str(exc.value) == expected, case


def test_a_valid_as_of_ts_reads_each_window_as_before(engine):
    _first_seen_403_then_revised_to_490(engine)
    cut = datetime(2026, 11, 24, 5, 0, tzinfo=UTC)               # before the revision to 490

    reads = {case: _read(engine, **_window_args(case), as_of_ts=cut) for case in _WINDOW_CASES}

    assert reads["empty tickers"].by_ticker == {}
    assert reads["tickers with no series"].by_ticker == {}
    assert reads["nothing discovered"].by_ticker == {}
    for case in ("populated", "populated, discovered"):
        window = reads[case]
        assert list(window.by_ticker) == ["SPY"], case
        with engine.connect() as conn:
            direct = read_window_known_at(conn, "ETF_FLOW:SPY:5d", as_of=NOV24, lag=None,
                                          start=window.start, as_of_ts=cut, id_tiebreak=True)
        assert window.observations()["SPY"] == direct, case
        assert [(v.obs_date, v.value) for v in window.by_ticker["SPY"]] == [(NOV20, 403.0)], case
    # The last instant before the end of as_of's UTC day is still in range.
    last = datetime(2026, 11, 24, 23, 59, 59, 999999, tzinfo=UTC)
    assert _read(engine, as_of=NOV24, sessions=5, as_of_ts=last).latest()["SPY"].value == 490.0


class _NeverCalled:
    """A connection and a calendar that fail the test if the read reaches either."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    def execute(self, *args: Any, **kwargs: Any) -> Any:
        self.calls.append("execute")
        raise AssertionError("the database was read before the arguments were checked")

    def is_market_open(self, day: date) -> bool:
        self.calls.append("calendar")
        raise AssertionError("the calendar was walked before the arguments were checked")


@pytest.fixture()
def never(monkeypatch) -> _NeverCalled:
    stub = _NeverCalled()
    monkeypatch.setattr(w, "is_market_open", stub.is_market_open)
    return stub


@pytest.mark.parametrize("sessions", [True, False, 5.0, 1.5, "5", 0, -1, 2001],
                         ids=lambda v: f"{type(v).__name__}-{v!r}")
@_TICKER_ARGS
def test_a_bad_session_count_is_refused_before_the_calendar_or_the_database(never, sessions, tickers):
    with pytest.raises(ValueError, match="sessions"):
        w.read_etf_flow_window(never, as_of=NOV30, sessions=sessions, tickers=tickers)
    with pytest.raises(ValueError, match="sessions"):
        w.session_window_start(NOV30, sessions)
    assert never.calls == []


@pytest.mark.parametrize("as_of_ts", _OUT_OF_RANGE_TS, ids=repr)
@_TICKER_ARGS
def test_a_bad_cutoff_is_refused_before_the_calendar_or_the_database(never, as_of_ts, tickers):
    with pytest.raises(ValueError, match="as_of_ts"):
        w.read_etf_flow_window(never, as_of=NOV24, sessions=5, tickers=tickers, as_of_ts=as_of_ts)
    with pytest.raises(ValueError, match="as_of_ts"):
        w.read_etf_flow_window(never, as_of=NOV24, start=NOV20, tickers=tickers, as_of_ts=as_of_ts)
    assert never.calls == []


@pytest.mark.parametrize("kwargs, match", [
    ({"metric": "1d", "sessions": 5}, "metric"),
    ({}, "exactly one"),
    ({"sessions": 5, "start": NOV20}, "exactly one"),
    ({"sessions": 5, "tickers": "SPY"}, "one string"),
])
def test_other_bad_arguments_are_refused_before_the_calendar_or_the_database(never, kwargs, match):
    with pytest.raises(ValueError, match=match):
        w.read_etf_flow_window(never, as_of=NOV24, **kwargs)
    assert never.calls == []


# ── The moved readers return what they returned before ─────────────────────
#
# Frozen verbatim from main a2ab80d2:
# analysis/money_flow_engine/etf_flow_evidence.py known_5d_flows and
# analysis/money_flow_engine/layer_institutional.py _build_etf_flow_proxy.


def _legacy_known_5d_flows(
    conn: Any,
    as_of: date,
    start: date,
    tickers: Iterable[str] | None = None,
) -> dict[str, list[Observation]]:
    if tickers is None:
        series_ids = sorted(str(row[0]) for row in conn.execute(
            text(
                "SELECT DISTINCT series_id FROM raw_series "
                "WHERE series_id LIKE :pattern AND obs_date >= :start AND obs_date <= :end "
                "AND pull_status = 'SUCCESS'"
            ),
            {"pattern": "ETF_FLOW:%:5d", "start": start, "end": as_of},
        ).fetchall())
    else:
        series_ids = [f"ETF_FLOW:{ticker}:5d" for ticker in tickers]

    held: dict[str, list[Observation]] = {}
    for series_id in series_ids:
        observations = read_window_known_at(conn, series_id, as_of=as_of, lag=None, start=start)
        if observations:
            held[series_id.split(":")[1]] = observations
    return held


def _legacy_build_etf_flow_proxy(engine, as_of: date) -> FlowNode:
    value: float | None = None
    etf_count = 0
    lookback = as_of - timedelta(days=10)

    try:
        with engine.connect() as conn:
            held = _legacy_known_5d_flows(conn, as_of, lookback)
        if held:
            value = sum(observations[-1].value for observations in held.values())
            etf_count = len(held)
    except Exception:
        pass

    return FlowNode(
        id="etf_flow_proxy",
        label="ETF Flow Proxy",
        layer="institutional",
        value=value,
        confidence="derived",
        source="raw_series:ETF_FLOW:*:5d",
        metadata={"etf_count": etf_count},
    )


TICKERS = ("SPY", "QQQ", "IWM", "IBIT", "GBTC")
FIRST, LAST = date(2026, 10, 26), date(2026, 12, 4)


def _seed_history(engine) -> None:
    """Six weeks of five ETFs as the writer leaves them, with the cases a reader can get wrong.

    Deterministic, no ties on pull_timestamp (the case where the old read was
    undefined): revisions days later, a date first received a week late, a
    weekend-dated legacy row, FAILED zeros, zero values, 20d/accel rows, an
    ETF that stops, and pulls stamped at different hours.
    """
    for n, ticker in enumerate(TICKERS):
        day = FIRST
        while day <= LAST:
            stop = ticker == "IWM" and day > date(2026, 11, 13)
            if day.weekday() < 5 and day != THANKSGIVING and not stop:
                base = 1_000.0 * (n + 1) + day.toordinal() % 97
                pulled = _morning_after(day, minute=10 + n)
                if ticker == "QQQ" and day.day % 7 == 0:
                    pulled += timedelta(days=6)                      # first received a week late
                _store(engine, f"ETF_FLOW:{ticker}:5d", day, base, pulled)
                _store(engine, f"ETF_FLOW:{ticker}:20d", day, 4 * base, pulled)
                _store(engine, f"ETF_FLOW:{ticker}:accel", day, base - 1_000.0, pulled)
                if day.day % 3 == 0:                                 # revised inside the revision window
                    _store(engine, f"ETF_FLOW:{ticker}:5d", day, base + 0.5, pulled + timedelta(days=2, hours=n))
                if day.day % 5 == 0:
                    _store(engine, f"ETF_FLOW:{ticker}:5d", day, 0.0, pulled + timedelta(hours=1), status="FAILED")
                if ticker == "GBTC" and day.day % 4 == 0:
                    _store(engine, f"ETF_FLOW:{ticker}:5d", day, 0.0, pulled + timedelta(days=1, hours=3))
            day += timedelta(days=1)
    _store(engine, "ETF_FLOW:SPY:5d", date(2026, 11, 7), 77.0, datetime(2026, 11, 9, 5, 0))   # a Saturday row


AS_OF_DATES = [FIRST + timedelta(days=i) for i in range((LAST - FIRST).days + 3)]
STARTS = (0, 7, 10, 30)
TICKER_FILTERS = (None, ["SPY"], ["QQQ", "IWM"], ["IBIT", "GBTC", "FBTC"], [])


def test_known_5d_flows_returns_exactly_what_it_did_before(engine):
    _seed_history(engine)
    compared = 0
    with engine.connect() as conn:
        for as_of, back, tickers in itertools.product(AS_OF_DATES, STARTS, TICKER_FILTERS):
            start = as_of - timedelta(days=back)
            before = _legacy_known_5d_flows(conn, as_of, start, tickers)
            after = etf_flow_evidence.known_5d_flows(conn, as_of, start, tickers)
            assert after == before, (as_of, back, tickers)
            compared += sum(len(v) for v in before.values())
    assert compared > 5_000                                          # the fixture is not vacuous


def test_the_institutional_proxy_node_is_identical_before_and_after(engine):
    _seed_history(engine)
    values = set()
    for as_of in AS_OF_DATES:
        before = _legacy_build_etf_flow_proxy(engine, as_of)
        after = layer_institutional._build_etf_flow_proxy(engine, as_of)
        assert after.to_dict() == before.to_dict(), as_of
        values.add(after.value)
    assert None in values and len(values) > 20                       # empty and populated dates both compared


def test_the_institutional_proxy_node_still_withholds_a_mixed_source_read(engine):
    _seed_history(engine)
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO source_catalog (id, name) VALUES (:i, 'SOMEONE_ELSE')"),
                     {"i": OTHER_SOURCE_ID})
    _store(engine, "ETF_FLOW:SPY:5d", NOV23, 1.0, _morning_after(NOV23), source_id=OTHER_SOURCE_ID)

    before = _legacy_build_etf_flow_proxy(engine, NOV27)
    after = layer_institutional._build_etf_flow_proxy(engine, NOV27)
    assert after.to_dict() == before.to_dict()
    assert after.value is None


@pytest.mark.parametrize("module,builder", [
    (layer_market, "_build_etf_flows"),
    (layer_crypto, "_build_btc_etf_flows_node"),
], ids=["market_etf_flows", "crypto_btc_etf_flows"])
def test_the_nodes_still_calling_known_5d_flows_are_unchanged(engine, monkeypatch, module, builder):
    """Not moved in this PR (their numbers change in PR 2), but they read through the adapter."""
    _seed_history(engine)
    monkeypatch.setattr(etf_flow_evidence, "_utc_today", lambda: LAST + timedelta(days=30))
    build = getattr(module, builder)
    for as_of in AS_OF_DATES:
        after = build(engine, as_of)
        with monkeypatch.context() as m:
            m.setattr(module, "known_5d_flows", _legacy_known_5d_flows)
            before = build(engine, as_of)
        assert after.to_dict() == before.to_dict(), as_of


# ── PostgreSQL types (TIMESTAMPTZ receipts, BIGSERIAL ids) ──────────────────


@pytest.fixture()
def pg_engine():
    url = os.environ.get("GRID_TEST_DB_URL")
    if not url:
        pytest.skip("GRID_TEST_DB_URL is required for disposable PostgreSQL proof")
    parsed = make_url(url)
    if parsed.host not in {"localhost", "127.0.0.1"} or "test" not in (parsed.database or ""):
        pytest.fail("the ETF flow window PG contract requires a local disposable test database")

    schema = "etfwin_" + uuid4().hex[:12]
    admin = create_engine(url)
    with admin.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA {schema}"))
    engine = create_engine(url, connect_args={"options": f"-csearch_path={schema}"})
    with engine.begin() as conn:
        for ddl in s.DDL_PG:
            conn.execute(text(ddl))
    s.seed_base(engine)
    yield engine
    engine.dispose()
    with admin.begin() as conn:
        conn.execute(text(f"DROP SCHEMA {schema} CASCADE"))
    admin.dispose()


def test_postgres_applies_the_same_vintage_rule(pg_engine):
    utc = timezone.utc
    _store(pg_engine, "ETF_FLOW:SPY:5d", NOV20, 403.0, datetime(2026, 11, 20, 15, 0, tzinfo=utc))
    _store(pg_engine, "ETF_FLOW:SPY:5d", NOV20, 490.0, datetime(2026, 11, 24, 5, 10, tzinfo=utc))
    tie = datetime(2026, 11, 24, 5, 11, tzinfo=utc)
    _store(pg_engine, "ETF_FLOW:QQQ:5d", NOV23, 2.0, tie)
    _store(pg_engine, "ETF_FLOW:QQQ:5d", NOV23, 1.0, tie)                # same instant, higher id

    assert _read(pg_engine, as_of=NOV23, sessions=5).latest()["SPY"].value == 403.0
    window = _read(pg_engine, as_of=NOV24, sessions=5)
    assert {t: v.value for t, v in window.latest().items()} == {"SPY": 490.0, "QQQ": 1.0}
    assert window.latest()["SPY"].known_at == NOV24
    at_five = _read(pg_engine, as_of=NOV24, sessions=5, as_of_ts=datetime(2026, 11, 24, 5, 0, tzinfo=utc))
    assert {t: v.value for t, v in at_five.latest().items()} == {"SPY": 403.0}
