"""Hyperliquid puller: hourly funding summed per finished UTC day, no trading signals.

Row shapes were copied from live answers on 2026-12-29; no test touches the network.
"""

from __future__ import annotations

import inspect
import json
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

import psycopg2
import pytest
import requests
from sqlalchemy.exc import OperationalError

from ingestion.altdata import hyperliquid_puller as hl
from ingestion.smart_scheduler import PULLER_REGISTRY, _classify_outcome
from normalization.entity_map import SEED_MAPPINGS
from scripts.hermes_fixers import _classify_pull_failure
from tests.test_puller_write_contract_20261104 import FakeConn, FakeEngine, _bare

NOW = datetime(2026, 12, 29, 12, 0, tzinfo=timezone.utc)
TODAY = NOW.date()
YESTERDAY = TODAY - timedelta(days=1)


class _Conn(FakeConn):
    """FakeConn plus the database clock."""

    def execute(self, stmt, params=None):
        if "clock_timestamp" in str(stmt):
            self.statements.append((str(stmt), {}))
            return SimpleNamespace(scalar=lambda: NOW)
        return super().execute(stmt, params)


class _Clock(datetime):
    @classmethod
    def now(cls, tz=None):
        return NOW


def _row(day: date, hour: int, rate: str = "0.0000125", coin: str = "BTC", late_ms: int = 58) -> dict:
    return {"coin": coin, "fundingRate": rate, "premium": "-0.0003",
            "time": hl.day_start_ms(day) + hour * 3_600_000 + late_ms}


def _day(day: date, rate: str = "0.0000125", coin: str = "BTC", hours: int = 24) -> list[dict]:
    return [_row(day, h, rate, coin) for h in range(hours)]


def _contexts(coins=hl.HL_COINS) -> list:
    ctx = {"funding": "0.0000125", "openInterest": "2.0", "markPx": "50.0", "oraclePx": "50.1", "dayNtlVlm": "9"}
    return [{"universe": [{"name": c} for c in coins]}, [dict(ctx) for _ in coins]]


def _pull(answer, stored=(), days_back=1, **kw):
    """Run pull_all with ``answer(payload)`` as the API. Returns (result, conn, requests made)."""
    engine = FakeEngine(_Conn())
    puller = _bare(hl.HyperliquidPuller, engine)
    sent: list[dict] = []

    def post(payload):
        sent.append(payload)
        out = answer(payload)
        if isinstance(out, Exception):
            raise out
        return out

    with patch.object(puller, "_post", side_effect=post), \
         patch.object(puller, "_get_existing_dates", return_value=set(stored)), \
         patch.object(hl, "datetime", _Clock), patch.object(hl.time, "sleep"):
        return puller.pull_all(days_back=days_back, **kw), engine.conn, sent


def _good(payload):
    if payload["type"] == "metaAndAssetCtxs":
        return _contexts()
    return _day(YESTERDAY, coin=payload["coin"])


def _funding_rows(conn):
    return [r for r in conn.inserts() if str(r["sid"]).endswith("funding_1d")]


# ── the day's arithmetic ────────────────────────────────────────────────

def test_a_day_is_the_sum_of_its_24_hourly_rates():
    days, unusable = hl.complete_days(_day(YESTERDAY), "BTC")
    assert unusable == {}
    assert list(days) == [YESTERDAY] and sum(rate for _, rate in days[YESTERDAY]) == pytest.approx(0.0003)  # 0.03 % a day


def test_the_midnight_settlement_belongs_to_the_day_it_is_stamped_in():
    rows = _day(YESTERDAY) + [_row(TODAY, 0, "0.01")]
    assert hl.complete_days(rows, "BTC") == (
        {YESTERDAY: [(r["time"], 0.0000125) for r in _day(YESTERDAY)]}, {TODAY: "1 of 24 funding settlements"})


def test_another_coins_answer_is_rejected():
    with pytest.raises(ValueError):
        hl.complete_days(_day(YESTERDAY, coin="ETH"), "BTC")


@pytest.mark.parametrize("bad", [
    _row(YESTERDAY, 5, "nan"),
    _row(YESTERDAY, 5, "0.05"),
    {**_row(YESTERDAY, 5), "fundingRate": None},
    {k: v for k, v in _row(YESTERDAY, 5).items() if k != "fundingRate"},
    _row(YESTERDAY, 4, late_ms=61 * 60_000),   # 61 minutes late: two settlements in the next hour
])
def test_a_bad_settlement_spoils_its_own_day_only(bad):
    before = YESTERDAY - timedelta(days=1)
    hour = 4 if bad["time"] % 3_600_000 == 60_000 else 5
    rows = _day(before) + [r for r in _day(YESTERDAY) if r["time"] != _row(YESTERDAY, hour)["time"]] + [bad]
    days, unusable = hl.complete_days(rows, "BTC")
    assert list(days) == [before] and list(unusable) == [YESTERDAY]


# ── what is written ─────────────────────────────────────────────────────

def test_a_clean_run_stores_funding_and_open_interest_and_no_signals():
    out, conn, _ = _pull(_good)
    rows = {r["sid"]: r for r in conn.inserts()}
    assert len(rows) == 2 * len(hl.HL_COINS)
    funding, oi = rows["hyperliquid.BTC.funding_1d"], rows["hyperliquid.BTC.open_interest_usd"]
    assert (funding["od"], oi["od"]) == (YESTERDAY, TODAY)
    assert funding["val"] == pytest.approx(0.0003) and oi["val"] == 100.0
    assert json.loads(funding["payload"])["hourly"] == [[r["time"], 0.0000125] for r in _day(YESTERDAY)]
    assert {r["received_at"] for r in rows.values()} == {NOW}
    assert not any("signal_sources" in str(sql) for sql, _ in conn.statements)
    assert _classify_outcome(out) == ("SUCCESS", 40, None)


def test_every_snapshot_is_stored_before_the_first_download():
    puller = _bare(hl.HyperliquidPuller, FakeEngine(_Conn()))
    stored_at_download: list[int] = []

    def post(payload):
        if payload["type"] == "fundingHistory":
            stored_at_download.append(len(puller.engine.conn.inserts()))
        return _good(payload)

    with patch.object(puller, "_post", side_effect=post), patch.object(puller, "_get_existing_dates", return_value=set()), \
         patch.object(hl, "datetime", _Clock), patch.object(hl.time, "sleep"):
        puller.pull_all(days_back=1)
    assert stored_at_download[0] == len(hl.HL_COINS)


def test_the_unfinished_day_is_never_requested_or_stored():
    _, conn, sent = _pull(_good)
    ends = {p["endTime"] for p in sent if p["type"] == "fundingHistory"}
    assert ends == {hl.day_start_ms(TODAY) - 1}
    assert {r["od"] for r in _funding_rows(conn)} == {YESTERDAY}


def test_stored_days_are_not_requested_again():
    out, conn, sent = _pull(_good, stored={YESTERDAY})
    assert [p["type"] for p in sent] == ["metaAndAssetCtxs"]
    assert _funding_rows(conn) == [] and out["status"] == "SUCCESS"


def test_an_incomplete_yesterday_is_partial_and_older_good_days_are_kept_and_counted():
    before = YESTERDAY - timedelta(days=1)

    def answer(p):
        if p["type"] == "metaAndAssetCtxs":
            return _contexts()
        hours = 23 if p["coin"] == "BTC" else 24
        return _day(before, coin=p["coin"]) + _day(YESTERDAY, coin=p["coin"], hours=hours)

    out, conn, _ = _pull(answer, days_back=2)
    btc = [r["od"] for r in _funding_rows(conn) if r["sid"] == "hyperliquid.BTC.funding_1d"]
    assert btc == [before]
    outcome, rows, note = _classify_outcome(out)
    assert (outcome, rows) == ("PARTIAL", len(conn.inserts())) and "24 funding settlements" in note


def test_one_coins_failure_does_not_stop_the_others():
    def answer(p):
        if p.get("coin") == "ETH":
            return requests.HTTPError("429")
        return _good(p)

    out, conn, _ = _pull(answer)
    assert len(_funding_rows(conn)) == len(hl.HL_COINS) - 1
    assert out["status"] == "PARTIAL" and out["errors"] == ["ETH funding: 429"]


def test_a_delisted_small_coin_is_reported_but_a_missing_core_coin_is_an_error():
    listed = [c for c in hl.HL_COINS if c != "WIF"]
    out, _, _ = _pull(lambda p: _contexts(listed) if p["type"] == "metaAndAssetCtxs" else _good(p))
    assert out["status"] == "SUCCESS" and out["not_listed"] == ["WIF"]
    listed = [c for c in hl.HL_COINS if c != "BTC"]
    out, _, _ = _pull(lambda p: _contexts(listed) if p["type"] == "metaAndAssetCtxs" else _good(p))
    assert out["status"] == "PARTIAL"


def test_a_failed_first_request_raises_so_the_run_is_failed():
    with pytest.raises(requests.HTTPError):
        _pull(lambda p: requests.HTTPError("503"))


def test_history_is_paged_without_gaps_or_repeats():
    first = TODAY - timedelta(days=30)
    everything = [r for n in range(30) for r in _day(first + timedelta(days=n))]

    def answer(p):
        if p["type"] == "metaAndAssetCtxs":
            return _contexts()
        rows = [r for r in everything if p["startTime"] <= r["time"] <= p["endTime"]]
        return [{**r, "coin": p["coin"]} for r in rows[:500]]

    out, conn, _ = _pull(answer, days_back=30)
    btc = [r["od"] for r in _funding_rows(conn) if r["sid"] == "hyperliquid.BTC.funding_1d"]
    assert btc == [first + timedelta(days=n) for n in range(30)] and out["status"] == "SUCCESS"


def test_an_old_gap_is_named_but_does_not_block_or_fail_the_run():
    old = TODAY - timedelta(days=3)

    def answer(p):
        if p["type"] == "metaAndAssetCtxs":
            return _contexts()
        rows = [r for n in (3, 2, 1) for r in _day(TODAY - timedelta(days=n), coin=p["coin"])]
        return [r for r in rows if not (p["coin"] == "SOL" and r["time"] == _row(old, 7)["time"])]

    out, conn, _ = _pull(answer, days_back=3)
    sol = [r["od"] for r in _funding_rows(conn) if r["sid"] == "hyperliquid.SOL.funding_1d"]
    assert sol == [TODAY - timedelta(days=2), YESTERDAY]
    assert out["status"] == "SUCCESS" and out["gaps"] == [f"SOL {old}: 23 of 24 funding settlements"]


def test_no_connection_is_held_during_a_download():
    opened: list[str] = []

    class Engine(FakeEngine):
        def _ctx(self, inner):
            @contextmanager
            def held():
                with inner as conn:
                    opened.append("open")
                    yield conn
                opened.pop()
            return held()

        def begin(self):
            return self._ctx(super().begin())

        def connect(self):
            return self._ctx(super().connect())

    puller = _bare(hl.HyperliquidPuller, Engine(_Conn()))

    def post(payload):
        assert opened == [], "a database connection is open during a request"
        return _good(payload)

    with patch.object(puller, "_post", side_effect=post), patch.object(puller, "_get_existing_dates", return_value=set()), \
         patch.object(hl, "datetime", _Clock), patch.object(hl.time, "sleep"):
        assert puller.pull_all(days_back=1)["status"] == "SUCCESS"


def test_a_day_stored_by_another_run_during_the_download_is_not_stored_again():
    puller = _bare(hl.HyperliquidPuller, FakeEngine(_Conn()))
    looks = iter([set(), {YESTERDAY}] * len(hl.HL_COINS))
    with patch.object(puller, "_post", side_effect=_good), \
         patch.object(puller, "_get_existing_dates", side_effect=lambda *a: next(looks)), \
         patch.object(hl, "datetime", _Clock), patch.object(hl.time, "sleep"):
        out = puller.pull_all(days_back=1)
    assert _funding_rows(puller.engine.conn) == [] and out["status"] == "SUCCESS"


def test_the_run_stops_at_the_schedulers_deadline():
    left = iter([True] * (len(hl.HL_COINS) + 3))  # each snapshot; then BTC: step, page, write
    out, conn, sent = _pull(_good, should_continue=lambda: next(left, False))
    assert out["status"] == "PARTIAL" and out["errors"] == ["out of time at ETH funding"]
    assert len([p for p in sent if p["type"] == "fundingHistory"]) == 1
    assert "should_continue" in inspect.signature(hl.HyperliquidPuller.pull_all).parameters


def test_a_dropped_database_session_costs_one_step():
    puller = _bare(hl.HyperliquidPuller, FakeEngine(_Conn()))
    failures = iter([OperationalError("x", {}, psycopg2.OperationalError("connection to server at db.example failed"))])

    def existing(*_):
        for exc in failures:
            raise exc
        return set()

    with patch.object(puller, "_post", side_effect=_good), patch.object(puller, "_get_existing_dates", side_effect=existing), \
         patch.object(hl, "datetime", _Clock), patch.object(hl.time, "sleep"):
        out = puller.pull_all(days_back=1)
    assert out["errors"] == ["BTC funding: database: OperationalError (psycopg2.OperationalError)"]
    assert _classify_pull_failure(out["errors"][0]) == "database"
    assert len(_funding_rows(puller.engine.conn)) == len(hl.HL_COINS) - 1


def test_most_coins_gone_is_an_error():
    out, _, _ = _pull(lambda p: _contexts(hl.CORE_COINS) if p["type"] == "metaAndAssetCtxs" else _good(p))
    assert out["status"] == "PARTIAL" and "17 of 20" in out["errors"][0]


def test_nothing_stored_with_errors_is_failed():
    def answer(p):
        if p["type"] == "metaAndAssetCtxs":
            meta = _contexts()
            meta[1] = [{**c, "markPx": "0"} for c in meta[1]]
            return meta
        return requests.HTTPError("503")

    out, _, _ = _pull(answer)
    assert _classify_outcome(out)[0] == "FAILED"


class _Session:
    """Answers with the given statuses in turn, then 200."""

    def __init__(self, *statuses: int, retry_after: str | None = None) -> None:
        self.statuses, self.retry_after, self.calls = list(statuses), retry_after, 0

    def post(self, url, json, timeout):
        self.calls += 1
        resp = requests.Response()
        resp.status_code = self.statuses.pop(0) if self.statuses else 200
        resp._content = b"[1]"
        if self.retry_after is not None:
            resp.headers["Retry-After"] = self.retry_after
        return resp


@pytest.mark.parametrize(("retry_after", "slept"), [
    (None, [2.0, 4.0]), ("7", [7.0, 7.0]), ("9999", [60.0, 60.0]), ("soon", [2.0, 4.0]),
])
def test_retries_wait_as_long_as_the_venue_asks(retry_after, slept):
    puller = _bare(hl.HyperliquidPuller, FakeEngine(_Conn()))
    puller._session = _Session(429, 503, retry_after=retry_after)
    with patch.object(hl.time, "sleep") as sleep:
        assert puller._post({"type": "t"}) == [1]
    steps = [c.args[0] for c in sleep.call_args_list]
    assert sum(steps) == sum(slept) and max(steps) <= hl._SLEEP_STEP_S


def test_retries_end_after_three_attempts_or_at_the_deadline():
    puller = _bare(hl.HyperliquidPuller, FakeEngine(_Conn()))
    with patch.object(hl.time, "sleep") as sleep:
        puller._session = _Session(500, 500, 500, 500)
        with pytest.raises(requests.HTTPError):
            puller._post({"type": "t"})
        assert puller._session.calls == 3
        sleep.reset_mock()
        puller._session, puller._should_continue = _Session(429), lambda: False
        with pytest.raises(hl.PullStopped):
            puller._post({"type": "t"})
        assert puller._session.calls == 1 and not sleep.called


def test_a_refused_request_is_not_repeated_and_a_long_wait_ends_at_the_deadline():
    puller = _bare(hl.HyperliquidPuller, FakeEngine(_Conn()))
    with patch.object(hl.time, "sleep") as sleep:
        puller._session = _Session(422)
        with pytest.raises(requests.HTTPError):
            puller._post({"type": "t"})
        assert puller._session.calls == 1 and not sleep.called
        left = iter([True] * 3)
        puller._session, puller._should_continue = _Session(429, retry_after="60"), lambda: next(left, False)
        with pytest.raises(hl.PullStopped):
            puller._post({"type": "t"})
        assert sleep.call_count == 3


def test_nothing_is_written_for_a_download_that_outlived_the_run():
    alive = [True]

    def answer(p):
        if p["type"] == "fundingHistory":
            alive[0] = False
        return _good(p)

    out, conn, _ = _pull(answer, should_continue=lambda: alive[0])
    assert _funding_rows(conn) == [] and out["errors"] == ["out of time at BTC funding"]
    assert out["rows_inserted"] == len(hl.HL_COINS) and out["status"] == "PARTIAL"


# ── wiring ──────────────────────────────────────────────────────────────

def test_registered_once_and_mapped():
    entry = [e for e in PULLER_REGISTRY if e["name"] == "hyperliquid"]
    assert len(entry) == 1 and not entry[0].get("hold_reason")
    assert {f"hyperliquid.{c}.funding_1d" for c in hl.CORE_COINS} <= set(SEED_MAPPINGS)


def test_pepe_uses_the_venues_name():
    assert "kPEPE" in hl.HL_COINS and "PEPE" not in hl.HL_COINS
