"""Hyperliquid puller: hourly funding summed per finished UTC day, no trading signals.

Row shapes were copied from live answers on 2026-12-29; no test touches the network.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import requests

from ingestion.altdata import hyperliquid_puller as hl
from ingestion.smart_scheduler import PULLER_REGISTRY, _classify_outcome
from normalization.entity_map import SEED_MAPPINGS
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


def _pull(answer, stored=(), days_back=1):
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
        return puller.pull_all(days_back=days_back), engine.conn, sent


def _good(payload):
    if payload["type"] == "metaAndAssetCtxs":
        return _contexts()
    return _day(YESTERDAY, coin=payload["coin"])


def _funding_rows(conn):
    return [r for r in conn.inserts() if str(r["sid"]).endswith("funding_1d")]


# ── the day's arithmetic ────────────────────────────────────────────────

def test_a_day_is_the_sum_of_its_24_hourly_rates():
    days = hl.complete_days(_day(YESTERDAY), "BTC")
    assert list(days) == [YESTERDAY] and sum(days[YESTERDAY]) == pytest.approx(0.0003)  # 0.03 % a day


def test_the_midnight_settlement_belongs_to_the_day_it_is_stamped_in():
    rows = _day(YESTERDAY) + [_row(TODAY, 0, "0.01")]
    assert hl.complete_days(rows, "BTC") == {YESTERDAY: [0.0000125] * 24}


@pytest.mark.parametrize("rows", [
    _day(YESTERDAY, coin="ETH"),
    _day(YESTERDAY, rate="nan"),
    _day(YESTERDAY, rate="0.05"),
    _day(YESTERDAY) + [_row(YESTERDAY, 5, late_ms=900)],
])
def test_a_wrong_answer_is_rejected(rows):
    with pytest.raises(ValueError):
        hl.complete_days(rows, "BTC")


# ── what is written ─────────────────────────────────────────────────────

def test_a_clean_run_stores_funding_and_open_interest_and_no_signals():
    out, conn, _ = _pull(_good)
    rows = {r["sid"]: r for r in conn.inserts()}
    assert len(rows) == 2 * len(hl.HL_COINS)
    funding, oi = rows["hyperliquid.BTC.funding_1d"], rows["hyperliquid.BTC.open_interest_usd"]
    assert (funding["od"], oi["od"]) == (YESTERDAY, TODAY)
    assert funding["val"] == pytest.approx(0.0003) and oi["val"] == 100.0
    assert len(json.loads(funding["payload"])["hourly"]) == 24
    assert {r["received_at"] for r in rows.values()} == {NOW}
    assert not any("signal_sources" in str(sql) for sql, _ in conn.statements)
    assert _classify_outcome(out) == ("SUCCESS", 40, None)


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


# ── wiring ──────────────────────────────────────────────────────────────

def test_registered_once_and_mapped():
    entry = [e for e in PULLER_REGISTRY if e["name"] == "hyperliquid"]
    assert len(entry) == 1 and not entry[0].get("hold_reason")
    assert {f"hyperliquid.{c}.funding_1d" for c in hl.CORE_COINS} <= set(SEED_MAPPINGS)


def test_pepe_uses_the_venues_name():
    assert "kPEPE" in hl.HL_COINS and "PEPE" not in hl.HL_COINS
