"""CoinGecko's daily history is filed under the day it closes, and doesn't feed the coin panels (#1084)."""

from __future__ import annotations

from datetime import date, datetime, timezone
from types import SimpleNamespace

from normalization.entity_map import NEW_MAPPINGS_V2, SEED_MAPPINGS
from scripts import bulk_historical_pull as bulk


def _ms(*at: int) -> int:
    return int(datetime(*at, tzinfo=timezone.utc).timestamp() * 1000)


def test_a_midnight_price_belongs_to_the_day_that_just_ended():
    points = [[_ms(2026, 2, 5), 100.0], [_ms(2026, 2, 6), 90.0], [_ms(2026, 2, 6, 14, 30), 95.0]]
    # The 14:30 point is the live price of an unfinished day: not a close.
    assert bulk._completed_days(points) == [(date(2026, 2, 4), 100.0), (date(2026, 2, 5), 90.0)]
    assert bulk._completed_days([]) == []


def test_the_pull_stores_prices_and_volumes_under_the_closed_day(monkeypatch):
    stored: dict[str, list] = {}
    answers = iter([SimpleNamespace(status_code=200, json=lambda: {
        "prices": [[_ms(2026, 2, 6), 90.0]], "total_volumes": [[_ms(2026, 2, 6), 7.0]]})])
    empty = SimpleNamespace(status_code=200, json=dict)
    monkeypatch.setattr(bulk, "COINGECKO_COINS", {"bitcoin": {"close": "x", "volume": "y"}})
    monkeypatch.setattr(bulk, "_ensure_source", lambda *a, **k: 1)
    monkeypatch.setattr(bulk, "_bulk_insert", lambda e, s, sid, data: stored.setdefault(sid, data) and len(data))
    monkeypatch.setattr(bulk.requests, "get", lambda *a, **k: next(answers, empty))
    monkeypatch.setattr(bulk.time, "sleep", lambda s: None)
    bulk.pull_coingecko_bulk(None)
    assert stored == {"CG:bitcoin:close": [(date(2026, 2, 5), 90.0)], "CG:bitcoin:volume": [(date(2026, 2, 5), 7.0)]}


def test_only_the_exchange_feeds_the_coin_panels():
    feeds = {**SEED_MAPPINGS, **NEW_MAPPINGS_V2}
    for panel in ("btc_full", "eth_full", "sol_full"):
        found = {k for k, v in feeds.items() if v == panel}
        assert found and all(k.upper().startswith("BINANCE") for k in found), (panel, found)
