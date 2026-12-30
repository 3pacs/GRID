"""CoinGecko's daily history is filed under the day it closes, and doesn't feed the coin panels (#1084)."""

from __future__ import annotations

from datetime import date, datetime, timezone
from types import SimpleNamespace

import pytest

from normalization.entity_map import NEW_MAPPINGS_V2, SEED_MAPPINGS, yf_candidate_feature_names
from scripts import bulk_historical_pull as bulk


def _at(*at: int) -> datetime:
    return datetime(*at, tzinfo=timezone.utc)


def _ms(*at: int) -> int:
    return int(_at(*at).timestamp() * 1000)


def _days(points: list, received_at: datetime, *, positive: bool = True) -> dict[date, float]:
    out: dict[date, float] = {}
    bulk._add_completed_days(out, points, received_at, positive=positive)
    return out


def test_a_midnight_price_belongs_to_the_day_that_just_ended():
    points = [[_ms(2026, 2, 5), 100.0], [_ms(2026, 2, 6), 90.0]]
    assert _days(points, _at(2026, 2, 6, 15)) == {date(2026, 2, 4): 100.0, date(2026, 2, 5): 90.0}


@pytest.mark.parametrize("ms", [_ms(2026, 2, 6, 14, 30), _ms(2026, 2, 6, 0, 0, 30), _ms(2026, 2, 6) + 1])
def test_a_live_value_is_not_a_close(ms):
    assert _days([[ms, 95.0]], _at(2026, 2, 6, 15)) == {}


def test_a_day_counts_only_once_it_is_published():
    midnight, tomorrow = [_ms(2026, 2, 6), 90.0], [_ms(2026, 2, 7), 91.0]
    assert _days([midnight, tomorrow], _at(2026, 2, 6, 0, 34, 59)) == {}
    assert _days([midnight, tomorrow], _at(2026, 2, 6, 0, 35)) == {date(2026, 2, 5): 90.0}


def test_values_that_cannot_be_right_are_left_out():
    bad = [[_ms(2026, 2, d), v] for d, v in ((1, float("nan")), (2, float("inf")), (3, -1.0), (4, None), (5, 0.0))]
    now = _at(2026, 2, 9)
    assert _days(bad, now) == {}
    assert _days(bad, now, positive=False) == {date(2026, 2, 4): 0.0}  # a day without trading is possible


def test_overlapping_answers_agree_or_are_refused():
    now = _at(2026, 2, 9)
    assert _days([[_ms(2026, 2, 6), 90.0]] * 2, now) == {date(2026, 2, 5): 90.0}
    with pytest.raises(ValueError, match="two values for 2026-02-05"):
        _days([[_ms(2026, 2, 6), 90.0], [_ms(2026, 2, 6), 90.5]], now)


def _pull(monkeypatch, *payloads: dict) -> tuple[dict, list, list]:
    stored: dict[str, list] = {}
    asked: list[dict] = []
    answers = iter(payloads)

    def get(url, params, **kw):
        asked.append(params)
        return SimpleNamespace(status_code=200, json=lambda: next(answers, {}))

    monkeypatch.setattr(bulk, "COINGECKO_COINS", {"bitcoin": {"close": "x", "volume": "y"}})
    monkeypatch.setattr(bulk, "_ensure_source", lambda *a, **k: 1)
    monkeypatch.setattr(bulk, "_bulk_insert", lambda e, s, sid, data: stored.update({sid: data}) or len(data))
    monkeypatch.setattr(bulk.requests, "get", get)
    monkeypatch.setattr(bulk.time, "sleep", lambda s: None)
    return stored, asked, bulk.pull_coingecko_bulk(None)


def test_the_pull_stores_each_closed_day_once(monkeypatch):
    chunk = {"prices": [[_ms(2026, 2, 6), 90.0]], "total_volumes": [[_ms(2026, 2, 6), 7.0]]}
    stored, asked, results = _pull(monkeypatch, chunk, chunk)
    assert stored == {"CG:bitcoin:close": [(date(2026, 2, 5), 90.0)], "CG:bitcoin:volume": [(date(2026, 2, 5), 7.0)]}
    assert {p["interval"] for p in asked} == {"daily"} and results[0]["days"] == 1


def test_a_coin_with_two_values_for_one_day_stores_nothing(monkeypatch):
    stored, _, results = _pull(monkeypatch, {"prices": [[_ms(2026, 2, 6), 90.0]]},
                               {"prices": [[_ms(2026, 2, 6), 91.0]]})
    assert stored == {} and "two values" in results[0]["error"]


def test_coingecko_history_does_not_feed_the_coin_panels():
    feeds = {**SEED_MAPPINGS, **NEW_MAPPINGS_V2}
    for coin, id_ in (("btc", "bitcoin"), ("eth", "ethereum"), ("sol", "solana")):
        for panel, field in ((f"{coin}_full", "close"), (f"{coin}_total_volume", "volume")):
            assert f"CG:{id_}:{field}" not in feeds
            assert any(k.startswith("binance.") and v == panel for k, v in feeds.items()), panel
            assert not yf_candidate_feature_names(f"CG:{id_}:{field}")  # nor through a derived name
