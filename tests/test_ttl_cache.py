"""utils/ttl_cache.py: an entry may carry its own lifetime (default: the cache's)."""
from __future__ import annotations

import pytest

from utils import ttl_cache
from utils.ttl_cache import TTLCache


@pytest.fixture
def clock(monkeypatch):
    now = {"t": 1000.0}
    monkeypatch.setattr(ttl_cache.time, "monotonic", lambda: now["t"])
    return now


def test_entry_ttl_overrides_the_cache_ttl_for_that_entry_only(clock):
    cache = TTLCache(ttl=100)
    cache.set("default", 1)
    cache.set("short", 2, ttl=10)
    cache.set("long", 3, ttl=500)
    clock["t"] += 11
    assert (cache.get("default"), cache.get("short"), cache.get("long")) == (1, None, 3)
    clock["t"] += 100
    assert (cache.get("default"), cache.get("long")) == (None, 3)


def test_setting_a_key_again_without_a_ttl_uses_the_cache_ttl(clock):
    cache = TTLCache(ttl=100)
    cache.set("k", 1, ttl=10)
    cache.set("k", 2)
    clock["t"] += 50
    assert cache.get("k") == 2


@pytest.mark.parametrize("ttl", [0, -1])
def test_entry_ttl_must_be_positive(ttl):
    with pytest.raises(ValueError):
        TTLCache(ttl=100).set("k", 1, ttl=ttl)


def test_eviction_drops_the_entry_that_expires_first(clock):
    cache = TTLCache(ttl=100, max_size=2)
    cache.set("long", 1, ttl=500)
    cache.set("short", 2, ttl=10)
    cache.set("new", 3)
    assert (cache.get("long"), cache.get("short"), cache.get("new")) == (1, None, 3)
