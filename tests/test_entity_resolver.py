"""Tests for entity resolution."""

import re
from pathlib import Path

import pytest
from intelligence.entity_resolver import SpiderEntityResolver as EntityResolver
from intelligence.spider.graph_engine import GraphEngine


@pytest.fixture
def resolver():
    ge = GraphEngine()
    ge.add_actor("larry_fink", {"name": "Larry Fink", "tier": "institutional", "category": "fund", "influence_score": 0.9})
    ge.add_actor("jpow", {"name": "Jerome Powell", "tier": "sovereign", "category": "central_bank", "influence_score": 0.95})
    return EntityResolver(ge)


def _resolver_knowing(name, **kwargs):
    ge = GraphEngine()
    ge.add_actor("known", {"name": name})
    return EntityResolver(ge, **kwargs)


def test_exact_match(resolver):
    result = resolver.resolve("Larry Fink", {})
    assert result == "larry_fink"


def test_case_insensitive_match(resolver):
    result = resolver.resolve("larry fink", {})
    assert result == "larry_fink"


@pytest.mark.parametrize(("raw", "known"), [
    ("Jerome Powel", "Jerome Powell"),              # dropped letter
    ("Jon Smith", "John Smith"),
    ("Jerome H. Powell", "Jerome Powell"),          # middle initial
    ("David A Perdue", "David Perdue"),
    ("Goldmann Sachs", "Goldman Sachs"),
    ("Berkshire Hathway Inc", "Berkshire Hathaway Inc"),
])
def test_fuzzy_match_accepts_spelling_variants(raw, known):
    assert _resolver_knowing(known).resolve(raw, {}) == "known"


@pytest.mark.parametrize(("raw", "known"), [
    ("Citi", "Visa"),                               # each was within 8 edits
    ("Apple", "Intel"),
    ("BlackRock", "Blackstone"),
    ("Rand Paul", "Ron Paul"),
    ("Larry Page", "Larry Fink"),
    ("Mark Warner", "John Warner"),
    ("Sonny Perdue", "David Perdue"),
    ("General Mills", "General Motors"),
    ("Bank of Armenia", "Bank of America"),
    # A nickname is not a spelling variant. It is 7 edits away, further than
    # most of the wrong matches above, so edit distance cannot accept it.
    ("Laurence D. Fink", "Larry Fink"),
])
def test_fuzzy_match_rejects_different_names_the_flat_limit_accepted(raw, known):
    from intelligence.entity_resolver import _spider_levenshtein, _spider_normalize

    assert _spider_levenshtein(_spider_normalize(raw), _spider_normalize(known)) <= 8
    assert _resolver_knowing(known).resolve(raw, {}) is None


def test_max_distance_still_caps_long_names():
    known = "The Very Long Name Of A Sovereign Wealth Fund Holding Company"
    raw = known.replace("Sovereign", "Soverxxxn").replace("Wealth", "Weaxxx")
    assert _resolver_knowing(known, max_distance=3).resolve(raw, {}) is None
    assert _resolver_knowing(known).resolve(raw, {}) == "known"


def test_closest_allowed_name_wins():
    ge = GraphEngine()
    ge.add_actor("far", {"name": "Jonathan Smythe"})
    ge.add_actor("near", {"name": "Jonathan Smith"})
    assert EntityResolver(ge).resolve("Jonathon Smith", {}) == "near"


def test_no_match_returns_none(resolver):
    result = resolver.resolve("Completely Unknown Person", {})
    assert result is None


def test_generate_id():
    resolver = EntityResolver(GraphEngine())
    actor_id = resolver.generate_id("Janet Yellen", "government")
    assert actor_id == "government_janet_yellen"


@pytest.mark.parametrize("signal_type", [
    "congressional_large_trade",    # scripts/parse_datasets.py
    "congressional",                # intelligence/signal_extractor.py
    "quiverquant:house",
    "quiverquant:senate",
])
def test_one_congressional_trade_in_two_tables_is_one_domain(signal_type):
    """The same trade read from analytical_snapshots and signal_data must not earn the multi-domain bonus."""
    from intelligence.entity_resolver import SOURCE_DOMAINS, EntityResolver as DbResolver, _guess_domain_from_source_id

    resolver = DbResolver.__new__(DbResolver)
    snapshot = {"source": _guess_domain_from_source_id("senate_efds", "congressional_trade")}
    signal = {"source": SOURCE_DOMAINS.get(signal_type, signal_type)}    # as _search_signals labels it
    both = resolver._compute_bridge_score({"analytical_snapshots": [snapshot], "signal_data": [signal]})
    one_table = resolver._compute_bridge_score({"analytical_snapshots": [snapshot, dict(snapshot)]})
    assert both == one_table


def test_every_large_trade_label_parse_datasets_writes_has_a_domain():
    from intelligence.entity_resolver import SOURCE_DOMAINS

    source = (Path(__file__).resolve().parents[1] / "scripts" / "parse_datasets.py").read_text(encoding="utf-8")
    labels = {m for m in re.findall(r'"signal_type": "(\w+)"', source) if "congress" in m}
    assert labels
    assert {SOURCE_DOMAINS.get(label) for label in labels} == {"congressional"}
