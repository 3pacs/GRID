"""Which company a ticker means once it left SEC's ticker file (GRID #1959)."""
from __future__ import annotations

import pytest

from analysis import sector_map
from ingestion.altdata import sec_issuer_lookup as lookup
from ingestion.altdata import sec_xbrl_financials as sec
from tests.test_sec_xbrl_no_cik_20261126 import _puller


@pytest.fixture(autouse=True)
def statuses(monkeypatch):
    monkeypatch.setattr(sector_map, "TICKER_STATUS", {
        "OLD": {"status": "renamed", "successor": "MID"},
        "MID": {"status": "renamed", "successor": "NEW"},
        "GONE": {"status": "acquired", "acquirer": "BIG"},
        "UMG": {"status": "foreign_listing"},
        "CTRA": {"status": "acquired", "acquirer": "DVN"},
    })


@pytest.mark.parametrize("ticker, sec_file, stored, expected", [
    ("AAA", {"AAA": "1"}, {}, ("1", "sec_ticker_file")),
    ("ZZZ", {"AAA": "1"}, {}, None),
    ("ZZZ", {"AAA": "1"}, None, None),
    # A present ticker keeps following SEC's file, whatever is stored.
    ("AAA", {"AAA": "1"}, {"aaa": "2"}, ("1", "sec_ticker_file")),
    ("AAA", {}, {"aaa": "2"}, ("2", "stored_snapshot")),
    # A renamed ticker follows its successor, also when the old symbol was given to another company.
    ("OLD", {"NEW": "3"}, {}, ("3", "successor_ticker")),
    ("OLD", {"NEW": "3", "OLD": "9"}, {}, ("3", "successor_ticker")),
    ("OLD", {}, {"old": "2"}, ("2", "stored_snapshot")),
    ("GONE", {"GONE": "9"}, {"gone": "2"}, ("2", "stored_snapshot")),
    ("GONE", {"BIG": "4"}, {}, None),  # never the acquirer
    # A given-up symbol in SEC's file may be another company's, so the file alone is no proof.
    ("GONE", {"GONE": "9"}, {}, None),
    ("GONE", {"GONE": "9"}, None, None),
    ("UMG", {"UMG": "9"}, {}, None),
    ("OLD", {"OLD": "9"}, {}, None),
    ("OLD", {"OLD": "9"}, None, None),
    ("OLD", {"OLD": "9"}, {"old": "2"}, ("2", "stored_snapshot")),
    # CTRA was Contura Energy's until 2021; the reviewed entry says Coterra.
    ("CTRA", {"CTRA": "9"}, {"ctra": "0001704715"}, ("0000858470", "reviewed_filing")),
])
def test_find_issuer(ticker, sec_file, stored, expected):
    assert lookup.find_issuer(ticker, sec_file, stored) == expected


def test_reviewed_file_names_only_companies_of_the_universe():
    universe = set(sec._sector_map_tickers())
    assert set(lookup.former_tickers()) <= universe
    assert "BITF" not in lookup.former_tickers()  # nothing filed was read that ties it to a CIK


GOOD = 'SEC_TABLES:\n  2026q1: ' + 'a' * 64 + '\nFORMER_TICKERS:\n  "AB":\n    cik: "0000000001"\n    name: "A"\n    form4: "0000000001-26-000001"\n    filed: 2026-01-02\n'


@pytest.mark.parametrize("old, new", [
    ('"0000000001"\n    name', '1\n    name'), ('"0000000001"\n    name', '"1"\n    name'),
    ('"0000000001"\n    name', '"0000000000"\n    name'), ('    name: "A"\n', ''),
    ('0000000001-26-000001', 'see SEC'), ('2026-01-02', '"soon"'), ('"AB"', '"ab"'),
    ('FORMER_TICKERS', 'OTHER'), ('SEC_TABLES', 'OTHER'), ('2026q1', '2026q2'), ('a' * 64, 'abc'),
])
def test_a_malformed_reviewed_entry_is_refused(tmp_path, old, new):
    path = tmp_path / "f.yaml"
    path.write_text(GOOD)
    assert lookup.load_former_tickers(path)["AB"]["cik"] == "0000000001"
    assert old in GOOD
    path.write_text(GOOD.replace(old, new, 1))
    with pytest.raises(ValueError):
        lookup.load_former_tickers(path)


def test_two_tickers_cannot_share_a_company(tmp_path):
    path = tmp_path / "f.yaml"
    path.write_text(GOOD + GOOD.split("FORMER_TICKERS:\n")[1].replace("AB", "CD"))
    with pytest.raises(ValueError, match="share"):
        lookup.load_former_tickers(path)


def test_the_sweep_pulls_a_former_ticker_under_its_own_name(monkeypatch):
    puller = _puller(monkeypatch, ["AVB", "OLD", "ZZZ"], {"NEW": "0000000003"})
    out = puller.pull_all()
    got = {r["ticker"]: (r["status"], r.get("cik"), r.get("cik_basis")) for r in out if r.get("ticker")}
    assert got == {"AVB": ("SUCCESS", "0000915912", "reviewed_filing"),
                   "OLD": ("SUCCESS", "0000000003", "successor_ticker"),
                   "ZZZ": ("NO_DATA", None, None)}
    assert [c.args[1].actor_id for c in puller.write.call_args_list] == ["avb", "old"]
    assert out[-1]["found_without_sec_file"] == {"reviewed_filing": ["AVB"], "successor_ticker": ["OLD"]}


def test_unreadable_heads_do_not_block_a_company_that_is_known_anyway(monkeypatch):
    out = _puller(monkeypatch, ["AVB", "ZZZ"], {"NEW": "0000000003"}, covered=None).pull_all()
    got = {r["ticker"]: r["status"] for r in out if r.get("ticker")}
    assert got == {"AVB": "SUCCESS", "ZZZ": "FAILED"}


@pytest.mark.parametrize("covered, status, reason", [
    (frozenset(), "NO_DATA", "UNPROVEN_ISSUER"), (None, "FAILED", None)])
def test_a_given_up_symbol_that_sec_lists_is_never_fetched_on_that_alone(monkeypatch, covered, status, reason):
    puller = _puller(monkeypatch, ["GONE", "OLD"], {"GONE": "0000000009", "OLD": "0000000009"}, covered=covered)
    out = puller.pull_all()
    assert {(r["ticker"], r["status"], r.get("reason")) for r in out if r.get("ticker")} == {
        ("GONE", status, reason), ("OLD", status, reason)}
    assert not puller.write.called
    assert out[-1]["unproven_issuer_tickers"] == ([] if covered is None else ["GONE", "OLD"])
