"""The curated 13F seed files each manager under that manager's own verified CIK.

The evidence is ``ingestion/altdata/verified_13f_filers.py`` and the SEC registrant names recorded in
``ingestion/altdata/verified_13f_filers_evidence.json``.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from ingestion.altdata.verified_13f_filers import filer_by_cik, filer_by_key
from scripts.populate_institutional_holdings import HOLDINGS

_EVIDENCE = Path(__file__).resolve().parents[1] / "ingestion" / "altdata" / "verified_13f_filers_evidence.json"

# Curated holder name -> its key in the verified map.
_VERIFIED_HOLDERS = {
    "Berkshire Hathaway": "berkshire_hathaway",
    "Pershing Square Capital": "pershing_square",
    "Trian Fund Management": "trian",
    "3G Capital": "3g_capital",
    "Soros Fund Management": "soros_fund",
    "Bridgewater Associates": "bridgewater",
    "Elliott Management": "elliott_management",
    "Icahn Enterprises": "icahn",
    "ValueAct Capital": "valueact",
    "Third Point": "third_point",
    "Starboard Value": "starboard_value",
    "Jana Partners": "jana_partners",
}

# Not in the verified map, so left as written.
_UNVERIFIED_HOLDERS = {"Inclusive Capital", "Engaged Capital"}

_CIKS = {holder: cik for holder, cik in HOLDINGS}


@pytest.mark.parametrize("holder", sorted(HOLDINGS))
def test_no_manager_has_one_figure_for_every_ticker(holder):
    """Six index managers once had the same shares and value for 198 tickers each."""
    figures = [(shares, value) for _ticker, shares, value in HOLDINGS[holder]]
    assert len(set(figures)) == len(figures)


def test_no_listed_position_reads_as_a_stored_placeholder():
    """Readers drop curated rows worth exactly $100 a share (``store/institutional_holdings.py``)."""
    assert [t for rows in HOLDINGS.values() for t, shares, value in rows if value == 100 * shares] == []


def test_every_holder_is_classified():
    assert set(_CIKS) == set(_VERIFIED_HOLDERS) | _UNVERIFIED_HOLDERS


@pytest.mark.parametrize(("holder", "key"), sorted(_VERIFIED_HOLDERS.items()))
def test_holder_has_its_verified_cik(holder, key):
    assert _CIKS[holder] == filer_by_key(key).cik


@pytest.mark.parametrize("holder", sorted(_UNVERIFIED_HOLDERS))
def test_an_unverified_cik_is_not_another_managers(holder):
    assert filer_by_cik(_CIKS[holder]) is None


@pytest.mark.parametrize(("holder", "sec_name"), [
    ("Jana Partners", "JANA PARTNERS LLC"),
    ("Starboard Value", "Starboard Value LP"),
    ("Third Point", "Third Point LLC"),
    ("Elliott Management", "Elliott Investment Management L.P."),
    ("3G Capital", "3G Capital Partners LP"),
])
def test_corrected_cik_carries_the_managers_sec_registrant_name(holder, sec_name):
    evidence = json.loads(_EVIDENCE.read_text(encoding="utf-8"))
    names = {e["cik"]: e["sec_name"] for section in ("union_pull_99_ciks", "replacement_ciks_found_via_sec_search")
             for e in evidence[section]}
    assert names[_CIKS[holder]] == sec_name
