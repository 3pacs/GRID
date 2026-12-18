"""analysis/m2_outcome_states.py against the adopted M2 outcome-lineage map (docs/research/m2-outcome-lineage-v0.json).

Every adopted derivation fixture must give its expected maturity, data and state through the module, and the
module's tables must equal the map's. No data is read.
"""

from __future__ import annotations

import json
import re
from datetime import datetime
from pathlib import Path

import pytest

from analysis import m2_outcome_states as ST

ROOT = Path(__file__).resolve().parents[1]
MAP = json.loads((ROOT / "docs" / "research" / "m2-outcome-lineage-v0.json").read_text(encoding="utf-8"))
RULES = MAP["derivation"]
READ_AT = datetime.fromisoformat(RULES["read_at"])


def test_tables_equal_the_adopted_map() -> None:
    assert [(r["prefix"], r["data"]) for r in RULES["unscorable_root_cause_prefixes"]] == list(
        ST.UNSCORABLE_ROOT_CAUSE_PREFIXES)
    assert list(ST.MATURED_DENOMINATOR) == RULES["matured_denominator"]
    assert list(ST.SEPARATE_COUNTS) == RULES["separate_counts"]


def test_prefixes_are_the_graders_own() -> None:
    src = (ROOT / "scripts" / "grade_publication_review.py").read_text(encoding="utf-8")
    for prefix, _ in ST.UNSCORABLE_ROOT_CAUSE_PREFIXES:
        assert re.search(r'f?"' + re.escape(prefix), src), prefix


@pytest.mark.parametrize("fixture", RULES["fixtures"], ids=lambda f: f["name"])
def test_every_adopted_fixture(fixture: dict) -> None:
    got = ST.derive_row(fixture, READ_AT)
    assert {"maturity": got.maturity, "data": got.data, "state": got.state} == fixture["expect"]


def test_ingested_at_never_decides() -> None:
    for fixture in RULES["fixtures"]:
        moved = json.loads(json.dumps(fixture))
        moved["run"]["ingested_at"] = "1970-01-01T00:00:00+00:00"
        assert ST.derive_row(moved, READ_AT).state == ST.derive_row(fixture, READ_AT).state


def test_supersession_fixture_reads_the_head_witnessed_by_r() -> None:
    sup = RULES["supersession_fixture"]
    for case in sup["cases"]:
        read_at = datetime.fromisoformat(case["read_at"])
        frozen = [r for r in sup["runs"] if ST.run_visibility(r, read_at) == ST.VISIBLE]
        heads = ST.supersession_heads(frozen)
        chosen = heads[0]["run_id"] if len(heads) == 1 else None
        assert chosen == case["expect_run_id"], case


def test_two_heads_or_a_cycle_is_forked() -> None:
    assert len(ST.supersession_heads([{"run_id": 1, "supersedes_run_id": None},
                                      {"run_id": 2, "supersedes_run_id": None}])) == 2
    assert ST.supersession_heads([{"run_id": 1, "supersedes_run_id": 2}, {"run_id": 2, "supersedes_run_id": 1}]) == []


def test_count_states_has_every_line_and_refuses_strays() -> None:
    got = ST.count_states(["CONFIRMED", "PENDING"])
    assert set(got) == set(ST.MATURED_DENOMINATOR) | set(ST.SEPARATE_COUNTS)
    assert got["CONFIRMED"] == 1 and got["UNKNOWN"] == 0
    with pytest.raises(ValueError):
        ST.count_states(["DONE"])


def test_naive_clocks_are_refused() -> None:
    with pytest.raises(ValueError):
        ST.derive(verdict="confirmed", claim_type="direction", horizon_end="2026-11-18T21:00:00",
                  root_cause=None, graded_at="2026-11-19T11:35:00+00:00", visibility="VISIBLE", read_at=READ_AT)
