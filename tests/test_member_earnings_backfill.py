"""The 8-K acceptance times of index members for years the full backfill lacks (GRID#1210). Every fetch is a fake."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from ingestion import edgar_acceptance_backfill as B
from ingestion import member_earnings_backfill as M
from tests.test_edgar_acceptance_backfill import A3, world

ROOT = Path(__file__).resolve().parents[1]
HDR = b"<ACCEPTANCE-DATETIME>20240402160500\n"


def company_list(tmp_path: Path, *ciks: int | None) -> Path:
    d = tmp_path / "list"
    d.mkdir()
    (d / "members.jsonl").write_text("".join(json.dumps({"cik": c}) + "\n" for c in ciks))
    return d


def test_only_members_are_asked_and_kept(tmp_path):
    site, out = world(tmp_path)
    site.pages[B.HEADER_URL.format(cik=2, nodash=A3.replace("-", ""), acc=A3)] = HDR
    got = M.run(company_list(tmp_path, 2, None), out, 2024, 2024, site)
    rows = [json.loads(x) for x in (out / "acceptance_8k.jsonl").read_text().splitlines()]
    assert [(r["accession"], r["ciks"], r["acceptance_utc"]) for r in rows] == [(A3, ["0000000002"], "2024-04-02T20:05:00Z")]
    assert not [u for u in site.calls if "CIK0000000001" in u]
    assert got["verify"] == {"sampled": 1, "mismatches": 0}
    full = json.loads((out / "plan.full.summary.json").read_text())
    assert (full["planned_accessions"], got["plan"]["cut_from_plan_sha256"]) == (3, full["plan_sha256"])


def test_no_member_filing_or_an_output_in_the_repository_is_refused(tmp_path):
    site, out = world(tmp_path)
    with pytest.raises(B.BackfillError, match="no planned filing"):
        M.run(company_list(tmp_path, 77), out, 2024, 2024, site)
    with pytest.raises(B.BackfillError, match="repository"):
        M.run(tmp_path / "list", ROOT / "x", 2024, 2024, site)
    with pytest.raises(B.BackfillError, match="no member"):
        M.member_ciks(_empty(tmp_path))


def _empty(tmp_path: Path) -> Path:
    (tmp_path / "e").mkdir()
    (tmp_path / "e/members.jsonl").write_text('{"cik": null}\n')
    return tmp_path / "e"
