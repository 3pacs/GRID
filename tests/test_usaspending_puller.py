"""USASpending rows carry the fiscal year the source reported, not a fixed one."""

from __future__ import annotations

import inspect
from contextlib import nullcontext
from types import SimpleNamespace

import pytest

from ingestion.altdata import usaspending_puller as module


def _agency(name: str, amount: float, **year: str) -> dict:
    return {"agency_name": name, "budget_authority_amount": amount, **year}


@pytest.fixture
def pull(monkeypatch):
    """Run ``pull`` on a given API answer; returns (result, stored rows)."""

    def run(results: list[dict]):
        puller = object.__new__(module.USASpendingPuller)
        puller.engine = SimpleNamespace(begin=lambda: nullcontext(object()))
        rows: list[dict] = []
        monkeypatch.setattr(puller, "_row_exists", lambda *a, **k: False, raising=False)
        monkeypatch.setattr(puller, "_insert_raw", lambda **row: rows.append(row), raising=False)
        response = SimpleNamespace(raise_for_status=lambda: None, json=lambda: {"results": results})
        monkeypatch.setattr(module.requests, "get", lambda *a, **k: response)
        return puller.pull(), rows

    return run


def test_the_year_follows_the_source_across_a_rollover(pull):
    _, before = pull([_agency("Department of Energy", 5.0, active_fy="2026", active_fq="4")])
    _, after = pull([_agency("Department of Energy", 6.0, active_fy="2027", active_fq="1")])
    assert before[0]["raw_payload"] == {"agency": "Department of Energy", "fy": "2026", "fq": "4"}
    assert after[0]["raw_payload"] == {"agency": "Department of Energy", "fy": "2027", "fq": "1"}


def test_each_agency_keeps_its_own_year(pull):
    result, rows = pull([
        _agency("Agency A", 1.0, active_fy="2027", active_fq="1"),
        _agency("Agency B", 2.0, active_fy="2026", active_fq="4"),
    ])
    assert result == {"status": "SUCCESS", "rows_inserted": 2}
    assert [row["raw_payload"]["fy"] for row in rows] == ["2027", "2026"]


def test_a_year_the_source_does_not_give_is_stored_as_unknown(pull):
    _, rows = pull([_agency("Agency A", 1.0)])
    assert rows[0]["raw_payload"] == {"agency": "Agency A", "fy": None, "fq": None}


def test_the_caller_cannot_label_the_rows_with_a_year():
    assert list(inspect.signature(module.USASpendingPuller.pull).parameters) == ["self"]
