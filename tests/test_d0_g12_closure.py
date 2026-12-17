"""G12 closure (GRID#1129): forced_flow_monitor's calendar is the pinned XNYS manifests and the Fed-sourced FOMC table.

These tests read committed files only. The typed closure must verify, its evidence receipts must match the module and
tests as closed, and the monitor must still read the two sources the closure names. A later edit to the monitor or
its tests changes their sha256 and fails ``test_g12_closure_verifies``: re-check that the edit keeps Sessions from the
manifests and FOMC days from the table, then re-record the closure receipt with the new hashes.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest

from analysis import d0_admission as A
from analysis import d0_manifest as M

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def manifest() -> dict:
    return json.loads((ROOT / M.MANIFEST_PATH).read_text(encoding="utf-8"))


def _gap(manifest: dict) -> dict:
    hits = [g for g in manifest["gaps"] if g["id"] == "G12"]
    assert len(hits) == 1
    return hits[0]


def test_manifest_validates(manifest: dict) -> None:
    assert M.validate(manifest, repo_root=ROOT) == []


def test_g12_closure_verifies(manifest: dict) -> None:
    gap = _gap(manifest)
    day = date(2026, 12, 11)
    sha, errs = A.gap_closure_errors("G12", gap, ROOT, admitted_on=day, today=day)
    assert errs == [] and sha == gap["closure"]["evidence"]["sha256"]
    body = json.loads((ROOT / gap["closure"]["evidence"]["path"]).read_text(encoding="utf-8"))
    assert body["gap_text"] == gap["text"]
    for n, rec in enumerate(body["evidence"]):
        assert A.file_receipt_errors(rec, ROOT, f"evidence[{n}]") == []


def test_the_monitor_reads_the_sources_the_closure_names() -> None:
    import intelligence.forced_flow_monitor as ffm
    from analysis.factory_session_calendar import PINS, PRESCREEN_PINS

    assert not hasattr(ffm, "FOMC_DATES_2026")
    assert ffm.FOMC_SOURCE == ROOT / "config" / "econ_release_dates.json"
    cal = ffm.xnys_calendar()
    assert cal.version == "pinned XNYS: " + ",".join(sha for _, sha in tuple(PRESCREEN_PINS) + tuple(PINS))
    w = ffm.calendar_window(date(2026, 11, 24), 10)
    assert w.provenance["xnys"] == cal.version
    assert w.provenance["fomc"]["source"] == "config/econ_release_dates.json"
