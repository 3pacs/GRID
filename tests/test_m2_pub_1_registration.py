"""The registered M2-PUB-1 record (M2 registration path step 3).

``docs/research/m2-pub-1-registration.json`` is the record of M2-PUB-1 as registered on the owner's go of
2026-12-17 (#960). Its bytes are pinned here. A later edit is a new registration on new data, never a re-pin.

The tests also check that the registered body is the reviewed candidate record from #1773 with only its status
changed, that the concrete dates follow the date rule on the pinned XNYS manifest, and that the candidates file
refuses an unregistrable record before the REGISTERED step. They read no data.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
RECORD_PATH = ROOT / "docs" / "research" / "m2-pub-1-registration.json"
CANDIDATES_PATH = ROOT / "docs" / "research" / "m2-first-s1-candidates-v0.json"
PROTOCOL_PATH = ROOT / "docs" / "research" / "m2-outcome-lineage-protocol-v0.md"
MANIFEST_PATH = ROOT / "docs" / "reference" / "calendar-manifests" / "factory-xnys-2026-11-11-2027-12-31.json"
GRADER_PATH = ROOT / "scripts" / "grade_publication_review.py"

# The registered record's bytes. Never re-pinned: a changed record is a new registration on new data.
REGISTERED_RECORD_SHA256 = "0eb00f8b58661f1b2b2358bf30a6f68d98053469b44a0559e37b94c27a3a785f"
# The M2-PUB-1 candidate record as merged in #1773 at 7a67a5e0 (canonical JSON, status PROPOSED).
CANDIDATE_RECORD_CANONICAL_SHA256 = "a9d4c3f52980a61e4485e05c98ae0e85d4f1d5981713aa4bb98d86a8f6d026a1"
MANIFEST_SHA256 = "f82a4f593d3625ee1ff6a2732795cf7d3400fe112fcead67e47546c683bba9b4"


def _canonical(obj: object) -> str:
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


@pytest.fixture(scope="module")
def reg() -> dict:
    return json.loads(RECORD_PATH.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def sessions() -> list[date]:
    raw = MANIFEST_PATH.read_bytes()
    assert hashlib.sha256(raw).hexdigest() == MANIFEST_SHA256
    doc = json.loads(raw)
    return [date.fromisoformat(s["key"].split(":")[1]) for s in doc["sessions"]]


def test_registered_record_is_pinned() -> None:
    assert hashlib.sha256(RECORD_PATH.read_bytes()).hexdigest() == REGISTERED_RECORD_SHA256


def test_pin_is_not_inside_the_pinned_file() -> None:
    assert REGISTERED_RECORD_SHA256 not in RECORD_PATH.read_text(encoding="utf-8")


def test_status_and_identity(reg: dict) -> None:
    assert reg["schema"] == "m2-s1-registration/1"
    assert reg["id"] == reg["record"]["id"] == "M2-PUB-1"
    assert reg["status"] == reg["record"]["status"] == "REGISTERED"
    assert reg["owners_go"]["url"].endswith("issues/960#issuecomment-7822688203")
    assert reg["owners_go"]["words"] == "Register M2-PUB-1"
    assert reg["not_registered"] == {"M2-DUR-1": "PROPOSED_ON_HOLD", "M2-LIQ-1": "PROPOSED"}


def test_body_is_the_reviewed_candidate_with_only_status_changed(reg: dict) -> None:
    body = dict(reg["record"])
    body["status"] = "PROPOSED"
    assert reg["source"]["candidate_record_canonical_sha256"] == CANDIDATE_RECORD_CANONICAL_SHA256
    assert hashlib.sha256(_canonical(body).encode("utf-8")).hexdigest() == CANDIDATE_RECORD_CANONICAL_SHA256


def test_protocol_pin_matches_the_adopted_file(reg: dict) -> None:
    assert hashlib.sha256(PROTOCOL_PATH.read_bytes()).hexdigest() == reg["protocol"]["sha256"]


def test_concrete_dates_follow_the_date_rule(reg: dict, sessions: list[date]) -> None:
    dates = reg["dates"]
    assert dates["calendar"]["sha256"] == MANIFEST_SHA256
    w0 = date.fromisoformat(dates["W0"])
    window = dates["publication_window"]
    first, last = date.fromisoformat(window["published_ny_date_from"]), date.fromisoformat(window["published_ny_date_to"])
    in_window = [s for s in sessions if first <= s <= last]
    assert w0 == first == in_window[0] == date(2027, 1, 4)
    assert in_window[-1] == last and len(in_window) == window["sessions"] == 123

    # W0 is the second session strictly after the latest merge date for which the dates stand.
    merge_by = date.fromisoformat(dates["valid_if_merged_on_or_before_ny_date"])
    assert [s for s in sessions if s > merge_by][1] == w0
    # One day later the rule already moves W0.
    assert [s for s in sessions if s > merge_by + timedelta(days=1)][1] > w0

    r = datetime.fromisoformat(dates["R"])
    assert r == datetime.combine(last + timedelta(days=15), datetime.min.time(), tzinfo=UTC).replace(hour=12)
    assert reg["record"]["read_instant_R"] == reg["record"]["fixed_look_S7"]["R"] == dates["R"]
    cohort = reg["record"]["cohort"]
    assert (cohort["published_ny_date_from"], cohort["published_ny_date_to"], cohort["sessions"]) == (
        window["published_ny_date_from"], window["published_ny_date_to"], window["sessions"])


def test_frozen_setup_names_the_grader_on_main_at_registration(reg: dict) -> None:
    text = GRADER_PATH.read_text(encoding="utf-8")
    at_reg = reg["frozen_setup_at_registration"]
    assert at_reg["grader_version"] == reg["record"]["frozen_setup"]["grader"]
    assert at_reg["extraction_version"] == reg["record"]["frozen_setup"]["extraction_version"]
    assert re.search(r'^GRADER_VERSION = "' + re.escape(at_reg["grader_version"]) + '"', text, re.MULTILINE)
    assert re.search(r'^EXTRACTION_VERSION = "' + re.escape(at_reg["extraction_version"]) + '"', text, re.MULTILINE)


def test_candidates_file_refuses_an_unregistrable_record_before_registering() -> None:
    cand = json.loads(CANDIDATES_PATH.read_text(encoding="utf-8"))
    steps = cand["registration_path"]["steps"]
    refuse = next(i for i, s in enumerate(steps) if s.startswith("refuse any candidate whose registration_hold.registrable is false"))
    commit = next(i for i, s in enumerate(steps) if "status REGISTERED" in s)
    assert refuse < commit
    status = {c["id"]: c["status"] for c in cand["candidates"]}
    assert status == {"M2-PUB-1": "PROPOSED", "M2-DUR-1": "PROPOSED_ON_HOLD", "M2-LIQ-1": "PROPOSED"}
    dur = next(c for c in cand["candidates"] if c["id"] == "M2-DUR-1")
    assert dur["registration_hold"]["registrable"] is False
    assert cand["registrations"]["M2-PUB-1"]["record"] == "docs/research/m2-pub-1-registration.json"
