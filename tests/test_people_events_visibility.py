"""Gap G13 scaffolding: the receipt state hash and the receipt-gated replay rule (pure, no database).

Design: docs/research/d0-g13-visibility-receipts-v0.md. The disposable-PostgreSQL concurrency plan in that
document is not run here; these tests pin the pure rule it would be checked against.
"""

from __future__ import annotations

import ast
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from intelligence.people_events_pipeline import visibility as V

T0 = datetime(2026, 12, 1, 15, 0, tzinfo=timezone.utc)


def at(minutes: float) -> datetime:
    return T0 + timedelta(minutes=minutes)


def row(id_: int, *, known_at: datetime, superseded_at=None, superseded_by=None, retracted_at=None,
        refs=("sec|a",), key="f4v2|k1") -> dict:
    return {
        "id": id_, "channel": "form4", "dedup_key": key, "known_at": known_at, "known_at_basis": "filing",
        "actor_id": "0001", "actor_id_basis": "owner_cik", "entity_cik": "0000320193", "security_id": None,
        "echo_of": None, "source_refs": [{"source": r.split("|")[0], "source_record_id": r.split("|")[1]} for r in refs],
        "n_sources": 1, "n_source_rows": len(refs), "confidence": "high", "content_hash": f"h{id_}", "superseded_at": superseded_at,
        "superseded_by": superseded_by, "retracted_at": retracted_at, "retraction_reason": None,
    }


PRODUCER = "receipts-v0-test"
OK = frozenset({PRODUCER})


def visible_at(batches, writes, as_of, **kw):
    return V.visible_at(batches, writes, as_of, accepted_producers=OK, **kw)


def receipt(rid: int, states: list[dict], *, nb: datetime, vb: datetime, revisions=(), key="f4v2|k1",
            producer: str = PRODUCER) -> V.ReceiptBatch:
    return V.ReceiptBatch(
        receipt_id=rid, producer_version=producer, channel="form4", dedup_key=key, snapshot_not_before=nb, visible_by=vb,
        states=tuple(V.canonical_state(s) for s in states), seen_row_ids=frozenset(s["id"] for s in states),
        seen_revision_ids=frozenset(revisions), key_state_sha256=V.key_state_sha256(states),
    )


# --------------------------------------------------------------------------- state hash


def test_state_hash_is_canonical():
    a = row(1, known_at=at(0), refs=("sec|a", "qq|b"))
    shuffled = row(1, known_at=at(0).astimezone(timezone(timedelta(hours=-5))), refs=("qq|b", "sec|a", "sec|a"))
    shuffled["n_source_rows"] = a["n_source_rows"]
    b = dict(reversed(list(shuffled.items())))
    assert V.state_sha256(a) == V.state_sha256(b)
    assert V.canonical_state(V.canonical_state(a)) == V.canonical_state(a)


def test_state_hash_binds_every_reader_visible_column():
    base = row(1, known_at=at(0))
    for col, value in [("known_at", at(-1)), ("source_refs", [{"source": "x", "source_record_id": "y"}]),
                       ("superseded_at", at(1)), ("retracted_at", at(1)), ("actor_id", "0002"),
                       ("security_id", "sm_1"), ("n_sources", 2), ("confidence", "low"),
                       ("content_hash", "other")]:
        assert V.state_sha256({**base, col: value}) != V.state_sha256(base), col


def test_state_refuses_naive_clocks_and_missing_columns():
    with pytest.raises(ValueError, match="naive"):
        V.canonical_state(row(1, known_at=datetime(2026, 12, 1)))
    bad = row(1, known_at=at(0))
    del bad["retracted_at"]
    with pytest.raises(ValueError, match="missing"):
        V.canonical_state(bad)


# --------------------------------------------------------------------------- replay


def test_insert_is_unproven_until_its_receipt():
    r1 = row(1, known_at=at(-60))
    writes = [V.Write("row", 1, at(0))]
    batches = [receipt(10, [r1], nb=at(1), vb=at(2))]
    assert visible_at(batches, writes, at(-1)).status == V.NOT_VISIBLE  # nothing had started
    assert visible_at(batches, writes, at(1)).status == V.UNPROVEN      # written, not yet proven visible
    got = visible_at(batches, writes, at(2))
    assert got.status == V.VISIBLE and got.state["id"] == 1 and got.receipt_id == 10


def test_tightened_known_at_never_shows_before_its_receipt():
    """A known_at that later moves earlier cannot be read at a time before the tightening was visible."""
    before = row(1, known_at=at(30))
    after = row(1, known_at=at(-30))
    writes = [V.Write("row", 1, at(0)), V.Write("revision", 7, at(50))]
    batches = [receipt(10, [before], nb=at(1), vb=at(2)),
               receipt(11, [after], nb=at(51), vb=at(52), revisions=[7])]
    # The current table says known_at = T-30, but nothing was visible then, and until the tightening
    # committed the stored known_at was T+30.
    assert visible_at(batches, writes, at(-10)).status == V.NOT_VISIBLE
    assert visible_at(batches, writes, at(10)).status == V.NOT_VISIBLE
    assert visible_at(batches, writes, at(40)).state["known_at"] == V.canonical_state(before)["known_at"]
    assert visible_at(batches, writes, at(50)).status == V.AMBIGUOUS
    lenient = visible_at(batches, writes, at(50), strict=False)
    assert lenient.status == V.VISIBLE and lenient.receipt_id == 10
    assert visible_at(batches, writes, at(52)).state["known_at"] == V.canonical_state(after)["known_at"]


def test_supersede_shows_one_version_at_every_time():
    old = row(1, known_at=at(-60))
    old_ended = row(1, known_at=at(-60), superseded_at=at(49), superseded_by=2)
    new = row(2, known_at=at(49))
    writes = [V.Write("row", 1, at(0)), V.Write("revision", 7, at(50)), V.Write("row", 2, at(50))]
    batches = [receipt(10, [old], nb=at(1), vb=at(2)),
               receipt(11, [old_ended, new], nb=at(51), vb=at(52), revisions=[7])]
    for minutes in range(-5, 60):
        got = visible_at(batches, writes, at(minutes))
        assert got.status != V.INCONSISTENT
        if got.status == V.VISIBLE:
            assert got.state["id"] == (2 if minutes >= 52 else 1)
    assert visible_at(batches, writes, at(51)).status == V.AMBIGUOUS


def test_retraction_hides_the_act_once_receipted():
    live = row(1, known_at=at(-60))
    gone = row(1, known_at=at(-60), retracted_at=at(49))
    writes = [V.Write("row", 1, at(0)), V.Write("revision", 7, at(50))]
    batches = [receipt(10, [live], nb=at(1), vb=at(2)), receipt(11, [gone], nb=at(51), vb=at(52), revisions=[7])]
    assert visible_at(batches, writes, at(40)).status == V.VISIBLE
    assert visible_at(batches, writes, at(60)).status == V.NOT_VISIBLE


def test_stale_snapshot_receipt_is_sound():
    """A REPEATABLE READ receipt can carry a later visible_by but an older snapshot."""
    before = row(1, known_at=at(-60), refs=("sec|a",))
    grown = row(1, known_at=at(-60), refs=("sec|a", "qq|b"))
    writes = [V.Write("row", 1, at(0)), V.Write("revision", 7, at(20))]
    fresh = receipt(10, [grown], nb=at(21), vb=at(22), revisions=[7])
    stale = receipt(11, [before], nb=at(1), vb=at(30))
    assert visible_at([stale], writes, at(30)).status == V.AMBIGUOUS
    got = visible_at([fresh, stale], writes, at(30))
    assert got.status == V.VISIBLE and got.receipt_id == 10


@pytest.mark.parametrize("breakage", ["tampered", "missing_write", "two_current", "end_after_receipt",
                                      "clock_back", "not_nested", "other_key", "rows_not_seen"])
def test_inconsistent_receipts_fail_closed(breakage):
    r1 = row(1, known_at=at(-60))
    writes = [V.Write("row", 1, at(0))]
    good = receipt(10, [r1], nb=at(1), vb=at(2))
    batches = [good]
    if breakage == "tampered":
        batches = [V.ReceiptBatch(**{**good.__dict__, "states": (V.canonical_state(row(1, known_at=at(-90))),)})]
    elif breakage == "missing_write":
        writes = []
    elif breakage == "two_current":
        r2 = row(2, known_at=at(-60))
        writes.append(V.Write("row", 2, at(0)))
        batches = [receipt(10, [r1, r2], nb=at(1), vb=at(2))]
    elif breakage == "end_after_receipt":
        batches = [receipt(10, [row(1, known_at=at(-60), retracted_at=at(3))], nb=at(1), vb=at(2))]
    elif breakage == "clock_back":
        writes = [V.Write("row", 1, at(5))]
    elif breakage == "not_nested":
        r2 = row(2, known_at=at(-60), key="f4v2|k1")
        writes += [V.Write("row", 2, at(0))]
        batches = [receipt(10, [r1], nb=at(1), vb=at(2)),
                   receipt(11, [{**r2, "retracted_at": at(1)}], nb=at(1), vb=at(3))]
    elif breakage == "other_key":
        batches = [good, receipt(11, [row(5, known_at=at(-60), key="f4v2|k2")], nb=at(1), vb=at(2), key="f4v2|k2")]
        writes.append(V.Write("row", 5, at(0)))
    elif breakage == "rows_not_seen":
        batches = [V.ReceiptBatch(**{**good.__dict__, "seen_row_ids": frozenset({1, 2})})]
        writes.append(V.Write("row", 2, at(0)))
    assert visible_at(batches, writes, at(10)).status == V.INCONSISTENT


def test_naive_as_of_and_unknown_write_kind_refused():
    with pytest.raises(ValueError, match="naive"):
        visible_at([], [], datetime(2026, 12, 1))
    with pytest.raises(ValueError, match="write kind"):
        visible_at([], [V.Write("update", 1, at(0))], at(1))


def test_retired_producer_receipts_are_ignored():
    r1 = row(1, known_at=at(-60))
    writes = [V.Write("row", 1, at(0))]
    good = receipt(10, [r1], nb=at(1), vb=at(2))
    retired = receipt(9, [r1], nb=at(0.5), vb=at(1), producer="receipts-v0-defective")
    assert visible_at([retired], writes, at(5)).status == V.UNPROVEN
    got = visible_at([retired, good], writes, at(5))
    assert got.status == V.VISIBLE and got.receipt_id == 10
    with pytest.raises(TypeError):
        V.visible_at([good], writes, at(5))  # accepted_producers has no default


def _imports_visibility(tree: ast.AST) -> bool:
    target = "intelligence.people_events_pipeline.visibility"
    for node in ast.walk(tree):
        if isinstance(node, ast.Import) and any(a.name == target for a in node.names):
            return True
        if isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if mod == target or (mod == "intelligence.people_events_pipeline"
                                 and any(a.name in ("visibility", "*") for a in node.names)):
                return True
            if node.level and mod in ("", "visibility") and (
                    mod == "visibility" or any(a.name in ("visibility", "*") for a in node.names)):
                return True
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and target in node.value:
            return True  # importlib.import_module("...visibility") and the like
    return False


def test_scaffolding_is_not_wired_into_any_runtime_path():
    """G13 is source-only: nothing outside tests imports the receipt module (AST check, not a grep)."""
    root = Path(__file__).resolve().parents[1]
    skip = {".git", ".claude", "node_modules", "tests", "__pycache__", ".venv", "pwa_dist"}
    hits = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in skip]
        for name in filenames:
            if not name.endswith(".py"):
                continue
            path = Path(dirpath) / name
            rel = path.relative_to(root).as_posix()
            if rel == "intelligence/people_events_pipeline/visibility.py":
                continue
            source = path.read_text(encoding="utf-8", errors="ignore")
            if "visibility" not in source:
                continue
            try:
                tree = ast.parse(source)
            except SyntaxError:
                continue
            if _imports_visibility(tree):
                hits.append(rel)
    assert hits == []


def test_import_detector_catches_the_usual_forms():
    for src in ("from intelligence.people_events_pipeline import dryrun, visibility",
                "import intelligence.people_events_pipeline.visibility as v",
                "from intelligence.people_events_pipeline.visibility import visible_at",
                "importlib.import_module('intelligence.people_events_pipeline.visibility')"):
        assert _imports_visibility(ast.parse(src)), src
    assert not _imports_visibility(ast.parse("from intelligence.people_events_pipeline import plan"))
