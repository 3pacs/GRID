"""The forward-D1 replay rule (analysis/d1_visibility.py): pure cases, and the module stays unimported."""

from __future__ import annotations

import subprocess
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from analysis import d1_visibility as V

ROOT = Path(__file__).resolve().parents[1]
T0 = datetime(2027, 3, 1, 23, 0, tzinfo=UTC)
D = T0 + timedelta(hours=1)  # the cutoff
P = ("collector-v1",)
KEY = ("d1_price_bars", "US000000000038|2027-03-01")


def row(i: int, minutes: int, ok: bool = True) -> V.StoredRow:
    return V.StoredRow(*KEY, row_id=i, stored_at=T0 + timedelta(minutes=minutes), content_ok=ok)


def rc(i: int, minutes: int, seen: set[int], producer: str = "collector-v1", nb: int | None = None) -> V.Receipt:
    vb = T0 + timedelta(minutes=minutes)
    return V.Receipt(i, *KEY, producer_version=producer,
                     snapshot_not_before=vb - timedelta(seconds=1) if nb is None else T0 + timedelta(minutes=nb),
                     visible_by=vb, seen_row_ids=frozenset(seen))


def test_a_receipted_row_is_visible() -> None:
    v = V.visible_at([rc(1, 5, {1})], [row(1, 1)], D, accepted_producers=P)
    assert (v.status, v.row_ids, v.receipt_id, v.revised) == (V.VISIBLE, (1,), 1, False)


def test_no_row_by_the_cutoff_is_not_visible_and_maps_to_late() -> None:
    v = V.visible_at([], [row(1, 90)], D, accepted_producers=P)
    assert v.status == V.NOT_VISIBLE and V.SELECTION_STATUS[v.status] == "EXCLUDED_LATE_INPUT"


def test_a_stored_row_without_a_receipt_by_the_cutoff_is_unproven() -> None:
    v = V.visible_at([rc(1, 70, {1})], [row(1, 1)], D, accepted_producers=P)
    assert v.status == V.UNPROVEN and V.SELECTION_STATUS[v.status] == "EXCLUDED_UNKNOWN_AVAILABILITY"


def test_a_row_stored_by_the_cutoff_but_not_seen_is_ambiguous_in_strict_mode_only() -> None:
    receipts, rows = [rc(1, 5, {1})], [row(1, 1), row(2, 30)]
    assert V.visible_at(receipts, rows, D, accepted_producers=P).status == V.AMBIGUOUS
    lenient = V.visible_at(receipts, rows, D, accepted_producers=P, strict=False)
    assert (lenient.status, lenient.row_ids) == (V.VISIBLE, (1,))


def test_a_row_stored_after_the_cutoff_does_not_matter() -> None:
    v = V.visible_at([rc(1, 5, {1})], [row(1, 1), row(2, 75)], D, accepted_producers=P)
    assert (v.status, v.row_ids) == (V.VISIBLE, (1,))


def test_two_versions_seen_by_the_cutoff_are_a_revision() -> None:
    v = V.visible_at([rc(1, 5, {1}), rc(2, 40, {1, 2})], [row(1, 1), row(2, 30)], D, accepted_producers=P)
    assert (v.status, v.row_ids, v.receipt_id, v.revised) == (V.VISIBLE, (1, 2), 2, True)


def test_an_unqualified_producer_is_ignored() -> None:
    v = V.visible_at([rc(1, 5, {1}, producer="dev")], [row(1, 1)], D, accepted_producers=P)
    assert v.status == V.UNPROVEN
    with pytest.raises(TypeError):
        V.visible_at([], [row(1, 1)], D)  # type: ignore[call-arg]  # no default producer list


@pytest.mark.parametrize(("receipts", "rows", "needle"), [
    ([rc(1, 5, {3})], [row(1, 1)], "not a row of the key"),
    ([rc(1, 5, {1})], [row(1, 10)], "stored after visible_by"),
    ([rc(1, 5, {1}, nb=6)], [row(1, 1)], "snapshot_not_before after visible_by"),
    ([rc(1, 5, {1})], [row(1, 1, ok=False)], "does not hash"),
    ([rc(1, 5, {1}), rc(2, 6, {2})], [row(1, 1), row(2, 2)], "not nested"),
    ([rc(1, 5, set())], [row(1, 1)], "saw no row"),
    ([rc(1, 5, {1})], [row(1, 1), V.StoredRow("d1_snapshots", "company_list|2027-03-01", 9, T0)], "more than one key"),
])
def test_malformed_evidence_fails_closed(receipts, rows, needle) -> None:
    v = V.visible_at(receipts, rows, D, accepted_producers=P)
    assert v.status == V.INCONSISTENT and needle in v.reason


def test_naive_times_are_refused() -> None:
    with pytest.raises(ValueError):
        V.visible_at([], [row(1, 1)], datetime(2027, 3, 1), accepted_producers=P)


#: The only code that imports the replay rule: the forward-D1 producers' write path and counting rules (they write
#: the canonical row hash this module fixes), and tests. A new importer is a reviewed change to this list.
IMPORTERS = ["analysis/d1_forward_rules.py", "ingestion/d1_forward/price_capture.py", "ingestion/d1_forward/reader.py",
             "ingestion/d1_forward/store.py", "ingestion/d1_forward/universe_run.py"]


def test_the_module_is_imported_only_by_the_forward_producers_and_tests() -> None:
    out = subprocess.run(["git", "grep", "--untracked", "-lE", r"(import|from analysis) .*d1_visibility\b", "--", "*.py"],
                         cwd=ROOT, capture_output=True, text=True, check=False).stdout.split()
    assert sorted(f for f in out if not f.startswith("tests/")) == IMPORTERS
    assert {"tests/test_d1_visibility.py", "tests/test_d1_visibility_receipts_pg.py"} <= set(out)


DESIGN = (ROOT / "docs/research/d1-forward-visibility-receipts-v0.md").read_text(encoding="utf-8")
SQL = (ROOT / "docs/research/d1-forward-receipts-ddl-v0.sql").read_text(encoding="utf-8")


def test_the_ddl_ask_counts_what_the_sketch_creates() -> None:
    import re

    tables = re.findall(r"^CREATE TABLE (\w+)", SQL, flags=re.MULTILINE)
    functions = re.findall(r"^CREATE FUNCTION (\w+)\(", SQL, flags=re.MULTILINE)
    temporary = re.findall(r"^CREATE FUNCTION pg_temp\.(\w+)\(", SQL, flags=re.MULTILINE)
    triggers = re.findall(r"^CREATE TRIGGER (\w+)", SQL, flags=re.MULTILINE)
    always = re.findall(r"^ALTER TABLE \w+ ENABLE ALWAYS TRIGGER (\w+);", SQL, flags=re.MULTILINE)
    indexes = re.findall(r"^CREATE INDEX ", SQL, flags=re.MULTILINE)
    assert tables == ["d1_edgar_filings", "d1_price_bars", "d1_snapshots", "d1_visibility_receipts"]
    assert sorted(functions) == ["d1_receipt_fill", "d1_receipt_first_write", "d1_reject_mutation", "d1_stamp_stored_at"]
    assert len(triggers) == 13 and sorted(always) == sorted(triggers)
    assert temporary == ["d1_build_precheck"] and "DROP FUNCTION pg_temp.d1_build_precheck(" in SQL
    assert "first runs the build-time precheck (section 8), a temporary function dropped at the end" in DESIGN
    assert len(indexes) == 3
    assert "creates four new insert-only tables" in DESIGN and "creates four functions" in DESIGN
    assert "creates 13 triggers, all `ENABLE ALWAYS`" in DESIGN and "three indexes" in DESIGN
    for name in tables + functions:
        assert f"`{name}`" in DESIGN, name
    assert tuple(V.STORES) == tuple(tables[:3])


def test_one_revision_applies_the_file_and_nothing_names_a_host() -> None:
    hits = subprocess.run(["git", "grep", "--untracked", "-l", "d1_visibility_receipts", "--", "migrations", "alembic"],
                          cwd=ROOT, capture_output=True, text=True, check=False).stdout.split()
    assert hits == ["migrations/versions/d1_forward_receipts_20261212.py"]
    import re

    bad = re.compile(r"grid-svr|gridz4|/data/|/home/|\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b")
    for text_ in (DESIGN, SQL):
        assert not bad.search(text_)


def test_a_duplicate_row_id_fails_closed() -> None:
    v = V.visible_at([rc(1, 5, {1})], [row(1, 1), row(1, 1)], D, accepted_producers=P)
    assert v.status == V.INCONSISTENT and "more than once" in v.reason


BAR = {"perma_ticker": "US000000000038", "request_ticker": "ABC", "session_date": datetime(2027, 3, 1).date(),
       "open": 10.5, "close": "10.50", "volume": 1000, "div_cash": 0, "split_factor": 1.0,
       "retrieved_at": T0, "producer_version": "capture-v1", "run_id": "r1"}


def test_the_row_hash_ignores_metadata_and_number_formatting() -> None:

    h = V.row_sha256("d1_price_bars", BAR)
    same = dict(BAR, open=Decimal("10.500"), close=10.5, volume="1000", div_cash="0.00", split_factor=1,
                request_ticker="XYZ", retrieved_at=D, producer_version="capture-v2", run_id="r9")
    assert V.row_sha256("d1_price_bars", same) == h
    assert V.row_sha256("d1_price_bars", dict(BAR, close=10.51)) != h  # a real revision
    assert V.row_sha256("d1_price_bars", dict(BAR, div_cash=0.25)) != h


FILING = {"accession": "0000320193-27-000010", "form": "8-K", "filer_ciks": ["0000000002", "0000000001"],
          "acceptance_utc": T0, "items": ["9.01", "2.02"],
          "cover_12b": {"rows": [["Common", "AAPL", "Nasdaq"]], "none": False}, "body_sha256": "a" * 64,
          "filer_sic": {"0000000001": "3674", "0000000002": None}, "source_url": "u"}


def test_the_filing_hash_sorts_ciks_and_items_and_ignores_the_bytes() -> None:
    f = FILING
    h = V.row_sha256("d1_edgar_filings", f)
    assert V.row_sha256("d1_edgar_filings", dict(f, filer_ciks=["0000000001", "0000000002"], items=["2.02", "9.01"],
                                                 body_sha256="b" * 64, source_url="v")) == h
    assert V.row_sha256("d1_edgar_filings", dict(f, items=["2.02"])) != h
    assert V.row_sha256("d1_edgar_filings", dict(f, filer_sic={"0000000001": "3672", "0000000002": None})) != h


@pytest.mark.parametrize(("store", "row_", "exc"), [
    ("d1_snapshots", {}, ValueError), ("d1_price_bars", {"close": 1}, ValueError),
    ("d1_price_bars", dict(BAR, close=float("nan")), ValueError), ("d1_price_bars", dict(BAR, close=True), TypeError),
    ("d1_edgar_filings", dict(FILING, filer_ciks=["320193"]), ValueError),
    ("d1_edgar_filings", dict(FILING, items=["Item 2.02"]), ValueError),
    ("d1_edgar_filings", dict(FILING, filer_ciks=[]), ValueError),
    ("d1_edgar_filings", dict(FILING, acceptance_utc="2027-03-01T21:00:00Z"), TypeError),
    ("d1_edgar_filings", dict(FILING, cover_12b={1: "x"}), TypeError),
    ("d1_edgar_filings", dict(FILING, filer_sic={"0000000001": "3674"}), ValueError),
    ("d1_edgar_filings", dict(FILING, filer_sic={"0000000001": "367", "0000000002": None}), ValueError),
    ("d1_edgar_filings", dict(FILING, filer_sic={"0000000001": 3674, "0000000002": None}), ValueError),
    ("d1_edgar_filings", dict(FILING, items=[2.02]), ValueError),
    ("d1_edgar_filings", dict(FILING, filer_ciks=[1234567890, "0000000002"]), ValueError),
])
def test_the_row_hash_refuses_bad_input(store, row_, exc) -> None:
    with pytest.raises(exc):
        V.row_sha256(store, row_)


def test_a_snapshot_body_is_canonical_whatever_the_read_order() -> None:
    recs = [{"t": "sm", "cik": "0000320193", "entity_id": 7, "active": True, "valid_from": datetime(2020, 1, 2).date()},
            {"t": "si", "entity_id": 7, "ticker": "AAPL", "valid_to": None, "weight": 1.50}]
    h = V.snapshot_body_sha256(recs)
    assert V.snapshot_body_sha256([dict(reversed(list(r.items()))) for r in reversed(recs)]) == h
    assert V.snapshot_body_sha256(recs + [recs[0]]) == h  # a retry that read a row twice
    assert V.snapshot_body_sha256([recs[0], dict(recs[1], weight="1.5")]) != h  # a string is not a number
    assert V.snapshot_body_sha256([recs[0], dict(recs[1], weight=1.5)]) == h
    assert V.snapshot_body_sha256([recs[0], dict(recs[1], ticker="AAPL.X")]) != h
    assert V.snapshot_body(recs).startswith(b"[{") and V.snapshot_body([]) == b"[]"


def test_numbers_are_exact_past_28_digits() -> None:
    a = dict(BAR, close=Decimal("1.00000000000000000000000000001"))
    b = dict(BAR, close=Decimal("1.00000000000000000000000000002"))
    assert V.row_sha256("d1_price_bars", a) != V.row_sha256("d1_price_bars", b)
    assert V.row_sha256("d1_price_bars", dict(BAR, close=Decimal("10.500"))) == V.row_sha256(
        "d1_price_bars", dict(BAR, close="10.5"))
    assert V.row_sha256("d1_price_bars", dict(BAR, volume=Decimal("1E+3"))) == V.row_sha256(
        "d1_price_bars", dict(BAR, volume=1000))
    assert V.row_sha256("d1_price_bars", dict(BAR, div_cash=Decimal("-0.00"))) == V.row_sha256(
        "d1_price_bars", dict(BAR, div_cash=0))
