"""The forward EDGAR collector v2 on real PostgreSQL (GRID #1129, #1130), writing as ``grid_d1_writer``.

The schema is the migration's own (the ``db`` fixture of ``tests/test_d1_visibility_receipts_pg.py``). EDGAR is the
real 2018-10-01 pages of ``tests/fixtures/d1_venue_history_v4`` (five filings whose index-headers acceptance is
empty), a synthetic feed and daily index that list them, and one synthetic filled 8-K. The tests show v1's
permanent failure on them (the held high-water mark, ``PARTIAL`` on every poll, the same in ``reconcile``), v2
continuing v1's run record and mark and storing them, and the reader and ``stored_by`` accepting v2's rows only
when v2 is an accepted version. Without a test database the tests skip, unless ``REQUIRE_D1_RECEIPTS_PG=1`` (CI).
"""

from __future__ import annotations

import gzip
import hashlib
import json
from datetime import date, datetime, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine

from analysis import d1_forward_rules as R
from analysis import d1_visibility as V
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import edgar_collector_v2 as C2
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST
from tests.d1_forward_support import (
    COVER_8K_NYSE,
    FakeSEC,
    daily_index,
    feed_entry,
    feed_page,
    index_headers,
)
from tests.test_d1_forward_edgar_collector_pg import _rows, writer  # noqa: F401 - the writer fixture
from tests.test_d1_forward_edgar_collector_v2 import _cik_of, _ih_url
from tests.test_d1_forward_venue_history_v3 import _pages
from tests.test_d1_forward_venue_history_v4 import FIX4, MAN4
from tests.test_d1_visibility_receipts_pg import db  # noqa: F401 - the migration-built schema fixture

pytestmark = pytest.mark.xdist_group("postgres")

EMPTY = sorted(MAN4["submissions"])
V1, V2 = EC.PRODUCER_VERSION, C2.PRODUCER_VERSION
NORMAL, NCIK = "0000999001-18-000002", "0000999001"
NT = datetime(2018, 10, 1, 5, 0, 0)  # New York wall time: before the five, so a later poll can reach back past them
NBASE = f"https://www.sec.gov/Archives/edgar/data/{int(NCIK)}/{NORMAL.replace('-', '')}/"
DAY = date(2018, 10, 1)
INDEX_URL = EC.DAILY_INDEX_URL.format(y=2018, q=4, ymd="20181001")


def _cik(acc: str) -> str:
    return _cik_of(_ih_url(MAN4, acc))


def _api(acc: str) -> datetime:
    return datetime.fromisoformat(MAN4["submissions"][acc]["acceptanceDateTime"])


def _feed() -> bytes:
    entries = [feed_entry(a, MAN4["submissions"][a]["form"], _cik(a), "CO", _api(a).astimezone(EC.ET).replace(
        tzinfo=None)) for a in EMPTY]
    return feed_page(sorted(entries, reverse=True) + [feed_entry(NORMAL, "8-K", NCIK, "ALFA", NT)])


def _sec(**over: bytes | BaseException) -> FakeSEC:
    pages = _pages(MAN4, FIX4) | {
        EC.FEED_URL.format(start=0, count=EC.FEED_COUNT): _feed(),
        NBASE + f"{NORMAL}-index-headers.html": index_headers(NORMAL, "8-K", NT, filers=[(NCIK, "ALFA", "[4911]")],
                                                              items=["8.01"], documents=[("8-K", 1, "n.htm")]),
        NBASE + "n.htm": COVER_8K_NYSE,
        INDEX_URL: daily_index([(MAN4["submissions"][a]["form"], "CO", _cik(a), a) for a in EMPTY]
                               + [("8-K", "ALFA", NCIK, NORMAL)])}
    return FakeSEC(pages | over)


def _state(root) -> dict:
    return json.loads((root / EC.PRODUCER / "state.json").read_text())


def _lines(root, kind: str, run_id: str) -> list[dict]:
    return [r for r in ST.read_records(root, EC.PRODUCER, [kind]) if r["run_id"] == run_id]


def _receipts(engine: Engine, keys: list[str]) -> list[V.Receipt]:
    with engine.connect() as conn:
        return [V.Receipt(r["receipt_id"], r["store"], r["key"], r["producer_version"], r["snapshot_not_before"],
                          r["visible_by"], frozenset(r["seen_row_ids"])) for r in conn.execute(text(
                              "SELECT * FROM d1_visibility_receipts WHERE store = 'd1_edgar_filings' "
                              "AND key = ANY (CAST(:k AS text[]))"), {"k": keys}).mappings()]


def test_v1_holds_the_mark_on_every_poll_and_v2_continues_the_record_and_stores_them(writer: Engine,  # noqa: F811
                                                                                      tmp_path) -> None:
    oldest = min(_api(a) for a in EMPTY)
    # v1, the first poll: the filled 8-K is stored, the five fail, the mark is held just before the oldest of them
    e1 = EC.poll(writer, _sec(), tmp_path, run_id="v1-1")
    assert (e1["status"], e1["failed"], e1["stored_new"], e1["continuous"]) == ("PARTIAL", 5, 1, False)
    held = _state(tmp_path)
    assert held == {"high_water": EC._iso(oldest - timedelta(seconds=1)), "run_id": "v1-1"}
    # v1 again: gap-free against its own mark, and the same five fail again; the failure is permanent
    e2 = EC.poll(writer, _sec(), tmp_path, run_id="v1-2")
    assert (e2["status"], e2["failed"], e2["new_filings"], e2["continuous"]) == ("PARTIAL", 5, 5, True)
    assert _state(tmp_path)["high_water"] == held["high_water"]
    fails = _lines(tmp_path, "failure", "v1-1") + _lines(tmp_path, "failure", "v1-2")
    assert sorted(f["accession"] for f in fails) == sorted(EMPTY * 2)
    assert all("time data ''" in f["reason"] for f in fails)
    # v2, from v1's held mark: gap-free, all five stored, the mark moves on
    e3 = C2.poll(writer, _sec(), tmp_path, run_id="v2-1")
    assert (e3["status"], e3["failed"], e3["stored_new"], e3["continuous"]) == ("OK", 0, 5, True)
    assert e3["high_water_after"] == EC._iso(max(_api(a) for a in EMPTY)) == _state(tmp_path)["high_water"]
    pages = _pages(MAN4, FIX4)
    fetched = {f["accession"]: f for f in _lines(tmp_path, "fetched", "v2-1")}
    for acc in EMPTY:
        (row,) = _rows(writer, acc)
        assert row["acceptance_utc"] == _api(acc) and row["producer_version"] == V2 and row["run_id"] == "v2-1"
        assert row["source_url"] == _ih_url(MAN4, acc)
        assert V.row_sha256("d1_edgar_filings", row) == row["row_sha256"]
        hdr = pages[C2.header_url(acc, _cik(acc))]
        assert fetched[acc]["basis"] == C2.EMPTY_ACCEPTANCE
        assert fetched[acc]["hdr_sha256"] == hashlib.sha256(hdr).hexdigest()
        assert fetched[acc]["acceptance_utc"] == EC._iso(_api(acc))
        kept = tmp_path / EC.PRODUCER / "raw" / "2018-10-01" / f"{acc}.hdr.sgml.gz"
        assert gzip.decompress(kept.read_bytes()) == hdr  # kept beside the index-headers page
    (normal,) = _rows(writer, NORMAL)
    assert normal["producer_version"] == V1  # v1's row, untouched
    # one record, one chain, both versions; ruling (c) reads every poll
    recs = ST.read_records(tmp_path, EC.PRODUCER, ["run_start", "coverage", "run_end"])
    assert [(p.run_id, p.status, p.continuous) for p in R.polls_from_records(recs)] == [
        ("v1-1", "PARTIAL", False), ("v1-2", "PARTIAL", True), ("v2-1", "OK", True)]
    assert {r["producer_version"] for r in recs} == {V1, V2}
    starts = {r["run_id"]: r for r in recs if r["kind"] == "run_start"}
    assert set(starts["v2-1"]["code"]["files_sha256"]) == set(C2.CODE)
    assert set(starts["v1-1"]["code"]["files_sha256"]) == set(EC.CODE)
    assert all(ST.verify_chain(p) == [] for p in (tmp_path / EC.PRODUCER).glob("runs-*.jsonl"))
    # the next v2 poll finds nothing new, gap-free
    e4 = C2.poll(writer, _sec(), tmp_path, run_id="v2-2")
    assert (e4["status"], e4["new_filings"], e4["continuous"]) == ("OK", 0, True)
    assert all(len(_rows(writer, a)) == 1 for a in EMPTY)


def test_a_refused_hdr_sgml_keeps_the_mark_held_until_a_poll_can_read_it(writer: Engine, tmp_path) -> None:  # noqa: F811
    acc = EMPTY[0]
    gone = {C2.header_url(acc, _cik(acc)): FileNotFoundError("404")}
    e1 = C2.poll(writer, _sec(**gone), tmp_path, run_id="v2-1")
    assert (e1["status"], e1["failed"], e1["stored_new"]) == ("PARTIAL", 1, 5)
    (fail,) = _lines(tmp_path, "failure", "v2-1")
    assert fail["accession"] == acc and fail["error"] == "FileNotFoundError"
    assert _state(tmp_path)["high_water"] == EC._iso(_api(acc) - timedelta(seconds=1))
    assert _rows(writer, acc) == []
    e2 = C2.poll(writer, _sec(), tmp_path, run_id="v2-2")
    assert (e2["status"], e2["stored_new"], e2["continuous"]) == ("OK", 1, True)
    assert _rows(writer, acc)[0]["acceptance_utc"] == _api(acc)


def test_reconcile_fails_them_under_v1_and_stores_them_under_v2(writer: Engine, tmp_path) -> None:  # noqa: F811
    e1 = EC.reconcile(writer, _sec(), tmp_path, DAY, run_id="v1-rec")
    assert (e1["status"], e1["missed_by_polls"], e1["stored_new"], e1["failed"]) == ("PARTIAL", 6, 1, 5)
    e2 = C2.reconcile(writer, _sec(), tmp_path, DAY, run_id="v2-rec")
    assert (e2["status"], e2["missed_by_polls"], e2["stored_new"], e2["failed"]) == ("OK", 5, 5, 0)
    assert sorted(m["accession"] for m in _lines(tmp_path, "missed_by_polls", "v2-rec")) == EMPTY
    e3 = C2.reconcile(writer, _sec(), tmp_path, DAY, run_id="v2-rec-2")
    assert (e3["status"], e3["missed_by_polls"], e3["stored_new"]) == ("OK", 0, 0)


def test_the_reader_and_stored_by_accept_v2s_rows_only_when_v2_is_accepted(writer: Engine, tmp_path) -> None:  # noqa: F811
    EC.poll(writer, _sec(), tmp_path, run_id="v1-1")  # the filled 8-K, under v1
    C2.poll(writer, _sec(), tmp_path, run_id="v2-1")  # the five, under v2
    at = ST.db_now(writer) + timedelta(minutes=1)
    only_v1 = RD.read_filings(writer, EMPTY, at, [V1])
    assert {r.status for r in only_v1.values()} == {V.UNPROVEN}
    both = RD.read_filings(writer, EMPTY, at, [V1, V2])
    assert {r.status for r in both.values()} == {V.VISIBLE}
    assert {k: r.one["acceptance_utc"] for k, r in both.items()} == {a: _api(a) for a in EMPTY}
    rcs = _receipts(writer, EMPTY + [NORMAL])
    assert R.stored_by(rcs, at, accepted_producers=[V1]) == {NORMAL}
    assert R.stored_by(rcs, at, accepted_producers=[V1, V2]) == set(EMPTY) | {NORMAL}


def test_v2s_sweep_receipts_a_v1_row_under_v2_which_the_reader_accepts_only_with_v2(writer: Engine,  # noqa: F811
                                                                                     tmp_path) -> None:
    f = EC.fetch_filing(_sec(), NORMAL, NCIK, lambda: ST.db_now(writer))
    ST.store_rows(writer, EC.STORE, [f.row], producer_version=V1, run_id="crashed")
    C2.poll(writer, FakeSEC({EC.FEED_URL.format(start=0, count=EC.FEED_COUNT): feed_page([])}), tmp_path,
            run_id="v2-sweep")
    (rc,) = [r for r in _lines(tmp_path, "receipt", "v2-sweep") if r.get("sweep")]
    assert rc["key"] == NORMAL and rc["producer_version"] == V2
    at = ST.db_now(writer) + timedelta(minutes=1)
    assert RD.read_filings(writer, [NORMAL], at, [V1])[NORMAL].status == V.UNPROVEN
    assert RD.read_filings(writer, [NORMAL], at, [V1, V2])[NORMAL].status == V.VISIBLE


def test_v2_never_runs_beside_v1_and_v1_never_beside_v2(writer: Engine, tmp_path) -> None:  # noqa: F811
    sec = _sec()
    with ST.RunLog(tmp_path, EC.PRODUCER, V1, "v1-running"), pytest.raises(ST.Busy):
        C2.poll(writer, sec, tmp_path, run_id="v2-1")
    with ST.RunLog(tmp_path, EC.PRODUCER, V2, "v2-running"), pytest.raises(ST.Busy):
        EC.reconcile(writer, sec, tmp_path, DAY, run_id="v1-rec")
    with ST.RunLog(tmp_path, EC.PRODUCER, V1, "v1-running"), pytest.raises(ST.Busy):
        C2.reconcile(writer, sec, tmp_path, DAY, run_id="v2-rec")
    assert sec.asked == [] and all(_rows(writer, a) == [] for a in EMPTY + [NORMAL])
    assert not (tmp_path / EC.PRODUCER / "state.json").exists()
