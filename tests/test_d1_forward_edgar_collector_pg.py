"""The forward EDGAR 8-K collector on real PostgreSQL (GRID #1129), writing as ``grid_d1_writer``.

The schema is the migration's own (``d1_forward_receipts_20261212``, built by the ``db`` fixture of
``tests/test_d1_visibility_receipts_pg.py`` in a throwaway schema of ``GRID_TEST_DB_URL``). EDGAR is a dict of
synthetic pages. Without a test database the tests skip, unless ``REQUIRE_D1_RECEIPTS_PG=1`` (CI), which makes a
skip a failure.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine

from analysis import d1_forward_rules as R
from analysis import d1_visibility as V
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import store as ST
from tests.d1_forward_support import (
    COVER_8K_NYSE,
    FakeSEC,
    daily_index,
    feed_entry,
    feed_page,
    index_headers,
)
from tests.test_d1_visibility_receipts_pg import db  # noqa: F401 - the migration-built schema fixture

pytestmark = pytest.mark.xdist_group("postgres")

ACC = "0000999001-27-000010"
ACC2 = "0000999002-27-000020"
ACC3 = "0000999004-27-000030"
T = datetime(2027, 3, 1, 16, 5, 30)


def _base(cik: str, acc: str) -> str:
    return f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc.replace('-', '')}/"


def _sec(feed: list[str], extra: dict | None = None) -> FakeSEC:
    pages = {EC.FEED_URL.format(start=0, count=EC.FEED_COUNT): feed_page(feed),
             _base("0000999001", ACC) + f"{ACC}-index-headers.html": index_headers(
                 ACC, "8-K", T, filers=[("0000999001", "ALPHA", "[4412]"), ("0000999003", "ALPHA SUB", None)],
                 items=["2.02"], documents=[("8-K", 1, "a8k.htm")]),
             _base("0000999001", ACC) + "a8k.htm": COVER_8K_NYSE,
             _base("0000999002", ACC2) + f"{ACC2}-index-headers.html": index_headers(
                 ACC2, "15-12B", T - timedelta(hours=3), filers=[("0000999002", "BETA", "[2834]")])}
    pages.update(extra or {})
    return FakeSEC(pages)


def _feed() -> list[str]:
    return [feed_entry(ACC, "8-K", "0000999001", "ALPHA", T), feed_entry(ACC, "8-K", "0000999003", "ALPHA SUB", T),
            feed_entry("0000999009-27-000001", "424B2", "0000999009", "NOTE ISSUER", T - timedelta(hours=1)),
            feed_entry(ACC2, "15-12B", "0000999002", "BETA", T - timedelta(hours=3))]


@pytest.fixture()
def writer(db: Engine) -> Engine:  # noqa: F811
    from tests.d1_forward_support import writer_engine_for

    eng = writer_engine_for(db)
    yield eng
    eng.dispose()


def _rows(engine: Engine, accession: str) -> list[dict]:
    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(text(
            "SELECT * FROM d1_edgar_filings WHERE accession = :a ORDER BY row_id"), {"a": accession}).mappings()]


def _replay(engine: Engine, accession: str, at: datetime) -> V.Visibility:
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT * FROM d1_edgar_filings WHERE accession = :a"), {"a": accession}).mappings()
        stored = []
        for r in rows:
            content = dict(r)
            ok = V.row_sha256("d1_edgar_filings", content) == r["row_sha256"]
            stored.append(V.StoredRow("d1_edgar_filings", accession, r["row_id"], r["stored_at"], ok))
        rcs = [V.Receipt(r["receipt_id"], r["store"], r["key"], r["producer_version"], r["snapshot_not_before"],
                         r["visible_by"], frozenset(r["seen_row_ids"])) for r in conn.execute(text(
                             "SELECT * FROM d1_visibility_receipts WHERE store = 'd1_edgar_filings' AND key = :a"),
                             {"a": accession}).mappings()]
    return V.visible_at(rcs, stored, at, accepted_producers=[EC.PRODUCER_VERSION])


def test_the_writer_check_refuses_any_role_but_grid_d1_writer(db: Engine, writer: Engine) -> None:  # noqa: F811
    with db.connect() as conn, pytest.raises(ST.D1StoreError, match="only as grid_d1_writer"):
        ST.check_writer(conn)
    with writer.connect() as conn:
        ST.check_writer(conn)
    f = EC.fetch_filing(_sec(_feed()), ACC, "0000999001", lambda: ST.db_now(writer))
    with pytest.raises(ST.D1StoreError, match="only as grid_d1_writer"):  # the owner never stores through this path
        ST.store_rows(db, EC.STORE, [f.row], producer_version="x", run_id="y")
    with pytest.raises(ST.D1StoreError, match="only as grid_d1_writer"):
        ST.receipt_keys(db, EC.STORE, [ACC], producer_version="x", run_id="y")
    assert _rows(db, ACC) == []


def test_a_poll_stores_every_collected_filing_with_receipts_and_records_it(writer: Engine, tmp_path) -> None:
    sec = _sec(_feed())
    end = EC.poll(writer, sec, tmp_path, run_id="poll-1")
    assert end["status"] == "OK" and end["continuous"] is False  # the first poll has no earlier mark
    assert end["new_filings"] == 2 and end["stored_new"] == 2 and end["collected_forms"] == 2
    assert not any("0000999009" in u for u in sec.asked[1:])  # a form D1 does not collect is never fetched
    (row,) = _rows(writer, ACC)
    assert row["filer_ciks"] == ["0000999001", "0000999003"] and row["items"] == ["2.02"]
    assert row["filer_sic"] == {"0000999001": "4412", "0000999003": None}
    assert row["cover_12b"]["kind"] == "COVER" and row["cover_12b"]["exchanges"] == ["NYSE"]
    assert row["retrieved_at"] <= row["stored_at"] and row["producer_version"] == EC.PRODUCER_VERSION
    assert V.row_sha256("d1_edgar_filings", row) == row["row_sha256"]  # the reader recomputes the producer's hash
    (brk,) = _rows(writer, ACC2)
    assert brk["items"] is None and brk["cover_12b"]["kind"] == "BREAK"
    vis = _replay(writer, ACC, row["stored_at"] + timedelta(minutes=5))
    assert vis.status == V.VISIBLE and vis.row_ids == (row["row_id"],)
    # the run record: every stored row with its stored_at, every receipt with its visible_by, a chain
    recs = ST.read_records(tmp_path, EC.PRODUCER)
    stored = {r["key"]: r for r in recs if r["kind"] == "stored"}
    assert stored[ACC]["stored_at"] == row["stored_at"].strftime("%Y-%m-%dT%H:%M:%S.%fZ") and stored[ACC]["new"]
    assert {r["key"] for r in recs if r["kind"] == "receipt"} == {ACC, ACC2}
    assert recs[0]["kind"] == "run_start" and recs[0]["code"]["files_sha256"]
    for path in (tmp_path / EC.PRODUCER).glob("runs-*.jsonl"):
        assert ST.verify_chain(path) == []
    assert (tmp_path / EC.PRODUCER / "raw").is_dir()
    # the second poll: nothing new, gap-free against the first poll's mark
    end = EC.poll(writer, _sec(_feed()), tmp_path, run_id="poll-2")
    assert end["status"] == "OK" and end["continuous"] is True and end["new_filings"] == 0
    assert len(_rows(writer, ACC)) == 1


def test_a_failed_filing_is_recorded_holds_the_mark_and_is_stored_by_the_next_poll(writer: Engine, tmp_path) -> None:
    EC.poll(writer, _sec(_feed()), tmp_path, run_id="poll-1")
    late = T + timedelta(minutes=40)
    feed = [feed_entry(ACC3, "8-K", "0000999004", "GAMMA", late)] + _feed()
    good = index_headers(ACC3, "8-K", late, filers=[("0000999004", "GAMMA", "[7370]")], items=["1.01"],
                         documents=[("8-K", 1, "g.htm")])
    end = EC.poll(writer, _sec(feed, {_base("0000999004", ACC3) + f"{ACC3}-index-headers.html": b"<html>no header"}),
                  tmp_path, run_id="poll-2")
    assert end["status"] == "PARTIAL" and end["failed"] == 1
    fails = [r for r in ST.read_records(tmp_path, EC.PRODUCER, ["failure"]) if r["run_id"] == "poll-2"]
    assert fails and fails[0]["accession"] == ACC3 and fails[0]["stage"] == "fetch"
    state = json.loads((tmp_path / EC.PRODUCER / "state.json").read_text())
    assert state["high_water"] < (late.replace(tzinfo=EC.ET)).astimezone(EC.UTC).strftime("%Y-%m-%dT%H:%M:%S")
    end = EC.poll(writer, _sec(feed, {_base("0000999004", ACC3) + f"{ACC3}-index-headers.html": good,
                                      _base("0000999004", ACC3) + "g.htm": b"<html>no table</html>"}),
                  tmp_path, run_id="poll-3")
    assert end["status"] == "OK" and end["stored_new"] == 1
    (row,) = _rows(writer, ACC3)
    assert row["filer_sic"] == {"0000999004": "7370"} and row["cover_12b"]["kind"] == "NONE"


def test_an_unreceipted_row_is_receipted_by_the_next_runs_sweep(writer: Engine, tmp_path) -> None:
    f = EC.fetch_filing(_sec(_feed()), ACC, "0000999001", lambda: ST.db_now(writer))
    (s,) = ST.store_rows(writer, EC.STORE, [f.row], producer_version=EC.PRODUCER_VERSION, run_id="crashed")
    assert ST.unreceipted_keys(writer, EC.STORE) == [ACC]
    assert _replay(writer, ACC, s.stored_at + timedelta(minutes=1)).status == V.UNPROVEN
    EC.poll(writer, _sec([]), tmp_path, run_id="poll-1")
    assert ST.unreceipted_keys(writer, EC.STORE) == []
    sweep = [r for r in ST.read_records(tmp_path, EC.PRODUCER, ["receipt"]) if r.get("sweep")]
    assert [r["key"] for r in sweep] == [ACC]
    # an identical re-observation is the same version: not a second row
    (again,) = ST.store_rows(writer, EC.STORE, [f.row], producer_version=EC.PRODUCER_VERSION, run_id="again")
    assert not again.new and again.row_id == s.row_id and again.stored_at == s.stored_at


def test_reconcile_stores_what_the_polls_missed_and_counts_it(writer: Engine, tmp_path) -> None:
    EC.poll(writer, _sec(_feed()), tmp_path, run_id="poll-1")
    idx = daily_index([("8-K", "ALPHA", "999001", ACC), ("8-K", "GAMMA", "999004", ACC3),
                       ("4", "SOMEONE", "999009", "0000999009-27-000002")])
    url = EC.DAILY_INDEX_URL.format(y=2027, q=1, ymd="20270301")
    sec = _sec([], {url: idx, _base("0000999004", ACC3) + f"{ACC3}-index-headers.html": index_headers(
        ACC3, "8-K", T, filers=[("0000999004", "GAMMA", None)], items=["8.01"], documents=[("8-K", 1, "g.htm")]),
        _base("0000999004", ACC3) + "g.htm": b"<html></html>"})
    end = EC.reconcile(writer, sec, tmp_path, datetime(2027, 3, 1).date(), run_id="rec-1")
    assert end["status"] == "OK" and end["missed_by_polls"] == 1 and end["stored_new"] == 1
    missed = ST.read_records(tmp_path, EC.PRODUCER, ["missed_by_polls"])
    assert [m["accession"] for m in missed] == [ACC3]
    assert _rows(writer, ACC3)[0]["filer_sic"] == {"0000999004": None}


def test_the_writer_cannot_change_what_the_collector_stored(writer: Engine, tmp_path) -> None:
    EC.poll(writer, _sec(_feed()), tmp_path, run_id="poll-1")
    for sql in ("UPDATE d1_edgar_filings SET form = '8-K/A'", "DELETE FROM d1_edgar_filings",
                "UPDATE d1_visibility_receipts SET visible_by = now()"):
        with pytest.raises(Exception, match="permission denied|insert-only"), writer.begin() as conn:
            conn.execute(text(sql))


def test_a_poll_stopped_before_run_end_never_moved_its_mark_and_its_gap_counts(writer: Engine, tmp_path,
                                                                             monkeypatch) -> None:
    # review note 1 of #1698: the mark is saved only after run_end, and a stopped poll's coverage line still counts
    EC.poll(writer, _sec(_feed()), tmp_path, run_id="poll-1")
    mark = (tmp_path / EC.PRODUCER / "state.json").read_text()
    real_end = EC._end

    def killed(*a, **kw):
        raise SystemExit("killed")

    monkeypatch.setattr(EC, "_end", killed)
    later = T + timedelta(hours=6)  # the feed now starts after the mark: the poll reads it with a gap
    page = {_base("0000999004", ACC3) + f"{ACC3}-index-headers.html": index_headers(
        ACC3, "8-K", later, filers=[("0000999004", "GAMMA", "[7370]")], items=["1.01"],
        documents=[("8-K", 1, "g.htm")]), _base("0000999004", ACC3) + "g.htm": b"<html>no table</html>"}
    with pytest.raises(SystemExit):
        EC.poll(writer, _sec([feed_entry(ACC3, "8-K", "0000999004", "GAMMA", later)], page), tmp_path,
                run_id="poll-2")
    monkeypatch.setattr(EC, "_end", real_end)
    assert (tmp_path / EC.PRODUCER / "state.json").read_text() == mark
    recs = ST.read_records(tmp_path, EC.PRODUCER, ["run_start", "coverage", "run_end"])
    polls = {p.run_id: p for p in R.polls_from_records(recs)}
    assert (polls["poll-2"].status, polls["poll-2"].continuous) == (R.STOPPED, False)


def test_a_failed_receipt_transaction_makes_the_poll_partial(writer: Engine, tmp_path, monkeypatch) -> None:
    real = ST.receipt_keys

    def refuse(engine, store, keys, **kw):
        keys = list(keys)
        if keys:  # the run-start sweep finds nothing to receipt; the chunk's receipt transaction is lost
            raise RuntimeError("receipt transaction lost")
        return real(engine, store, keys, **kw)

    monkeypatch.setattr(ST, "receipt_keys", refuse)
    end = EC.poll(writer, _sec(_feed()), tmp_path, run_id="poll-1")
    assert end["status"] == "PARTIAL" and end["failed"] == 0 and end["stored_new"] == 2
    assert [r["stage"] for r in ST.read_records(tmp_path, EC.PRODUCER, ["failure"])] == ["receipt"]
