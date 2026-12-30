"""The forward-D1 reader on real PostgreSQL (GRID #1129): the two guards of the receipts design §9 that
``ingestion/d1_forward/reader.py`` adds to ``d1_visibility.visible_at``.

These are probes P1–P3 of the §10.7 qualification on #1129:
- P1: a bar stored under an unqualified version and swept by the qualified price capture.
- P2: a ``security_master`` snapshot stored under an unqualified version and swept by the capture's sweep of
  ``d1_snapshots``.
- P3: a filing row inserted with ``filer_sic = {}``, whose canonical hash raises.

The schema is the migration's own, built by the ``db`` fixture of ``tests/test_d1_visibility_receipts_pg.py`` in
a throwaway schema of ``GRID_TEST_DB_URL``. Every write is made as ``grid_d1_writer``. Without a test database
the tests skip, unless ``REQUIRE_D1_RECEIPTS_PG=1`` (CI), which makes a skip a failure.
"""

from __future__ import annotations

import gzip
import hashlib
import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine

from analysis import d1_selection as S
from analysis import d1_visibility as V
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import price_capture as PC
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import universe_run as UR
from tests.test_d1_visibility_receipts_pg import db  # noqa: F401 - the migration-built schema fixture

pytestmark = pytest.mark.xdist_group("postgres")

P1, P2 = "US000000000401", "US000000000402"
DAY = date(2026, 12, 9)
QUALIFIED = [EC.PRODUCER_VERSION, PC.PRODUCER_VERSION, UR.PRODUCER_VERSION]
ROGUE = "d1-price-capture-UNQUALIFIED"


@pytest.fixture()
def writer(db: Engine) -> Engine:  # noqa: F811
    from tests.d1_forward_support import writer_engine_for

    eng = writer_engine_for(db)
    yield eng
    eng.dispose()


def _bar(perma: str, close: str) -> dict:
    return {"perma_ticker": perma, "request_ticker": perma, "session_date": DAY, "open": None,
            "close": Decimal(close), "volume": Decimal(1000), "div_cash": Decimal(0), "split_factor": Decimal(1),
            "response_sha256": "d" * 64, "retrieved_at": datetime(2026, 12, 9, 23, 30, tzinfo=UTC)}


def _bars(writer: Engine, ids: list[str]) -> dict:
    at = ST.db_now(writer) + timedelta(seconds=1)
    return RD.read_bars(writer, ids, DAY, DAY, [DAY], at, QUALIFIED)


def test_p1_a_bar_written_by_an_unqualified_version_and_swept_by_a_qualified_one_is_unproven(writer: Engine) -> None:
    ST.store_rows(writer, PC.STORE, [_bar(P1, "10")], producer_version=ROGUE, run_id="rogue")  # no receipt
    ST.store_rows(writer, PC.STORE, [_bar(P2, "20")], producer_version=PC.PRODUCER_VERSION, run_id="cap")
    swept = ST.sweep(writer, PC.STORE, producer_version=PC.PRODUCER_VERSION, run_id="cap-sweep")
    assert {r.key for r in swept} == {f"{P1}|{DAY}", f"{P2}|{DAY}"}  # the capture's sweep receipts both
    got = _bars(writer, [P1, P2])
    rogue, own = got[P1][DAY], got[P2][DAY]
    assert (rogue.status, rogue.reason, rogue.rows, rogue.one) == (V.UNPROVEN, RD.UNQUALIFIED_ROW, (), None)
    assert rogue.exclusion == S.EXCLUDED_UNKNOWN_AVAILABILITY
    assert rogue.stored[0]["producer_version"] == ROGUE
    assert own.status == V.VISIBLE and own.one["close"] == Decimal(20)  # the control: a qualified row reads


def test_p1_a_key_whose_seen_rows_include_an_unqualified_version_is_never_visible(writer: Engine) -> None:
    # a qualified version and a later unqualified one, both seen by one qualified receipt: not "revised", unproven
    ST.store_rows(writer, PC.STORE, [_bar(P1, "10")], producer_version=PC.PRODUCER_VERSION, run_id="cap")
    ST.store_rows(writer, PC.STORE, [_bar(P1, "11")], producer_version=ROGUE, run_id="rogue")
    ST.sweep(writer, PC.STORE, producer_version=PC.PRODUCER_VERSION, run_id="cap-sweep")
    read = _bars(writer, [P1])[P1][DAY]
    assert (read.status, read.reason) == (V.UNPROVEN, RD.UNQUALIFIED_ROW)
    # the reader's override is only for unqualified rows: with the rogue version also qualified it is revised
    at = ST.db_now(writer) + timedelta(seconds=1)
    both = RD.read_bars(writer, [P1], DAY, DAY, [DAY], at, [*QUALIFIED, ROGUE])[P1][DAY]
    assert both.status == V.VISIBLE and len(both.rows) == 2 and both.exclusion == S.EXCLUDED_REVISED_INPUT


def _snapshot(records: list[dict]) -> dict:
    body = V.snapshot_body(records)
    return {"kind": UR.SNAPSHOT_KIND, "session_date": DAY, "source_query_sha256": "e" * 64,
            "body": gzip.compress(body, mtime=0), "body_sha256": hashlib.sha256(body).hexdigest(),
            "n_records": len(json.loads(body)), "retrieved_at": datetime(2026, 12, 9, 23, 52, tzinfo=UTC)}


def test_p2_an_unqualified_snapshot_swept_by_the_price_capture_is_unproven(writer: Engine) -> None:
    rec = [{"t": "sm", "entity_id": "E1", "cik": 999001, "name": "ALFA", "is_active": True, "delisted_at": None,
            "source": "t"}]
    ST.store_rows(writer, "d1_snapshots", [_snapshot(rec)], producer_version="d1-universe-run-UNQUALIFIED",
                  run_id="rogue")
    ST.sweep(writer, "d1_snapshots", producer_version=PC.PRODUCER_VERSION, run_id="cap-sweep")  # P2's route
    at = ST.db_now(writer) + timedelta(seconds=1)
    read = RD.read_snapshot(writer, UR.SNAPSHOT_KIND, DAY, at, [PC.PRODUCER_VERSION])
    assert (read.status, read.reason, read.one) == (V.UNPROVEN, RD.UNQUALIFIED_ROW, None)
    assert RD.read_snapshot(writer, UR.SNAPSHOT_KIND, DAY, at, QUALIFIED).status == V.UNPROVEN


_INSERT_FILING = text(
    "INSERT INTO d1_edgar_filings (accession, form, filer_ciks, acceptance_utc, items, cover_12b, filer_sic, "
    "source_url, body_sha256, row_sha256, retrieved_at, producer_version, run_id) VALUES (:acc, '8-K', "
    "CAST(:ciks AS text[]), :at, CAST(:items AS text[]), NULL, CAST(:sic AS jsonb), 'https://example.invalid/x', "
    ":h, :h, :at, :v, 'insert-alone')")


def test_p3_a_row_whose_hash_raises_reads_inconsistent(writer: Engine) -> None:
    acc, good = "0000999001-26-000077", "0000999002-26-000078"
    t = datetime(2026, 12, 9, 15, tzinfo=UTC)
    with writer.begin() as conn:  # INSERT alone, as the writer role can: a filer_sic not covering the filer
        conn.execute(_INSERT_FILING, {"acc": acc, "ciks": ["0000999001"], "at": t, "items": ["2.02"], "sic": "{}",
                                      "h": "a" * 64, "v": EC.PRODUCER_VERSION})
    with pytest.raises(ValueError):
        V.row_sha256("d1_edgar_filings", {"accession": acc, "form": "8-K", "filer_ciks": ["0000999001"],
                                          "acceptance_utc": t, "items": ["2.02"], "cover_12b": None,
                                          "filer_sic": {}})
    row = {"accession": good, "form": "8-K", "filer_ciks": ["0000999002"], "acceptance_utc": t, "items": ["1.01"],
           "cover_12b": None, "filer_sic": {"0000999002": "3571"}, "source_url": "https://example.invalid/y",
           "body_sha256": "b" * 64, "retrieved_at": t}
    ST.store_rows(writer, EC.STORE, [row], producer_version=EC.PRODUCER_VERSION, run_id="col")
    ST.sweep(writer, EC.STORE, producer_version=EC.PRODUCER_VERSION, run_id="col-sweep")
    got = RD.read_filings(writer, [acc, good], ST.db_now(writer) + timedelta(seconds=1), QUALIFIED)
    assert got[acc].status == V.INCONSISTENT and got[acc].one is None
    assert got[acc].exclusion == S.EXCLUDED_UNKNOWN_AVAILABILITY
    assert got[good].status == V.VISIBLE  # one bad row never fails the read of the others


def test_p3_a_snapshot_whose_body_does_not_decompress_reads_inconsistent(writer: Engine) -> None:
    rec = [{"t": "sm", "entity_id": "E1", "cik": 999001, "name": "ALFA", "is_active": True, "delisted_at": None,
            "source": "t"}]
    ST.store_rows(writer, "d1_snapshots", [_snapshot(rec)], producer_version=UR.PRODUCER_VERSION, run_id="ur")
    ST.sweep(writer, "d1_snapshots", producer_version=UR.PRODUCER_VERSION, run_id="ur-sweep")
    with writer.begin() as conn:  # a second version whose body is not gzip, inserted by the writer role
        conn.execute(text(
            "INSERT INTO d1_snapshots (kind, session_date, source_query_sha256, body, body_sha256, n_records, "
            "retrieved_at, producer_version, run_id) VALUES ('security_master', :d, :q, :b, :h, 1, :t, :v, 'x')"),
            {"d": DAY, "q": "e" * 64, "b": b"not gzip", "h": "f" * 64, "t": datetime(2026, 12, 9, 23, tzinfo=UTC),
             "v": UR.PRODUCER_VERSION})
    ST.sweep(writer, "d1_snapshots", producer_version=UR.PRODUCER_VERSION, run_id="ur-sweep-2")
    at = ST.db_now(writer) + timedelta(seconds=1)
    assert RD.read_snapshot(writer, UR.SNAPSHOT_KIND, DAY, at, QUALIFIED).status == V.INCONSISTENT
