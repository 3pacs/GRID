"""The venue-history load on real PostgreSQL (GRID #1129), writing as ``grid_d1_writer``.

The schema is the migration's own (built by the ``db`` fixture of ``tests/test_d1_visibility_receipts_pg.py`` in a
throwaway schema of ``GRID_TEST_DB_URL``), plus a small ``security_master`` for the links. EDGAR is a dict of
synthetic pages. Without a test database the tests skip, unless ``REQUIRE_D1_RECEIPTS_PG=1`` (CI).
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine

from analysis import d1_listing_venue as LV
from analysis import d1_visibility as V
from ingestion import edgar_acceptance_backfill as EAB
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import price_capture as PC
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import venue_history as VH
from tests.d1_forward_support import COVER_8K_NYSE, FORM25_NYSE, FakeSEC, index_headers
from tests.test_d1_visibility_receipts_pg import db  # noqa: F401 - the migration-built schema fixture

pytestmark = pytest.mark.xdist_group("postgres")

LIST_DAY = date(2026, 12, 9)
UNTIL = date(2026, 12, 10)
C1, C7 = "0000999001", "0000999007"
P1, P2 = "US000000000501", "US000000000502"
# (accession, form, accepted ET (naive), document)
C1_FILINGS = [
    ("0000999001-15-000001", "8-A12B", datetime(2015, 6, 1, 16, 0), None),
    ("0000999001-19-000010", "8-K", datetime(2019, 6, 3, 16, 30), COVER_8K_NYSE),
    ("0000999001-19-000011", "8-K", datetime(2019, 8, 1, 16, 30), COVER_8K_NYSE),  # not the first: not loaded
    ("0000999001-20-000020", "10-K", datetime(2020, 3, 2, 17, 0), COVER_8K_NYSE),
    ("0000999001-26-000099", "8-K", datetime(2026, 12, 10, 9, 0), COVER_8K_NYSE),  # the collector's
]
C7_FILINGS = [("0000999007-09-000001", "25", datetime(2009, 5, 1, 16, 0), FORM25_NYSE)]


def _base(cik: str, acc: str) -> str:
    return f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc.replace('-', '')}/"


def _pages(cik: str, name: str, filings: list) -> dict:
    sub = {"accessionNumber": [a for a, *_ in filings], "form": [f for _, f, *_ in filings],
           "acceptanceDateTime": [t.replace(tzinfo=VH.ET).astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.000Z")
                                  for _, _, t, _ in filings]}
    pages = {VH.SUBMISSIONS_URL.format(name=f"CIK{cik}.json"): json.dumps({"filings": {"recent": sub}}).encode()}
    for acc, form, t, doc in filings:
        docs = [(form, 1, "d.htm")] if doc is not None else []
        pages[_base(cik, acc) + f"{acc}-index-headers.html"] = index_headers(acc, form, t, filers=[(cik, name, "[3571]")],
                                                                              documents=docs)
        if doc is not None:
            pages[_base(cik, acc) + "d.htm"] = doc
    return pages


def _sec(**over) -> FakeSEC:
    pages = {**_pages(C1, "ALFA CORP", C1_FILINGS), **_pages(C7, "OLD ALFA INC", C7_FILINGS)}
    pages.update(over)
    return FakeSEC(pages)


@pytest.fixture()
def read(db: Engine) -> Engine:  # noqa: F811
    with db.begin() as conn:
        conn.execute(text("CREATE TABLE security_master (entity_id text PRIMARY KEY, cik integer, name text NOT NULL, "
                          "is_active boolean NOT NULL DEFAULT true, delisted_at date, source text NOT NULL)"))
        conn.execute(text("CREATE TABLE security_identifiers (id bigserial PRIMARY KEY, entity_id text NOT NULL, "
                          "id_scheme text NOT NULL, id_value text NOT NULL, valid_from date NOT NULL, valid_to date, "
                          "is_primary boolean NOT NULL DEFAULT true, conflict_flag boolean NOT NULL DEFAULT false, "
                          "source text NOT NULL)"))
        for eid, cik, name in (("E1", 999001, "ALFA CORP"), ("E7", 999007, "OLD ALFA INC"), ("E8", 999008, "ZED")):
            conn.execute(text("INSERT INTO security_master (entity_id, cik, name, source) VALUES (:e, :c, :n, 't')"),
                         {"e": eid, "c": cik, "n": name})
        for eid, scheme, value in (("E1", "ticker", "ALFA"), ("E7", "ticker", "al.fa"), ("E8", "ticker", "ZED")):
            conn.execute(text("INSERT INTO security_identifiers (entity_id, id_scheme, id_value, valid_from, source) "
                              "VALUES (:e, :s, :v, DATE '2001-01-01', 't')"), {"e": eid, "s": scheme, "v": value})
    return db


@pytest.fixture()
def writer(db: Engine) -> Engine:  # noqa: F811
    from tests.d1_forward_support import writer_engine_for

    eng = writer_engine_for(db)
    yield eng
    eng.dispose()


def _company_list(writer: Engine, version: str = PC.PRODUCER_VERSION) -> None:
    meta = [{"permaTicker": P1, "ticker": "alfa", "name": "Alfa Corp", "isActive": True, "isADR": False},
            {"permaTicker": P2, "ticker": "zzz", "name": "Zed ADR", "isActive": True, "isADR": True}]
    row = PC.snapshot_row(PC.company_records(json.dumps(meta).encode()), LIST_DAY, ST.db_now(writer))
    stored = ST.store_rows(writer, "d1_snapshots", [row], producer_version=version, run_id="cap")
    ST.receipt_keys(writer, "d1_snapshots", [s.key for s in stored], producer_version=version, run_id="cap")


def _load(writer: Engine, read: Engine, sec: FakeSEC, root, **kw) -> dict:
    return VH.load(writer, read, sec, root, company_list_session=LIST_DAY, until=UNTIL, **kw)


def _rows(writer: Engine) -> list[dict]:
    with writer.connect() as conn:
        return [dict(r) for r in conn.execute(text(
            "SELECT accession, form, producer_version, cover_12b FROM d1_edgar_filings ORDER BY accession")).mappings()]


def _receipts(writer: Engine) -> int:
    with writer.connect() as conn:
        return conn.execute(text("SELECT count(*) FROM d1_visibility_receipts WHERE store = 'd1_edgar_filings'")
                            ).scalar_one()


WANT = ["0000999001-15-000001", "0000999001-19-000010", "0000999001-20-000020", "0000999007-09-000001"]


def test_the_load_stores_the_venue_filings_of_every_linked_cik_under_its_own_version(writer: Engine, read: Engine,
                                                                                  tmp_path) -> None:
    _company_list(writer)
    end = _load(writer, read, _sec(), tmp_path)
    assert end["status"] == "OK", end
    rows = _rows(writer)
    assert [r["accession"] for r in rows] == WANT
    assert {r["producer_version"] for r in rows} == {VH.PRODUCER_VERSION}
    assert all(r["cover_12b"]["rule"] == LV.RULE_VERSION for r in rows)  # the collector's reading, never BREAK by rule
    kinds = {r["accession"]: r["cover_12b"]["kind"] for r in rows}
    assert kinds["0000999001-19-000010"] == "COVER"
    t25 = C7_FILINGS[0][2].replace(tzinfo=VH.ET).astimezone(UTC)  # exactly the collector's own reading
    assert next(r for r in rows if r["form"] == "25")["cover_12b"] == EC.venue_reading("25", t25, FORM25_NYSE, "OK")
    assert _receipts(writer) == 4
    assert (end["included"], end["linked"], end["ciks"], end["to_store"], end["stored_new"]) == (1, 1, 2, 4, 4)
    recs = ST.read_records(tmp_path, VH.PRODUCER)
    cl = next(r for r in recs if r["kind"] == "company_list")
    assert (cl["session"], cl["producer_version"], cl["companies"]) == (LIST_DAY.isoformat(), PC.PRODUCER_VERSION, 2)
    assert len(cl["body_sha256"]) == 64 and cl["row_id"] and cl["snapshot_run_id"] == "cap"
    (company,) = [r for r in recs if r["kind"] == "company"]  # the ADR is not included
    assert (company["perma"], company["ciks"]) == (P1, [C1, C7])
    start = next(r for r in recs if r["kind"] == "run_start")
    assert set(start["code"]["files_sha256"]) == set(VH.CODE) and "dirty" in start["code"]
    assert ST.verify_chain(next((tmp_path / VH.PRODUCER).glob("runs-*.jsonl"))) == []


def test_its_rows_read_unproven_until_the_version_is_qualified(writer: Engine, read: Engine, tmp_path) -> None:
    _company_list(writer)
    _load(writer, read, _sec(), tmp_path)
    at = ST.db_now(writer) + timedelta(seconds=1)
    before = RD.read_filings(writer, WANT, at, [EC.PRODUCER_VERSION, PC.PRODUCER_VERSION])
    assert {r.status for r in before.values()} == {V.UNPROVEN}
    # a qualified collector's sweep receipting them does not help either: R1 still reads them UNPROVEN
    ST.sweep(writer, EC.STORE, producer_version=EC.PRODUCER_VERSION, run_id="col-sweep")
    ST.receipt_keys(writer, EC.STORE, WANT, producer_version=EC.PRODUCER_VERSION, run_id="col-receipt")
    at = ST.db_now(writer) + timedelta(seconds=1)
    again = RD.read_filings(writer, WANT, at, [EC.PRODUCER_VERSION, PC.PRODUCER_VERSION])
    assert {(r.status, r.reason) for r in again.values()} == {(V.UNPROVEN, RD.UNQUALIFIED_ROW)}
    after = RD.read_filings(writer, WANT, at, [EC.PRODUCER_VERSION, VH.PRODUCER_VERSION])
    assert {r.status for r in after.values()} == {V.VISIBLE}


def test_a_dry_run_writes_nothing_and_fetches_no_filing(writer: Engine, read: Engine, tmp_path) -> None:
    _company_list(writer)
    sec = _sec()
    end = _load(writer, read, sec, tmp_path, dry_run=True)
    assert end["status"] == "OK" and end["mode"] == "dry-run" and end["to_store"] == 4
    assert _rows(writer) == [] and _receipts(writer) == 0
    assert all(u.startswith("https://data.sec.gov/submissions/") for u in sec.asked)
    would = [r["accession"] for r in ST.read_records(tmp_path, VH.PRODUCER, ["would_store"])]
    assert would == WANT


def test_a_second_run_stores_nothing_new_and_reports_what_is_stored(writer: Engine, read: Engine, tmp_path) -> None:
    _company_list(writer)
    _load(writer, read, _sec(), tmp_path, run_id="first")
    sec = _sec()
    end = _load(writer, read, sec, tmp_path, run_id="second")
    assert end["status"] == "OK" and (end["already_stored"], end["to_store"], end["stored_new"]) == (4, 0, 0)
    assert all(u.startswith("https://data.sec.gov/submissions/") for u in sec.asked)  # no filing fetched again
    again = [r["accession"] for r in ST.read_records(tmp_path, VH.PRODUCER, ["already_stored"])
             if r["run_id"] == "second"]
    assert again == WANT
    assert len(_rows(writer)) == 4 and _receipts(writer) == 4


def test_a_filing_the_collector_stored_is_never_stored_again(writer: Engine, read: Engine, tmp_path) -> None:
    _company_list(writer)
    f = EC.fetch_filing(_sec(), "0000999001-19-000010", C1, lambda: ST.db_now(writer))
    ST.store_rows(writer, EC.STORE, [f.row], producer_version=EC.PRODUCER_VERSION, run_id="col")
    end = _load(writer, read, _sec(), tmp_path)
    assert (end["already_stored"], end["stored_new"]) == (1, 3)
    versions = {r["accession"]: r["producer_version"] for r in _rows(writer)}
    assert versions["0000999001-19-000010"] == EC.PRODUCER_VERSION  # one version per key: never "revised"


def test_a_failed_filing_makes_the_run_partial_and_the_next_run_stores_it(writer: Engine, read: Engine,
                                                                        tmp_path) -> None:
    _company_list(writer)
    gone = _base(C7, "0000999007-09-000001") + "0000999007-09-000001-index-headers.html"
    end = _load(writer, read, _sec(**{gone: EAB.BackfillError("HTTP 500 after 4 retries")}), tmp_path, run_id="one")
    assert end["status"] == "PARTIAL" and end["incomplete_ciks"] == [C7] and end["failed"] == 1
    end = _load(writer, read, _sec(), tmp_path, run_id="two")
    assert end["status"] == "OK" and end["stored_new"] == 1 and len(_rows(writer)) == 4


def test_a_submissions_history_that_fails_is_reported_incomplete(writer: Engine, read: Engine, tmp_path) -> None:
    _company_list(writer)
    end = _load(writer, read, _sec(**{VH.SUBMISSIONS_URL.format(name=f"CIK{C7}.json"): b"not json"}), tmp_path)
    assert end["status"] == "PARTIAL" and end["incomplete_ciks"] == [C7] and end["stored_new"] == 3


def test_an_http_403_stops_the_run(writer: Engine, read: Engine, tmp_path) -> None:
    _company_list(writer)
    first = _base(C1, "0000999001-15-000001") + "0000999001-15-000001-index-headers.html"
    sec = _sec(**{first: EAB.Blocked("HTTP 403")})
    end = _load(writer, read, sec, tmp_path)
    assert end["status"] == "BLOCKED"
    assert sec.asked[-1] == first  # nothing asked after the block


@pytest.mark.parametrize("case", ["no_list", "unqualified_list", "future_until"])
def test_a_run_without_its_inputs_fails_and_stores_nothing(writer: Engine, read: Engine, tmp_path, case: str) -> None:
    if case == "unqualified_list":
        _company_list(writer, version="d1-price-capture-UNQUALIFIED")
    elif case == "future_until":
        _company_list(writer)
    until = date.today() + timedelta(days=3) if case == "future_until" else UNTIL
    end = VH.load(writer, read, _sec(), tmp_path, company_list_session=LIST_DAY, until=until)
    assert end["status"] == "FAILED" and _rows(writer) == []
    (fail,) = ST.read_records(tmp_path, VH.PRODUCER, ["failure"])
    assert fail["error"] == "RunError"
