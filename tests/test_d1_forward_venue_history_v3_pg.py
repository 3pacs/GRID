"""The venue-history load v3 on real PostgreSQL (GRID #1129, #1131), writing as ``grid_d1_writer``.

The schema is the migration's own (the ``db`` fixture of ``tests/test_d1_visibility_receipts_pg.py``), with v2's
test ``security_master``. EDGAR is the real 1994–1995 pages of ``tests/fixtures/d1_venue_history_v3`` and v2's
synthetic company. Without a test database the tests skip, unless ``REQUIRE_D1_RECEIPTS_PG=1`` (CI).
"""

from __future__ import annotations

import json
from datetime import date

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine

from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import venue_history as VH
from ingestion.d1_forward import venue_history_v3 as V3
from tests.d1_forward_support import FakeSEC
from tests.test_d1_forward_venue_history_pg import (  # noqa: F401 - fixtures
    C1,
    LIST_DAY,
    UNTIL,
    WANT,
    _company_list,
    _receipts,
    _rows,
    _sec,
    read,
    writer,
)
from tests.test_d1_forward_venue_history_v3 import FIX3, MAN3, _pages
from tests.test_d1_visibility_receipts_pg import db  # noqa: F401 - the migration-built schema fixture

pytestmark = pytest.mark.xdist_group("postgres")

IMS = sorted(MAN3["submissions"])
CIKS = sorted({s["cik"] for s in MAN3["submissions"].values()})
COS = tuple({"permaTicker": f"US0000000006{i:02d}", "ticker": f"ims{i}", "name": f"Ims {i}", "isActive": True,
             "isADR": False} for i in range(len(CIKS)))


@pytest.fixture(autouse=True)
def clean_checkout(monkeypatch):
    """Both versions run as from a clean checkout; the refusal itself is tested below."""
    for mod in (VH, V3):
        real = mod.code_identity
        monkeypatch.setattr(mod, "code_identity", lambda real=real: {**real(), "revision": "f" * 40, "dirty": False})


@pytest.fixture()
def ims(read: Engine) -> Engine:  # noqa: F811
    with read.begin() as conn:
        for i, cik in enumerate(CIKS):
            conn.execute(text("INSERT INTO security_master (entity_id, cik, name, source) VALUES (:e, :c, :n, 't')"),
                         {"e": f"EI{i}", "c": int(cik), "n": f"IMS {i}"})
            conn.execute(text("INSERT INTO security_identifiers (entity_id, id_scheme, id_value, valid_from, source) "
                              "VALUES (:e, 'ticker', :t, DATE '2001-01-01', 't')"), {"e": f"EI{i}", "t": f"IMS{i}"})
    return read


def _ims_sec(**over) -> FakeSEC:
    """v2's synthetic EDGAR plus the real 1994–1995 pages, each CIK's submissions holding exactly its fixtures."""
    pages = {**_sec().pages, **_pages(MAN3, FIX3)}
    for cik in CIKS:
        accs = [a for a in IMS if MAN3["submissions"][a]["cik"] == cik]
        sub = {k: [MAN3["submissions"][a][k] for a in accs] for k in ("form", "acceptanceDateTime", "primaryDocument")}
        pages[VH.SUBMISSIONS_URL.format(name=f"CIK{cik}.json")] = json.dumps(
            {"filings": {"recent": {"accessionNumber": accs, **sub}}}).encode()
    pages.update(over)
    return FakeSEC(pages)


def _v3(writer: Engine, read: Engine, sec: FakeSEC, root, **kw) -> dict:  # noqa: F811
    return V3.load(writer, read, sec, root, company_list_session=LIST_DAY, until=UNTIL, **kw)


def _v2(writer: Engine, read: Engine, sec: FakeSEC, root, **kw) -> dict:  # noqa: F811
    return VH.load(writer, read, sec, root, company_list_session=LIST_DAY, until=UNTIL, **kw)


def _versions(writer: Engine) -> dict[str, str]:  # noqa: F811
    with writer.connect() as conn:
        return dict(conn.execute(text("SELECT accession, producer_version FROM d1_edgar_filings")).all())


def test_v2_fails_the_1994_and_1995_filings_and_v3_stores_them(writer: Engine, ims: Engine,  # noqa: F811
                                                                tmp_path) -> None:
    _company_list(writer, extra=COS)
    v2 = _v2(writer, ims, _ims_sec(), tmp_path, run_id="v2")
    assert v2["status"] == "PARTIAL" and v2["failed"] == len(IMS) and v2["incomplete_ciks"] == CIKS
    fails = [r for r in ST.read_records(tmp_path, VH.PRODUCER, ["failure"]) if r["run_id"] == "v2"]
    assert sorted(f["accession"] for f in fails) == IMS and {f["reason"] for f in fails} == {"no SGML header"}
    assert sorted(a for a, v in _versions(writer).items() if v == VH.PRODUCER_VERSION) == WANT  # the rest stored

    v3 = _v3(writer, ims, _ims_sec(), tmp_path, run_id="v3")
    assert v3["status"] == "OK" and v3["incomplete_ciks"] == [] and v3["failed"] == 0
    assert v3["stored_new"] == len(IMS) and v3["date_only"] == len(IMS) and v3["already_stored"] == len(WANT)
    got = _versions(writer)
    assert {a: got[a] for a in IMS} == {a: V3.PRODUCER_VERSION for a in IMS}
    assert {a: got[a] for a in WANT} == {a: VH.PRODUCER_VERSION for a in WANT}  # v2's rows are never touched
    recs = [r for r in ST.read_records(tmp_path, V3.PRODUCER) if r["run_id"] == "v3"]
    assert {r["accession"]: r["basis"] for r in recs if r["kind"] == "fetched"} == {a: V3.IMS_HEADER for a in IMS}
    assert sorted(r["accession"] for r in recs if r["kind"] == "date_only") == IMS  # the marker
    (start,) = [r for r in recs if r["kind"] == "run_start"]
    assert start["producer_version"] == V3.PRODUCER_VERSION and sorted(start["code"]["files_sha256"]) == sorted(V3.CODE)
    with writer.connect() as conn:
        urls = dict(conn.execute(text("SELECT accession, source_url FROM d1_edgar_filings WHERE "
                                      "accession = ANY (CAST(:a AS text[]))"), {"a": IMS}).all())
    assert all(urls[a].endswith(f"{a}.hdr.sgml") for a in IMS)
    again = _v3(writer, ims, _ims_sec(), tmp_path, run_id="again")
    assert again["stored_new"] == 0 and again["to_store"] == 0 and again["status"] == "OK"


def test_its_rows_read_unproven_until_the_version_is_qualified(writer: Engine, ims: Engine,  # noqa: F811
                                                               tmp_path) -> None:
    _company_list(writer, extra=COS)
    assert _v3(writer, ims, _ims_sec(), tmp_path)["status"] == "OK"
    at = ST.db_now(writer)
    without = RD.read_filings(writer, IMS, at, [VH.PRODUCER_VERSION, EC.PRODUCER_VERSION])
    assert {r.status for r in without.values()} == {"UNPROVEN"}
    named = RD.read_filings(writer, IMS, at, [V3.PRODUCER_VERSION])
    assert {r.status for r in named.values()} == {"VISIBLE"}


def test_retry_of_reads_only_the_earlier_runs_incomplete_ciks(writer: Engine, ims: Engine,  # noqa: F811
                                                              tmp_path) -> None:
    _company_list(writer, extra=COS)
    v2 = _v2(writer, ims, _ims_sec(), tmp_path, run_id="v2")
    assert v2["status"] == "PARTIAL" and C1 not in v2["incomplete_ciks"]
    sec = _ims_sec()
    end = _v3(writer, ims, sec, tmp_path, run_id="retry", retry_of="v2")
    assert end["status"] == "OK" and end["retry_ciks"] == len(CIKS) and end["stored_new"] == len(IMS)
    asked = [u for u in sec.asked if "submissions" in u]
    assert sorted(asked) == sorted(VH.SUBMISSIONS_URL.format(name=f"CIK{c}.json") for c in CIKS)  # not C1's
    assert end["retry_ciks_unlinked"] == []


@pytest.mark.parametrize("retry_of", ["missing", "dry"])
def test_a_retry_of_a_run_it_cannot_trust_is_refused_before_any_write(writer: Engine, ims: Engine,  # noqa: F811
                                                                      tmp_path, retry_of: str) -> None:
    _company_list(writer, extra=COS)
    _v2(writer, ims, _ims_sec(), tmp_path, run_id="dry", dry_run=True)
    f = EC.fetch_filing(_sec(), "0000999001-19-000010", C1, lambda: ST.db_now(writer))
    ST.store_rows(writer, EC.STORE, [f.row], producer_version=EC.PRODUCER_VERSION, run_id="no-receipt")
    sec = _ims_sec()
    end = _v3(writer, ims, sec, tmp_path, run_id="refused", retry_of=retry_of)
    assert end["status"] == "FAILED" and _receipts(writer) == 0 and sec.asked == []  # no sweep, no fetch


@pytest.mark.parametrize("dirty", [None, True])
def test_a_load_from_a_checkout_that_is_not_clean_is_refused_before_any_write(writer: Engine, ims: Engine,  # noqa: F811
                                                                             tmp_path, monkeypatch, dirty) -> None:
    _company_list(writer, extra=COS)
    f = EC.fetch_filing(_sec(), "0000999001-19-000010", C1, lambda: ST.db_now(writer))
    ST.store_rows(writer, EC.STORE, [f.row], producer_version=EC.PRODUCER_VERSION, run_id="no-receipt")
    monkeypatch.setattr(V3, "code_identity", lambda: {"files_sha256": {}, "revision": None, "dirty": dirty})
    sec = _ims_sec()
    end = _v3(writer, ims, sec, tmp_path)
    assert end["status"] == "FAILED" and _receipts(writer) == 0 and len(_rows(writer)) == 1 and sec.asked == []
    (fail,) = ST.read_records(tmp_path, V3.PRODUCER, ["failure"])
    assert "clean checkout" in fail["reason"]
    assert _v3(writer, ims, _ims_sec(), tmp_path, dry_run=True)["status"] == "OK"  # a dry run writes nothing


def test_the_sweep_runs_only_after_the_input_checks(writer: Engine, ims: Engine, tmp_path) -> None:  # noqa: F811
    f = EC.fetch_filing(_sec(), "0000999001-19-000010", C1, lambda: ST.db_now(writer))
    ST.store_rows(writer, EC.STORE, [f.row], producer_version=EC.PRODUCER_VERSION, run_id="no-receipt")
    assert _v3(writer, ims, _ims_sec(), tmp_path, run_id="refused")["status"] == "FAILED"  # no company list
    assert _receipts(writer) == 0
    _company_list(writer, extra=COS)
    _v3(writer, ims, _ims_sec(), tmp_path, run_id="swept")
    swept = [r for r in ST.read_records(tmp_path, V3.PRODUCER, ["receipt"]) if r.get("sweep")]
    assert [(r["key"], r["run_id"], r["producer_version"]) for r in swept] == [
        ("0000999001-19-000010", "swept", V3.PRODUCER_VERSION)]


def test_a_date_only_ims_filing_within_a_year_of_until_is_refused(writer: Engine, ims: Engine,  # noqa: F811
                                                                  tmp_path) -> None:
    _company_list(writer, extra=COS)
    end = V3.load(writer, ims, _ims_sec(), tmp_path, company_list_session=LIST_DAY, until=date(1995, 6, 1))
    fails = {r["accession"]: r["reason"] for r in ST.read_records(tmp_path, V3.PRODUCER, ["failure"])
             if r.get("accession")}
    assert end["status"] == "PARTIAL"
    # accepted 1994-06-01 or later: within a year of --until 1995-06-01 (the earlier ones are before it, or past it)
    near = {a for a in IMS if "1994-06-01" <= MAN3["submissions"][a]["acceptanceDateTime"][:10] < "1995-06-01"}
    assert near and {a: fails[a] for a in near} == {a: "a date-only filing within a year of --until" for a in near}
    assert not [r for r in _rows(writer) if r["accession"] in near]


def test_v3_never_runs_beside_a_v2_run(writer: Engine, ims: Engine, tmp_path) -> None:  # noqa: F811
    _company_list(writer, extra=COS)
    with ST.RunLog(tmp_path, VH.PRODUCER, VH.PRODUCER_VERSION, "v2-running"), pytest.raises(ST.Busy):
        _v3(writer, ims, _ims_sec(), tmp_path)
    assert _rows(writer) == []
