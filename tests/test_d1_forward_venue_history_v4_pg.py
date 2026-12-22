"""The venue-history load v4 on real PostgreSQL (GRID #1129, #1131), writing as ``grid_d1_writer``.

The schema is the migration's own (the ``db`` fixture of ``tests/test_d1_visibility_receipts_pg.py``), with v2's
test ``security_master``. EDGAR is the real 2018-10-01 pages of ``tests/fixtures/d1_venue_history_v4`` and v2's
synthetic company. Without a test database the tests skip, unless ``REQUIRE_D1_RECEIPTS_PG=1`` (CI).
"""

from __future__ import annotations

import json

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine

from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import venue_history as VH
from ingestion.d1_forward import venue_history_v3 as V3
from ingestion.d1_forward import venue_history_v4 as V4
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
from tests.test_d1_forward_venue_history_v3 import _pages
from tests.test_d1_forward_venue_history_v4 import FIX4, MAN4
from tests.test_d1_visibility_receipts_pg import db  # noqa: F401 - the migration-built schema fixture

pytestmark = pytest.mark.xdist_group("postgres")

EMPTY = sorted(MAN4["submissions"])
CIKS = sorted({s["cik"] for s in MAN4["submissions"].values()})
COS = tuple({"permaTicker": f"US0000000007{i:02d}", "ticker": f"emp{i}", "name": f"Emp {i}", "isActive": True,
             "isADR": False} for i in range(len(CIKS)))


@pytest.fixture(autouse=True)
def clean_checkout(monkeypatch):
    """Every version runs as from a clean checkout; the refusal itself is tested below."""
    for mod in (VH, V3, V4):
        real = mod.code_identity
        monkeypatch.setattr(mod, "code_identity", lambda real=real: {**real(), "revision": "f" * 40, "dirty": False})


@pytest.fixture()
def emp(read: Engine) -> Engine:  # noqa: F811
    with read.begin() as conn:
        for i, cik in enumerate(CIKS):
            conn.execute(text("INSERT INTO security_master (entity_id, cik, name, source) VALUES (:e, :c, :n, 't')"),
                         {"e": f"EM{i}", "c": int(cik), "n": f"EMP {i}"})
            conn.execute(text("INSERT INTO security_identifiers (entity_id, id_scheme, id_value, valid_from, source) "
                              "VALUES (:e, 'ticker', :t, DATE '2001-01-01', 't')"), {"e": f"EM{i}", "t": f"EMP{i}"})
    return read


def _emp_sec(**over) -> FakeSEC:
    """v2's synthetic EDGAR plus the real 2018-10-01 pages, each CIK's submissions holding exactly its fixture."""
    pages = {**_sec().pages, **_pages(MAN4, FIX4)}
    for cik in CIKS:
        accs = [a for a in EMPTY if MAN4["submissions"][a]["cik"] == cik]
        sub = {k: [MAN4["submissions"][a][k] for a in accs] for k in ("form", "acceptanceDateTime", "primaryDocument")}
        pages[VH.SUBMISSIONS_URL.format(name=f"CIK{cik}.json")] = json.dumps(
            {"filings": {"recent": {"accessionNumber": accs, **sub}}}).encode()
    pages.update(over)
    return FakeSEC(pages)


def _load(mod, writer: Engine, read: Engine, sec: FakeSEC, root, **kw) -> dict:  # noqa: F811
    return mod.load(writer, read, sec, root, company_list_session=LIST_DAY, until=UNTIL, **kw)


def _versions(writer: Engine) -> dict[str, str]:  # noqa: F811
    with writer.connect() as conn:
        return dict(conn.execute(text("SELECT accession, producer_version FROM d1_edgar_filings")).all())


def test_v2_and_v3_fail_the_empty_acceptance_filings_and_v4_stores_them(writer: Engine, emp: Engine,  # noqa: F811
                                                                        tmp_path) -> None:
    _company_list(writer, extra=COS)
    v2 = _load(VH, writer, emp, _emp_sec(), tmp_path, run_id="v2")
    assert v2["status"] == "PARTIAL" and v2["failed"] == len(EMPTY) and v2["incomplete_ciks"] == CIKS
    v3 = _load(V3, writer, emp, _emp_sec(), tmp_path, run_id="v3", retry_of="v2")
    assert v3["status"] == "PARTIAL" and v3["failed"] == len(EMPTY) and v3["incomplete_ciks"] == CIKS
    fails = [r for r in ST.read_records(tmp_path, VH.PRODUCER, ["failure"]) if r["run_id"] in ("v2", "v3")]
    assert sorted(f["accession"] for f in fails) == sorted(EMPTY * 2)
    assert {f["reason"][:12] for f in fails} == {"time data ''"}
    assert sorted(a for a, v in _versions(writer).items() if v == VH.PRODUCER_VERSION) == WANT  # the rest stored

    v4 = _load(V4, writer, emp, _emp_sec(), tmp_path, run_id="v4", retry_of="v3")
    assert v4["status"] == "OK" and v4["incomplete_ciks"] == [] and v4["failed"] == 0
    assert v4["stored_new"] == len(EMPTY) and v4["date_only"] == 0 and v4["retry_ciks"] == len(CIKS)
    got = _versions(writer)
    assert {a: got[a] for a in EMPTY} == {a: V4.PRODUCER_VERSION for a in EMPTY}
    assert {a: got[a] for a in WANT} == {a: VH.PRODUCER_VERSION for a in WANT}  # v2's rows are never touched
    recs = [r for r in ST.read_records(tmp_path, V4.PRODUCER) if r["run_id"] == "v4"]
    fetched = {r["accession"]: r for r in recs if r["kind"] == "fetched"}
    assert {a: r["basis"] for a, r in fetched.items()} == {a: V4.EMPTY_ACCEPTANCE for a in EMPTY}
    assert {a: r["acceptance_utc"] for a, r in fetched.items()} == {
        a: VH._iso(VH._accepted(MAN4["submissions"][a]["acceptanceDateTime"])) for a in EMPTY}
    assert not [r for r in recs if r["kind"] == "date_only"]
    (start,) = [r for r in recs if r["kind"] == "run_start"]
    assert start["producer_version"] == V4.PRODUCER_VERSION and sorted(start["code"]["files_sha256"]) == sorted(V4.CODE)
    assert start["retry_of"] == "v3"
    with writer.connect() as conn:
        rows = {r.accession: r for r in conn.execute(text(
            "SELECT accession, source_url, acceptance_utc FROM d1_edgar_filings WHERE "
            "accession = ANY (CAST(:a AS text[]))"), {"a": EMPTY})}
    assert all(rows[a].source_url.endswith(f"{a}.hdr.sgml") for a in EMPTY)
    assert {a: rows[a].acceptance_utc for a in EMPTY} == {
        a: VH._accepted(MAN4["submissions"][a]["acceptanceDateTime"]) for a in EMPTY}
    again = _load(V4, writer, emp, _emp_sec(), tmp_path, run_id="again")
    assert again["stored_new"] == 0 and again["to_store"] == 0 and again["status"] == "OK"


def test_its_rows_read_unproven_until_the_version_is_qualified(writer: Engine, emp: Engine,  # noqa: F811
                                                               tmp_path) -> None:
    _company_list(writer, extra=COS)
    assert _load(V4, writer, emp, _emp_sec(), tmp_path)["status"] == "OK"
    at = ST.db_now(writer)
    without = RD.read_filings(writer, EMPTY, at, [VH.PRODUCER_VERSION, V3.PRODUCER_VERSION, EC.PRODUCER_VERSION])
    assert {r.status for r in without.values()} == {"UNPROVEN"}
    named = RD.read_filings(writer, EMPTY, at, [V4.PRODUCER_VERSION])
    assert {r.status for r in named.values()} == {"VISIBLE"}


def test_retry_of_the_v3_retry_reads_only_its_incomplete_ciks(writer: Engine, emp: Engine,  # noqa: F811
                                                              tmp_path) -> None:
    _company_list(writer, extra=COS)
    _load(VH, writer, emp, _emp_sec(), tmp_path, run_id="v2")
    v3 = _load(V3, writer, emp, _emp_sec(), tmp_path, run_id="v3", retry_of="v2")
    assert v3["status"] == "PARTIAL" and C1 not in v3["incomplete_ciks"]
    sec = _emp_sec()
    end = _load(V4, writer, emp, sec, tmp_path, run_id="retry", retry_of="v3")
    assert end["status"] == "OK" and end["retry_ciks"] == len(CIKS) and end["stored_new"] == len(EMPTY)
    asked = [u for u in sec.asked if "submissions" in u]
    assert sorted(asked) == sorted(VH.SUBMISSIONS_URL.format(name=f"CIK{c}.json") for c in CIKS)  # not C1's
    assert end["retry_ciks_unlinked"] == []


@pytest.mark.parametrize("retry_of", ["missing", "dry"])
def test_a_retry_of_a_run_it_cannot_trust_is_refused_before_any_write(writer: Engine, emp: Engine,  # noqa: F811
                                                                      tmp_path, retry_of: str) -> None:
    _company_list(writer, extra=COS)
    _load(V3, writer, emp, _emp_sec(), tmp_path, run_id="dry", dry_run=True)
    f = EC.fetch_filing(_sec(), "0000999001-19-000010", C1, lambda: ST.db_now(writer))
    ST.store_rows(writer, EC.STORE, [f.row], producer_version=EC.PRODUCER_VERSION, run_id="no-receipt")
    sec = _emp_sec()
    end = _load(V4, writer, emp, sec, tmp_path, run_id="refused", retry_of=retry_of)
    assert end["status"] == "FAILED" and _receipts(writer) == 0 and sec.asked == []  # no sweep, no fetch


@pytest.mark.parametrize("dirty", [None, True])
def test_a_load_from_a_checkout_that_is_not_clean_is_refused_before_any_write(writer: Engine, emp: Engine,  # noqa: F811
                                                                             tmp_path, monkeypatch, dirty) -> None:
    _company_list(writer, extra=COS)
    f = EC.fetch_filing(_sec(), "0000999001-19-000010", C1, lambda: ST.db_now(writer))
    ST.store_rows(writer, EC.STORE, [f.row], producer_version=EC.PRODUCER_VERSION, run_id="no-receipt")
    monkeypatch.setattr(V4, "code_identity", lambda: {"files_sha256": {}, "revision": None, "dirty": dirty})
    sec = _emp_sec()
    end = _load(V4, writer, emp, sec, tmp_path)
    assert end["status"] == "FAILED" and _receipts(writer) == 0 and len(_rows(writer)) == 1 and sec.asked == []
    (fail,) = ST.read_records(tmp_path, V4.PRODUCER, ["failure"])
    assert "clean checkout" in fail["reason"]
    assert _load(V4, writer, emp, _emp_sec(), tmp_path, dry_run=True)["status"] == "OK"  # a dry run writes nothing


def test_the_sweep_runs_only_after_the_input_checks(writer: Engine, emp: Engine, tmp_path) -> None:  # noqa: F811
    f = EC.fetch_filing(_sec(), "0000999001-19-000010", C1, lambda: ST.db_now(writer))
    ST.store_rows(writer, EC.STORE, [f.row], producer_version=EC.PRODUCER_VERSION, run_id="no-receipt")
    assert _load(V4, writer, emp, _emp_sec(), tmp_path, run_id="refused")["status"] == "FAILED"  # no company list
    assert _receipts(writer) == 0
    _company_list(writer, extra=COS)
    _load(V4, writer, emp, _emp_sec(), tmp_path, run_id="swept")
    swept = [r for r in ST.read_records(tmp_path, V4.PRODUCER, ["receipt"]) if r.get("sweep")]
    assert [(r["key"], r["run_id"], r["producer_version"]) for r in swept] == [
        ("0000999001-19-000010", "swept", V4.PRODUCER_VERSION)]


@pytest.mark.parametrize("other", [VH.PRODUCER_VERSION, V3.PRODUCER_VERSION])
def test_v4_never_runs_beside_a_v2_or_v3_run(writer: Engine, emp: Engine, tmp_path, other: str) -> None:  # noqa: F811
    _company_list(writer, extra=COS)
    with ST.RunLog(tmp_path, VH.PRODUCER, other, "running"), pytest.raises(ST.Busy):
        _load(V4, writer, emp, _emp_sec(), tmp_path)
    assert _rows(writer) == []
