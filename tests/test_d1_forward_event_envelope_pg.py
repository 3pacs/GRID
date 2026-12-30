"""8-K evidence envelopes on real PostgreSQL (GRID #1130, first slice): rows stored as ``grid_d1_writer`` by the
store's own write path, receipted, then read back through the qualified reader at a cutoff.

The schema is the migration's own, built by the ``db`` fixture of ``tests/test_d1_visibility_receipts_pg.py`` in a
throwaway schema of ``GRID_TEST_DB_URL``. Without a test database the tests skip, unless
``REQUIRE_D1_RECEIPTS_PG=1`` (CI), which makes a skip a failure.
"""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest
from sqlalchemy.engine import Engine

from analysis import d1_event_envelopes as DE
from analysis import d1_selection as S
from analysis import d1_visibility as V
from analysis import evidence_envelope as E
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST
from tests.test_d1_visibility_receipts_pg import db  # noqa: F401 - the migration-built schema fixture

pytestmark = pytest.mark.xdist_group("postgres")

QUALIFIED = [EC.PRODUCER_VERSION]
ROGUE = "d1-edgar-collector-UNQUALIFIED"


@pytest.fixture()
def writer(db: Engine) -> Engine:  # noqa: F811
    from tests.d1_forward_support import writer_engine_for

    eng = writer_engine_for(db)
    yield eng
    eng.dispose()


def _filing(acc: str, accepted: datetime, *, form: str = "8-K", items=("2.02",), sic: str = "3571") -> dict:
    cik = "0000" + acc[4:10]
    return {"accession": acc, "form": form, "filer_ciks": [cik], "acceptance_utc": accepted,
            "items": None if items is None else list(items), "cover_12b": None, "filer_sic": {cik: sic},
            "source_url": f"https://example.invalid/{acc}-index-headers.html", "body_sha256": "b" * 64,
            "retrieved_at": accepted + timedelta(minutes=2)}


def _store(writer: Engine, rows: list[dict], *, receipt: bool = True, version: str = EC.PRODUCER_VERSION) -> None:
    stored = ST.store_rows(writer, EC.STORE, rows, producer_version=version, run_id="test")
    if receipt:
        ST.receipt_keys(writer, EC.STORE, [s.key for s in stored], producer_version=EC.PRODUCER_VERSION,
                        run_id="test-receipt")


def _histories(writer: Engine, lo: datetime, hi: datetime, at: datetime) -> dict[str, E.EventHistory]:
    return {h.event_id.split(":", 1)[1]: h for h in DE.read_histories(writer, lo, hi, at, QUALIFIED)}


def test_stored_8ks_read_back_as_envelopes_and_corrections_add_versions(writer: Engine) -> None:
    now = ST.db_now(writer)
    a = now - timedelta(hours=1)
    lo, hi = a - timedelta(hours=1), a + timedelta(hours=1)
    f1, f2, amend, venue = ("0000999001-26-000001", "0000999002-26-000002", "0000999001-26-000003",
                            "0000999003-26-000004")
    _store(writer, [_filing(f1, a), _filing(f2, a, items=("1.01", "9.01")),
                    _filing(amend, a, form="8-K/A", items=("2.02",)), _filing(venue, a, form="25-NSE", items=None)])
    c1 = ST.db_now(writer)  # every earlier write committed before this instant

    got = _histories(writer, lo, hi, c1)
    assert set(got) == {f1, f2, amend}  # the Form 25 is not an event
    assert all(h.status == V.VISIBLE and len(h.versions) == 1 and h.exclusion is None for h in got.values())
    assert {h.listing for h in got.values()} == {DE.LISTED_RECEIPT}
    assert got[f1].current.content["event_type"]["d1_family"] == "D1-F1"
    assert got[f2].current.content["event_type"]["d1_family"] == "D1-F2"
    assert got[amend].current.content["relation"]["kind"] == E.AMENDMENT
    first = got[f1].current
    assert first.content["clocks"]["first_public"]["value"] == a
    assert first.content["clocks"]["stored"]["value"] <= c1
    assert first.content["source"]["content_sha256"] == V.row_sha256(EC.STORE, _filing(f1, a))

    # a corrected observation of f1 (its SIC changed) is a second row: a new version, the first kept
    _store(writer, [_filing(f1, a, sic="7372")])
    c2 = ST.db_now(writer)  # every earlier write committed before this instant
    later = _histories(writer, lo, hi, c2)[f1]
    assert later.exclusion == S.EXCLUDED_REVISED_INPUT and len(later.versions) == 2
    assert later.versions[0].version_id == first.version_id
    assert later.versions[1].supersedes == first.version_id
    assert later.versions[1].content["attributes"]["filer_sic"] == {"0000999001": "7372"}
    # read again at the earlier cutoff, history is exactly what it was then
    again = _histories(writer, lo, hi, c1)[f1]
    assert [v.version_id for v in again.versions] == [first.version_id] and E.is_prefix(again, later)


def test_unreceipted_unqualified_and_later_rows_give_no_version(writer: Engine) -> None:
    now = ST.db_now(writer)
    a = now - timedelta(hours=1)
    lo, hi = a - timedelta(hours=1), a + timedelta(hours=1)
    plain, rogue, late = "0000999011-26-000001", "0000999012-26-000002", "0000999013-26-000003"
    _store(writer, [_filing(plain, a)], receipt=False)
    _store(writer, [_filing(rogue, a)], version=ROGUE)  # receipted by the qualified version, written by a rogue
    c = ST.db_now(writer)  # every earlier write committed before this instant
    _store(writer, [_filing(late, a)])  # stored after the cutoff

    got = _histories(writer, lo, hi, c)
    assert set(got) == {plain, rogue}  # the later filing is not listed at c
    assert (got[plain].status, got[plain].versions, got[plain].exclusion) == \
        (V.UNPROVEN, (), S.EXCLUDED_UNKNOWN_AVAILABILITY)
    # review note 1: a key listed by stored_at alone says so; one with a receipt visible by c says that
    assert (got[plain].listing, got[rogue].listing) == (DE.LISTED_STORED_ONLY, DE.LISTED_RECEIPT)
    assert (got[rogue].status, got[rogue].versions) == (V.UNPROVEN, ())
    raw = RD.read_filings(writer, [rogue], c, QUALIFIED)[rogue]
    assert raw.reason == RD.UNQUALIFIED_ROW
    # at a later cutoff the late filing reads, and the unreceipted one still does not
    c2 = ST.db_now(writer)  # every earlier write committed before this instant
    got2 = _histories(writer, lo, hi, c2)
    assert got2[late].status == V.VISIBLE and got2[plain].status == V.UNPROVEN


def test_a_receipt_after_the_cutoff_does_not_make_a_key_durably_listed(writer: Engine) -> None:
    now = ST.db_now(writer)
    a = now - timedelta(hours=1)
    acc = "0000999021-26-000001"
    _store(writer, [_filing(acc, a)], receipt=False)
    c = ST.db_now(writer)
    ST.receipt_keys(writer, EC.STORE, [acc], producer_version=EC.PRODUCER_VERSION, run_id="late-receipt")
    assert DE.receipted_by(writer, [acc], c) == set()
    assert DE.receipted_by(writer, [acc], ST.db_now(writer)) == {acc}
    (h,) = DE.read_histories(writer, a - timedelta(hours=1), a + timedelta(hours=1), c, QUALIFIED)
    assert (h.listing, h.status, h.versions) == (DE.LISTED_STORED_ONLY, V.UNPROVEN, ())


def test_links_passed_to_the_read_ride_beside_the_versions(writer: Engine) -> None:
    now = ST.db_now(writer)
    a = now - timedelta(hours=1)
    acc = "0000999031-26-000001"
    _store(writer, [_filing(acc, a)])
    c = ST.db_now(writer)
    body = {"ids": ["tiingo-perma:US000000000031"], "basis": "IDENTITY_RUN_AT_D", "known_at": c,
            "known_at_basis": "DECISION_LOG_RUN_END_DB_CLOCK", "effective": {"value": None, "basis": "EVENT_DAY0"},
            "source": {"record": "test"}}
    x = E.link(E.SECURITY, DE.event_id(acc), body)
    lo, hi = a - timedelta(hours=1), a + timedelta(hours=1)
    (h,) = DE.read_histories(writer, lo, hi, c, QUALIFIED, links={acc: (x,)})
    (plain,) = DE.read_histories(writer, lo, hi, c, QUALIFIED)
    assert h.links == (x,) and [v.version_id for v in h.versions] == [v.version_id for v in plain.versions]
