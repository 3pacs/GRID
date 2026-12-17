"""The header reader on the store's own rows (PostgreSQL; analysis/d1_edgar_headers.py, GRID #1130).

The collector's own ``poll`` stores an 8-K and an 8-K/A through ``grid_d1_writer`` with receipts and keeps their
bytes; the header reader then reads clock 1 back from those bytes (or from SEC, when they are gone), and the
envelope and card show it at a cutoff after the header run, never before.
"""

from __future__ import annotations

import shutil
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy.engine import Engine

from analysis import d1_edgar_headers as HD
from analysis import d1_event_envelopes as DE
from analysis import d1_research_cards as RC
from analysis import evidence_envelope as E
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import store as ST
from tests.d1_forward_support import FakeSEC, feed_entry, feed_page, index_headers
from tests.test_d1_visibility_receipts_pg import db  # noqa: F401 - the migration-built schema fixture

pytestmark = pytest.mark.xdist_group("postgres")

CIK = "0000999001"
ACC, ACCA = "0000999001-27-000010", "0000999001-27-000011"
T = datetime(2027, 3, 1, 16, 5, 30)


def _base(acc: str) -> str:
    return f"https://www.sec.gov/Archives/edgar/data/{int(CIK)}/{acc.replace('-', '')}/"


def _page(acc: str, form: str, t: datetime) -> bytes:
    raw = index_headers(acc, form, t, filers=[(CIK, "ALPHA", "[4412]")], items=["2.02"],
                        documents=[(form, 1, "a.htm")] if form == "8-K" else [])
    return raw.replace(b"<FILING-DATE>", b"<PERIOD>20270226\n<FILING-DATE>", 1)


def _pages() -> dict[str, bytes]:
    return {EC.FEED_URL.format(start=0, count=EC.FEED_COUNT): feed_page([
                feed_entry(ACCA, "8-K/A", CIK, "ALPHA", T + timedelta(minutes=30)),
                feed_entry(ACC, "8-K", CIK, "ALPHA", T)]),
            _base(ACC) + f"{ACC}-index-headers.html": _page(ACC, "8-K", T),
            _base(ACC) + "a.htm": b"<html><body>no cover</body></html>",
            _base(ACCA) + f"{ACCA}-index-headers.html": _page(ACCA, "8-K/A", T + timedelta(minutes=30))}


@pytest.fixture()
def writer(db: Engine) -> Engine:  # noqa: F811
    from tests.d1_forward_support import writer_engine_for

    eng = writer_engine_for(db)
    yield eng
    eng.dispose()


def _window() -> tuple[datetime, datetime]:
    lo = DE._midnight(T.date())
    return lo, lo + timedelta(days=1)


def test_clock_1_and_the_amendment_come_from_the_kept_bytes_and_show_only_after_the_run(
        db: Engine, writer: Engine, tmp_path: Path) -> None:  # noqa: F811
    end = EC.poll(writer, FakeSEC(_pages()), tmp_path, run_id="poll-1")
    assert end["status"] == "OK" and end["stored_new"] == 2
    before = ST.db_now(db)
    lo, hi = _window()
    got = HD.run(db, tmp_path, lo, hi, run_id="h1", accepted=[EC.PRODUCER_VERSION])
    assert got["counts"] == {HD.DISK: 2, "written": 2}
    links, problems = DE.all_links(tmp_path, ST.db_now(db) + timedelta(seconds=5), [EC.PRODUCER_VERSION])
    assert problems == []
    (et,) = [x for x in links[ACC] if x.kind == E.EVENT_TIME]
    assert et.body["effective"]["value"].isoformat() == "2027-02-26"
    amends = [x for x in links[ACCA] if x.kind == E.AMENDS]
    assert [x.ids for x in amends] == [(DE.event_id(ACC),)] and amends[0].body["basis"] == HD.AMENDS_ONE
    (back,) = [x for x in links[ACC] if x.kind == E.AMENDED_BY]  # the original learns of its amendment
    assert back.ids == (DE.event_id(ACCA),) and back.known_at == amends[0].known_at
    at = max(x.known_at for v in links.values() for x in v) + timedelta(seconds=5)
    hs = {h.event_id: h for h in DE.read_histories(db, lo, hi, at, [EC.PRODUCER_VERSION], links=links)}
    card = RC.card_of(hs[DE.event_id(ACC)], at)
    assert E.canonical(card["body"]["catalyst"]["event_time"])["value"] == "2027-02-26"
    assert [c["kind"] for c in card["body"]["mechanism"]["counterexamples"]] == ["AN_8K_A_MAY_AMEND_IT"]
    early, _ = DE.all_links(tmp_path, before, [EC.PRODUCER_VERSION])
    assert early == {}  # a read before the header run knows no period


def test_without_kept_bytes_only_sec_bytes_that_match_the_row_are_read(db: Engine, writer: Engine,  # noqa: F811
                                                                       tmp_path: Path) -> None:
    EC.poll(writer, FakeSEC(_pages()), tmp_path, run_id="poll-1")
    shutil.rmtree(tmp_path / EC.PRODUCER / "raw")
    lo, hi = _window()
    assert HD.run(db, tmp_path, lo, hi, run_id="h1", accepted=[EC.PRODUCER_VERSION])["counts"] == {
        HD.NO_BYTES: 2, "written": 2}
    sec = FakeSEC(_pages())
    got = HD.run(db, tmp_path, lo, hi, run_id="h2", accepted=[EC.PRODUCER_VERSION], fetch=sec)
    assert got["counts"] == {HD.SEC: 2, "written": 2}
    assert _base(ACC) + "a.htm" in sec.asked  # the 8-K's hash covers its document too
    tampered = {**_pages(), _base(ACCA) + f"{ACCA}-index-headers.html": _page(ACCA, "8-K/A", T).replace(
        b"20270226", b"20270101")}
    shutil.rmtree(tmp_path / HD.PRODUCER)
    got = HD.run(db, tmp_path, lo, hi, run_id="h3", accepted=[EC.PRODUCER_VERSION], fetch=FakeSEC(tampered))
    assert got["counts"] == {HD.SEC: 1, HD.MISMATCH: 1, "written": 2}
