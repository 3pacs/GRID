"""The forward universe-and-identity run on real PostgreSQL (GRID #1129): the ``security_master`` snapshot as
``grid_d1_writer``, and the decision at D over the stores' strict replays.

The schema is the migration's own, built by the ``db`` fixture of ``tests/test_d1_visibility_receipts_pg.py`` in a
throwaway schema of ``GRID_TEST_DB_URL``. ``security_master`` and ``security_identifiers`` are created in the same
schema with the columns the run reads. The inputs are synthetic and stored through the producers' write path. The
database clock cannot be set to a past D, so the tests set the run's D to an instant just after the inputs were
receipted (``universe_run.deadline``): the replay itself is unchanged. Without a test database the tests skip,
unless ``REQUIRE_D1_RECEIPTS_PG=1`` (CI), which makes a skip a failure.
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

from analysis import d1_listing_venue as LV
from analysis import d1_selection as S
from analysis import d1_visibility as V
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import price_capture as PC
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import universe_run as UR
from tests.d1_forward_support import WeekdayCalendar
from tests.test_d1_visibility_receipts_pg import db  # noqa: F401 - the migration-built schema fixture

pytestmark = pytest.mark.xdist_group("postgres")

CAL = WeekdayCalendar()
SESSION = date(2026, 12, 9)
P1 = "US000000000301"
C1, C2, C9 = "0000999001", "0000999002", "0000999009"
QUALIFIED = [EC.PRODUCER_VERSION, PC.PRODUCER_VERSION, UR.PRODUCER_VERSION]


def et(*a: int) -> datetime:
    return datetime(*a, tzinfo=S.ET).astimezone(UTC)


@pytest.fixture()
def writer(db: Engine) -> Engine:  # noqa: F811
    from tests.d1_forward_support import writer_engine_for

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
        for eid, scheme, value, start, end in (
                ("E1", "ticker", "ALFA", "2020-01-01", None), ("E1", "cik", "999001", "2020-01-01", None),
                ("E7", "ticker", "al.fa", "2001-01-01", "2010-01-01"),  # an earlier holder of the folded ticker
                ("E8", "ticker", "ZED", "2020-01-01", None)):            # unrelated: not in the snapshot
            conn.execute(text("INSERT INTO security_identifiers (entity_id, id_scheme, id_value, valid_from, valid_to, "
                              "source) VALUES (:e, :s, :v, :a, :b, 't')"),
                         {"e": eid, "s": scheme, "v": value, "a": date.fromisoformat(start),
                          "b": None if end is None else date.fromisoformat(end)})
    eng = writer_engine_for(db)
    yield eng
    eng.dispose()


def _filing(acc: str, form: str, ciks: list[str], at: datetime, items=None, cover=None, sic=None) -> dict:
    return {"accession": acc, "form": form, "filer_ciks": ciks, "acceptance_utc": at, "items": items,
            "cover_12b": cover, "filer_sic": sic or dict.fromkeys(ciks), "source_url": f"https://example.invalid/{acc}",
            "body_sha256": hashlib.sha256(acc.encode()).hexdigest(), "retrieved_at": at + timedelta(minutes=1)}


def _store(engine: Engine, store: str, rows: list[dict], version: str) -> None:
    stored = ST.store_rows(engine, store, rows, producer_version=version, run_id="test")
    ST.receipt_keys(engine, store, [s.key for s in stored], producer_version=version, run_id="test")


def _inputs(writer: Engine) -> None:
    reg = {"rule": LV.RULE_VERSION, "kind": "REG", "exchanges": ["NYSE"], "reason": ""}
    _store(writer, "d1_edgar_filings", [
        _filing("0000999001-15-000001", "8-A12B", [C1], datetime(2015, 6, 1, 14, tzinfo=UTC), cover=reg),
        _filing("0000999001-26-000010", "8-K", [C1], et(2026, 12, 8, 17, 0), ["2.02", "9.01"],
                {"rule": LV.RULE_VERSION, "kind": "NONE", "exchanges": [], "reason": "no table"}, {C1: "3571"}),
        _filing("0000999002-26-000020", "8-K", [C2], et(2026, 12, 9, 10, 0), ["1.01"],
                {"rule": LV.RULE_VERSION, "kind": "NONE", "exchanges": [], "reason": "no table"}, {C2: "2834"}),
        _filing("0000999009-26-000090", "8-K", [C9], et(2026, 12, 9, 11, 0), ["8.01"],
                {"rule": LV.RULE_VERSION, "kind": "NONE", "exchanges": [], "reason": "no table"}),
    ], EC.PRODUCER_VERSION)
    meta = [{"permaTicker": P1, "ticker": "alfa", "name": "Alfa Corp", "isActive": True, "isADR": False}]
    _store(writer, "d1_snapshots", [PC.snapshot_row(PC.company_records(json.dumps(meta).encode()), SESSION,
                                                    ST.db_now(writer))], PC.PRODUCER_VERSION)
    bars = []
    for d in S._sessions_ending(SESSION, 80, CAL):
        close = Decimal(31) if d == SESSION else Decimal(30)
        bars.append({"perma_ticker": P1, "request_ticker": P1, "session_date": d, "open": None, "close": close,
                     "volume": Decimal(1_000_000), "div_cash": Decimal(0), "split_factor": Decimal(1),
                     "response_sha256": "c" * 64, "retrieved_at": ST.db_now(writer)})
    _store(writer, "d1_price_bars", bars, PC.PRODUCER_VERSION)


def test_the_snapshot_holds_the_filers_entities_and_every_holder_of_their_tickers(db: Engine, writer: Engine,  # noqa: F811
                                                                                tmp_path) -> None:
    _inputs(writer)
    end = UR.snapshot(writer, db, tmp_path, SESSION, run_id="snap-1", cal=CAL)
    assert end["status"] == "OK" and end["stored_new"] == 1 and end["ciks"] == 3
    read = RD.read_snapshot(writer, UR.SNAPSHOT_KIND, SESSION, ST.db_now(writer), [UR.PRODUCER_VERSION])
    assert read.status == "VISIBLE" and len(read.rows) == 1
    recs = RD.snapshot_records(read.one)
    assert sorted({r["entity_id"] for r in recs}) == ["E1", "E7"]  # E7 once held the folded ticker; E8 never did
    sm = next(r for r in recs if r["t"] == "sm" and r["entity_id"] == "E1")
    assert sm == {"t": "sm", "entity_id": "E1", "cik": 999001, "name": "ALFA CORP", "is_active": True,
                  "delisted_at": None, "source": "t"}
    si = next(r for r in recs if r["t"] == "si" and r["id_value"] == "al.fa")
    assert si["valid_from"] == "2001-01-01" and si["valid_to"] == "2010-01-01" and si["is_primary"] is True
    # a session's snapshot is taken once
    end = UR.snapshot(writer, db, tmp_path, SESSION, run_id="snap-2", cal=CAL)
    assert end["status"] == "OK" and end["stored_new"] == 0
    with writer.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM d1_snapshots WHERE kind = 'security_master'")).scalar_one() == 1


def test_decide_classes_every_event_of_the_session_at_d(db: Engine, writer: Engine, tmp_path,  # noqa: F811
                                                      monkeypatch) -> None:
    _inputs(writer)
    UR.snapshot(writer, db, tmp_path, SESSION, run_id="snap-1", cal=CAL)
    cutoff = ST.db_now(writer)
    monkeypatch.setattr(UR, "deadline", lambda s: cutoff)
    # an 8-K stored after D is still an event of its family, excluded as late (ruling (a))
    _store(writer, "d1_edgar_filings", [_filing("0000999001-26-000011", "8-K", [C1], et(2026, 12, 9, 9, 0), ["2.02"],
                                                {"rule": LV.RULE_VERSION, "kind": "NONE", "exchanges": [],
                                                 "reason": "no table"}, {C1: "3571"})], EC.PRODUCER_VERSION)
    end = UR.decide(writer, tmp_path, SESSION, qualified=QUALIFIED, run_id="dec-1", cal=CAL)
    assert end["status"] == "OK" and end["events"] == 3
    got = {r["accession"]: r for r in ST.read_records(tmp_path, UR.PRODUCER, ["decision"])}
    read = got["0000999001-26-000010"]
    assert (read["class"], read["sector"], read["perma"], read["linked_ciks"]) == ("READ", "XLK", P1, [C1])
    assert read["median_dollar_volume"] == 30_000_000.0 and read["day0"] == SESSION.isoformat()
    a = got["0000999002-26-000020"]
    assert (a["class"], a["exclusion_kind"], a["reason"]) == ("EXCLUDED", "a", "NO_SECURITY_MASTER")
    late = got["0000999001-26-000011"]
    assert (late["class"], late["exclusion_kind"], late["status"]) == ("EXCLUDED", "late", S.EXCLUDED_LATE_INPUT)
    assert "0000999009-26-000090" not in got  # Item 8.01 alone: no D1 family
    assert end["counts"] == {"D1-F1/EXCLUDED/late": 1, "D1-F1/READ": 1, "D1-F2/EXCLUDED/a": 1}
    for path in (tmp_path / UR.PRODUCER).glob("runs-*.jsonl"):
        assert ST.verify_chain(path) == []


def test_an_unqualified_producer_proves_nothing(db: Engine, writer: Engine, tmp_path, monkeypatch) -> None:  # noqa: F811
    _inputs(writer)
    UR.snapshot(writer, db, tmp_path, SESSION, run_id="snap-1", cal=CAL)
    cutoff = ST.db_now(writer)
    monkeypatch.setattr(UR, "deadline", lambda s: cutoff)
    UR.decide(writer, tmp_path, SESSION, qualified=["someone-else-v1"], run_id="dec-1", cal=CAL)
    got = ST.read_records(tmp_path, UR.PRODUCER, ["decision"])
    assert {(r["class"], r["exclusion_kind"]) for r in got} == {("EXCLUDED", "unknown")}


def test_a_snapshot_missing_at_d_excludes_the_sessions_linked_events(db: Engine, writer: Engine, tmp_path,  # noqa: F811
                                                                   monkeypatch) -> None:
    _inputs(writer)
    cutoff = ST.db_now(writer)
    monkeypatch.setattr(UR, "deadline", lambda s: cutoff)
    UR.decide(writer, tmp_path, SESSION, qualified=QUALIFIED, run_id="dec-1", cal=CAL)
    got = {r["accession"]: r for r in ST.read_records(tmp_path, UR.PRODUCER, ["decision"])}
    assert (got["0000999001-26-000010"]["exclusion_kind"], got["0000999001-26-000010"]["reason"]) == ("missing",
                                                                                            "SNAPSHOT_missing")


def test_decide_refuses_before_d_and_without_qualified_versions(writer: Engine, tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(UR, "deadline", lambda s: datetime(2999, 1, 1, tzinfo=UTC))
    with pytest.raises(UR.RunError, match="reads at D"):
        UR.decide(writer, tmp_path, SESSION, qualified=QUALIFIED, cal=CAL)
    monkeypatch.setattr(UR, "deadline", lambda s: datetime(2000, 1, 1, tzinfo=UTC))
    with pytest.raises(UR.RunError, match="qualified"):
        UR.decide(writer, tmp_path, SESSION, qualified=[], cal=CAL)
    with pytest.raises(UR.RunError, match="not a regular session"):
        UR.decide(writer, tmp_path, date(2026, 12, 12), qualified=QUALIFIED, cal=CAL)
    assert not (tmp_path / UR.PRODUCER).exists()  # a refused run writes nothing


def test_a_company_list_stored_after_d_gives_way_to_the_one_before(writer: Engine) -> None:
    # review note 2 of #1700: a list stored only after D did not exist at D, so the latest earlier list stands
    prev = S._sessions_ending(SESSION, 2, CAL)[0]
    meta = [{"permaTicker": P1, "ticker": "alfa", "name": "Alfa Corp", "isActive": True, "isADR": False}]
    rows = PC.company_records(json.dumps(meta).encode())
    _store(writer, "d1_snapshots", [PC.snapshot_row(rows, prev, ST.db_now(writer))], PC.PRODUCER_VERSION)
    between = ST.db_now(writer)
    _store(writer, "d1_snapshots", [PC.snapshot_row(rows, SESSION, ST.db_now(writer))], PC.PRODUCER_VERSION)
    day, rd = UR.company_list_at(writer, SESSION, between, QUALIFIED)
    assert (day, rd.status) == (prev, V.VISIBLE)
    day, rd = UR.company_list_at(writer, SESSION, ST.db_now(writer), QUALIFIED)
    assert (day, rd.status) == (SESSION, V.VISIBLE)
    # an unproven list (no qualified receipt) is the list's state: it gates the session, never skipped
    day, rd = UR.company_list_at(writer, SESSION, ST.db_now(writer), ["someone-else-v1"])
    assert (day, rd.status) == (SESSION, V.UNPROVEN)


def test_a_session_has_one_decision_log(db: Engine, writer: Engine, tmp_path, monkeypatch) -> None:  # noqa: F811
    # review note 4 of #1700
    _inputs(writer)
    UR.snapshot(writer, db, tmp_path, SESSION, run_id="snap-1", cal=CAL)
    cutoff = ST.db_now(writer)
    monkeypatch.setattr(UR, "deadline", lambda s: cutoff)
    end = UR.decide(writer, tmp_path, SESSION, qualified=QUALIFIED, run_id="dec-1", cal=CAL)
    assert end["decision_log"] is True and UR.decision_log(tmp_path, SESSION) == "dec-1"
    with pytest.raises(UR.RunError, match="already has its decision log"):
        UR.decide(writer, tmp_path, SESSION, qualified=QUALIFIED, run_id="dec-2", cal=CAL)
    end = UR.decide(writer, tmp_path, SESSION, qualified=QUALIFIED, run_id="dec-3", rerun=True, cal=CAL)
    assert end["decision_log"] is False and UR.decision_log(tmp_path, SESSION) == "dec-1"
    (start,) = [r for r in ST.read_records(tmp_path, UR.PRODUCER, ["run_start"]) if r["run_id"] == "dec-3"]
    assert start["rerun_of"] == "dec-1"



def test_an_unqualified_identity_snapshot_gates_the_session_as_unknown(db: Engine, writer: Engine, tmp_path,  # noqa: F811
                                                                     monkeypatch) -> None:
    # P2 of the §10.7 qualification, end to end: an identity snapshot no qualified version wrote never links
    _inputs(writer)
    recs = [{"t": "sm", "entity_id": "E1", "cik": 999001, "name": "ALFA CORP", "is_active": True,
             "delisted_at": None, "source": "t"}]
    body = V.snapshot_body(recs)
    row = {"kind": UR.SNAPSHOT_KIND, "session_date": SESSION, "source_query_sha256": "e" * 64,
           "body": gzip.compress(body, mtime=0), "body_sha256": hashlib.sha256(body).hexdigest(),
           "n_records": 1, "retrieved_at": ST.db_now(writer)}
    ST.store_rows(writer, "d1_snapshots", [row], producer_version="d1-universe-run-UNQUALIFIED", run_id="rogue")
    ST.sweep(writer, "d1_snapshots", producer_version=PC.PRODUCER_VERSION, run_id="cap-sweep")
    cutoff = ST.db_now(writer)
    monkeypatch.setattr(UR, "deadline", lambda s: cutoff)
    end = UR.decide(writer, tmp_path, SESSION, qualified=QUALIFIED, run_id="dec-1", cal=CAL)
    assert end["status"] == "OK"
    got = {r["accession"]: r for r in ST.read_records(tmp_path, UR.PRODUCER, ["decision"])}
    assert (got["0000999001-26-000010"]["exclusion_kind"], got["0000999001-26-000010"]["reason"]) == (
        "unknown", "SNAPSHOT_" + S.EXCLUDED_UNKNOWN_AVAILABILITY)


def test_a_snapshot_body_that_parses_as_no_records_gates_unknown_and_never_fails_the_run(
        db: Engine, writer: Engine, tmp_path, monkeypatch) -> None:  # noqa: F811
    _inputs(writer)
    body = b'["not a record"]'  # hashes and decompresses: the reader proves it; it is no list of records
    row = {"kind": UR.SNAPSHOT_KIND, "session_date": SESSION, "source_query_sha256": "e" * 64,
           "body": gzip.compress(body, mtime=0), "body_sha256": hashlib.sha256(body).hexdigest(),
           "n_records": 1, "retrieved_at": ST.db_now(writer)}
    _store(writer, "d1_snapshots", [row], UR.PRODUCER_VERSION)
    cutoff = ST.db_now(writer)
    monkeypatch.setattr(UR, "deadline", lambda s: cutoff)
    end = UR.decide(writer, tmp_path, SESSION, qualified=QUALIFIED, run_id="dec-1", cal=CAL)
    assert end["status"] == "OK"
    fails = ST.read_records(tmp_path, UR.PRODUCER, ["failure"])
    assert [(f["stage"], f["input"]) for f in fails] == [(UR.UNREADABLE, "snapshot")]
    got = {r["accession"]: r for r in ST.read_records(tmp_path, UR.PRODUCER, ["decision"])}
    assert got["0000999001-26-000010"]["exclusion_kind"] == "unknown"


def test_an_8k_row_that_does_not_parse_is_recorded_and_never_fails_the_run(db: Engine, writer: Engine,  # noqa: F811
                                                                          tmp_path, monkeypatch) -> None:
    _inputs(writer)
    UR.snapshot(writer, db, tmp_path, SESSION, run_id="snap-1", cal=CAL)
    with writer.begin() as conn:  # INSERT alone: a filer CIK that is not a number
        conn.execute(text(
            "INSERT INTO d1_edgar_filings (accession, form, filer_ciks, acceptance_utc, items, filer_sic, source_url,"
            " body_sha256, row_sha256, retrieved_at, producer_version, run_id) VALUES ('0000999005-26-000050', "
            "'8-K', ARRAY['not-a-cik'], :at, ARRAY['2.02'], '{}'::jsonb, 'https://example.invalid/z', :h, :h, :at, "
            ":v, 'insert-alone')"), {"at": et(2026, 12, 8, 17, 30), "h": "c" * 64, "v": EC.PRODUCER_VERSION})
    cutoff = ST.db_now(writer)
    monkeypatch.setattr(UR, "deadline", lambda s: cutoff)
    end = UR.decide(writer, tmp_path, SESSION, qualified=QUALIFIED, run_id="dec-1", cal=CAL)
    assert end["status"] == "OK" and end["events"] == 2  # the session's two family 8-Ks are still classed
    (fail,) = ST.read_records(tmp_path, UR.PRODUCER, ["failure"])
    assert (fail["stage"], fail["accession"]) == (UR.UNREADABLE, "0000999005-26-000050")


def test_the_run_start_names_every_deciding_file_and_whether_the_tree_was_clean(db: Engine, writer: Engine,  # noqa: F811
                                                                              tmp_path) -> None:
    # R3 of the §10.7 qualification
    assert {"analysis/d1_selection.py", "analysis/smallcap_universe.py",
            "intelligence/people_events_pipeline/rules.py"} <= set(UR.CODE)
    assert UR.PRODUCER_VERSION == "d1-universe-run-v2"
    UR.snapshot(writer, db, tmp_path, SESSION, run_id="snap-1", cal=CAL)
    (start,) = ST.read_records(tmp_path, UR.PRODUCER, ["run_start"])
    assert set(start["code"]["files_sha256"]) == set(UR.CODE) and start["code"]["dirty"] in (True, False, None)
