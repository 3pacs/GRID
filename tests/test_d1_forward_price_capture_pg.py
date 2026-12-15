"""The forward price capture on real PostgreSQL (GRID #1129), writing as ``grid_d1_writer``.

The schema is the migration's own, built by the ``db`` fixture of ``tests/test_d1_visibility_receipts_pg.py`` in a
throwaway schema of ``GRID_TEST_DB_URL``. Tiingo is a fake over synthetic companies and bars. The capture's session
comes from the database clock, on a fixed weekday calendar. Without a test database the tests skip, unless
``REQUIRE_D1_RECEIPTS_PG=1`` (CI), which makes a skip a failure.
"""

from __future__ import annotations

import gzip
import hashlib
import json
from datetime import date, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine

from analysis import d1_selection as S
from analysis import d1_visibility as V
from ingestion.d1_forward import price_capture as PC
from ingestion.d1_forward import store as ST
from tests.d1_forward_support import FakeTiingo, WeekdayCalendar
from tests.test_d1_visibility_receipts_pg import db  # noqa: F401 - the migration-built schema fixture

pytestmark = pytest.mark.xdist_group("postgres")

CAL = WeekdayCalendar()
P1, P2, P3, P4, P5 = (f"US0000000001{i:02d}" for i in range(1, 6))
META = [
    {"permaTicker": P1, "ticker": "alfa", "name": "Alfa Corp", "isActive": True, "isADR": False},
    {"permaTicker": P2, "ticker": "brav", "name": "Bravo Holdings", "isActive": True, "isADR": True},
    {"permaTicker": P3, "ticker": "char", "name": "Charlie Inc", "isActive": False, "isADR": False},
    {"permaTicker": P4, "ticker": "delt-u", "name": "Delta Acquisition Corp - Units", "isActive": True,
     "isADR": False},
    {"permaTicker": P5, "ticker": "echo", "name": "Echo Inc", "isActive": True, "isADR": False},
]


@pytest.fixture()
def writer(db: Engine) -> Engine:  # noqa: F811
    from tests.d1_forward_support import writer_engine_for

    eng = writer_engine_for(db)
    yield eng
    eng.dispose()


@pytest.fixture()
def session(writer: Engine) -> date:
    return PC.capture_session(ST.db_now(writer), CAL)


def _days(session: date, back: int = 40) -> list[date]:
    return [d for d in (session - timedelta(days=i) for i in range(back)) if CAL.is_open(d)]


def _bars(session: date, *, late: tuple[str, ...] = (P5,), blank_open: bool = True) -> dict:
    """Weekday bars for every id; an id in ``late`` has none for the session itself."""
    out: dict[str, dict] = {}
    for n, ident in enumerate((P1, P2, P3, P4, P5, *PC.FUNDS)):
        out[ident] = {d: (f"{10 + n}.{d.day:02d}", "" if blank_open and d == session else f"{10 + n}.00",
                          str(1000 + d.day), "0.0", "1.0")
                      for d in _days(session) if not (ident in late and d == session)}
    return out


def _rows(engine: Engine, ident: str) -> list[dict]:
    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(text(
            "SELECT * FROM d1_price_bars WHERE perma_ticker = :p ORDER BY session_date, row_id"), {"p": ident}).mappings()]


def _snapshots(engine: Engine) -> list[dict]:
    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(text(
            "SELECT * FROM d1_snapshots WHERE kind = 'company_list' ORDER BY session_date, row_id")).mappings()]


def _replay(engine: Engine, ident: str, day: date, at) -> V.Visibility:
    key = f"{ident}|{day.isoformat()}"
    with engine.connect() as conn:
        rows = [V.StoredRow("d1_price_bars", key, r["row_id"], r["stored_at"],
                            V.row_sha256("d1_price_bars", r) == r["row_sha256"]) for r in conn.execute(text(
                    "SELECT * FROM d1_price_bars WHERE perma_ticker = :p AND session_date = :d"),
                    {"p": ident, "d": day}).mappings()]
        rcs = [V.Receipt(r["receipt_id"], r["store"], r["key"], r["producer_version"], r["snapshot_not_before"],
                         r["visible_by"], frozenset(r["seen_row_ids"])) for r in conn.execute(text(
                             "SELECT * FROM d1_visibility_receipts WHERE store = 'd1_price_bars' AND key = :k"),
                             {"k": key}).mappings()]
    return V.visible_at(rcs, rows, at, accepted_producers=[PC.PRODUCER_VERSION])


def _prices_url(ident: str, first: date, last: date) -> str:
    return PC.PRICES_URL.format(perma=ident, start=first.isoformat(), vintage=last.isoformat())


def test_a_daily_capture_stores_the_list_and_every_candidates_bars_with_receipts(writer: Engine, session: date,
                                                                                    tmp_path) -> None:
    fake = FakeTiingo(META, _bars(session))
    end = PC.capture(writer, fake, tmp_path, run_id="cap-1", cal=CAL)
    first = PC.sessions_between(session - timedelta(days=30), session, CAL)[-PC.LOOKBACK_SESSIONS]
    assert end["status"] == "OK" and end["session"] == session.isoformat()
    assert end["candidates"] == 2 + len(PC.FUNDS) and end["requested"] == 2 + len(PC.FUNDS)
    # the depositary receipt, the inactive company and the units are not candidates
    assert fake.asked[0] == FakeTiingo.META and sorted(fake.prices_asked()) == sorted(
        _prices_url(i, first, session) for i in (P1, P5, *PC.FUNDS))
    assert end["session_bar_missing"] == [P5] and end["company_list_session"] == session.isoformat()
    rows = _rows(writer, P1)
    assert [r["session_date"] for r in rows] == PC.sessions_between(first, session, CAL)
    last = rows[-1]
    assert last["open"] is None and str(last["close"]) == f"10.{session.day:02d}" and last["request_ticker"] == P1
    assert all(r["retrieved_at"] <= r["stored_at"] and r["producer_version"] == PC.PRODUCER_VERSION for r in rows)
    assert all(V.row_sha256("d1_price_bars", r) == r["row_sha256"] for r in rows)  # the reader's recomputation
    vis = _replay(writer, P1, session, last["stored_at"] + timedelta(minutes=1))
    assert vis.status == V.VISIBLE and vis.row_ids == (last["row_id"],)
    assert len(_rows(writer, "SPY")) == PC.LOOKBACK_SESSIONS and _rows(writer, P2) == []
    (snap,) = _snapshots(writer)
    body = gzip.decompress(snap["body"])
    assert hashlib.sha256(body).hexdigest() == snap["body_sha256"] and snap["n_records"] == len(META)
    assert {"t": "tc", **{f: META[0][f] for f in PC.COMPANY_FIELDS}} in json.loads(body)
    assert ST.unreceipted_keys(writer, "d1_snapshots") == [] and ST.unreceipted_keys(writer, PC.STORE) == []
    recs = ST.read_records(tmp_path, PC.PRODUCER)
    assert recs[0]["kind"] == "run_start" and recs[0]["code"]["files_sha256"] and recs[-1]["kind"] == "run_end"
    assert {r["key"] for r in recs if r["kind"] == "receipt"} >= {f"company_list|{session}", f"{P1}|{session}"}
    for path in (tmp_path / PC.PRODUCER).glob("runs-*.jsonl"):
        assert ST.verify_chain(path) == []
    assert list((tmp_path / PC.PRODUCER / "raw" / session.isoformat()).glob("cap-1.jsonl.gz"))


def test_a_second_run_reuses_the_list_asks_only_for_what_is_missing_and_never_writes_a_second_version(
        writer: Engine, session: date, tmp_path) -> None:
    PC.capture(writer, FakeTiingo(META, _bars(session)), tmp_path, run_id="cap-1", cal=CAL)
    changed = _bars(session, late=())
    changed[P1] = {d: ("99.99", "99.00", "5", "0.5", "2.0") for d in changed[P1]}  # Tiingo restates P1's past
    meta2 = [dict(m, isActive=False) if m["permaTicker"] == P1 else m for m in META]
    fake = FakeTiingo(meta2, changed)
    end = PC.capture(writer, fake, tmp_path, run_id="cap-2", cal=CAL)
    assert end["status"] == "OK" and end["session_bar_missing"] == []
    assert FakeTiingo.META not in fake.asked  # the session's list is stored once and reused
    assert fake.prices_asked() == [_prices_url(P5, session, session)]  # only the late close is asked for
    assert end["stored_new"] == 1 and end["complete"] == 1 + len(PC.FUNDS)
    assert len(_snapshots(writer)) == 1
    assert all(str(r["close"]) != "99.99" for r in _rows(writer, P1))  # a stored bar is never re-read (rule 8)
    assert len({r["session_date"] for r in _rows(writer, P5)}) == len(_rows(writer, P5))


def test_a_failed_request_is_recorded_and_leaves_the_run_partial(writer: Engine, session: date, tmp_path) -> None:
    end = PC.capture(writer, FakeTiingo(META, _bars(session), status={P1: 500}), tmp_path, run_id="cap-1", cal=CAL)
    assert end["status"] == "PARTIAL" and end["failed"] == 1 and _rows(writer, P1) == []
    (fail,) = [r for r in ST.read_records(tmp_path, PC.PRODUCER, ["failure"]) if r["run_id"] == "cap-1"]
    assert fail["stage"] == "fetch" and fail["id"] == P1 and fail["status"] == 500



def test_a_refused_key_stops_the_run_and_keeps_what_it_read(writer: Engine, session: date, tmp_path) -> None:
    fake = FakeTiingo(META, _bars(session), status={"XLB": 403})
    end = PC.capture(writer, fake, tmp_path, run_id="cap-2", cal=CAL)
    assert end["status"] == "PARTIAL" and _rows(writer, P1)  # what it read before the refusal is stored
    asked = [u.split("/daily/")[1].split("/")[0] for u in fake.prices_asked()]
    assert asked == [P1, P5, "SPY", "XLB"]  # the funds after the refused key are never asked
    fails = [r for r in ST.read_records(tmp_path, PC.PRODUCER, ["failure"]) if r["run_id"] == "cap-2"]
    assert fails[-1]["reason"] == "key refused: run stopped"


def test_a_run_that_asks_and_gets_no_answer_has_not_run(writer: Engine, session: date, tmp_path) -> None:
    status = dict.fromkeys((P1, P5, *PC.FUNDS), 503)
    end = PC.capture(writer, FakeTiingo(META, _bars(session), status=status), tmp_path, run_id="cap-1", cal=CAL)
    assert end["status"] == "FAILED" and end["answered"] == 0 and end["failed"] == 2 + len(PC.FUNDS)


def test_an_unreadable_list_falls_back_to_the_latest_stored_one(writer: Engine, session: date, tmp_path) -> None:
    end = PC.capture(writer, FakeTiingo(None, _bars(session), meta_status=500), tmp_path, run_id="cap-0", cal=CAL)
    assert end["status"] == "PARTIAL" and end["company_list_session"] is None  # funds only
    assert end["candidates"] == len(PC.FUNDS) and _rows(writer, P1) == []
    earlier = PC.sessions_between(session - timedelta(days=10), session, CAL)[-2]
    row = PC.snapshot_row(PC.company_records(json.dumps(META).encode()), earlier, ST.db_now(writer))
    ST.store_rows(writer, "d1_snapshots", [row], producer_version=PC.PRODUCER_VERSION, run_id="earlier")
    end = PC.capture(writer, FakeTiingo(None, _bars(session), meta_status=500), tmp_path, run_id="cap-1", cal=CAL)
    assert end["status"] == "PARTIAL" and end["company_list_session"] == earlier.isoformat() and _rows(writer, P1)
    lines = [r for r in ST.read_records(tmp_path, PC.PRODUCER, ["company_list", "failure"]) if r["run_id"] == "cap-1"]
    assert [r["kind"] for r in lines] == ["failure", "company_list"] and lines[1]["source"] == "fallback"
    assert ST.unreceipted_keys(writer, "d1_snapshots") == []  # the run's sweep receipted the earlier list


def test_warmup_and_also_ask_from_their_start(writer: Engine, session: date, tmp_path) -> None:
    start = session - timedelta(days=21)
    end = PC.capture(writer, FakeTiingo(META, _bars(session)), tmp_path, mode="warmup", start=start,
                     also=PC.parse_also([{"id": P3, "from": (session - timedelta(days=3)).isoformat()}]),
                     run_id="warm-1", cal=CAL)
    assert end["status"] == "OK" and end["mode"] == "warmup"
    assert [r["session_date"] for r in _rows(writer, P1)] == PC.sessions_between(start, session, CAL)
    assert [r["session_date"] for r in _rows(writer, P3)] == PC.sessions_between(session - timedelta(days=3),
                                                                                  session, CAL)


def test_a_bar_with_a_blank_close_is_recorded_and_not_stored(writer: Engine, session: date, tmp_path) -> None:
    bars = _bars(session)
    bars[P1][session] = ("", "10.00", "1000", "0.0", "1.0")
    end = PC.capture(writer, FakeTiingo(META, bars), tmp_path, run_id="cap-1", cal=CAL)
    assert end["status"] == "PARTIAL" and end["failed"] == 1 and P1 in end["session_bar_missing"]
    assert session not in {r["session_date"] for r in _rows(writer, P1)}
    (bad,) = ST.read_records(tmp_path, PC.PRODUCER, ["failure"])
    assert bad["stage"] == "bar" and bad["id"] == P1


def test_main_runs_a_daily_capture_and_reports_maturity(writer: Engine, tmp_path, capsys) -> None:
    real = PC.capture_session(ST.db_now(writer))  # the repository's own calendar
    code = PC.main(["daily", "--no-raw", "--scheduled"], get=FakeTiingo(META, _bars(real, late=())), engine=writer,
                   root=tmp_path)
    out = json.loads(capsys.readouterr().out)
    assert code == 0 and out["status"] == "OK" and out["session"] == real.isoformat()
    assert not (tmp_path / PC.PRODUCER / "raw").exists()
    assert PC.main(["verify-records"], root=tmp_path) == 0
    assert json.loads(capsys.readouterr().out) == {"broken": {}}
    # the capture started after 20:00 on the session before its own, so it matures a horizon that ended there
    before = S._sessions_ending(real, 2, S.RegularCalendar())[0]
    assert PC.main(["matured", "--exit-session", before.isoformat()], root=tmp_path) == 0
    assert json.loads(capsys.readouterr().out)["run_id"] == out["run_id"]


def test_the_writer_cannot_change_what_the_capture_stored(writer: Engine, session: date, tmp_path) -> None:
    PC.capture(writer, FakeTiingo(META, _bars(session)), tmp_path, run_id="cap-1", cal=CAL)
    for sql in ("UPDATE d1_price_bars SET close = 1", "DELETE FROM d1_price_bars", "DELETE FROM d1_snapshots"):
        with pytest.raises(Exception, match="permission denied|insert-only"), writer.begin() as conn:
            conn.execute(text(sql))


def test_a_missed_bar_is_asked_for_again_by_every_later_run_however_old(writer: Engine, session: date,
                                                                         tmp_path) -> None:
    # R1 of #1699's review: a hole 9 sessions back, older than LOOKBACK_SESSIONS, is filled by the next daily run
    start = session - timedelta(days=21)
    hole = PC.sessions_between(start, session, CAL)[-10]
    bars = _bars(session, late=())
    del bars[P1][hole]
    PC.capture(writer, FakeTiingo(META, bars), tmp_path, mode="warmup", start=start, run_id="warm-1", cal=CAL)
    assert hole not in {r["session_date"] for r in _rows(writer, P1)}
    assert PC.warmup_origin(tmp_path) == start
    fake = FakeTiingo(META, _bars(session, late=()))
    end = PC.capture(writer, fake, tmp_path, run_id="cap-2", cal=CAL)
    assert fake.prices_asked() == [_prices_url(P1, hole, session)]  # the others are complete from the origin
    assert end["status"] == "OK" and end["stored_new"] == 1 and end["restated_same"] == 9
    assert end["later_versions"] == 0
    assert [r["session_date"] for r in _rows(writer, P1)] == PC.sessions_between(start, session, CAL)


def test_a_restated_bar_is_reported_as_a_later_version_and_never_stored(writer: Engine, session: date,
                                                                          tmp_path) -> None:
    # R2 of #1699's review: rule 8, "a later version is reported, not used"
    start = session - timedelta(days=21)
    days = PC.sessions_between(start, session, CAL)
    hole, restated = days[-10], days[-5]
    bars = _bars(session, late=())
    del bars[P1][hole]
    PC.capture(writer, FakeTiingo(META, bars), tmp_path, mode="warmup", start=start, run_id="warm-1", cal=CAL)
    (old,) = [r for r in _rows(writer, P1) if r["session_date"] == restated]
    again = _bars(session, late=())
    again[P1][restated] = ("77.77", "77.00", "9", "0.0", "1.0")
    end = PC.capture(writer, FakeTiingo(META, again), tmp_path, run_id="cap-2", cal=CAL)
    assert end["status"] == "OK" and end["later_versions"] == 1 and end["stored_new"] == 1
    assert [r["close"] for r in _rows(writer, P1) if r["session_date"] == restated] == [old["close"]]
    (later,) = ST.read_records(tmp_path, PC.PRODUCER, ["later_version"])
    served = V.row_sha256("d1_price_bars", {**old, "open": 77, "close": 77.77, "volume": 9})
    assert (later["id"], later["session"], later["stored_row_sha256"]) == (P1, restated.isoformat(),
                                                                           [old["row_sha256"]])
    assert later["served_row_sha256"] == served and len(later["response_sha256"]) == 64


def test_an_also_id_that_is_a_candidate_is_asked_for_once_from_its_earliest_start(writer: Engine, session: date,
                                                                                   tmp_path) -> None:
    fake = FakeTiingo(META, _bars(session))
    early = PC.sessions_between(session - timedelta(days=30), session, CAL)[-12]
    end = PC.capture(writer, fake, tmp_path, also=PC.parse_also([{"id": P1, "from": early.isoformat()}]),
                     run_id="cap-1", cal=CAL)
    assert end["candidates"] == 2 + len(PC.FUNDS)
    assert [u for u in fake.prices_asked() if P1 in u] == [_prices_url(P1, early, session)]


def test_retrieved_at_is_read_after_the_response_and_before_deadline_is_recorded(writer: Engine, session: date,
                                                                                  tmp_path, monkeypatch) -> None:
    fake = FakeTiingo(META, _bars(session))
    answered: dict[str, object] = {}

    def get(url: str):
        out = fake(url)
        if P1 in url:
            answered["at"] = ST.db_now(writer)  # the database clock once the response is in hand
        return out

    monkeypatch.setattr(PC, "deadline", lambda s: ST.db_now(writer) - timedelta(days=1))
    end = PC.capture(writer, get, tmp_path, run_id="cap-1", cal=CAL)
    assert all(r["retrieved_at"] >= answered["at"] for r in _rows(writer, P1))
    assert end["before_deadline"] is False
    monkeypatch.setattr(PC, "deadline", lambda s: ST.db_now(writer) + timedelta(days=1))
    assert PC.capture(writer, fake, tmp_path, run_id="cap-2", cal=CAL)["before_deadline"] is True


def test_a_run_started_by_hand_matures_nothing(writer: Engine, tmp_path, capsys) -> None:
    real = PC.capture_session(ST.db_now(writer))
    assert PC.main(["daily", "--no-raw"], get=FakeTiingo(META, _bars(real, late=())), engine=writer,
                   root=tmp_path) == 0
    capsys.readouterr()
    before = S._sessions_ending(real, 2, S.RegularCalendar())[0]
    assert PC.main(["matured", "--exit-session", before.isoformat()], root=tmp_path) == 2
