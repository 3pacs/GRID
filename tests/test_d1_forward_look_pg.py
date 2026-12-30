"""The forward D1 decision-log writer and comparison runner on real PostgreSQL (GRID #1131).

The stores are the migration's own, in the throwaway schema of ``tests/test_d1_forward_universe_run_pg.py``, filled
through the producers' write path with synthetic rows. The database clock cannot be moved, so the writer's test sets D
and the entry open around now, as that module does, and the runner's test opens a window in the past with a log written
by hand. No test opens the real look door: one shows it is shut, the other stands in for it.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import event
from sqlalchemy.engine import Engine

from analysis import d1_forward_look as LK
from analysis import d1_look_gate as G
from analysis import d1_selection as S
from evals.e2v3 import d1_stream as T
from evals.e2v4 import d1_controls as C
from evals.e2v4 import d1_reader as DR
from ingestion.d1_forward import decision_log as DL
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import price_capture as PC
from ingestion.d1_forward import qualified_versions as QV
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import universe_run as UR
from tests.d1_forward_support import WeekdayCalendar
from tests.test_d1_forward_decision_log import open_window
from tests.test_d1_forward_universe_run_pg import (
    C1,
    P1,
    QUALIFIED,
    SESSION,
    _filing,
    _inputs,
    _store,
    writer,  # noqa: F401 - the writer-role engine fixture
)
from tests.test_d1_visibility_receipts_pg import db  # noqa: F401 - the migration-built schema fixture

pytestmark = pytest.mark.xdist_group("postgres")

CAL = WeekdayCalendar()
NONE = {"kind": "NONE", "exchanges": [], "reason": "no table"}


# ------------------------------------------------------------------------------------------------ the writer


def test_a_session_is_logged_once_from_its_universe_run(db: Engine, writer: Engine, tmp_path, monkeypatch) -> None:  # noqa: F811
    _inputs(writer)
    UR.snapshot(writer, db, tmp_path, SESSION, run_id="snap-1", cal=CAL)
    cutoff = ST.db_now(writer)
    monkeypatch.setattr(UR, "deadline", lambda s: cutoff)
    monkeypatch.setattr(T, "deadline", lambda s: cutoff)
    monkeypatch.setattr(T, "entry_open", lambda s: cutoff + timedelta(hours=1))
    root = tmp_path / "root"
    window = {"w0": "2026-12-01", "sealed_session": "2026-11-30"}
    open_window(root, **window)
    with pytest.raises(DL.WriteRefused, match="no universe run"):
        DL.write(writer, tmp_path, SESSION, root=root, cal=CAL)
    UR.decide(writer, tmp_path, SESSION, qualified=QUALIFIED, run_id="dec-1", cal=CAL)
    assert not DL.log_path(tmp_path).exists()

    if QV.check_decide_run(QV.load(), ST.read_records(tmp_path, UR.PRODUCER, ["run_start"])[-1]):
        # an edited checkout (dirty: true) does not rest on the record: refused, as on the server
        with pytest.raises(DL.WriteRefused, match="does not rest on the record"):
            DL.write(writer, tmp_path, SESSION, root=root, cal=CAL)
        monkeypatch.setattr(QV, "check_decide_run", lambda record, start: [])

    end = DL.write(writer, tmp_path, SESSION, root=root, cal=CAL)
    assert (end["status"], end["events"], end["written"]) == ("OK", 1, 2)  # the F2 event has no open window
    log = DR.load(DL.log_path(tmp_path), ST.db_now(writer))
    assert [(d.accession, d.horizon, d.day0) for d in log.decisions] == [
        ("0000999001-26-000010", 5, SESSION), ("0000999001-26-000010", 20, SESSION)]
    # 60 flat returns have zero volatility, so there is no strength: excluded, never given a substitute
    assert {(d.cls, d.exclusion_kind) for d in log.decisions} == {(T.EXCLUDED, "missing")}
    again = DL.write(writer, tmp_path, SESSION, root=root, cal=CAL)
    assert (again["events"], again["written"]) == (1, 0)

    open_window(root, family="D1-F2", **window)  # a second family opened later adds its own events only
    assert DL.write(writer, tmp_path, SESSION, root=root, cal=CAL)["written"] == 2
    monkeypatch.setattr(T, "entry_open", lambda s: cutoff)
    with pytest.raises(DL.WriteRefused, match="until its entry open"):
        DL.write(writer, tmp_path, SESSION, root=root, cal=CAL)
    assert ST.verify_chain(next((tmp_path / DL.PRODUCER).glob("runs-*.jsonl"))) == []


def test_a_read_event_is_logged_with_its_side_and_quintile(db: Engine, writer: Engine, tmp_path, monkeypatch) -> None:  # noqa: F811
    real = ST.store_rows

    def varied(engine, store, rows, **kw):  # the shared fixture's closes, alternating so that they have a volatility
        if store == "d1_price_bars":
            rows = [{**r, "close": r["close"] + (i % 2 if r["session_date"] != SESSION else 3)}
                    for i, r in enumerate(rows)]
        return real(engine, store, rows, **kw)

    monkeypatch.setattr(ST, "store_rows", varied)
    _inputs(writer)
    UR.snapshot(writer, db, tmp_path, SESSION, run_id="snap-1", cal=CAL)
    cutoff = ST.db_now(writer)
    monkeypatch.setattr(UR, "deadline", lambda s: cutoff)
    monkeypatch.setattr(T, "deadline", lambda s: cutoff)
    monkeypatch.setattr(T, "entry_open", lambda s: cutoff + timedelta(hours=1))
    monkeypatch.setattr(QV, "check_decide_run", lambda record, start: [])
    root = tmp_path / "root"
    open_window(root, w0="2026-12-01", sealed_session="2026-11-30")
    UR.decide(writer, tmp_path, SESSION, qualified=QUALIFIED, run_id="dec-1", cal=CAL)
    DL.write(writer, tmp_path, SESSION, root=root, cal=CAL)
    d = DR.load(DL.log_path(tmp_path), ST.db_now(writer)).decisions[0]
    window = DL.windows(root)["D1-F1"]
    assert (d.cls, d.side, d.perma, d.issuer_cik, d.sector_etf) == (T.READ, 1, P1, C1, "XLK")
    assert d.quintile == window.quintile(d.strength) == 5 and d.breakpoints_sha256 == window.breakpoints_sha256
    assert (d.entry_date, d.exit_date) == (date(2026, 12, 10), date(2026, 12, 16))


# ------------------------------------------------------------------------------------------------ the runner


W0 = date(2026, 10, 1)
DAY0 = date(2026, 10, 6)
LAST = date(2026, 11, 2)
FIRST = S._sessions_ending(W0, 61, CAL)[0]


def _bars(engine: Engine, ident: str, growth: str, version: str, *, skip=()) -> None:
    now = ST.db_now(engine)
    _store(engine, "d1_price_bars", [
        {"perma_ticker": ident, "request_ticker": ident, "session_date": d, "open": Decimal(100),
         "close": Decimal(100) * (1 + Decimal(growth)), "volume": Decimal(1_000_000), "div_cash": Decimal(0),
         "split_factor": Decimal(1), "response_sha256": "c" * 64, "retrieved_at": now}
        for d in PC.sessions_between(FIRST, LAST, CAL) if d not in skip], version)


def _accepted(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, 10, tzinfo=S.ET)


@pytest.fixture()
def cell(writer: Engine, tmp_path, monkeypatch):  # noqa: F811
    """A window opened in the past: two read events logged, one 8-K never logged, bars and one capture stored."""
    root, run_dir = tmp_path / "root", tmp_path / "runs"
    open_window(root, w0=W0.isoformat(), sealed_session="2026-09-30")
    window = DL.windows(root)["D1-F1"]
    _store(writer, "d1_edgar_filings",
           [_filing(f"0000999001-26-00001{n}", "8-K", [C1], _accepted(DAY0), ["2.02"], NONE, {C1: "3571"}) for n in (1, 2, 3)]
           + [_filing("0000999001-26-000020", "8-K", [C1], _accepted(DAY0), ["1.01"], NONE, {C1: "3571"})],
           EC.PRODUCER_VERSION)
    for ident, growth in (("P1", "0.03"), ("P2", "0.01"), ("XLK", "0"), ("SPY", "0")):
        _bars(writer, ident, growth, PC.PRODUCER_VERSION)
    after = PC.sessions_between(DAY0 + timedelta(days=1), DAY0 + timedelta(days=60), CAL)
    records = []
    for n, (perma, quintile, strength) in enumerate((("P1", 5, "2.5"), ("P2", 1, "0.1")), start=1):
        for h in T.HORIZONS:
            span = after[:h]
            records.append(T.record(
                accession=f"0000999001-26-00001{n}", family="D1-F1", horizon=h, day0=DAY0, entry_date=span[0],
                exit_date=span[-1], run_at=T.deadline(DAY0).isoformat(), cls=T.READ, side=1, strength=strength,
                quintile=quintile, breakpoints_sha256=window.breakpoints_sha256, issuer_cik=f"000099900{n}",
                linked_ciks=[f"000099900{n}"], sector_etf="XLK", median_dollar_volume="25000000", perma=perma))
    with ST.RunLog(run_dir, PC.PRODUCER, PC.PRODUCER_VERSION, "cap-1") as log:
        start = datetime(2026, 11, 3, 18, 10, tzinfo=S.ET)
        log.write("run_end", mode="daily", scheduled=True, status="OK", started_db=start.isoformat(),
                  ended_db=(start + timedelta(minutes=20)).isoformat())
    DL.log_path(run_dir).parent.mkdir(parents=True)
    DL._append(DL.log_path(run_dir), records, T.deadline(DAY0))
    return {"root": root, "run_dir": run_dir, "cal": CAL, "qualified": QUALIFIED}


def _easy_trigger(monkeypatch) -> None:
    rules = C.rules()
    easy = {**rules["look_trigger"], "top_quintile_events": 1, "top_quintile_event_weeks": 1, "sigma": {"5": "0.001", "20": "0.001"}}
    monkeypatch.setattr(C, "rules", lambda: {**rules, "look_trigger": easy})


def _state(engine: Engine, cell: dict, horizon: int = 5) -> LK.State:
    return LK.state(engine, cell["run_dir"], "D1-F1", horizon, **{k: cell[k] for k in ("root", "cal", "qualified")})


def test_status_counts_without_naming_a_price(writer: Engine, cell) -> None:  # noqa: F811
    asked: list[str] = []
    event.listen(writer, "before_cursor_execute", lambda c, cur, stmt, *a: asked.append(stmt))
    got = LK.status(writer, _state(writer, cell))
    assert got["matured_through"] == LAST.isoformat() and got["state"] == "WAITING"
    assert got["events"] == {"EXCLUDED/late": 1, "READ": 2} and got["not_in_log_counted_late"] == 1
    assert (got["matured_read_events"], got["matured_top_quintile_events"]) == (2, 1)
    assert got["sessions_without_spy_bar"] == []
    bars = [q for q in asked if "d1_price_bars" in q]
    assert bars and not [q for q in bars if "*" in q or "close" in q or "open" in q]


def test_the_first_stored_version_is_used_and_an_unproven_one_is_missing(writer: Engine, cell) -> None:  # noqa: F811
    day = date(2026, 10, 9)
    later = {"perma_ticker": "P1", "request_ticker": "P1", "session_date": day, "open": Decimal(1), "close": Decimal(9),
             "volume": Decimal(1), "div_cash": Decimal(0), "split_factor": Decimal(1), "response_sha256": "d" * 64,
             "retrieved_at": ST.db_now(writer)}
    _store(writer, "d1_price_bars", [later], PC.PRODUCER_VERSION)
    # a first version with no receipt yet stays missing, although a later version could be receipted
    ST.store_rows(writer, "d1_price_bars", [{**later, "perma_ticker": "P9"}], producer_version=PC.PRODUCER_VERSION,
                  run_id="test")
    _store(writer, "d1_price_bars", [{**later, "perma_ticker": "P8"}], "someone-else")
    at = ST.db_now(writer)
    need = {i: {day} for i in ("P1", "P8", "P9")}
    assert set(LK.stored_keys(writer, need, at, QUALIFIED)) == {"P1"}
    assert LK.read_bars(writer, need, at, QUALIFIED)["P1"][day].close == Decimal(103)
    assert not LK.stored_keys(writer, need, T.deadline(DAY0), QUALIFIED)  # nothing was proven then


def test_a_look_is_refused_until_the_trigger_and_then_by_the_door(writer: Engine, cell, monkeypatch) -> None:  # noqa: F811
    monkeypatch.setattr(LK, "read_bars", lambda *a: pytest.fail("a price was read"))
    with pytest.raises(LK.LookRefused, match="WAITING, not MET"):
        LK.look(writer, cell["run_dir"], "D1-F1", 5, **{k: cell[k] for k in ("root", "cal", "qualified")})
    assert not (cell["run_dir"] / LK.PRODUCER).exists()
    _easy_trigger(monkeypatch)
    got = LK.look(writer, cell["run_dir"], "D1-F1", 5, **{k: cell[k] for k in ("root", "cal", "qualified")})
    assert got.status == G.DENIED and got.data is None and got.hypothesis == "D1-F1-FWD"


def test_a_look_the_door_lets_through_is_written_once(writer: Engine, cell, monkeypatch) -> None:  # noqa: F811
    _easy_trigger(monkeypatch)
    calls = []

    def door(hypothesis, name, reader):
        calls.append((hypothesis, name))
        return G.LookResult(G.READ, hypothesis, (), (), reader({"look_seq": 1}), cell=name)

    monkeypatch.setattr(G, "run_look", door)
    args = {k: cell[k] for k in ("root", "cal", "qualified")}
    got = LK.look(writer, cell["run_dir"], "D1-F1", 5, **args)
    result = got.data
    assert calls == [("D1-F1-FWD", "+5")]
    assert result["cell"]["counts"]["eligible"] == 3 and result["cell"]["counts"]["resolved"] == 2
    assert result["cell"]["net_excess_vs_sector_etf"]["top_quintile_mean"] == pytest.approx(0.03 - 0.002)
    assert result["controls"]["placebo"]["-60"]["resolved"] == 2
    assert result["controls"]["placebo"]["+60"]["not_matured"] == 2
    records = ST.read_records(cell["run_dir"], LK.PRODUCER)
    assert [r["kind"] for r in records] == ["run_start", "d1_look", "run_end"]
    assert (records[1]["family"], records[1]["horizon"], records[2]["status"]) == ("D1-F1", 5, G.READ)
    assert records[1]["result"] == json.loads(json.dumps(result))
    with pytest.raises(LK.LookRefused, match="already on record"):
        LK.look(writer, cell["run_dir"], "D1-F1", 5, **args)
    path = next((cell["run_dir"] / LK.PRODUCER).glob("runs-*.jsonl"))
    path.write_text(path.read_text().replace('"kind":"d1_look"', '"kind":"d1_lost"'))
    with pytest.raises(LK.LookRefused, match="not an unbroken chain"):
        LK.look(writer, cell["run_dir"], "D1-F1", 5, **args)
    assert len(calls) == 1


def test_a_missing_spy_bar_stops_the_look_and_a_stopped_stock_is_named(writer: Engine, cell, monkeypatch) -> None:  # noqa: F811
    st = _state(writer, cell)
    d = next(x for x in st.events if x.cls == T.READ)
    assert LK._stopped(writer, d, st.at) is None
    _store(writer, "d1_edgar_filings", [
        _filing("0000999001-26-000030", "25-NSE", [C1], _accepted(date(2026, 10, 8)), None, {"kind": "REM"})],
        EC.PRODUCER_VERSION)
    assert LK._stopped(writer, d, ST.db_now(writer)) == "delisted"
    _easy_trigger(monkeypatch)
    keys = LK.stored_keys
    monkeypatch.setattr(LK, "stored_keys", lambda *a: {k: v - ({W0} if k == "SPY" else set()) for k, v in keys(*a).items()})
    with pytest.raises(LK.LookRefused, match="no SPY bar"):
        LK.look(writer, cell["run_dir"], "D1-F1", 5, **{k: cell[k] for k in ("root", "cal", "qualified")})
