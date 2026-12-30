"""scripts/repair_listed_prices.py on real PostgreSQL: it writes exactly the listed rows, once, or nothing.

A throwaway schema holds the tables the tool touches; the retraction ledger comes from its own
migration, so the append-only guard is the real one. Prices here are made up.
"""

from __future__ import annotations

import importlib
import json
import threading
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DBAPIError

from scripts import repair_listed_prices as tool
from store.pit import PITStore

NOON = datetime(2026, 12, 30, 12, tzinfo=timezone.utc)
DAYS = [date(2026, 4, 6), date(2026, 4, 7), date(2026, 4, 8)]
SIRI_DAY = date(2023, 7, 20)
OLD, NEW = date(2026, 4, 10), date(2026, 5, 1)

_DDL = """
CREATE TABLE feature_registry (id SERIAL PRIMARY KEY, name TEXT NOT NULL UNIQUE);
CREATE TABLE source_catalog (id SERIAL PRIMARY KEY, name TEXT NOT NULL UNIQUE);
CREATE TABLE raw_series (
    id BIGSERIAL PRIMARY KEY, series_id TEXT NOT NULL,
    source_id INTEGER NOT NULL REFERENCES source_catalog(id), obs_date DATE NOT NULL,
    pull_timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(), value DOUBLE PRECISION NOT NULL,
    pull_status TEXT NOT NULL);
CREATE TABLE resolved_series (
    id BIGSERIAL PRIMARY KEY, feature_id INTEGER NOT NULL REFERENCES feature_registry(id),
    obs_date DATE NOT NULL, release_date DATE NOT NULL, vintage_date DATE NOT NULL,
    value DOUBLE PRECISION NOT NULL, source_priority_used INTEGER NOT NULL REFERENCES source_catalog(id),
    conflict_flag BOOLEAN NOT NULL DEFAULT FALSE, conflict_detail JSONB,
    resolution_version INTEGER NOT NULL DEFAULT 1);
CREATE UNIQUE INDEX uq_resolved_series_composite ON resolved_series (feature_id, obs_date, vintage_date);
"""


@pytest.fixture()
def db(pg_engine: Engine):
    schema = f"listed_repair_{uuid4().hex[:12]}"
    with pg_engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(pg_engine.url, connect_args={"options": f"-csearch_path={schema}"})
    try:
        with engine.begin() as conn:
            conn.execute(text(_DDL))
        _upgrade(engine)
        yield engine
    finally:
        engine.dispose()
        with pg_engine.begin() as conn:
            conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))


def _upgrade(engine: Engine) -> None:
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    migration = importlib.import_module("migrations.versions.resolved_retractions_20260927")
    with engine.begin() as conn:
        real, migration.op = migration.op, Operations(MigrationContext.configure(conn))
        try:
            migration.upgrade()
        finally:
            migration.op = real


def _one(engine: Engine, sql: str, **params):
    with engine.begin() as conn:
        return conn.execute(text(sql), params).scalar()


def _resolved(engine: Engine, fid: int, src: int, day: date, vintage: date, value: float) -> int:
    return _one(engine, "INSERT INTO resolved_series (feature_id, obs_date, release_date, vintage_date, value, "
                        "source_priority_used) VALUES (:f, :o, :v, :v, :x, :s) RETURNING id",
                f=fid, o=day, v=vintage, x=value, s=src)


def _write_list(path: Path, wrong: list[list], raw_id: int, digest: str = "unset", **gold) -> tool.RowList:
    path.write_text(json.dumps({
        "schema": tool.SCHEMA, "run_tag": "test-repair", "digest": digest, "source": "TWELVEDATA",
        "hide": {"gold_full": {"reason": "another security's price", "count": len(wrong), "rows": wrong,
                               "days_served_price_changes": 2} | gold},
        "restore": [{"feature": "siri_full", "raw_id": raw_id, "series_id": "YF:SIRI:adj_close",
                     "source": "TIINGO", "obs_date": SIRI_DAY.isoformat(), "reason": "hidden by the outlier rule"}]}))
    return tool.load_list(path)


@pytest.fixture()
def book(db: Engine, tmp_path: Path) -> dict:
    """Gold: right rows on three days, wrong ones over two of them and under the third. SIRI: a hidden day."""
    src = {n: _one(db, "INSERT INTO source_catalog (name) VALUES (:n) RETURNING id", n=n)
           for n in ("TWELVEDATA", "yfinance", "TIINGO")}
    fid = {n: _one(db, "INSERT INTO feature_registry (name) VALUES (:n) RETURNING id", n=n)
           for n in ("gold_full", "siri_full")}
    wrong: list[list] = []
    for i, day in enumerate(DAYS):
        served = i < 2
        right = _resolved(db, fid["gold_full"], src["yfinance"], day, OLD if served else NEW, 4000.0 + i)
        vintage = NEW if served else OLD
        wrong.append([_resolved(db, fid["gold_full"], src["TWELVEDATA"], day, vintage, 40.0 + i),
                      day.isoformat(), vintage.isoformat(), right])
    _resolved(db, fid["siri_full"], src["yfinance"], SIRI_DAY, OLD, 70.0)
    _one(db, "INSERT INTO resolved_series_retractions (feature_id, obs_date, vintage_date, reason, run_tag) "
             "VALUES (:f, :o, :v, 'outlier', 'november') RETURNING id", f=fid["siri_full"], o=SIRI_DAY, v=OLD)
    raw_id = _one(db, "INSERT INTO raw_series (series_id, source_id, obs_date, value, pull_status) "
                      "VALUES ('YF:SIRI:adj_close', :s, :o, 70.5, 'SUCCESS') RETURNING id",
                  s=src["TIINGO"], o=SIRI_DAY)
    path = tmp_path / "list.json"
    unset = _write_list(path, wrong, raw_id)
    with db.connect() as conn:
        digest = tool._check_rows(conn, unset)[1]
        database = conn.execute(tool._DATABASE_SQL).one().name
    return {"db": db, "path": path, "wrong": wrong, "raw": raw_id, "digest": digest, "database": database,
            "fid": fid, "src": src,
            "rows": _write_list(path, wrong, raw_id, digest)}


def _apply(book: dict, rows: tool.RowList | None = None, **kw):
    rows = rows or book["rows"]
    return tool.run(book["db"], rows, **{
        "apply": True, "expect_digest": rows.digest, "expect_database": book["database"], "now": lambda: NOON} | kw)


def _counts(book: dict) -> tuple[int, int]:
    return (_one(book["db"], "SELECT count(*) FROM resolved_series_retractions"),
            _one(book["db"], "SELECT count(*) FROM resolved_series"))


def _prices(book: dict, as_of: date) -> dict:
    df = PITStore(book["db"]).get_pit(list(book["fid"].values()), as_of)
    return {(int(r.feature_id), r.obs_date if isinstance(r.obs_date, date) else r.obs_date.date()): r.value
            for r in df.itertuples()}


def _today(book: dict) -> date:
    return _one(book["db"], "SELECT (now() AT TIME ZONE 'UTC')::date")


def test_dry_run_reports_and_writes_nothing(book):
    before = _counts(book)
    out = _apply(book, apply=False, expect_digest=None)
    assert out["result"] == "DRY_RUN" and out["rows_to_hide"] == 3
    assert out["days_served_price_changes"] == {"gold_full": 2}
    assert _counts(book) == before


def test_apply_serves_the_right_prices_and_keeps_earlier_reads(book):
    today, gold, siri = _today(book), book["fid"]["gold_full"], book["fid"]["siri_full"]
    yesterday = today - timedelta(days=1)
    before, past = _prices(book, today), _prices(book, yesterday)
    assert before[gold, DAYS[0]] == 40.0 and (siri, SIRI_DAY) not in before
    n = _counts(book)

    out = _apply(book)

    assert (out["result"], out["hidden"], out["restored"]) == ("APPLIED", 3, 1)
    assert out["verified_after_commit"] is True
    assert _counts(book) == (n[0] + 3, n[1] + 1)
    now = _prices(book, today)
    assert [now[gold, d] for d in DAYS] == [4000.0, 4001.0, 4002.0]
    assert now[siri, SIRI_DAY] == 70.5
    assert _prices(book, yesterday) == past


def test_second_run_writes_nothing(book):
    _apply(book)
    n = _counts(book)
    assert _apply(book)["result"] == "ALREADY_APPLIED"
    assert _counts(book) == n


@pytest.mark.parametrize("sql", [
    "UPDATE resolved_series SET value = value + 0.01 WHERE id = :wrong",
    "UPDATE resolved_series SET source_priority_used = :yf WHERE id = :wrong",
    "UPDATE raw_series SET value = value + 0.01 WHERE id = :raw",
    "UPDATE raw_series SET pull_status = 'QUARANTINED' WHERE id = :raw",
    # Somebody else already hid one listed row, or already gave SIRI a price.
    "INSERT INTO resolved_series_retractions (feature_id, obs_date, vintage_date, reason, run_tag) "
    "SELECT feature_id, obs_date, vintage_date, 'x', 'other' FROM resolved_series WHERE id = :wrong",
    "INSERT INTO resolved_series (feature_id, obs_date, release_date, vintage_date, value, source_priority_used) "
    "VALUES (:siri, DATE '2023-07-20', DATE '2026-06-01', DATE '2026-06-01', 71, :yf)",
    # A newer right row covers a wrong one: one served price fewer changes than was reviewed.
    "INSERT INTO resolved_series (feature_id, obs_date, release_date, vintage_date, value, source_priority_used) "
    "VALUES (:gold, DATE '2026-04-06', DATE '2026-06-01', DATE '2026-06-01', 4000, :yf)",
    # The right row under a wrong one was changed, or replaced by another row: the counts stay the same.
    "UPDATE resolved_series SET value = 41 WHERE id = :right",
    "INSERT INTO resolved_series (feature_id, obs_date, release_date, vintage_date, value, source_priority_used) "
    "VALUES (:gold, DATE '2026-04-06', DATE '2026-04-20', DATE '2026-04-20', 41, :yf)",
    # The right row can't be read yet: today's read of that day would be empty.
    "UPDATE resolved_series SET release_date = DATE '2099-01-01' WHERE id = :right",
    # The right row under a wrong one is gone: hiding would leave the day empty.
    "INSERT INTO resolved_series_retractions (feature_id, obs_date, vintage_date, reason, run_tag) "
    "SELECT feature_id, obs_date, vintage_date, 'x', 'other' FROM resolved_series "
    "WHERE feature_id = :gold AND obs_date = DATE '2026-04-06' AND source_priority_used = :yf",
])
def test_anything_that_differs_from_the_review_writes_nothing(book, sql):
    params = {"wrong": book["wrong"][0][0], "right": book["wrong"][0][3], "raw": book["raw"],
              "yf": book["src"]["yfinance"],
              "siri": book["fid"]["siri_full"], "gold": book["fid"]["gold_full"]}
    with book["db"].begin() as conn:
        stmt = text(sql)
        conn.execute(stmt, {k: v for k, v in params.items() if k in stmt._bindparams})
    n = _counts(book)
    for apply in (False, True):  # the dry run already says so
        with pytest.raises(tool.Refused):
            _apply(book, apply=apply)
    assert _counts(book) == n


def test_the_committed_list_is_the_approved_one():
    rows = tool.load_list(tool.DEFAULT_LIST)
    assert {f: sum(r.feature == f for r in rows.hide) for f in rows.reasons} == {
        "gold_full": 67, "hon_full": 142, "mmm_full": 145}
    assert [(d.feature, d.obs_date) for d in rows.restore] == [("siri_full", SIRI_DAY)]
    assert len(rows.digest) == 64 and [d.source for d in rows.restore] == ["TIINGO"]


def test_the_crypto_list_is_the_approved_one():
    rows = tool.load_list(tool.DEFAULT_LIST.with_name("crypto-repair-20261230.json"))
    late = [r for r in rows.hide if r.source == "coingecko"]
    assert (len(late), len(rows.hide)) == (1095, 1411)
    assert {r.feature for r in rows.hide} == {"btc_full", "eth_full", "sol_full"}
    assert [(d.feature, d.obs_date) for d in rows.restore] == [
        ("btc_full", date(2026, 10, 12)), ("eth_full", date(2026, 10, 12))]


def test_a_listed_identity_that_is_not_the_live_one_is_refused(book):
    wrong = [list(r) for r in book["wrong"]]
    wrong[0][1] = "2026-04-09"
    with pytest.raises(tool.Refused, match="is not the listed"):
        _apply(book, _write_list(book["path"], wrong, book["raw"], book["digest"]))


def test_a_failure_on_the_last_write_rolls_back_the_hidden_rows(book, monkeypatch):
    monkeypatch.setattr(tool, "_RESTORE_SQL", text(tool._RESTORE_SQL.text.replace("r.id = :raw_id", "r.id = -:raw_id")))
    n = _counts(book)
    with pytest.raises(tool.Refused, match="expected 3 and 1"):
        _apply(book)
    assert _counts(book) == n


_HIDE = ("INSERT INTO resolved_series_retractions (feature_id, obs_date, vintage_date, reason, run_tag) "
         "SELECT feature_id, obs_date, vintage_date, 'x', 'other' FROM resolved_series WHERE id = ")
_OTHER_WRITERS = {
    "hides a listed row": _HIDE + ":wrong",
    "hides a right row": _HIDE + ":right",
    "adds a newer row": "INSERT INTO resolved_series (feature_id, obs_date, release_date, vintage_date, value, "
                        "source_priority_used) SELECT feature_id, obs_date, DATE '2026-04-20', DATE '2026-04-20', 41, "
                        "source_priority_used FROM resolved_series WHERE id = :right",
}


def _other_writer(book: dict, conn, name: str) -> None:
    ids = {"wrong": book["wrong"][0][0], "right": book["wrong"][0][3]}
    conn.execute(text(_OTHER_WRITERS[name]), {k: v for k, v in ids.items() if f":{k}" in _OTHER_WRITERS[name]})


@pytest.mark.parametrize("name", _OTHER_WRITERS)
def test_a_writer_that_came_first_is_waited_for_and_then_seen(book, name):
    """Its change is uncommitted, so the read-only checks pass; the ones under the lock must not."""
    other = book["db"].connect()
    trans = other.begin()
    _other_writer(book, other, name)
    timer = threading.Timer(1.0, trans.commit)
    timer.start()
    try:
        with pytest.raises(tool.Refused):
            _apply(book)
    finally:
        timer.join()
        other.close()
    assert _one(book["db"], "SELECT count(*) FROM resolved_series_retractions WHERE run_tag = 'test-repair'") == 0


@pytest.mark.parametrize("name", _OTHER_WRITERS)
def test_a_writer_that_comes_during_the_run_has_to_wait(book, name, monkeypatch):
    blocked = []
    write = tool._write

    def write_then_let_another_try(*args):
        restored = write(*args)
        with pytest.raises(DBAPIError, match="lock timeout"), book["db"].begin() as other:
            other.execute(text("SET LOCAL lock_timeout = '200ms'"))
            _other_writer(book, other, name)
        blocked.append(name)
        return restored

    monkeypatch.setattr(tool, "_write", write_then_let_another_try)
    assert _apply(book)["result"] == "APPLIED" and blocked == [name]


def test_a_busy_table_ends_the_run_without_a_write(book, monkeypatch):
    monkeypatch.setattr(tool, "LOCK_TIMEOUT_MS", 200)
    n = _counts(book)
    with book["db"].begin() as other:
        other.execute(text("LOCK TABLE resolved_series IN ROW EXCLUSIVE MODE"))
        with pytest.raises(DBAPIError, match="lock timeout"):
            _apply(book)
    assert _counts(book) == n


def test_a_run_that_holds_the_lock_too_long_rolls_back(book, monkeypatch):
    monkeypatch.setattr(tool, "MAX_LOCKED_SECONDS", 0.0)
    n = _counts(book)
    with pytest.raises(tool.Refused, match="held the lock"):
        _apply(book)
    assert _counts(book) == n


def test_another_database_is_refused(book):
    n = _counts(book)
    for wrong in (None, "griddb/1"):
        with pytest.raises(tool.Refused, match="connected to"):
            _apply(book, expect_database=wrong)
    assert _counts(book) == n


def test_an_interrupted_run_leaves_a_receipt_and_a_dry_run_settles_it(book, tmp_path, monkeypatch):
    out, seen = tmp_path / "applied.json", []
    real_run = tool.run

    def lost_after_commit(engine, rows, **kw):
        seen.append(json.loads(out.read_text())["result"])
        real_run(engine, rows, apply=True, expect_digest=rows.digest, expect_database=book["database"],
                 now=lambda: NOON)
        raise ConnectionError("server closed the connection")

    monkeypatch.setattr(tool, "run", lost_after_commit)
    with pytest.raises(ConnectionError):
        tool.main(["--list", str(book["path"]), "--out", str(out), "--apply"], engine=book["db"])
    monkeypatch.undo()
    assert seen == ["STARTED"] and json.loads(out.read_text())["result"] == "ERROR"
    assert _apply(book, apply=False)["result"] == "ALREADY_APPLIED"


def test_the_served_check_reads_what_pit_store_reads(book):
    """The same rows as store/pit.py, with a future-dated row and a hidden one in the way."""
    _resolved(book["db"], book["fid"]["gold_full"], book["src"]["yfinance"], DAYS[2], date(2099, 1, 1), 9.0)
    today = _today(book)
    with book["db"].connect() as conn:
        served = tool._served(conn, book["rows"], book["fid"], today, [])
        values = {k: conn.execute(text("SELECT value FROM resolved_series WHERE id = :i"), {"i": v}).scalar()
                  for k, v in served.items()}
    assert values == _prices(book, today)


def test_apply_needs_the_reviewed_digest_and_an_open_window(book):
    n = _counts(book)
    with pytest.raises(tool.Refused, match="expect-digest"):
        _apply(book, expect_digest="0" * 64)
    with pytest.raises(tool.Refused, match="window"):
        _apply(book, now=lambda: NOON.replace(hour=4))
    assert _counts(book) == n


def test_command_line_writes_a_private_receipt_without_prices(book, tmp_path):
    out = tmp_path / "receipt.json"
    args = ["--list", str(book["path"]), "--out", str(out)]
    in_window = tool.DB_WINDOW_START <= datetime.now(timezone.utc).time() <= tool.DB_WINDOW_END
    assert tool.main(args, engine=book["db"]) == (2 if in_window else 0)
    assert out.stat().st_mode & 0o777 == 0o600
    assert json.loads(out.read_text())["result"] == ("REFUSED" if in_window else "DRY_RUN")
    with pytest.raises(FileExistsError):
        tool.main(args, engine=book["db"])


@pytest.fixture()
def coin(db: Engine, tmp_path: Path) -> dict:
    """The crypto shape: two wrong rows from two sources over one right row, and a day with nothing right."""
    src = {n: _one(db, "INSERT INTO source_catalog (name) VALUES (:n) RETURNING id", n=n)
           for n in ("TWELVEDATA", "coingecko", "yfinance", "binance")}
    fid = _one(db, "INSERT INTO feature_registry (name) VALUES ('btc_full') RETURNING id")
    right = _resolved(db, fid, src["yfinance"], DAYS[0], DAYS[0], 80_000.0)
    late = _resolved(db, fid, src["coingecko"], DAYS[0], OLD, 79_000.0)
    other = _resolved(db, fid, src["TWELVEDATA"], DAYS[0], NEW, 40.0)
    alone = _resolved(db, fid, src["TWELVEDATA"], DAYS[1], NEW, 41.0)
    raw_id = _one(db, "INSERT INTO raw_series (series_id, source_id, obs_date, value, pull_status) "
                      "VALUES ('binance.BTCUSDT.close', :s, :o, 81000, 'SUCCESS') RETURNING id",
                  s=src["binance"], o=DAYS[1])
    doc = {"schema": tool.SCHEMA, "run_tag": "test-coins", "digest": "unset", "source": "coingecko", "hide": {
        "btc_full one day late": {
            "feature": "btc_full", "reason": "the day before", "count": 1, "days_served_price_changes": 0,
            "rows": [[late, DAYS[0].isoformat(), OLD.isoformat(), right]]},
        "btc_full other security": {
            "feature": "btc_full", "source": "TWELVEDATA", "reason": "another security", "count": 2,
            "days_served_price_changes": 2, "rows": [[other, DAYS[0].isoformat(), NEW.isoformat(), right],
                                                     [alone, DAYS[1].isoformat(), NEW.isoformat(), None]]}},
        "restore": [{"feature": "btc_full", "raw_id": raw_id, "series_id": "binance.BTCUSDT.close",
                     "source": "binance", "obs_date": DAYS[1].isoformat(), "reason": "nothing right was left"}]}
    path = tmp_path / "coins.json"

    def rows(change=lambda d: None) -> tool.RowList:
        new = json.loads(json.dumps(doc))
        change(new)
        path.write_text(json.dumps(new))
        return tool.load_list(path)

    with db.connect() as conn:
        doc["digest"] = tool._check_rows(conn, rows())[1]
        database = conn.execute(tool._DATABASE_SQL).one().name
    return {"db": db, "fid": {"btc_full": fid}, "database": database, "rows": rows(), "edit": rows}


def test_wrong_rows_on_top_of_each_other_and_a_day_hidden_and_restored(coin):
    before = _prices(coin, _today(coin))
    assert before[coin["fid"]["btc_full"], DAYS[0]] == 40.0
    out = _apply(coin)
    assert (out["result"], out["hidden"], out["restored"], out["verified_after_commit"]) == ("APPLIED", 3, 1, True)
    after = _prices(coin, _today(coin))
    assert [after[coin["fid"]["btc_full"], d] for d in DAYS[:2]] == [80_000.0, 81_000.0]
    with coin["db"].connect() as conn:
        reasons = conn.execute(text("SELECT reason, count(*) FROM resolved_series_retractions GROUP BY reason"))
        assert dict(tuple(r) for r in reasons) == {"the day before": 1, "another security": 2}
    assert _apply(coin)["result"] == "ALREADY_APPLIED"


def _no_restore(d: dict) -> None:
    d["restore"] = []


def _two_rows_to_serve(d: dict) -> None:
    d["hide"]["btc_full other security"]["rows"][0][3] += 1000


def _serves_a_hidden_row(d: dict) -> None:
    late = d["hide"]["btc_full one day late"]["rows"][0][0]
    d["hide"]["btc_full other security"]["rows"][0][3] = late


def _wrong_source(d: dict) -> None:
    d["hide"]["btc_full other security"]["source"] = "coingecko"


@pytest.mark.parametrize("change", [_no_restore, _two_rows_to_serve, _serves_a_hidden_row, _wrong_source])
def test_a_list_that_contradicts_itself_is_refused(coin, change):
    n = _counts(coin)
    with pytest.raises(tool.Refused):
        _apply(coin, coin["edit"](change))
    assert _counts(coin) == n
