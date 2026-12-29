"""The closing run on real PostgreSQL: the longer expiry is stored, and every existing reader answers as before.

Runs the real runner, puller and writer with a stand-in Schwab response, in a throwaway schema. CI runs it beside
``test_options_append_only_pg.py`` and fails on a skip.
"""

from __future__ import annotations

import json
from datetime import date, timedelta
from typing import Any

import pytest
from sqlalchemy import event, text

from ingestion import options, options_long_expiry as ole, options_schwab
from scripts import run_options_closing as roc
from store.options_provenance import VISIBLE_BATCH_SNAPSHOTS, VISIBLE_CAPTURE_BATCHES, visible_sql
from tests.test_options_append_only_pg import _run, scratch  # noqa: F401
from tests.test_options_closing_capture import IN_WINDOW, _fresh
from tests.test_options_dedicated_timer import _schwab_env
from tests.test_options_long_expiry import NEAR
from tests.test_options_schwab_provider import STRIKES, _client

FAR = date(2026, 12, 11)
DONE = IN_WINDOW + timedelta(seconds=20)


@pytest.fixture()
def closing(scratch, monkeypatch, tmp_path, capsys):  # noqa: F811
    engine, _url = scratch
    for step in ("options_append_only_20260930", "options_spot_clock_20261110", "options_contract_clocks_20261114"):
        _run(engine, "upgrade", "migrations.versions." + step)
    _schwab_env(monkeypatch)
    monkeypatch.delenv("GRID_OPTIONS_AUTOMATIC_WRITER_POLICY", raising=False)
    monkeypatch.setenv("GRID_OPTIONS_CLOSING_LOCK_FILE", str(tmp_path / "closing.lock"))
    monkeypatch.setenv("GRID_OPTIONS_TAIL_CURSOR_DIR", str(tmp_path))
    monkeypatch.setattr(options, "_utc_now", lambda: IN_WINDOW)
    monkeypatch.setattr(options_schwab, "schwab_core_block", lambda _now, *, writer=None: None)
    monkeypatch.setattr(options_schwab, "schwab_rate_limit_hold_until", lambda *_a, **_kw: None)
    puller = options.OptionsPuller.__new__(options.OptionsPuller)
    puller.engine = engine
    puller._ensure_tables()
    monkeypatch.setattr(options, "OptionsPuller", lambda **_kw: puller)
    with engine.begin() as conn:                       # the afternoon's Schwab batch, which the closing run requires
        conn.execute(text(
            "INSERT INTO options_capture_batches (capture_batch_id, ticker, snap_date, capture_ordinal, capture_started_at,"
            " capture_completed_at, row_count, capture_source, spot_provider) VALUES ('afternoon', 'SPY', :d, 1, :t, :t, 1,"
            " 'options_dedicated', 'schwab')"), {"d": IN_WINDOW.date(), "t": IN_WINDOW - timedelta(hours=1)})

    def fixed_clock(_conn, _cursor, statement, parameters, _context, _many):
        if statement == "SELECT txid_current(), clock_timestamp()":
            return f"SELECT txid_current(), TIMESTAMPTZ '{IN_WINDOW.isoformat()}'", parameters
        if statement == "SELECT clock_timestamp()":
            return f"SELECT TIMESTAMPTZ '{DONE.isoformat()}'", parameters
        return statement, parameters

    event.listen(engine, "before_cursor_execute", fixed_clock, retval=True)

    def run() -> tuple[int, dict[str, Any], Any]:
        client, market, _sleeps = _client(_fresh(symbol="SPY", expiries=(*NEAR, FAR)))
        monkeypatch.setattr(options_schwab, "SchwabOptionsClient", lambda **_kw: client)
        rc = roc.main([], engine=engine, now=lambda: IN_WINDOW)
        line = [ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("OPTIONS_CLOSING ")][-1]
        return rc, json.loads(line.removeprefix("OPTIONS_CLOSING ")), market

    yield engine, run
    event.remove(engine, "before_cursor_execute", fixed_clock)


def _read(engine: Any) -> dict[str, Any]:
    """What a reader of the day's latest chain, and of its daily signals, gets (ids and write times left out)."""
    with engine.connect() as conn:
        chain = conn.execute(text(
            "SELECT expiry, opt_type, strike, bid, ask, open_interest FROM options_snapshots WHERE ticker = 'SPY'"
            " ORDER BY 1, 2, 3")).fetchall()
        signals = dict(conn.execute(text("SELECT * FROM options_daily_signals WHERE ticker = 'SPY'")).mappings().one())
    signals.pop("id"), signals.pop("created_at", None)
    if isinstance(signals.get("wing_iv_metadata"), dict):
        signals["wing_iv_metadata"].pop("capture_batch_id", None)
    return {"chain": [tuple(r) for r in chain], "signals": signals}


def test_the_longer_expiry_is_stored_beside_the_closing_batch(closing) -> None:
    engine, run = closing
    rc, out, market = run()
    kept = out["long_expiry"]["SPY"]
    assert rc == 0 and [i["status"] for i in out["items"]] == ["SUCCESS"], out
    assert (kept["status"], kept["expiry"], kept["days"], kept["rows"]) == ("STORED", FAR.isoformat(), 36, 2 * len(STRIKES))
    assert len(market.calls) == 1                                                  # the closing run's one request
    with engine.connect() as conn:
        rows = {r["capture_source"]: r for r in conn.execute(text(
            "SELECT * FROM options_capture_batches ORDER BY capture_ordinal")).mappings()}
        stored = conn.execute(text(
            "SELECT expiry, COUNT(*), COUNT(clock_metadata ->> 'contract_quote_time_ms') FROM options_snapshots_all"
            " WHERE capture_batch_id = :b GROUP BY expiry"), {"b": kept["capture_batch_id"]}).fetchall()
    main, extra = rows["options_closing"], rows[ole.CAPTURE_SOURCE]
    assert [tuple(r) for r in stored] == [(FAR, extra["row_count"], extra["row_count"])]     # each with its quote time
    assert extra["capture_ordinal"] < main["capture_ordinal"]
    for column in ("snap_date", "capture_started_at", "capture_completed_at", "spot_price", "provider_regular_market_at",
                   "spot_provider"):
        assert extra[column] == main[column], column
    assert extra["registered_at"] > main["registered_at"]                            # its own, never the main batch's
    assert extra["clock_metadata"] == {**main["clock_metadata"], "companion_of": main["capture_batch_id"]}
    # 3pacs/gex oi_changes.py sorts by completion, then ordinal, and takes the last.
    assert max(rows.values(), key=lambda r: (r["capture_completed_at"], r["capture_ordinal"])) == main


def test_readers_of_the_day_see_exactly_what_they_saw_without_it(closing, monkeypatch) -> None:
    engine, run = closing
    with monkeypatch.context() as off:
        off.setattr(roc, "reserve_long_expiry", lambda _puller: {})
        _rc, out, _market = run()
        assert out["long_expiry"] == {}
    before = _read(engine)
    _rc, out, _market = run()
    assert out["long_expiry"]["SPY"]["status"] == "STORED"
    after = _read(engine)
    assert after == before
    assert {row[0] for row in after["chain"]} == set(NEAR)


def test_other_viewers_do_not_see_it(closing) -> None:
    engine, run = closing
    batch = run()[1]["long_expiry"]["SPY"]["capture_batch_id"]
    with engine.connect() as conn:
        for source in (VISIBLE_CAPTURE_BATCHES, VISIBLE_BATCH_SNAPSHOTS):
            sql = "SELECT COUNT(*) FROM " + source + " b WHERE capture_batch_id = :b"
            assert conn.execute(visible_sql(sql), {"b": batch}).scalar() == 0
            assert conn.execute(visible_sql(sql, True), {"b": batch}).scalar() > 0


def test_a_failed_write_leaves_the_closing_batch_and_no_part_of_the_longer_one(closing, monkeypatch) -> None:
    engine, run = closing
    real = options.snapshot_row

    def twice(contract: Any, **kw: Any) -> dict[str, Any]:
        row = real(contract, **kw)
        return {**row, "strike": 1.0} if kw["expiry"] == FAR.isoformat() else row    # repeated contracts: refused

    monkeypatch.setattr(options, "snapshot_row", twice)
    rc, out, _market = run()
    assert rc == 0 and [i["status"] for i in out["items"]] == ["SUCCESS"]
    assert out["long_expiry"]["SPY"] == {"status": "FAILED", "reason": "IntegrityError"}
    with engine.connect() as conn:
        sources = [r[0] for r in conn.execute(text("SELECT capture_source FROM options_capture_batches"))]
        assert sorted(sources) == ["options_closing", "options_dedicated"]
        assert conn.execute(text("SELECT COUNT(*) FROM options_snapshots_all WHERE expiry = :e"), {"e": FAR}).scalar() == 0
