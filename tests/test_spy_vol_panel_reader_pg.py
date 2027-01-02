"""scripts/spy_vol_panel.py reads on real PostgreSQL: what is known when, and who may see which capture (#1132).

Synthetic rows in a disposable schema. Skips unless GRID_TEST_DB_URL points at a local throwaway database; with
REQUIRE_OPTIONS_PROVENANCE_PG=1 a missing URL fails instead (CI).
"""

from __future__ import annotations

import json
import os
import stat
from datetime import date, datetime, timedelta, timezone
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url

from analysis.spy_vol_panel import build_panel
from ingestion.market_calendar import LIVE_XNYS, SessionManifest
from ingestion.options_long_expiry import CAPTURE_SOURCE
from scripts import spy_vol_panel as cli
from tests.test_options_provenance_pg import DDL

UTC = timezone.utc
CAL = SessionManifest((LIVE_XNYS,))
PUBLIC, PRIVATE, NEXT = date(2026, 11, 19), date(2026, 11, 23), date(2026, 11, 24)
AS_OF = datetime(2026, 12, 1, tzinfo=UTC)
REVISED = datetime(2026, 11, 24, 12, tzinfo=UTC)
RAW_DDL = (
    "CREATE TABLE source_catalog (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
    """CREATE TABLE raw_series (id BIGSERIAL PRIMARY KEY, series_id TEXT NOT NULL, source_id INTEGER NOT NULL,
        obs_date DATE NOT NULL, pull_timestamp TIMESTAMPTZ NOT NULL, value DOUBLE PRECISION NOT NULL,
        raw_payload JSONB, pull_status TEXT NOT NULL DEFAULT 'SUCCESS')""",
)


def _batch(conn, batch: str, day: date, ordinal: int, provider: str, lead: int, parent: str | None = None) -> None:
    done = CAL.for_date(day).closes - timedelta(seconds=lead)
    conn.execute(text(
        "INSERT INTO options_capture_batches (capture_batch_id, ticker, snap_date, capture_ordinal, capture_started_at,"
        " capture_completed_at, row_count, spot_price, provider_regular_market_at, spot_provider, registered_at,"
        " capture_source, clock_metadata) VALUES (:b, 'SPY', :d, :o, :c, :c, 1, 600, :c, :p, :r, :s, CAST(:m AS JSONB))"),
        {"b": batch, "d": day, "o": ordinal, "c": done, "p": provider, "r": done + timedelta(seconds=5 if parent else 0),
         "s": CAPTURE_SOURCE if parent else "options_closing",
         "m": json.dumps({"provider": provider, **({"companion_of": parent} if parent else {})})})
    conn.execute(text(
        "INSERT INTO options_snapshots_all (ticker, snap_date, expiry, opt_type, strike, bid, ask, open_interest,"
        " capture_batch_id, capture_ordinal, clock_metadata) VALUES ('SPY', :d, :e, 'call', 600, 5, 5.1, 7,"
        " :b, :o, CAST(:m AS JSONB))"),
        {"d": day, "b": batch, "o": ordinal, "e": date(2027, 1, 8) if parent else date(2026, 12, 4),
         "m": json.dumps({"contract_quote_time_ms": int(done.timestamp() * 1000)} if provider == "schwab" else {})})


def _raw(conn, series: str, source: int, day: date, value: float, pulled: datetime, status: str = "SUCCESS") -> None:
    conn.execute(text("INSERT INTO raw_series (series_id, source_id, obs_date, pull_timestamp, value, pull_status)"
                      " VALUES (:s, :i, :d, :p, :v, :k)"),
                 {"s": series, "i": source, "d": day, "p": pulled, "v": value, "k": status})


@pytest.fixture(scope="module")
def pg():
    url = os.environ.get("GRID_TEST_DB_URL")
    if not url:
        if os.environ.get("REQUIRE_OPTIONS_PROVENANCE_PG") == "1":
            pytest.fail("GRID_TEST_DB_URL is required (REQUIRE_OPTIONS_PROVENANCE_PG=1)")
        pytest.skip("GRID_TEST_DB_URL is required for disposable PostgreSQL proof")
    parsed = make_url(url)
    if parsed.host not in {"localhost", "127.0.0.1"} or "test" not in (parsed.database or ""):
        pytest.fail("this test requires a local disposable test database")
    schema = "spy_panel_" + uuid4().hex[:12]
    admin = create_engine(url)
    with admin.begin() as conn:
        conn.execute(text("CREATE SCHEMA " + schema))  # generated identifier, not input
    engine = create_engine(url, connect_args={"options": "-csearch_path=" + schema})
    with engine.begin() as conn:
        for ddl in DDL + RAW_DDL:
            conn.execute(text(ddl))
        conn.execute(text("INSERT INTO source_catalog VALUES (1, 'FRED'), (2, 'yfinance'), (3, 'TIINGO')"))
        _batch(conn, "early", PUBLIC, 1, "cboe", 7200)
        _batch(conn, "last", PUBLIC, 2, "cboe", 300)
        _batch(conn, "after", PUBLIC, 3, "cboe", -600)
        _batch(conn, "owner", PRIVATE, 1, "schwab", 300)
        _batch(conn, "next long", NEXT, 1, "schwab", 300, "next")
        _batch(conn, "next", NEXT, 2, "schwab", 300)
        for day in (PUBLIC, PRIVATE):
            evening = CAL.for_date(day).closes + timedelta(hours=3)
            _raw(conn, "YF:SPY:open", 3, day, 600.0, evening)
            _raw(conn, "YF:SPY:close", 3, day, 601.0, evening + timedelta(minutes=1))
            _raw(conn, "YF:SPY:close", 2, day, 999.0, evening)                      # another source
            _raw(conn, "YF:SPY:close", 3, day, 777.0, AS_OF + timedelta(days=1))    # a correction after the cutoff
        _raw(conn, "DTB3", 1, date(2026, 11, 17), 4.0, datetime(2026, 11, 18, 22, tzinfo=UTC))
        _raw(conn, "DTB3", 1, date(2026, 11, 18), 0.0, datetime(2026, 11, 18, 22, tzinfo=UTC), "FAILED")
        _raw(conn, "DTB3", 1, date(2026, 11, 17), 5.0, REVISED)     # the same day revised between the two captures
    yield engine
    engine.dispose()
    with admin.begin() as conn:
        conn.execute(text("DROP SCHEMA " + schema + " CASCADE"))
    admin.dispose()


def read(pg, **kw):
    with pg.connect() as conn:
        return cli.read_inputs(conn, PUBLIC, NEXT, AS_OF, CAL, **kw)


def test_the_public_read_holds_no_private_capture(pg):
    held = read(pg)
    assert {c["provider"] for c in held["captures"]} == {"cboe"}
    assert {c["provider"] for c in read(pg, include_schwab=True)["captures"]} == {"cboe", "schwab"}
    assert {c["provider"] for c in read(pg, include_schwab="yes")["captures"]} == {"cboe"}


def test_only_the_capture_a_session_uses_has_its_contracts_read(pg):
    held = {c["batch_id"]: len(c["contracts"]) for c in read(pg, include_schwab=True)["captures"]}
    assert held == {"early": 0, "last": 1, "after": 0, "owner": 1, "next long": 1, "next": 1}


def test_the_longer_expiry_is_read_with_the_capture_it_names(pg):
    held = {c["batch_id"]: c for c in read(pg, include_schwab=True)["captures"]}
    extra = held["next long"]
    assert (extra["companion_of"], extra["source"], extra["rate"]) == ("next", CAPTURE_SOURCE, None)
    assert [c["expiry"] for c in extra["contracts"]] == ["2027-01-08"] and held["next"]["companion_of"] is None
    assert "next long" not in {c["batch_id"] for c in read(pg)["captures"]}          # private like its capture


def test_prices_are_what_was_held_at_the_cutoff_each_with_its_own_receipt(pg):
    held = read(pg)
    bar = held["bars"][PUBLIC.isoformat()]
    assert (bar["open"], bar["close"], bar["source"]) == (600.0, 601.0, "tiingo")
    evening = CAL.for_date(PUBLIC).closes + timedelta(hours=3)
    assert datetime.fromisoformat(bar["open_received_at"]) == evening
    assert datetime.fromisoformat(bar["close_received_at"]) == evening + timedelta(minutes=1)


def test_each_capture_gets_the_rate_as_it_stood_then(pg):
    """A revision between two captures: the earlier one keeps the first value, the later one takes the revised one."""
    held = {c["batch_id"]: c["rate"] for c in read(pg, include_schwab=True)["captures"]}
    assert [(held[b]["day"], held[b]["percent"]) for b in ("owner", "next")] == [("2026-11-17", 4.0), ("2026-11-17", 5.0)]
    assert datetime.fromisoformat(held["next"]["received_at"]) == REVISED
    assert held["last"] is None                          # a refused capture needs no rate


@pytest.mark.parametrize("raw", [None, "", "0", "-5", "x", "1e12", "1.5", "\u00b2", "9" * 18, "9" * 400, "9" * 5000])
def test_an_impossible_quote_time_is_missing_not_a_crash(raw):
    assert cli._quote_at(raw) is None


def test_one_malformed_quote_time_costs_one_contract(pg):
    with pg.connect() as conn, conn.begin() as change:
        conn.execute(text(
            "INSERT INTO options_snapshots_all (ticker, snap_date, expiry, opt_type, strike, bid, ask, open_interest,"
            " capture_batch_id, capture_ordinal, clock_metadata) VALUES ('SPY', :d, '2026-12-04', 'put', 600, 5, 5.1, 7,"
            " 'owner', 1, CAST(:m AS JSONB))"), {"d": PRIVATE, "m": json.dumps({"contract_quote_time_ms": "9" * 30})})
        held = cli.read_inputs(conn, PRIVATE, PRIVATE, AS_OF, CAL, include_schwab=True)
        change.rollback()
    quotes = {c["right"]: c["quote_at"] for c in held["captures"][0]["contracts"]}
    assert quotes["put"] is None and quotes["call"] is not None


def test_a_capture_without_quote_clocks_is_named_as_such(pg):
    rows = {r["day"]: r["reason"] for r in build_panel(read(pg, include_schwab=True), CAL)["rows"]}
    assert rows["2026-11-19"] == "contract_quote_clock_missing"
    assert rows["2026-11-20"] == "no_capture"
    assert rows["2026-11-23"] == "no_usable_expiry"      # one contract is not a chain


def test_the_command_reads_only_and_writes_an_owner_only_file(pg, tmp_path, monkeypatch):
    monkeypatch.setattr("db.get_engine", lambda: pg)
    out, made = tmp_path / "inputs.json", tmp_path / "manifest.json"
    span = ["--start", "2026-11-19", "--end", "2026-11-24", "--as-of", "2026-12-01T00:00:00Z"]
    assert cli.main(["capture", *span, "--out", str(out)]) == 0
    assert stat.S_IMODE(out.stat().st_mode) == 0o600
    with pytest.raises(FileExistsError):
        cli.main(["capture", *span, "--out", str(out)])
    assert cli.main(["build", "--inputs", str(out), "--manifest", str(made)]) == 0
    assert json.loads(made.read_text())["providers"] == {"cboe": 1}


def test_quotes_are_never_written_inside_a_checkout(tmp_path):
    (tmp_path / ".git").mkdir()
    with pytest.raises(SystemExit):
        cli._write_private(tmp_path / "inputs.json", {})
    assert not (tmp_path / "inputs.json").exists()
