"""Real-PostgreSQL contract of the two price reads in scripts/move_size_forward.py: they give the test the same prices as reading every
stored row would, and a read the server stops is an answer and no traceback.

Skipped without GRID_TEST_DB_URL / DB_URL (disposable PostgreSQL)."""
from __future__ import annotations

import os
import uuid
from datetime import date, datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine, text

from scripts import move_size_forward as fwd

_DB_URL = os.environ.get("GRID_TEST_DB_URL") or os.environ.get("DB_URL")
pytestmark = [
    pytest.mark.skipif(not _DB_URL, reason="requires disposable PostgreSQL via GRID_TEST_DB_URL or DB_URL"),
    pytest.mark.xdist_group("postgres"),
]
NOW = datetime(2026, 12, 29, 21, 0, tzinfo=timezone.utc)
FIRST, LAST = "2026-11-20", "2026-12-28"             # over the day New York is closed and several weekends


@pytest.fixture
def place():
    admin, name = create_engine(_DB_URL), "msf_" + uuid.uuid4().hex[:12]
    with admin.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{name}"'))
    e = create_engine(_DB_URL, connect_args={"options": f"-csearch_path={name}"})
    ins = text("INSERT INTO raw_series (series_id, source_id, obs_date, pull_timestamp, value, pull_status) VALUES (:s, :src, :d, :ts, :v, :st)")
    with e.begin() as conn:
        conn.execute(text("CREATE TABLE source_catalog (id INTEGER PRIMARY KEY, name TEXT)"))
        conn.execute(text("INSERT INTO source_catalog VALUES (2, 'yfinance'), (9, 'CBOE'), (524, 'TIINGO')"))
        conn.execute(text("CREATE TABLE raw_series (id BIGSERIAL PRIMARY KEY, series_id TEXT NOT NULL, source_id INTEGER NOT NULL, obs_date DATE NOT NULL, "
                          "pull_timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(), value DOUBLE PRECISION NOT NULL, raw_payload JSONB, pull_status TEXT NOT NULL)"))
        conn.execute(text("CREATE UNIQUE INDEX uq_raw_series_composite ON raw_series (series_id, source_id, obs_date, pull_timestamp)"))
        rows, d = [], date.fromisoformat(FIRST) - timedelta(days=2)
        while d <= date(2026, 12, 30):
            k = d.toordinal()
            close = fwd._at(d.isoformat(), 16)
            for v in range(1 + k % 4):                                                                  # the same day stored again and again
                rows.append((fwd.VIX, 9, d, close + timedelta(hours=2 + 24 * v), 10 + k % 7 + v, "SUCCESS"))
            rows.append((fwd.VIX, 9, d, close - timedelta(minutes=1), 1.0, "SUCCESS"))                  # before the close
            rows.append((fwd.VIX, 9, d, NOW + timedelta(minutes=k % 5), 2.0, "SUCCESS"))                # as late as now, or later
            rows.append((fwd.VIX, 9, d, NOW - timedelta(hours=1), 3.0, "FAILED"))
            rows.append((fwd.VIX, 2, d, NOW - timedelta(hours=2), 4.0, "SUCCESS"))                      # another source
            if k % 3 == 0:
                rows.append((fwd.VIX, 9, d, NOW - timedelta(minutes=30), float("nan") if k % 2 else float("inf"), "SUCCESS"))
            for f in (*fwd.FIELDS, "adj_close", "volume"):
                rows.append((f"YF:AAA:{f}", 524, d, close + timedelta(hours=4), 100.0 + k % 9, "SUCCESS" if k % 11 else "QUARANTINED"))
                rows.append((f"YF:AAA:{f}", 2, d, close + timedelta(hours=5), 7.0, "SUCCESS"))
                rows.append((f"YF:AAAB:{f}", 524, d, close + timedelta(hours=4), 8.0, "SUCCESS"))
            d += timedelta(days=1)
        conn.execute(ins, [dict(zip(("s", "src", "d", "ts", "v", "st"), r)) for r in rows])
    yield e, name
    e.dispose()
    with admin.begin() as conn:
        conn.execute(text(f'DROP SCHEMA "{name}" CASCADE'))
    admin.dispose()


def _all_rows(engine, ids, src):
    q = text("SELECT series_id, obs_date, value, pull_timestamp FROM raw_series WHERE series_id = ANY(:ids) AND source_id = :src "
             "AND pull_status = 'SUCCESS' AND obs_date BETWEEN :a AND :b")
    with engine.connect() as conn:
        got = conn.execute(q, {"ids": ids, "src": src, "a": date.fromisoformat(FIRST), "b": date.fromisoformat(LAST)}).fetchall()
    return [(s, d.isoformat(), float(v), p) for s, d, v, p in got]


def _first_after_close(rows):
    out: dict = {}
    for _, d, v, p in rows:
        if v - v == 0 and p >= fwd._at(d, 16):
            out[d] = min(p, out.get(d, p))
    return out


def test_two_vix_rows_a_day_say_the_same_as_all_of_them(place):
    engine, _ = place
    every = _all_rows(engine, [fwd.VIX], 9)
    got = fwd.Stored(engine.connect, names=0, limit_s=60)([fwd.VIX], FIRST, LAST, NOW)
    days = (date.fromisoformat(LAST) - date.fromisoformat(FIRST)).days + 1
    assert len(got) <= 2 * days < len(every)
    assert dict(fwd.by_day(got, NOW)) == dict(fwd.by_day(every, NOW)) and len(fwd.by_day(got, NOW)[fwd.VIX]) == days
    assert _first_after_close(got) == _first_after_close(every)


def test_a_name_gets_its_own_rows_from_its_own_source(place):
    engine, _ = place
    stored = fwd.Stored(engine.connect, names=1, limit_s=60, explain=1)
    got = stored(["AAA"], FIRST, LAST, NOW)
    want = [f"YF:AAA:{f}" for f in (*fwd.FIELDS, "adj_close", "split_factor")]
    assert sorted(got) == sorted(_all_rows(engine, want, 524)) and got
    assert any("Buffers" in x for x in stored.report()["plans"]["AAA"])


def test_a_read_the_server_stops_is_an_answer(place, monkeypatch):
    _, schema = place
    monkeypatch.setattr(fwd, "PRICES_SQL", "SELECT r.series_id, r.obs_date, r.value, r.pull_timestamp FROM raw_series r, pg_sleep(20) "
                                           "WHERE r.series_id = ANY(:ids) AND r.source_id = :src AND r.obs_date BETWEEN :first AND :last")

    limited = create_engine(_DB_URL, isolation_level="AUTOCOMMIT", connect_args={"options": f"-csearch_path={schema} -cstatement_timeout=2000"})
    with pytest.raises(fwd.Unfinished) as e:
        fwd.Stored(limited.connect, names=2, limit_s=2)([fwd.VIX, "AAA"], FIRST, LAST, NOW)
    limited.dispose()
    out = e.value.args[0]
    assert out["stopped_at"] == "AAA" and out["read"]["names_read"] == 0 and list(out["read"]["plans"]) == ["AAA"]
