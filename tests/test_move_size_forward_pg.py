"""The move-size test's price read against real PostgreSQL: one row a day however many copies GRID holds, and the same prices as before.

GRID's Tiingo history holds about 50 equal pulls of most days. Reading them all is what stopped the pre-opening check on 2026-12-29.
Skipped without GRID_TEST_DB_URL or DB_URL (a disposable PostgreSQL)."""
from __future__ import annotations

import os
import random
import re
import uuid
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from scripts import move_size_forward as fwd

_DB_URL = os.environ.get("GRID_TEST_DB_URL") or os.environ.get("DB_URL")
pytestmark = [
    pytest.mark.skipif(not _DB_URL, reason="requires disposable PostgreSQL via GRID_TEST_DB_URL or DB_URL"),
    pytest.mark.xdist_group("postgres"),
]

FIRST, LAST = date(2026, 3, 2), date(2026, 4, 10)
NOW = datetime(2026, 4, 11, 1, 0, tzinfo=timezone.utc)
NAMES = ["AAA", "BRK-B", "CCC"]
TIINGO, YAHOO, CBOE = 524, 2, 5


@pytest.fixture()
def conn():
    name = "msf_" + uuid.uuid4().hex[:12]
    admin = create_engine(_DB_URL)
    with admin.begin() as c:
        c.execute(text(f'CREATE SCHEMA "{name}"'))
    engine = create_engine(_DB_URL, connect_args={"options": f"-csearch_path={name}"})
    ddl = (Path(__file__).resolve().parents[1] / "schema.sql").read_text(encoding="utf-8")
    try:
        with engine.begin() as c:
            c.execute(text("CREATE TABLE source_catalog (id INTEGER PRIMARY KEY, name TEXT UNIQUE)"))
            c.execute(text("INSERT INTO source_catalog VALUES (524, 'TIINGO'), (2, 'YFINANCE'), (5, 'CBOE')"))
            c.execute(text("CREATE TABLE raw_series (id BIGSERIAL PRIMARY KEY, series_id TEXT NOT NULL, source_id INTEGER NOT NULL, "
                           "obs_date DATE NOT NULL, pull_timestamp TIMESTAMPTZ NOT NULL, value DOUBLE PRECISION NOT NULL, pull_status TEXT NOT NULL)"))
            c.execute(text(re.search(r"CREATE UNIQUE INDEX IF NOT EXISTS uq_raw_series_composite\s+ON [^;]+;", ddl).group()))
            yield c
    finally:
        engine.dispose()
        with admin.begin() as c:
            c.execute(text(f'DROP SCHEMA "{name}" CASCADE'))
        admin.dispose()


def _add(conn, rows):
    conn.execute(text("INSERT INTO raw_series (series_id, source_id, obs_date, pull_timestamp, value, pull_status) VALUES (:s, :o, :d, :p, :v, :k) "
                      "ON CONFLICT DO NOTHING"), [dict(zip("sodpvk", r)) for r in rows])


def _everything(conn):
    """What the check read before: every accepted pull."""
    ids = [f"YF:{n}:{f}" for n in NAMES for f in (*fwd.FIELDS, "adj_close", "split_factor")]
    got = conn.execute(text(fwd.EVERY_SQL), {"ids": ids, "src": TIINGO, "first": FIRST, "last": LAST}).fetchall()
    return [(s, d.isoformat(), float(v), p) for s, d, v, p in got]


def _read(conn):
    return fwd.read_rows(conn, NAMES, FIRST.isoformat(), LAST.isoformat(), NOW)


def test_fifty_copies_of_a_day_come_back_as_one_row(conn):
    pulled = datetime(2026, 4, 10, 21, 0, tzinfo=timezone.utc)
    _add(conn, [(f"YF:AAA:{f}", TIINGO, FIRST + timedelta(days=d), pulled + timedelta(minutes=m), 10.0, "SUCCESS")
                for f in fwd.FIELDS for d in range(5) for m in range(50)])
    got = _read(conn)
    assert len(got) == 4 * 5 and {p for *_, p in got} == {pulled + timedelta(minutes=49)}


def test_the_short_read_keeps_what_reading_everything_kept(conn):
    rng, rows = random.Random(1134), []
    for n in NAMES:
        for f in (*fwd.FIELDS, "adj_close", "split_factor"):
            for d in range((LAST - FIRST).days + 1):
                day = FIRST + timedelta(days=d)
                for _ in range(rng.randrange(6)):              # before the close, after it, and after the check began; some of them no price
                    at = datetime(day.year, day.month, day.day, tzinfo=timezone.utc) + timedelta(hours=rng.choice([9, 15, 19, 21, 30, 700, 1100]), seconds=rng.randrange(999))
                    rows.append((f"YF:{n}:{f}", rng.choice([TIINGO] * 5 + [YAHOO]), day, at, rng.choice([rng.uniform(1, 99)] * 6 + [float("nan"), float("inf"), float("-inf")]),
                                 rng.choice(["SUCCESS"] * 5 + ["FAILED", "QUARANTINED"])))
    _add(conn, rows)
    before, now = _everything(conn), _read(conn)
    want = fwd.by_day(before, NOW)
    assert dict(fwd.by_day(now, NOW)) == dict(want) and sum(map(len, want.values())) > 150
    assert max(Counter((s, d) for s, d, *_ in now).values()) == 1 < max(Counter((s, d) for s, d, *_ in before).values())
    # the made-up rows do hold the cases that a plain "newest row" would get wrong
    newest: dict = {}
    for s, d, v, p in before:
        if (s, d) not in newest or p > newest[s, d][3]:
            newest[s, d] = (s, d, v, p)
    assert dict(fwd.by_day(list(newest.values()), NOW)) != dict(want)


def test_vix_keeps_every_pull_because_the_check_asks_for_the_first(conn):
    at = [datetime(2026, 4, 1, h, 0, tzinfo=timezone.utc) for h in (21, 23)]
    _add(conn, [("CBOE:VIX", CBOE, date(2026, 4, 1), p, 17.0, "SUCCESS") for p in at])
    assert sorted(p for s, _, _, p in _read(conn) if s == "CBOE:VIX") == at
