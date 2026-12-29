"""The net-call record's two reads and a whole run on real PostgreSQL (GRID_TEST_DB_URL; skips without it)."""
from __future__ import annotations

import json
import os
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine, text

from oracle.engine import OracleEngine
from scripts import net_call_record as n

NY = ZoneInfo("America/New_York")
DAYS = [date(2026, 12, 28), date(2026, 12, 29), date(2026, 12, 30)]


def at(day: date, hour: int, minute: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=NY).astimezone(UTC)


@pytest.fixture
def conn():
    url = os.environ.get("GRID_TEST_DB_URL")
    if not url:
        pytest.skip("GRID_TEST_DB_URL is required for the net-call record's PostgreSQL test")
    engine = create_engine(url)
    maker = object.__new__(OracleEngine)
    maker.engine = engine
    maker._ensure_tables()
    with engine.connect() as c:
        outer = c.begin()                                        # everything below is rolled back
        source = {name: c.execute(text(
            "INSERT INTO source_catalog (name, base_url, cost_tier, latency_class, pit_available, revision_behavior, trust_score, priority_rank)"
            " VALUES (:n, 'x', 'FREE', 'EOD', TRUE, 'NEVER', 'HIGH', 50) ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name RETURNING id"),
            {"n": name}).scalar() for name in ("TIINGO", "yfinance")}
        serial = 0
        for d in DAYS:
            for ticker, sides in (("SPY", ["CALL"] * 5 + ["PUT"]), ("QQQ", ["CALL", "PUT"])):
                late = ["PUT"] * 9                               # made a minute past the cutoff: never seen
                for i, side in enumerate(sides + late):
                    serial += 1
                    c.execute(text(
                        "INSERT INTO oracle_predictions (id, created_at, ticker, prediction_type, direction, target_price, entry_price, expiry,"
                        " confidence, model_name, flow_context, recording_policy, horizon_days)"
                        " VALUES (:i, :at, :t, 'x', :side, :target, 690, :expiry, 0.5, :m, '{}', 'oracle_forward_v2', 1)"),
                        {"i": f"ncr{serial}", "at": at(d, 9, 35) if i < len(sides) else at(d, 15, 31), "t": ticker, "side": side,
                         "target": 700 + i, "expiry": d + timedelta(days=1), "m": f"m{i}" if i < len(sides) else f"late{i}"})
                close = 600.0 + d.day
                for name, when, value in (("yfinance", at(d, 9, 32), 1.0), ("TIINGO", at(d, 20, 12), close), ("yfinance", at(d, 21), close)):
                    c.execute(text("INSERT INTO raw_series (series_id, source_id, obs_date, pull_timestamp, value, pull_status)"
                                   " VALUES (:s, :src, :d, :at, :v, 'SUCCESS')"),
                              {"s": f"YF:{ticker}:close", "src": source[name], "d": d, "at": when, "v": value})
        yield c
        outer.rollback()
    engine.dispose()


def test_a_whole_run_on_postgresql(conn, tmp_path, request):
    reg = json.loads((n.REPO / n.REGISTRATION).read_text())
    repo = tmp_path / "repo"
    for path in {*reg["pinned"], *(k.split("::")[0] for k in reg["pinned_code"])}:
        (repo / path).parent.mkdir(parents=True, exist_ok=True)
        (repo / path).write_bytes((n.REPO / path).read_bytes())
    reg.update(log_dir=str(tmp_path / "log"), judged_sessions=2)
    (repo / n.REGISTRATION).write_text(json.dumps(reg))
    now = [at(DAYS[0], 8)]
    old = os.umask(0o077)
    request.addfinalizer(lambda: os.umask(old))

    def run(day: date, hour: int, minute: int = 0) -> list[str]:
        now[0] = at(day, hour, minute)
        return n.run(tmp_path / "log", lambda d: n.read_forecasts(conn, d, reg), lambda t, a, b, k: n.read_closes(conn, t, a, b, k, reg),
                     "a" * 40, lambda: now[0], repo)["did"]

    n.start(tmp_path / "log", "a" * 40, lambda: now[0], "elsewhere", repo)
    assert run(DAYS[0], 15, 31) == ["call 2026-12-28"]
    assert run(DAYS[1], 15, 31) == ["call 2026-12-29"]
    assert run(DAYS[1], 20) == ["nothing due"]                   # only Yahoo's 09:32 price is in: not a close
    assert run(DAYS[1], 21, 30) == ["outcome 2026-12-28"]
    assert run(DAYS[2], 21, 30) == ["outcome 2026-12-29", "verdict"]
    records = [json.loads(x) for x in (tmp_path / "log/net_call_record_v1.jsonl").read_text().splitlines()]
    call, outcome = records[1]["calls"], next(r for r in records if r["kind"] == "outcome")
    assert (call["SPY"]["call"], call["SPY"]["votes_up"], call["SPY"]["votes_down"], call["SPY"]["stored_rows"]) == ("UP", 5, 1, 6)
    assert call["QQQ"]["call"] == "NONE"
    assert {d: c["price"] for d, c in outcome["closes"]["SPY"].items()} == {"2026-12-28": 628.0, "2026-12-29": 629.0}
