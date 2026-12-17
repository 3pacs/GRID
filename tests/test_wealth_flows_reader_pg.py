"""PostgreSQL contract for how agents read wealth_flows, and for its writers.

intelligence.wealth_tracker.read_flows / flow_trends are the agent read path
(MCP briefing, actor dossier, /api/v1/mcp/wealth-flows). They must count
distinct flows only, never a flow dated after ``today``, name both ends from
actor ids, and give each flow a kind and side. The writers
(scripts/enrich_connections.py::_upsert_flow and
intelligence/actors/trial_bridge.py::_record_trial_wealth_flows) must write
each flow once, however often they run.

The test creates and drops its own schema in the disposable database named by
GRID_TEST_DB_URL; it skips without one, and fails instead when
REQUIRE_WEALTH_FLOWS_PG=1 (CI).
"""

from __future__ import annotations

import json
import os
import uuid
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url

pytestmark = pytest.mark.xdist_group("postgres")

_TEST_DB_URL = os.environ.get("GRID_TEST_DB_URL")
_REQUIRED = os.environ.get("REQUIRE_WEALTH_FLOWS_PG") == "1"

if not _TEST_DB_URL and not _REQUIRED:
    pytestmark = [pytestmark, pytest.mark.skip(reason="requires GRID_TEST_DB_URL (a disposable database)")]

TODAY = date(2026, 12, 11)

ACTORS = [
    ("us_government", "US Federal Government"),
    ("ins_jane_doe", "Jane Doe"),
    ("ins_john_roe", "John Roe"),
    ("pol_sam_hill", "Sam Hill"),
    ("corp_LMT", "LOCKHEED MARTIN CORP"),
    ("corp_ACME", "ACME Inc"),
    ("corp_BETA", "Beta Corp"),
]


@pytest.fixture
def engine():
    if not _TEST_DB_URL:
        pytest.fail("REQUIRE_WEALTH_FLOWS_PG=1 but GRID_TEST_DB_URL is not set")
    parsed = make_url(_TEST_DB_URL)
    if parsed.host not in {"localhost", "127.0.0.1"} or "test" not in (parsed.database or ""):
        pytest.fail("wealth-flows contract needs a local disposable test database")
    schema = f"wealth_flows_{uuid.uuid4().hex[:12]}"
    admin = create_engine(_TEST_DB_URL)
    with admin.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    eng = create_engine(_TEST_DB_URL, connect_args={"options": f"-csearch_path={schema}"})
    with eng.begin() as conn:
        # As in schema.sql (and griddb): no unique key on wealth_flows.
        conn.execute(text("CREATE TABLE actors (id TEXT PRIMARY KEY, name TEXT NOT NULL)"))
        conn.execute(text("""
            CREATE TABLE wealth_flows (
                id SERIAL PRIMARY KEY,
                from_actor TEXT REFERENCES actors(id),
                to_entity TEXT NOT NULL,
                amount_estimate NUMERIC,
                confidence TEXT DEFAULT 'inferred',
                evidence JSONB DEFAULT '[]',
                flow_date DATE,
                implication TEXT,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """))
        conn.execute(text("""
            CREATE TABLE trial_cache (
                nct_id TEXT PRIMARY KEY,
                raw_json JSONB NOT NULL,
                parsed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                expires_at TIMESTAMPTZ NOT NULL DEFAULT NOW() + INTERVAL '24 hours'
            )
        """))
        for actor_id, name in ACTORS:
            conn.execute(text("INSERT INTO actors VALUES (:i, :n)"), {"i": actor_id, "n": name})
    try:
        yield eng
    finally:
        eng.dispose()
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()


def _flow(conn, frm, to, amount, day, implication, copies=1, confidence="derived"):
    for _ in range(copies):
        conn.execute(
            text(
                "INSERT INTO wealth_flows (from_actor, to_entity, amount_estimate, confidence, "
                "flow_date, implication) VALUES (:f, :t, :a, :c, :d, :i)"
            ),
            {"f": frm, "t": to, "a": amount, "c": confidence, "d": day, "i": implication},
        )


def _days_ago(n: int) -> date:
    return TODAY - timedelta(days=n)


@pytest.fixture
def seeded(engine):
    with engine.begin() as conn:
        # Current 7-day window: TODAY-6 .. TODAY.
        _flow(conn, "us_government", "corp_LMT", Decimal("15578682243.1"), _days_ago(5),
              "Gov contract $15,578,682,243 to LMT", copies=5, confidence="confirmed")
        _flow(conn, "ins_jane_doe", "corp_ACME", 1000, _days_ago(1),
              "Insider sold $1,000 of ACME", copies=3)
        _flow(conn, "ins_jane_doe", "corp_ACME", 2000, _days_ago(2),
              "Insider sold $2,000 of ACME")
        _flow(conn, "ins_john_roe", "corp_BETA", 500, _days_ago(3),
              "Insider bought $500 of BETA", copies=2)
        _flow(conn, "pol_sam_hill", "corp_ACME", Decimal("8000.5"), _days_ago(4),
              "Congress member sold $8,000 of ACME", copies=4)
        # Previous window: TODAY-13 .. TODAY-7.
        _flow(conn, "ins_jane_doe", "corp_ACME", 4000, _days_ago(9),
              "Insider sold $4,000 of ACME", copies=6)
        # Older than both windows.
        _flow(conn, "ins_jane_doe", "corp_BETA", 9000, _days_ago(40),
              "Insider sold $9,000 of BETA")
        # Dated after TODAY: a gov-contract quarter date.
        _flow(conn, "us_government", "corp_ACME", Decimal("13833474143.72"), date(2026, 12, 31),
              "Gov contract $13,833,474,144 to ACME", copies=5, confidence="confirmed")
        # Undated (clinical trials).
        _flow(conn, "ins_john_roe", "trial_NCT1", 500000, None,
              "Clinical trial capital deployment — X investing ~$0.5M", copies=3)
    return engine


# ── read_flows ───────────────────────────────────────────────────────────


def test_read_flows_collapses_copies_and_leaves_out_future_flows(seeded):
    from intelligence.wealth_tracker import read_flows

    with seeded.connect() as conn:
        out = read_flows(conn, days=7, limit=10, today=TODAY)

    assert out["as_of"] == "2026-12-11" and out["start"] == "2026-12-05"
    assert out["distinct_flows"] == 5
    assert out["count"] == 5
    assert out["rows_read"] == 5 + 3 + 1 + 2 + 4
    assert out["future_dated_flows"] == 1
    top = out["flows"][0]
    assert top == {
        "date": _days_ago(5).isoformat(),
        "kind": "gov_contract",
        "side": None,
        "from": "us_government",
        "from_name": "US Federal Government",
        "to": "corp_LMT",
        "to_name": "LOCKHEED MARTIN CORP",
        "amount_usd": 15578682243.1,
        "volume": None,
        "confidence": "confirmed",
        "implication": "Gov contract $15,578,682,243 to LMT",
    }
    assert [f["amount_usd"] for f in out["flows"]] == [15578682243.1, 8000.5, 2000, 1000, 500]
    assert all(f["date"] <= "2026-12-11" for f in out["flows"])


def test_read_flows_kinds_and_sides(seeded):
    from intelligence.wealth_tracker import read_flows

    with seeded.connect() as conn:
        out = read_flows(conn, days=7, limit=10, today=TODAY)

    kinds = {(f["to"], f["amount_usd"]): (f["kind"], f["side"]) for f in out["flows"]}
    assert kinds[("corp_ACME", 1000)] == ("insider", "sell")
    assert kinds[("corp_BETA", 500)] == ("insider", "buy")
    assert kinds[("corp_ACME", 8000.5)] == ("congress", "sell")
    assert kinds[("corp_LMT", 15578682243.1)] == ("gov_contract", None)


def test_read_flows_recent_order_limit_and_no_lower_bound(seeded):
    from intelligence.wealth_tracker import read_flows

    with seeded.connect() as conn:
        recent = read_flows(conn, days=None, limit=3, order="recent", today=TODAY)

    assert recent["start"] is None
    assert [f["date"] for f in recent["flows"]] == [
        _days_ago(1).isoformat(), _days_ago(2).isoformat(), _days_ago(3).isoformat()
    ]
    # Every dated past flow, once each; the undated trial flow is never in a window.
    assert recent["distinct_flows"] == 7
    assert recent["future_dated_flows"] == 1


def test_read_flows_for_an_actor_matches_either_end(seeded):
    from intelligence.wealth_tracker import read_flows, resolve_actor_ids

    with seeded.connect() as conn:
        by_name = resolve_actor_ids(conn, "acme inc")
        by_id = resolve_actor_ids(conn, "corp_ACME")
        nobody = resolve_actor_ids(conn, "Nobody")
        out = read_flows(conn, days=30, actor_ids=by_name, limit=10, order="recent", today=TODAY)
        none = read_flows(conn, days=30, actor_ids=nobody, today=TODAY)

    assert by_name == by_id == ["corp_ACME"]
    assert nobody == []
    assert {f["to"] for f in out["flows"]} == {"corp_ACME"}
    assert out["distinct_flows"] == 4
    assert out["future_dated_flows"] == 1
    assert none["flows"] == [] and none["distinct_flows"] == 0


def test_read_flows_rejects_an_unknown_order(seeded):
    from intelligence.wealth_tracker import read_flows

    with seeded.connect() as conn, pytest.raises(ValueError):
        read_flows(conn, order="biggest", today=TODAY)


# ── flow_trends ──────────────────────────────────────────────────────────


def _trend(out, kind, side):
    [entry] = [t for t in out["trends"] if t["kind"] == kind and t["side"] == side]
    return entry


def test_flow_trends_compares_distinct_flows_window_over_window(seeded):
    from intelligence.wealth_tracker import flow_trends

    with seeded.connect() as conn:
        out = flow_trends(conn, days=7, top=2, today=TODAY)

    assert out["current"] == {"start": "2026-12-05", "end": "2026-12-11"}
    assert out["previous"] == {"start": "2026-11-28", "end": "2026-12-04"}
    assert "insider" in out["kinds"]

    sells = _trend(out, "insider", "sell")
    assert sells["current"] == {"flows": 2, "amount_usd": 3000.0, "volume": None, "senders": 1, "receivers": 1}
    assert sells["previous"] == {"flows": 1, "amount_usd": 4000.0, "volume": None, "senders": 1, "receivers": 1}
    assert sells["change_pct"] == {"flows": 100.0, "amount_usd": -25.0, "volume": None}
    assert sells["top_receivers"] == [
        {"id": "corp_ACME", "name": "ACME Inc", "flows": 2, "amount_usd": 3000.0, "volume": None}
    ]
    assert sells["last_flow_date"] == _days_ago(1).isoformat()
    assert sum(w["flows"] for w in sells["weekly"]) == 2

    gov = _trend(out, "gov_contract", None)
    assert gov["current"]["flows"] == 1
    assert gov["current"]["amount_usd"] == 15578682243.1
    assert gov["previous"]["flows"] == 0
    assert gov["change_pct"] == {"flows": None, "amount_usd": None, "volume": None}
    assert gov["future_dated_flows"] == 1
    assert gov["last_flow_date"] == _days_ago(5).isoformat()

    # Largest current amount first.
    assert out["trends"][0]["kind"] == "gov_contract"


def test_flow_trends_reports_a_kind_with_no_current_flows(seeded):
    from intelligence.wealth_tracker import flow_trends

    with seeded.connect() as conn:
        out = flow_trends(conn, days=3, today=TODAY)

    # Gov contract last arrived 5 days ago: listed with zero current flows and
    # its last date, so a reader can tell "quiet" from "missing".
    gov = _trend(out, "gov_contract", None)
    assert gov["current"]["flows"] == 0
    assert gov["last_flow_date"] == _days_ago(5).isoformat()


def test_flow_trends_for_no_actor_ids_is_empty(seeded):
    from intelligence.wealth_tracker import flow_trends

    with seeded.connect() as conn:
        out = flow_trends(conn, days=7, actor_ids=[], today=TODAY)
    assert out["trends"] == []


# ── dark pool: volume, never dollars (Codex review of c09b3ff7) ─────────


@pytest.fixture
def dark(engine):
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO actors VALUES ('dark_pool_anonymous', 'Dark pool (anonymous)')"))
        _flow(conn, "dark_pool_anonymous", "SPY", 5_000_000, _days_ago(1),
              "Dark pool BLOCK signal in SPY", copies=2)
        _flow(conn, "dark_pool_anonymous", "QQQ", 3_000_000, _days_ago(9),
              "Dark pool BLOCK signal in QQQ")
        _flow(conn, "ins_jane_doe", "corp_ACME", 1_000_000, _days_ago(2),
              "Insider sold $1,000,000 of ACME")
    return engine


def test_dark_pool_volume_is_never_ranked_as_dollars(dark):
    from intelligence.wealth_tracker import read_flows

    with dark.connect() as conn:
        by_amount = read_flows(conn, days=7, limit=1, today=TODAY)
        recent = read_flows(conn, days=7, limit=10, order="recent", today=TODAY)
        only_dark = read_flows(conn, days=7, actor_ids=["dark_pool_anonymous"], limit=5, today=TODAY)

    # A 5M volume print does not outrank a $1M insider trade in the dollar list.
    assert [(f["kind"], f["amount_usd"]) for f in by_amount["flows"]] == [("insider", 1_000_000.0)]
    assert by_amount["distinct_flows"] == 2 and by_amount["volume_flows"] == 1
    assert by_amount["rows_read"] == 3
    # Recent order keeps it, with null dollars and its volume.
    [dp] = [f for f in recent["flows"] if f["kind"] == "dark_pool"]
    assert dp["amount_usd"] is None and dp["volume"] == 5_000_000.0
    assert dp["date"] == _days_ago(1).isoformat() and recent["flows"][0] is dp
    [ins] = [f for f in recent["flows"] if f["kind"] == "insider"]
    assert ins["volume"] is None
    # Dollar order with only volume flows picks none but still counts them.
    assert only_dark["flows"] == [] and only_dark["distinct_flows"] == 1 and only_dark["volume_flows"] == 1


def test_dark_pool_trend_sums_volume_not_money(dark):
    from intelligence.wealth_tracker import flow_trends

    with dark.connect() as conn:
        out = flow_trends(conn, days=7, top=3, today=TODAY)

    dp = _trend(out, "dark_pool", None)
    assert dp["current"] == {"flows": 1, "amount_usd": None, "volume": 5_000_000.0, "senders": 1, "receivers": 1}
    assert dp["previous"] == {"flows": 1, "amount_usd": None, "volume": 3_000_000.0, "senders": 1, "receivers": 1}
    assert dp["change_pct"] == {"flows": 0.0, "amount_usd": None, "volume": 66.7}
    assert dp["top_receivers"] == [{"id": "SPY", "name": None, "flows": 1, "amount_usd": None, "volume": 5_000_000.0}]
    assert all(w["amount_usd"] is None and w["volume"] for w in dp["weekly"])
    ins = _trend(out, "insider", "sell")
    assert ins["current"]["amount_usd"] == 1_000_000.0 and ins["current"]["volume"] is None
    # Volume kinds rank after every dollar kind, however large.
    assert out["trends"][-1]["kind"] == "dark_pool"
    assert "dark_pool" in out["note"] and "dollar rankings" in out["kinds"]["dark_pool"]


# ── actor lookup: id in any case, unregistered ends, display name (Codex) ──


def test_resolve_actor_ids_matches_ids_in_any_case_and_unregistered_ends(seeded):
    from intelligence.wealth_tracker import resolve_actor_ids

    with seeded.begin() as conn:
        # A flow end with no actors row (as 3,692 to_entity values on griddb),
        # and a second stored spelling of a registered id (griddb has both
        # corp_LMT and corp_lmt).
        _flow(conn, "ins_jane_doe", "corp_ZETA", 700, _days_ago(1), "Insider sold $700 of ZETA")
        _flow(conn, "ins_jane_doe", "corp_lmt", 600, _days_ago(2), "Insider sold $600 of LMT")
    with seeded.connect() as conn:
        assert resolve_actor_ids(conn, "CORP_ACME") == ["corp_ACME"]          # id, other case
        assert resolve_actor_ids(conn, "corp_zeta") == ["corp_ZETA"]          # stored end, no actors row
        assert resolve_actor_ids(conn, "acme inc") == ["corp_ACME"]           # display name
        assert resolve_actor_ids(conn, "Lockheed Martin Corp") == ["corp_LMT"]
        assert resolve_actor_ids(conn, "CORP_LMT") == ["corp_LMT", "corp_lmt"]  # every stored spelling
        assert resolve_actor_ids(conn, "US_GOVERNMENT") == ["us_government"]  # a sender, by id
        assert resolve_actor_ids(conn, "Nobody") == []


@pytest.fixture
def rest(engine, monkeypatch):
    """The REST endpoint on the disposable schema, flows dated from the real today."""
    from api.routers import mcp_export

    today = date.today()
    with engine.begin() as conn:
        _flow(conn, "ins_jane_doe", "corp_ACME", 1000, today - timedelta(days=1), "Insider sold $1,000 of ACME", copies=2)
        _flow(conn, "ins_jane_doe", "corp_ZETA", 700, today - timedelta(days=2), "Insider sold $700 of ZETA")
        _flow(conn, "ins_john_roe", "corp_BETA", 500, today - timedelta(days=3), "Insider bought $500 of BETA")
        conn.execute(text("INSERT INTO actors VALUES ('dark_pool_anonymous', 'Dark pool (anonymous)')"))
        _flow(conn, "dark_pool_anonymous", "SPY", 5_000_000, today - timedelta(days=1), "Dark pool BLOCK signal in SPY")
    monkeypatch.setattr(mcp_export, "get_db_engine", lambda: engine)

    def call(actor=""):
        return mcp_export.mcp_wealth_flows(actor=actor, lookback_days=30, limit=20, _token="test")
    return call


def test_rest_wealth_flows_respects_each_actor_filter(rest):
    def ends(out):
        return {(f["from"], f["to"]) for f in out["flows"]}

    def trend_receivers(out):
        return {r["id"] for t in out["trend"]["trends"] for r in t["top_receivers"]}

    upper = rest("CORP_ACME")
    assert upper["actor_ids"] == ["corp_ACME"]
    assert ends(upper) == {("ins_jane_doe", "corp_ACME")} and upper["rows_read"] == 2
    assert trend_receivers(upper) == {"corp_ACME"}

    unregistered = rest("corp_zeta")
    assert unregistered["actor_ids"] == ["corp_ZETA"]
    assert ends(unregistered) == {("ins_jane_doe", "corp_ZETA")}
    assert trend_receivers(unregistered) == {"corp_ZETA"}

    by_name = rest("Jane Doe")
    assert by_name["actor_ids"] == ["ins_jane_doe"]
    assert ends(by_name) == {("ins_jane_doe", "corp_ACME"), ("ins_jane_doe", "corp_ZETA")}
    assert trend_receivers(by_name) == {"corp_ACME", "corp_ZETA"}

    nobody = rest("Nobody")
    assert nobody["actor_ids"] == [] and nobody["flows"] == [] and nobody["distinct_flows"] == 0
    assert nobody["trend"]["trends"] == []

    # No actor: dollar order leaves the dark-pool flow out and says so.
    everyone = rest()
    assert everyone["actor_ids"] is None
    assert [f["kind"] for f in everyone["flows"]] == ["insider", "insider", "insider"]
    assert everyone["distinct_flows"] == 4 and everyone["volume_flows"] == 1


# ── writers ──────────────────────────────────────────────────────────────


def _count(engine, where="TRUE"):
    with engine.connect() as conn:
        return conn.execute(text(f"SELECT count(*) FROM wealth_flows WHERE {where}")).scalar()  # nosec B608


@pytest.fixture
def enrich(monkeypatch):
    import scripts.enrich_connections as ec

    monkeypatch.setattr(ec, "_existing_flows", None)
    return ec


def test_upsert_flow_writes_each_flow_once_across_sequential_runs(engine, enrich):
    day = date.today() - timedelta(days=3)
    flows = [
        ("us_government", "corp_LMT", 15578682243.1, day, "Gov contract $15,578,682,243 to LMT"),
        ("pol_sam_hill", "corp_ACME", 8000.5, datetime.combine(day, datetime.min.time()),
         "Congress member sold $8,000 of ACME"),
        ("ins_jane_doe", "corp_ACME", 1e16, day, "Insider sold $1e16 of ACME"),
        ("ins_jane_doe", "corp_ACME", 1000.0, None, "Insider sold $1,000 of ACME"),
    ]
    for _run in range(2):
        enrich._existing_flows = None  # a new run reads the stored keys again
        with engine.begin() as conn:
            written = [enrich._upsert_flow(conn, f, t, a, "derived", d, i) for f, t, a, d, i in flows]
            # The same flow again in the same run.
            again = [enrich._upsert_flow(conn, f, t, a, "derived", d, i) for f, t, a, d, i in flows]
        assert written == ([True] * 4 if _run == 0 else [False] * 4)
        assert again == [False] * 4
    assert _count(engine) == 4


def test_upsert_flow_skips_a_flow_dated_after_today(engine, enrich):
    with engine.begin() as conn:
        assert enrich._upsert_flow(
            conn, "us_government", "corp_ACME", 5.0, "confirmed",
            date.today() + timedelta(days=1), "Gov contract $5 to ACME",
        ) is False
        assert enrich._upsert_flow(
            conn, "us_government", "corp_ACME", 5.0, "confirmed",
            date.today(), "Gov contract $5 to ACME",
        ) is True
    assert _count(engine) == 1


def test_upsert_flow_sees_flows_another_writer_stored(engine, enrich):
    day = date.today() - timedelta(days=1)
    with engine.begin() as conn:
        _flow(conn, "pol_sam_hill", "corp_ACME", Decimal("8000.5"), day,
              "Congress member sold $8,000 of ACME", copies=3)
    with engine.begin() as conn:
        assert enrich._upsert_flow(
            conn, "pol_sam_hill", "corp_ACME", 8000.5, "derived", day,
            "Congress member sold $8,000 of ACME",
        ) is False
        # A different amount is a different flow.
        assert enrich._upsert_flow(
            conn, "pol_sam_hill", "corp_ACME", 8000.25, "derived", day,
            "Congress member sold $8,000 of ACME",
        ) is True
    assert _count(engine) == 4


def test_trial_flows_are_written_once_per_trial_across_sequential_runs(engine):
    import psycopg2
    import psycopg2.extras

    from intelligence.actors.trial_bridge import (
        _record_trial_wealth_flows,
        _sponsor_actor_id,
    )

    def trial(nct, sponsor, enrollment, cls="INDUSTRY"):
        return {"protocolSection": {
            "sponsorCollaboratorsModule": {"leadSponsor": {"name": sponsor, "class": cls}},
            "designModule": {"enrollmentInfo": {"count": enrollment}},
        }}

    with engine.begin() as conn:
        for name in ("AstraZeneca", "Pfizer"):
            conn.execute(text("INSERT INTO actors VALUES (:i, :n)"),
                         {"i": _sponsor_actor_id(name), "n": name})
        for nct, raw in {
            "NCT1": trial("NCT1", "AstraZeneca", 120),
            "NCT2": trial("NCT2", "Pfizer", 40),
            "NCT3": trial("NCT3", "Pfizer", 5),  # too small: skipped
            "NCT4": trial("NCT4", "A University", 300, cls="OTHER"),  # not industry
        }.items():
            conn.execute(text("INSERT INTO trial_cache (nct_id, raw_json) VALUES (:n, CAST(:r AS jsonb))"),
                         {"n": nct, "r": json.dumps(raw)})
        schema = conn.execute(text("SELECT current_schema()")).scalar()

    pg = psycopg2.connect(_TEST_DB_URL, options=f"-csearch_path={schema}")
    try:
        counts = []
        for _run in range(3):
            cur = pg.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
            counts.append(_record_trial_wealth_flows(pg, cur))
            cur.close()
    finally:
        pg.close()

    assert counts == [2, 0, 0]
    assert _count(engine) == 2
    assert _count(engine, "to_entity = 'trial_NCT1' AND amount_estimate = 6000000") == 1


# ── scripts/dedupe_wealth_flows.py: stored copies out, unique key in ──────


def _dedupe():
    import scripts.dedupe_wealth_flows as dd

    return dd


@pytest.fixture
def copies(engine):
    day = date(2026, 12, 1)
    with engine.begin() as conn:
        _flow(conn, "us_government", "corp_LMT", Decimal("15578682243.1"), day,
              "Gov contract $15,578,682,243 to LMT", copies=5, confidence="confirmed")
        _flow(conn, "ins_jane_doe", "corp_ACME", 1000, day, "Insider sold $1,000 of ACME")
        # Repeated NULLs are one key: NULL date (trial flows), NULL amount.
        _flow(conn, "ins_john_roe", "trial_NCT1", 500000, None,
              "Clinical trial capital deployment — X investing ~$0.5M", copies=3, confidence="estimated")
        _flow(conn, "pol_sam_hill", "corp_ACME", None, day, "Congress member sold ? of ACME", copies=2)
        # Same key but another amount / date: distinct flows, kept.
        _flow(conn, "ins_jane_doe", "corp_ACME", 1001, day, "Insider sold $1,000 of ACME")
        _flow(conn, "ins_jane_doe", "corp_ACME", 1000, date(2026, 12, 2), "Insider sold $1,000 of ACME")
    return engine


def _ids(engine, table="wealth_flows"):
    with engine.connect() as conn:
        return sorted(r[0] for r in conn.execute(text(f"SELECT id FROM {table}")))  # nosec B608


def _exists(engine, name):
    with engine.connect() as conn:
        return conn.execute(text("SELECT to_regclass(:n) IS NOT NULL"), {"n": name}).scalar()


def test_dedupe_survey_then_apply_keeps_the_lowest_id_of_each_flow(copies):
    dd = _dedupe()
    with copies.connect() as conn:
        before = dd.survey(conn)
    assert before == {"rows": 13, "distinct_flows": 6, "duplicates": 7,
                      "conflicting_keys": 0, "index": "absent"}
    all_ids = _ids(copies)

    # The count under the lock must be the dry run's: anything else changes nothing.
    with pytest.raises(dd.Refused, match="expected 6 duplicates, found 7"), copies.begin() as conn:
        dd.apply(conn, expect_duplicates=6, backup_table="wealth_flows_dupes_test")
    assert _ids(copies) == all_ids and not _exists(copies, "wealth_flows_dupes_test")

    with copies.begin() as conn:
        out = dd.apply(conn, expect_duplicates=7, backup_table="wealth_flows_dupes_test")
    assert out["action"] == "applied" and out["deleted"] == 7
    assert out["backup_table"] == f"{_schema(copies)}.wealth_flows_dupes_test" and out["backup_rows"] == 7
    assert out["backup_digest"] == _sql_digest(copies, out["backup_table"])
    assert out["after"] == {"rows": 6, "distinct_flows": 6, "duplicates": 0,
                            "conflicting_keys": 0, "index": "valid"}
    kept, backed_up = _ids(copies), _ids(copies, "wealth_flows_dupes_test")
    assert sorted(kept + backed_up) == all_ids                   # nothing lost: every row kept or backed up
    with copies.connect() as conn:
        lowest = sorted(r[0] for r in conn.execute(text(
            "SELECT min(id) FROM (SELECT id, from_actor, to_entity, amount_estimate, flow_date, implication "
            "FROM wealth_flows UNION ALL SELECT id, from_actor, to_entity, amount_estimate, flow_date, implication "
            "FROM wealth_flows_dupes_test) a "
            "GROUP BY from_actor, to_entity, amount_estimate, flow_date, implication")))
    assert kept == lowest

    # A second run finds nothing to do, and VACUUM runs outside a transaction.
    with copies.begin() as conn:
        assert dd.apply(conn, expect_duplicates=0, backup_table="wealth_flows_dupes_other")["action"] == "nothing_to_do"
    assert not _exists(copies, "wealth_flows_dupes_other")
    dd.vacuum(copies)


def test_dedupe_keeps_a_null_apart_from_a_literal_sentinel(engine):
    # Codex 2026-12-11: NULL and a literal equal to the index's sentinel are
    # different reader keys. Same other columns and metadata: both are kept,
    # and the unique index accepts both; repeated NULLs are still one flow.
    dd = _dedupe()
    day = date(2026, 12, 1)
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO actors VALUES ('', 'blank id')"))
        for frm, to, amount, d, imp in (
            (None, "corp_ACME", 5, day, "x"), ("", "corp_ACME", 5, day, "x"),            # from_actor
            ("ins_jane_doe", "corp_ACME", None, day, "x"), ("ins_jane_doe", "corp_ACME", 0, day, "x"),  # amount
            ("ins_jane_doe", "corp_BETA", 5, None, "x"),                                     # flow_date
            ("ins_jane_doe", "corp_BETA", 5, date.min, "x"),
            ("ins_jane_doe", "corp_LMT", 5, day, None), ("ins_jane_doe", "corp_LMT", 5, day, ""),  # implication
        ):
            _flow(conn, frm, to, amount, d, imp)
        conn.execute(text("UPDATE wealth_flows SET flow_date = '-infinity' WHERE flow_date = :d"), {"d": date.min})
        _flow(conn, None, "corp_ACME", 5, day, "x", copies=2)                               # a real repeat of a NULL key
    with engine.connect() as conn:
        assert dd.survey(conn)["duplicates"] == 2 and dd.survey(conn)["distinct_flows"] == 8
    with engine.begin() as conn:
        out = dd.apply(conn, expect_duplicates=2, backup_table="wealth_flows_dupes_test")
    assert out["after"]["rows"] == 8 and out["after"]["index"] == "valid"
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM wealth_flows WHERE from_actor IS NULL")).scalar() == 1
        assert conn.execute(text("SELECT count(*) FROM wealth_flows WHERE from_actor = ''")).scalar() == 1
        assert conn.execute(text("SELECT count(*) FROM wealth_flows WHERE implication IS NULL")).scalar() == 1
        assert conn.execute(text("SELECT count(*) FROM wealth_flows WHERE implication = ''")).scalar() == 1
        assert conn.execute(text("SELECT count(*) FROM wealth_flows WHERE flow_date = '-infinity'")).scalar() == 1


def test_dedupe_refuses_before_any_change(engine):
    dd = _dedupe()
    day = date(2026, 12, 1)
    with engine.begin() as conn:
        _flow(conn, "ins_jane_doe", "corp_ACME", 1000, day, "Insider sold $1,000 of ACME", confidence="derived")
        _flow(conn, "ins_jane_doe", "corp_ACME", 1000, day, "Insider sold $1,000 of ACME", confidence="confirmed")
    ids = _ids(engine)

    def refused(match, backup="wealth_flows_dupes_test"):
        with pytest.raises(dd.Refused, match=match), engine.begin() as conn:
            dd.apply(conn, expect_duplicates=1, backup_table=backup)
        assert _ids(engine) == ids

    refused("1 flows have copies that differ")
    with engine.begin() as conn:   # NULL evidence against '[]' differs too
        conn.execute(text("UPDATE wealth_flows SET confidence = 'derived'"))
        conn.execute(text("UPDATE wealth_flows SET evidence = NULL WHERE id = (SELECT min(id) FROM wealth_flows)"))
    refused("differ")
    with engine.begin() as conn:
        conn.execute(text("UPDATE wealth_flows SET evidence = '[]'"))
    # An object already named like the index but not the expected one.
    for ddl, why in (
        ("CREATE INDEX uq_wealth_flows_natural_key ON wealth_flows (to_entity)", "not a valid, ready, whole-table unique"),
        ("CREATE UNIQUE INDEX uq_wealth_flows_natural_key ON wealth_flows (id, to_entity)", "wrong number of key columns"),
        (("CREATE UNIQUE INDEX uq_wealth_flows_natural_key ON wealth_flows (id, (from_actor IS NULL), "
          "COALESCE(from_actor, ''::text), to_entity, (amount_estimate IS NULL), COALESCE(amount_estimate, 0::numeric), "
          "(flow_date IS NULL), COALESCE(flow_date, '-infinity'::date), (implication IS NULL))"), "key expressions differ"),
        ("CREATE TABLE uq_wealth_flows_natural_key (x int)", "not an index on wealth_flows"),
    ):
        with engine.begin() as conn:
            conn.execute(text(ddl))
        refused(why)
        assert not _exists(engine, "wealth_flows_dupes_test")      # refused before the backup
        with engine.begin() as conn:
            kind = conn.execute(text("SELECT relkind FROM pg_class WHERE relname = 'uq_wealth_flows_natural_key'")).scalar()
            conn.execute(text(f"DROP {'INDEX' if kind == 'i' else 'TABLE'} uq_wealth_flows_natural_key"))
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE wealth_flows_dupes_test (id int)"))
    refused("already exists")
    refused("backup table name", backup="wealth_flows; DROP TABLE actors")
    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE wealth_flows ALTER COLUMN to_entity DROP NOT NULL"))
    refused("to_entity is not NOT NULL", backup="wealth_flows_dupes_other")
    with pytest.raises(SystemExit):
        dd._parse_args(["--apply"])                                # --apply needs --expect-duplicates


def test_after_the_index_a_colliding_writer_fails_instead_of_duplicating(copies, enrich):
    # Until the writers move to an explicit ON CONFLICT on this index (a
    # follow-up with the migration that records it), a copy an overlapping run
    # wrote makes the second insert fail; it is never stored twice.
    from sqlalchemy.exc import IntegrityError

    dd = _dedupe()
    with copies.begin() as conn:
        dd.apply(conn, expect_duplicates=7, backup_table="wealth_flows_dupes_test")
    enrich._existing_flows = set()        # an overlapping run: its key cache predates the other run's insert
    with pytest.raises(IntegrityError, match="uq_wealth_flows_natural_key"), copies.begin() as conn:
        enrich._upsert_flow(conn, "ins_jane_doe", "corp_ACME", 1000.0, "derived",
                            date(2026, 12, 1), "Insider sold $1,000 of ACME")
    with pytest.raises(IntegrityError), copies.begin() as conn:   # a NULL-date key collides too
        _flow(conn, "ins_john_roe", "trial_NCT1", 500000, None,
              "Clinical trial capital deployment — X investing ~$0.5M", confidence="estimated")
    enrich._existing_flows = None         # a sequential run skips it as before
    with copies.begin() as conn:
        assert enrich._upsert_flow(conn, "ins_jane_doe", "corp_ACME", 1000.0, "derived",
                                   date(2026, 12, 1), "Insider sold $1,000 of ACME") is False
    assert _count(copies) == 6


# ── dedupe operator kit: locked restore, VACUUM apart from apply ─────────────


def _schema(engine):
    with engine.connect() as conn:
        return conn.execute(text("SELECT current_schema()")).scalar()


def _sql_digest(engine, table):
    """The receipt's digest computed a second way, in one SQL statement."""
    with engine.begin() as conn:
        conn.execute(text("SET LOCAL TimeZone = 'UTC'"))
        hexed = conn.execute(text(  # nosec B608 - test-built name
            "SELECT encode(sha256(convert_to(string_agg(jsonb_build_array(id, from_actor, to_entity, "
            "amount_estimate, confidence, evidence, flow_date, implication, created_at)::text || E'\\n', '' "
            f"ORDER BY id), 'UTF8')), 'hex') FROM {table}")).scalar()
    return f"sha256:{hexed}"


def _applied(copies):
    dd = _dedupe()
    with copies.begin() as conn:
        receipt = dd.apply(conn, expect_duplicates=7, backup_table="wealth_flows_dupes_test")
    return dd, receipt


def _restore(dd, engine, receipt, timezone=None, **override):
    args = {"backup_table": receipt["backup_table"], "expect_rows": receipt["backup_rows"],
            "expect_digest": receipt["backup_digest"], **override}
    with engine.begin() as conn:
        if timezone:   # an operator session in another time zone
            conn.execute(text(f"SET TimeZone = '{timezone}'"))
        return dd.restore(conn, **args)


def _index(engine):
    with engine.connect() as conn:
        return _dedupe().index_state(conn)


def test_restore_puts_every_row_back_and_drops_the_index(copies):
    all_ids = _ids(copies)
    dd, receipt = _applied(copies)
    assert len(_ids(copies)) == 6 and _index(copies) == "valid"
    out = _restore(dd, copies, receipt, timezone="America/Los_Angeles")   # the digest pins UTC itself
    assert out == {"action": "restored", "backup_table": receipt["backup_table"], "restored": 7,
                   "rows_before": 6, "rows_after": 13, "index": "absent",
                   "digest": receipt["backup_digest"], "backup_kept": True}
    assert _ids(copies) == all_ids and _index(copies) == "absent"
    assert len(_ids(copies, "wealth_flows_dupes_test")) == 7     # the backup is kept
    # A second restore is refused: the index is gone and every id is back.
    with pytest.raises(dd.Refused, match="7 ids already in wealth_flows"):
        _restore(dd, copies, receipt)
    assert _ids(copies) == all_ids


def test_restore_blocks_readers_from_the_index_drop_until_commit(copies):
    """The runbook's lock note: after DROP INDEX a plain read of wealth_flows waits."""
    from sqlalchemy.exc import OperationalError

    dd, receipt = _applied(copies)
    kept = _ids(copies)
    with copies.connect() as conn:
        trans = conn.begin()
        dd.restore(conn, backup_table=receipt["backup_table"], expect_rows=receipt["backup_rows"],
                   expect_digest=receipt["backup_digest"])
        oid = conn.execute(text("SELECT 'wealth_flows'::regclass::oid")).scalar()
        with copies.connect() as other:
            modes = {m for (m,) in other.execute(text(
                "SELECT mode FROM pg_locks WHERE relation = :oid AND granted"), {"oid": oid})}
            assert "AccessExclusiveLock" in modes
            other.execute(text("SET lock_timeout = '300ms'"))
            with pytest.raises(OperationalError, match="lock timeout"):
                other.execute(text("SELECT count(*) FROM wealth_flows"))
            other.rollback()
        trans.rollback()
    assert _ids(copies) == kept and _index(copies) == "valid"     # rolled back: nothing changed


def test_restore_refuses_before_any_change(copies):
    dd, receipt = _applied(copies)
    kept = _ids(copies)
    schema = _schema(copies)

    def refused(match, **override):
        with pytest.raises(dd.Refused, match=match):
            _restore(dd, copies, receipt, **override)
        assert _ids(copies) == kept and _index(copies) == "valid"

    refused("expected 6 rows", expect_rows=6)
    refused("does not exist", backup_table=f"{schema}.wealth_flows_dupes_nope")
    refused("backup table name", backup_table="wealth_flows; DROP TABLE actors")
    refused("must be <schema>.wealth_flows_dupes_", backup_table="wealth_flows_dupes_test")   # unqualified
    refused("expected digest", expect_digest="sha256:abc")
    refused("not this apply's backup", expect_digest="sha256:" + "0" * 64)
    with copies.begin() as conn:      # a backup id that is live again (as another flow)
        conn.execute(text("INSERT INTO wealth_flows (id, to_entity, implication) "
                          "SELECT min(id), 'corp_BETA', 'another flow' FROM wealth_flows_dupes_test"))
    with pytest.raises(dd.Refused, match="1 ids already in wealth_flows"):
        _restore(dd, copies, receipt)
    with copies.begin() as conn:
        conn.execute(text("DELETE FROM wealth_flows WHERE implication = 'another flow'"))
    with copies.begin() as conn:      # a backup whose columns differ
        conn.execute(text("CREATE TABLE wealth_flows_dupes_wide AS SELECT *, 1 AS extra FROM wealth_flows_dupes_test"))
    refused("columns differ", backup_table=f"{schema}.wealth_flows_dupes_wide")
    with copies.begin() as conn:      # the index is not the expected one
        conn.execute(text("DROP INDEX uq_wealth_flows_natural_key"))
    with pytest.raises(dd.Refused, match="is absent, not the expected valid index"):
        _restore(dd, copies, receipt)
    assert _ids(copies) == kept


def test_restore_refuses_a_same_shaped_backup_whose_rows_differ(copies):
    # Codex DEC12-0110: name, schema, count and unoccupied ids do not prove the
    # backup is this apply's. A table of the same shape and count whose
    # payload differs anywhere must refuse before any write.
    dd, receipt = _applied(copies)
    kept, backup = _ids(copies), receipt["backup_table"]
    with copies.begin() as conn:     # an untouched copy, to reset the backup between changes
        conn.execute(text(f"CREATE TABLE pristine AS SELECT * FROM {backup}"))  # nosec B608
    for change in (
        "SET implication = implication || ' '",                       # one character of text
        "SET evidence = '[{\"x\": 1}]'",                             # jsonb payload
        "SET amount_estimate = amount_estimate + 0.0001",              # a number
        "SET created_at = created_at + interval '1 microsecond'",      # metadata only
        "SET confidence = NULL",                                       # a value to NULL
    ):
        with copies.begin() as conn:
            conn.execute(text(f"UPDATE {backup} {change} WHERE id = (SELECT min(id) FROM {backup})"))  # nosec B608
        with pytest.raises(dd.Refused, match="not this apply's backup"):
            _restore(dd, copies, receipt)
        assert _ids(copies) == kept and _index(copies) == "valid"
        with copies.begin() as conn:   # put the backup back as it was for the next change
            conn.execute(text(f"DELETE FROM {backup}"))  # nosec B608
            conn.execute(text(f"INSERT INTO {backup} SELECT * FROM pristine"))  # nosec B608
    with copies.begin() as conn:       # the same rows, two of them with their ids swapped
        a, b = conn.execute(text(  # nosec B608
            f"SELECT min(id), (SELECT min(id) FROM {backup} WHERE implication <> "
            f"(SELECT implication FROM {backup} ORDER BY id LIMIT 1)) FROM {backup}")).one()
        conn.execute(text(f"UPDATE {backup} SET id = -1 WHERE id = :a"), {"a": a})  # nosec B608
        conn.execute(text(f"UPDATE {backup} SET id = :a WHERE id = :b"), {"a": a, "b": b})  # nosec B608
        conn.execute(text(f"UPDATE {backup} SET id = :b WHERE id = -1"), {"b": b})  # nosec B608
    with pytest.raises(dd.Refused, match="not this apply's backup"):
        _restore(dd, copies, receipt)
    assert _ids(copies) == kept and _index(copies) == "valid"


def test_restore_refuses_when_the_rows_put_back_are_not_the_backup(copies):
    # A trigger that rewrites a row on its way in: the post-insert digest
    # catches it and the whole restore rolls back.
    dd, receipt = _applied(copies)
    kept = _ids(copies)
    with copies.begin() as conn:
        conn.execute(text("""
            CREATE FUNCTION rewrite_insert() RETURNS trigger LANGUAGE plpgsql AS
            $$ BEGIN NEW.implication := 'rewritten'; RETURN NEW; END $$
        """))
        conn.execute(text("CREATE TRIGGER rewrite BEFORE INSERT ON wealth_flows "
                          "FOR EACH ROW EXECUTE FUNCTION rewrite_insert()"))
    with pytest.raises(dd.Refused, match="restored rows digest"):
        _restore(dd, copies, receipt)
    assert _ids(copies) == kept and _index(copies) == "valid"


def test_a_failed_restore_insert_leaves_rows_and_index_unchanged(copies):
    # Codex 2026-12-11: rehearse a restore whose INSERT fails after the
    # DROP INDEX. One transaction: the index and the rows stay as they were.
    from sqlalchemy.exc import DBAPIError

    dd, receipt = _applied(copies)
    kept = _ids(copies)
    with copies.begin() as conn:
        conn.execute(text("""
            CREATE FUNCTION refuse_insert() RETURNS trigger LANGUAGE plpgsql AS
            $$ BEGIN RAISE EXCEPTION 'rehearsed insert failure'; END $$
        """))
        conn.execute(text("CREATE TRIGGER refuse BEFORE INSERT ON wealth_flows "
                          "FOR EACH ROW EXECUTE FUNCTION refuse_insert()"))
    with pytest.raises(DBAPIError, match="rehearsed insert failure"):
        _restore(dd, copies, receipt)
    assert _ids(copies) == kept and _index(copies) == "valid"
    assert len(_ids(copies, "wealth_flows_dupes_test")) == 7


def test_cli_apply_prints_the_receipt_and_never_vacuums(copies, capsys, monkeypatch):
    import json

    dd = _dedupe()
    with copies.connect() as conn:
        schema = conn.execute(text("SELECT current_schema()")).scalar()
    url = make_url(_TEST_DB_URL).update_query_dict({"options": f"-csearch_path={schema}"})
    url = url.render_as_string(hide_password=False)
    vacuums = []
    monkeypatch.setattr(dd, "vacuum", lambda engine: vacuums.append(engine))
    assert dd.main(["--db-url", url, "--apply", "--expect-duplicates", "7",
                    "--backup-table", "wealth_flows_dupes_test"]) == 0
    receipt = json.loads(capsys.readouterr().out)
    assert receipt["action"] == "applied" and receipt["after"]["index"] == "valid"
    assert receipt["backup_table"] == f"{schema}.wealth_flows_dupes_test" and receipt["backup_rows"] == 7
    assert receipt["backup_digest"] == _sql_digest(copies, receipt["backup_table"])
    assert "vacuumed" not in receipt and vacuums == []
    assert dd.main(["--db-url", url, "--vacuum"]) == 0 and len(vacuums) == 1
    assert json.loads(capsys.readouterr().out) == {"action": "vacuumed"}
    restore = ["--db-url", url, "--restore", "--backup-table", receipt["backup_table"],
               "--expect-digest", receipt["backup_digest"], "--expect-restore"]
    assert dd.main([*restore, "6"]) == 2
    assert json.loads(capsys.readouterr().out)["action"] == "refused"
    assert dd.main([*restore, "7"]) == 0
    assert json.loads(capsys.readouterr().out)["action"] == "restored"
    assert _index(copies) == "absent" and len(_ids(copies)) == 13
    for bad in (["--restore"], ["--restore", "--backup-table", "wealth_flows_dupes_test"],
                ["--restore", "--backup-table", "s.wealth_flows_dupes_test", "--expect-restore", "7"],
                ["--apply", "--vacuum", "--expect-duplicates", "7"], ["--apply", "--no-vacuum",
                                                                       "--expect-duplicates", "7"]):
        with pytest.raises(SystemExit):
            dd._parse_args(bad)
