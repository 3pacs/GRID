"""Tests for intelligence/holder_deal_overlap.py.

Requires a live PostgreSQL with the ``capital_flows``,
``institutional_holdings``, and ``holder_deal_overlap`` tables.
Tests are skipped automatically if Postgres is not reachable or the
tables are missing. schema.sql alone creates neither
``institutional_holdings`` nor ``holder_deal_overlap`` (alembic does, in
``holdings_tables_20261222``), so on a database offered as disposable through
``GRID_TEST_DB_URL`` the fixture applies the two SQL files production got
them from where they are missing. It creates nothing on any other database.

Each test uses unique ticker prefixes (``HDO_<uuid8>``) and filer
prefixes so rows can't collide with production data. An autouse
cleanup fixture wipes every row the test wrote when it exits.
"""

from __future__ import annotations

import os
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine, make_url

from intelligence.holder_deal_overlap import (
    MIN_POSITION_USD,
    SIGNAL_MAX_DEAL_AGE_DAYS,
    OverlapRow,
    detect_overlap_for_deal,
    fetch_overlaps_for_actor,
    find_deals,
    run,
    store_deal,
)


# ── Fixtures ─────────────────────────────────────────────────────────


MIGRATIONS = Path(__file__).resolve().parents[1] / "migrations"
RAW_MIGRATIONS = {
    "public.institutional_holdings": "0020_institutional_holdings.sql",
    "public.holder_deal_overlap": "0034_holder_deal_overlap.sql",
}


def _is_the_offered_test_database(engine: Engine) -> bool:
    """True only when GRID_TEST_DB_URL is set and names the database ``engine`` connects to."""
    offered = os.environ.get("GRID_TEST_DB_URL")
    if not offered:
        return False
    url = make_url(offered)
    return (url.host, url.port or 5432, url.database) == (
        engine.url.host, engine.url.port or 5432, engine.url.database
    )


def _create_missing_tables(engine: Engine) -> None:
    """Apply the shipped raw migration of each table the disposable database lacks."""
    with engine.begin() as conn:
        for table, name in RAW_MIGRATIONS.items():
            if conn.execute(text("SELECT to_regclass(:n)").bindparams(n=table)).scalar() is None:
                conn.exec_driver_sql((MIGRATIONS / name).read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def live_engine() -> Engine:
    """Real Postgres engine. Skips if the full schema is missing."""
    try:
        from db import get_engine
        engine = get_engine()
        if _is_the_offered_test_database(engine):
            _create_missing_tables(engine)
        with engine.connect() as conn:
            for t in (
                "public.capital_flows",
                "public.institutional_holdings",
                "public.holder_deal_overlap",
            ):
                row = conn.execute(
                    text("SELECT to_regclass(:n)").bindparams(n=t)
                ).fetchone()
                if not row or not row[0]:
                    pytest.skip(f"missing table: {t}")
    except Exception as exc:
        pytest.skip(f"Postgres not available: {exc}")
    return engine


@pytest.fixture
def ticker_prefix() -> str:
    """Short unique prefix for this test's synthetic tickers."""
    return f"HDO{uuid.uuid4().hex[:6].upper()}"


@pytest.fixture(autouse=True)
def cleanup_test_rows(live_engine: Engine, ticker_prefix: str):
    """Delete everything this test wrote on teardown."""
    yield
    with live_engine.begin() as conn:
        conn.execute(
            text(
                "DELETE FROM holder_deal_overlap "
                "WHERE acquirer_ticker LIKE :p OR target_ticker LIKE :p"
            ).bindparams(p=f"{ticker_prefix}%")
        )
        conn.execute(
            text(
                "DELETE FROM institutional_holdings "
                "WHERE ticker LIKE :p OR holder_name LIKE :p"
            ).bindparams(p=f"{ticker_prefix}%")
        )
        conn.execute(
            text(
                "DELETE FROM capital_flows "
                "WHERE actor_id LIKE :p OR counterparty_id LIKE :p"
            ).bindparams(p=f"{ticker_prefix}%")
        )


# ── Helpers ──────────────────────────────────────────────────────────


def _insert_holding(
    engine: Engine,
    *,
    ticker: str,
    holder: str,
    report_date: date,
    value_usd: float | None,
    shares: int | None = 1000,
) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO institutional_holdings
                    (holder_name, ticker, shares_held, value_usd,
                     report_date, filed_date, source)
                VALUES (:h, :t, :s, :v, :rd, :rd, 'test_hdo')
                ON CONFLICT (holder_name, ticker, report_date)
                DO UPDATE SET shares_held = EXCLUDED.shares_held,
                              value_usd   = EXCLUDED.value_usd
                """
            ).bindparams(
                h=holder, t=ticker, s=shares, v=value_usd, rd=report_date
            )
        )


def _insert_deal_announcement(
    engine: Engine,
    *,
    acquirer: str,
    target: str,
    announcement_date: date,
    amount_usd: float = 1_000_000_000.0,
) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO capital_flows (
                    actor_id, fiscal_period, period_type, flow_type,
                    direction, amount_usd, counterparty_id,
                    source_filing, confidence, currency, as_of
                ) VALUES (
                    :a, :fp, 'announcement', 'acquisitions', 'out',
                    :amt, :cp, :sf, 'derived', 'USD', NOW()
                )
                ON CONFLICT (
                    actor_id, fiscal_period, period_type, flow_type,
                    (COALESCE(NULLIF(counterparty_id,''), '__none__')),
                    source_filing
                ) DO UPDATE SET amount_usd = EXCLUDED.amount_usd
                """
            ).bindparams(
                a=acquirer, fp=announcement_date, amt=amount_usd,
                cp=target, sf=f"test_hdo_{acquirer}",
            )
        )


# ── Tests ────────────────────────────────────────────────────────────


def test_find_deals_picks_up_new_announcement(
    live_engine: Engine, ticker_prefix: str
) -> None:
    """find_deals returns acquisition announcements with non-null targets."""
    acq = f"{ticker_prefix}A"
    tgt = f"{ticker_prefix}T"
    ann = date(2025, 6, 15)
    _insert_deal_announcement(
        live_engine, acquirer=acq, target=tgt, announcement_date=ann
    )

    deals = find_deals(live_engine)
    match = [d for d in deals if d["acquirer_ticker"] == acq]
    assert len(match) == 1
    assert match[0]["target_ticker"] == tgt
    assert match[0]["announcement_date"] == ann
    assert match[0]["deal_size_usd"] == 1_000_000_000.0


def test_detect_overlap_flags_material_pre_position(
    live_engine: Engine, ticker_prefix: str
) -> None:
    """Filer holding both legs above the floor gets pre_position_flag=True."""
    acq = f"{ticker_prefix}A"
    tgt = f"{ticker_prefix}T"
    filer = f"{ticker_prefix}_FUND_ALPHA"
    ann = date(2025, 6, 15)
    rd = ann - timedelta(days=50)

    _insert_deal_announcement(
        live_engine, acquirer=acq, target=tgt, announcement_date=ann
    )
    _insert_holding(
        live_engine, ticker=acq, holder=filer,
        report_date=rd, value_usd=10_000_000.0,
    )
    _insert_holding(
        live_engine, ticker=tgt, holder=filer,
        report_date=rd, value_usd=2_000_000.0,
    )

    rows = detect_overlap_for_deal(
        live_engine,
        announcement_date=ann,
        acquirer_ticker=acq,
        target_ticker=tgt,
    )
    assert len(rows) == 1
    row = rows[0]
    assert row.filer_name == filer
    assert row.pre_position_flag is True
    assert row.acquirer_position_value_usd == 10_000_000.0
    assert row.target_position_value_usd == 2_000_000.0
    assert row.days_before_announcement == 50
    assert row.holding_report_date == rd
    assert acq in row.narrative and tgt in row.narrative


def test_detect_overlap_skips_immaterial_weak_leg(
    live_engine: Engine, ticker_prefix: str
) -> None:
    """When the weaker leg is below the floor, pre_position_flag=False."""
    acq = f"{ticker_prefix}A"
    tgt = f"{ticker_prefix}T"
    filer = f"{ticker_prefix}_DUSTY_FUND"
    ann = date(2025, 6, 15)
    rd = ann - timedelta(days=30)

    _insert_deal_announcement(
        live_engine, acquirer=acq, target=tgt, announcement_date=ann
    )
    _insert_holding(
        live_engine, ticker=acq, holder=filer,
        report_date=rd, value_usd=50_000_000.0,
    )
    # Weaker leg $100k << $500k floor.
    _insert_holding(
        live_engine, ticker=tgt, holder=filer,
        report_date=rd, value_usd=100_000.0,
    )

    rows = detect_overlap_for_deal(
        live_engine,
        announcement_date=ann,
        acquirer_ticker=acq,
        target_ticker=tgt,
        min_position_usd=MIN_POSITION_USD,
    )
    assert len(rows) == 1
    assert rows[0].pre_position_flag is False
    # Below-threshold overlaps do not trigger the quick-exit probe.
    assert rows[0].quick_exit_flag is False
    assert "($0.1M)" in rows[0].narrative and "overlap-below-threshold" in rows[0].narrative


@pytest.mark.parametrize(("acq_value", "tgt_value", "label"), [
    (None, 5_000_000.0, "overlap-value-unknown"),
    (5_000_000.0, None, "overlap-value-unknown"),
    (None, None, "overlap-value-unknown"),
    (5_000_000.0, 0.0, "overlap-below-threshold"),      # a stated zero is known
])
def test_a_leg_of_unknown_value_is_not_called_below_the_threshold(
    live_engine: Engine, ticker_prefix: str, acq_value: float | None, tgt_value: float | None, label: str
) -> None:
    """The filing's value unit is unsettled: the shares are held, their dollars were never measured."""
    acq, tgt, filer = f"{ticker_prefix}A", f"{ticker_prefix}T", f"{ticker_prefix}_HOLDER"
    ann = date(2025, 6, 15)
    for ticker, value in ((acq, acq_value), (tgt, tgt_value)):
        _insert_holding(live_engine, ticker=ticker, holder=filer,
                        report_date=ann - timedelta(days=40), value_usd=value)
    (row,) = detect_overlap_for_deal(live_engine, announcement_date=ann, acquirer_ticker=acq, target_ticker=tgt)
    assert (row.acquirer_position_value_usd, row.target_position_value_usd) == (acq_value, tgt_value)
    assert row.pre_position_flag is False and row.quick_exit_flag is False
    assert row.narrative.endswith(f"— {label}.")
    assert row.narrative.count("(unknown)") == [acq_value, tgt_value].count(None)


@pytest.mark.parametrize("later", ["nothing", "other_filer", "same_filer_other_ticker"])
def test_no_target_row_is_not_an_exit(live_engine: Engine, ticker_prefix: str, later: str) -> None:
    """A report the filer has not made, or one without the target, is unknown and not a sale."""
    acq, tgt, filer = f"{ticker_prefix}A", f"{ticker_prefix}T", f"{ticker_prefix}_HOLDER"
    ann = date(2025, 6, 15)
    for ticker in (acq, tgt):
        _insert_holding(live_engine, ticker=ticker, holder=filer,
                        report_date=ann - timedelta(days=40), value_usd=5_000_000.0)
    if later != "nothing":
        other = later == "other_filer"
        _insert_holding(live_engine, ticker=tgt if other else acq,
                        holder=f"{ticker_prefix}_OTHER" if other else filer,
                        report_date=ann + timedelta(days=60), value_usd=1_000_000.0)
    (row,) = detect_overlap_for_deal(live_engine, announcement_date=ann, acquirer_ticker=acq, target_ticker=tgt)
    assert row.pre_position_flag is True
    assert row.quick_exit_flag is False
    assert "QUICK EXIT" not in row.narrative


def test_quick_exit_reads_the_filers_own_next_report(live_engine: Engine, ticker_prefix: str) -> None:
    """Another filer's earlier report does not set the date, and a later quarter does not count."""
    acq, tgt, filer = f"{ticker_prefix}A", f"{ticker_prefix}T", f"{ticker_prefix}_HOLDER"
    ann = date(2025, 6, 15)
    for ticker in (acq, tgt):
        _insert_holding(live_engine, ticker=ticker, holder=filer,
                        report_date=ann - timedelta(days=40), value_usd=5_000_000.0)
    _insert_holding(live_engine, ticker=tgt, holder=f"{ticker_prefix}_OTHER",
                    report_date=ann + timedelta(days=15), value_usd=1_000_000.0)
    _insert_holding(live_engine, ticker=tgt, holder=filer,
                    report_date=ann + timedelta(days=60), value_usd=0.0, shares=0)

    def _row() -> OverlapRow:
        (row,) = detect_overlap_for_deal(live_engine, announcement_date=ann, acquirer_ticker=acq, target_ticker=tgt)
        return row

    assert _row().quick_exit_flag is True
    _insert_holding(live_engine, ticker=acq, holder=filer,
                    report_date=ann + timedelta(days=15), value_usd=5_000_000.0)
    assert _row().quick_exit_flag is False


@pytest.mark.parametrize(("value", "shares", "exited"), [
    (None, 1_200, False),           # the filing's value unit is unsettled; the shares are there
    (3_000_000.0, 1_200, False),
    (None, None, False),
    (0.0, None, False),
    (None, 0, True),
    (0.0, 0, True),
])
def test_quick_exit_goes_by_shares_not_value(
    live_engine: Engine, ticker_prefix: str, value: float | None, shares: int | None, exited: bool
) -> None:
    acq, tgt, filer = f"{ticker_prefix}A", f"{ticker_prefix}T", f"{ticker_prefix}_HOLDER"
    ann = date(2025, 6, 15)
    for ticker in (acq, tgt):
        _insert_holding(live_engine, ticker=ticker, holder=filer,
                        report_date=ann - timedelta(days=40), value_usd=5_000_000.0)
    _insert_holding(live_engine, ticker=tgt, holder=filer,
                    report_date=ann + timedelta(days=60), value_usd=value, shares=shares)
    (row,) = detect_overlap_for_deal(live_engine, announcement_date=ann, acquirer_ticker=acq, target_ticker=tgt)
    assert row.pre_position_flag is True
    assert row.quick_exit_flag is exited
    assert ("QUICK EXIT" in row.narrative) is exited


def test_run_upserts_and_fetch_overlaps_for_actor(
    live_engine: Engine, ticker_prefix: str
) -> None:
    """End-to-end: ``run`` writes rows, ``fetch_overlaps_for_actor`` reads them."""
    acq = f"{ticker_prefix}A"
    tgt = f"{ticker_prefix}T"
    filer = f"{ticker_prefix}_WHALE"
    ann = date(2025, 6, 15)
    rd = ann - timedelta(days=20)

    _insert_deal_announcement(
        live_engine, acquirer=acq, target=tgt, announcement_date=ann
    )
    _insert_holding(
        live_engine, ticker=acq, holder=filer,
        report_date=rd, value_usd=25_000_000.0,
    )
    _insert_holding(
        live_engine, ticker=tgt, holder=filer,
        report_date=rd, value_usd=8_000_000.0,
    )

    stats = run(live_engine)
    assert stats["deals_scanned"] >= 1
    assert stats["overlaps_written"] >= 1
    assert stats["pre_positioned"] >= 1

    # Idempotent: second run reuses the unique-key upsert.
    stats2 = run(live_engine)
    assert stats2["deals_scanned"] >= 1

    # Fetch helper surfaces the pre-positioned row on either leg.
    by_acq = fetch_overlaps_for_actor(live_engine, acq)
    assert any(r["filer_name"] == filer for r in by_acq)
    by_tgt = fetch_overlaps_for_actor(live_engine, tgt)
    assert any(r["filer_name"] == filer for r in by_tgt)

    # Unique constraint holds: only one persisted row per (deal, filer).
    with live_engine.connect() as conn:
        n = conn.execute(
            text(
                "SELECT COUNT(*) FROM holder_deal_overlap "
                "WHERE acquirer_ticker = :a AND target_ticker = :t "
                "AND filer_name = :f"
            ).bindparams(a=acq, t=tgt, f=filer)
        ).scalar()
    assert n == 1


# ── What is stored follows the holdings, and a signal fires once ─────


@pytest.fixture
def signals(monkeypatch) -> list[tuple[str, float]]:
    """(filer, strength) of each signal fired, in place of the contract bus."""
    fired: list[tuple[str, float]] = []
    monkeypatch.setattr(
        "intelligence.holder_deal_overlap._emit_holder_overlap_signal",
        lambda r: fired.append((r.filer_name, 1.0 if r.quick_exit_flag else 0.5)),
    )
    return fired


def _stored(engine: Engine, prefix: str) -> list[tuple]:
    with engine.connect() as conn:
        return [tuple(r) for r in conn.execute(text(
            "SELECT filer_name, deal_announcement_date, pre_position_flag FROM holder_deal_overlap "
            "WHERE acquirer_ticker LIKE :p ORDER BY 1, 2"), {"p": f"{prefix}%"})]


def _hold(engine: Engine, prefix: str, filer: str, report: date, *, value: float | None = 9e6) -> None:
    for leg in "AT":
        _insert_holding(engine, ticker=f"{prefix}{leg}", holder=f"{prefix}_{filer}", report_date=report, value_usd=value)


def _change(engine: Engine, sql: str, **params) -> None:
    with engine.begin() as conn:
        conn.execute(text(sql), params)


def _today() -> date:
    return datetime.now(timezone.utc).date()


def test_a_row_whose_holding_is_gone_is_removed(live_engine: Engine, ticker_prefix: str, signals) -> None:
    ann = _today() - timedelta(days=400)
    _insert_deal_announcement(live_engine, acquirer=f"{ticker_prefix}A", target=f"{ticker_prefix}T", announcement_date=ann)
    for filer in ("KEEP", "GONE"):
        _hold(live_engine, ticker_prefix, filer, ann - timedelta(days=20))
    run(live_engine)
    assert [r[0] for r in _stored(live_engine, ticker_prefix)] == [f"{ticker_prefix}_GONE", f"{ticker_prefix}_KEEP"]

    gone = "DELETE FROM institutional_holdings WHERE holder_name = :h"
    _change(live_engine, gone, h=f"{ticker_prefix}_GONE")
    assert run(live_engine)["rows_removed"] == 1
    assert [r[0] for r in _stored(live_engine, ticker_prefix)] == [f"{ticker_prefix}_KEEP"]
    _change(live_engine, gone, h=f"{ticker_prefix}_KEEP")               # the last one: the deal has no overlap left
    _insert_holding(live_engine, ticker=f"{ticker_prefix}Z", holder=f"{ticker_prefix}_ELSE", report_date=ann, value_usd=1.0)
    run(live_engine)
    assert _stored(live_engine, ticker_prefix) == []


def test_a_deal_with_a_corrected_date_leaves_no_second_row(live_engine: Engine, ticker_prefix: str, signals) -> None:
    ann = _today() - timedelta(days=400)
    _insert_deal_announcement(live_engine, acquirer=f"{ticker_prefix}A", target=f"{ticker_prefix}T", announcement_date=ann)
    _hold(live_engine, ticker_prefix, "FUND", ann - timedelta(days=20))
    run(live_engine)
    _change(live_engine, "UPDATE capital_flows SET fiscal_period = :d WHERE actor_id = :a",
            d=ann - timedelta(days=3), a=f"{ticker_prefix}A")
    run(live_engine)
    assert _stored(live_engine, ticker_prefix) == [(f"{ticker_prefix}_FUND", ann - timedelta(days=3), True)]


@pytest.mark.parametrize("missing", ["deals", "holdings"])
def test_a_missing_source_removes_nothing(live_engine: Engine, ticker_prefix: str, signals, monkeypatch, missing) -> None:
    ann = _today() - timedelta(days=400)
    _insert_deal_announcement(live_engine, acquirer=f"{ticker_prefix}A", target=f"{ticker_prefix}T", announcement_date=ann)
    _hold(live_engine, ticker_prefix, "FUND", ann - timedelta(days=20))
    run(live_engine)
    before = _stored(live_engine, ticker_prefix)
    if missing == "deals":
        monkeypatch.setattr("intelligence.holder_deal_overlap.find_deals", lambda _engine: [])
    else:
        monkeypatch.setattr("intelligence.holder_deal_overlap._HAS_HOLDINGS_SQL", text("SELECT false"))
    assert run(live_engine)["rows_removed"] == 0
    assert _stored(live_engine, ticker_prefix) == before != []


def test_an_overlap_is_signalled_once_and_again_on_a_quick_exit(live_engine: Engine, ticker_prefix: str, signals) -> None:
    ann = _today() - timedelta(days=100)
    acq, tgt, fund = f"{ticker_prefix}A", f"{ticker_prefix}T", f"{ticker_prefix}_FUND"
    _insert_deal_announcement(live_engine, acquirer=acq, target=tgt, announcement_date=ann)
    _hold(live_engine, ticker_prefix, "FUND", ann - timedelta(days=20), value=1_000.0)
    run(live_engine)
    assert signals == []                                                # below the floor
    _hold(live_engine, ticker_prefix, "FUND", ann - timedelta(days=20))
    run(live_engine)
    run(live_engine)
    assert signals == [(fund, 0.5)]
    _insert_holding(live_engine, ticker=tgt, holder=fund, report_date=ann + timedelta(days=30), value_usd=0.0, shares=0)
    run(live_engine)
    run(live_engine)
    assert signals == [(fund, 0.5), (fund, 1.0)]


def test_an_old_deal_is_stored_but_not_signalled(live_engine: Engine, ticker_prefix: str, signals) -> None:
    """A corrected 13F can add an overlap to a deal of years ago: no news today."""
    ann, deal = date(2024, 6, 3), dict(acquirer_ticker=f"{ticker_prefix}A", target_ticker=f"{ticker_prefix}T")
    _hold(live_engine, ticker_prefix, "FUND", ann - timedelta(days=20))
    rows = detect_overlap_for_deal(live_engine, announcement_date=ann, **deal)
    last = ann + timedelta(days=SIGNAL_MAX_DEAL_AGE_DAYS)
    assert store_deal(live_engine, rows, announcement_date=ann, today=last + timedelta(days=1), **deal) == (0, 0)
    assert signals == [] and len(_stored(live_engine, ticker_prefix)) == 1
    assert store_deal(live_engine, [], announcement_date=ann, today=last, **deal) == (1, 0)
    assert store_deal(live_engine, rows, announcement_date=ann, today=last, **deal) == (0, 1)


def test_overlap_row_dataclass_defaults() -> None:
    """OverlapRow defaults don't require a DB at all (unit-level sanity)."""
    r = OverlapRow(
        deal_announcement_date=date(2025, 1, 1),
        acquirer_ticker="AAA",
        target_ticker="BBB",
        filer_name="Fund X",
        acquirer_position_value_usd=None,
        target_position_value_usd=None,
        holding_report_date=None,
        days_before_announcement=None,
    )
    assert r.pre_position_flag is False
    assert r.quick_exit_flag is False
    assert r.narrative == ""
