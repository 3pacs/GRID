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

import json
import os
import uuid
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from importlib import import_module
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine, make_url

from intelligence.holder_deal_overlap import (
    MIN_POSITION_USD,
    SIGNAL_MAX_DEAL_AGE_DAYS,
    _bare_name,
    _positions,
    OverlapRow,
    detect_overlap_for_deal,
    apply_removal,
    fetch_overlaps_for_actor,
    find_deals,
    plan_removal,
    restore_removed,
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
def signals(monkeypatch, live_engine: Engine):
    """(filer, strength) of each signal fired, two per overlap. Only the audit row is written."""
    emit_module = import_module("contracts.emit")       # ``contracts.emit`` is also a function

    script = Path(__file__).parent.parent / "scripts/migrations/20260411_contracts_infrastructure.sql"
    with live_engine.begin() as conn:
        had = conn.execute(text("SELECT to_regclass('contracts_audit')")).scalar()
        if not had:                                     # no alembic revision creates it
            conn.exec_driver_sql(script.read_text())
    fired: list[tuple[str, float]] = []

    def _emit(contract):
        emit_module._write_audit(live_engine, contract, "test")
        fired.append((contract.actor_hint, contract.strength))

    monkeypatch.setattr(emit_module, "emit", _emit)
    yield fired
    if not had:
        with live_engine.begin() as conn:
            conn.execute(text("DROP TABLE contracts_audit, contracts_dead_letter"))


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


def _deal(engine: Engine, prefix: str, ann: date) -> None:
    _insert_deal_announcement(engine, acquirer=f"{prefix}A", target=f"{prefix}T", announcement_date=ann)


def _mine(entries: list[dict], prefix: str) -> list[tuple[str, str]]:
    return [(e["row"]["filer_name"].removeprefix(prefix + "_"), e["reason"]) for e in entries
            if e["row"]["acquirer_ticker"].startswith(prefix)]


FORGET = "DELETE FROM institutional_holdings WHERE holder_name = :h"


@pytest.mark.parametrize("missing", ["leg", "deal"])
def test_a_partial_load_removes_and_signals_nothing(live_engine: Engine, ticker_prefix: str, signals, missing) -> None:
    """Other deals and holdings are there; this deal's own data is not."""
    ann = _today() - timedelta(days=60)
    _deal(live_engine, ticker_prefix, ann)
    _hold(live_engine, ticker_prefix, "FUND", ann - timedelta(days=20))
    _insert_deal_announcement(live_engine, acquirer=f"{ticker_prefix}X", target=f"{ticker_prefix}Y", announcement_date=ann)
    run(live_engine)
    before = _stored(live_engine, ticker_prefix)
    signals.clear()
    if missing == "leg":
        _change(live_engine, "DELETE FROM institutional_holdings WHERE ticker = :t", t=f"{ticker_prefix}T")
    else:
        _change(live_engine, "DELETE FROM capital_flows WHERE actor_id = :a", a=f"{ticker_prefix}A")
    assert run(live_engine)["rows_not_found"] >= 1
    assert _stored(live_engine, ticker_prefix) == before != []
    plan = plan_removal(live_engine)
    assert _mine(plan["remove"], ticker_prefix) == []
    ((_, reason),) = _mine(plan["keep"], ticker_prefix)
    assert ("no filer has" if missing == "leg" else "not stored now") in reason
    assert signals == []


RENAME = "UPDATE institutional_holdings SET holder_name = :n WHERE holder_name = :h"


def test_removal_needs_evidence_and_can_be_undone(live_engine: Engine, ticker_prefix: str, signals) -> None:
    ann = _today() - timedelta(days=400)
    _deal(live_engine, ticker_prefix, ann)
    for n, filer in enumerate(("KEEP", "NONE", "LESS", "Old Fund", "Other")):
        _hold(live_engine, ticker_prefix, filer, ann - timedelta(days=20), value=9e6 + n)
    _insert_holding(live_engine, ticker=f"{ticker_prefix}Z", holder=f"{ticker_prefix}_LESS",
                    report_date=ann - timedelta(days=20), value_usd=1e6)
    run(live_engine)
    before = _stored(live_engine, ticker_prefix)
    _change(live_engine, FORGET, h=f"{ticker_prefix}_NONE")
    _change(live_engine, FORGET + " AND ticker = :t", h=f"{ticker_prefix}_LESS", t=f"{ticker_prefix}T")
    _change(live_engine, RENAME, n=f"{ticker_prefix}_Old Fund, L.P.", h=f"{ticker_prefix}_Old Fund")
    _change(live_engine, RENAME, n=f"{ticker_prefix}_Stranger", h=f"{ticker_prefix}_Other")
    run(live_engine)
    assert set(before) < set(_stored(live_engine, ticker_prefix))       # a run removes nothing
    before = _stored(live_engine, ticker_prefix)

    plan = json.loads(json.dumps(plan_removal(live_engine)))
    kept = dict(_mine(plan["keep"], ticker_prefix))
    assert kept.keys() == {"NONE", "LESS", "Other"}                     # each could be a partial load
    assert "0 for" in kept["NONE"] and "2 for" in kept["LESS"] and "_Stranger" in kept["Other"]
    plan["remove"] = [e for e in plan["remove"] if e["row"]["acquirer_ticker"].startswith(ticker_prefix)]
    ((gone, why),) = _mine(plan["remove"], ticker_prefix)
    assert gone == "Old Fund" and "_Old Fund, L.P." in why
    assert apply_removal(live_engine, plan) == 1
    assert _stored(live_engine, ticker_prefix) == [r for r in before if r[0] != f"{ticker_prefix}_Old Fund"]
    with pytest.raises(ValueError):
        apply_removal(live_engine, plan)
    assert restore_removed(live_engine, plan) == 1
    assert restore_removed(live_engine, plan) == 0
    assert _stored(live_engine, ticker_prefix) == before
    assert _mine(plan_removal(live_engine)["remove"], ticker_prefix) == _mine(plan["remove"], ticker_prefix)


def test_an_unknown_amount_or_date_matches_nothing() -> None:
    row = OverlapRow(date(2025, 1, 2), "A", "T", "Fund", 5.0, 0.0, date(2024, 12, 31), 2, True, False, "n")
    assert _positions(row) == ("2024-12-31", 5.0, 0.0)
    for unknown in ("target_position_value_usd", "acquirer_position_value_usd", "holding_report_date"):
        assert _positions(replace(row, **{unknown: None})) is None


@pytest.mark.parametrize("a,b,same", [
    ("D.E. Shaw", "D. E. Shaw & Co., Inc.", True),
    ("Point72 Asset Management", "Point72 Asset Management, L.P.", True),
    ("Wellington Management", "Wellington Management Group LLP", True),
    ("State Street", "State Street Global Advisors", False),
    ("Group", "Inc", False),
])
def test_names_that_differ_only_in_form(a: str, b: str, same: bool) -> None:
    assert (_bare_name(a) == _bare_name(b)) is same


@pytest.mark.parametrize("change", ["holding came back", "row was refreshed"])
def test_a_plan_that_no_longer_holds_removes_nothing(live_engine: Engine, ticker_prefix: str, signals, change) -> None:
    ann = _today() - timedelta(days=400)
    _deal(live_engine, ticker_prefix, ann)
    for n, filer in enumerate(("KEEP", "ONE", "TWO")):
        _hold(live_engine, ticker_prefix, filer, ann - timedelta(days=20), value=9e6 + n)
    run(live_engine)
    for filer in ("ONE", "TWO"):
        _change(live_engine, RENAME, n=f"{ticker_prefix}_{filer} LLC", h=f"{ticker_prefix}_{filer}")
    plan = plan_removal(live_engine)
    plan["remove"] = [e for e in plan["remove"] if e["row"]["acquirer_ticker"].startswith(ticker_prefix)]
    assert len(plan["remove"]) == 2
    if change == "holding came back":
        _hold(live_engine, ticker_prefix, "ONE", ann - timedelta(days=20))
    else:
        _change(live_engine, "UPDATE holder_deal_overlap SET as_of = NOW() WHERE filer_name = :f", f=f"{ticker_prefix}_ONE")
    with pytest.raises(ValueError, match="nothing removed"):
        apply_removal(live_engine, plan)
    assert len(_stored(live_engine, ticker_prefix)) == 3


def test_a_deal_that_seems_later_now_keeps_its_rows(live_engine: Engine, ticker_prefix: str, signals) -> None:
    """The date is the earliest stored one: the first record may only be missing."""
    ann = _today() - timedelta(days=400)
    _deal(live_engine, ticker_prefix, ann)
    _hold(live_engine, ticker_prefix, "FUND", ann - timedelta(days=20))
    run(live_engine)
    _change(live_engine, "UPDATE capital_flows SET fiscal_period = :d WHERE actor_id = :a",
            d=ann + timedelta(days=30), a=f"{ticker_prefix}A")
    plan = plan_removal(live_engine)
    assert _mine(plan["remove"], ticker_prefix) == []
    assert _mine(plan["keep"], ticker_prefix) == [("FUND", f"the deal is dated {ann + timedelta(days=30)} now")]


def test_a_deal_with_a_corrected_date(live_engine: Engine, ticker_prefix: str, signals) -> None:
    ann = _today() - timedelta(days=400)
    _deal(live_engine, ticker_prefix, ann)
    _hold(live_engine, ticker_prefix, "FUND", ann - timedelta(days=20))
    run(live_engine)
    corrected = ann - timedelta(days=3)
    _change(live_engine, "UPDATE capital_flows SET fiscal_period = :d WHERE actor_id = :a", d=corrected, a=f"{ticker_prefix}A")
    run(live_engine)
    plan = plan_removal(live_engine)
    assert _mine(plan["remove"], ticker_prefix) == [("FUND", f"the deal is dated {corrected} now")]
    plan["remove"] = [e for e in plan["remove"] if e["row"]["acquirer_ticker"].startswith(ticker_prefix)]
    assert apply_removal(live_engine, plan) == 1
    assert _stored(live_engine, ticker_prefix) == [(f"{ticker_prefix}_FUND", corrected, True)]


def test_the_drawer_says_when_a_row_was_not_found_again(live_engine: Engine, ticker_prefix: str, signals) -> None:
    ann = _today() - timedelta(days=400)
    _deal(live_engine, ticker_prefix, ann)
    for filer in ("KEEP", "GONE"):
        _hold(live_engine, ticker_prefix, filer, ann - timedelta(days=20))
    run(live_engine)
    _change(live_engine, FORGET, h=f"{ticker_prefix}_GONE")
    _change(live_engine, "UPDATE holder_deal_overlap SET as_of = as_of - INTERVAL '3 days' WHERE acquirer_ticker = :a",
            a=f"{ticker_prefix}A")
    run(live_engine)
    found = {r["filer_name"]: r["stale"] for r in fetch_overlaps_for_actor(live_engine, f"{ticker_prefix}A")}
    assert found == {f"{ticker_prefix}_KEEP": False, f"{ticker_prefix}_GONE": True}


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
    assert signals == [(fund, 0.5)] * 2
    _insert_holding(live_engine, ticker=tgt, holder=fund, report_date=ann + timedelta(days=30), value_usd=0.0, shares=0)
    run(live_engine)
    run(live_engine)
    assert signals == [(fund, 0.5)] * 2 + [(fund, 1.0)] * 2


def _overlap(prefix: str, **changes) -> OverlapRow:
    ann = _today() - timedelta(days=30)
    row = OverlapRow(ann, f"{prefix}A", f"{prefix}T", f"{prefix}_FUND", 9e6, 9e6, ann - timedelta(days=20), 20, True, False, "n")
    return replace(row, **changes)


@pytest.mark.parametrize("quick", [False, True])
def test_a_flag_that_goes_and_comes_back_is_not_signalled_again(live_engine: Engine, ticker_prefix: str, signals, quick) -> None:
    row = _overlap(ticker_prefix, quick_exit_flag=quick)
    unknown = replace(row, target_position_value_usd=None, pre_position_flag=False, quick_exit_flag=False)
    assert [store_deal(live_engine, [r]) for r in (row, unknown, row, replace(row, quick_exit_flag=False))] == [2, 0, 0, 0]


def test_a_signal_that_failed_is_sent_by_the_next_run(live_engine: Engine, ticker_prefix: str, signals, monkeypatch) -> None:
    emit_module = import_module("contracts.emit")       # ``contracts.emit`` is also a function

    row, works, calls = _overlap(ticker_prefix), emit_module.emit, []

    def _second_fails(contract):
        calls.append(contract.ticker)
        if len(calls) == 2:
            raise RuntimeError("bus down")
        works(contract)

    monkeypatch.setattr(emit_module, "emit", _second_fails)
    store_deal(live_engine, [row])
    store_deal(live_engine, [row])
    store_deal(live_engine, [row])
    assert calls == [row.acquirer_ticker, row.target_ticker, row.target_ticker]


def test_nothing_is_signalled_when_the_memory_cannot_be_read(live_engine: Engine, ticker_prefix: str, signals, monkeypatch) -> None:
    monkeypatch.setattr("intelligence.holder_deal_overlap._FIRED_SQL", text("SELECT event_id FROM no_such_table"))
    assert store_deal(live_engine, [_overlap(ticker_prefix)]) == 0 == len(signals)
    assert len(_stored(live_engine, ticker_prefix)) == 1


@pytest.mark.parametrize("age,fires", [(-1, 0), (0, 1), (SIGNAL_MAX_DEAL_AGE_DAYS, 1), (SIGNAL_MAX_DEAL_AGE_DAYS + 1, 0)])
def test_only_a_recent_deal_is_signalled(live_engine: Engine, ticker_prefix: str, signals, age, fires) -> None:
    """A corrected 13F can add an overlap to a deal of years ago: stored, but no news today."""
    ann = date(2024, 6, 3)
    _hold(live_engine, ticker_prefix, "FUND", ann - timedelta(days=20))
    rows = detect_overlap_for_deal(
        live_engine, announcement_date=ann, acquirer_ticker=f"{ticker_prefix}A", target_ticker=f"{ticker_prefix}T")
    assert store_deal(live_engine, rows, today=ann + timedelta(days=age)) == 2 * fires == len(signals)
    assert len(_stored(live_engine, ticker_prefix)) == 1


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
