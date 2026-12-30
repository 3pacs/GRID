"""``grid/signals/trial_signal.py`` gates: non-INDUSTRY skip, enforced mcap
gate, GRID-first company data order, dedupe, ``run_daily`` counts, and the
Hermes registry pin. No DB (fake psycopg2 connection), no network.
"""
from __future__ import annotations

import datetime
import inspect
from typing import Any
from unittest.mock import MagicMock

import pytest

import grid.signals.trial_signal as ts
from grid.signals.sponsor_resolver import ResolvedSponsor

TODAY = datetime.date.today()


class _Cursor:
    """Dispatches fetchone() on a SQL substring -> row map; records executes."""

    def __init__(self, conn: "_Conn") -> None:
        self.conn = conn
        self.rowcount = 1

    def execute(self, sql: str, params: Any = None) -> None:
        self.conn.executed.append((sql, params))
        self._sql = sql
        if "trial_signals" in sql and "INSERT" in sql:
            self.rowcount = 0 if self.conn.signal_exists else 1
        elif "UPDATE trial_signals" in sql:
            self.rowcount = 1 if self.conn.signal_exists else 0
        elif "catalyst_calendar" in sql and "INSERT" in sql:
            self.rowcount = 1

    def fetchone(self) -> Any:
        for needle, row in self.conn.rows.items():
            if needle in self._sql:
                return row
        return None

    def close(self) -> None:
        pass


class _Conn:
    def __init__(self, rows: dict[str, Any] | None = None) -> None:
        self.rows = rows or {}
        self.executed: list[tuple[str, Any]] = []
        self.commits = 0
        self.rollbacks = 0
        self.signal_exists = False

    def cursor(self, **kwargs: Any) -> _Cursor:
        return _Cursor(self)

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        pass


def _trial(nct: str = "NCT001", sponsor: str = "Acme Bio", cls: str = "INDUSTRY", days: int = 90) -> ts.TrialRecord:
    return ts.TrialRecord(
        nct_id=nct, title="Phase 3 Overall Survival Breakthrough Study", sponsor=sponsor, sponsor_class=cls,
        phase="PHASE3", status="ACTIVE_NOT_RECRUITING", conditions=["Breast Cancer"], interventions=["drug"],
        enrollment_target=100, enrollment_actual=100, primary_completion=TODAY + datetime.timedelta(days=days),
        start_date=TODAY - datetime.timedelta(days=400), why_stopped=None, has_results=False,
    )


def _signal(monkeypatch: pytest.MonkeyPatch, trials: list[ts.TrialRecord], company: dict[str, Any] | None,
            resolver: Any = None, rows: dict[str, Any] | None = None) -> tuple[ts.TrialGemSignal, _Conn, MagicMock]:
    conn = _Conn(rows)
    sig = ts.TrialGemSignal(db_conn=conn, engine="ENGINE")
    monkeypatch.setattr(sig, "_load_from_cache", lambda: trials)
    monkeypatch.setattr(sig, "_get_regime", lambda: "GROWTH")
    if company is not None:
        monkeypatch.setattr(sig, "_fetch_company_data", lambda ticker, as_of=None: dict(company))
    resolve = MagicMock(side_effect=resolver or (lambda engine, name, cls: ResolvedSponsor("ACME", "sec_exact", 0.95)))
    monkeypatch.setattr(ts, "resolve_sponsor", resolve)
    return sig, conn, resolve


# ── non-INDUSTRY skip ─────────────────────────────────────────────────────


def test_non_industry_sponsors_are_skipped_before_resolution(monkeypatch: pytest.MonkeyPatch) -> None:
    trials = [_trial("NCT1", "Some University", "OTHER"), _trial("NCT2", "NIH", "NIH"), _trial("NCT3", "Acme Bio", "INDUSTRY")]
    sig, _conn, resolve = _signal(monkeypatch, trials, {"market_cap_mm": 500.0})
    out = sig.generate(top_n=10)
    assert [r.nct_id for r in out] == ["NCT3"]
    assert sig.stats["skipped_non_industry"] == 2
    resolve.assert_called_once_with("ENGINE", "Acme Bio", "INDUSTRY")


def test_unresolved_sponsor_is_skipped(monkeypatch: pytest.MonkeyPatch) -> None:
    sig, _conn, _ = _signal(monkeypatch, [_trial()], {"market_cap_mm": 500.0},
                            resolver=lambda e, n, c: ResolvedSponsor(None, "unresolved", 0.0, "unresolved"))
    assert sig.generate() == [] and sig.stats["skipped_unresolved"] == 1


# ── enforced market-cap gate ──────────────────────────────────────────────


def test_cap_gate_skips_large_caps(monkeypatch: pytest.MonkeyPatch) -> None:
    sig, _conn, _ = _signal(monkeypatch, [_trial()], {"market_cap_mm": 2500.0})
    assert sig.generate() == []
    assert sig.stats["skipped_cap_gate"] == 1
    assert sig._company_gate({"market_cap_mm": 2500.0}) == "skip"
    assert sig._company_gate({"market_cap_mm": 5.0}) == "skip"       # shell
    assert sig._company_gate({"market_cap_mm": 1999.0}) == "pass"
    assert sig._company_gate({}) == "cap_unknown"
    assert sig._passes_company_gates({"market_cap_mm": 5400.0}) is False  # Celcuity at $5.4B (April bug)


def test_unknown_cap_is_capped_at_watchlist_with_red_flag(monkeypatch: pytest.MonkeyPatch) -> None:
    sig, _conn, _ = _signal(monkeypatch, [_trial()], {"market_cap_mm": 500.0})
    known = sig.generate()[0]
    assert known.signal_type == "BUY" and known.suggested_position_pct is not None  # strong trial, known small cap

    sig2, _conn2, _ = _signal(monkeypatch, [_trial()], {"market_cap_mm": None})
    unknown = sig2.generate()[0]
    assert unknown.signal_type == "WATCHLIST"
    assert unknown.suggested_position_pct is None
    assert "market_cap_unknown" in unknown.red_flags
    assert unknown.penalty_factors.get("market_cap_unknown") == 1.0
    assert unknown.market_cap_mm is None
    assert sig2.stats["cap_unknown"] == 1


def test_generate_dedupes_on_nct_and_ticker(monkeypatch: pytest.MonkeyPatch) -> None:
    sig, _conn, _ = _signal(monkeypatch, [_trial("NCT1"), _trial("NCT1")], {"market_cap_mm": 500.0})
    assert len(sig.generate()) == 1 and sig.stats["deduped"] == 1


# ── GRID-first company data ───────────────────────────────────────────────


def _company(monkeypatch: pytest.MonkeyPatch, rows: dict[str, Any], fmp_key: str = "") -> tuple[ts.TrialGemSignal, _Conn]:
    conn = _Conn(rows)
    sig = ts.TrialGemSignal(db_conn=conn)
    monkeypatch.setenv("FMP_API_KEY", fmp_key)
    if not fmp_key:
        monkeypatch.setattr(ts, "_fmp_api_key", lambda: "")
    return sig, conn


def test_company_data_prefers_ticker_metrics_daily(monkeypatch: pytest.MonkeyPatch) -> None:
    sig, conn = _company(monkeypatch, {
        "ticker_metrics_daily": (1.2e9,),
        "company_profiles": ({"market_cap": 800e6, "cash": 120e6, "quarterly_burn": 30e6},),
    })
    data = sig._fetch_company_data("ACME", as_of=TODAY)
    assert data["market_cap_mm"] == 1200.0 and data["market_cap_source"] == "ticker_metrics_daily"
    assert data["cash_runway_months"] == 12.0  # cash / (burn/3)
    metrics_sql, params = next((s, p) for s, p in conn.executed if "ticker_metrics_daily" in s)
    assert "obs_date <= %s" in metrics_sql and params == ("ACME", TODAY)  # PIT-bounded, parameterised


def test_company_data_falls_back_profile_then_none(monkeypatch: pytest.MonkeyPatch) -> None:
    sig, _ = _company(monkeypatch, {"company_profiles": ({"market_cap": 800e6, "cash_runway_months": 9.5},)})
    data = sig._fetch_company_data("ACME")
    assert (data["market_cap_mm"], data["market_cap_source"], data["cash_runway_months"]) == (800.0, "company_profiles", 9.5)

    # Tiingo fundamentals is retired (2026-11-08): a stored TIINGO_FUND cap is
    # never read, so its last rows cannot be served as a current cap.
    sig, conn = _company(monkeypatch, {"raw_series": (3.0e9,)})
    data = sig._fetch_company_data("ACME", as_of=TODAY)
    assert data["market_cap_mm"] is None and data["market_cap_source"] is None
    assert not any("TIINGO_FUND" in str(p) for _, p in conn.executed)

    sig, _ = _company(monkeypatch, {})
    data = sig._fetch_company_data("ACME")
    assert data["market_cap_mm"] is None and data["market_cap_source"] is None and data["cash_runway_months"] is None
    assert sig._fmp_calls == 0  # no key -> FMP never touched


def test_company_data_uses_fmp_only_with_key(monkeypatch: pytest.MonkeyPatch) -> None:
    sig, _ = _company(monkeypatch, {}, fmp_key="k")
    resp = MagicMock(status_code=200)
    resp.json.return_value = [{"mktCap": 650e6}]
    get = MagicMock(return_value=resp)
    monkeypatch.setattr(ts.requests, "get", get)
    monkeypatch.setattr(ts.time, "sleep", lambda s: None)
    data = sig._fetch_company_data("ACME")
    assert (data["market_cap_mm"], data["market_cap_source"]) == (650.0, "fmp")
    assert get.call_args.kwargs["params"] == {"apikey": "k"}
    # network failure degrades to None
    monkeypatch.setattr(ts.requests, "get", MagicMock(side_effect=ConnectionError("down")))
    assert sig._fetch_company_data("ACME")["market_cap_mm"] is None


def test_company_lookup_failure_rolls_back_and_degrades(monkeypatch: pytest.MonkeyPatch) -> None:
    class _Broken(_Conn):
        def cursor(self, **kwargs: Any) -> Any:
            raise RuntimeError("relation does not exist")

    sig = ts.TrialGemSignal(db_conn=_Broken())
    monkeypatch.setattr(ts, "_fmp_api_key", lambda: "")
    assert sig._fetch_company_data("ACME")["market_cap_mm"] is None


# ── write_to_db ───────────────────────────────────────────────────────────


def test_write_to_db_dedupes_and_writes_catalyst_calendar_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    sig, conn, _ = _signal(monkeypatch, [_trial("NCT1"), _trial("NCT1")], {"market_cap_mm": 500.0})
    results = sig.generate()
    results = results + results  # duplicate (nct_id, ticker) in the batch
    written = sig.write_to_db(results, run_id="t")
    assert written == 1
    signal_sql, params = conn.executed[0]
    assert "INSERT INTO trial_signals" in signal_sql and "WHERE NOT EXISTS" in signal_sql
    assert "created_at >= CURRENT_DATE" in signal_sql
    assert params["ticker"] == "ACME" and params["regime_at_signal"] == "GROWTH" and params["sponsor_name"] == "Acme Bio"
    calendar_sql, cparams = conn.executed[1]
    assert "INSERT INTO catalyst_calendar" in calendar_sql and "'trial_signal'" in calendar_sql
    assert "NOT EXISTS" in calendar_sql and cparams["nct_id"] == "NCT1" and cparams["ticker"] == "ACME"
    assert cparams["expected_date"] == TODAY + datetime.timedelta(days=90)
    assert len(conn.executed) == 2 and conn.commits == 1


def test_write_to_db_reports_zero_when_row_exists_today(monkeypatch: pytest.MonkeyPatch) -> None:
    sig, conn, _ = _signal(monkeypatch, [_trial("NCT1")], {"market_cap_mm": 500.0})
    conn.signal_exists = True
    assert sig.write_to_db(sig.generate()) == 0


def test_storage_regime_maps_unknown_labels() -> None:
    assert ts._storage_regime("trending") == "UNKNOWN"
    assert ts._storage_regime("growth") == "GROWTH"
    assert ts._storage_regime(None) == "UNKNOWN"


# ── run_daily ─────────────────────────────────────────────────────────────


def test_run_daily_returns_counts(monkeypatch: pytest.MonkeyPatch) -> None:
    created: dict[str, Any] = {}

    class FakeSignal:
        def __init__(self, db_config: dict, engine: Any) -> None:
            created.update(db_config=db_config, engine=engine)
            self.stats = {"trials": 10, "skipped_non_industry": 6, "skipped_unresolved": 1,
                          "skipped_cap_gate": 1, "cap_unknown": 1, "scored": 2, "deduped": 0}
            self.closed = False
            self.fetch_incomplete = None

        def generate(self, top_n: int) -> list[Any]:
            created["top_n"] = top_n
            return [MagicMock(signal_type="BUY"), MagicMock(signal_type="WATCHLIST")]

        def write_to_db(self, results: list[Any]) -> int:
            return len(results)

        def close(self) -> None:
            created["closed"] = True

    monkeypatch.setattr(ts, "TrialGemSignal", FakeSignal)
    engine = MagicMock()
    engine.url = MagicMock(host="db.local", port=5433, database="griddb", username="grid", password="pw")
    out = ts.run_daily(engine)
    assert out["status"] == "SUCCESS" and out["scored"] == 2 and out["written"] == 2
    assert out["buy"] == 1 and out["watchlist"] == 1 and out["avoid"] == 0
    assert out["skipped_non_industry"] == 6 and out["cap_unknown"] == 1
    assert created["top_n"] == ts.RUN_DAILY_TOP_N == 60 and created["engine"] is engine and created["closed"]
    assert created["db_config"] == {"host": "db.local", "port": 5433, "dbname": "griddb", "user": "grid", "password": "pw"}


def test_run_daily_failure_returns_failed_dict(monkeypatch: pytest.MonkeyPatch) -> None:
    class Boom:
        def __init__(self, **kwargs: Any) -> None:
            raise RuntimeError("no db")

    monkeypatch.setattr(ts, "TrialGemSignal", Boom)
    out = ts.run_daily(MagicMock(url=None))
    assert out["status"] == "FAILED" and out["written"] == 0 and "no db" in out["error"]


# ── wiring pins ───────────────────────────────────────────────────────────


def test_back_compat_aliases_point_at_the_resolver() -> None:
    import grid.signals.sponsor_resolver as sr

    assert ts._resolve_ticker_sec is sr.resolve_ticker_sec
    assert ts._load_sec_tickers is sr._load_sec_tickers
    assert not hasattr(ts, "AV_KEY")  # Alpha Vantage path removed


def test_hermes_registry_schedules_trial_signal_after_the_ingestor() -> None:
    from scripts import hermes_operator as ho

    entry = ho._SOURCE_REGISTRY["trial_signal"]
    assert entry == {"mod": "grid.signals.trial_signal", "fn": "run_daily", "interval_h": 24}
    assert ho._SOURCE_REGISTRY["trial_ingestor"]["interval_h"] == 24
    keys = list(ho._SOURCE_EXTRAS)
    assert keys.index("trial_ingestor") < keys.index("trial_signal") < keys.index("small_cap_enrichment")
    # _FunctionPuller injects the engine by parameter name
    assert "engine" in inspect.signature(ts.run_daily).parameters


# ── NUMERIC(5,4) score columns never receive months ───────────────────────


def test_cash_runway_score_is_the_unit_component_not_months(monkeypatch: pytest.MonkeyPatch) -> None:
    """A 37-month runway written into cash_runway_score overflowed NUMERIC(5,4) and dropped the row."""
    sig, conn, _ = _signal(monkeypatch, [_trial("NCT1")], {"market_cap_mm": 500.0, "cash_runway_months": 37.0})
    results = sig.generate()
    assert results[0].cash_runway_months == 37.0
    assert results[0].cash_runway_score == 1.0  # min(1, 37 / 24)
    sig.write_to_db(results, run_id="t")
    _, params = conn.executed[0]
    assert params["cash_runway_months"] == 37.0
    assert 0.0 <= params["cash_runway_score"] <= 1.0 and params["cash_runway_score"] == 1.0

    sig, conn, _ = _signal(monkeypatch, [_trial("NCT2")], {"market_cap_mm": 500.0, "cash_runway_months": 6.0})
    results = sig.generate()
    assert results[0].cash_runway_score == 0.25
    sig.write_to_db(results, run_id="t")
    assert conn.executed[0][1]["cash_runway_score"] == 0.25


@pytest.mark.parametrize(
    "value,expected",
    [(0.25, 0.25), (37.0, 1.0), (-3, 0.0), (None, 0.5), ("abc", 0.5), (float("nan"), 0.5), ("0.7", 0.7), (0.123456, 0.1235)],
)
def test_unit_score_clamps_into_the_numeric_5_4_range(value: Any, expected: float) -> None:
    assert ts._unit_score(value) == expected


def test_write_to_db_refreshes_the_same_day_row_instead_of_skipping(monkeypatch: pytest.MonkeyPatch) -> None:
    """The morning cap-unknown WATCHLIST row must be replaced by the post-enrichment score."""
    sig, conn, _ = _signal(monkeypatch, [_trial("NCT1")], {"market_cap_mm": 500.0, "cash_runway_months": 12.0})
    conn.signal_exists = True
    results = sig.generate()
    assert sig.write_to_db(results, run_id="t2") == 0
    sqls = [s for s, _ in conn.executed]
    assert "INSERT INTO trial_signals" in sqls[0]
    assert "UPDATE trial_signals SET" in sqls[1] and "created_at >= CURRENT_DATE" in sqls[1]
    _, uparams = conn.executed[1]
    assert uparams["nct_id"] == "NCT1" and uparams["ticker"] == "ACME" and uparams["run_id"] == "t2"
    assert uparams["market_cap_mm"] == 500.0 and uparams["cash_runway_months"] == 12.0 and uparams["cash_runway_score"] == 0.5
    assert sig.stats["updated"] == 1
    # calendar row still attempted after the refresh
    assert "INSERT INTO catalyst_calendar" in sqls[2]

    # Fresh row -> insert only, no update statement, updated == 0.
    sig, conn, _ = _signal(monkeypatch, [_trial("NCT2")], {"market_cap_mm": 500.0})
    assert sig.write_to_db(sig.generate(), run_id="t3") == 1
    assert not any("UPDATE trial_signals" in s for s, _ in conn.executed) and sig.stats["updated"] == 0


# ── an unknown runway is stored as unknown, with a reason ─────────────────


@pytest.mark.parametrize(("profile", "why"), [
    (None, "cash_runway_unknown_not_enriched"),
    ({"market_cap": 5e8}, "cash_runway_unknown_not_enriched"),
    ({"market_cap": 5e8, "enriched_at": "2026-12-22", "quarterly_burn": 3e7}, "cash_runway_unknown_no_cash_figure"),
    ({"market_cap": 5e8, "enriched_at": "2026-12-22", "cash": 1e8}, "cash_runway_unknown_no_burn_figure"),
])
def test_an_unknown_runway_is_null_with_a_reason_not_a_neutral_half(
    monkeypatch: pytest.MonkeyPatch, profile: dict[str, Any] | None, why: str,
) -> None:
    """0.5 stored for "unknown" passed the board's >= 0.4 floor as if it were 12 months of cash."""
    sig, conn, _ = _signal(monkeypatch, [_trial()], None, rows={"FROM company_profiles": (profile,)} if profile else {})
    monkeypatch.setattr(ts, "_fmp_api_key", lambda: "")
    [result] = sig.generate()
    assert result.cash_runway_score is None and result.cash_runway_months is None
    assert [f for f in result.red_flags if "runway" in f] == [why]
    assert sig.stats["runway_unknown"] == 1
    sig.write_to_db([result], run_id="t")
    params = conn.executed[-2][1]
    assert params["cash_runway_score"] is None and why in params["red_flags"]

    known, _conn, _ = _signal(monkeypatch, [_trial()], {"market_cap_mm": 500.0, "cash_runway_months": 12.0})
    [known_result] = known.generate()
    # The total is unchanged: unknown still counts as the neutral 0.5 in it.
    assert known_result.trial_strength_score == result.trial_strength_score
    assert not [f for f in known_result.red_flags if "runway" in f] and known.stats["runway_unknown"] == 0


def test_a_company_that_burns_no_cash_has_the_full_runway_score(monkeypatch: pytest.MonkeyPatch) -> None:
    profile = {"market_cap": 5e8, "enriched_at": "2026-12-22", "cash": 1e8, "quarterly_burn": 0.0}
    sig, _conn, _ = _signal(monkeypatch, [_trial()], None, rows={"FROM company_profiles": (profile,)})
    monkeypatch.setattr(ts, "_fmp_api_key", lambda: "")
    [result] = sig.generate()
    assert (result.cash_runway_score, result.cash_runway_months) == (1.0, None)
    assert not [f for f in result.red_flags if "runway" in f] and sig.stats["runway_unknown"] == 0


NO_CASH, NO_BURN = "cash_runway_unknown_no_cash_figure", "cash_runway_unknown_no_burn_figure"


@pytest.mark.parametrize("figures,months,no_burn,missing", [
    # The stored pair decides; a month count that disagrees with it is older.
    ({"cash": 3e7, "quarterly_burn": 3e7, "cash_runway_months": 18.0}, 3.0, False, None),
    ({"cash": 1e8, "quarterly_burn": 0.0, "cash_runway_months": 18.0}, None, True, None),
    # Without both figures the stored month count is all there is.
    ({"cash": 3e7, "cash_runway_months": 18.0}, 18.0, False, None),
    ({"cash_runway_months": 18.0}, 18.0, False, None),
    # No burn, but no cash figure either: unknown, not 18 months and not "burns no cash".
    ({"quarterly_burn": 0.0, "cash_runway_months": 18.0}, None, False, NO_CASH),
    # A bool is not a figure, so it is missing: neither 0 nor 1.
    ({"cash": False, "quarterly_burn": 3e7}, None, False, NO_CASH),
    ({"cash": True, "quarterly_burn": False}, None, False, NO_CASH),
    ({"cash": 3e7, "quarterly_burn": False}, None, False, NO_BURN),
    ({"cash": 3e7, "quarterly_burn": True, "cash_runway_months": True}, None, False, NO_BURN),
    ({"cash_runway_months": False}, None, False, NO_CASH),
    ({}, None, False, NO_CASH),
])
def test_figures_that_disagree_or_are_missing(
    monkeypatch: pytest.MonkeyPatch, figures: dict, months: float | None, no_burn: bool, missing: str | None,
) -> None:
    sig, _ = _company(monkeypatch, {"company_profiles": ({"market_cap": 5e8, "enriched_at": "2026-12-22", **figures},)})
    data = sig._fetch_company_data("ACME")
    assert (data["cash_runway_months"], data["no_cash_burn"], data["cash_runway_missing"]) == (months, no_burn, missing)


@pytest.mark.parametrize("figures", [
    {"cash": 0.0, "quarterly_burn": 3e7},
    {"cash": 0.0, "quarterly_burn": 3e7, "cash_runway_months": 0.0},
    {"cash": 0.0},                                                       # burn unknown: still nothing to spend
    {"cash": 0.0, "quarterly_burn": 0.0},                                # not "burns no cash", there is none
    {"cash": 1e3, "quarterly_burn": 3e7, "cash_runway_months": 0.0},     # a few hours of cash, rounded to 0
    {"cash": 1e3, "cash_runway_months": 0.0},                            # only the stored month count says so
    {"cash": 0.0, "quarterly_burn": 3e7, "cash_runway_months": 18.0},    # the months are from before the cash ran out
    {"cash": 0.0, "cash_runway_months": 18.0},
    {"cash": 0.0, "quarterly_burn": 0.0, "cash_runway_months": 18.0},
])
def test_zero_cash_is_zero_months_and_blocks_the_trial_route(monkeypatch: pytest.MonkeyPatch, figures: dict[str, float]) -> None:
    from intelligence.long_plays import trial_route_block

    profile = {"market_cap": 5e8, "enriched_at": "2026-12-22", **figures}
    sig, conn, _ = _signal(monkeypatch, [_trial()], None, rows={"FROM company_profiles": (profile,)})
    monkeypatch.setattr(ts, "_fmp_api_key", lambda: "")
    data = sig._fetch_company_data("ACME")
    assert (data["cash"], data["quarterly_burn"]) == (figures["cash"], figures.get("quarterly_burn"))
    [result] = sig.generate()
    assert (result.cash_runway_score, result.cash_runway_months) == (0.0, 0.0)
    assert not [f for f in result.red_flags if "runway" in f] and sig.stats["runway_unknown"] == 0
    sig.write_to_db([result], run_id="t")
    params = conn.executed[-2][1]
    assert (params["cash_runway_score"], params["cash_runway_months"]) == (0.0, 0.0)
    assert trial_route_block(
        signal_type="BUY", signal_age_days=1.0, cash_runway_score=params["cash_runway_score"], catalyst_days_out=90.0,
    ) == "cash_runway_score 0.00 below 0.4"

    # The total counts the 0, not the neutral 0.5 of an unknown runway.
    unknown, _conn, _ = _signal(monkeypatch, [_trial()], {"market_cap_mm": 500.0})
    assert result.trial_strength_score < unknown.generate()[0].trial_strength_score
