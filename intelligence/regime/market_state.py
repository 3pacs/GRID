"""Daily market-state record: named state variables, each read against its own trailing baseline.

Anik, 2026-11-13: the market is conditional ("we need to know the regime and state of the market, if there was news
or no news ... its fluid, not black and white"), and every state variable "needs a baseline to go up or down from".
This record is the shared, machine-readable answer: one row per day, every variable reported as a value, its
trailing median, a robust z, a percentile and a label (``intelligence/regime/baseline.py``, rule trailing-robust/1).

It sits beside ``intelligence/regime/state_vector.py`` rather than changing it: the analog engine and the regime
classifier depend on that module's 24 dimensions and its mean/std normalisation. The SPY price read is shared
(``state_vector._fetch_spy_prices``); every other input is read here with its own declared publication lag.

Availability contract (``as_of`` = end of that UTC day), same as state_vector:

* Every series is read through ``store.observations.read_window_known_at``: an observation counts only if it was
  pulled by ``as_of`` or, for backfilled history, its :data:`LAGS` entry puts its release on or before ``as_of``.
  Lags are deliberately late. Backfilled history is revised vintage, not first release.
* A variable's baseline is its own previous observations (strictly before the one read), so a value never
  standardizes against itself or against anything later.
* A variable without enough known history is reported ``unavailable`` with the reason, never guessed.

Scheduled economic events come from ``config/econ_release_dates.json`` (official release dates: BLS / BEA / Fed;
regenerate with ``scripts/build_econ_release_dates.py``). A release date is public long before the release, so the
calendar has no availability lag.

News comes from the daily newspaper-based uncertainty indexes (USEPUINDXD, WLEMUINDXD), read from ALFRED vintages
(``store/fred_vintages.py``) as FRED showed them on each day, because they are revised for weeks after first print.
``news_shock`` reports elevated uncertainty and calendar co-occurrence without attributing a shock.

DIX is GRID's ``finra:dix_sp500`` series (``ingestion/altdata/finra_dix.py``). Dealer gamma comes from
``dealer_gex_daily`` (``physics/dealer_gex_daily.py``), whose SPY history starts with registered option captures on
2026-09-26; until it has a baseline's worth of sessions it is reported ``no_baseline`` with its value, and
``gamma_state`` gives the regime and flip. Release and earnings surprises are listed in :data:`PENDING`.

The policy path (market-state/3) is the expected upper bound of the fed funds target after the next FOMC meeting,
priced from every strike of the Kalshi KXFED ladder (``intelligence/regime/policy_path.py``; known by each row's
availability clock only), with its 5-session change inside one meeting's contract and the move it prices against
FRED's DFEDTARU. It is read only from the session's own pre-open snapshot: an older ladder is stale, never reused.
``policy_response`` describes VIX stress beside how far the front end (2-year yield, that path) repriced over one
window, every leg taken at the same XNYS closes: Neon's PRFD "is the Fed put alive?" composite with only the legs
Codex's triage admitted, kept descriptive (front-end repricing does not identify a policy response or its cause). It
is research tracking for #1311, ``unknown`` whenever a leg is not ``ok`` or the legs' windows differ, and nothing
reads it to decide.

The ``sectors`` group (market-state/6, #1417; ``intelligence/regime/desk_sectors.py``) is the desk's sector layer
(desk-sector-state/1), read from its SQLite row with the row's ``computed_at`` as the knowledge time: only the row for
``as_of`` or the session before, known by the cutoff. The file comes from ``GRID_DESK_STATE_DB``; without it, or
without a usable row, the group is ``unavailable`` with the reason and the record still builds.

A provisional record computed at the session's close (#1312) is display only and has its own table and store
functions at the end of this module; :func:`store_market_state` refuses one. It is computed with ``known_by`` (the
session's close): every read is cut at that instant instead of the end of ``as_of``. Without ``known_by`` nothing
changes.
"""

from __future__ import annotations

import hashlib
import json
from bisect import bisect_left, bisect_right
from collections import Counter
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import numpy as np
import pandas as pd
from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

from intelligence.regime import desk_sectors as DS
from intelligence.regime import flow_calendar as FC
from intelligence.regime import policy_path as PP
from intelligence.regime import treasury_calendar as TC
from intelligence.regime.baseline import BASELINE_RULE, standardize_last, window_for
from store.observations import MixedSourceError, PublicationLag, read_splits, read_window_known_at

# market-state/2 = market-state/1 plus freshness (#1303): an input older than its maximum age reads ``stale``, not ok.
# market-state/3 = market-state/2 plus the policy-path variables (2-year yield change, the Kalshi KXFED path at the
# next FOMC meeting and its same-contract change, the priced move against DFEDTARU) and the ``policy_response`` block
# (Neon's PRFD "is the Fed put alive?" composite, VIX + front-end legs only, research tracking, #1311).
# market-state/4 = market-state/3 plus two cross-asset state variables (#1311): the variance risk premium (VIX squared
# minus SPY's trailing realized variance) and the 60-session stock-bond return correlation (SPY against TLT). Breadth
# is listed in PENDING until a known-at constituent price panel exists.
# market-state/5 = market-state/4 plus the ``flow_events`` block (#1310, intelligence/regime/flow_calendar.py): the
# rule-derived market-flow dates (monthly expiry, quad witching, VIX expiry, month and quarter end, exchange holidays
# and half-days), the FOMC blackout window and how far each release list runs. ``events`` is unchanged.
# market-state/6 = market-state/5 plus the ``sectors`` group (#1417, intelligence/regime/desk_sectors.py): the desk's
# sector layer (desk-sector-state/1) read as an input, with the desk row's computed_at as its knowledge time. Only the
# sector curves, phases and leadership are kept; the Fed balance-sheet phase, the VIX third and the release calendar
# it repeats are dropped (this record is the authority for them). No reader uses the group yet.
# market-state/7 = market-state/6 plus the ``treasury_events`` block (#1310, intelligence/regime/treasury_calendar.py):
# the scheduled Treasury borrowing-estimate and quarterly refunding days, from Treasury's published schedule entered
# by hand; day only, and only in a record dated after the day of entry. ``events`` and ``flow_events`` are unchanged.
# market-state/8 = market-state/7 plus ``breadth`` (#1311): the share of S&P 500 members above their 50-session
# average (features/true_breadth.py), from the members' stored TIINGO adjusted closes read known-at and put on the
# pinned XNYS sessions. One receipt covers the whole member panel (``source_lineage["member_panel"]``). The member
# list is a current view, and the receipt says so.
RECORD_RULE = "market-state/8"
FRESHNESS_RULE = "max-age/1"

# ── Publication lags (modeled availability for backfilled history; late on purpose) ──
_NEXT_BD = PublicationLag(1, "business", "posted the next business day (FRED daily / Cboe close / FINRA evening file)")
_EMPSIT = PublicationLag(
    42, "calendar",
    "BLS Employment Situation: conservative proxy; documented shutdown releases override it",
    release_overrides=(
        (date(2013, 9, 1), date(2013, 10, 22)),
        (date(2013, 10, 1), date(2013, 11, 8)),
        (date(2025, 9, 1), date(2025, 11, 20)),
        (date(2025, 10, 1), date(2025, 12, 16)),
        (date(2025, 11, 1), date(2025, 12, 16)),
    ),
)
_UNRATE = PublicationLag(
    _EMPSIT.days, _EMPSIT.unit, _EMPSIT.basis + "; October 2025 household survey not collected",
    release_overrides=tuple(o for o in _EMPSIT.release_overrides if o[0] != date(2025, 10, 1)),
    unpublished_dates=frozenset({date(2025, 10, 1)}),
)
LAGS: dict[str, PublicationLag | None] = {
    "CBOE:VIX": _NEXT_BD,
    "CBOE:VIX3M": _NEXT_BD,
    "BAMLH0A0HYM2": _NEXT_BD,
    "BAMLC0A0CM": _NEXT_BD,
    "T10Y2Y": _NEXT_BD,
    "DFF": _NEXT_BD,
    "T5YIE": _NEXT_BD,
    "RRPONTSYD": _NEXT_BD,
    "WALCL": PublicationLag(3, "calendar", "Fed H.4.1: Wednesday level released Thursday 16:30 ET"),
    "WTREGEN": PublicationLag(3, "calendar", "Fed H.4.1: Wednesday level released Thursday 16:30 ET"),
    "ICSA": PublicationLag(6, "calendar", "DOL weekly claims, the following Thursday (Friday after a holiday)"),
    "UNRATE": _UNRATE,
    "PAYEMS": _EMPSIT,
    "CPIAUCSL": PublicationLag(
        50, "calendar", "BLS CPI, mid next month; shutdown releases override it",
        release_overrides=((date(2013, 9, 1), date(2013, 10, 30)), (date(2025, 9, 1), date(2025, 10, 24))),
        unpublished_dates=frozenset({date(2025, 10, 1)}),
    ),
    "INDPRO": PublicationLag(50, "calendar", "Fed G.17, ~15th-18th of the next month"),
    "UMCSENT": PublicationLag(60, "calendar", "UMich sentiment as posted to FRED"),
    "finra:short_volume_agg:market_ratio": _NEXT_BD,
    "finra:dix_sp500": _NEXT_BD,
    "DGS2": _NEXT_BD,
    "DFEDTARU": _NEXT_BD,
    # Long-Treasury ETF, split/dividend-adjusted, TIINGO only: yfinance's YF:TLT:close holds wrong-instrument rows
    # (TLT 414.95 = GLD's price around 2026-03-30; intelligence/regime/episode_matcher.py). Late on purpose: next day.
    "YF:TLT:adj_close": _NEXT_BD,
}
SOURCES: dict[str, str] = {"CBOE:VIX": "CBOE", "CBOE:VIX3M": "CBOE", "YF:TLT:adj_close": "TIINGO"}

# Inputs a later record version adds; listed in every record so a reader sees what is not there yet.
PENDING: dict[str, str] = {
    "release_surprise": "actual minus consensus per scheduled release; GRID has no consensus source yet",
    "earnings_surprise": "mega-cap EPS actual vs estimate (FMP), read point in time",
}


@dataclass(frozen=True)
class VarSpec:
    name: str
    group: str
    cadence: str                       # baseline window class (intelligence.regime.baseline.WINDOWS)
    build: Callable[["_Reads"], pd.Series]
    unit: str
    note: str = ""


def raw_selection_receipt(observations: list, selected: pd.Series, *, series_id: str,
                          as_of: date, start: date, status: str = "read",
                          as_of_ts: datetime | None = None, lag: PublicationLag | None = None,
                          source: str | None = None) -> dict[str, Any]:
    """Hash exactly the finite, date-collapsed raw inputs consumed, including their clocks.

    This is a selection fingerprint, not immutable byte custody or PIT qualification.
    No arbitrary raw_payload is copied. Modeled publication dates remain modeled.
    ``as_of_ts`` (the provisional record's cutoff, #1312) is recorded only when the read was cut at an instant.
    ``lag`` and ``source`` name the read's own policy when it isn't the one in :data:`LAGS` and :data:`SOURCES`.
    """
    lag = lag if lag is not None else LAGS.get(series_id)
    by_date = {o.obs_date: o for o in observations if o.value is not None}
    rows = []
    for d in selected.index:
        o = by_date[d]
        rows.append({"series_id": o.series_id, "obs_date": o.obs_date.isoformat(),
                     "value": float(selected.loc[d]), "source": o.source,
                     "pull_timestamp": o.pull_timestamp.isoformat() if o.pull_timestamp else None,
                     "known_at": o.known_at.isoformat() if o.known_at else None,
                     "known_at_basis": o.known_at_basis})
    encoded = json.dumps(rows, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    bases = Counter(row["known_at_basis"] or "unknown" for row in rows)
    cut = {"as_of_ts": as_of_ts.isoformat()} if as_of_ts is not None else {}
    return {"schema": "market-state-raw-selection/1", "status": status,
            "series_id": series_id, "as_of": as_of.isoformat(), **cut, "start": start.isoformat(),
            "source_filter": source if source is not None else SOURCES.get(series_id),
            "publication_policy": {**asdict(lag),
                "release_overrides": [[a.isoformat(), b.isoformat()] for a, b in lag.release_overrides],
                "unpublished_dates": sorted(d.isoformat() for d in lag.unpublished_dates)}
                if lag is not None else None,
            "rows": len(rows), "selected_rows_sha256": hashlib.sha256(encoded).hexdigest(),
            "row_hash_fields": ["series_id", "obs_date", "value", "source", "pull_timestamp",
                                "known_at", "known_at_basis"],
            "first_obs_date": rows[0]["obs_date"] if rows else None,
            "latest_observation": rows[-1] if rows else None,
            "known_at_basis_counts": dict(sorted(bases.items())),
            "missing_pull_timestamps": sum(row["pull_timestamp"] is None for row in rows),
            "source_names": sorted({row["source"] for row in rows if row["source"]}),
            "pit_qualified": False,
            "limitation": "fingerprint only; modeled lag cannot reconstruct revised vintages"}


def _plain(x: Any) -> Any:
    """A stored cell for a receipt row: ISO clocks and days, floats, and a non-finite number by its name."""
    if x is None or isinstance(x, (str, bool)):
        return x
    if isinstance(x, (date, datetime)):
        return x.isoformat()
    v = float(x)
    return v if np.isfinite(v) else str(v)


def table_selection_receipt(rows: list[dict[str, Any]], *, schema: str, clock: str, as_of: date,
                            known_by: datetime | None, limitation: str,
                            mutable: tuple[str, ...] = ()) -> dict[str, Any]:
    """Fingerprint of the rows one table read used, with the write clock its table keeps (``clock``) (#1191).

    ``rows`` are in the read's own order, oldest first; the last is reported in full. ``written_after_as_of`` counts
    rows whose clock is past the end of ``as_of``'s UTC day: a record computed later than that day used them, so
    they are not evidence of what GRID held then. A clock that is absent or malformed is None and counts in
    ``unknown_clocks``. ``selected_rows_sha256`` covers every field the read used. ``mutable`` names fields the store
    changes in place; ``stable_rows_sha256`` leaves them out, so the same versions can be recognized later.
    Like :func:`raw_selection_receipt` it is a fingerprint, not custody.
    """
    end = datetime.combine(as_of + timedelta(days=1), time(0), tzinfo=timezone.utc)
    clocks = [r[clock] for r in rows]
    plain = [{k: _plain(v) for k, v in r.items()} for r in rows]

    def sha(items: list[dict[str, Any]]) -> str:
        encoded = json.dumps(items, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
        return hashlib.sha256(encoded).hexdigest()

    stable = {"stable_rows_sha256": sha([{k: v for k, v in r.items() if k not in mutable} for r in plain]),
              "mutable_fields": list(mutable)} if mutable else {}
    known = [c for c in clocks if c is not None]
    return {"schema": schema, "status": "read", "as_of": as_of.isoformat(),
            **({"known_by": known_by.isoformat()} if known_by is not None else {}),
            "rows": len(rows), "selected_rows_sha256": sha(plain), **stable,
            "row_hash_fields": sorted(plain[0]) if plain else [], "clock": clock,
            "latest_row": plain[-1] if plain else None,
            "newest_clock": max(known).isoformat() if known else None,
            "unknown_clocks": len(clocks) - len(known), "written_after_as_of": sum(c >= end for c in known),
            "pit_qualified": False, "limitation": limitation}


def _receipt_or_reason(build: Callable[[], dict[str, Any]], what: str) -> dict[str, Any]:
    """A receipt describes a read that already happened, so failing to build one never changes the values."""
    try:
        return build()
    except Exception as exc:
        log.warning("market_state: {w} receipt failed: {e}", w=what, e=str(exc))
        return {"status": "receipt_failed", "reason": f"error: {type(exc).__name__}", "pit_qualified": False}


class _Reads:
    """Known-at reads for one ``as_of``, memoized per series.

    ``known_by`` (the provisional record's availability cutoff, #1312) cuts every read at that instant, each on the
    clock its store keeps: raw_series ``pull_timestamp`` (no modeled path), fred_vintages ``fetched_at``
    (intervals rebuilt from the versions known then, since ``realtime_end`` is extended in place) and
    dealer_gex_daily ``created_at``. Resolved ``spy_full`` is not read, because ``resolved_series`` has no write
    clock; SPY comes from ``YF:SPY:close``. Without ``known_by`` every read is the decision record's own
    end-of-``as_of`` read, unchanged.
    """

    def __init__(self, engine: Engine, as_of: date, lookback_days: int, known_by: datetime | None = None,
                 membership_path: Path | None = None) -> None:
        self.engine, self.as_of, self.lookback_days = engine, as_of, lookback_days
        self.membership_path = membership_path
        self.member_lineage: dict[str, Any] | None = None
        self.known_by = known_by.astimezone(timezone.utc) if known_by is not None else None
        self._memo: dict[str, Any] = {}
        self.kxfed_lineage: dict[str, Any] | None = None
        self.spy_basis: str | None = None
        self.first_print_obs: dict[str, date | None] = {}
        self.raw_lineage: dict[str, dict[str, Any]] = {}
        self.vintage_lineage: dict[str, dict[str, Any]] = {}
        self.gex_lineage: dict[str, Any] | None = None
        self.spy_lineage: dict[str, Any] | None = None

    def series(self, series_id: str) -> pd.Series:
        if series_id not in self._memo:
            start = self.as_of - timedelta(days=self.lookback_days)
            status = "read"
            try:
                with self.engine.connect() as conn:
                    obs = read_window_known_at(conn, series_id, as_of=self.as_of, lag=LAGS.get(series_id),
                                               source=SOURCES.get(series_id), start=start, **self._cut_kw())
            except MixedSourceError as exc:
                log.warning("market_state: {s} is mixed-source, skipped: {e}", s=series_id, e=str(exc))
                obs = []
                status = "refused_mixed_source"
            s = pd.Series({o.obs_date: o.value for o in obs if o.value is not None}, dtype=float).sort_index()
            self._memo[series_id] = s[np.isfinite(s.to_numpy())] if len(s) else s
            self.raw_lineage[series_id] = raw_selection_receipt(
                obs, self._memo[series_id], series_id=series_id, as_of=self.as_of, start=start, status=status,
                **self._cut_kw())
        return self._memo[series_id]

    def _cut_kw(self) -> dict[str, datetime]:
        """``as_of_ts`` only when the reads are cut, so the decision record's calls stay exactly as they were."""
        return {"as_of_ts": self.known_by} if self.known_by is not None else {}

    def kxfed(self) -> list[PP.Snapshot]:
        """Every Kalshi KXFED row available before the end of ``as_of`` (or by ``known_by``), priced from its ladder.

        Known-at is the row's availability clock only (``PP.row_clock``: the writer's acquisition clock plus a commit
        grace, or pull_timestamp plus the legacy span for rows written in one long transaction; a proxy, since no row
        records its commit, so the lineage lists it as unqualified); the row's ``value`` column is never read. The clock is compared here rather than in SQL so SQLite tests and Postgres agree.
        """
        if "__kxfed__" not in self._memo:
            cutoff = self.known_by or datetime.combine(self.as_of + timedelta(days=1), time(0), tzinfo=timezone.utc)
            start = self.as_of - timedelta(days=KXFED_LOOKBACK_DAYS)
            snaps: list[PP.Snapshot] = []
            try:
                with self.engine.connect() as conn:
                    rows = conn.execute(_KXFED_SQL, {"src": PP.KALSHI_SOURCE, "pat": PP.KXFED_PREFIX + "%",
                                                     "a": start, "b": self.as_of}).fetchall()
                for sid, od, ts, payload in rows:
                    pulled = _instant(ts)
                    if pulled is None:
                        continue
                    obs = od if isinstance(od, date) else date.fromisoformat(str(od)[:10])
                    snap = PP.snapshot_from_row(str(sid), obs, pulled, payload)
                    if PP.known_by(snap, cutoff, inclusive=self.known_by is not None):
                        snaps.append(snap)
            except Exception as exc:
                log.warning("market_state: KXFED rows unreadable: {e}", e=str(exc))
                snaps = []
            self._memo["__kxfed__"] = snaps
            self.kxfed_lineage = PP.selection_receipt(snaps, as_of=self.as_of, cutoff=cutoff,
                                                      inclusive=self.known_by is not None)
        return self._memo["__kxfed__"]

    def policy_path(self) -> PP.PolicyPath:
        if "__path__" not in self._memo:
            _, _, days, _ = xnys_sessions()
            start = self.as_of - timedelta(days=KXFED_LOOKBACK_DAYS)
            window = [d for d in days if start <= d <= self.as_of]
            self._memo["__path__"] = PP.path_series(self.kxfed(), window)
        return self._memo["__path__"]

    def vintages(self, series_id: str) -> pd.DataFrame:
        """ALFRED vintage rows (store/fred_vintages.py) for observations in the lookback, published by as_of."""
        key = "__vint__" + series_id
        if key not in self._memo:
            from store import fred_vintages as FV

            cut = {"fetched_by": self.known_by} if self.known_by is not None else {}
            try:
                df = FV.load(self.engine, series_id, self.as_of - timedelta(days=NEWS_LOOKBACK_DAYS), self.as_of,
                             self.as_of, with_fetched_at=True, **cut)
                self.vintage_lineage[series_id] = _receipt_or_reason(lambda: self._vintage_receipt(df), series_id)
            except Exception as exc:  # table absent before the first fetch
                log.warning("market_state: no vintages for {s}: {e}", s=series_id, e=str(exc))
                df = pd.DataFrame(columns=["obs_date", "realtime_start", "realtime_end", "value"])
                self.vintage_lineage[series_id] = {"status": "unreadable", "reason": f"error: {type(exc).__name__}",
                                                   "pit_qualified": False}
            self._memo[key] = df
        return self._memo[key]

    def _vintage_receipt(self, df: pd.DataFrame) -> dict[str, Any]:
        # realtime_end picks which version was live on a day, so it is part of what this read used.
        fields = ["obs_date", "realtime_start", "realtime_end", "value", "fetched_at"]
        used = df.sort_values(["obs_date", "realtime_start"])
        rows = [dict(zip(fields, r)) for r in zip(*(used[f].tolist() for f in fields))]
        return table_selection_receipt(
            rows, schema="market-state-vintage-selection/1", clock="fetched_at", as_of=self.as_of,
            known_by=self.known_by, mutable=("realtime_end",),
            limitation="realtime_end is the stored end, which a refresh extends in place, or under a cutoff the end "
                       "rebuilt from the versions known then. Fingerprint only")

    def gex_rows(self) -> pd.DataFrame:
        """``dealer_gex_daily`` SPY rows up to as_of. A row for day d comes from a capture completed by the end of d
        (``physics/dealer_gex_daily.py``), so it is known at the end of d."""
        if "__gex__" not in self._memo:
            params = {"t": "SPY", "a": self.as_of - timedelta(days=self.lookback_days), "b": self.as_of}
            try:
                with self.engine.connect() as conn:
                    stored = [(r[:6], _clock_or_none(r[6])) for r in conn.execute(_GEX_SQL, params).fetchall()]
                if self.known_by is not None:
                    # A row without a creation clock is not known at the cutoff.
                    stored = [(r, t) for r, t in stored if t is not None and t <= self.known_by]
                self.gex_lineage = _receipt_or_reason(lambda: table_selection_receipt(
                    [{**dict(zip(_GEX_COLUMNS, r)), "obs_date": str(r[0])[:10], "created_at": t} for r, t in stored],
                    schema="market-state-dealer-gex-selection/1", clock="created_at", as_of=self.as_of,
                    known_by=self.known_by,
                    limitation="created_at is the row's write clock, not the option capture's own. Fingerprint only"),
                    "dealer_gex_daily")
            except Exception as exc:
                log.warning("market_state: dealer_gex_daily unreadable: {e}", e=str(exc))
                stored = []
                self.gex_lineage = {"status": "unreadable", "reason": f"error: {type(exc).__name__}",
                                    "pit_qualified": False}
            df = pd.DataFrame([r for r, _ in stored], columns=_GEX_COLUMNS)
            df["obs_date"] = [x if isinstance(x, date) else date.fromisoformat(str(x)[:10]) for x in df["obs_date"]]
            self._memo["__gex__"] = df.set_index("obs_date").sort_index() if len(df) else df
        return self._memo["__gex__"]

    def breadth_panel(self) -> pd.DataFrame:
        """``features.true_breadth`` rows for the XNYS sessions of the breadth lookback, from member closes known at
        ``as_of`` (or by ``known_by``).

        Every ticker that was an S&P 500 member on any day of the lookback is read once, as ``YF:<T>:adj_close`` from
        TIINGO only, with the same next-business-day modeled lag as the record's other daily closes. The closes are
        put on the pinned XNYS sessions before anything rolls: a stored row dated a closed day is dropped (and
        counted in the receipt), and a session a ticker has no close for stays empty, so that ticker has no
        50-session average until 50 full sessions follow. ``self.member_lineage`` is the one receipt for the panel.
        """
        if "__breadth__" not in self._memo:
            from features import true_breadth as TB
            from ingestion import sp500_membership as MF
            from ingestion.altdata.finra_dix import Membership

            start = self.as_of - timedelta(days=BREADTH_LOOKBACK_DAYS)
            receipt: dict[str, Any] = {
                "schema": MEMBER_PANEL_SCHEMA, "status": "unreadable", "as_of": self.as_of.isoformat(),
                **({"as_of_ts": self.known_by.isoformat()} if self.known_by is not None else {}),
                "start": start.isoformat(), "series": "YF:<T>:adj_close", "source_filter": MEMBER_CLOSE_SOURCE,
                "publication_policy": asdict(_NEXT_BD) | {"release_overrides": [], "unpublished_dates": []},
                "pit_qualified": False,
            }
            self.member_lineage = receipt
            if self.membership_path is None:
                # The refreshed runtime file when it is sound and not behind the committed one, else the committed
                # file; the receipt says which, and why (ingestion/sp500_membership.py).
                chosen = MF.select()
                raw, doc, which = chosen.raw, chosen.doc, chosen.receipt()
            else:                                   # a caller's own file: read as given, no choice to make
                raw = self.membership_path.read_bytes()
                doc = json.loads(raw)
                which = {"file": self.membership_path.name, "origin": "explicit",
                         "sha256": hashlib.sha256(raw).hexdigest()}
            membership = Membership(doc)
            receipt["membership"] = {
                **which, "version": doc.get("version"),
                "base_date": membership.base_date, "covers_to": membership.covers_to,
                "checked_through": membership.checked_through,
                # How that day was confirmed: the builder's own note (a hand run names the history source only;
                # the daily refresh also names the current list it matched, with both hashes).
                "checked": doc.get("checked") if isinstance(doc.get("checked"), dict) else None,
                "view": "current", "limitation": MEMBERSHIP_LIMITATION,
            }
            _, _, days, calendar_id = xnys_sessions()
            sessions = [d for d in days if start <= d <= self.as_of]
            on_session = set(sessions)
            members = sorted(membership.union(start, self.as_of))
            columns: dict[str, pd.Series] = {}
            digest, bases = hashlib.sha256(), Counter()
            rows = off_rows = 0
            off_dates: set[date] = set()
            from ingestion.tiingo_pull import sp500_tiingo_symbol

            receipt["status"] = "member_closes_unreadable"      # the member file was read; the closes are next
            series = {member: member_series_id(member) for member in members}
            # Splits recorded by the record's own cutoff: the provisional cutoff, or the end of as_of.
            split_cut = self.known_by or datetime.combine(self.as_of + timedelta(days=1), time(0), tzinfo=timezone.utc)
            read: dict[str, list] = {}
            splits: dict[str, list[date]] = {}
            with self.engine.connect() as conn:
                for member, sid in series.items():
                    read[sid] = read_window_known_at(conn, sid, as_of=self.as_of, lag=_NEXT_BD,
                                                     source=MEMBER_CLOSE_SOURCE, start=start, **self._cut_kw())
                    splits[member] = [e.effective_date for e in read_splits(
                        conn, sp500_tiingo_symbol(member), start=start, end=self.as_of, as_of_ts=split_cut)]
            masked: list[list[str]] = []
            jumps: list[list[Any]] = []
            without_jumps: dict[str, pd.Series] = {}
            for member in members:
                sid = series[member]
                kept: dict[date, float] = {}
                for o in read[sid]:
                    if o.value is None:
                        continue
                    if o.obs_date not in on_session:
                        off_rows += 1
                        off_dates.add(o.obs_date)
                        continue
                    kept[o.obs_date] = float(o.value)
                    bases[o.known_at_basis or "unknown"] += 1
                    digest.update(json.dumps(
                        [sid, o.obs_date.isoformat(), float(o.value), o.source,
                         o.pull_timestamp.isoformat() if o.pull_timestamp else None,
                         o.known_at.isoformat() if o.known_at else None, o.known_at_basis],
                        separators=(",", ":")).encode() + b"\n")
                rows += len(kept)
                breaks = basis_breaks(kept, splits[member])
                days_kept = sorted(kept)
                for day, kind in sorted(breaks.items()):
                    if kind == "price_jump":
                        prev = days_kept[days_kept.index(day) - 1]
                        jumps.append([member, day.isoformat(), round(kept[day] / kept[prev], 4)])
                    else:
                        masked.append([member, day.isoformat(), kind])
                primary = {d: v for d, v in kept.items() if breaks.get(d) != "recorded_split"}
                if primary:
                    columns[member] = pd.Series(primary, dtype=float)
                    without_jumps[member] = pd.Series({d: v for d, v in primary.items() if d not in breaks},
                                                      dtype=float)
            tickers_with_rows = sum(1 for sid in series.values() if any(o.value is not None and o.obs_date in on_session
                                                                        for o in read[sid]))
            frame = pd.DataFrame(columns, index=sessions, dtype=float)
            # One snapshot of the member file: the bytes hashed above are the members used below.
            members_on = TB.members_on_snapshot(membership)
            panel = TB.compute_true_breadth_panel(frame, members_on=members_on, as_of=self.as_of, sessions=sessions)
            known = panel.index[panel["pct_above_50ma"].notna()]
            reported = known[-1] if len(known) else None
            jump_estimate = jump_window = None
            if jumps and reported is not None:
                alt = TB.compute_true_breadth_panel(pd.DataFrame(without_jumps, index=sessions, dtype=float),
                                                    members_on=members_on, as_of=reported, sessions=sessions)
                jump_estimate = _breadth_row(alt, reported)
                jump_window = _estimate_difference(panel, alt, reported)
            # A session after the member file's last known day has no members and no value. The receipt, never
            # the variable, also says what breadth would be there had the index not changed since that day.
            carried = None
            try:
                last_known = MF.last_known_day(doc)
            except ValueError:
                last_known = None
            past = [d for d in panel.index if last_known is not None and d > last_known]
            if past:
                def carried_on(d: date) -> Any:
                    return membership.on(d) if d > last_known else members_on(d)

                held = TB.compute_true_breadth_panel(frame, members_on=carried_on, as_of=self.as_of,
                                                     sessions=sessions)
                # The newest such session, with or without a value: its row says which (coverage, reason).
                carried = {"assumes": f"no index change after {last_known.isoformat()}, the member file's "
                                      "last known day; not confirmed",
                           "sessions_past_last_known_day": len(past),
                           "session": _breadth_row(held, past[-1])}
            receipt.update({
                "status": "read", "calendar": calendar_id, "sessions": len(sessions),
                "first_session": sessions[0].isoformat() if sessions else None,
                "last_session": sessions[-1].isoformat() if sessions else None,
                "members_read": len(members), "members_with_rows": tickers_with_rows, "rows": rows,
                "selected_rows_sha256": digest.hexdigest(),
                "row_hash_fields": ["series_id", "obs_date", "value", "source", "pull_timestamp", "known_at",
                                    "known_at_basis"],
                "row_hash_order": "member ticker, then obs_date; one JSON array per line",
                "known_at_basis_counts": dict(sorted(bases.items())),
                "off_session_rows_dropped": {"rows": off_rows,
                                             "newest_dates": [d.isoformat() for d in sorted(off_dates)][-5:]},
                "basis_breaks": {
                    "rule": BASIS_BREAK_RULE, "recorded_split": len(masked), "sessions_removed": masked,
                    "jump_bounds": list(BASIS_JUMP), "price_jump": len(jumps),
                    "unverified_jumps": jumps,
                    "reported_session_with_jumps_also_removed": jump_estimate,
                    "window_with_jumps_also_removed": jump_window,
                    "limitation": "only recorded splits are removed. A jump with no recorded split is kept: if it "
                                  "is an unrecorded split, that ticker is misread for up to 49 sessions; "
                                  "reported_session_with_jumps_also_removed shows breadth with those tickers left "
                                  "unobserved instead, and window_with_jumps_also_removed says how far the two "
                                  "differ on every session read that has a value, the reported one included: "
                                  "more sessions than the baseline is drawn from. A recorded split inside rows "
                                  "that already share one basis is removed all the same. Dividends are not "
                                  "re-based.",
                },
                "latest_session": _breadth_row(panel),
                "reported_session": _breadth_row(panel, reported) if reported is not None else None,
                "unconfirmed_estimate": carried,
            })
            self._memo["__breadth__"] = panel
        return self._memo["__breadth__"]

    def spy(self) -> pd.Series:
        """SPY closes known at ``as_of``, one basis per record.

        The resolved ``spy_full`` feature (state_vector's preferred basis) when it covers the trend window
        (:data:`SPY_NEED_OBS` closes); otherwise whichever of it and the raw ``YF:SPY:close`` (state_vector's
        known-at fallback, ``SPY_CLOSE_LAG``) has more history. state_vector takes ``spy_full`` whenever it is
        non-empty, which left the 200-day distance short of history in mid-2022 (107 closes).
        """
        if "__spy__" not in self._memo:
            from intelligence.regime.state_vector import SPY_CLOSE_LAG, _fetch_resolved_spy_full

            start = self.as_of - timedelta(days=self.lookback_days)
            # Under a cutoff the resolved feature is not read: resolved_series has no write clock, and the resolver
            # stamps release_date with the raw pull date, so a row it wrote after the cutoff looks the same as one
            # written before. YF:SPY:close below has pull timestamps.
            resolved = None if self.known_by is not None else _fetch_resolved_spy_full(self.engine, self.as_of, start)
            resolved = resolved if resolved is not None else pd.Series(dtype=float)
            prices, basis = resolved, ("spy_full" if len(resolved) else None)
            # _fetch_resolved_spy_full answers None both for a failed read and for no closes, so neither is claimed.
            spy_full = ({"status": "not_read", "closes": None} if self.known_by is not None else
                        {"status": "read", "closes": len(resolved)} if len(resolved) else
                        {"status": "unreadable_or_empty", "closes": None})
            yf_close: dict[str, Any] = {"status": "not_read", "closes": None}
            selection = (_receipt_or_reason(lambda: self._resolved_spy_receipt(resolved), "spy_full")
                         if len(resolved) else None)
            if len(resolved) < SPY_NEED_OBS:
                try:
                    with self.engine.connect() as conn:
                        obs = read_window_known_at(conn, "YF:SPY:close", as_of=self.as_of, lag=SPY_CLOSE_LAG,
                                                   source="yfinance", start=start, **self._cut_kw())
                    raw = pd.Series({o.obs_date: o.value for o in obs if o.value is not None}, dtype=float).sort_index()
                except Exception as exc:
                    log.debug("market_state: raw SPY read failed: {e}", e=str(exc))
                    obs, raw = [], pd.Series(dtype=float)
                    yf_close = {"status": "unreadable", "closes": None, "reason": f"error: {type(exc).__name__}"}
                else:
                    yf_close = {"status": "read", "closes": len(raw)}
                if len(raw) > len(resolved):
                    prices, basis = raw, "YF:SPY:close"
                    selection = _receipt_or_reason(lambda: raw_selection_receipt(
                        obs, raw, series_id="YF:SPY:close", as_of=self.as_of, start=start, lag=SPY_CLOSE_LAG,
                        source="yfinance", **self._cut_kw()), "YF:SPY:close")
            self._memo["__spy__"], self.spy_basis = prices, basis
            self.spy_lineage = {"basis": basis, "candidates": {"spy_full": spy_full, "YF:SPY:close": yf_close},
                                "selection": selection}
        return self._memo["__spy__"]

    def _resolved_spy_receipt(self, closes: pd.Series) -> dict[str, Any]:
        """``spy_full`` through the PIT store: its rows carry no write clock, so the receipt says none is known."""
        rows = [{"obs_date": str(d)[:10], "value": float(v), "written_at": None} for d, v in closes.items()]
        return table_selection_receipt(
            rows, schema="market-state-resolved-selection/1", clock="written_at", as_of=self.as_of,
            known_by=self.known_by,
            limitation="resolved_series keeps no write clock, so when GRID stored these closes is unknown")


# ── Transforms (each returns the variable's whole known history, so the baseline reads from it) ──

def _level(series_id: str) -> Callable[[_Reads], pd.Series]:
    return lambda r: r.series(series_id)


def _ratio(a: str, b: str) -> Callable[[_Reads], pd.Series]:
    def f(r: _Reads) -> pd.Series:
        x, y = r.series(a), r.series(b)
        both = pd.concat([x, y], axis=1, join="inner").dropna()
        both = both[both.iloc[:, 1] > 0]
        return (both.iloc[:, 0] / both.iloc[:, 1]).astype(float)
    return f


def _yoy(series_id: str, periods: int = 12) -> Callable[[_Reads], pd.Series]:
    def f(r: _Reads) -> pd.Series:
        s = r.series(series_id)
        return (s / s.shift(periods) - 1.0).dropna()
    return f


def _avg_change(series_id: str, periods: int) -> Callable[[_Reads], pd.Series]:
    def f(r: _Reads) -> pd.Series:
        s = r.series(series_id)
        return (s.diff().rolling(periods).mean()).dropna()
    return f


def _spread(a: str, b: str) -> Callable[[_Reads], pd.Series]:
    def f(r: _Reads) -> pd.Series:
        both = pd.concat([r.series(a), r.series(b)], axis=1, join="inner").dropna()
        return (both.iloc[:, 0] - both.iloc[:, 1]).astype(float)
    return f


def _spy_ma_distance(n: int) -> Callable[[_Reads], pd.Series]:
    def f(r: _Reads) -> pd.Series:
        p = r.spy()
        return (p / p.rolling(n).mean() - 1.0).dropna()
    return f


VRP_WINDOW = 21                 # sessions of SPY returns in the realized variance (about one month, VIX's horizon)
STOCK_BOND_WINDOW = 60          # sessions in the stock-bond return correlation
TREASURY_PRICE = "YF:TLT:adj_close"


def variance_risk_premium(vix: pd.Series, spy: pd.Series, window: int = VRP_WINDOW) -> pd.Series:
    """VIX squared minus SPY's annualized realized variance over the trailing ``window`` close-to-close returns.

    Both legs in squared volatility points (VIX 20 = 400). Realized variance is the mean squared daily log return
    times 252, times 100 squared; it uses returns between consecutive stored closes at or before each date, so it is
    known when that day's close is. The premium is reported on the dates both legs have, each known by then; it is
    not a forecast of the realized variance to come.
    """
    if vix.empty or len(spy) < window + 1:
        return pd.Series(dtype=float)
    p = spy[spy > 0]
    r = np.log(p).diff().dropna()
    rv = (r ** 2).rolling(window, min_periods=window).mean() * 252.0 * 1e4
    both = pd.concat([vix.rename("vix"), rv.rename("rv")], axis=1, join="inner").dropna()
    return (both["vix"] ** 2 - both["rv"]).astype(float)


def stock_bond_correlation(spy: pd.Series, bond: pd.Series, window: int = STOCK_BOND_WINDOW) -> pd.Series:
    """Rolling ``window``-session correlation of SPY and long-Treasury daily returns.

    Returns are taken between consecutive dates on which BOTH closes are known, so the two legs always span the same
    interval. Positive: stocks and bonds move together (an inflation-driven market, bonds do not hedge); negative:
    bonds hedge equity drawdowns (a growth-driven market). A window whose returns are constant has no correlation.
    """
    both = pd.concat([spy.rename("s"), bond.rename("b")], axis=1, join="inner").dropna()
    both = both[(both["s"] > 0) & (both["b"] > 0)]
    if len(both) < window + 1:
        return pd.Series(dtype=float)
    r = both.pct_change().dropna()
    c = r["s"].rolling(window, min_periods=window).corr(r["b"])
    return c[np.isfinite(c.to_numpy())].astype(float)


BREADTH_MA_SESSIONS = 50       # features/true_breadth.py's pct_above_50ma
BREADTH_LOOKBACK_DAYS = 480    # 252 sessions of baseline + the 50-session average + holidays, in calendar days
MEMBER_CLOSE_SOURCE = "TIINGO"
MEMBER_PANEL_SCHEMA = "market-state-member-panel/1"
# A stored member close is on the share basis of the day it was first pulled (docs/reference/PRICE_PANEL_BASIS.md,
# "First-pull semantics"): a later split is not in the earlier rows, and rows backfilled in one pull share that
# pull's basis. So one ticker's closes can change basis inside a 50-session window, and its close would then be
# compared with an average of prices on another basis. basis-break/1: the first session after a RECORDED split
# (YF:<T>:split_factor, any source, known by the record's cutoff) is removed from the panel, which leaves the ticker
# without a 50-session average, and so not observed, until 50 sessions on one basis follow. A close outside
# BASIS_JUMP of the ticker's previous stored close with no recorded split beside it is NOT removed: it may be an
# unrecorded split or a real one-day move, and a real fall is information. Such jumps are listed in the receipt,
# with the breadth that removing them too would give, so a reader sees how much rides on them. Dividends are not
# re-based: the closes behave as unadjusted closes around an ex-dividend date.
# Known limit: closes that change basis one session BEFORE the recorded date keep that earlier session, so the
# ticker is misread for that one session, and the jump there is not reported (it is taken to be the split). The
# measurement behind leaving it so is in docs/reference/MARKET_STATE_RECORD.md; tests/test_market_state_breadth.py
# pins the behaviour so a change to it is deliberate.
BASIS_BREAK_RULE = "basis-break/1"
BASIS_JUMP = (0.7, 1.4)        # next close / previous close outside this is taken as a basis break (a 3-for-2 is 0.67)
MEMBERSHIP_LIMITATION = ("the member file keeps only its newest state: it does not say what it listed on an earlier "
                         "day, and a change its source lists late rewrites days already read. A read that grades a "
                         "past decision cannot prove these were the members GRID knew then.")


def member_series_id(member: str) -> str:
    """The stored adjusted-close series of a membership-file ticker (``BRK.B`` -> ``YF:BRK-B:adj_close``)."""
    from ingestion.tiingo_pull import sp500_tiingo_symbol

    return f"YF:{sp500_tiingo_symbol(member)}:adj_close"


def basis_breaks(closes: dict[date, float], split_days: list[date]) -> dict[date, str]:
    """Sessions of one ticker's stored closes that may start a new share basis: ``{session: kind}``.

    ``closes``: the ticker's closes by session. ``split_days``: effective dates of its recorded splits.
    ``recorded_split``: the first close dated on or after a recorded split, when an earlier close exists.
    ``price_jump``: a close outside :data:`BASIS_JUMP` of the previous stored close, unless it is that same close
    or the one before or after a recorded split's (the split, stored a session off). Only ``recorded_split``
    sessions are removed from the record's panel; jumps are reported.
    """
    days = sorted(closes)
    split_at = sorted({i for i in (bisect_left(days, e) for e in split_days) if 0 < i < len(days)})
    out: dict[date, str] = {days[i]: "recorded_split" for i in split_at}
    for j in range(1, len(days)):
        a, b = closes[days[j - 1]], closes[days[j]]
        if a > 0 and np.isfinite(a) and np.isfinite(b) and not BASIS_JUMP[0] <= b / a <= BASIS_JUMP[1]:
            if not any(abs(j - i) <= 1 for i in split_at):
                out[days[j]] = "price_jump"
    return out


def _breadth_row(panel: pd.DataFrame, at: date | None = None) -> dict[str, Any] | None:
    """One session's member counts, coverage and reason (the newest when ``at`` is None)."""
    if panel.empty or (at is not None and at not in panel.index):
        return None
    row = panel.iloc[-1] if at is None else panel.loc[at]

    def num(key: str) -> float | None:
        v = row[key]
        return None if pd.isna(v) else round(float(v), 6)

    return {"session": (panel.index[-1] if at is None else at).isoformat(), "members": int(row["members"]),
            "observed_50ma": None if pd.isna(row["observed_50ma"]) else int(row["observed_50ma"]),
            "coverage_50ma": num("coverage_50ma"), "pct_above_50ma": num("pct_above_50ma"),
            "status": row["status"], "reason": row["reason"] if isinstance(row["reason"], str) else None}


def _estimate_difference(panel: pd.DataFrame, other: pd.DataFrame, through: date) -> dict[str, Any]:
    """How far breadth with the unverified jumps also removed (``other``) is from the recorded series (``panel``),
    over every session up to ``through`` where the recorded series has a value.

    The recorded value is standardized against its own earlier sessions, so a jump that is an unrecorded split
    moves the baseline as well as the reported session. ``sessions_without_other_value``: the other estimate has
    no value there (too few members left observed), so nothing is compared. A session differs when the two values
    differ: the same share from different member counts (10 of 20 and 9 of 18) is not counted. Differences are in
    share of members (0.01 is one point)."""
    mine = panel["pct_above_50ma"].astype(float).dropna()
    mine = mine[[d <= through for d in mine.index]]
    theirs = other["pct_above_50ma"].astype(float).reindex(mine.index)
    both = theirs.notna()
    diff = (theirs[both] - mine[both]).abs()
    moved = diff[diff > 1e-12]
    largest = moved.idxmax() if len(moved) else None
    return {"sessions_with_value": len(mine), "sessions_compared": int(both.sum()),
            "sessions_without_other_value": int((~both).sum()), "sessions_differing": len(moved),
            "first_differing_session": moved.index[0].isoformat() if len(moved) else None,
            "last_differing_session": moved.index[-1].isoformat() if len(moved) else None,
            "largest_abs_difference": round(float(moved.max()), 6) if len(moved) else 0.0,
            "largest_difference_session": largest.isoformat() if largest is not None else None}


def _breadth(r: "_Reads") -> pd.Series:
    return r.breadth_panel()["pct_above_50ma"].astype(float).dropna()


def _vrp(r: "_Reads") -> pd.Series:
    return variance_risk_premium(r.series("CBOE:VIX"), r.spy())


def _stock_bond(r: "_Reads") -> pd.Series:
    return stock_bond_correlation(r.spy(), r.series(TREASURY_PRICE))


def net_liquidity(walcl: pd.Series, tga: pd.Series, rrp: pd.Series) -> pd.Series:
    """WALCL - WTREGEN - RRPONTSYD*1000 ($M), on WALCL dates, each part as of that date (latest at or before it)."""
    if walcl.empty or tga.empty or rrp.empty:
        return pd.Series(dtype=float)
    idx = pd.DatetimeIndex(pd.to_datetime(list(walcl.index)))
    t = pd.Series(tga.to_numpy(), index=pd.to_datetime(list(tga.index))).sort_index()
    p = pd.Series(rrp.to_numpy(), index=pd.to_datetime(list(rrp.index))).sort_index()
    t_at = t.reindex(t.index.union(idx)).ffill().reindex(idx)
    p_at = p.reindex(p.index.union(idx)).ffill().reindex(idx)
    out = pd.Series(walcl.to_numpy(), index=idx) - t_at - p_at * 1000.0
    out.index = [d.date() for d in out.index]
    return out.dropna()


def _net_liq(r: _Reads) -> pd.Series:
    return net_liquidity(r.series("WALCL"), r.series("WTREGEN"), r.series("RRPONTSYD"))


def _net_liq_change_4w(r: _Reads) -> pd.Series:
    return _net_liq(r).diff(4).dropna()


# ── News (daily newspaper-based uncertainty indexes, read as FRED showed them on each day) ──
#
# USEPUINDXD / WLEMUINDXD are revised for weeks: the first print of 2022-06-02 was 60.23, the settled value 144.13.
# Each past day's reading is recomputed from the vintages live on that day, so today's reading is compared with past
# readings made the same way (a first print against past first prints), never with revised history.
NEWS_SETTLE_DAYS = 3          # skip the newest observations, which move most after first print
NEWS_WINDOW_DAYS = 7          # a full week, so weekday/weekend levels never tilt the mean
NEWS_MIN_KNOWN = 5
NEWS_LOOKBACK_DAYS = 420      # 252 trading days of readings plus the 7+3 day window and holidays
SHOCK_Z = 2.0


def _reading_days(as_of: date) -> list[date]:
    from ingestion.market_calendar import trading_days_between

    days = trading_days_between(as_of - timedelta(days=NEWS_LOOKBACK_DAYS - 15), as_of)
    return days if days and days[-1] == as_of else days + [as_of]


def settled_news(vint: pd.DataFrame, days: list[date]) -> pd.Series:
    """Per day t: mean of the observations t-9..t-3 as FRED showed them at the end of t (>= 5 known)."""
    from store.fred_vintages import values_as_of

    out = {}
    for t in days:
        obs = [t - timedelta(days=NEWS_SETTLE_DAYS + k) for k in range(NEWS_WINDOW_DAYS)]
        vals = [v for v in values_as_of(vint, obs, t).values() if v is not None]
        if len(vals) >= NEWS_MIN_KNOWN:
            out[t] = float(np.mean(vals))
    return pd.Series(out, dtype=float).sort_index()


def first_print_news(vint: pd.DataFrame, days: list[date]) -> tuple[pd.Series, dict[date, date]]:
    """Per day t: the newest weekday observation FRED had published by the end of t, as first shown then.

    Returns (readings by t, the observation date each reading is for). Weekday observations only, so the reading never
    flips between weekday and weekend newspaper levels.
    """
    from store.fred_vintages import values_as_of

    out, obs_for = {}, {}
    for t in days:
        cands = [t - timedelta(days=k) for k in range(1, 6)]
        cands = [o for o in cands if o.weekday() < 5]
        known = values_as_of(vint, cands, t)
        for o in cands:                      # newest first
            if known.get(o) is not None:
                out[t], obs_for[t] = known[o], o
                break
    return pd.Series(out, dtype=float).sort_index(), obs_for


def _settled(series_id: str) -> Callable[["_Reads"], pd.Series]:
    return lambda r: settled_news(r.vintages(series_id), _reading_days(r.as_of))


def _first_print(series_id: str) -> Callable[["_Reads"], pd.Series]:
    def f(r: "_Reads") -> pd.Series:
        s, obs_for = first_print_news(r.vintages(series_id), _reading_days(r.as_of))
        r.first_print_obs[series_id] = obs_for.get(r.as_of)
        return s
    return f


def news_shock(reading: dict[str, Any], obs_date: date | None, calendar: dict[str, list[date]]) -> dict[str, Any]:
    """Describe a newspaper uncertainty proxy and calendar co-occurrence, not news causality.

    A large index reading is not proof of a market-moving shock. Sharing a date with a
    listed release cannot attribute the reading to that release. Conversely, no listed
    release or a low proxy reading cannot establish an unscheduled shock or flow-only day.
    The enclosing key remains ``news_shock`` for record compatibility; kind is descriptive.
    """
    if reading.get("status") != "ok" or obs_date is None:
        return {"status": "unavailable", "reason": reading.get("reason", "no first print")}
    z = reading.get("robust_z")
    if isinstance(z, (bool, np.bool_)) or not isinstance(z, (int, float, np.number)) or not np.isfinite(z):
        return {"status": "unavailable", "reason": "first-print robust_z is not a finite number"}
    events = sorted(k for k, ds in calendar.items() if obs_date in ds) if calendar else []
    context = "listed_release" if events else ("no_listed_release" if calendar else "unknown")
    return {
        "status": "ok", "kind": "elevated_uncertainty" if z >= SHOCK_Z else "not_elevated",
        "obs_date": obs_date.isoformat(), "robust_z": float(z), "threshold_z": SHOCK_Z,
        "events_on_obs_day": events, "calendar_known": bool(calendar), "calendar_context": context,
        "news_attribution": "unverified", "supports_flow_only_classification": False,
        "basis": "newspaper uncertainty index first print; calendar co-occurrence only",
    }



# ── DIX and dealer gamma ──

_GEX_COLUMNS = ["obs_date", "net_gex_usd_m", "spot_to_flip_pct", "gamma_flip_strike", "gex_regime", "spot_price"]
# created_at cuts a read at an instant (#1312) and goes in every read's receipt (#1191).
_GEX_SQL = text(
    "SELECT obs_date, net_gex_usd_m, spot_to_flip_pct, gamma_flip_strike, gex_regime, spot_price, created_at "
    "FROM dealer_gex_daily WHERE ticker = :t AND obs_date >= :a AND obs_date <= :b ORDER BY obs_date"
)


def _instant(raw: Any) -> datetime | None:
    """A stored clock as an aware UTC instant (naive taken as UTC, as griddb runs Etc/UTC); None when absent."""
    if raw is None:
        return None
    ts = raw if isinstance(raw, datetime) else datetime.fromisoformat(str(raw))
    return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)


def _clock_or_none(raw: Any) -> datetime | None:
    """:func:`_instant`, or None for a malformed clock: a bad clock is unknown and never costs the row its value."""
    try:
        return _instant(raw)
    except (TypeError, ValueError):
        return None


def _gex_col(col: str) -> Callable[["_Reads"], pd.Series]:
    def f(r: "_Reads") -> pd.Series:
        df = r.gex_rows()
        return pd.Series(dtype=float) if df.empty else df[col].astype(float).dropna()
    return f


def _change(series_id: str, periods: int) -> Callable[["_Reads"], pd.Series]:
    return lambda r: r.series(series_id).diff(periods).dropna()


# ── Policy path (Kalshi KXFED ladder, intelligence/regime/policy_path.py) ──

KXFED_LOOKBACK_DAYS = 560      # 252 sessions of baseline + the 5-session change + meeting rolls, with room
_KXFED_SQL = text(
    "SELECT r.series_id, r.obs_date, r.pull_timestamp, r.raw_payload FROM raw_series r "
    "JOIN source_catalog sc ON sc.id = r.source_id "
    "WHERE sc.name = :src AND r.series_id LIKE :pat AND r.pull_status = 'SUCCESS' "
    "AND r.obs_date >= :a AND r.obs_date <= :b"
)


def _fed_path_level(r: "_Reads") -> pd.Series:
    return r.policy_path().level


def _fed_path_change(r: "_Reads") -> pd.Series:
    return r.policy_path().change


def _fed_priced_move(r: "_Reads") -> pd.Series:
    return PP.priced_move_series(r.policy_path().readings, r.series("DFEDTARU"), r.kxfed())


def session_change_parts(s: pd.Series, n: int) -> tuple[pd.Series, dict[date, tuple[date, date]]]:
    """Change of a daily series over exactly ``n`` XNYS sessions, per observation dated on a session.

    The change at observation ``t`` is its value minus the newest value at or before the session ``n`` sessions
    earlier; that start observation may be at most one session older (a bond-market holiday on an NYSE session
    carries the previous close), else the day has no change. Returns the changes and, per change, (the start close,
    the observation date it was read from).
    """
    if s.empty:
        return s, {}
    _, _, days, _ = xnys_sessions()
    pos = {d: i for i, d in enumerate(days)}
    idx = list(s.index)
    vals = s.to_numpy(dtype=float)
    out: dict[date, float] = {}
    start: dict[date, tuple[date, date]] = {}
    for k, t in enumerate(idx):
        i = pos.get(t)
        if i is None or i < n + 1:
            continue
        d0 = days[i - n]
        j = bisect_right(idx, d0) - 1
        if j < 0 or idx[j] < days[i - n - 1]:
            continue
        out[t] = float(vals[k] - vals[j])
        start[t] = (d0, idx[j])
    return pd.Series(out, dtype=float).sort_index(), start


def _session_change(series_id: str, periods: int) -> Callable[["_Reads"], pd.Series]:
    return lambda r: session_change_parts(r.series(series_id), periods)[0]


def _previous_session(d: date) -> date | None:
    _, _, days, _ = xnys_sessions()
    i = bisect_left(days, d)
    return days[i - 1] if i > 0 else None


def _snapshot_clock(rd: PP.DayReading) -> dict[str, Any]:
    prev = _previous_session(rd.obs_date)
    return {"session": rd.obs_date.isoformat(), "pulled_at": rd.pulled_at.isoformat(),
            "acquired_from": rd.acquired_from.isoformat(), "acquired_by": rd.acquired_by.isoformat(),
            "available_at": rd.available_at.isoformat(), "availability": "proxy", "clock_basis": rd.clock_basis,
            "pre_open": prev is not None and PP.pre_open(rd, prev),
            "after_close": prev.isoformat() if prev is not None else None}


def next_meeting_detail(r: "_Reads") -> dict[str, Any]:
    """The ``as_of`` session's own next-meeting reading: contract, clocks, path, and odds against the target.

    Unavailable, with the reason, when the session has no usable snapshot by the cutoff; an older day's ladder is
    never shown in its place (its meeting may have passed, and it is not the session's market).
    """
    path = r.policy_path()
    rd = path.readings.get(r.as_of)
    if rd is None:
        why = path.missing.get(r.as_of) or "no KXFED row for the session was available by the cutoff"
        newest = max(path.readings) if path.readings else None
        return {"status": "unavailable", "rule": PP.POLICY_PATH_RULE,
                "reason": f"no current next-meeting snapshot for {r.as_of.isoformat()}: {why}",
                "newest_usable_session": newest.isoformat() if newest else None}
    lad = rd.ladder
    out: dict[str, Any] = {
        "status": "ok", "rule": PP.POLICY_PATH_RULE, "obs_date": rd.obs_date.isoformat(), "event": rd.event,
        "meeting_at": rd.meeting_at.isoformat(), "snapshot_pulled_at": rd.pulled_at.isoformat(),
        "snapshot": _snapshot_clock(rd),
        "expected_upper": round(lad.expected_upper, 4),
        "expected_bounds": [round(lad.expected_bounds[0], 4), round(lad.expected_bounds[1], 4)],
        "monotone_adjusted": lad.monotone_adjusted, "one_sided": lad.one_sided, "max_spread": round(lad.max_spread, 4),
        "tails": {"below": round(lad.tail_below, 4), "above": round(lad.tail_above, 4)},
    }
    pair = PP.target_pairing(rd, r.series("DFEDTARU"), PP.meetings_seen(r.kxfed(), on=rd.obs_date))
    if pair is None:
        out["target"] = {"status": "unavailable",
                         "reason": "no DFEDTARU observation known after the last meeting's decision took effect"}
        return out
    t_obs, t_val = pair
    out["target"] = {"status": "ok", "series": "DFEDTARU", "obs_date": t_obs.isoformat(), "upper": t_val}
    out["priced_move"] = round(lad.expected_upper - t_val, 4)
    odds, bounds, why = PP.outcome_odds(lad, t_val)
    if odds is None:
        out["odds_withheld"] = why
    else:
        out["odds"] = odds
        out["odds_bounds"] = bounds
    return out


def policy_windows(r: "_Reads", variables: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """Where each policy_response leg's reading starts and ends, as XNYS closes.

    VIX and the 2-year yield are closing prints. A Kalshi snapshot is placed at a close only when it was read after
    that close and before the next session opened (``PP.pre_open``); otherwise its close is None.
    """
    out: dict[str, Any] = {"vix": {"end_close": (variables.get("vix") or {}).get("obs_date"),
                                   "clock": "Cboe VIX close"}}
    y = variables.get("ust_2y_change_5d") or {}
    if y.get("obs_date"):
        t = date.fromisoformat(y["obs_date"])
        st = session_change_parts(r.series("DGS2"), PP.CHANGE_SESSIONS)[1].get(t)
        out["ust_2y"] = {"start_close": st[0].isoformat() if st else None,
                         "start_observation": st[1].isoformat() if st else None,
                         "end_close": t.isoformat(), "clock": "FRED DGS2 (H.15) daily close"}
    f = variables.get("fed_path_change_5d") or {}
    if f.get("obs_date"):
        path = r.policy_path()
        d = date.fromisoformat(f["obs_date"])
        entry: dict[str, Any] = {"clock": "Kalshi KXFED snapshot read between a close and the next open"}
        for name, rd in (("start", path.change_start.get(d)), ("end", path.readings.get(d))):
            clock = _snapshot_clock(rd) if rd is not None else None
            entry[f"{name}_snapshot"] = clock
            entry[f"{name}_close"] = clock["after_close"] if clock and clock["pre_open"] else None
        out["fed_path"] = entry
    return out


def _misaligned(windows: dict[str, Any]) -> str | None:
    """Why the legs do not cover one window of closes, or None when they do."""
    y, f = windows.get("ust_2y") or {}, windows.get("fed_path") or {}
    if not f.get("start_close") or not f.get("end_close"):
        return "a Kalshi path snapshot was not read between a close and the next open, so it has no close"
    ends = {"vix": (windows.get("vix") or {}).get("end_close"), "ust_2y_change_5d": y.get("end_close"),
            "fed_path_change_5d": f.get("end_close")}
    if len(set(ends.values())) != 1:
        return "legs end at different closes (" + ", ".join(f"{k} {v}" for k, v in ends.items()) + ")"
    if y.get("start_close") != f.get("start_close"):
        return (f"the 5-session windows start at different closes (ust_2y_change_5d {y.get('start_close')}, "
                f"fed_path_change_5d {f.get('start_close')})")
    return None


# ── Policy response (PRFD, "is the Fed put alive?") ──
#
# Neon's PRFD composite (2026-11-22) reduced to the legs Codex's triage allowed first (GRID-COMPOSITE-TRIAGE-20261122:
# "Test VIX-only and VIX+front-end controls before layering EMPS or text"): equity stress (VIX) beside how much the
# front end eased (2-year yield, Kalshi path at the next meeting), every leg ending at the same close and both
# changes starting at the same close five sessions earlier. Equal weights and round thresholds, declared here and
# never fitted. Descriptive: front-end repricing does not identify a policy response or its cause. Research
# tracking only (#1311): nothing reads it to decide.
POLICY_RESPONSE_RULE = "policy-response/1"
POLICY_LEGS = ("vix", "ust_2y_change_5d", "fed_path_change_5d")
POLICY_STRESS_Z = 1.5          # VIX robust z at or above which the market is under stress
POLICY_PUT_Z = 1.0             # front-end easing z at or above which a rescue is priced


POLICY_LABELS = ("no_stress", "stress_front_end_eased", "stress_front_end_partly_eased", "stress_front_end_not_eased")


def policy_response(variables: dict[str, dict[str, Any]], next_meeting: dict[str, Any],
                    windows: dict[str, Any] | None = None) -> dict[str, Any]:
    """Stress beside front-end easing from the record's own readings.

    ``unknown`` unless every leg reads ``ok`` with a finite z, the session's own next-meeting snapshot is usable,
    and the legs cover one window of closes (``windows``, from :func:`policy_windows`).
    """
    base: dict[str, Any] = {
        "rule": POLICY_RESPONSE_RULE, "decision_use": "none",
        "validation": ("descriptive only: equity stress beside front-end repricing over one window of closes; it does "
                       "not identify a policy response or its cause. Kalshi availability is a proxy (no row records "
                       "its commit), so a historical comparison is not exact point-in-time evidence. Unvalidated "
                       "research tracking for #1311; no registered test"),
        "thresholds": {"stress_z": POLICY_STRESS_Z, "eased_z": POLICY_PUT_Z},
        "windows": windows or {},
        "next_meeting": next_meeting,
    }
    legs, bad = {}, {}
    for k in POLICY_LEGS:
        v = variables.get(k) or {}
        z = v.get("robust_z")
        legs[k] = {"status": v.get("status", "missing"), "obs_date": v.get("obs_date"), "robust_z": z}
        finite = isinstance(z, (int, float, np.number)) and not isinstance(z, (bool, np.bool_)) and np.isfinite(z)
        if v.get("status") != "ok" or not finite:
            bad[k] = v.get("reason") or ("no finite robust z" if v.get("status") == "ok" else v.get("status", "missing"))
    base["legs"] = legs
    if next_meeting.get("status") != "ok":
        bad["next_meeting"] = next_meeting.get("reason") or next_meeting.get("status", "missing")
    if not bad:
        why = _misaligned(windows or {})
        if why:
            bad["windows"] = why
    if bad:
        return {**base, "status": "unknown", "label": "unknown",
                "reason": "; ".join(f"{k}: {why}" for k, why in bad.items())}
    stress = float(legs["vix"]["robust_z"])
    easing_2y = -float(legs["ust_2y_change_5d"]["robust_z"])
    easing_path = -float(legs["fed_path_change_5d"]["robust_z"])
    easing = (easing_2y + easing_path) / 2.0
    if stress < POLICY_STRESS_Z:
        label = "no_stress"
    elif easing >= POLICY_PUT_Z:
        label = "stress_front_end_eased"
    elif easing <= 0.0:
        label = "stress_front_end_not_eased"
    else:
        label = "stress_front_end_partly_eased"
    return {**base, "status": "ok", "label": label, "score": round(stress - easing, 4),
            "controls": {"vix_only_z": round(stress, 4), "front_end_easing_z": round(easing, 4),
                         "ust_2y_easing_z": round(easing_2y, 4), "fed_path_easing_z": round(easing_path, 4)}}


def gamma_state(df: pd.DataFrame, as_of: date) -> dict[str, Any]:
    """The latest dealer-gamma row's categorical read (regime, flip), or unavailable.

    ``stale`` (with the read kept) when that row is not from the ``as_of`` session itself (:data:`MAX_AGE`).
    """
    if df is None or df.empty:
        return {"status": "unavailable", "reason": "no dealer_gex_daily row at or before as_of"}
    d = df.index[-1]
    row = df.iloc[-1]
    fresh = freshness(d, as_of, MAX_AGE["dealer_gamma"])
    out = {"status": "ok" if fresh["status"] == "fresh" else "stale", "obs_date": str(d),
           "age_days": (as_of - d).days, "regime": row["gex_regime"],
           "gamma_flip": float(row["gamma_flip_strike"]), "spot": float(row["spot_price"]),
           "spot_vs_flip": "above" if float(row["spot_to_flip_pct"]) >= 0 else "below", "freshness": fresh}
    if out["status"] == "stale":
        out["reason"] = _stale_reason(d, fresh)
    return out


VARIABLES: list[VarSpec] = [
    VarSpec("vix", "volatility", "daily_fast", _level("CBOE:VIX"), "index points"),
    VarSpec("vix_term", "volatility", "daily_fast", _ratio("CBOE:VIX", "CBOE:VIX3M"), "VIX / VIX3M",
            "above 1 = near-term fear priced above 3-month"),
    VarSpec("hy_spread", "credit", "daily_fast", _level("BAMLH0A0HYM2"), "% (ICE BofA HY OAS)"),
    VarSpec("ig_spread", "credit", "daily_fast", _level("BAMLC0A0CM"), "% (ICE BofA IG OAS)"),
    VarSpec("yield_curve", "rates", "daily_slow", _level("T10Y2Y"), "% (10y - 2y)"),
    VarSpec("fed_funds", "rates", "daily_slow", _level("DFF"), "%"),
    VarSpec("real_fed_funds", "rates", "daily_slow", _spread("DFF", "T5YIE"), "% (DFF - 5y breakeven)"),
    VarSpec("net_liquidity", "liquidity", "weekly", _net_liq, "$M (Fed assets - TGA - RRP)"),
    VarSpec("net_liquidity_4w", "liquidity", "weekly", _net_liq_change_4w, "$M change over 4 weeks"),
    VarSpec("initial_claims", "labor", "weekly", _level("ICSA"), "claims"),
    VarSpec("unemployment", "labor", "monthly", _level("UNRATE"), "%"),
    VarSpec("payrolls_3m", "labor", "monthly", _avg_change("PAYEMS", 3), "thousand jobs/month, 3-month average"),
    VarSpec("cpi_yoy", "inflation", "monthly", _yoy("CPIAUCSL"), "year-over-year"),
    VarSpec("industrial_production_yoy", "growth", "monthly", _yoy("INDPRO"), "year-over-year"),
    VarSpec("consumer_sentiment", "growth", "monthly", _level("UMCSENT"), "index"),
    VarSpec("spy_vs_50d", "trend", "daily_fast", _spy_ma_distance(50), "SPY / 50-day average - 1"),
    VarSpec("spy_vs_200d", "trend", "daily_fast", _spy_ma_distance(200), "SPY / 200-day average - 1"),
    VarSpec("variance_risk_premium", "volatility", "daily_fast", _vrp,
            "VIX^2 - SPY realized variance over 21 returns, annualized (squared vol points)",
            "CBOE:VIX and the SPY close; realized variance is trailing, so this is not a forecast"),
    VarSpec("stock_bond_corr", "cross_asset", "daily_fast", _stock_bond,
            "60-session correlation of SPY and TLT daily returns",
            "YF:TLT:adj_close (TIINGO); positive = stocks and bonds move together, negative = bonds hedge"),
    VarSpec("breadth", "breadth", "daily_fast", _breadth,
            "share of S&P 500 members above their 50-session average (0 to 1)",
            "members' TIINGO adjusted closes on XNYS sessions; unknown below 95% member coverage; the member list "
            "is a current view (source_lineage.member_panel)"),
    VarSpec("short_volume_ratio", "flow", "daily_fast", _level("finra:short_volume_agg:market_ratio"),
            "short / total off-exchange volume, all symbols", "FINRA aggregate; GRID history from 2025-11"),
    VarSpec("dix", "flow", "daily_fast", _level("finra:dix_sp500"),
            "dark-pool short share of S&P 500 dollar volume", "FINRA Reg SHO file, same-day close weights; from 2018-08"),
    VarSpec("dix_change_5d", "flow", "daily_fast", _change("finra:dix_sp500", 5), "DIX change over 5 sessions"),
    VarSpec("dealer_gamma", "positioning", "daily_fast", _gex_col("net_gex_usd_m"),
            "$M per 1% SPY move (assumed long calls / short puts)", "dealer_gex_daily; registered captures from 2026-09-26"),
    VarSpec("spot_vs_gamma_flip", "positioning", "daily_fast", _gex_col("spot_to_flip_pct"),
            "% SPY above (+) or below (-) its gamma flip"),
    VarSpec("news_uncertainty", "news", "daily_fast", _settled("USEPUINDXD"),
            "EPU index, 7-day mean of days t-9..t-3", "Baker-Bloom-Davis daily newspaper index, as FRED showed it on t"),
    VarSpec("equity_news_uncertainty", "news", "daily_fast", _settled("WLEMUINDXD"),
            "equity-market uncertainty index, 7-day mean of days t-9..t-3", "as FRED showed it on t"),
    VarSpec("news_first_print", "news", "daily_fast", _first_print("USEPUINDXD"),
            "EPU index, newest weekday first print", "timely but noisy: compared only with past first prints"),
    VarSpec("ust_2y_change_5d", "rates", "daily_fast", _session_change("DGS2", 5), "% points over 5 sessions",
            "2-year Treasury constant maturity (FRED DGS2); exactly 5 XNYS sessions, a bond holiday carries a close"),
    VarSpec("fed_path_next_meeting", "policy", "daily_fast", _fed_path_level,
            "% (expected upper bound after the next FOMC meeting)",
            "Kalshi KXFED strike ladder, quote-band points (kalshi-fed-path/1); the session's own pre-open snapshot"),
    VarSpec("fed_path_change_5d", "policy", "daily_fast", _fed_path_change,
            "% points over 5 sessions, same meeting contract", "never differenced across two meetings' contracts"),
    VarSpec("fed_priced_move_next_meeting", "policy", "daily_fast", _fed_priced_move,
            "% points (expected upper bound after the next meeting minus the current upper bound)",
            "current upper bound = FRED DFEDTARU, only when published after the last meeting's decision took effect"),
]
VAR_NAMES = [v.name for v in VARIABLES]


# ── Freshness (max-age/1) ─────────────────────────────────────────────────
#
# A reading is ``stale`` when its newest observation is older than that variable normally is. Measured over every
# stored record (2019-01-02..2026-11-19): next-business-day series are 1 session old (2 when a federal holiday falls
# on a trading day), same-session reads are 0, and each weekly or monthly series peaks at exactly one period plus its
# declared publication lag, minus a day. Older readings were real gaps: news vintages up to 23 sessions old
# (2022-03), SPY 5 sessions (2026-04), claims 18 days (2026-08), dealer gamma 4 sessions (2026-10), the 2025
# shutdown releases. Before this rule every one of them read ``ok``.

@dataclass(frozen=True)
class MaxAge:
    """How old a variable's newest observation may be before its reading is ``stale``."""

    limit: int
    unit: str          # 'sessions': NYSE sessions after the observation, up to and including as_of | 'days'
    basis: str


def _after_next_release(series_id: str, period_days: int) -> MaxAge:
    """Calendar-day limit for a weekly or monthly input: one period plus its declared publication lag, minus a day.

    Under the declared (deliberately late) lag the next observation is public ``period + lag`` days after the current
    one, so the current one is normally at most ``period + lag - 1`` days old. Older means the next observation is
    overdue or was never published (documented shutdown releases read stale, which is what they are).
    """
    lag = LAGS[series_id]
    if lag is None or lag.unit != "calendar":
        raise ValueError(f"{series_id}: a calendar-day publication lag is required for a day limit")
    return MaxAge(period_days + lag.days - 1, "days",
                  f"{series_id}: {period_days}-day period + {lag.days}-day publication lag - 1")


_NEXT_SESSION = MaxAge(2, "sessions", "posted the next business day: 1 session old, 2 when a federal holiday "
                                      "falls on a trading day")
_SAME_SESSION = MaxAge(1, "sessions", "read for the session itself: one missed session allowed")
_EXACT_SESSION = MaxAge(0, "sessions", "dealer positioning changes every session with open interest and expiries: "
                                       "only the session's own capture describes it")
_CURRENT_SNAPSHOT = MaxAge(0, "sessions", "read from the session's own pre-open KXFED snapshot: an older ladder is "
                                          "stale, never reused (its meeting may have passed)")
_WEEK, _LONGEST_MONTH = 7, 31

MAX_AGE: dict[str, MaxAge] = {
    "vix": _NEXT_SESSION,
    "vix_term": _NEXT_SESSION,
    "hy_spread": _NEXT_SESSION,
    "ig_spread": _NEXT_SESSION,
    "yield_curve": _NEXT_SESSION,
    "fed_funds": _NEXT_SESSION,
    "real_fed_funds": _NEXT_SESSION,
    "net_liquidity": _after_next_release("WALCL", _WEEK),
    "net_liquidity_4w": _after_next_release("WALCL", _WEEK),
    "initial_claims": _after_next_release("ICSA", _WEEK),
    "unemployment": _after_next_release("UNRATE", _LONGEST_MONTH),
    "payrolls_3m": _after_next_release("PAYEMS", _LONGEST_MONTH),
    "cpi_yoy": _after_next_release("CPIAUCSL", _LONGEST_MONTH),
    "industrial_production_yoy": _after_next_release("INDPRO", _LONGEST_MONTH),
    "consumer_sentiment": _after_next_release("UMCSENT", _LONGEST_MONTH),
    "spy_vs_50d": _SAME_SESSION,
    "spy_vs_200d": _SAME_SESSION,
    # Their newest date is the newest date every leg has; VIX and TLT are posted the next business day.
    "variance_risk_premium": _NEXT_SESSION,
    "stock_bond_corr": _NEXT_SESSION,
    # Member closes are pulled the evening of the session or the next morning, like TLT.
    "breadth": _NEXT_SESSION,
    "short_volume_ratio": _NEXT_SESSION,
    "dix": _NEXT_SESSION,
    "dix_change_5d": _NEXT_SESSION,
    "dealer_gamma": _EXACT_SESSION,
    "spot_vs_gamma_flip": _EXACT_SESSION,
    "news_uncertainty": _SAME_SESSION,
    "equity_news_uncertainty": _SAME_SESSION,
    "news_first_print": _SAME_SESSION,
    "ust_2y_change_5d": _NEXT_SESSION,
    # The KXFED snapshot dated a session is pulled overnight before it opens: only that session's own snapshot counts.
    "fed_path_next_meeting": _CURRENT_SNAPSHOT,
    "fed_path_change_5d": _CURRENT_SNAPSHOT,
    "fed_priced_move_next_meeting": _CURRENT_SNAPSHOT,
}
if set(MAX_AGE) != set(VAR_NAMES):
    raise RuntimeError(f"MAX_AGE must cover exactly VARIABLES: {sorted(set(MAX_AGE) ^ set(VAR_NAMES))}")


# Session ages count real NYSE sessions from the hash-pinned XNYS Session manifests in
# docs/reference/calendar-manifests, loaded and stitched by ingestion.market_calendar.SessionManifest. Inside their
# Coverage the manifests are the truth; the rule calendar in that module (is_market_open, market_close_time) is
# checked against every pinned manifest day by day (tests/test_session_manifest.py), but ages are never counted
# on it. The parts are analysis/factory_session_calendar.PRESCREEN_PINS then PINS: the same lists the deploy's
# scripts/prepare_factory_calendars.py normalizes, so a deployed tree can always open them. Prescreen ends
# 2022-11-11 and the factory parts start 2022-11-01: the overlap must agree.
_MANIFEST_ROOT = Path(__file__).resolve().parents[2] / "docs/reference/calendar-manifests"
_xnys_cache: tuple[date, date, tuple[date, ...], str] | None = None


def xnys_sessions() -> tuple[date, date, tuple[date, ...], str]:
    """(first covered day, last covered day, every session in order, version) from the pinned manifests.

    Raises ValueError when a manifest fails its pin or permission check, the parts leave a gap, or two parts
    disagree on a day both cover: an age is never counted on a calendar that is not the pinned one.
    """
    global _xnys_cache
    if _xnys_cache is None:
        from analysis.factory_session_calendar import PINS, PRESCREEN_PINS
        from ingestion.market_calendar import SessionManifest

        manifest = SessionManifest(tuple(PRESCREEN_PINS) + tuple(PINS), _MANIFEST_ROOT, overlap=True)
        _xnys_cache = (manifest.start, manifest.end, manifest.days, manifest.version)
    return _xnys_cache


_session_table_cache: tuple[Any, FC.SessionTable] | None = None
_session_close_cache: tuple[Any, dict[date, datetime]] | None = None
REGULAR_SESSION = timedelta(hours=6, minutes=30)


def session_table() -> FC.SessionTable:
    """The pinned XNYS sessions with their early closes, for the flow calendar (same parts as ``xnys_sessions``)."""
    global _session_table_cache
    pinned = xnys_sessions()
    # Keyed on the xnys_sessions() result itself, so resetting that cache rebuilds this table with it.
    if _session_table_cache is None or _session_table_cache[0] is not pinned:
        from analysis.factory_session_calendar import PINS, PRESCREEN_PINS
        from ingestion.market_calendar import SessionManifest

        manifest = SessionManifest(tuple(PRESCREEN_PINS) + tuple(PINS), _MANIFEST_ROOT, overlap=True)
        if (manifest.start, manifest.end, manifest.days) != pinned[:3]:
            raise ValueError("the session table and xnys_sessions() read different calendars")
        early = frozenset(day for day, s in zip(manifest.days, manifest.sessions)
                          if s.closes - s.opens < REGULAR_SESSION)
        _session_table_cache = (pinned, FC.SessionTable(manifest.start, manifest.end, manifest.days, early))
    return _session_table_cache[1]


def session_close(day: date) -> datetime | None:
    """A session's close (aware UTC) from the same pinned parts as ``xnys_sessions``; None for a day that is not one."""
    global _session_close_cache
    pinned = xnys_sessions()
    if _session_close_cache is None or _session_close_cache[0] is not pinned:
        from analysis.factory_session_calendar import PINS, PRESCREEN_PINS
        from ingestion.market_calendar import SessionManifest

        manifest = SessionManifest(tuple(PRESCREEN_PINS) + tuple(PINS), _MANIFEST_ROOT, overlap=True)
        if (manifest.start, manifest.end, manifest.days) != pinned[:3]:
            raise ValueError("the session closes and xnys_sessions() read different calendars")
        _session_close_cache = (pinned, {day: s.closes.astimezone(timezone.utc)
                                         for day, s in zip(manifest.days, manifest.sessions)})
    return _session_close_cache[1].get(day)


def sessions_after(obs_date: date, as_of: date) -> tuple[int, bool]:
    """NYSE sessions strictly after ``obs_date`` up to and including ``as_of``, and whether that is a lower bound.

    An ``obs_date`` before the calendar's first day counts from that day, so the count is a lower bound. An ``as_of``
    past its last day raises: extend the manifests rather than guess.
    """
    start, end, days, _ = xnys_sessions()
    if not start <= as_of <= end:
        raise ValueError(f"as_of {as_of} is outside the pinned XNYS calendar ({start}..{end}); extend the manifests")
    lower_bound = obs_date < start
    first = bisect_right(days, max(obs_date, start - timedelta(days=1)))
    return bisect_right(days, as_of) - first, lower_bound


def freshness(obs_date: date, as_of: date, max_age: MaxAge) -> dict[str, Any]:
    """Age of ``obs_date`` at ``as_of`` in ``max_age``'s unit, and whether it is past the limit.

    A limit of 0 sessions is the same-date rule: fresh only when ``obs_date`` is ``as_of`` itself.
    """
    out: dict[str, Any] = {"unit": max_age.unit, "limit": max_age.limit, "basis": max_age.basis}
    if max_age.unit == "sessions":
        age, lower_bound = sessions_after(obs_date, as_of)
        if lower_bound:
            out["age_is_lower_bound"] = True
        if max_age.limit == 0:
            stale = obs_date != as_of
        elif lower_bound and age <= max_age.limit:
            raise ValueError(f"cannot establish the age of {obs_date}: it is before the pinned XNYS calendar")
        else:
            stale = age > max_age.limit
    else:
        age = (as_of - obs_date).days
        stale = age > max_age.limit
    return {"status": "stale" if stale else "fresh", "age": age, **out}


def _stale_reason(obs_date: date, fresh: dict[str, Any]) -> str:
    return (f"newest observation {obs_date.isoformat()} is {fresh['age']} {fresh['unit']} old; "
            f"limit {fresh['limit']} ({fresh['basis']})")


# Five years of the slowest cadence plus transform warm-up (12-month change, 200-day average).
LOOKBACK_DAYS = 365 * 7
SPY_NEED_OBS = 252 + 200 + 1   # one trading year of 200-day distances


# ── Scheduled events ──────────────────────────────────────────────────────

CALENDAR_PATH = Path(__file__).resolve().parents[2] / "config" / "econ_release_dates.json"


def load_calendar(path: Path = CALENDAR_PATH) -> dict[str, list[date]]:
    """{event: sorted release dates} from the generated calendar file; {} when the file is missing."""
    try:
        raw = json.loads(path.read_text())
    except FileNotFoundError:
        return {}
    return {k: sorted(date.fromisoformat(x) for x in v) for k, v in (raw.get("events") or {}).items()}


def events_state(as_of: date, calendar: dict[str, list[date]], horizon_days: int = 14) -> dict[str, Any]:
    """Scheduled releases on ``as_of``, the next one after it, and every release within ``horizon_days``."""
    if not calendar:
        return {"status": "unavailable", "reason": "config/econ_release_dates.json missing"}
    today = sorted(k for k, ds in calendar.items() if as_of in ds)
    upcoming: list[tuple[date, str]] = []
    for k, ds in calendar.items():
        upcoming.extend((d, k) for d in ds if as_of < d <= as_of + timedelta(days=horizon_days))
    upcoming.sort()
    nxt = None
    for k, ds in calendar.items():
        later = [d for d in ds if d > as_of]
        if later and (nxt is None or later[0] < nxt[0]):
            nxt = (later[0], k)
    covered_to = max((ds[-1] for ds in calendar.values() if ds), default=None)
    return {
        "status": "ok" if covered_to and covered_to >= as_of else "stale_calendar",
        "today": today,
        "scheduled_day": bool(today),
        "next": {"event": nxt[1], "date": nxt[0].isoformat(), "days_away": (nxt[0] - as_of).days} if nxt else None,
        "within_14d": [{"event": k, "date": d.isoformat()} for d, k in upcoming],
        "calendar_covers_to": covered_to.isoformat() if covered_to else None,
    }


# ── The record ────────────────────────────────────────────────────────────

@dataclass
class MarketState:
    as_of: date
    variables: dict[str, dict[str, Any]] = field(default_factory=dict)
    events: dict[str, Any] = field(default_factory=dict)
    flow_events: dict[str, Any] = field(default_factory=dict)
    treasury_events: dict[str, Any] = field(default_factory=dict)   # market-state/7 (#1310)
    news_shock: dict[str, Any] = field(default_factory=dict)
    gamma_state: dict[str, Any] = field(default_factory=dict)
    policy_response: dict[str, Any] = field(default_factory=dict)
    sectors: dict[str, Any] = field(default_factory=dict)   # market-state/6 (#1417), intelligence/regime/desk_sectors.py
    spy_basis: str | None = None
    writer_provenance: dict[str, Any] | None = None
    source_lineage: dict[str, Any] | None = None
    freshness_calendar: str | None = None   # the pinned XNYS manifests session ages were counted on
    # Spells and transitions (intelligence/regime/spells.py, #1309): set by the decision writer from the stored
    # labels of earlier sessions, never by compute_market_state; a provisional record has none.
    spells: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        ok = [k for k, v in self.variables.items() if v.get("status") == "ok"]
        out = {
            "rule": RECORD_RULE,
            "baseline_rule": BASELINE_RULE,
            "freshness_rule": FRESHNESS_RULE,
            "freshness_calendar": self.freshness_calendar,
            "as_of": self.as_of.isoformat(),
            "availability": "date-bounded with source-specific availability rules; modeled-lag backfills may use revised vintages",
            "variables": self.variables,
            "events": self.events,
            "flow_events": self.flow_events,
            "treasury_events": self.treasury_events,
            "news_shock": self.news_shock,
            "gamma_state": self.gamma_state,
            "policy_response": self.policy_response,
            "sectors": self.sectors,
            "pending": PENDING,
            "coverage": {"ok": len(ok), "no_baseline": sum(1 for v in self.variables.values()
                                                           if v.get("status") == "no_baseline"),
                         "stale": sum(1 for v in self.variables.values() if v.get("status") == "stale"),
                         "total": len(self.variables)},
            "spy_basis": self.spy_basis,
            "writer_provenance": self.writer_provenance,
            "source_lineage": self.source_lineage,
        }
        if self.spells is not None:
            out["spells"] = self.spells
        return out


_DESK_DB_FROM_SETTINGS: Any = object()


def compute_market_state(engine: Engine, as_of: date, *, calendar: dict[str, list[date]] | None = None,
                         known_by: datetime | None = None,
                         desk_state_db: str | None = _DESK_DB_FROM_SETTINGS,
                         membership_path: Path | None = None) -> MarketState:
    """Every variable in :data:`VARIABLES` at ``as_of``, standardized against its own trailing baseline.

    ``known_by`` (timezone-aware, before the end of ``as_of``'s UTC day) is an exact availability cutoff: only inputs
    GRID held by that instant count (:class:`_Reads`). The provisional record passes the session's close (#1312);
    the decision record passes nothing and reads to the end of ``as_of``, as before.

    ``desk_state_db``: the desk-state SQLite file for the ``sectors`` group (#1417). By default it is
    ``GRID_DESK_STATE_DB`` from settings; None means not configured. Either way a missing file leaves the group
    unavailable and the record still builds.

    ``membership_path``: the S&P 500 member file ``breadth`` reads. By default the refreshed runtime file named by
    ``GRID_SP500_MEMBERSHIP_PATH`` when it is sound and not behind ``config/sp500_membership.json``, else that
    committed file (``ingestion.sp500_membership.select``); a path given here is read as it is.
    """
    if known_by is not None:
        if known_by.utcoffset() is None:
            raise ValueError("known_by must be timezone-aware")
        if known_by.astimezone(timezone.utc) >= datetime.combine(as_of + timedelta(days=1), time(0), tzinfo=timezone.utc):
            raise ValueError(f"known_by {known_by.isoformat()} must be before the end of as_of {as_of}")
    sessions_after(as_of, as_of)  # fail before any read when as_of is outside the pinned XNYS calendar
    reads = _Reads(engine, as_of, LOOKBACK_DAYS, known_by=known_by, membership_path=membership_path)
    state = MarketState(as_of=as_of, freshness_calendar=xnys_sessions()[3])
    for spec in VARIABLES:
        window, min_obs = window_for(spec.cadence)
        base = {"group": spec.group, "unit": spec.unit, "cadence": spec.cadence}
        if spec.note:
            base["note"] = spec.note
        try:
            hist = spec.build(reads)
        except Exception as exc:  # one bad input never sinks the record
            log.warning("market_state: {v} failed at {d}: {e}", v=spec.name, d=as_of, e=str(exc))
            state.variables[spec.name] = {**base, "status": "unavailable", "reason": f"error: {type(exc).__name__}"}
            continue
        if hist.empty:
            state.variables[spec.name] = {**base, "status": "unavailable", "reason": "no observation known at as_of"}
            continue
        reading = standardize_last(hist.to_numpy(dtype=float), window=window, min_obs=min_obs)
        last_obs = hist.index[-1]
        if reading is None:
            # Known value, too little history to say what normal is: report the value, no z or label.
            entry = {**base, "status": "no_baseline", "obs_date": str(last_obs),
                     "value": round(float(hist.iloc[-1]), 6), "n": int(len(hist) - 1),
                     "reason": f"{len(hist) - 1} prior observations known; baseline needs {min_obs}"}
        else:
            entry = {**base, "status": "ok", "obs_date": str(last_obs),
                     "age_days": (as_of - last_obs).days if isinstance(last_obs, date) else None,
                     **reading.to_dict()}
        if isinstance(last_obs, date):
            # Too old outranks both ok and no_baseline; the reading is kept so a reader can see what was stale.
            fresh = freshness(last_obs, as_of, MAX_AGE[spec.name])
            entry["freshness"] = fresh
            if fresh["status"] == "stale":
                stale = _stale_reason(last_obs, fresh)
                entry["reason"] = stale if entry["status"] == "ok" else f"{stale}; {entry['reason']}"
                entry["status"] = "stale"
        state.variables[spec.name] = entry
    state.spy_basis = reads.spy_basis
    cal = load_calendar() if calendar is None else calendar
    state.events = events_state(as_of, cal)
    try:
        state.flow_events = FC.flow_state(as_of, session_table(), cal)
    except Exception as exc:  # the block reports unknown; it never sinks the record
        log.warning("market_state: flow calendar failed at {d}: {e}", d=as_of, e=str(exc))
        state.flow_events = {"rule": FC.FLOW_RULE, "status": "unavailable", "reason": f"error: {type(exc).__name__}"}
    try:
        state.treasury_events = TC.treasury_state(as_of, TC.load_schedule())
    except Exception as exc:  # the block reports unavailable; it never sinks the record
        log.warning("market_state: Treasury calendar failed at {d}: {e}", d=as_of, e=str(exc))
        state.treasury_events = {"rule": TC.TREASURY_RULE, "status": "unavailable",
                                 "reason": f"error: {type(exc).__name__}"}
    state.news_shock = news_shock(state.variables.get("news_first_print", {}),
                                  reads.first_print_obs.get("USEPUINDXD"), cal)
    state.gamma_state = gamma_state(reads.gex_rows(), as_of)
    try:
        detail = next_meeting_detail(reads)
    except Exception as exc:  # the block reports unknown; it never sinks the record
        log.warning("market_state: next-meeting detail failed at {d}: {e}", d=as_of, e=str(exc))
        detail = {"status": "unavailable", "reason": f"error: {type(exc).__name__}", "rule": PP.POLICY_PATH_RULE}
    try:
        windows = policy_windows(reads, state.variables)
    except Exception as exc:  # unknown, never a crash
        log.warning("market_state: policy windows failed at {d}: {e}", d=as_of, e=str(exc))
        windows = {"error": type(exc).__name__}
    state.policy_response = policy_response(state.variables, detail, windows)
    state.sectors = sectors_state(as_of, known_by=reads.known_by,
                                  path=DS.configured_path() if desk_state_db is _DESK_DB_FROM_SETTINGS else desk_state_db)
    state.source_lineage = {
        "schema": "market-state-source-lineage/1", "status": "partial", "pit_qualified": False,
        "raw_series": reads.raw_lineage,
        "kxfed": reads.kxfed_lineage,
        "member_panel": reads.member_lineage,
        "fred_vintages": reads.vintage_lineage,
        "dealer_gex_daily": reads.gex_lineage,
        "spy_closes": reads.spy_lineage,
        "unqualified_read_paths": ["ALFRED vintage selection/capture", "dealer-gamma capture",
                                   "S&P 500 member list (a current view: the file keeps only its newest state)",
                                   "SPY resolved/raw selected window", "calendar publication/capture",
                                   "KXFED row availability (a proxy: no row records when its commit became visible)",
                                   ("desk_state row availability (computed_at is the desk writer's own clock, "
                                    "outside its hashed body)")],
        "limitation": "selected raw-input fingerprints only; not full immutable custody or scheduled-run evidence",
    }
    if reads.known_by is not None:
        state.source_lineage["availability_cutoff"] = {"at": reads.known_by.isoformat(), "reads": dict(CUTOFF_READS)}
    return state


def sectors_state(as_of: date, *, known_by: datetime | None, path: str | None) -> dict[str, Any]:
    """The ``sectors`` group (#1417): the desk row for ``as_of`` or the session before, known by the record's cutoff.

    The cutoff is the decision record's end of ``as_of`` (exclusive) or the provisional record's ``known_by``
    (inclusive), as for the KXFED rows. Never raises: any failure is the group's ``unavailable`` reason.
    """
    inclusive = known_by is not None
    cutoff = known_by if known_by is not None else datetime.combine(as_of + timedelta(days=1), time(0),
                                                                    tzinfo=timezone.utc)
    try:
        return DS.sectors_group(path, as_of, cutoff, inclusive=inclusive, previous_session=_previous_session(as_of),
                                session_close=session_close)
    except Exception as exc:  # noqa: BLE001 - the group reports unavailable; it never sinks the record
        log.warning("market_state: sectors group failed at {d}: {e}", d=as_of, e=str(exc))
        return DS.unavailable(cutoff, inclusive, f"error: {type(exc).__name__}")


# ── Storage (insert-only per as_of; a recompute needs --replace) ──────────

_TABLE_SQL = (
    "CREATE TABLE IF NOT EXISTS market_state_daily ("
    " as_of_date DATE PRIMARY KEY,"
    " rule TEXT NOT NULL,"
    " record JSONB NOT NULL,"
    " computed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)"
)


# market_state_daily keeps every version it replaces (#1191). On Postgres the trigger from alembic migration
# market_state_revs_20261125 owns computed_at (naive UTC, the mutation clock) and copies each superseded version
# into market_state_daily_revisions with when it was written, when it was superseded, the reason and the run.
# A replace names both (MarketStateReplacement) and refuses unless exactly one revision lands in its own
# transaction, so a database without the trigger cannot lose a version silently. SQLite (tests) has no trigger:
# its copy of the revisions table exists so readers can be tested on hand-written revisions, and a replace there
# overwrites as before. Every statement is a whole literal with bound values (.claude/rules/security.md).
REVISIONS_TABLE = "market_state_daily_revisions"
REVISIONS_MIGRATION = "market_state_revs_20261125"

_SQLITE_REVISIONS_SQL = (
    "CREATE TABLE IF NOT EXISTS market_state_daily_revisions ("
    " id INTEGER PRIMARY KEY AUTOINCREMENT,"
    " as_of_date DATE NOT NULL,"
    " rule TEXT NOT NULL,"
    " record JSONB NOT NULL,"
    " computed_at TIMESTAMP NOT NULL,"
    " computed_at_by_trigger BOOLEAN NOT NULL,"
    " superseded_at TIMESTAMP NOT NULL,"
    " superseded_by_xid TEXT NOT NULL,"
    " operation TEXT NOT NULL,"
    " reason TEXT NOT NULL,"
    " run_tag TEXT NOT NULL,"
    " attributed BOOLEAN NOT NULL)"
)


def ensure_table(engine: Engine) -> None:
    with engine.begin() as conn:
        conn.execute(text(_TABLE_SQL))
        if conn.dialect.name != "postgresql":
            conn.execute(text(_SQLITE_REVISIONS_SQL))


@dataclass(frozen=True)
class MarketStateReplacement:
    """Why an existing ``market_state_daily`` row is replaced, and by which run; both are kept with the old version."""

    reason: str
    run_tag: str

    def __post_init__(self) -> None:
        for name in ("reason", "run_tag"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"a market_state_daily replacement needs a non-empty {name}")


# Insert-only by default. CAST(... AS JSONB) only on Postgres: SQLite (tests) would coerce the JSON text to a number.
_INSERT_SQL = {
    "postgresql": text("INSERT INTO market_state_daily (as_of_date, rule, record) "
                       "VALUES (:d, :r, CAST(:rec AS JSONB)) ON CONFLICT (as_of_date) DO NOTHING"),
    "other": text("INSERT INTO market_state_daily (as_of_date, rule, record) "
                  "VALUES (:d, :r, :rec) ON CONFLICT (as_of_date) DO NOTHING"),
}
# SQLite only: no trigger, no archive.
_SQLITE_UPSERT_SQL = text("INSERT INTO market_state_daily (as_of_date, rule, record) "
                          "VALUES (:d, :r, :rec) ON CONFLICT (as_of_date) DO UPDATE SET "
                          "rule = EXCLUDED.rule, record = EXCLUDED.record, computed_at = CURRENT_TIMESTAMP")
# Postgres replace: lock the row and ask the trigger's own question (does anything change?), name the reason and
# run for the trigger, update, then count the revision this transaction wrote.
_LOCK_SQL = text("SELECT rule = :r AND record = CAST(:rec AS JSONB) AS same FROM market_state_daily "
                 "WHERE as_of_date = :d FOR UPDATE")
_REASON_SQL = text("SELECT set_config('grid.market_state_reason', :reason, true), "
                   "set_config('grid.market_state_run', :run_tag, true)")
_REPLACE_SQL = text("UPDATE market_state_daily SET rule = :r, record = CAST(:rec AS JSONB) WHERE as_of_date = :d")
_ARCHIVED_SQL = text("SELECT count(*) FROM market_state_daily_revisions WHERE as_of_date = :d "
                     "AND run_tag = :run_tag AND superseded_by_xid = pg_current_xact_id()::text")


def store_market_state(engine: Engine, state: MarketState, *,
                       replace: MarketStateReplacement | None = None) -> bool:
    """Write one record; never change an existing one unless ``replace`` says why.

    Returns True if this call inserted the row or replaced it with a different record, False when a row for that
    date exists and ``replace`` is None, or when the replacement record is identical to the stored one.

    On Postgres a replacement keeps the superseded version in ``market_state_daily_revisions`` with ``replace``'s
    reason and run. It raises RuntimeError, and the transaction rolls back, if no revision landed (the trigger is
    missing). A provisional record (writer mode ``provisional``, #1312) is refused before the table is touched: it
    goes to its own table through :func:`store_provisional_market_state`, never here.
    """
    if is_provisional(state):
        raise ValueError("market_state_daily takes decision records only; a provisional record goes to "
                         "market_state_provisional (#1312)")
    if replace is not None and not isinstance(replace, MarketStateReplacement):
        raise ValueError("a market_state_daily replace names its reason and run: pass a MarketStateReplacement")
    ensure_table(engine)
    params = {"d": state.as_of, "r": RECORD_RULE, "rec": json.dumps(state.to_dict())}
    with engine.begin() as conn:
        if conn.dialect.name != "postgresql":
            return bool(conn.execute(_SQLITE_UPSERT_SQL if replace else _INSERT_SQL["other"], params).rowcount)
        if replace is None:
            return bool(conn.execute(_INSERT_SQL["postgresql"], params).rowcount)
        same = conn.execute(_LOCK_SQL, params).scalar()
        if same is None:                     # no row yet: an insert loses nothing
            return bool(conn.execute(_INSERT_SQL["postgresql"], params).rowcount)
        if same:
            return False
        conn.execute(_REASON_SQL, {"reason": replace.reason, "run_tag": replace.run_tag})
        conn.execute(_REPLACE_SQL, params)
        archived = conn.execute(_ARCHIVED_SQL, {"d": state.as_of, "run_tag": replace.run_tag}).scalar()
        if archived != 1:
            raise RuntimeError(f"market_state_daily {state.as_of}: the replacement left {archived!r} revision rows, "
                               f"not 1; {REVISIONS_TABLE} or its trigger is missing (alembic migration "
                               f"{REVISIONS_MIGRATION}), so nothing was replaced")
    return True


# ── Provisional record at the close (#1312): display only ─────────────────
#
# Owner's decision (bring-up plan rev 100): #1191's previous-session rule stays for anything that decides. A record
# computed at the session's close is for display only, labelled provisional, and kept in its own table, so no reader
# of market_state_daily can pick one up by accident. Same record rule, earlier clock: the writer
# (scripts/run_market_state.py --provisional) runs only at or after the session's close in the pinned XNYS calendar
# and computes with compute_market_state(known_by=that close), an exact availability cutoff (CUTOFF_READS). A rerun
# hours later reads the same inputs, so nothing that reached GRID after the close can appear in it, and it never
# refreshes the FRED vintages. The only reader is the post-close desk brief (analysis/desk_brief_sources.market_state).
# tests/test_market_state_provisional_guard.py keeps it that way.

PROVISIONAL_TABLE = "market_state_provisional"
PROVISIONAL_MODE = "provisional"            # writer_provenance["mode"] of every provisional record
PROVISIONAL_DECISION_USE = "display_only"
PROVISIONAL_LABEL = ("Provisional, display only: computed from the inputs GRID held at the close of session {day} "
                     "({cutoff}); nothing that arrived later is in it. The session's decision record is written to "
                     "market_state_daily the next evening (#1191); nothing that decides reads this one.")
# How each read is cut at the provisional record's availability cutoff (compute_market_state(known_by=...)).
CUTOFF_READS = {
    "raw_series": "pull_timestamp at or before the cutoff only: a modeled known-at date never admits a row first "
                  "pulled later; a release override still delays one until its UTC day has ended",
    "fred_vintages": "fetched_at at or before the cutoff; each version's interval rebuilt from the versions known "
                     "then (the stored realtime_end is extended in place by later refreshes and is not read)",
    "dealer_gex_daily": "created_at at or before the cutoff; a row without one is not known",
    "kxfed": "raw_series KALSHI:KXFED-* rows (source Kalshi) available at or before the cutoff: the writer's "
             "acquisition clock + 1 min, or pull_timestamp (transaction start) + 15 min for older rows, a proxy and "
             "not a persistence receipt; no modeled path; the schedule from rows dated up to each day; priced from "
             "raw_payload all_strikes, never the value column (intelligence/regime/policy_path.py)",
    "desk_state": "the desk row's computed_at at or before the cutoff (the sectors group, #1417); the writer's own "
                  "clock, not proof of visibility; only the row for the session or the one before it",
    "sp500_membership": "not cut: the member file keeps no history, so breadth under a cutoff uses the members the "
                        "file lists now; the member closes are raw_series rows and are cut as above",
    "resolved_series": "not read: it keeps no write clock (the resolver stamps release_date with the raw pull "
                       "date), so SPY comes from YF:SPY:close by pull_timestamp, the record's own fallback basis",
}
# The table is created by the reviewed migration migrations/versions/market_state_prov_20261122.py; production
# never runs CREATE TABLE for it. This copy exists for SQLite tests only and keeps the same columns
# (tests/test_market_state_provisional_migration.py). record is TEXT here because a JSONB column would get numeric
# affinity on SQLite.
_PROVISIONAL_TABLE_SQL = text(
    "CREATE TABLE IF NOT EXISTS market_state_provisional ("
    " as_of_date DATE PRIMARY KEY,"
    " rule TEXT NOT NULL,"
    " record TEXT NOT NULL,"
    " computed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,"
    " provisional BOOLEAN NOT NULL DEFAULT TRUE CHECK (provisional))"
)
PROVISIONAL_MIGRATION = "market_state_prov_20261122"

_PROVISIONAL_INSERT_SQL = {
    ("postgresql", False): text("INSERT INTO market_state_provisional (as_of_date, rule, record, provisional) "
                                "VALUES (:d, :r, CAST(:rec AS JSONB), TRUE) ON CONFLICT (as_of_date) DO NOTHING"),
    ("postgresql", True): text("INSERT INTO market_state_provisional (as_of_date, rule, record, provisional) "
                               "VALUES (:d, :r, CAST(:rec AS JSONB), TRUE) ON CONFLICT (as_of_date) DO UPDATE SET "
                               "rule = EXCLUDED.rule, record = EXCLUDED.record, computed_at = CURRENT_TIMESTAMP"),
    ("other", False): text("INSERT INTO market_state_provisional (as_of_date, rule, record, provisional) "
                           "VALUES (:d, :r, :rec, TRUE) ON CONFLICT (as_of_date) DO NOTHING"),
    ("other", True): text("INSERT INTO market_state_provisional (as_of_date, rule, record, provisional) "
                          "VALUES (:d, :r, :rec, TRUE) ON CONFLICT (as_of_date) DO UPDATE SET "
                          "rule = EXCLUDED.rule, record = EXCLUDED.record, computed_at = CURRENT_TIMESTAMP"),
}


def is_provisional(state: MarketState) -> bool:
    """True for a record the provisional writer made (its provenance says mode ``provisional``)."""
    return (state.writer_provenance or {}).get("mode") == PROVISIONAL_MODE


def provisional_record(state: MarketState) -> dict[str, Any]:
    """The stored form of a provisional record: the record itself plus its display-only label and clocks.

    Raises ValueError unless the provisional writer made it (provenance mode ``provisional``) and it was computed
    with the availability cutoff its provenance names, so neither the label nor a cutoff can be claimed by a record
    that does not have them.
    """
    prov = state.writer_provenance or {}
    if prov.get("mode") != PROVISIONAL_MODE:
        raise ValueError("a provisional record needs writer provenance with mode 'provisional' "
                         "(scripts/run_market_state.py --provisional)")
    cutoff = ((state.source_lineage or {}).get("availability_cutoff") or {}).get("at")
    if cutoff is None or cutoff != prov.get("availability_cutoff"):
        raise ValueError("a provisional record must be computed with the availability cutoff its provenance names "
                         "(compute_market_state(known_by=the session's close))")
    computed = prov.get("started_at")
    after = (datetime.fromisoformat(computed) - datetime.fromisoformat(cutoff)).total_seconds() / 60 if computed else None
    return {**state.to_dict(), "provisional": True, "decision_use": PROVISIONAL_DECISION_USE,
            "label": PROVISIONAL_LABEL.format(day=state.as_of.isoformat(), cutoff=cutoff),
            "availability": f"inputs GRID held at {cutoff}, each read cut on its own stored clock (CUTOFF_READS)",
            "availability_cutoff": cutoff, "computed_at": computed,
            "minutes_after_close": round(after, 1) if after is not None else None}


def ensure_provisional_table(engine: Engine) -> None:
    """SQLite (tests) only. Elsewhere the table comes from migration ``market_state_prov_20261122``."""
    if engine.dialect.name != "sqlite":
        raise RuntimeError(f"{PROVISIONAL_TABLE} is created by alembic migration {PROVISIONAL_MIGRATION}; "
                           "production never creates it at runtime")
    with engine.begin() as conn:
        conn.execute(_PROVISIONAL_TABLE_SQL)


def store_provisional_market_state(engine: Engine, state: MarketState, *, replace: bool = False) -> bool:
    """Write one provisional record (insert-only per date; ``replace`` rewrites it). False when one exists.

    Never creates the table outside SQLite: on Postgres a missing table is an error naming the migration.
    """
    rec = provisional_record(state)
    if engine.dialect.name == "sqlite":
        ensure_provisional_table(engine)
    else:
        from sqlalchemy import inspect

        if not inspect(engine).has_table(PROVISIONAL_TABLE):
            raise RuntimeError(f"{PROVISIONAL_TABLE} is missing: apply alembic migration {PROVISIONAL_MIGRATION}")
    with engine.begin() as conn:
        dialect = "postgresql" if conn.dialect.name == "postgresql" else "other"
        res = conn.execute(_PROVISIONAL_INSERT_SQL[(dialect, bool(replace))],
                           {"d": state.as_of, "r": RECORD_RULE, "rec": json.dumps(rec)})
    return bool(res.rowcount)
