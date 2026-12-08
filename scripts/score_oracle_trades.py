#!/usr/bin/env python3
"""
Score Oracle Trades -- CLI caller of the realized-outcome grader.

Grading (which settled close counts, the return on the entry's split basis,
the Verdict, the guarded pending-to-final write, Held / No data) lives in
``evaluation/realized_outcomes.py``. This CLI runs one
``grade_due_predictions`` pass under its LIVE_RULE, writes lessons for the
Verdicts it won after each commit, and prints a scorecard. It is invoked by
the hourly catch-up script as well as by hand.

Direction is read, never rewritten: BULLISH is graded as CALL, BEARISH as
PUT, anything else is closed as No data "Direction not gradeable".

``--rescore-no-data`` and ``--rescore-splits`` are frozen history: the
hindsight rescores of 2026-11 (bug-closed no_data rows, split-spanning
verdicts) under oracle_expiry_close_v2 (the read_window reader). They keep
their own close lookup below so their recorded projections stay
reproducible; nothing new calls them. Dry run unless ``--apply``; with ``--apply`` they only append to
``oracle_prediction_rescores`` (exploratory hindsight, never official) and
never update oracle_predictions.
"""

import argparse
import importlib.util
import json
import os
import sys
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from loguru import logger as log
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import Engine

# Every first-party (repo-root) import this module needs -- directly or,
# like intelligence.postmortem below, lazily inside a function -- must be
# resolvable BEFORE the sys.path insertion further down ever has a chance
# to run. See that insertion's own comment for why, and
# tests/test_score_oracle_trades_stale_repo_shadow.py for the regression
# proof (it also covers db and intelligence.postmortem, which this module
# does not import itself but which must be equally unaffected by anything
# this import does to sys.path).
from config import settings
from evaluation.realized_outcomes import (
    NO_DATA_TAG_OPEN,
    NOTE_NO_PRICE,
    NOTE_NO_SESSION,
    SPLIT_RULE,
    V2_1,
    close_series_id,
    expiry_session_date,
    grade_due_predictions,
    is_crypto,
    session_close_utc,
    session_settled_utc,
    verdict_for,
    yf_symbol,
)
from store.observations import (
    Observation,
    SplitEvent,
    price_in_basis,
    read_splits,
    read_window,
)

# Compute-node fallback for a genuinely standalone
# `python scripts/score_oracle_trades.py` invocation whose CWD/PYTHONPATH
# does not already make this repo importable. Two guards, both required:
#
# * `__name__ == "__main__"` -- this must NEVER run when the module is
#   merely imported (Hermes's oracle step imports its close helpers, and
#   every caller -- directly or transitively -- must not have
#   sys.path mutated as a side effect). The imports above already
#   succeeded by this point however this module ended up loaded, so this
#   line can only ever add a path, never fix a failure that already
#   happened.
# * `importlib.util.find_spec("config") is None` -- even under direct
#   execution, only insert the fallback if this repo is not ALREADY
#   importable (e.g. via PYTHONPATH or CWD). Preferring whatever already
#   resolves correctly over a hardcoded, potentially stale path is strictly
#   safer, and `find_spec` never imports/executes `config` -- it only
#   locates it.
#
# /data/grid_v4/grid_repo is a STALE checkout confirmed on grid-svr
# (revision 5facbdf0, no oracle/entry_price_policy.py) and on the gridz4
# PostgreSQL-proof host. The previous, unconditional
# `sys.path.insert(0, "/data/grid_v4/grid_repo")` ran on every import of
# this module, on every host where that directory exists, for the rest of
# the process's lifetime -- shadowing this repo's real `oracle`, `config`
# and any other first-party package for every import that happened to run
# after it, not just the first one (reproduced: ModuleNotFoundError on
# oracle.entry_price_policy during pytest collection, and separately on
# scripts/score_oracle_trades.py's own real scorer-path PostgreSQL proof).
# The fallback is now this file's own repo root, never a hard-coded
# checkout: grid_repo is being retired (moved aside) on grid-svr.
if __name__ == "__main__" and importlib.util.find_spec("config") is None:
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

def get_yf_symbol(ticker: str) -> str:
    return yf_symbol(ticker)


# ── Frozen: the v2 expiry close lookup used by the 2026-11 rescores ────────
#
# Live grading reads through evaluation/realized_outcomes.py. What follows is
# kept only for rescore_no_data / rescore_splits (frozen history).
#
# Root cause this replaces (measured on griddb 2026-11-06, read only): every
# one of the 15,792 dedup_keep rows noted "No price data at expiry" was
# stamped at 00:00-01:59 UTC *on its own expiry date* (scored_at::date -
# expiry = 0 for all of them). The old get_price_for_date() returned None for
# "the expiry-day close does not exist yet" (its same-day guard, added after
# 2026-05-15) and score_one_chunk() treated that None as final and wrote
# verdict='no_data'. So every row whose expiry fell after 05-15 was closed as
# unscorable hours before the market even opened on its expiry day, and a
# weekend expiry (no close ever exists on that date) could never price at all.
# The closes were there: raw_series held TIINGO/yfinance closes for the same
# tickers and dates (e.g. SPY 2026-11-03 754.35, pulled 23:35Z that day).
#
# The rule below (EXPIRY_CLOSE_RULE) is what the live scorer used until it
# moved to evaluation/realized_outcomes.py (as oracle_expiry_close_v2_1, read
# through read_completed_closes), and what the hindsight rescores use:
#
# * Prices come only from ``raw_series`` through ``store/observations.py``:
#   SUCCESS rows, the latest vintage per obs_date, ``YF:{symbol}:close`` (raw,
#   unadjusted -- the same basis as entry_price, which oracle/engine.py takes
#   from options_daily_signals.spot_price), one source per price
#   (PRICE_SOURCES order: TIINGO, then yfinance).
# * A close counts only once its session is settled: the vintage must have
#   been pulled at or after 17:00 America/New_York on its obs_date (crypto: the
#   end of the UTC day). An intraday capture is never a close.
# * Trading-day expiry: the close dated exactly on the expiry date. No
#   earlier close stands in for it.
# * Non-trading expiry (weekend / NYSE holiday): the close of the last trading
#   day BEFORE the expiry -- the last price that existed at the expiry
#   instant. Never the next trading day's close: that is data from after
#   expiry (lookahead).
# * Nothing dated after the expiry is ever read (``as_of=expiry`` bound).
# * A prediction created at or after that session's 16:00 ET close (e.g.
#   created Saturday, expiring Sunday) saw no session at all; it is no_data
#   with NOTE_NO_SESSION rather than scored against a price it already knew.
# * A missing close leaves the row 'pending' until EXPIRY_CLOSE_GRACE_DAYS
#   after the session settled; only then is it closed as no_data.

EXPIRY_CLOSE_RULE = "oracle_expiry_close_v2"
PRICE_SOURCES: tuple[str, ...] = ("TIINGO", "yfinance")
EXPIRY_CLOSE_GRACE_DAYS = 4
_NY = ZoneInfo("America/New_York")
# Longest US equity closure is 4 calendar days (e.g. Good Friday weekend
# plus margin); a gap longer than this is missing data, not a holiday.
_MAX_SESSION_LOOKBACK_DAYS = 7

PriceBook = dict[str, dict[date, Observation]]
SplitBook = dict[str, list[SplitEvent]]

# ── Stock splits (W2-10) ────────────────────────────────────────────────────
#
# entry_price is the as-traded spot when the prediction was made; the expiry
# close is the as-traded print on the session date. A split between the two
# (NVDA 10-for-1 on 2024-06-10) made a flat stock score as -90% and a 1-for-10
# reverse split as +900%. The expiry close is therefore put on the entry's
# share basis with store.observations.price_in_basis before the verdict: only
# splits dated after the creation date and on/before the session date are
# applied (never a split that had not happened by the expiry), and a yfinance
# vintage pulled after a later split is first restored to as-traded.
# SPLIT_RULE (evaluation.realized_outcomes) is stamped into score_notes
# whenever a factor != 1 was applied.


def _as_utc(ts: Any) -> datetime | None:
    """psycopg2 hands back aware datetimes; SQLite fixtures hand back text."""
    if ts is None:
        return None
    if not isinstance(ts, datetime):
        try:
            ts = datetime.fromisoformat(str(ts))
        except ValueError:
            return None
    return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)


def _as_date(v: Any) -> date:
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, date):
        return v
    return date.fromisoformat(str(v)[:10])


def load_expiry_closes(
    conn: Any,
    tickers: list[str],
    start: date,
    end: date,
    *,
    as_of_ts: datetime | None = None,
) -> PriceBook:
    """Settled raw closes per ticker and obs_date in ``[start, end]``.

    One bounded ``read_window`` per (ticker, source): SUCCESS only, latest
    vintage per obs_date, never an obs_date after ``end``. For each date the
    first source in PRICE_SOURCES whose latest vintage was pulled after the
    session settled wins; sources are never blended within one price.
    """
    book: PriceBook = {}
    for ticker in sorted(set(tickers)):
        sid = close_series_id(ticker)
        chosen: dict[date, Observation] = {}
        for source in PRICE_SOURCES:
            for obs in read_window(
                conn, sid, source=source, start=start, as_of=end, as_of_ts=as_of_ts,
            ):
                if obs.obs_date in chosen or not (obs.value > 0):
                    continue
                pulled = _as_utc(obs.pull_timestamp)
                if pulled is None or pulled < session_settled_utc(ticker, obs.obs_date):
                    continue  # intraday/unsettled capture: not a close
                chosen[obs.obs_date] = obs
        if chosen:
            book[ticker] = chosen
    return book


def load_split_book(
    conn: Any, tickers: list[str], *, as_of_ts: datetime | None = None,
) -> SplitBook:
    """Recorded splits per ticker (``YF:{symbol}:split_factor``), as known at ``as_of_ts``."""
    book: SplitBook = {}
    for ticker in sorted(set(tickers)):
        if is_crypto(ticker):
            continue
        events = read_splits(conn, get_yf_symbol(ticker), as_of_ts=as_of_ts)
        if events:
            book[ticker] = events
    return book


def _created_date(created_at: Any) -> date | None:
    created = _as_utc(created_at)
    if created is None:
        return None
    return created.astimezone(_NY).date()


def split_adjusted_close(
    splits: SplitBook | None, ticker: str, price: float, session: date, *,
    created_at: Any, source: str | None = None, pull_timestamp: Any = None,
) -> tuple[float, float]:
    """``(price on the entry's share basis, factor applied)`` for one expiry close.

    ``factor`` is ``adjusted / price`` (1.0 when no recorded split falls in
    ``(creation date, session]`` and the vintage needs no basis repair).
    """
    events = (splits or {}).get(ticker)
    entry_day = _created_date(created_at)
    if not events or entry_day is None or price <= 0:
        return price, 1.0
    adjusted = price_in_basis(
        price, session, basis_date=entry_day, splits=events,
        source=source, pull_timestamp=_as_utc(pull_timestamp),
    )
    return adjusted, adjusted / price


@dataclass(frozen=True)
class ExpiryClose:
    """Outcome of the expiry-close lookup for one prediction.

    ``status`` is ``priced`` (price + provenance set), ``pending`` (the close
    may still arrive: write nothing) or ``no_data`` (final, ``note`` says why).
    """

    status: str
    price: float | None = None
    session_date: date | None = None
    source: str | None = None
    pull_timestamp: datetime | None = None
    note: str | None = None


def resolve_expiry_close(
    book: PriceBook,
    ticker: str,
    expiry: Any,
    *,
    created_at: Any,
    now: datetime,
) -> ExpiryClose:
    """Apply EXPIRY_CLOSE_RULE (see the block comment above) to one prediction."""
    expiry_d = _as_date(expiry)
    session = expiry_session_date(ticker, expiry_d)
    if session is None:
        return ExpiryClose("no_data", note=NOTE_NO_PRICE)
    created = _as_utc(created_at)
    if created is not None and created >= session_close_utc(ticker, session):
        return ExpiryClose("no_data", session_date=session, note=NOTE_NO_SESSION)
    obs = book.get(ticker, {}).get(session)
    if obs is not None:
        return ExpiryClose(
            "priced", price=float(obs.value), session_date=session,
            source=obs.source, pull_timestamp=obs.pull_timestamp,
        )
    deadline = session_settled_utc(ticker, session) + timedelta(days=EXPIRY_CLOSE_GRACE_DAYS)
    if now < deadline:
        return ExpiryClose("pending", session_date=session)
    return ExpiryClose("no_data", session_date=session, note=NOTE_NO_PRICE)


def classify_outcome(
    direction: str, entry: float, actual: float, expected: float | None,
) -> tuple[str, float, float] | None:
    """``(verdict, actual_move_pct, pnl_pct)`` or None for a non-CALL/PUT row (frozen v2).

    The thresholds are v2's, unchanged in oracle_expiry_close_v2_1.
    """
    if direction not in ("CALL", "PUT"):
        return None
    return verdict_for(direction, entry, actual, expected, V2_1)


def _score_note(entry: float, res: ExpiryClose, actual_move: float, factor: float = 1.0) -> str:
    if abs(factor - 1.0) > 1e-9:
        actual = res.price * factor
        return (
            f"Entry ${entry:.2f} → Actual ${actual:.2f} ({actual_move:+.1f}%) "
            f"[close {res.session_date} {res.source} ${res.price:.2f} x{factor:g} split, "
            f"{EXPIRY_CLOSE_RULE}, {SPLIT_RULE}]"
        )
    return (
        f"Entry ${entry:.2f} → Actual ${res.price:.2f} ({actual_move:+.1f}%) "
        f"[close {res.session_date} {res.source}, {EXPIRY_CLOSE_RULE}]"
    )


# ── Hindsight rescore of the bug-closed no_data rows (frozen history) ─────
#
# The rows the old lookup closed as NOTE_NO_PRICE are final in
# oracle_predictions and stay exactly as they are: prediction/score rows are
# immutable. A rescore is an additive record in its own table, one row per
# (prediction_id, scoring_version), written with ON CONFLICT DO NOTHING so a
# second run inserts nothing new.
#
# It is exploratory hindsight, not a forward score: the rule was settled after
# these outcomes were observable. Every row carries score_class =
# 'exploratory_hindsight' and official = FALSE, both pinned by CHECK
# constraints, so it can never be read as an official (E2) score. Readers of
# oracle_predictions (scoreboard, calibration, model stats, success lessons)
# never see these rows, and oracle_models is never touched by a rescore.

RESCORE_TABLE = "oracle_prediction_rescores"
RESCORE_SCORING_VERSION = "oracle_rescore_hindsight_v1"
RESCORE_SCORE_CLASS = "exploratory_hindsight"

# The table's shape is owned by migration op_rescores_no_data_20261203 (No data rows,
# status / reason / evidence, append-only triggers). This frozen DDL only creates the
# earlier shape on a database that has neither; its inserts do not name status and
# land as Verdicts through the column default.
_RESCORE_DDL = """
CREATE TABLE IF NOT EXISTS oracle_prediction_rescores (
    prediction_id TEXT NOT NULL,
    scoring_version TEXT NOT NULL,
    score_class TEXT NOT NULL CHECK (score_class = 'exploratory_hindsight'),
    official BOOLEAN NOT NULL DEFAULT FALSE CHECK (official = FALSE),
    prior_verdict TEXT NOT NULL,
    prior_score_notes TEXT,
    verdict TEXT NOT NULL CHECK (verdict IN ('hit', 'partial', 'miss')),
    entry_price DOUBLE PRECISION NOT NULL,
    actual_price DOUBLE PRECISION NOT NULL,
    actual_move_pct DOUBLE PRECISION NOT NULL,
    pnl_pct DOUBLE PRECISION NOT NULL,
    price_session_date DATE NOT NULL,
    price_source TEXT,
    price_pull_timestamp TIMESTAMPTZ,
    expiry_rule TEXT NOT NULL,
    notes TEXT,
    rescored_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (prediction_id, scoring_version)
)
"""

_RESCORE_INSERT = """
INSERT INTO oracle_prediction_rescores (
    prediction_id, scoring_version, score_class, official,
    prior_verdict, prior_score_notes, verdict,
    entry_price, actual_price, actual_move_pct, pnl_pct,
    price_session_date, price_source, price_pull_timestamp,
    expiry_rule, notes, rescored_at
) VALUES (
    :prediction_id, :scoring_version, :score_class, FALSE,
    :prior_verdict, :prior_score_notes, :verdict,
    :entry_price, :actual_price, :actual_move_pct, :pnl_pct,
    :price_session_date, :price_source, :price_pull_timestamp,
    :expiry_rule, :notes, :rescored_at
)
ON CONFLICT (prediction_id, scoring_version) DO NOTHING
"""

# Only rows the price-lookup bug closed: a NEUTRAL row or a NULL/zero entry is
# unscorable for its own reason and is not a candidate. The grader in
# evaluation/realized_outcomes.py stores the same legacy note followed by a
# " [rule, reason=..., session=...]" tag, so the note matches bare or tagged:
# exactly the rows this query matched before the tag existed.
_RESCORE_CANDIDATES = """
SELECT p.id, p.ticker, p.direction, p.entry_price, p.expiry,
       p.expected_move_pct, p.created_at, p.dedup_keep, p.verdict, p.score_notes
FROM oracle_predictions p
WHERE p.verdict = 'no_data'
  AND (p.score_notes = :note OR p.score_notes LIKE :note_tagged)
  AND p.entry_price > 0
  AND p.direction IN ('CALL', 'PUT')
ORDER BY p.expiry, p.id
"""


def _rescore_table_exists(conn: Any) -> bool:
    return inspect(conn).has_table(RESCORE_TABLE)


def rescore_no_data(engine: Engine, *, apply: bool, now: datetime | None = None) -> dict[str, Any]:
    """Re-price bug-closed no_data rows under EXPIRY_CLOSE_RULE; project or append.

    Dry run (``apply=False``) runs in a READ ONLY transaction on PostgreSQL and
    writes nothing anywhere. ``apply=True`` creates the rescore table if needed
    and appends one row per newly priced prediction; oracle_predictions and
    oracle_models are never written. Returns the projection either way.
    """
    now = now or datetime.now(timezone.utc)
    pg = engine.dialect.name == "postgresql"
    with engine.connect() as conn:
        if pg:
            conn.execute(text("SET TRANSACTION READ ONLY"))
            conn.execute(text("SET LOCAL statement_timeout = '600s'"))
        candidates = conn.execute(text(_RESCORE_CANDIDATES), {
            "note": NOTE_NO_PRICE, "note_tagged": NOTE_NO_PRICE + NO_DATA_TAG_OPEN + "%",
        }).fetchall()
        already: set[str] = set()
        if _rescore_table_exists(conn):
            already = {
                r[0] for r in conn.execute(text(
                    "SELECT prediction_id FROM oracle_prediction_rescores "
                    "WHERE scoring_version = :v"
                ), {"v": RESCORE_SCORING_VERSION}).fetchall()
            }
        book: PriceBook = {}
        if candidates:
            start = min(_as_date(r[4]) for r in candidates) - timedelta(days=_MAX_SESSION_LOOKBACK_DAYS)
            end = max(_as_date(r[4]) for r in candidates)
            book = load_expiry_closes(
                conn, sorted({r[1] for r in candidates}), start, end, as_of_ts=now,
            )
        dedup_verdicts = {
            r[0]: int(r[1]) for r in conn.execute(text(
                "SELECT verdict, COUNT(*) FROM oracle_predictions "
                "WHERE dedup_keep GROUP BY verdict"
            )).fetchall()
        }
        official_dates = {
            _as_date(r[0]) for r in conn.execute(text(
                "SELECT DISTINCT expiry FROM oracle_predictions "
                "WHERE dedup_keep AND verdict IN ('hit', 'miss', 'partial')"
            )).fetchall()
        }
        conn.rollback()

    tally: dict[str, dict[str, int]] = {"dedup_keep": {}, "other": {}}
    new_dates: set[date] = set()
    inserts: list[dict[str, Any]] = []
    for pred_id, ticker, direction, entry, expiry, expected, created_at, keep, prior, notes in candidates:
        bucket = tally["dedup_keep" if keep else "other"]
        bucket["candidates"] = bucket.get("candidates", 0) + 1
        if pred_id in already:
            bucket["already_rescored"] = bucket.get("already_rescored", 0) + 1
            continue
        res = resolve_expiry_close(book, ticker, expiry, created_at=created_at, now=now)
        if res.status != "priced":
            key = "still_pending_close" if res.status == "pending" else (
                "no_session" if res.note == NOTE_NO_SESSION else "still_no_price")
            bucket[key] = bucket.get(key, 0) + 1
            continue
        outcome = classify_outcome(direction, float(entry), res.price, expected)
        if outcome is None:
            continue
        verdict, move, pnl = outcome
        bucket[verdict] = bucket.get(verdict, 0) + 1
        if keep:
            new_dates.add(_as_date(expiry))
        inserts.append({
            "prediction_id": pred_id, "scoring_version": RESCORE_SCORING_VERSION,
            "score_class": RESCORE_SCORE_CLASS, "prior_verdict": prior,
            "prior_score_notes": notes, "verdict": verdict,
            "entry_price": float(entry), "actual_price": res.price,
            "actual_move_pct": round(move, 4), "pnl_pct": round(pnl, 4),
            "price_session_date": res.session_date, "price_source": res.source,
            "price_pull_timestamp": res.pull_timestamp,
            "expiry_rule": EXPIRY_CLOSE_RULE,
            "notes": _score_note(float(entry), res, move), "rescored_at": now,
        })

    keep_tally = tally["dedup_keep"]
    newly_priced_keep = sum(keep_tally.get(v, 0) for v in ("hit", "miss", "partial"))
    total_keep = sum(dedup_verdicts.values())
    no_data_after = dedup_verdicts.get("no_data", 0) - newly_priced_keep
    projection: dict[str, Any] = {
        "mode": "apply" if apply else "dry_run",
        "scoring_version": RESCORE_SCORING_VERSION,
        "score_class": RESCORE_SCORE_CLASS,
        "expiry_rule": EXPIRY_CLOSE_RULE,
        "as_of": now.isoformat(),
        "tickers_with_closes": len(book),
        "tally": tally,
        "dedup_keep_verdicts_before": dedup_verdicts,
        "dedup_keep_no_data_share_before": round(dedup_verdicts.get("no_data", 0) / total_keep, 4) if total_keep else None,
        "dedup_keep_no_data_share_after": round(no_data_after / total_keep, 4) if total_keep else None,
        "official_scored_expiry_dates": len(official_dates),
        "rescored_expiry_dates": len(new_dates),
        "expiry_dates_scored_combined": len(official_dates | new_dates),
        "rows_to_append": len(inserts),
        "rows_appended": 0,
    }

    if apply and inserts:
        with engine.begin() as conn:
            conn.execute(text(_RESCORE_DDL))
            appended = sum(
                conn.execute(text(_RESCORE_INSERT), row).rowcount or 0 for row in inserts
            )
        projection["rows_appended"] = appended
    return projection


# ── Split rescore (W2-10) ───────────────────────────────────────────────────
#
# Verdicts written before SPLIT_RULE compared a pre-split entry with a
# post-split close. They stay exactly as they are; the corrected score is an
# additive oracle_prediction_rescores row under SPLIT_RESCORE_SCORING_VERSION
# (exploratory hindsight, official = FALSE, same CHECK constraints). Covered:
# official verdicts (hit/partial/miss) and oracle_rescore_hindsight_v1 rows
# whose (creation date, expiry] window contains a recorded split. The close is
# re-read under EXPIRY_CLOSE_RULE and put on the entry's share basis. When the
# rule finds no settled close (older verdicts were priced from
# options_daily_signals spot, e.g. IWF/VGT in April 2026), the price the
# verdict itself recorded (actual_price, as-traded at expiry) is re-based
# instead and labelled price_source = STORED_PRICE_SOURCE.

SPLIT_RESCORE_SCORING_VERSION = "oracle_rescore_split_adjusted_v1"
STORED_PRICE_SOURCE = "stored_actual_price"

_SPLIT_OFFICIAL_CANDIDATES = """
SELECT p.id, p.direction, p.entry_price, p.expiry, p.expected_move_pct,
       p.created_at, p.dedup_keep, p.verdict, p.score_notes, p.actual_price
FROM oracle_predictions p
WHERE p.ticker = :ticker
  AND p.verdict IN ('hit', 'partial', 'miss')
  AND p.direction IN ('CALL', 'PUT')
  AND p.entry_price > 0
  AND p.created_at < :split_start
  AND p.expiry >= :split_date
"""

_SPLIT_RESCORED_CANDIDATES = """
SELECT p.id, p.direction, r.entry_price, p.expiry, p.expected_move_pct,
       p.created_at, p.dedup_keep, r.verdict, r.notes, r.actual_price
FROM oracle_prediction_rescores r
JOIN oracle_predictions p ON p.id = r.prediction_id
WHERE r.scoring_version = :prior_version
  AND p.ticker = :ticker
  AND p.direction IN ('CALL', 'PUT')
  AND r.entry_price > 0
  AND p.created_at < :split_start
  AND p.expiry >= :split_date
"""


def rescore_splits(
    engine: Engine, *, apply: bool, now: datetime | None = None,
) -> dict[str, Any]:
    """Re-score verdicts whose window spans a recorded split; project or append.

    Dry run (``apply=False``) runs READ ONLY on PostgreSQL and writes nothing.
    ``apply=True`` appends one ``SPLIT_RESCORE_SCORING_VERSION`` row per
    affected prediction (ON CONFLICT DO NOTHING); oracle_predictions and
    oracle_models are never written.
    """
    now = now or datetime.now(timezone.utc)
    pg = engine.dialect.name == "postgresql"
    candidates: dict[str, dict[str, Any]] = {}
    books: dict[str, PriceBook] = {}
    with engine.connect() as conn:
        if pg:
            conn.execute(text("SET TRANSACTION READ ONLY"))
            conn.execute(text("SET LOCAL statement_timeout = '600s'"))
        tickers = [r[0] for r in conn.execute(text(
            "SELECT DISTINCT ticker FROM oracle_predictions WHERE ticker IS NOT NULL"
        )).fetchall()]
        splits = load_split_book(conn, tickers, as_of_ts=now)
        has_rescores = _rescore_table_exists(conn)
        already: set[str] = set()
        if has_rescores:
            already = {r[0] for r in conn.execute(text(
                "SELECT prediction_id FROM oracle_prediction_rescores WHERE scoring_version = :v"
            ), {"v": SPLIT_RESCORE_SCORING_VERSION}).fetchall()}
        for ticker, events in sorted(splits.items()):
            for ev in events:
                params = {
                    "ticker": ticker, "split_date": ev.effective_date,
                    "split_start": datetime.combine(ev.effective_date, time.min, _NY).astimezone(timezone.utc),
                }
                queries = [("official", _SPLIT_OFFICIAL_CANDIDATES, params)]
                if has_rescores:
                    queries.append(("rescore_v1", _SPLIT_RESCORED_CANDIDATES,
                                    {**params, "prior_version": RESCORE_SCORING_VERSION}))
                for kind, sql, bound in queries:
                    for row in conn.execute(text(sql), bound).fetchall():
                        candidates.setdefault(row[0], {"ticker": ticker, "kind": kind, "row": row})
        by_ticker: dict[str, list[date]] = {}
        for c in candidates.values():
            by_ticker.setdefault(c["ticker"], []).append(_as_date(c["row"][3]))
        for ticker, expiries in by_ticker.items():
            books[ticker] = load_expiry_closes(
                conn, [ticker], min(expiries) - timedelta(days=_MAX_SESSION_LOOKBACK_DAYS),
                max(expiries), as_of_ts=now,
            ).get(ticker, {})
        conn.rollback()

    tally: dict[str, dict[str, int]] = {}
    inserts: list[dict[str, Any]] = []
    for pred_id, c in sorted(candidates.items()):
        ticker, kind = c["ticker"], c["kind"]
        (_id, direction, entry, expiry, expected, created_at, keep, prior, prior_notes,
         stored_actual) = c["row"]
        bucket = tally.setdefault(f"{kind}:{'dedup_keep' if keep else 'other'}", {})
        bucket["spanning_split"] = bucket.get("spanning_split", 0) + 1
        if pred_id in already:
            bucket["already_rescored"] = bucket.get("already_rescored", 0) + 1
            continue
        res = resolve_expiry_close({ticker: books.get(ticker, {})}, ticker, expiry,
                                   created_at=created_at, now=now)
        if res.status != "priced" and stored_actual is not None and float(stored_actual) > 0:
            res = ExpiryClose(
                "priced", price=float(stored_actual),
                session_date=expiry_session_date(ticker, _as_date(expiry)) or _as_date(expiry),
                source=STORED_PRICE_SOURCE,
            )
            bucket["stored_price"] = bucket.get("stored_price", 0) + 1
        if res.status != "priced":
            bucket["no_close"] = bucket.get("no_close", 0) + 1
            continue
        actual, factor = split_adjusted_close(
            splits, ticker, res.price, res.session_date, created_at=created_at,
            source=res.source, pull_timestamp=res.pull_timestamp,
        )
        if abs(factor - 1.0) <= 1e-9:
            bucket["factor_one"] = bucket.get("factor_one", 0) + 1
            continue
        outcome = classify_outcome(direction, float(entry), actual, expected)
        if outcome is None:
            continue
        verdict, move, pnl = outcome
        change = f"{prior}->{verdict}"
        bucket[change] = bucket.get(change, 0) + 1
        inserts.append({
            "prediction_id": pred_id, "scoring_version": SPLIT_RESCORE_SCORING_VERSION,
            "score_class": RESCORE_SCORE_CLASS, "prior_verdict": prior,
            "prior_score_notes": prior_notes, "verdict": verdict,
            "entry_price": float(entry), "actual_price": actual,
            "actual_move_pct": round(move, 4), "pnl_pct": round(pnl, 4),
            "price_session_date": res.session_date, "price_source": res.source,
            "price_pull_timestamp": res.pull_timestamp,
            "expiry_rule": f"{EXPIRY_CLOSE_RULE}+{SPLIT_RULE}",
            "notes": _score_note(float(entry), res, move, factor), "rescored_at": now,
        })

    projection: dict[str, Any] = {
        "mode": "apply" if apply else "dry_run",
        "scoring_version": SPLIT_RESCORE_SCORING_VERSION,
        "score_class": RESCORE_SCORE_CLASS,
        "expiry_rule": f"{EXPIRY_CLOSE_RULE}+{SPLIT_RULE}",
        "as_of": now.isoformat(),
        "tickers_with_recorded_splits": len(splits),
        "split_events": sum(len(v) for v in splits.values()),
        "candidates_spanning_split": len(candidates),
        "tally": tally,
        "rows_to_append": len(inserts),
        "rows_appended": 0,
    }
    if apply and inserts:
        with engine.begin() as conn:
            conn.execute(text(_RESCORE_DDL))
            projection["rows_appended"] = sum(
                conn.execute(text(_RESCORE_INSERT), row).rowcount or 0 for row in inserts
            )
    return projection


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--chunk-size", type=int, default=5000,
        help="Rows processed per transaction (default 5000). Lower for less "
             "lock pressure on a busy DB; higher for fewer round-trips.",
    )
    ap.add_argument(
        "--max-rows", type=int, default=None,
        help="Stop after reading this many due pending rows (default: "
             "all). Useful for a probe run before the full sweep.",
    )
    ap.add_argument(
        "--rescore-no-data", action="store_true",
        help="Re-price rows closed as 'No price data at expiry' under "
             f"{EXPIRY_CLOSE_RULE} and print the projection. Dry run (read "
             "only) unless --apply. Skips the normal scoring steps.",
    )
    ap.add_argument(
        "--rescore-splits", action="store_true",
        help="Re-score official verdicts and hindsight-v1 rescores whose "
             "window spans a recorded split (YF:{T}:split_factor) under "
             f"{SPLIT_RULE}; print the projection. Dry run unless --apply.",
    )
    ap.add_argument(
        "--apply", action="store_true",
        help=f"With --rescore-no-data / --rescore-splits: append the results to "
             f"{RESCORE_TABLE} (exploratory hindsight, never official). Never "
             "updates oracle_predictions.",
    )
    args = ap.parse_args(argv)
    if args.rescore_no_data and args.rescore_splits:
        ap.error("choose one of --rescore-no-data / --rescore-splits")
    if args.apply and not (args.rescore_no_data or args.rescore_splits):
        ap.error("--apply only applies to --rescore-no-data or --rescore-splits")
    return args


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    engine = create_engine(settings.DB_URL)

    if args.rescore_no_data:
        projection = rescore_no_data(engine, apply=args.apply)
        print(json.dumps(projection, indent=2, default=str))
        return
    if args.rescore_splits:
        projection = rescore_splits(engine, apply=args.apply)
        print(json.dumps(projection, indent=2, default=str))
        return

    # Lessons use the same two-sided writer as Hermes, for the Verdicts this
    # run won, after each chunk committed.
    from oracle.engine import OracleEngine

    lesson_writer = OracleEngine.__new__(OracleEngine)
    lesson_writer.engine = engine

    log.info("\n{}", '='*60)
    log.info("ORACLE TRADE SCORER")
    log.info("{}", '='*60)
    run = grade_due_predictions(
        engine,
        on_committed=lesson_writer._write_graded_lessons,
        chunk_size=args.chunk_size,
        max_rows=args.max_rows,
    )
    summary = run.summary()
    log.info("{}", json.dumps(summary, indent=2, default=str))
    today = run.graded_at.date()

    # Re-open a connection for the scorecard reads.
    with engine.connect() as conn:

        # ── Step 5: Scorecard ──
        log.info("\n{}", '='*60)
        log.info("SCORECARD")
        log.info("{}", '='*60)

        # Overall stats
        stats = conn.execute(text("""
            SELECT verdict, COUNT(*) FROM oracle_predictions
            GROUP BY verdict ORDER BY count DESC
        """)).fetchall()

        log.info("\nOverall Verdict Distribution:")
        for v, c in stats:
            log.info("  {:12s}: {:>6,}", v, c)

        # By model
        log.info("\nBy Model:")
        model_stats = conn.execute(text("""
            SELECT model_name,
                   COUNT(*) as total,
                   SUM(CASE WHEN verdict='hit' THEN 1 ELSE 0 END) as hits,
                   SUM(CASE WHEN verdict='miss' THEN 1 ELSE 0 END) as misses,
                   SUM(CASE WHEN verdict='partial' THEN 1 ELSE 0 END) as partials,
                   SUM(CASE WHEN verdict='pending' THEN 1 ELSE 0 END) as pending,
                   AVG(CASE WHEN verdict IN ('hit','miss','partial') THEN pnl_pct END) as avg_pnl
            FROM oracle_predictions
            GROUP BY model_name
            ORDER BY model_name
        """)).fetchall()

        log.info("  {:<20s} {:>6s} {:>5s} {:>5s} {:>5s} {:>5s} {:>6s} {:>8s}", 'Model', 'Total', 'Hits', 'Miss', 'Part', 'Pend', 'Hit%', 'AvgPnL')
        log.info("  {} {} {} {} {} {} {} {}", '-'*20, '-'*6, '-'*5, '-'*5, '-'*5, '-'*5, '-'*6, '-'*8)
        for m in model_stats:
            name, total, h, mi, p, pend, avg_pnl = m
            scored = (h or 0) + (mi or 0) + (p or 0)
            hit_pct = f"{(h or 0)/scored*100:.1f}%" if scored > 0 else "N/A"
            pnl_str = f"{avg_pnl:+.2f}%" if avg_pnl is not None else "N/A"
            log.info("  {:<20s} {:>6,} {:>5} {:>5} {:>5} {:>5} {:>6s} {:>8s}", name, total, h or 0, mi or 0, p or 0, pend or 0, hit_pct, pnl_str)

        # By ticker (scored only)
        log.info("\nBy Ticker (scored only):")
        ticker_stats = conn.execute(text("""
            SELECT ticker,
                   COUNT(*) as total,
                   SUM(CASE WHEN verdict='hit' THEN 1 ELSE 0 END) as hits,
                   SUM(CASE WHEN verdict='miss' THEN 1 ELSE 0 END) as misses,
                   AVG(pnl_pct) as avg_pnl
            FROM oracle_predictions
            WHERE verdict IN ('hit', 'miss', 'partial')
            GROUP BY ticker
            ORDER BY avg_pnl DESC NULLS LAST
        """)).fetchall()

        if ticker_stats:
            log.info("  {:<8s} {:>6s} {:>5s} {:>5s} {:>6s} {:>8s}", 'Ticker', 'Scored', 'Hits', 'Miss', 'Hit%', 'AvgPnL')
            log.info("  {} {} {} {} {} {}", '-'*8, '-'*6, '-'*5, '-'*5, '-'*6, '-'*8)
            for t in ticker_stats:
                name, total, h, mi, avg_pnl = t
                hit_pct = f"{(h or 0)/total*100:.1f}%" if total > 0 else "N/A"
                pnl_str = f"{avg_pnl:+.2f}%" if avg_pnl is not None else "N/A"
                log.info("  {:<8s} {:>6,} {:>5} {:>5} {:>6s} {:>8s}", name, total, h or 0, mi or 0, hit_pct, pnl_str)
        else:
            log.info("  No scored predictions yet (none expired)")

        # Pending by expiry
        log.info("\nPending by Expiry:")
        pending_exp = conn.execute(text("""
            SELECT expiry, COUNT(*),
                   COUNT(CASE WHEN entry_price > 0 THEN 1 END) as with_price
            FROM oracle_predictions
            WHERE verdict = 'pending'
            GROUP BY expiry ORDER BY expiry
        """)).fetchall()

        for exp, cnt, wp in pending_exp:
            status = "← SCOREABLE" if exp <= today else ""
            log.info("  {}: {:>5,} predictions ({} with entry price) {}", exp, cnt, wp, status)

    log.info("\n{}", '='*60)
    log.info("DONE")
    log.info("{}", '='*60)


if __name__ == "__main__":
    main()
