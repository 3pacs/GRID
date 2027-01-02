"""The breadth cohort: one forecast a day on each of GRID's core companies.

The SPY/QQQ forward pass (``scripts.hermes_operator._run_oracle_forward_pass``)
gives a direction on two tickers that move together, so its record proves
little per session. This cohort adds the companies of
``ingestion.options.EQUITY_TICKERS`` (the index funds are left out).

What keeps it from being 38 copies of one market call (``EVIDENCE_OWN_TICKER``):
each model reads only registry rows published about that company, never the
market-wide rows or its feature families, and the price-series model (TimesFM),
which reads no registry row, is left out. Evidence stored under the company's
own ticker still counts as in any forecast: named actors' trades can add votes,
and agreeing sources, supply-shock and regulatory warnings and the journal
shape or veto a call. A replay
of 2026-12-30 and 12-31 with the normal evidence gave the same market-wide vote
on all 41 core names: a model without registry rows falls back to every
eligible feature of its families (``OracleEngine._gather_signals``), whichever
company the feature is about. The same replay on own evidence gave 16 and 18
directional calls on the 38 companies, on both sides.

How little each call rests on: in that replay about 21 models gave one identical
answer per company, built from at most three ``alpha_research`` equity factors
(one company's came from ``lever_pullers``). Count it as one opinion, not 21.

What keeps it apart from the SPY/QQQ record:

* rows are stored under ``oracle_breadth_v1``, which that record, its health
  check and its retry plan do not read;
* outcomes are graded by the same rule but teach the models nothing
  (``oracle.dedup_index.MEASUREMENT_ONLY_POLICIES``), and the shared track
  record (scoreboard, evidence, realized alpha, daily layout) counts them only
  under the cohort's own name;
* it runs after that pass in the cycle, with its own lock, and never starts in
  the last 90 minutes of a session.

It asks no provider for anything: a company is forecast in the first cycle
that finds a stored quote young enough (the scheduled option captures store
them several times a day). One decision per company per New York day, whatever
it is. Only a company that ended without a usable quote, or without a call
after an error, is tried again, at most ``MAX_TRIES`` times.

These forecasts are a measurement. No registered record judges them yet.
"""
from __future__ import annotations

import json
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Callable
from zoneinfo import ZoneInfo

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

from ingestion.market_calendar import is_market_open, market_close_time
from ingestion.options import EQUITY_TICKERS
from oracle.dedup_index import BREADTH_RECORDING_POLICY
from oracle.entry_price_policy import ABSTENTION_KIND_KEY, ABSTENTION_NO_QUALIFIED_QUOTE
from store.options_provenance import oracle_predictions_from

NY = ZoneInfo("America/New_York")
INDEX_FUNDS = frozenset({"SPY", "QQQ", "IWM"})
BREADTH_TICKERS: tuple[str, ...] = tuple(t for t in EQUITY_TICKERS if t not in INDEX_FUNDS)
HORIZON_DAYS = 1
#: The quote limit is 20 minutes at the decision; a pass may take 3.
QUOTE_START_MAX_AGE = timedelta(minutes=15)
#: No pass starts this close to the close: the SPY/QQQ record reads rows made
#: up to 30 minutes before it, and its last passes must not wait for this one.
LAST_START_BEFORE_CLOSE = timedelta(minutes=90)
MAX_TRIES = 3
NOTE_PREFIX = BREADTH_RECORDING_POLICY + ":pass:"

#: How a company ended a pass. The first three are its decision for the day.
DECIDED = frozenset({"forecast", "abstained_other", "no_vote"})
FAILED = "failed"

_LOCK_SQL = "SELECT pg_try_advisory_lock(hashtext('oracle_breadth_v1'), hashtext('pass'))"
_UNLOCK_SQL = "SELECT pg_advisory_unlock(hashtext('oracle_breadth_v1'), hashtext('pass'))"
_NOTES_SQL = text(
    "SELECT notes FROM oracle_iterations WHERE notes LIKE :prefix AND iteration_at >= :since")
#: Companies that already hold a decision row today. Covers a pass that
#: stored its rows and was stopped before it wrote its note.
_DECIDED_ROWS_SQL = text(
    "SELECT DISTINCT ticker FROM " + oracle_predictions_from(True) + " oracle_predictions"
    " WHERE recording_policy = :policy AND created_at >= :since"
    " AND COALESCE(flow_context ->> :kind_key, '') <> :no_quote")
_NOTE_SQL = text(
    "INSERT INTO oracle_iterations (iteration_at, models_updated, predictions_scored, notes)"
    " VALUES (clock_timestamp(), 0, 0, :note)")


def breadth_window_open(now: datetime) -> bool:
    """A regular session, at least 90 minutes before its close (early closes included)."""
    if now.tzinfo is None or now.utcoffset() is None:
        return False
    local = now.astimezone(NY)
    if not is_market_open(local.date()) or local.time() < time(9, 30):
        return False
    close = datetime.combine(local.date(), market_close_time(local.date()), tzinfo=NY)
    return local < close - LAST_START_BEFORE_CLOSE


def _day_start(now: datetime) -> tuple[date, datetime]:
    day = now.astimezone(NY).date()
    return day, datetime.combine(day, time.min, tzinfo=NY).astimezone(timezone.utc)


def pending_tickers(conn: Any, now: datetime) -> list[str]:
    """The companies still without a decision today and with a try left."""
    _, since = _day_start(now)
    done = {row[0] for row in conn.execute(_DECIDED_ROWS_SQL, {
        "policy": BREADTH_RECORDING_POLICY, "since": since,
        "kind_key": ABSTENTION_KIND_KEY, "no_quote": ABSTENTION_NO_QUALIFIED_QUOTE})}
    tries: dict[str, int] = {}
    for (note,) in conn.execute(_NOTES_SQL, {"prefix": NOTE_PREFIX + "%", "since": since}):
        for ticker, outcome in json.loads(note[len(NOTE_PREFIX):]).items():
            tries[ticker] = tries.get(ticker, 0) + 1
            if outcome in DECIDED:
                done.add(ticker)
    return [t for t in BREADTH_TICKERS if t not in done and tries.get(t, 0) < MAX_TRIES]


def _quote_time(reference: Any) -> datetime | None:
    if not isinstance(reference, dict) or reference.get("status") != "measured":
        return None
    try:
        at = datetime.fromisoformat(str(reference.get("market_at")))
    except ValueError:
        return None
    return at if at.tzinfo is not None else None


def quoted_tickers(oracle: Any, tickers: list[str], now: datetime) -> list[str]:
    """Those of ``tickers`` with a usable stored quote, the oldest quote first."""
    found = []
    for ticker in tickers:
        at = _quote_time(oracle._get_entry_price_reference(ticker))
        if at is not None and now - at <= QUOTE_START_MAX_AGE:
            found.append((at, ticker))
    return [ticker for _, ticker in sorted(found)]


def run_breadth_pass(engine: Engine, *, should_continue: Callable[[], bool]) -> dict[str, Any]:
    """Forecast every company that is due and has a fresh quote; record how each ended."""
    from oracle.engine import _USE_SIGNAL_REGISTRY, EVIDENCE_OWN_TICKER, NO_VOTE_MODEL_ERROR, OracleEngine
    from oracle.forward_health import pass_outcome

    policy = {"cohort": BREADTH_RECORDING_POLICY, "horizon_days": HORIZON_DAYS}
    if not _USE_SIGNAL_REGISTRY:
        # Without the registry no evidence is known to be about one company.
        return {"status": "deferred", "reason": "signal_registry_off", **policy}
    with engine.connect() as lease:
        if not lease.execute(text(_LOCK_SQL)).scalar_one():
            return {"status": "deferred", "reason": "breadth_pass_in_flight", **policy}
        try:
            now = datetime.now(timezone.utc)
            pending = pending_tickers(lease, now)
            lease.commit()  # The session lock stays held across this commit.
            if not pending:
                return {"status": "deferred", "reason": "every_company_decided_today", **policy}
            oracle = OracleEngine(db_engine=engine)
            due = quoted_tickers(oracle, pending, now)
            if not due:
                return {"status": "deferred", "reason": "no_fresh_quote", "pending": len(pending), **policy}
            stopped = False
            try:
                oracle.generate_predictions(
                    due, horizon_days=HORIZON_DAYS, should_continue=should_continue,
                    recording_policy=BREADTH_RECORDING_POLICY, evidence_scope=EVIDENCE_OWN_TICKER)
            except TimeoutError:
                stopped = True  # Committed batches stand; the rest waits for the next cycle.
            processed = list(oracle._last_processed_tickers)
            ended = pass_outcome(processed, oracle._last_forward_detail)
            # "No vote" is a decision only when every model could be asked. With
            # a model that failed (a registry read, say) the company stays due.
            outcomes = {
                ticker: FAILED if outcome == "no_vote"
                and ended["no_vote_reasons"].get(ticker, {}).get(NO_VOTE_MODEL_ERROR) else outcome
                for ticker, outcome in ended["ticker_outcomes"].items()}
            outcomes.update(dict.fromkeys(oracle._last_failed_tickers, FAILED))
            if outcomes:
                with engine.begin() as conn:
                    conn.execute(_NOTE_SQL, {"note": NOTE_PREFIX + json.dumps(outcomes, sort_keys=True)})
            tally: dict[str, int] = {}
            for outcome in outcomes.values():
                tally[outcome] = tally.get(outcome, 0) + 1
            log.info("Oracle breadth pass: {o}; {r} of {p} pending companies had a fresh quote; stopped early: {s}",
                     o=tally or "nothing finished", r=len(due), p=len(pending), s=stopped)
            return {"status": "partial" if stopped or tally.get(FAILED) else "completed",
                    "outcomes": tally, "due": len(due), "pending": len(pending), **policy}
        finally:
            lease.rollback()
            lease.execute(text(_UNLOCK_SQL))
            lease.commit()
