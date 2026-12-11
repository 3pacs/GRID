"""
GRID Intelligence — Wealth Tracking & Migration.

Tracks where money is moving by aggregating signals from:
  - 13F filings (institutional position changes)
  - Congressional disclosures (politician buys/sells)
  - Form 4 insider filings (accumulation/dumping)
  - Dark pool signals (anonymous large flows)

Entry points:
    track_wealth_migration(engine, days)  — list of WealthFlow objects
    persist_wealth_flows(engine, flows)   — persist to DB, returns count
    read_flows(conn, ...)                 — distinct stored flows, for agents
    flow_trends(conn, ...)                — per-kind window-over-window trends
"""

from __future__ import annotations

import json
from datetime import date, timedelta
from typing import Any

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

# Circular import note: actor_network imports track_wealth_migration from this
# module, so we cannot import WealthFlow / _ensure_tables from actor_network at
# module level.  All actor_network symbols are imported lazily inside each
# function body below.


def _parse_signal_value(val: Any) -> dict:
    """Parse signal_value which may be a JSON string, dict, or None."""
    if val is None:
        return {}
    if isinstance(val, dict):
        return val
    if isinstance(val, str):
        try:
            parsed = json.loads(val)
            return parsed if isinstance(parsed, dict) else {}
        except (json.JSONDecodeError, TypeError):
            return {}
    return {}


def _institutional_amount(value_data: dict) -> float:
    """Read a 13F position-change dollar amount honestly.

    GD-FIX: institutional_flows.py's NET_POSITION_DELTA signal_value carries
    the amount as ``value_usd`` (see ingestion/altdata/institutional_flows.py).
    This used to look for ``amount``/``market_value``, neither of which that
    writer ever sets, so every 13F-derived wealth flow silently amounted to
    $0 while still being reported as a "confirmed" flow. The old keys are
    kept as a fallback in case an older or alternate 13F path still uses them.
    """
    amount = value_data.get("value_usd", 0) or value_data.get("amount", 0) or value_data.get("market_value", 0)
    return float(amount) if amount else 0.0


def _congressional_amount(value_data: dict) -> float:
    """Read a congressional trade's dollar amount honestly.

    GD-FIX: congressional.py's ``_emit_signal`` writes the disclosed
    range's midpoint as ``amount_midpoint`` (there is no ``amount``,
    ``amount_low``, or ``amount_high`` key — Congress never discloses an
    exact figure, only a range). Reading those nonexistent keys meant every
    congressional wealth flow silently amounted to $0.
    """
    amount = value_data.get("amount_midpoint", 0)
    if amount:
        return float(amount)
    low = value_data.get("amount_low", 0)
    high = value_data.get("amount_high", 0)
    if low and high:
        return (float(low) + float(high)) / 2
    return 0.0


def track_wealth_migration(
    engine: Engine,
    days: int = 90,
) -> list:
    """Track where money is moving over the last N days.

    Aggregates data from:
      - 13F filings: institutional position changes
      - Congressional disclosures: politician buys/sells
      - Form 4 insider filings: accumulation/dumping
      - Dark pool signals: anonymous large flows

    Parameters:
        engine: SQLAlchemy engine.
        days: Lookback window.

    Returns:
        List of WealthFlow objects sorted by amount descending.
    """
    from intelligence.actor_network import WealthFlow, _ensure_tables  # lazy — avoids circular import

    _ensure_tables(engine)
    today = date.today()
    cutoff = today - timedelta(days=days)
    flows: list = []

    # ── 13F: no wealth flows ──────────────────────────────────────────
    # 13F is non-directional (owner decision 2026-11-23): a filing change is
    # an observed holdings change at reference prices, never a dollar flow
    # from a manager to an issuer. signal_sources 'institutional' rows (legacy
    # NET_POSITION_DELTA from the 13F puller) are not read.

    # ── Congressional disclosures ─────────────────────────────────────
    try:
        with engine.connect() as conn:
            rows = conn.execute(text("""
                SELECT source_id, ticker, signal_type,
                       signal_date, signal_value, trust_score
                FROM signal_sources
                WHERE source_type = 'congressional'
                  AND signal_date >= :cutoff
                  AND signal_date <= :today
                ORDER BY signal_date DESC
                LIMIT 500
            """), {"cutoff": cutoff, "today": today}).fetchall()

            for r in rows:
                value_data = _parse_signal_value(r[4])
                amount = _congressional_amount(value_data)
                flows.append(WealthFlow(
                    from_actor=str(r[0]),
                    to_actor=str(r[1]),
                    amount_estimate=amount,
                    # GD-FIX: a congressional disclosure gives a dollar
                    # *range*, never an exact figure — the amount here is
                    # always a midpoint estimate, so "confirmed" overclaimed
                    # certainty the source never provided.
                    confidence="estimated",
                    evidence=["congressional_disclosure"],
                    timestamp=str(r[3]),
                    implication=f"Congress member {r[0]} {r[2]} {r[1]}",
                ))
    except Exception as exc:
        log.debug("Congressional flow query failed: {e}", e=str(exc))

    # ── Insider filings (Form 4) ──────────────────────────────────────
    try:
        with engine.connect() as conn:
            rows = conn.execute(text("""
                SELECT source_id, ticker, signal_type,
                       signal_date, signal_value, trust_score
                FROM signal_sources
                WHERE source_type = 'insider'
                  AND signal_date >= :cutoff
                  AND signal_date <= :today
                ORDER BY signal_date DESC
                LIMIT 500
            """), {"cutoff": cutoff, "today": today}).fetchall()

            for r in rows:
                value_data = _parse_signal_value(r[4])
                amount = value_data.get("amount", 0) or value_data.get("value", 0)
                flows.append(WealthFlow(
                    from_actor=str(r[0]),
                    to_actor=str(r[1]),
                    amount_estimate=float(amount) if amount else 0,
                    confidence="confirmed",
                    evidence=["form4"],
                    timestamp=str(r[3]),
                    implication=f"Insider {r[0]} {r[2]} {r[1]}",
                ))
    except Exception as exc:
        log.debug("Insider flow query failed: {e}", e=str(exc))

    # ── Dark pool signals ─────────────────────────────────────────────
    try:
        with engine.connect() as conn:
            rows = conn.execute(text("""
                SELECT ticker, signal_type, signal_date,
                       signal_value, trust_score
                FROM signal_sources
                WHERE source_type = 'darkpool'
                  AND signal_date >= :cutoff
                  AND signal_date <= :today
                ORDER BY signal_date DESC
                LIMIT 200
            """), {"cutoff": cutoff, "today": today}).fetchall()

            for r in rows:
                value_data = _parse_signal_value(r[3])
                volume = value_data.get("volume", 0) or value_data.get("spike_ratio", 1)
                flows.append(WealthFlow(
                    from_actor="dark_pool_anonymous",
                    to_actor=str(r[0]),
                    amount_estimate=float(volume) if volume else 0,
                    confidence="rumored",
                    evidence=["finra_ats"],
                    timestamp=str(r[2]),
                    implication=f"Dark pool {r[1]} signal in {r[0]}",
                ))
    except Exception as exc:
        log.debug("Dark pool flow query failed: {e}", e=str(exc))

    flows.sort(key=lambda f: abs(f.amount_estimate), reverse=True)
    log.info("Tracked {n} wealth flows over {d} days", n=len(flows), d=days)
    return flows


def persist_wealth_flows(
    engine: Engine,
    flows: list,
) -> int:
    """Persist WealthFlow objects to the wealth_flows table.

    GD-FIX: wealth_flows has no unique constraint (it never got one in a
    migration), so re-running track_wealth_migration + persist_wealth_flows
    over the same lookback window — which happens on every scheduled call —
    re-inserted the same underlying disclosure as a brand-new row every
    time. This adds an application-level existence check that mimics
    ``ON CONFLICT DO NOTHING`` on the natural key (from_actor, to_entity,
    amount_estimate, flow_date, implication) so repeat runs stop duplicating
    rows without needing a schema change. A real unique index is the
    correct long-term fix (see PR description follow-ups).

    GRID-WAVE3-HELD-WRITERS-TRIAGE-20260927 §4.3 item 2 also flagged 16
    future-dated ``wealth_flows`` rows (max 2027-02-01). ``track_wealth_migration``
    now bounds ``signal_date <= CURRENT_DATE`` at the read, but this function
    rejects a future ``flow_date`` too — belt-and-suspenders for any other
    caller that builds ``WealthFlow`` objects directly.

    Parameters:
        engine: SQLAlchemy engine.
        flows: List of WealthFlow objects to persist.

    Returns:
        Number of rows inserted (existing duplicates and future-dated flows
        are skipped, not counted).
    """
    from intelligence.actor_network import _ensure_tables  # lazy — avoids circular import

    _ensure_tables(engine)
    today = date.today()
    count = 0
    skipped_dup = 0
    skipped_future = 0
    with engine.begin() as conn:
        for flow in flows:
            flow_date = flow.timestamp[:10] if flow.timestamp else None
            if flow_date:
                try:
                    if date.fromisoformat(flow_date) > today:
                        skipped_future += 1
                        continue
                except ValueError:
                    pass
            try:
                existing = conn.execute(text("""
                    SELECT 1 FROM wealth_flows
                    WHERE from_actor = :from_actor
                      AND to_entity = :to_entity
                      AND amount_estimate = :amount
                      AND flow_date IS NOT DISTINCT FROM :flow_date
                      AND implication = :impl
                    LIMIT 1
                """), {
                    "from_actor": flow.from_actor,
                    "to_entity": flow.to_actor,
                    "amount": flow.amount_estimate,
                    "flow_date": flow_date,
                    "impl": flow.implication,
                }).fetchone()
                if existing:
                    skipped_dup += 1
                    continue

                # ON CONFLICT DO NOTHING: with uq_wealth_flows_natural_key
                # (scripts/dedupe_wealth_flows.py) a copy written by an
                # overlapping run since the check is skipped, not raised
                # (a raise would abort this whole transaction).
                written = conn.execute(text("""
                    INSERT INTO wealth_flows
                        (from_actor, to_entity, amount_estimate,
                         confidence, evidence, flow_date, implication)
                    VALUES
                        (:from_actor, :to_entity, :amount,
                         :conf, :evidence, :flow_date, :impl)
                    ON CONFLICT DO NOTHING
                """), {
                    "from_actor": flow.from_actor,
                    "to_entity": flow.to_actor,
                    "amount": flow.amount_estimate,
                    "conf": flow.confidence,
                    "evidence": json.dumps(flow.evidence),
                    "flow_date": flow_date,
                    "impl": flow.implication,
                }).rowcount
                if written:
                    count += 1
                else:
                    skipped_dup += 1
            except Exception as exc:
                log.debug("Failed to persist flow: {e}", e=str(exc))
    log.info(
        "Persisted {n} wealth flows ({d} duplicates skipped, {f} future-dated skipped)",
        n=count, d=skipped_dup, f=skipped_future,
    )
    return count


# ── Reading flows for agents ─────────────────────────────────────────────
#
# wealth_flows holds many copies of the same flow (writers re-inserted every
# signal on each run until 2026-12-11: 1.65M rows, 99,515 distinct), and
# flows dated after today (gov-contract quarter and performance dates). A
# count, sum or "top flows" list over the raw rows mostly counts copies, and
# can report a flow before it happened. read_flows and flow_trends are the
# one way agents read flows: distinct flows only, nothing dated after
# ``today``, both ends named, each flow given a kind and side, and what was
# left out counted, so a trend can be told from a duplicate or a stopped
# source.
#
# A flow is distinct by (from_actor, to_entity, amount_estimate, flow_date,
# implication), the natural key the writers check before inserting.

FLOW_KINDS: dict[str, str] = {
    "insider": (
        "A company insider's reported trade in the company's stock (Form 4 "
        "signals). Amount is the reported trade value."
    ),
    "congress": (
        "A member of Congress's disclosed stock trade. Disclosures give a "
        "dollar range; the amount is the stored estimate (for example "
        "8000.5 for $1,001-$15,000)."
    ),
    "gov_contract": (
        "A US government contract reported for the company. Amount as the "
        "source reported it; the same amount can recur on several dates, so "
        "read a sum as an upper bound."
    ),
    "fund_13f": "A fund's 13F position change in the company. Amount is the reported value change.",
    "foreign_lobbying": "A FARA-registered foreign principal's lobbying payment.",
    "dark_pool": (
        "A FINRA ATS (dark pool) volume signal. Its value is a volume as the "
        "source reported it (the unit is not stated; do not read it as dollars "
        "or assume shares), given as `volume` with amount_usd null. Left out of "
        "dollar rankings and dollar totals; its trends count flows and sum volume."
    ),
    "clinical_trial": (
        "Estimated trial spend by an industry sponsor (enrollment x $50k). "
        "Undated, so never inside a date window."
    ),
    "other": "A flow whose description matches no known writer.",
}

# kind and side from the implication text each writer sets (see
# scripts/enrich_connections.py, intelligence/actors/trial_bridge.py and
# track_wealth_migration above). Kept as literal SQL, no string building.
_KIND_SQL = """
    CASE
        WHEN implication LIKE 'Insider %' THEN 'insider'
        WHEN implication LIKE 'Congress member %' THEN 'congress'
        WHEN implication LIKE 'Gov contract %' THEN 'gov_contract'
        WHEN implication LIKE 'Fund %' THEN 'fund_13f'
        WHEN implication LIKE 'Foreign lobbying %' THEN 'foreign_lobbying'
        WHEN implication LIKE 'Dark pool %' THEN 'dark_pool'
        WHEN implication LIKE 'Clinical trial %' THEN 'clinical_trial'
        ELSE 'other'
    END
"""
# Kinds whose stored amount_estimate is not dollars (track_wealth_migration
# stores a dark-pool signal's volume there). Readers give it as ``volume``,
# never as ``amount_usd``, and rank and total it apart from dollars.
VOLUME_KINDS = frozenset({"dark_pool"})
_USD_SQL = "CASE WHEN implication LIKE 'Dark pool %' THEN NULL ELSE amount_estimate END"
_VOLUME_SQL = "CASE WHEN implication LIKE 'Dark pool %' THEN amount_estimate END"
_SIDE_SQL = """
    CASE
        WHEN implication LIKE 'Insider sold %' OR implication LIKE 'Congress member sold %'
             OR implication LIKE 'Fund decreased %' THEN 'sell'
        WHEN implication LIKE 'Insider bought %' OR implication LIKE 'Congress member bought %'
             OR implication LIKE 'Fund increased %' THEN 'buy'
    END
"""

# Each distinct flow in [:start, :today] (no lower bound when :start is
# NULL), optionally only flows touching :ids, with kind and side. GROUP BY on
# the natural key hashes; DISTINCT ON would sort every row in the window by
# five columns, which on griddb took 14 s for a year. Copies of one flow
# come from one writer and agree on confidence; min() picks one if not.
_FLOW_FILTER_SQL = """
    WHERE flow_date <= :today
      AND (CAST(:start AS date) IS NULL OR flow_date >= :start)
      AND (:all_actors OR from_actor = ANY(:ids) OR to_entity = ANY(:ids))
"""
_DISTINCT_FLOWS_SQL = (
    """
    SELECT from_actor, to_entity, amount_estimate, flow_date, implication,
           min(confidence) AS confidence, count(*) AS copies,
    """
    + _KIND_SQL
    + " AS kind, "
    + _SIDE_SQL
    + " AS side, "
    + _USD_SQL
    + " AS amount_usd, "
    + _VOLUME_SQL
    + """ AS volume
    FROM wealth_flows
    """
    + _FLOW_FILTER_SQL
    + """
    GROUP BY from_actor, to_entity, amount_estimate, flow_date, implication
    """
)

# Flows dated after :today, by kind and side, counted once each. Only
# future-dated rows are read (the flow_date index), however long the window.
_FUTURE_FLOWS_SQL = (
    "SELECT "
    + _KIND_SQL
    + " AS kind, "
    + _SIDE_SQL
    + """ AS side,
           count(DISTINCT (from_actor, to_entity, amount_estimate, flow_date, implication)) AS flows
    FROM wealth_flows
    WHERE flow_date > :today
      AND (:all_actors OR from_actor = ANY(:ids) OR to_entity = ANY(:ids))
    GROUP BY 1, 2
    """
)

# How far back flow_trends looks for the last flow of each kind, at least:
# far enough to tell a source that stopped this quarter from a quiet week,
# without reading a year of rows for every briefing.
_LAST_SEEN_DAYS = 90


def _as_float(value: Any) -> float | None:
    return None if value is None else float(value)


def _pct_change(current: float, previous: float) -> float | None:
    if not previous:
        return None
    return round((current - previous) / abs(previous) * 100, 1)


def resolve_actor_ids(conn: Any, name: str) -> list[str]:
    """The stored actor ids an id (any case) or a display name (any case) names.

    wealth_flows stores ids, and a flow end need not have an actors row
    (tickers, trials, unregistered entities), so ids come from the actors
    table (id or name) and from the two flow columns themselves, each
    matched case-insensitively and returned as stored. The flow-column
    match reads the table (there is no lower() index); the readers then
    filter on the exact stored ids, which use the indexes. At most 50 ids,
    in byte order (COLLATE "C"), the same on every server.
    """
    rows = conn.execute(
        text(
            "SELECT id FROM ("
            "SELECT id FROM actors WHERE lower(id) = lower(:n) OR lower(name) = lower(:n) "
            "UNION SELECT from_actor FROM wealth_flows WHERE lower(from_actor) = lower(:n) "
            "UNION SELECT to_entity FROM wealth_flows WHERE lower(to_entity) = lower(:n)"
            ") u ORDER BY id COLLATE \"C\" LIMIT 50"
        ),
        {"n": name},
    ).fetchall()
    return [r[0] for r in rows if r[0] is not None]


def _actor_names(conn: Any, ids: set[str]) -> dict[str, str]:
    if not ids:
        return {}
    rows = conn.execute(
        text("SELECT id, name FROM actors WHERE id = ANY(:ids)"), {"ids": sorted(ids)}
    ).fetchall()
    return {r[0]: r[1] for r in rows}


def _window(days: int | None, today: date) -> date | None:
    return None if days is None else today - timedelta(days=days - 1)


def _actor_params(actor_ids: list[str] | None) -> dict[str, Any]:
    return {"all_actors": actor_ids is None, "ids": list(actor_ids or [])}


def read_flows(
    conn: Any,
    *,
    days: int | None = 30,
    actor_ids: list[str] | None = None,
    limit: int = 20,
    order: str = "amount",
    today: date | None = None,
) -> dict[str, Any]:
    """Distinct flows of the last ``days`` days (all dates when None).

    ``order`` is "amount" (largest dollar amount first; flows of a
    VOLUME_KINDS kind are not dollars and are left out, counted in
    ``volume_flows``) or "recent" (newest first, every kind).
    ``actor_ids`` keeps only flows from or to those ids; an empty list
    matches nothing. Returns the flows with names, kind, side, amount_usd
    (null for a volume kind) and volume (null for a dollar kind), plus how
    many distinct flows and stored rows the window held and how many flows
    are dated after ``today``.
    """
    if order not in ("amount", "recent"):
        raise ValueError(f"order must be 'amount' or 'recent', not {order!r}")
    today = today or date.today()
    start = _window(days, today)
    result: dict[str, Any] = {
        "as_of": today.isoformat(),
        "start": start and start.isoformat(),
        "flows": [], "count": 0, "distinct_flows": 0, "rows_read": 0,
        "volume_flows": 0, "future_dated_flows": 0,
    }
    if actor_ids is not None and not actor_ids:
        return result
    params = {"today": today, "start": start, "limit": limit, **_actor_params(actor_ids)}
    # Two literal statements, not one built from ``order``. The window's
    # counts come from ``c``, so they hold even when no flow is picked.
    counts = ("WITH g AS (" + _DISTINCT_FLOWS_SQL + "), "
              "c AS (SELECT count(*) AS distinct_flows, coalesce(sum(copies), 0) AS rows_read, "
              "count(*) FILTER (WHERE kind = 'dark_pool') AS volume_flows FROM g) "
              "SELECT c.distinct_flows, c.rows_read, c.volume_flows, p.* FROM c LEFT JOIN LATERAL (")
    if order == "amount":
        sql = (counts + "SELECT * FROM g WHERE kind <> 'dark_pool' "
               "ORDER BY amount_usd DESC NULLS LAST, flow_date DESC, from_actor, to_entity "
               "LIMIT :limit) p ON TRUE")
    else:
        sql = (counts + "SELECT * FROM g "
               "ORDER BY flow_date DESC, amount_usd DESC NULLS LAST, volume DESC NULLS LAST, "
               "from_actor, to_entity LIMIT :limit) p ON TRUE")
    rows = conn.execute(text(sql), params).mappings().all()
    picked = [r for r in rows if r["to_entity"] is not None]   # to_entity is NOT NULL; null = no flow picked
    future = conn.execute(text(_FUTURE_FLOWS_SQL), params).mappings().all()

    names = _actor_names(conn, {r["from_actor"] for r in picked} | {r["to_entity"] for r in picked})
    result["flows"] = [
        {
            "date": r["flow_date"].isoformat(),
            "kind": r["kind"],
            "side": r["side"],
            "from": r["from_actor"],
            "from_name": names.get(r["from_actor"]),
            "to": r["to_entity"],
            "to_name": names.get(r["to_entity"]),
            "amount_usd": _as_float(r["amount_usd"]),
            "volume": _as_float(r["volume"]),
            "confidence": r["confidence"],
            "implication": r["implication"],
        }
        for r in picked
    ]
    result["count"] = len(picked)
    if rows:
        result["distinct_flows"] = int(rows[0]["distinct_flows"])
        result["rows_read"] = int(rows[0]["rows_read"])
        result["volume_flows"] = int(rows[0]["volume_flows"])
    result["future_dated_flows"] = sum(int(r["flows"]) for r in future)
    return result


def flow_trends(
    conn: Any,
    *,
    days: int = 30,
    actor_ids: list[str] | None = None,
    top: int = 5,
    today: date | None = None,
) -> dict[str, Any]:
    """Per kind and side: the last ``days`` days against the ``days`` before.

    Each entry has distinct flow counts and dollar sums for both windows and
    their change, weekly figures for the current window, the top ``top``
    receiving entities by amount (a VOLUME_KINDS kind carries volume sums
    instead, amount_usd null, and ranks by volume after every dollar kind), the last flow date of that kind (looking
    back at least _LAST_SEEN_DAYS, to tell a quiet kind from a stopped
    source) and how many of its flows are dated after ``today``.
    """
    today = today or date.today()
    start = _window(days, today)
    prev_start = start - timedelta(days=days)
    since = min(prev_start, today - timedelta(days=_LAST_SEEN_DAYS - 1))
    result: dict[str, Any] = {
        "as_of": today.isoformat(),
        "window_days": days,
        "current": {"start": start.isoformat(), "end": today.isoformat()},
        "previous": {"start": prev_start.isoformat(),
                     "end": (start - timedelta(days=1)).isoformat()},
        "last_flow_since": since.isoformat(),
        "note": (
            "Counts are distinct flows: stored copies are collapsed and flows "
            "dated after as_of are left out (see future_dated_flows). Weeks "
            "start on Monday; the first and last weeks can be partial. "
            "last_flow_date is null when a kind has no flow since last_flow_since. "
            "dark_pool figures are volume, not dollars: amount_usd is null, volume "
            "carries them, and they rank after every dollar kind."
        ),
        "kinds": FLOW_KINDS,
        "trends": [],
    }
    if actor_ids is not None and not actor_ids:
        return result
    params = {"today": today, "start": prev_start, "cur_start": start, **_actor_params(actor_ids)}
    # One pass over the distinct flows of both windows: totals per window,
    # weekly figures and per-receiver sums for the current window.
    grouped = conn.execute(
        text(
            "WITH f AS (" + _DISTINCT_FLOWS_SQL + """),
            x AS (
                SELECT kind, side, from_actor, to_entity, amount_usd, volume,
                       flow_date >= :cur_start AS is_current,
                       date_trunc('week', flow_date)::date AS week_start
                FROM f
            )
            SELECT kind, side, is_current, week_start, to_entity,
                   GROUPING(week_start) = 0 AS by_week,
                   GROUPING(to_entity) = 0 AS by_receiver,
                   count(*) AS flows, sum(amount_usd) AS amount, sum(volume) AS volume,
                   count(DISTINCT from_actor) AS senders,
                   count(DISTINCT to_entity) AS receivers
            FROM x
            GROUP BY GROUPING SETS ((kind, side, is_current),
                                    (kind, side, is_current, week_start),
                                    (kind, side, is_current, to_entity))
            """
        ),
        params,
    ).mappings().all()
    last_seen = conn.execute(
        text(
            "SELECT "
            + _KIND_SQL
            + " AS kind, "
            + _SIDE_SQL
            + """ AS side, max(flow_date) AS last_flow_date
            FROM wealth_flows
            WHERE flow_date <= :today AND flow_date >= :since
              AND (:all_actors OR from_actor = ANY(:ids) OR to_entity = ANY(:ids))
            GROUP BY 1, 2
            """
        ),
        {**params, "since": since},
    ).mappings().all()
    future = conn.execute(text(_FUTURE_FLOWS_SQL), params).mappings().all()

    groups: dict[tuple[str, Any], dict[str, Any]] = {}

    def sums(kind: str, r: Any) -> dict[str, Any]:
        """Dollars for a dollar kind, volume for a VOLUME_KINDS kind; never both."""
        if kind in VOLUME_KINDS:
            return {"amount_usd": None, "volume": float((r and r["volume"]) or 0)}
        return {"amount_usd": float((r and r["amount"]) or 0), "volume": None}

    def group(kind: str, side: Any) -> dict[str, Any]:
        empty = {"flows": 0, **sums(kind, None), "senders": 0, "receivers": 0}
        return groups.setdefault((kind, side), {
            "kind": kind, "side": side,
            "current": dict(empty), "previous": dict(empty),
            "change_pct": {"flows": None, "amount_usd": None, "volume": None},
            "weekly": [], "top_receivers": [],
            "last_flow_date": None, "future_dated_flows": 0,
        })

    receivers: dict[tuple[str, Any], list[Any]] = {}
    for r in grouped:
        g = group(r["kind"], r["side"])
        if r["by_week"]:
            if r["is_current"]:
                g["weekly"].append({
                    "week_start": r["week_start"].isoformat(),
                    "flows": int(r["flows"]),
                    **sums(r["kind"], r),
                })
        elif r["by_receiver"]:
            if r["is_current"]:
                receivers.setdefault((r["kind"], r["side"]), []).append(r)
        else:
            g["current" if r["is_current"] else "previous"] = {
                "flows": int(r["flows"]),
                **sums(r["kind"], r),
                "senders": int(r["senders"]),
                "receivers": int(r["receivers"]),
            }
    def size(r: Any) -> float:
        return float((r["volume"] if r["kind"] in VOLUME_KINDS else r["amount"]) or 0)

    top_rows = {
        key: sorted(rows, key=lambda r: (-size(r), r["to_entity"]))[:top]
        for key, rows in receivers.items()
    }
    names = _actor_names(conn, {r["to_entity"] for rows in top_rows.values() for r in rows})
    for key, rows in top_rows.items():
        groups[key]["top_receivers"] = [
            {"id": r["to_entity"], "name": names.get(r["to_entity"]),
             "flows": int(r["flows"]), **sums(r["kind"], r)}
            for r in rows
        ]
    for r in last_seen:
        group(r["kind"], r["side"])["last_flow_date"] = r["last_flow_date"].isoformat()
    for r in future:
        group(r["kind"], r["side"])["future_dated_flows"] = int(r["flows"])
    for g in groups.values():
        g["weekly"].sort(key=lambda w: w["week_start"])
        for key in ("flows", "amount_usd", "volume"):
            if g["current"][key] is not None:
                g["change_pct"][key] = _pct_change(g["current"][key], g["previous"][key])

    result["trends"] = sorted(
        groups.values(),
        key=lambda g: (g["kind"] in VOLUME_KINDS,
                       -(g["current"]["amount_usd"] or g["current"]["volume"] or 0),
                       g["kind"], g["side"] or ""),
    )
    return result
