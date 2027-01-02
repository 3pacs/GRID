"""Shared Oracle scoreboard helpers used by GRID and AstroGrid."""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any

from loguru import logger as log
from sqlalchemy import bindparam, inspect, text
from sqlalchemy.engine import Connection, Engine
from store.options_provenance import VISIBLE_ORACLE_PREDICTIONS, include_schwab_rows

# ``oracle_models`` columns the scorer and weight evolution write from every
# scored row, the Oracle's Schwab-built (private-use) predictions included:
# the running counters, ``cumulative_pnl``, ``weight`` (moved toward each
# model's hit rate), ``sharpe``, the running calibration and ``last_updated``.
# A change in any of them after one private verdict tells its outcome, so they
# reach admin requests only (Codex review 6029863205). Everyone else gets the
# public cohort's own counts and P&L, and no model-state column.
MODEL_STATE_ADMIN_ONLY = ("weight", "sharpe", "last_updated")

# ── Rescores the scoreboard reads (#1583) ───────────────────────────────────
# Owner's ruling on #1583 (2026-12-11): "yes, have the scoreboard read the rescores". The scoreboard
# reads a prediction's rescore in place of its stored verdict and return ONLY for the batches listed
# here: a scoring version AND the exact ``rescored_at`` of the run that wrote it. A version name
# alone is not enough: ``oracle_expiry_close_v3`` is the live rule's name, and a later live-rule
# rescore run writes more rows under it. A cutoff is not enough either: ``rescored_at`` is the run's
# knowledge instant (``rescore_predictions(now=...)``), which a caller can set to any time. One run
# writes one instant on every row it appends. The one batch is the 1,013 stale-zero misses that
# scripts/rescore_stale_zero_misses.py appended once (measured read-only: 1,013 rows, min = max =
# 2026-12-11 22:17:32.039716 UTC). The 11-06 versions (oracle_rescore_hindsight_v1,
# oracle_rescore_split_adjusted_v1) were not part of the ruling and stay out. Adding a batch is an
# owner decision.
#
# Only a Verdict rescore (status 'verdict', a hit/partial/miss and a return) of a stored hit, partial
# or miss replaces the stored outcome; a No data rescore, or a rescore of a pending or No data row,
# leaves the stored row as it is. ``oracle_predictions`` is never written.
# Every rescore is exploratory hindsight (``official`` is FALSE by a CHECK constraint on the table),
# so every figure says how many of its scored rows read a rescore (``rescored``) and which versions
# (``verdict_basis``): the numbers are never silently swapped.
SCOREBOARD_RESCORE_BATCHES: tuple[tuple[str, datetime], ...] = (
    ("oracle_expiry_close_v3", datetime(2026, 12, 11, 22, 17, 32, 39716, tzinfo=timezone.utc)),
)
SCOREBOARD_RESCORE_VERSIONS: tuple[str, ...] = tuple(v for v, _ in SCOREBOARD_RESCORE_BATCHES)
RESCORE_TABLE = "oracle_prediction_rescores"


def _batch_filter() -> tuple[str, dict[str, Any]]:
    """``(version = :v0 AND rescored_at = :t0) OR ...`` for the allowlisted batches, bound."""
    clauses, params = [], {}
    for i, (version, run_instant) in enumerate(SCOREBOARD_RESCORE_BATCHES):
        clauses.append(f"(scoring_version = :rescore_v{i} AND rescored_at = :rescore_t{i})")
        params[f"rescore_v{i}"], params[f"rescore_t{i}"] = version, run_instant
    return ("(" + " OR ".join(clauses) + ")" if clauses else "FALSE"), params


# The stored predictions (public cohort), with an allowlisted Verdict rescore in place of the stored
# verdict and return. Within the allowlist the newest rescore of a prediction wins (the table holds
# at most one row per prediction and version).
_RESCORED_SOURCE = (
    "(SELECT p.id, p.model_name, p.ticker, p.expiry, p.dedup_keep, p.recording_policy,"
    " CASE WHEN r.prediction_id IS NULL THEN p.verdict ELSE r.verdict END AS verdict,"
    " CASE WHEN r.prediction_id IS NULL THEN p.pnl_pct ELSE r.pnl_pct END AS pnl_pct,"
    " CASE WHEN r.prediction_id IS NULL THEN 0 ELSE 1 END AS rescored"
    " FROM " + VISIBLE_ORACLE_PREDICTIONS + " p"
    " LEFT JOIN (SELECT prediction_id, verdict, pnl_pct,"
    " ROW_NUMBER() OVER (PARTITION BY prediction_id ORDER BY rescored_at DESC, scoring_version) AS rn"
    " FROM " + RESCORE_TABLE +
    " WHERE <batches> AND status = 'verdict'"
    " AND verdict IN ('hit', 'partial', 'miss') AND pnl_pct IS NOT NULL) r"
    " ON r.prediction_id = p.id AND r.rn = 1 AND p.verdict IN ('hit', 'partial', 'miss'))"
)
# The same columns when there is no rescore table (an older database): every row is as stored.
_STORED_SOURCE = (
    "(SELECT p.id, p.model_name, p.ticker, p.expiry, p.dedup_keep, p.recording_policy, p.verdict,"
    " p.pnl_pct, 0 AS rescored FROM " + VISIBLE_ORACLE_PREDICTIONS + " p)"
)
_RESCORED_SCORED = "SUM(CASE WHEN rescored = 1 AND verdict IN ('hit','miss','partial') THEN 1 ELSE 0 END)"


def _has_rescores(conn: Connection) -> bool:
    # Inside a savepoint: a failed catalog read rolls back to it and cannot abort the caller's
    # transaction (and no second connection is taken from the pool).
    try:
        with conn.begin_nested():
            return bool(inspect(conn).has_table(RESCORE_TABLE))
    except Exception as exc:  # noqa: BLE001 - an unreadable catalog reads as no rescores, and says so
        log.warning("Rescore table check failed: {e}", e=str(exc))
        return False


def _scored_query(conn: Connection, sql: str) -> Any:
    """``sql`` with ``{source}`` bound to the predictions as the scoreboard scores them."""
    if _has_rescores(conn):
        where, params = _batch_filter()
        return text(sql.replace("{source}", _RESCORED_SOURCE.replace("<batches>", where))).bindparams(
            *(bindparam(k, value=v) for k, v in params.items()))
    return text(sql.replace("{source}", _STORED_SOURCE))


def verdict_basis(rescored: int, scored: int) -> dict[str, Any]:
    """How a figure's scored rows were read: stored verdicts, or an allowlisted rescore for some."""
    return {
        "rescore_versions": list(SCOREBOARD_RESCORE_VERSIONS),
        "rescore_batches": [{"scoring_version": v, "rescored_at": t.isoformat()}
                            for v, t in SCOREBOARD_RESCORE_BATCHES],
        "rescored": rescored,
        "stored": max(scored - rescored, 0),
        "official": False,
        "note": ("Scored rows read the stored verdict, except rows with a rescore in an allowlisted "
                 "batch (owner's ruling on #1583), which read the rescore. Rescores are exploratory "
                 "hindsight, not official verdicts."),
    }


def _coerce_int(value: Any) -> int:
    return int(value or 0)


def _coerce_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _prediction_accuracy(hits: int, misses: int, partials: int) -> float:
    scored = hits + misses + partials
    if scored <= 0:
        return 0.0
    return round((hits + (partials * 0.5)) / scored, 4)


# The single-company cohort is a separate measurement on separate evidence (``oracle/breadth.py``): it
# has its own line in ``recording_cohorts`` and counts in no overall, model, ticker or baseline figure.
_NOT_BREADTH = " AND COALESCE(recording_policy, 'legacy') <> 'oracle_breadth_v1'"


def _ticker_filter_sql(tickers: list[str] | None) -> tuple[str, dict[str, Any]]:
    if not tickers:
        return "WHERE dedup_keep = TRUE" + _NOT_BREADTH, {}
    return "WHERE dedup_keep = TRUE AND ticker = ANY(:tickers)" + _NOT_BREADTH, {"tickers": tickers}


def _fetch_overall_stats(engine: Engine, tickers: list[str] | None = None) -> dict[str, Any]:
    where_sql, params = _ticker_filter_sql(tickers)
    today = date.today()
    params["today"] = today
    sql = f"""
                SELECT
                    COUNT(*) AS total,
                    SUM(CASE WHEN verdict = 'hit' THEN 1 ELSE 0 END) AS hits,
                    SUM(CASE WHEN verdict = 'miss' THEN 1 ELSE 0 END) AS misses,
                    SUM(CASE WHEN verdict = 'partial' THEN 1 ELSE 0 END) AS partials,
                    SUM(CASE WHEN verdict = 'pending' THEN 1 ELSE 0 END) AS pending,
                    AVG(CASE WHEN verdict IN ('hit','miss','partial') THEN pnl_pct END) AS avg_pnl,
                    SUM(CASE WHEN verdict IN ('hit','miss','partial') THEN pnl_pct ELSE 0 END) AS total_pnl,
                    SUM(CASE WHEN verdict = 'pending' AND expiry > :today THEN 1 ELSE 0 END) AS active,
                    SUM(CASE WHEN verdict = 'pending' AND expiry <= :today THEN 1 ELSE 0 END) AS awaiting_score,
                    SUM(CASE WHEN verdict = 'no_data' THEN 1 ELSE 0 END) AS unscorable,
                    {_RESCORED_SCORED} AS rescored
                FROM {{source}} oracle_predictions
                {where_sql}
                """
    with engine.connect() as conn:
        row = conn.execute(_scored_query(conn, sql), params).fetchone()

    total = _coerce_int(row[0] if row else 0)
    hits = _coerce_int(row[1] if row else 0)
    misses = _coerce_int(row[2] if row else 0)
    partials = _coerce_int(row[3] if row else 0)
    pending = _coerce_int(row[4] if row else 0)
    avg_pnl = _coerce_float(row[5] if row else None)
    total_pnl = _coerce_float(row[6] if row else None) or 0.0
    scored = hits + misses + partials
    active = _coerce_int(row[7] if row else 0)
    awaiting_score = _coerce_int(row[8] if row else 0)
    unscorable = _coerce_int(row[9] if row else 0)
    rescored = _coerce_int(row[10] if row else 0)

    return {
        "total_predictions": total,
        "scored": scored,
        "pending": pending,
        "hits": hits,
        "misses": misses,
        "partials": partials,
        "active": active,
        "awaiting_score": awaiting_score,
        "unscorable": unscorable,
        # Include unknown verdicts and pending rows without an expiry instead
        # of silently dropping them from the operator's lifecycle totals.
        "other": total - scored - active - awaiting_score - unscorable,
        "lifecycle_as_of": today.isoformat(),
        # The mean signed return per scored prediction, or None with nothing scored. The legacy
        # ``avg_pnl`` key that stated 0.0 with nothing scored was removed (owner's ruling on #1583,
        # 2026-12-11: "remove the legacy avg_pnl field").
        "mean_signed_return_pct": round(avg_pnl, 2) if avg_pnl is not None else None,
        "accuracy": _prediction_accuracy(hits, misses, partials),
        "total_pnl": round(total_pnl, 2),
        # How many scored rows read an allowlisted rescore instead of the stored verdict (#1583).
        "verdict_basis": verdict_basis(rescored, scored),
    }


# "Always up" beside the record. ``pnl_pct`` is the move signed by the call, so the move itself is
# ``pnl_pct`` for a call that said up and ``-pnl_pct`` for one that said down. An up call on the row is
# graded as the grader grades a CALL: hit when the move is up by at least ``hit_fraction`` of the row's
# expected move, partial when it is up by less, miss when flat or down. On a row that said up that IS
# the stored verdict, so it is read, not recomputed.
_ALWAYS_UP_SQL = """
    SELECT COUNT(*), SUM(known),
           SUM(CASE WHEN known = 1 AND said_up = 0 THEN 1 ELSE 0 END),
           SUM(CASE WHEN known = 1 AND verdict = 'hit' THEN 1 ELSE 0 END),
           SUM(CASE WHEN known = 1 AND verdict = 'partial' THEN 1 ELSE 0 END),
           AVG(CASE WHEN known = 1 THEN pnl_pct END),
           SUM(CASE WHEN known = 0 THEN 0 WHEN said_up = 1 THEN CASE WHEN verdict = 'hit' THEN 1 ELSE 0 END
                    WHEN -pnl_pct > 0 AND -pnl_pct >= threshold THEN 1 ELSE 0 END),
           SUM(CASE WHEN known = 0 THEN 0 WHEN said_up = 1 THEN CASE WHEN verdict = 'partial' THEN 1 ELSE 0 END
                    WHEN -pnl_pct > 0 AND -pnl_pct < threshold THEN 1 ELSE 0 END),
           AVG(CASE WHEN known = 0 THEN NULL WHEN said_up = 1 THEN pnl_pct ELSE -pnl_pct END)
    FROM (SELECT s.verdict, s.pnl_pct,
                 CASE WHEN s.pnl_pct IS NOT NULL AND p.direction IN <gradeable> THEN 1 ELSE 0 END AS known,
                 CASE WHEN p.direction IN <long> THEN 1 ELSE 0 END AS said_up,
                 ABS(COALESCE(p.expected_move_pct, :default_move)) * :hit_fraction AS threshold
          FROM {source} s JOIN """ + VISIBLE_ORACLE_PREDICTIONS + """ p ON p.id = s.id
          WHERE s.dedup_keep = TRUE AND s.verdict IN ('hit', 'miss', 'partial')
            AND COALESCE(s.recording_policy, 'legacy') <> 'oracle_breadth_v1'<window>) graded
"""


def always_up_baseline(conn: Connection, *, since: datetime | None = None,
                       as_of: datetime | None = None) -> dict[str, Any]:
    """What calling up on every scored row would have done, beside the Oracle, on the same rows.

    Public cohort. Without a window: the rows and verdicts of ``build_oracle_scoreboard``'s overall
    line, allowlisted rescores included. With ``since`` and ``as_of``: the rows scored in that window,
    as stored. A row whose stored direction has no graded side, or with no recorded return, is left out
    of both sides and counted in ``left_out``. It is a base rate for how the market moved over these
    rows (many of which overlap), not a test of skill.
    """
    from evaluation.realized_outcomes import GRADEABLE_DIRECTION_SQL, LIVE_RULE, LONG_DIRECTION_SQL

    sql = _ALWAYS_UP_SQL.replace("<gradeable>", GRADEABLE_DIRECTION_SQL).replace("<long>", LONG_DIRECTION_SQL)
    params: dict[str, Any] = {"default_move": LIVE_RULE.default_expected_move_pct,
                              "hit_fraction": LIVE_RULE.hit_fraction}
    if since is None:
        query = _scored_query(conn, sql.replace("<window>", ""))
    else:
        query = text(sql.replace("<window>", " AND p.scored_at > :since AND p.scored_at <= :as_of")
                     .replace("{source}", _STORED_SOURCE))
        params.update(since=since, as_of=as_of)
    row = conn.execute(query, params).fetchone()
    scored, compared = _coerce_int(row[0]), _coerce_int(row[1])

    def side(hits: int, partials: int, mean: Any) -> dict[str, Any]:
        return {"hits": hits, "partials": partials, "misses": compared - hits - partials,
                "accuracy": _prediction_accuracy(hits, compared - hits - partials, partials),
                "mean_signed_return_pct": _coerce_float(mean)}

    return {"scored": scored, "compared": compared, "left_out": scored - compared,
            "down_calls": _coerce_int(row[2]),
            "oracle": side(_coerce_int(row[3]), _coerce_int(row[4]), row[5]),
            "always_up": side(_coerce_int(row[6]), _coerce_int(row[7]), row[8])}


_MODEL_ROWS_SQL = """
                WITH stats AS (
                    SELECT model_name,
                           COUNT(*) AS made,
                           SUM(CASE WHEN verdict = 'hit' THEN 1 ELSE 0 END) AS hits,
                           SUM(CASE WHEN verdict = 'miss' THEN 1 ELSE 0 END) AS misses,
                           SUM(CASE WHEN verdict = 'partial' THEN 1 ELSE 0 END) AS partials,
                           SUM(CASE WHEN verdict = 'pending' THEN 1 ELSE 0 END) AS pending,
                           SUM(CASE WHEN verdict IN ('hit','miss','partial') THEN pnl_pct ELSE 0 END) AS pnl,
                           """ + _RESCORED_SCORED + """ AS rescored
                    FROM {source} oracle_predictions
                    WHERE dedup_keep = TRUE""" + _NOT_BREADTH + """
                    GROUP BY model_name
                )
                SELECT om.name, om.weight, COALESCE(s.made, 0),
                       COALESCE(s.hits, 0), COALESCE(s.misses, 0), COALESCE(s.partials, 0),
                       COALESCE(s.pnl, 0), om.sharpe, om.description, COALESCE(s.pending, 0),
                       COALESCE(s.rescored, 0)
                FROM oracle_models om
                LEFT JOIN stats s ON s.model_name = om.name
"""


def _fetch_model_rows(engine: Engine, include_schwab: Any = False) -> list[dict[str, Any]]:
    """Per-model rows on the same basis as ``overall`` (dedup_keep predictions).

    ``oracle_models.predictions_made/hits/misses/partials/cumulative_pnl`` are
    running counters the scorer increments over every raw prediction,
    duplicates and pre-rescore labels included. On 2026-11-07 they showed
    options_flow 55,964 predictions / +14,776 P&L beside an overall of 24,387
    predictions / -558, so the table contradicted its own headline. Counts and
    P&L now come from ``oracle_predictions`` with the ``overall`` filter (the
    public cohort, for every viewer); ``description`` comes from
    ``oracle_models``. ``weight`` and ``sharpe`` (and the weight ordering) are
    model state written from private verdicts too: an admin request gets them,
    everyone else gets ``None`` and rows ordered by name
    (``MODEL_STATE_ADMIN_ONLY``).
    """
    admin = include_schwab_rows(include_schwab)
    order = " ORDER BY om.weight DESC, om.name" if admin else " ORDER BY om.name"
    with engine.connect() as conn:
        rows = conn.execute(_scored_query(conn, _MODEL_ROWS_SQL + order)).fetchall()

    models: list[dict[str, Any]] = []
    for row in rows:
        hits = _coerce_int(row[3])
        misses = _coerce_int(row[4])
        partials = _coerce_int(row[5])
        total_scored = hits + misses + partials
        models.append(
            {
                "name": row[0],
                "weight": float(row[1] or 1.0) if admin else None,
                "predictions_made": _coerce_int(row[2]),
                "hits": hits,
                "misses": misses,
                "partials": partials,
                "pending": _coerce_int(row[9]),
                "accuracy": _prediction_accuracy(hits, misses, partials),
                "cumulative_pnl": round(float(row[6] or 0), 2),
                "sharpe": round(float(row[7] or 0), 2) if admin else None,
                "description": row[8] or "",
                "total_scored": total_scored,
                "basis": "oracle_predictions dedup_keep",
                "rescored": _coerce_int(row[10]),
            }
        )
    return models


def _fetch_ticker_rows(
    engine: Engine,
    tickers: list[str] | None = None,
    limit: int | None = None,
    ticker_aliases: dict[str, str] | None = None,
    include_calibration: bool = False,
) -> list[dict[str, Any]]:
    where_sql, params = _ticker_filter_sql(tickers)
    order_sql = "ORDER BY ticker" if tickers else "ORDER BY COUNT(*) DESC, ticker"
    limit_sql = ""
    if not tickers and limit:
        limit_sql = " LIMIT :limit"
        params["limit"] = limit

    with engine.connect() as conn:
        rows = conn.execute(
            _scored_query(
                conn,
                f"""
                SELECT ticker,
                       COUNT(*) AS total,
                       SUM(CASE WHEN verdict = 'hit' THEN 1 ELSE 0 END) AS hits,
                       SUM(CASE WHEN verdict = 'miss' THEN 1 ELSE 0 END) AS misses,
                       SUM(CASE WHEN verdict = 'partial' THEN 1 ELSE 0 END) AS partials,
                       SUM(CASE WHEN verdict = 'pending' THEN 1 ELSE 0 END) AS pending,
                       AVG(CASE WHEN verdict IN ('hit','miss','partial') THEN pnl_pct END) AS avg_pnl,
                       SUM(CASE WHEN verdict IN ('hit','miss','partial') THEN pnl_pct ELSE 0 END) AS total_pnl,
                       {_RESCORED_SCORED} AS rescored
                FROM {{source}} oracle_predictions
                {where_sql}
                GROUP BY ticker
                {order_sql}
                {limit_sql}
                """
            ),
            params,
        ).fetchall()

    calibration_by_ticker: dict[str, dict[str, Any]] = {}
    if include_calibration:
        try:
            from oracle.calibration import compute_calibration

            calibration_targets = [str(row[0]) for row in rows]
            for ticker in calibration_targets:
                report = compute_calibration(engine, ticker=ticker).to_dict()
                if report.get("total_predictions"):
                    calibration_by_ticker[ticker] = report
        except Exception as exc:
            log.debug("Oracle ticker calibration unavailable: {e}", e=str(exc))

    alias_map = ticker_aliases or {}
    items: list[dict[str, Any]] = []
    for row in rows:
        raw_ticker = str(row[0])
        hits = _coerce_int(row[2])
        misses = _coerce_int(row[3])
        partials = _coerce_int(row[4])
        scored = hits + misses + partials
        avg_pnl = _coerce_float(row[6])
        item = {
            "ticker": alias_map.get(raw_ticker, raw_ticker),
            "lookup_ticker": raw_ticker,
            "total": _coerce_int(row[1]),
            "scored": scored,
            "hits": hits,
            "misses": misses,
            "partials": partials,
            "pending": _coerce_int(row[5]),
            "accuracy": _prediction_accuracy(hits, misses, partials),
            "avg_pnl": round(avg_pnl, 2) if avg_pnl is not None else None,
            "total_pnl": round(_coerce_float(row[7]) or 0.0, 2),
            "rescored": _coerce_int(row[8]),
        }
        if include_calibration:
            item["calibration"] = calibration_by_ticker.get(raw_ticker)
        items.append(item)
    return items


def build_oracle_ticker_rollup(
    engine: Engine,
    tickers: list[str] | None = None,
    ticker_aliases: dict[str, str] | None = None,
    include_calibration: bool = False,
    limit: int | None = None,
) -> dict[str, Any]:
    return {
        "overall": _fetch_overall_stats(engine, tickers=tickers),
        "by_ticker": _fetch_ticker_rows(
            engine,
            tickers=tickers,
            limit=limit,
            ticker_aliases=ticker_aliases,
            include_calibration=include_calibration,
        ),
    }


def _fetch_recording_cohorts(engine: Engine) -> dict[str, dict[str, Any]]:
    """Keep newly recorded reference forecasts apart from unqualified history.

    The one place on the board that counts ``oracle_breadth_v1``: the cohorts add up to more than
    ``overall`` once that cohort has rows.
    """
    with engine.connect() as conn:
        rows = conn.execute(_scored_query(conn, """
            SELECT recording_policy, COUNT(*),
                   SUM(CASE WHEN verdict = 'pending' THEN 1 ELSE 0 END),
                   SUM(CASE WHEN verdict = 'no_data' THEN 1 ELSE 0 END),
                   SUM(CASE WHEN verdict IN ('hit', 'partial', 'miss') THEN 1 ELSE 0 END),
                   AVG(CASE WHEN verdict IN ('hit', 'partial', 'miss') THEN pnl_pct END),
                   """ + _RESCORED_SCORED + """
            FROM {source} oracle_predictions WHERE dedup_keep = TRUE GROUP BY recording_policy
        """)).fetchall()
    cohorts = {key: {"total": 0, "pending": 0, "unscorable": 0, "scored": 0,
                     "other": 0, "mean_signed_return_pct": None, "rescored": 0}
               for key in ("oracle_forward_v2", "oracle_breadth_v1", "oracle_external_v2", "legacy")}
    for row in rows:
        total, pending, unavailable, scored = (_coerce_int(row[i]) for i in range(1, 5))
        cohorts[row[0] if row[0] is not None else "legacy"] = {
            "total": total, "pending": pending, "unscorable": unavailable, "scored": scored,
            "other": total - pending - unavailable - scored,
            "mean_signed_return_pct": _coerce_float(row[5]),
            "rescored": _coerce_int(row[6]),
        }
    return cohorts


def build_oracle_scoreboard(engine: Engine, ticker_limit: int = 30, include_schwab: Any = False) -> dict[str, Any]:
    """The shared scoreboard. Every count is the public cohort's; model state is admin-only."""
    calibration_data = None
    try:
        from oracle.calibration import compute_calibration

        calibration_data = compute_calibration(engine).to_dict()
    except Exception as exc:
        log.warning("Calibration computation failed: {e}", e=str(exc))

    ticker_rollup = build_oracle_ticker_rollup(engine, limit=ticker_limit)
    return {
        "overall": ticker_rollup["overall"],
        "models": _fetch_model_rows(engine, include_schwab=include_schwab),
        "by_ticker": ticker_rollup["by_ticker"],
        "calibration": calibration_data,
        "recording_cohorts": _fetch_recording_cohorts(engine),
        # Counted in ``recording_cohorts`` only, never in the overall, model or ticker rows.
        "separate_cohorts": ["oracle_breadth_v1"],
        # The basis of the overall, model, ticker and cohort counts (the overall line carries the same
        # block). ``calibration`` is not on it: it reads stored verdicts.
        "verdict_basis": ticker_rollup["overall"]["verdict_basis"],
    }
