"""Holder / deal overlap detector — "pre-positioning" cross-reference.

Cross-references ``institutional_holdings`` (13F filings) against
``capital_flows`` M&A announcement rows to find cases where the same
filer held material positions in BOTH the acquirer and the target
BEFORE the acquisition was announced.

Signal logic (see ``migrations/0034_holder_deal_overlap.sql``):

    1. For each ``capital_flows`` row where
           period_type = 'announcement'
           flow_type   = 'acquisitions'
           counterparty_id IS NOT NULL
       take ``fiscal_period`` as the announcement date.
    2. Find the latest ``institutional_holdings.report_date`` BEFORE
       the announcement date (T-45 days is the lookback edge).
    3. For that report_date, find all filers that held BOTH
       ``actor_id`` (acquirer) and ``counterparty_id`` (target).
    4. For each such filer, compute the two position values and flag
       ``pre_position_flag`` whenever either leg clears the
       ``MIN_POSITION_USD`` material-position floor.
    5. Flag ``quick_exit_flag`` when the filer's own NEXT stored 13F
       after the deal announcement states zero shares of the target.
       A missing report or a missing target row is unknown, not an exit,
       and stays unflagged.

Idempotent: upserts on
    (deal_announcement_date, acquirer_ticker, target_ticker, filer_name)
so the daily Hermes job can refresh in place without dup rows. A stored row
the run does not find stays, with its old ``as_of``; ``plan_removal`` and
``apply_removal`` are for an operator. An overlap is signalled once, when it is first stored as pre-positioned (again if a quick
exit follows), and only for a deal of the last ``SIGNAL_MAX_DEAL_AGE_DAYS``.

All SQL uses SQLAlchemy ``text()`` + ``.bindparams()`` — no string
formatting.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

from store.institutional_holdings import PLACEHOLDER_HOLDINGS, REPORTED_HOLDINGS

# ── Tunables ─────────────────────────────────────────────────────────

# Lookback window from announcement → latest eligible 13F snapshot.
# 13F filings are quarterly with a 45-day filing delay, so the latest
# "pre-announcement" snapshot can be anywhere from 1 day to ~135 days
# old. We cap the lookback at 180 days to cover one missed quarter.
LOOKBACK_DAYS: int = 180

# The "material position" floor used for the pre_position_flag. A 13F
# position worth < $500k on either leg is noise (fund-admin dust).
# The mission spec mentions ">=1% of either" but absolute 13F
# percentages require float/shares-outstanding joins that don't exist
# in ``institutional_holdings`` — instead we flag any overlap where the
# weaker leg is still above this dollar floor. The threshold is a
# module-level constant so callers / tests can override it.
MIN_POSITION_USD: float = 500_000.0

# A signal is dated when it fires, so an old deal must not fire one, however new
# the row is to this table (a corrected 13F can add one years later). The last
# filing that says anything about a deal is the one for the next quarter end: up
# to 92 days after the announcement, plus 45 days to file and a few to load it.
SIGNAL_MAX_DEAL_AGE_DAYS: int = 140

# The job runs daily; one missed run is not enough to call a stored row stale.
STALE_AFTER: timedelta = timedelta(days=2)


# ── Data class ───────────────────────────────────────────────────────


@dataclass
class OverlapRow:
    """One (deal, filer) overlap candidate ready to upsert."""

    deal_announcement_date: date
    acquirer_ticker: str
    target_ticker: str
    filer_name: str
    acquirer_position_value_usd: float | None
    target_position_value_usd: float | None
    holding_report_date: date | None
    days_before_announcement: int | None
    pre_position_flag: bool = False
    quick_exit_flag: bool = False
    narrative: str = ""


# ── Core detection SQL ───────────────────────────────────────────────


# 1. Find every announcement-style acquisition row with a non-null
#    counterparty. We collapse duplicates from corporate_actions_parser
#    re-runs by picking the earliest ``fiscal_period`` per
#    (acquirer, target) pair so the detector anchors on the real
#    announcement, not a later 8-K amendment.
_DEALS_SQL = text(
    """
    SELECT
        MIN(fiscal_period)         AS announcement_date,
        actor_id                   AS acquirer_ticker,
        counterparty_id            AS target_ticker,
        MAX(amount_usd)            AS deal_size_usd
    FROM capital_flows_current
    WHERE period_type = 'announcement'
      AND flow_type   = 'acquisitions'
      AND counterparty_id IS NOT NULL
      AND counterparty_id <> ''
      AND actor_id      IS NOT NULL
      AND actor_id      <> ''
    GROUP BY actor_id, counterparty_id
    """
)


# 2. For a single (acquirer, target, announcement_date) triple, find
#    the latest 13F report_date before the announcement on BOTH legs
#    and emit one row per filer that held both legs on that date.
#
#    Implementation note: we first find the latest eligible
#    ``report_date`` for each leg independently (acquirer and target)
#    inside the lookback window, then INNER JOIN on
#    ``holder_name`` where both snapshots are non-null. Some filers
#    have CIK variants; we dedupe on the normalized ``holder_name``.
#    A leg with any unknown (NULL) value has an unknown total, not the sum
#    of the parts that are known.
_LEG_SQL = text(
    """
    WITH target_cutoff AS (
        SELECT MAX(report_date) AS d
        FROM """ + REPORTED_HOLDINGS + """
        WHERE ticker      = :target
          AND report_date <  :announcement_date
          AND report_date >= :min_date
    ),
    acquirer_cutoff AS (
        SELECT MAX(report_date) AS d
        FROM """ + REPORTED_HOLDINGS + """
        WHERE ticker      = :acquirer
          AND report_date <  :announcement_date
          AND report_date >= :min_date
    ),
    acquirer_leg AS (
        SELECT holder_name,
               CASE WHEN COUNT(*) = COUNT(value_usd) THEN SUM(value_usd) END AS value_usd,
               SUM(shares_held) AS shares,
               MAX(report_date) AS report_date
        FROM """ + REPORTED_HOLDINGS + """
        WHERE ticker = :acquirer
          AND report_date = (SELECT d FROM acquirer_cutoff)
          AND holder_name IS NOT NULL
        GROUP BY holder_name
    ),
    target_leg AS (
        SELECT holder_name,
               CASE WHEN COUNT(*) = COUNT(value_usd) THEN SUM(value_usd) END AS value_usd,
               SUM(shares_held) AS shares,
               MAX(report_date) AS report_date
        FROM """ + REPORTED_HOLDINGS + """
        WHERE ticker = :target
          AND report_date = (SELECT d FROM target_cutoff)
          AND holder_name IS NOT NULL
        GROUP BY holder_name
    )
    SELECT
        a.holder_name                                   AS filer_name,
        a.value_usd                                     AS acq_value_usd,
        t.value_usd                                     AS tgt_value_usd,
        a.report_date                                   AS acq_report_date,
        t.report_date                                   AS tgt_report_date
    FROM acquirer_leg a
    JOIN target_leg   t USING (holder_name)
    """
)


# 3. Quick-exit detection: does the filer's OWN next stored 13F after the
#    announcement state that the target is gone? Only a target row with zero
#    shares says so. A filer with no later report, or a later report without
#    the target, proves nothing: no stored record says that a quarter was read
#    in full with every CUSIP mapped to a ticker. Shares decide, not value: a
#    value can be unknown (NULL) while the shares are held.
_QUICK_EXIT_SQL = text(
    """
    SELECT COUNT(*)                                             AS target_rows,
           COUNT(CASE WHEN shares_held = 0 THEN 1 END)          AS zero_rows
    FROM """ + REPORTED_HOLDINGS + """
    WHERE ticker      = :target
      AND holder_name = :filer
      AND report_date = (
          SELECT MIN(report_date)
          FROM """ + REPORTED_HOLDINGS + """
          WHERE holder_name = :filer
            AND report_date > :announcement_date
      )
    """
)


_UPSERT_SQL = text(
    """
    INSERT INTO holder_deal_overlap (
        deal_announcement_date, acquirer_ticker, target_ticker,
        filer_name, acquirer_position_value_usd,
        target_position_value_usd, holding_report_date,
        days_before_announcement, pre_position_flag,
        quick_exit_flag, narrative, as_of
    ) VALUES (
        :deal_announcement_date, :acquirer_ticker, :target_ticker,
        :filer_name, :acquirer_position_value_usd,
        :target_position_value_usd, :holding_report_date,
        :days_before_announcement, :pre_position_flag,
        :quick_exit_flag, :narrative, NOW()
    )
    ON CONFLICT (
        deal_announcement_date, acquirer_ticker, target_ticker,
        filer_name
    ) DO UPDATE SET
        acquirer_position_value_usd = EXCLUDED.acquirer_position_value_usd,
        target_position_value_usd   = EXCLUDED.target_position_value_usd,
        holding_report_date         = EXCLUDED.holding_report_date,
        days_before_announcement    = EXCLUDED.days_before_announcement,
        pre_position_flag           = EXCLUDED.pre_position_flag,
        quick_exit_flag             = EXCLUDED.quick_exit_flag,
        narrative                   = EXCLUDED.narrative,
        as_of                       = NOW()
    """
)

_FIRED_SQL = text("SELECT event_id FROM contracts_audit WHERE event_id = ANY(CAST(:ids AS uuid[]))")
_ALL_STORED_SQL = text("SELECT to_jsonb(o) FROM holder_deal_overlap o ORDER BY o.id")
_LAST_REPORT_SQL = text(
    "SELECT MAX(report_date) FROM " + REPORTED_HOLDINGS + " "
    "WHERE ticker = :ticker AND report_date < :announcement_date AND report_date >= :min_date"
)
_FILER_ROWS_SQL = text(
    "SELECT COUNT(*) FROM " + REPORTED_HOLDINGS + " WHERE holder_name = :filer AND report_date = :d"
)
_RESTORE_SQL = text(
    "INSERT INTO holder_deal_overlap "
    "SELECT * FROM jsonb_populate_record(NULL::holder_deal_overlap, CAST(:row AS jsonb)) "
    "ON CONFLICT DO NOTHING"
)


# ── Public API ───────────────────────────────────────────────────────


def find_deals(engine: Engine) -> list[dict[str, Any]]:
    """Return every acquisition announcement with a non-null target."""
    with engine.connect() as conn:
        rows = conn.execute(_DEALS_SQL).fetchall()
    return [
        {
            "announcement_date": r[0],
            "acquirer_ticker": r[1],
            "target_ticker": r[2],
            "deal_size_usd": float(r[3]) if r[3] is not None else None,
        }
        for r in rows
        if r[0] is not None
    ]


def _normalize_ticker(t: str) -> str:
    """capital_flows stores actor_id as lowercase slugs; institutional_holdings
    stores ticker as uppercase. Strip and uppercase so joins line up.
    Non-ticker slugs (e.g. ``wiz_private``) pass through unchanged so
    the lookup cleanly misses instead of matching something wrong.
    """
    if not t:
        return t
    s = t.strip()
    # Leave private-company slugs alone: they contain underscores or
    # mixed-case tokens that wouldn't round-trip through an exchange
    # ticker. Exchange tickers are alphanumeric, <= 6 chars, no
    # underscores.
    if "_" in s or len(s) > 6:
        return s
    return s.upper()


def detect_overlap_for_deal(
    engine: Engine,
    *,
    announcement_date: date,
    acquirer_ticker: str,
    target_ticker: str,
    min_position_usd: float = MIN_POSITION_USD,
) -> list[OverlapRow]:
    """Find filers that held BOTH legs before one specific deal.

    Returns a list of ``OverlapRow`` records, one per overlapping
    filer. ``pre_position_flag`` is True when the weaker leg is above
    ``min_position_usd``. ``quick_exit_flag`` is resolved only for
    pre-positioned filers.
    """
    min_date = date.fromordinal(
        max(1, announcement_date.toordinal() - LOOKBACK_DAYS)
    )
    acquirer_norm = _normalize_ticker(acquirer_ticker)
    target_norm = _normalize_ticker(target_ticker)

    out: list[OverlapRow] = []
    with engine.connect() as conn:
        legs = conn.execute(
            _LEG_SQL,
            {
                "acquirer": acquirer_norm,
                "target": target_norm,
                "announcement_date": announcement_date,
                "min_date": min_date,
            },
        ).fetchall()

        for leg in legs:
            filer = leg[0]
            acq_val = float(leg[1]) if leg[1] is not None else None
            tgt_val = float(leg[2]) if leg[2] is not None else None
            acq_rd = leg[3]
            tgt_rd = leg[4]

            # Anchor the holding report date on the later of the two
            # per-leg snapshots (more recent = more relevant).
            holding_rd = max(
                [d for d in (acq_rd, tgt_rd) if d is not None],
                default=None,
            )
            days_before = (
                (announcement_date - holding_rd).days
                if holding_rd is not None
                else None
            )

            # An unknown leg cannot be shown to clear the floor; it is not 0.
            pre_flag = (
                acq_val is not None
                and tgt_val is not None
                and min(acq_val, tgt_val) >= min_position_usd
            )

            quick_exit = False
            if pre_flag:
                try:
                    row = conn.execute(
                        _QUICK_EXIT_SQL,
                        {
                            "target": target_norm,
                            "announcement_date": announcement_date,
                            "filer": filer,
                        },
                    ).fetchone()
                    quick_exit = bool(row and row[0] > 0 and row[1] == row[0])
                except Exception as exc:
                    log.debug(
                        "quick_exit lookup failed for {f}/{t}: {e}",
                        f=filer, t=target_ticker, e=str(exc),
                    )

            narrative = _build_narrative(
                filer=filer,
                acquirer=acquirer_norm,
                target=target_norm,
                announcement_date=announcement_date,
                acq_val=acq_val,
                tgt_val=tgt_val,
                days_before=days_before,
                pre_flag=pre_flag,
                quick_exit=quick_exit,
            )

            out.append(
                OverlapRow(
                    deal_announcement_date=announcement_date,
                    acquirer_ticker=acquirer_norm,
                    target_ticker=target_norm,
                    filer_name=filer,
                    acquirer_position_value_usd=acq_val,
                    target_position_value_usd=tgt_val,
                    holding_report_date=holding_rd,
                    days_before_announcement=days_before,
                    pre_position_flag=pre_flag,
                    quick_exit_flag=quick_exit,
                    narrative=narrative,
                )
            )
    return out


def _build_narrative(
    *,
    filer: str,
    acquirer: str,
    target: str,
    announcement_date: date,
    acq_val: float | None,
    tgt_val: float | None,
    days_before: int | None,
    pre_flag: bool,
    quick_exit: bool,
) -> str:
    """Human-readable summary for the dashboard drawer.

    A leg of unknown value (its filing's value unit is unsettled) was not
    measured against the floor, so it is not called below it.
    """
    acq_s = f"${acq_val / 1e6:.1f}M" if acq_val is not None else "unknown"
    tgt_s = f"${tgt_val / 1e6:.1f}M" if tgt_val is not None else "unknown"
    days_s = f"{days_before}d" if days_before is not None else "unknown"
    if pre_flag:
        verdict = "PRE-POSITIONED"
    elif acq_val is None or tgt_val is None:
        verdict = "overlap-value-unknown"
    else:
        verdict = "overlap-below-threshold"
    exit_s = " + QUICK EXIT" if quick_exit else ""
    return (
        f"{filer} held {acquirer} ({acq_s}) and {target} ({tgt_s}) "
        f"{days_s} before the {announcement_date.isoformat()} "
        f"acquisition announcement — {verdict}{exit_s}."
    )


def store_deal(engine: Engine, rows: list[OverlapRow], *, today: date | None = None) -> int:
    """Upsert the overlaps found for one deal. Returns the number of signals fired.

    Nothing is removed here: a run that finds less may have read a partial
    load (see ``plan_removal``).

    SYNTH-24: a pre-positioned overlap of a recent deal fires a ``SignalFired``
    contract per leg, and once more on a quick exit. ``contracts_audit`` is the
    memory of what has fired, not the stored flags: a flag goes and comes back
    when a holding is unknown for a run. The rows are committed first, and a
    failure to emit never undoes them.
    """
    if not rows:
        return 0
    with engine.begin() as conn:
        for r in rows:
            conn.execute(
                _UPSERT_SQL,
                {
                    "deal_announcement_date": r.deal_announcement_date,
                    "acquirer_ticker": r.acquirer_ticker,
                    "target_ticker": r.target_ticker,
                    "filer_name": r.filer_name,
                    "acquirer_position_value_usd": r.acquirer_position_value_usd,
                    "target_position_value_usd": r.target_position_value_usd,
                    "holding_report_date": r.holding_report_date,
                    "days_before_announcement": r.days_before_announcement,
                    "pre_position_flag": r.pre_position_flag,
                    "quick_exit_flag": r.quick_exit_flag,
                    "narrative": r.narrative,
                },
            )

    today = today or datetime.now(timezone.utc).date()
    if not 0 <= (today - rows[0].deal_announcement_date).days <= SIGNAL_MAX_DEAL_AGE_DAYS:
        return 0

    # Raw scans without a material position are too noisy to feed oracle directly.
    due = [r for r in rows if r.pre_position_flag]
    ids = [str(_signal_id(r, t, q)) for r in due for t in (r.acquirer_ticker, r.target_ticker) for q in (False, True)]
    try:
        with engine.connect() as conn:
            fired = {str(i) for i in conn.execute(_FIRED_SQL, {"ids": ids}).scalars()}
    except Exception as exc:
        log.warning("holder_deal_overlap: contracts_audit unreadable, nothing signalled: {e}", e=str(exc))
        return 0
    signalled = 0
    for r in due:
        # A quick exit says all that the plain signal says, so nothing follows it.
        legs = [
            t for t in (r.acquirer_ticker, r.target_ticker)
            if str(_signal_id(r, t, True)) not in fired
            and (r.quick_exit_flag or str(_signal_id(r, t, False)) not in fired)
        ]
        try:
            signalled += _emit_holder_overlap_signal(r, legs)
        except Exception as exc:  # pragma: no cover - defensive only
            log.debug(
                "holder_deal_overlap emit skipped for {a}/{t}: {e}",
                a=r.acquirer_ticker, t=r.target_ticker, e=str(exc),
            )
    return signalled


# ── Removing rows that are not found any more ────────────────────────
#
# Not finding a row proves nothing by itself: a load can be partial for one deal
# while every other one is complete. So the scheduled run never deletes. An
# operator saves a plan, reads it, and applies it; each row in it has a reason
# that the stored data states, and all of them are checked again under a lock.


def plan_removal(engine: Engine) -> dict[str, list[dict[str, Any]]]:
    """Stored rows a run would not find now. Reads only.

    ``remove``: the stored data says why the row is wrong. ``keep``: it only
    fails to say that the row is right. Each entry has the whole row, so the
    saved plan is also the copy that ``restore_removed`` puts back.
    """
    dates: dict[tuple[str, str], set[date]] = {}
    for d in find_deals(engine):
        pair = _normalize_ticker(d["acquirer_ticker"]), _normalize_ticker(d["target_ticker"])
        dates.setdefault(pair, set()).add(d["announcement_date"])
    with engine.connect() as conn:
        stored = [r[0] for r in conn.execute(_ALL_STORED_SQL)]

    found: dict[tuple[str, str, date], list[OverlapRow]] = {}
    plan: dict[str, list[dict[str, Any]]] = {"remove": [], "keep": []}
    for row in stored:
        pair = row["acquirer_ticker"], row["target_ticker"]
        announced = date.fromisoformat(row["deal_announcement_date"])
        now = dates.get(pair, set())
        if announced not in now:
            # A deal's date is its earliest stored one, so an earlier date shows this
            # one to be wrong. A later date can mean that the first record is missing.
            what = "remove" if len(now) == 1 and max(now) < announced else "keep"
            said = ", ".join(str(d) for d in sorted(now))
            reason = f"the deal is dated {said} now" if now else "the deal is not stored now"
        else:
            key = (*pair, announced)
            if key not in found:
                found[key] = detect_overlap_for_deal(
                    engine, announcement_date=announced, acquirer_ticker=pair[0], target_ticker=pair[1]
                )
            if row["filer_name"] in {r.filer_name for r in found[key]}:
                continue
            old = OverlapRow(**{f: row[f] for f in OverlapRow.__dataclass_fields__})
            same = [r.filer_name for r in found[key] if _positions(old) and _positions(r) == _positions(old)]
            alias = [n for n in same if _bare_name(n) == _bare_name(old.filer_name)]
            if len(alias) == 1:
                what, reason = "remove", f"candidate alias: the same positions are found as {alias[0]} now"
            elif same:
                what, reason = "keep", f"the same positions are found under another name: {', '.join(same)}"
            else:
                what, reason = "keep", _why_not_found(engine, old.filer_name, pair, announced)
        plan[what].append({"id": row["id"], "reason": reason, "row": row})
    return plan


def _positions(r: OverlapRow) -> tuple[str, float, float] | None:
    """The report date and both amounts, or None when one of them is unknown."""
    if None in (r.holding_report_date, r.acquirer_position_value_usd, r.target_position_value_usd):
        return None
    return str(r.holding_report_date), float(r.acquirer_position_value_usd), float(r.target_position_value_usd)


def _bare_name(filer: str) -> str:
    """A filer's name without case, spaces, punctuation and trailing company words."""
    words = re.sub(r"[^a-z0-9 ]", "", filer.lower().replace("&", " ")).split()
    while len(words) > 1 and words[-1] in {"co", "corp", "group", "inc", "llc", "llp", "lp", "ltd", "plc"}:
        words.pop()
    return "".join(words)


def _why_not_found(engine: Engine, filer: str, pair: tuple[str, str], announced: date) -> str:
    """What is stored about a filer that is not among a deal's overlaps. None of it proves the row wrong."""
    min_date = date.fromordinal(max(1, announced.toordinal() - LOOKBACK_DAYS))
    with engine.connect() as conn:
        reports = {
            t: conn.execute(
                _LAST_REPORT_SQL, {"ticker": t, "announcement_date": announced, "min_date": min_date}
            ).scalar()
            for t in pair
        }
        missing = [t for t, d in reports.items() if d is None]
        if missing:
            return f"no filer has a stored holding of {' or '.join(missing)} before the deal"
        counts = {
            d: conn.execute(_FILER_ROWS_SQL, {"filer": filer, "d": d}).scalar() for d in sorted(set(reports.values()))
        }
    said = ", ".join(f"{n} for {d}" for d, n in counts.items())
    return f"holdings stored under this name: {said}; nothing shows that the quarter was loaded whole"


def apply_removal(engine: Engine, plan: dict[str, list[dict[str, Any]]]) -> int:
    """Delete the plan's ``remove`` rows, all or none. Returns the number deleted.

    Raises ValueError and deletes nothing when a row, or the reason to remove
    it, is not what the plan says any more.
    """
    with engine.begin() as conn:
        conn.execute(text("LOCK TABLE holder_deal_overlap IN SHARE ROW EXCLUSIVE MODE"))
        now = {e["id"]: e for e in plan_removal(engine)["remove"]}
        changed = [e["id"] for e in plan["remove"] if now.get(e["id"]) != e]
        if changed:
            raise ValueError(f"changed since the plan was saved, nothing removed: ids {changed}")
        ids = [e["id"] for e in plan["remove"]]
        deleted = conn.execute(text("DELETE FROM holder_deal_overlap WHERE id = ANY(:ids)"), {"ids": ids}).rowcount
        if deleted != len(ids):
            raise ValueError(f"{deleted} rows deleted for {len(ids)} planned, nothing removed")
    return deleted


def restore_removed(engine: Engine, plan: dict[str, list[dict[str, Any]]]) -> int:
    """Put a plan's removed rows back as they were; one that a run stored again stays. Returns the count."""
    with engine.begin() as conn:
        return sum(conn.execute(_RESTORE_SQL, {"row": json.dumps(e["row"])}).rowcount for e in plan["remove"])


def _signal_id(r: OverlapRow, ticker: str, quick_exit: bool) -> UUID:
    """The same event id every time the same thing is signalled."""
    return uuid5(NAMESPACE_URL, json.dumps([
        "holder_deal_overlap", str(r.deal_announcement_date), r.acquirer_ticker, r.target_ticker,
        r.filer_name, ticker, quick_exit,
    ]))


def _emit_holder_overlap_signal(r: OverlapRow, legs: list[str] | None = None) -> int:
    """Emit ``SignalFired`` for one pre-positioned overlap row, per leg (default both). Returns how many.

    Strength is +1 when the filer also quick-exited post-announcement
    (strongest confirmation that the overlap was intentional), +0.5
    otherwise. We intentionally do NOT try to resolve a ``raw_row_ids``
    list — the overlap is derived from a JOIN across two tables, so we
    record the ticker pair in the source string instead.
    """
    from contracts.correlation import get_current_correlation_id, new_correlation_id
    from contracts.emit import emit as _emit
    from contracts.schemas import SignalFired

    strength = 1.0 if r.quick_exit_flag else 0.5
    corr_id = get_current_correlation_id() or new_correlation_id()
    # Emit one signal per leg — both tickers inherit the pre-position
    # confirmation. The oracle handler normalises to upper case.
    tickers = [t for t in ((r.acquirer_ticker, r.target_ticker) if legs is None else legs) if t]
    for ticker in tickers:
        _emit(
            SignalFired(
                event_id=_signal_id(r, ticker, r.quick_exit_flag),
                producer_module="intelligence.holder_deal_overlap",
                correlation_id=corr_id,
                signal_id=uuid4(),
                source=f"holder_deal_overlap:{r.filer_name}",
                signal_type="holder_overlap",
                strength=strength,
                ticker=ticker,
                actor_hint=r.filer_name,
                raw_row_ids=[],
            )
        )
    return len(tickers)


# ── Orchestrator ─────────────────────────────────────────────────────


@dataclass
class RunStats:
    """Telemetry for one full pass of the detector."""

    deals_scanned: int = 0
    overlaps_written: int = 0
    pre_positioned: int = 0
    quick_exits: int = 0
    rows_not_found: int = 0
    signals_fired: int = 0
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "deals_scanned": self.deals_scanned,
            "overlaps_written": self.overlaps_written,
            "pre_positioned": self.pre_positioned,
            "quick_exits": self.quick_exits,
            "rows_not_found": self.rows_not_found,
            "signals_fired": self.signals_fired,
            "errors": list(self.errors),
        }


def run(
    engine: Engine,
    *,
    min_position_usd: float = MIN_POSITION_USD,
) -> dict[str, Any]:
    """Full detection pass: scan deals, detect overlaps, upsert rows."""
    stats = RunStats()
    deals = find_deals(engine)
    stats.deals_scanned = len(deals)
    found: set[tuple[str, str, str, str]] = set()

    for deal in deals:
        try:
            rows = detect_overlap_for_deal(
                engine,
                announcement_date=deal["announcement_date"],
                acquirer_ticker=deal["acquirer_ticker"],
                target_ticker=deal["target_ticker"],
                min_position_usd=min_position_usd,
            )
            stats.signals_fired += store_deal(engine, rows)
            stats.overlaps_written += len(rows)
            found |= {
                (str(r.deal_announcement_date), r.acquirer_ticker, r.target_ticker, r.filer_name) for r in rows
            }
            stats.pre_positioned += sum(1 for r in rows if r.pre_position_flag)
            stats.quick_exits += sum(1 for r in rows if r.quick_exit_flag)
        except Exception as exc:
            msg = (
                f"overlap scan failed for "
                f"{deal['acquirer_ticker']}/{deal['target_ticker']}: {exc}"
            )
            log.warning(msg)
            stats.errors.append(msg)

    with engine.connect() as conn:
        stats.rows_not_found = sum(
            (r["deal_announcement_date"], r["acquirer_ticker"], r["target_ticker"], r["filer_name"]) not in found
            for r in conn.execute(_ALL_STORED_SQL).scalars()
        )

    log.info(
        "holder_deal_overlap: deals={d} overlaps={o} pre={p} exits={q} not_found={r} signals={s}",
        d=stats.deals_scanned,
        o=stats.overlaps_written,
        p=stats.pre_positioned,
        q=stats.quick_exits,
        r=stats.rows_not_found,
        s=stats.signals_fired,
    )
    return stats.to_dict()


# ── Drawer helper: read rows for one actor ──────────────────────────


def fetch_overlaps_for_actor(
    engine: Engine,
    actor_id: str,
    *,
    limit: int = 20,
) -> list[dict[str, Any]]:
    """Return pre-positioned overlap rows touching one ticker.

    Used by ``api/routers/actor_detail.py`` to expose the
    ``pre_positioned_by_filers`` payload on the drawer. A row built from
    placeholder holdings is left out: the detector writes none any more,
    but the ones it wrote before are still stored. A row no run has found
    for ``STALE_AFTER`` (or of unknown age) comes with ``stale`` true.
    """
    sql = text(
        """
        SELECT deal_announcement_date, acquirer_ticker, target_ticker,
               filer_name, acquirer_position_value_usd,
               target_position_value_usd, holding_report_date,
               days_before_announcement, pre_position_flag,
               quick_exit_flag, narrative, as_of
        FROM holder_deal_overlap o
        WHERE pre_position_flag = true
          AND (acquirer_ticker = :a OR target_ticker = :a)
          AND NOT EXISTS (
              SELECT 1 FROM """ + PLACEHOLDER_HOLDINGS + """
              WHERE placeholder_holdings.holder_name = o.filer_name
                AND placeholder_holdings.report_date <= o.holding_report_date  -- the later leg's date
                AND ((placeholder_holdings.ticker = o.acquirer_ticker
                      AND placeholder_holdings.value_usd = o.acquirer_position_value_usd)
                  OR (placeholder_holdings.ticker = o.target_ticker
                      AND placeholder_holdings.value_usd = o.target_position_value_usd)))
        ORDER BY deal_announcement_date DESC
        LIMIT :lim
        """
    )
    out: list[dict[str, Any]] = []
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                sql, {"a": _normalize_ticker(actor_id), "lim": limit}
            ).fetchall()
            for r in rows:
                out.append(
                    {
                        "deal_announcement_date": str(r[0]) if r[0] else None,
                        "acquirer_ticker": r[1],
                        "target_ticker": r[2],
                        "filer_name": r[3],
                        "acquirer_position_value_usd": (
                            float(r[4]) if r[4] is not None else None
                        ),
                        "target_position_value_usd": (
                            float(r[5]) if r[5] is not None else None
                        ),
                        "holding_report_date": str(r[6]) if r[6] else None,
                        "days_before_announcement": (
                            int(r[7]) if r[7] is not None else None
                        ),
                        "pre_position_flag": bool(r[8]),
                        "quick_exit_flag": bool(r[9]),
                        "narrative": r[10],
                        "last_found_at": r[11].isoformat() if r[11] else None,
                        "stale": r[11] is None or datetime.now(timezone.utc) - r[11] > STALE_AFTER,
                    }
                )
    except Exception as exc:
        log.debug(
            "fetch_overlaps_for_actor failed for {a}: {e}",
            a=actor_id, e=str(exc),
        )
    return out
