"""One-shot backfill: pull full Tiingo daily price history for the 224 VS1
v3 issuer tickers the 2026-09-28 GD4 price-admission probe found with no
price series at all (reason ``no_source_series`` — zero TIINGO rows,
source_catalog id 524).

Context: docs handed to this script live outside the repo —
``GRID-VS1-V3-PRICE-PROBE-20260928.md`` and the probe's
``probe_report.json`` on grid-svr at ``/data/sec/vs3/probe_20260928/``.
The 224-ticker list this script defaults to
(``data/vs1_v3_tiingo_backfill_tickers.json``) was extracted from that
report's ``tickers[*].reasons`` field.

This does NOT invent a new writer. It drives the existing
``ingestion.tiingo_pull.TiingoPuller`` unchanged:
  * same source_id (524, resolved via ``TIINGO`` in source_catalog)
  * same series naming (``YF:{ticker}:close``, ``YF:{ticker}:adj_close``, …)
  * same idempotent insert (``WHERE NOT EXISTS`` in ``pull_ticker``, keyed on
    series_id + source_id + obs_date + pull_status='SUCCESS')
  * same rate limiting (``TiingoPuller.pull_all``'s 0.2s/call delay)

This file only supplies the ticker list, a full-history start date, and a
structured per-ticker report (rows inserted this run, total rows now on
file, first/last obs_date, and which tickers Tiingo has no data for at
all). It performs no raw_series deletes or updates, creates no databases,
and does not touch resolved_series or any downstream table.

Run on grid-svr (needs TIINGO_API_KEY in the environment / .env and DB
access):

    python3 scripts/tiingo_vs1_v3_backfill.py \\
        --tickers-file data/vs1_v3_tiingo_backfill_tickers.json \\
        --start-date 1990-01-01 \\
        --report-out /tmp/vs1_tiingo_backfill_report.json

Idempotency: safe to re-run. Tickers/dates already present with
pull_status='SUCCESS' are skipped by the existing puller's own dedup
check; re-running only fills gaps (e.g. a prior partial run, or a new
trading day).

S&P 500 members (GRID #1311, ``--sp500-members``)
-------------------------------------------------
``--sp500-members all|current|departed`` replaces the ticker file with every
ticker that is or was a member on ``config/sp500_membership.json``
(``ingestion.tiingo_pull.sp500_member_windows``), in Tiingo spelling
(``BRK.B`` -> ``BRK-B``), one entry per ticker. Each ticker is fetched only
over its member window: ``SP500_WARMUP_DAYS`` before its first member date
(the 200-session trailing window true_breadth needs) up to today for a
current member, or up to its removal date for a departed one, clamped to its
last real session in analysis/sector_map_ticker_status.yaml. Nothing after a
departure is written, so a symbol Tiingo now serves for another listing
cannot put that listing's prices under the old member's series.

* A ticker whose stored TIINGO ``adj_close`` already spans its window (within
  ``COVERED_SLACK_DAYS`` at each end) is not fetched again; ``--refetch``
  fetches it anyway. A stopped run therefore resumes where it left off.
* A departed member Tiingo does not serve (HTTP 404 or no rows) is skipped
  with a warning and listed under ``no_tiingo_data`` in the report.
* ``--dry-run`` makes no Tiingo call, needs no API key and writes nothing to
  the database: it reads each ticker's stored TIINGO ``adj_close`` span
  (read-only) and writes the plan, with an upper-bound bandwidth estimate,
  to ``--report-out``.
* The real run does not start inside the 18:00-20:15 America/New_York hold
  the routine pull keeps for the forward-D1 price capture (same key), and
  stops between tickers if that hold begins; run it again afterwards.

From the repository root:

    python3 -m scripts.tiingo_vs1_v3_backfill --sp500-members all --dry-run \\
        --report-out <dir>/sp500_tiingo_plan.json
    python3 -m scripts.tiingo_vs1_v3_backfill --sp500-members all \\
        --report-out <dir>/sp500_tiingo_backfill.json

Exit status: 0 done (some departed tickers without Tiingo data is normal),
2 no TIINGO_API_KEY, 3 inside the capture hold.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

from db import get_engine
import ingestion.tiingo_pull as tp
from ingestion.tiingo_pull import (
    DEFAULT_MIN_INTERVAL_S,
    MemberWindow,
    TiingoPuller,
    _RateLimiter,
    sp500_member_windows,
)

VS1_TICKERS_FILE = "data/vs1_v3_tiingo_backfill_tickers.json"
VS1_START_DATE = "1990-01-01"

# One Tiingo daily-price JSON row, uncompressed: date plus 12 numeric fields
# (open/high/low/close/volume, their adjusted forms, divCash, splitFactor).
BYTES_PER_ROW = 230
COVERED_SLACK_DAYS = 7
SP500_MODES = ("all", "current", "departed")
EXIT_NO_KEY = 2
EXIT_CAPTURE_HOLD = 3

Summary = Callable[[str], tuple[str | None, str | None, int]]


def load_tickers(path: str) -> list[str]:
    """Load and validate a JSON list of ticker strings from ``path``."""
    with open(path) as f:
        data = json.load(f)
    if not isinstance(data, list) or not all(isinstance(t, str) for t in data):
        raise ValueError(f"{path} must contain a JSON list of ticker strings")
    return data


def obs_date_summary(
    engine: Engine, source_id: int, ticker: str
) -> tuple[str | None, str | None, int]:
    """Read-only: first/last obs_date and row count for one ticker's adj_close.

    Reads only — no write, no delete, no update.
    """
    sql = text(
        "SELECT MIN(obs_date), MAX(obs_date), COUNT(*) "
        "FROM raw_series "
        "WHERE source_id = :sid AND series_id = :series "
        "AND pull_status = 'SUCCESS'"
    )
    with engine.connect() as conn:
        row = conn.execute(
            sql, {"sid": source_id, "series": f"YF:{ticker}:adj_close"}
        ).one()
    first, last, count = row
    return (str(first) if first else None, str(last) if last else None, int(count))


def tiingo_source_id(engine: Engine) -> int | None:
    """Read-only lookup of the TIINGO source_catalog id (never creates it)."""
    with engine.connect() as conn:
        row = conn.execute(
            text("SELECT id FROM source_catalog WHERE LOWER(name) = LOWER(:name)"),
            {"name": TiingoPuller.SOURCE_NAME},
        ).fetchone()
    return int(row[0]) if row else None


# ── S&P 500 members ─────────────────────────────────────────────────────


def weekdays_between(start: date, end: date) -> int:
    """Weekdays in ``[start, end]``: an upper bound on the sessions Tiingo returns."""
    if end < start:
        return 0
    full_weeks, rest = divmod((end - start).days + 1, 7)
    return full_weeks * 5 + sum(1 for i in range(rest) if (start.weekday() + i) % 7 < 5)


def select_windows(windows: list[MemberWindow], mode: str) -> list[MemberWindow]:
    if mode not in SP500_MODES:
        raise ValueError(f"--sp500-members must be one of {SP500_MODES}, got {mode!r}")
    if mode == "current":
        return [w for w in windows if w.current]
    if mode == "departed":
        return [w for w in windows if not w.current]
    return list(windows)


def _covered(stored: tuple[str | None, str | None, int], start: date, end: date) -> bool:
    first, last, rows = stored
    if not rows or first is None or last is None:
        return False
    slack = timedelta(days=COVERED_SLACK_DAYS)
    return (date.fromisoformat(first[:10]) <= start + slack
            and date.fromisoformat(last[:10]) >= end - slack)


def plan_sp500(
    windows: list[MemberWindow],
    *,
    today: date,
    summary: Summary | None,
    floor: date | None = None,
    refetch: bool = False,
) -> list[dict[str, Any]]:
    """One plan entry per ticker: its window, what is stored, and the action.

    ``summary`` is the read-only stored-span lookup (:func:`obs_date_summary`
    bound to an engine and source id), or None when the source has no rows.
    Actions: ``fetch``, ``skip_covered`` (stored span already covers the
    window) and ``skip_no_trusted_window`` (the sidecar's last real session
    precedes the window).
    """
    plan: list[dict[str, Any]] = []
    for w in windows:
        start, end = w.fetch_window(today, floor=floor)
        entry: dict[str, Any] = {
            "ticker": w.ticker,
            "current": w.current,
            "first_member": w.first_member.isoformat(),
            "removed_on": w.removed_on.isoformat() if w.removed_on else None,
            "spans": w.spans,
            "start": start.isoformat(),
            "end": end.isoformat(),
        }
        if end < start:
            entry.update(action="skip_no_trusted_window", est_sessions=0, est_bytes=0)
            plan.append(entry)
            continue
        stored = summary(w.ticker) if summary is not None else (None, None, 0)
        entry["stored_before"] = {"first": stored[0], "last": stored[1], "rows": stored[2]}
        if not refetch and _covered(stored, start, end):
            entry.update(action="skip_covered", est_sessions=0, est_bytes=0)
        else:
            sessions = weekdays_between(start, end)
            entry.update(action="fetch", est_sessions=sessions, est_bytes=sessions * BYTES_PER_ROW)
        plan.append(entry)
    return plan


def in_capture_hold(now: datetime) -> bool:
    """True inside the 18:00-20:15 New York hold kept for the forward-D1 capture."""
    from ingestion.smart_scheduler import tiingo_backstop_held

    return tiingo_backstop_held(now)


def run_sp500(
    puller: Any,
    plan: list[dict[str, Any]],
    *,
    should_continue: Callable[[], bool],
    min_interval_s: float = DEFAULT_MIN_INTERVAL_S,
) -> None:
    """Fetch every ``fetch`` entry once, in plan order, through ``pull_ticker``.

    Writes go through the puller's own idempotent insert. Records ``status``,
    ``rows_inserted`` and ``errors`` on each entry; entries left when
    ``should_continue`` turns false or the index-corruption breaker trips are
    ``UNATTEMPTED``.
    """
    limiter = _RateLimiter(min_interval_s)
    stopped = False
    for entry in plan:
        if entry["action"] != "fetch":
            continue
        if stopped or tp._INDEX_CORRUPTED_BREAKER or not should_continue():
            stopped = True
            entry.update(status="UNATTEMPTED", rows_inserted=0, errors=[])
            continue
        res = puller.pull_ticker(
            entry["ticker"],
            start_date=date.fromisoformat(entry["start"]),
            end_date=date.fromisoformat(entry["end"]),
            limiter=limiter,
        )
        entry.update(status=res["status"], rows_inserted=int(res.get("rows_inserted") or 0),
                     errors=list(res.get("errors") or []))
        if res["status"] == "PARTIAL":
            log.warning(
                "Tiingo has no data for S&P 500 {kind} {t} over {a}..{b}; skipped ({e})",
                kind="member" if entry["current"] else "departed member",
                t=entry["ticker"], a=entry["start"], b=entry["end"],
                e="; ".join(entry["errors"]) or "no rows",
            )


def sp500_report(plan: list[dict[str, Any]], *, mode: str, dry_run: bool, today: date) -> dict[str, Any]:
    fetch = [e for e in plan if e["action"] == "fetch"]
    report: dict[str, Any] = {
        "generated": today.isoformat(),
        "mode": f"sp500-members:{mode}",
        "dry_run": dry_run,
        "tickers": len(plan),
        "current_members": sum(1 for e in plan if e["current"]),
        "departed_members": sum(1 for e in plan if not e["current"]),
        "to_fetch": len(fetch),
        "skipped_covered": sum(1 for e in plan if e["action"] == "skip_covered"),
        "skipped_no_trusted_window": [e["ticker"] for e in plan if e["action"] == "skip_no_trusted_window"],
        "est_rows_per_series": sum(e["est_sessions"] for e in fetch),
        "est_bytes_upper_bound": sum(e["est_bytes"] for e in fetch),
        "bytes_per_row_assumed": BYTES_PER_ROW,
    }
    if not dry_run:
        report.update(
            succeeded=sum(1 for e in fetch if e.get("status") == "SUCCESS"),
            no_tiingo_data=[e["ticker"] for e in fetch if e.get("status") == "PARTIAL"],
            failed=[e["ticker"] for e in fetch if e.get("status") == "FAILED"],
            unattempted=[e["ticker"] for e in fetch if e.get("status") == "UNATTEMPTED"],
            rows_inserted=sum(int(e.get("rows_inserted") or 0) for e in fetch),
        )
    report["results"] = plan
    return report


def _make_puller(engine: Engine) -> TiingoPuller | None:
    """TiingoPuller, or None (with a message) when TIINGO_API_KEY is not set."""
    try:
        return TiingoPuller(engine)
    except ValueError as exc:
        log.warning("Tiingo backfill not started: {e}", e=str(exc))
        print(f"Not started: {exc}", file=sys.stderr)
        return None


def _write(report: dict[str, Any], path: str) -> None:
    with open(path, "w") as f:
        json.dump(report, f, indent=2)


def main_sp500(args: argparse.Namespace, engine: Engine, now: datetime | None = None) -> int:
    now = now or datetime.now(timezone.utc)
    today = now.date()
    floor = date.fromisoformat(args.start_date) if args.start_date else None
    windows = select_windows(sp500_member_windows(), args.sp500_members)

    if args.dry_run:
        sid = tiingo_source_id(engine)
        summary: Summary | None = (
            (lambda t: obs_date_summary(engine, sid, t)) if sid is not None else None
        )
        plan = plan_sp500(windows, today=today, summary=summary, floor=floor, refetch=args.refetch)
        report = sp500_report(plan, mode=args.sp500_members, dry_run=True, today=today)
        _write(report, args.report_out)
        print(
            f"Dry run: {report['tickers']} tickers ({report['current_members']} current, "
            f"{report['departed_members']} departed); {report['to_fetch']} to fetch, "
            f"{report['skipped_covered']} already covered, "
            f"~{report['est_bytes_upper_bound'] / 1e6:.0f} MB upper bound. Plan: {args.report_out}"
        )
        return 0

    if in_capture_hold(now):
        print("Not started: inside the 18:00-20:15 America/New_York hold kept for the "
              "forward-D1 price capture. Run it after 20:15 New York time.", file=sys.stderr)
        return EXIT_CAPTURE_HOLD
    puller = _make_puller(engine)
    if puller is None:
        return EXIT_NO_KEY

    def summary_live(t: str) -> tuple[str | None, str | None, int]:
        return obs_date_summary(engine, puller.source_id, t)

    plan = plan_sp500(windows, today=today, summary=summary_live, floor=floor, refetch=args.refetch)
    run_sp500(puller, plan,
              should_continue=lambda: not in_capture_hold(datetime.now(timezone.utc)))
    for entry in plan:
        if entry.get("status") in ("SUCCESS", "PARTIAL"):
            first, last, rows = summary_live(entry["ticker"])
            entry["stored_after"] = {"first": first, "last": last, "rows": rows}
    report = sp500_report(plan, mode=args.sp500_members, dry_run=False, today=today)
    _write(report, args.report_out)
    print(
        f"Done. {report['succeeded']}/{report['to_fetch']} fetched with data, "
        f"{len(report['no_tiingo_data'])} without Tiingo data, {len(report['failed'])} failed, "
        f"{len(report['unattempted'])} unattempted; {report['rows_inserted']} rows inserted. "
        f"Report: {args.report_out}"
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--tickers-file",
        default=None,
        help=f"JSON list of tickers to backfill (default: the 224 VS1 v3 issuers, {VS1_TICKERS_FILE})",
    )
    parser.add_argument(
        "--sp500-members",
        choices=SP500_MODES,
        default=None,
        help="Backfill S&P 500 members from config/sp500_membership.json over their member windows "
             "instead of a ticker file",
    )
    parser.add_argument(
        "--start-date",
        default=None,
        help=f"Earliest date to request from Tiingo (default {VS1_START_DATE}; with --sp500-members, "
             "a floor under each member window)",
    )
    parser.add_argument("--dry-run", action="store_true",
                        help="--sp500-members only: plan and estimate; no Tiingo call, no write")
    parser.add_argument("--refetch", action="store_true",
                        help="--sp500-members only: fetch tickers whose stored span already covers the window")
    parser.add_argument(
        "--report-out",
        required=True,
        help="Path to write the JSON per-ticker report",
    )
    args = parser.parse_args(argv)

    if args.sp500_members:
        if args.tickers_file:
            parser.error("--sp500-members and --tickers-file are exclusive")
        return main_sp500(args, get_engine())
    if args.dry_run or args.refetch:
        parser.error("--dry-run and --refetch need --sp500-members")

    tickers = load_tickers(args.tickers_file or VS1_TICKERS_FILE)
    start_date = args.start_date or VS1_START_DATE
    engine = get_engine()
    puller = _make_puller(engine)
    if puller is None:
        return EXIT_NO_KEY

    results = puller.pull_all(ticker_list=tickers, start_date=start_date)

    per_ticker = []
    no_data: list[str] = []
    for res in results:
        ticker = res["ticker"]
        first, last, total_rows = obs_date_summary(engine, puller.source_id, ticker)
        entry = {
            "ticker": ticker,
            "status": res["status"],
            "rows_inserted_this_run": res["rows_inserted"],
            "rows_total_adj_close": total_rows,
            "first_date": first,
            "last_date": last,
            "errors": res["errors"],
        }
        per_ticker.append(entry)
        if total_rows == 0:
            no_data.append(ticker)

    report = {
        "generated": str(datetime.now(tz=timezone.utc).date()),
        "start_date": start_date,
        "tickers_requested": len(tickers),
        "tickers_with_no_tiingo_data": no_data,
        "results": per_ticker,
    }
    _write(report, args.report_out)

    got_data = len(tickers) - len(no_data)
    print(
        f"Done. {got_data}/{len(tickers)} tickers now have Tiingo rows; "
        f"{len(no_data)} have none. Report: {args.report_out}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
