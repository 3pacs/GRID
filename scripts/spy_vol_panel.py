"""Read the SPY volatility panel's inputs, or build the panel from saved inputs (#1132).

    python scripts/spy_vol_panel.py capture --start 2026-10-01 --end 2026-12-29 --as-of 2026-12-30T00:00:00Z --out inputs.json
    python scripts/spy_vol_panel.py build --inputs inputs.json --out panel.json --manifest manifest.json

``capture`` runs in one read-only, repeatable-read transaction and writes a file; it changes nothing in the database.
It reads the public cohort unless ``--owner-private`` is given. That flag adds the captures licensed for the owner's
private use: the inputs and the panel then hold those quotes, stay on the owner's machine and never go into this
repository. Both are written with owner-only permissions and are refused inside a git checkout either way.
The manifest holds counts, days and hashes only.

``build`` needs no database. Two people with the same inputs file and code get the same hashes.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sqlalchemy import text  # noqa: E402

from analysis.spy_vol_panel import (  # noqa: E402
    INPUTS_SCHEMA, SYMBOL, build_panel, canonical, capture_problem, long_expiries_of, select_capture,
)
from ingestion.market_calendar import LIVE_XNYS, SessionManifest  # noqa: E402
from store.observations import read_splits, read_window_known_at  # noqa: E402
from store.options_provenance import VISIBLE_CAPTURE_BATCH_DAYS, VISIBLE_SNAPSHOTS_ALL, visible_sql  # noqa: E402

PRICE_SOURCE = "tiingo"
RATE_SERIES, RATE_SOURCE = "DTB3", "fred"
RATE_LOOKBACK_DAYS = 14
STATEMENT_TIMEOUT = "60s"

_BATCHES = (
    "SELECT b.capture_batch_id, b.ticker, b.snap_date, b.capture_ordinal, b.capture_started_at, b.capture_completed_at,"
    " b.registered_at, b.row_count, b.spot_price, b.provider_regular_market_at, b.spot_provider, b.backfilled,"
    " b.capture_source, b.clock_metadata ->> 'companion_of' AS companion_of FROM "
    + VISIBLE_CAPTURE_BATCH_DAYS
    + " b WHERE b.ticker = :ticker AND b.snap_date BETWEEN :start AND :end AND b.registered_at <= :as_of"
    " ORDER BY b.snap_date, b.capture_ordinal"
)
_CONTRACTS = (
    "SELECT s.capture_batch_id, s.expiry, s.opt_type, s.strike, s.bid, s.ask, s.open_interest,"
    " s.clock_metadata ->> 'contract_quote_time_ms' AS quote_ms FROM " + VISIBLE_SNAPSHOTS_ALL
    + " s WHERE s.ticker = :ticker AND s.snap_date = :day AND s.capture_batch_id = :batch"
    " ORDER BY s.expiry, s.opt_type, s.strike"
)


def _iso(value: datetime | None) -> str | None:
    if value is None or value.tzinfo is None:
        return None
    return value.astimezone(timezone.utc).isoformat()


def _quote_at(raw: str | None) -> str | None:
    """The provider's epoch-millisecond quote time as an ISO instant; None when it is absent or no possible time, so one
    bad value costs its own contract and not the whole read."""
    if raw is None or not (raw.isascii() and raw.isdigit()):
        return None
    try:
        millis = int(raw)
        return datetime.fromtimestamp(millis / 1000, timezone.utc).isoformat() if millis > 0 else None
    except (ValueError, OverflowError, OSError):
        return None


def _rate_held(conn: Any, registered_at: str) -> dict[str, Any] | None:
    """The newest bill rate in the version GRID held at ``registered_at``. One read per capture: a single read at the
    panel's cutoff returns each day's latest revision and hides the one a capture could have used."""
    at = datetime.fromisoformat(registered_at)
    held = read_window_known_at(conn, RATE_SERIES, as_of=at.date(), as_of_ts=at, lag=None, source=RATE_SOURCE,
                                start=at.date() - timedelta(days=RATE_LOOKBACK_DAYS), id_tiebreak=True)
    if not held:
        return None
    newest = max(held, key=lambda o: o.obs_date)
    return {"series": RATE_SERIES, "day": newest.obs_date.isoformat(), "percent": newest.value,
            "received_at": _iso(newest.pull_timestamp)}


def _contracts(conn: Any, day: date, batch: str, include_schwab: bool) -> list[dict[str, Any]]:
    rows = conn.execute(visible_sql(_CONTRACTS, include_schwab), {"ticker": SYMBOL, "day": day, "batch": batch}).mappings()
    return [{"batch_id": c["capture_batch_id"], "expiry": c["expiry"].isoformat(), "right": c["opt_type"],
             "strike": c["strike"], "bid": c["bid"], "ask": c["ask"], "open_interest": c["open_interest"],
             "quote_at": _quote_at(c["quote_ms"])} for c in rows]


def read_inputs(conn: Any, start: date, end: date, as_of: datetime, calendar: Any, *,
                include_schwab: bool = False) -> dict[str, Any]:
    """Every input of the panel as GRID held it at ``as_of``. Contracts are read only for the capture each session uses and
    for the longer expiry stored beside it."""
    captures = []
    by_day: dict[date, list[dict[str, Any]]] = {}
    batches = conn.execute(visible_sql(_BATCHES, include_schwab),
                           {"ticker": SYMBOL, "start": start, "end": end, "as_of": as_of}).mappings().all()
    for b in batches:
        by_day.setdefault(b["snap_date"], []).append({
            "batch_id": b["capture_batch_id"], "ticker": b["ticker"], "day": b["snap_date"].isoformat(),
            "ordinal": int(b["capture_ordinal"]), "started_at": _iso(b["capture_started_at"]),
            "completed_at": _iso(b["capture_completed_at"]), "registered_at": _iso(b["registered_at"]),
            "row_count": b["row_count"], "spot": b["spot_price"], "spot_at": _iso(b["provider_regular_market_at"]),
            "provider": b["spot_provider"], "backfilled": b["backfilled"],
            "source": b["capture_source"], "companion_of": b["companion_of"], "rate": None, "contracts": []})
    for day, held in by_day.items():
        session = calendar.for_date(day)
        chosen = select_capture(held, session.closes) if session is not None else None
        if chosen is not None:
            for used in (chosen, *long_expiries_of(chosen, held)):
                used["contracts"] = _contracts(conn, day, used["batch_id"], include_schwab)
            if capture_problem(chosen, session.closes, as_of) is None:
                chosen["rate"] = _rate_held(conn, chosen["registered_at"])
        captures.extend(held)

    bars: dict[str, dict[str, Any]] = {}
    for field in ("open", "close"):
        for o in read_window_known_at(conn, f"YF:{SYMBOL}:{field}", as_of=as_of.date(), as_of_ts=as_of, lag=None,
                                      source=PRICE_SOURCE, start=start, id_tiebreak=True):
            bar = bars.setdefault(o.obs_date.isoformat(), {"source": PRICE_SOURCE})
            bar[field], bar[f"{field}_received_at"] = o.value, _iso(o.pull_timestamp)
    splits = {s.effective_date.isoformat(): {"ratio": s.ratio, "received_at": _iso(s.pull_timestamp)}
              for s in read_splits(conn, SYMBOL, start=start, as_of_ts=as_of)}
    return {"schema": INPUTS_SCHEMA, "ticker": SYMBOL, "start": start.isoformat(), "end": end.isoformat(),
            "as_of": _iso(as_of), "captures": captures, "bars": bars,
            # GRID stores no SPY cash dividend (measured 2026-12-29), so none is given here and a window that holds a
            # scheduled ex-dividend session is withheld by the builder.
            "actions": {"splits": splits, "dividends": {}}}


def _write_private(path: Path, value: Any) -> None:
    """Owner-only file outside any git checkout; never overwrites."""
    path = path.resolve()
    if any((parent / ".git").exists() for parent in path.parents):
        raise SystemExit(f"refused: {path} is inside a git checkout; the inputs and the panel hold quotes")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(canonical(value) + b"\n")


def _aware(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise argparse.ArgumentTypeError("--as-of needs a timezone")
    return parsed.astimezone(timezone.utc)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    capture = commands.add_parser("capture")
    capture.add_argument("--start", type=date.fromisoformat, required=True)
    capture.add_argument("--end", type=date.fromisoformat, required=True)
    capture.add_argument("--as-of", type=_aware, required=True)
    capture.add_argument("--owner-private", action="store_true")
    capture.add_argument("--out", type=Path, required=True)
    build = commands.add_parser("build")
    build.add_argument("--inputs", type=Path, required=True)
    build.add_argument("--out", type=Path)
    build.add_argument("--manifest", type=Path)
    args = parser.parse_args(argv)
    calendar = SessionManifest((LIVE_XNYS,))
    if args.command == "capture":
        from db import get_engine

        with get_engine().connect() as conn:
            conn.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            conn.execute(text("SELECT set_config('statement_timeout', :limit, true)"), {"limit": STATEMENT_TIMEOUT})
            inputs = read_inputs(conn, args.start, args.end, args.as_of, calendar,
                                 include_schwab=args.owner_private is True)
        _write_private(args.out, inputs)
        return 0
    panel = build_panel(json.loads(args.inputs.read_bytes()), calendar)
    if args.out:
        _write_private(args.out, panel)
    rendered = json.dumps(panel["manifest"], indent=2, sort_keys=True, allow_nan=False) + "\n"
    if args.manifest:
        args.manifest.write_text(rendered)
    else:
        sys.stdout.write(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
