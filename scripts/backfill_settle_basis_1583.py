"""Backfill ``options_recommendations.settle_basis`` on the rows scored before it existed (GRID #1583).

Owner's ruling on #1583 (2026-12-12): "yes, backfill settle_basis on the 778 rows". Of those 778
rows, 771 were scored by the old tracker and 7 are still open; the live tracker writes the basis
of the open rows when it settles them, so this script touches scored rows only.

Each row's basis is derived from evidence. The old scorer (``trading/options_tracker.py`` from
2026-03-27 until the #1660 rewrite) priced an expired recommendation on the first leg of a fixed
chain that had a price at the moment it ran (``closed_at``):

1. ``options_daily_signals``: the row with the newest ``signal_date <= expiry`` and
   ``spot_price > 0``;
2. ``raw_series`` ``YF:{ticker}:close``: the newest ``obs_date <= expiry`` with
   ``pull_status = 'SUCCESS'``;
3. a live yfinance download.

The script rebuilds, from what is stored, which leg had a price at ``closed_at`` and, where it
can be shown, on which session. It then checks that a stored price reproduces the stored outcome
and return with the old formula. A row gets a basis only when both hold.

How existence is shown: ``created_at`` is a row's insert time or a later write time, never earlier.
So a ``created_at`` at or before ``closed_at`` shows the row existed then. A ``created_at`` after
``closed_at`` shows nothing, because two writers move it:
- ``scripts/pull_surfacer_options.py`` sets ``created_at = NOW()`` on every conflicting upsert,
  since 2026-04-18;
- ``ingestion/options.py`` moves it on revision, since 2026-11-22.

The values:
- ``legacy_options_capture``: a daily-signals row existed at ``closed_at``, and a recorded spot the
  old leg may have read reproduces the return. Recorded spots are the stored spot or a capture
  batch registered by ``closed_at``; the stored spot can have been overwritten since.
  - The session is the newest row that existed.
  - If newer rows may also have existed, the session is shown only by value. That requires an
    in-the-money return reproduced to 6 dp by the spots of exactly one session. Otherwise neither the
    session nor the price is shown (both None). The basis still holds: leg 1 priced the row either
    way.
- ``legacy_raw_close``: no daily-signals row for the ticker up to the expiry exists at all, and
  the ``YF:{ticker}:close`` pulled by ``closed_at`` on the newest session reproduces the return.
- ``unknown``: anything else. Examples:
  - no row shown to have existed, but one may have;
  - no recorded spot reproduces the return;
  - a Schwab-derived capture;
  - a pull later quarantined;
  - no stored price at all. The yfinance leg's price was never stored, so it can't be shown.

An out-of-the-money (EXPIRED, -100%) row only shows consistency: any spot on the far side of the
strike reproduces it. It also rests on the existing row's spot having been positive at scoring, as
it is now.

``options_recommendations`` is mutable: the tracker UPDATEs it, and it has no trigger and no
append-only rule. So the script UPDATEs ``settle_basis`` alone, ``WHERE id = :id AND settle_basis
IS NULL AND outcome IS NOT NULL``. Everything is written in one transaction. Before it commits, the
script checks the counts and a sha256 over every other column of every row of the table. A
mismatch rolls the transaction back.

Dry run (READ ONLY) unless ``--apply``. ``--expect`` is the number of scored rows without a basis
(771 on 2026-12-12). Prints one JSON summary. ``--evidence FILE`` writes the per-row evidence, and
``--apply`` requires it.
Exit codes: 0 done; 4 wrong count; 3 the table changed since the dry read, or another column
changed (rolled back); 6 short write. The evidence file is written before anything is.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import sys
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any

if __name__ == "__main__" and importlib.util.find_spec("config") is None:
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Connection, Engine

from store.options_provenance import _SCHWAB_BATCH, SCHWAB_POSSIBLE_FROM, SIGNAL_ROW_IS_SCHWAB

BASIS_CAPTURE = "legacy_options_capture"
BASIS_RAW_CLOSE = "legacy_raw_close"
BASIS_UNKNOWN = "unknown"
LEGACY_BASES = (BASIS_CAPTURE, BASIS_RAW_CLOSE, BASIS_UNKNOWN)


_SCORED_SQL = text(
    "SELECT id, ticker, direction, strike, entry_price, expiry, outcome, actual_return, closed_at "
    "FROM options_recommendations WHERE settle_basis IS NULL AND outcome IS NOT NULL ORDER BY id"
)
# The old reader saw every row, Schwab or not, so these two reads are unfiltered. The visibility
# rule of store/options_provenance.py comes back as a flag instead: a Schwab-derived capture or batch
# never prices a row here. Such a row is ``unknown`` with no price, so no Schwab value reaches the
# summary or the evidence file. (Schwab captures began 2026-11-21; every old-tracker row was scored
# by 2026-11-20.)
_SIGNALS_SQL = text(
    "SELECT ods.signal_date, ods.spot_price, ods.created_at, " + SIGNAL_ROW_IS_SCHWAB + " AS schwab "
    "FROM options_daily_signals ods "
    "WHERE ods.ticker = :t AND ods.signal_date <= :e ORDER BY ods.signal_date DESC"
)
_BATCHES_SQL = text(
    "SELECT schwab_pb.snap_date, schwab_pb.spot_price, schwab_pb.registered_at, " + _SCHWAB_BATCH + " AS schwab "
    "FROM options_capture_batches schwab_pb "
    "WHERE schwab_pb.ticker = :t AND schwab_pb.snap_date = :d ORDER BY schwab_pb.registered_at"
)
_RAW_SQL = text(
    "SELECT obs_date, value, pull_timestamp, pull_status FROM raw_series "
    "WHERE series_id = :sid AND obs_date <= :e AND obs_date >= :lo "
    "AND pull_status IN ('SUCCESS', 'QUARANTINED') "
    "ORDER BY obs_date DESC, pull_timestamp"
)
# The values this backfill writes (alembic opt_rec_basis_legacy_20261212 allows them).
# The live tracker's values (settled_close, options_capture, raw_close_window, yfinance_download)
# mean the #1660 chain: a settled close first, then fallbacks bounded to the settle gap. The old
# chain had no such bound, so its rows get their own values.

# The YF close leg is read over this many days before the expiry; a row whose newest pull is older
# than that is ``unknown`` rather than read over the table's whole history.
RAW_LOOKBACK_DAYS = 30

_UPDATE_SQL = text(
    "UPDATE options_recommendations SET settle_basis = :basis "
    "WHERE id = :id AND settle_basis IS NULL AND outcome IS NOT NULL"
)


@dataclass(frozen=True)
class Evidence:
    id: int
    basis: str
    session: str | None       # the session date of the price that settled the row
    price: float | None       # that price, when a stored price reproduces the stored return
    proof: str                # which stored price reproduced it, or why the basis is unknown
    captured_by: str | None = None   # the price was stored at or before this instant (closed_at)
    captured_from: str | None = None  # the newest capture shown to exist: its created_at (written by then)


def _utc(ts: Any) -> datetime | None:
    if ts is None:
        return None
    if isinstance(ts, str):
        ts = datetime.fromisoformat(ts)
    return ts if ts.tzinfo is not None else ts.replace(tzinfo=timezone.utc)


def _day(d: Any) -> date:
    return d if isinstance(d, date) and not isinstance(d, datetime) else date.fromisoformat(str(d)[:10])


def old_score(direction: str, strike: Any, entry: Any, price: float) -> tuple[str, float]:
    """The old tracker's outcome and return (``round(.., 6)``) for a settle ``price``."""
    strike_f, entry_f = float(strike) if strike else 0.0, float(entry)
    if direction == "CALL":
        intrinsic = max(0.0, price - strike_f)
    elif direction == "PUT":
        intrinsic = max(0.0, strike_f - price)
    else:
        intrinsic = 0.0
    ret = (intrinsic - entry_f) / entry_f
    outcome = "EXPIRED" if intrinsic <= 0 else ("WIN" if ret > 0 else "LOSS")
    return outcome, round(ret, 6)


def _reproduces(rec: dict[str, Any], price: Any) -> bool:
    if price is None or not float(price) > 0:
        return False
    outcome, ret = old_score(rec["direction"], rec["strike"], rec["entry_price"], float(price))
    return outcome == rec["outcome"] and abs(ret - float(rec["actual_return"])) <= 5e-7


def classify(rec: dict[str, Any], signals: list[tuple], batches_for: Any, raw_for: Any) -> Evidence:
    """The basis of one scored row from the stored evidence.

    ``signals``: ``(signal_date, spot_price, created_at, schwab)`` for the ticker, ``signal_date
    <= expiry``, newest first. ``batches_for(session)``: ``(snap_date, spot_price, registered_at,
    schwab)`` capture batches of that session. ``raw_for()``: ``(obs_date, value, pull_timestamp,
    pull_status)`` for ``YF:{ticker}:close`` within RAW_LOOKBACK_DAYS up to the expiry, newest first
    (read only when no daily-signals row existed).
    """
    rid, closed = int(rec["id"]), _utc(rec["closed_at"])
    if closed is None or rec["actual_return"] is None or not rec["entry_price"] or float(rec["entry_price"]) <= 0:
        return Evidence(rid, BASIS_UNKNOWN, None, None, "no closed_at, return or entry premium stored")

    # Leg 1. A row existed at closed_at when its created_at is at or before it: created_at is the
    # insert time or a later write time, never earlier. A row whose created_at is after closed_at
    # may still have existed then: scripts/pull_surfacer_options.py has set created_at = NOW() on
    # every conflicting upsert since 2026-04-18, and ingestion/options.py moves it on revision since
    # 2026-11-22. So such a row is a possible capture, not an absent one.
    existed = next((i for i, row in enumerate(signals)
                    if _utc(row[2]) is not None and _utc(row[2]) <= closed), None)
    if existed is None:
        if signals:
            return Evidence(rid, BASIS_UNKNOWN, None, None,
                            "no capture is shown to have existed at closed_at, but one may have")
        return _raw_close_leg(rec, rid, closed, raw_for)
    possible = signals[:existed + 1]    # the newest that existed, and every newer one that may have
    if any(row[3] for row in possible):
        return Evidence(rid, BASIS_UNKNOWN, None, None, "a capture it may have read is Schwab-derived: not used")
    session, spot, created, _schwab = possible[-1]
    window = {"captured_by": closed.isoformat(), "captured_from": _utc(created).isoformat()}
    if spot is None or not float(spot) > 0:
        # The old leg skipped a row without a positive spot, but that spot may have been
        # overwritten since: which row it read cannot be shown.
        return Evidence(rid, BASIS_UNKNOWN, str(_day(session)), None,
                        "the newest capture at closed_at has no positive spot now", **window)
    # Stored spots of every possible capture, newest first, then batches registered by closed_at.
    # The stored spot can have been overwritten since (by an upsert, or alerts/hundredx_digest.py).
    candidates: list[tuple[date, float, str]] = []
    for row in possible:
        candidates.append((_day(row[0]), row[1], "stored daily-signals spot"))
    for row in possible:
        seen = [b for b in batches_for(_day(row[0]))
                if not b[3] and _utc(b[2]) is not None and _utc(b[2]) <= closed]
        candidates += [(_day(row[0]), b[1], "capture batch registered by closed_at") for b in reversed(seen)]
    hits = [c for c in candidates if _reproduces(rec, c[1])]
    if not hits:
        return Evidence(rid, BASIS_UNKNOWN, str(_day(session)), None,
                        "a capture existed at closed_at, but no recorded spot it may have read reproduces "
                        "the return", **window)
    if len(possible) > 1:
        # Leg 1 priced it, but which of the possible captures it read is shown only by value: an
        # in-the-money return reproduced to 6 dp by the spots of a single session.
        sessions = {c[0] for c in hits}
        if rec["outcome"] != "EXPIRED" and len(sessions) == 1:
            values = {float(c[1]) for c in hits}
            return Evidence(rid, BASIS_CAPTURE, str(hits[0][0]), hits[0][1] if len(values) == 1 else None,
                            f"{hits[0][2]}; session shown by value: {len(possible) - 1} newer capture(s) may "
                            "have existed at closed_at, and only this session's spot reproduces the return",
                            **window)
        return Evidence(rid, BASIS_CAPTURE, None, None,
                        f"capture; session not shown: {len(possible) - 1} newer capture(s) may have existed "
                        "at closed_at", **window)
    return Evidence(rid, BASIS_CAPTURE, str(_day(session)), float(hits[0][1]), hits[0][2], **window)


def _raw_close_leg(rec: dict[str, Any], rid: int, closed: datetime, raw_for: Any) -> Evidence:
    """Leg 2: no daily-signals row exists at all, so the old chain read the newest YF close pulled by
    closed_at."""
    pulled = [r for r in raw_for() if _utc(r[2]) is not None and _utc(r[2]) <= closed]
    if not pulled:
        return Evidence(rid, BASIS_UNKNOWN, None, None,
                        f"no stored price at closed_at within {RAW_LOOKBACK_DAYS} days of the expiry "
                        "(the yfinance leg's price was never stored)")
    session = _day(pulled[0][0])
    vintages = [r for r in pulled if _day(r[0]) == session]
    if any(r[3] != "SUCCESS" for r in vintages):
        return Evidence(rid, BASIS_UNKNOWN, str(session), None,
                        "a pull of that session was quarantined since: what the old reader saw cannot be shown")
    values = sorted({float(r[1]) for r in vintages})
    if len(values) > 1:   # the old read had no tie-break between vintages
        return Evidence(rid, BASIS_UNKNOWN, str(session), None,
                        "the YF close pulls of that session differ: which one the old reader took cannot be shown")
    if _reproduces(rec, values[0]):
        return Evidence(rid, BASIS_RAW_CLOSE, str(session), values[0], "YF close pulled by closed_at",
                        captured_by=closed.isoformat())
    return Evidence(rid, BASIS_UNKNOWN, str(session), None, "the YF close of that session does not reproduce the return")


def derive(conn: Connection) -> list[Evidence]:
    """Evidence for every scored row without a basis (reads only)."""
    out: list[Evidence] = []
    recs = [dict(r._mapping) for r in conn.execute(_SCORED_SQL)]
    for rec in recs:
        t, e = rec["ticker"], rec["expiry"]
        signals = [tuple(r) for r in conn.execute(_SIGNALS_SQL, {"t": t, "e": e, "schwab_from": SCHWAB_POSSIBLE_FROM})]

        def batches_for(session: date, _t: str = t) -> list[tuple]:
            return [tuple(r) for r in conn.execute(
                _BATCHES_SQL, {"t": _t, "d": session, "schwab_from": SCHWAB_POSSIBLE_FROM})]

        expiry = _day(e)

        def raw_for(_t: str = t, _e: date = expiry) -> list[tuple]:
            return [tuple(r) for r in conn.execute(
                _RAW_SQL, {"sid": f"YF:{_t}:close", "e": _e, "lo": _e - timedelta(days=RAW_LOOKBACK_DAYS)})]

        out.append(classify(rec, signals, batches_for, raw_for))
    return out


def table_fingerprint(conn: Connection) -> dict[str, Any]:
    """Count and sha256 over every column of every row except ``settle_basis``, ordered by id."""
    result = conn.execute(text("SELECT * FROM options_recommendations ORDER BY id"))
    cols = [c for c in result.keys() if c != "settle_basis"]
    digest, n = hashlib.sha256(), 0
    for row in result:
        m = row._mapping
        digest.update(json.dumps({c: m[c] for c in cols}, default=str, sort_keys=True).encode() + b"\n")
        n += 1
    return {"rows": n, "sha256": digest.hexdigest()}


def basis_counts(conn: Connection) -> dict[str, int]:
    rows = conn.execute(text("SELECT COALESCE(settle_basis, 'NULL'), outcome IS NULL, COUNT(*) "
                             "FROM options_recommendations GROUP BY 1, 2"))
    return {f"{b}{' (open)' if is_open else ''}": int(n) for b, is_open, n in rows}


def run(engine: Engine, *, expect: int, apply: bool,
        evidence_path: str | None = None) -> tuple[dict[str, Any], list[Evidence], int]:
    """Return (summary, evidence, exit code)."""
    pg = engine.dialect.name == "postgresql"
    with engine.connect() as conn:
        if pg:
            conn.execute(text("SET TRANSACTION READ ONLY"))
        evidence = derive(conn)
        if evidence_path:   # kept before anything is written: a failed file write stops the run here
            with open(evidence_path, "w", encoding="utf-8") as fh:
                json.dump([asdict(e) for e in evidence], fh, indent=1)
        before = table_fingerprint(conn)
        counts_before = basis_counts(conn)
        conn.rollback()
    summary: dict[str, Any] = {
        "scored_without_basis": len(evidence), "expected": expect, "apply": apply,
        "by_basis": dict(Counter(e.basis for e in evidence)),
        "unknown_reasons": dict(Counter(e.proof for e in evidence if e.basis == BASIS_UNKNOWN)),
        "proof": dict(Counter(e.proof for e in evidence if e.basis != BASIS_UNKNOWN)),
        "session_shown": sum(1 for e in evidence if e.basis != BASIS_UNKNOWN and e.session is not None),
        "table_before": before, "basis_counts_before": counts_before,
    }
    if len(evidence) != expect:
        summary["refused"] = f"{len(evidence)} scored rows without a basis, expected {expect}; nothing written"
        return summary, evidence, 4
    if not apply:
        return summary, evidence, 0

    with engine.connect() as conn:
        with conn.begin() as tx:
            if pg:
                conn.execute(text("SET LOCAL lock_timeout = '10s'"))
                conn.execute(text("LOCK TABLE options_recommendations IN SHARE ROW EXCLUSIVE MODE"))
            if table_fingerprint(conn) != before:
                tx.rollback()
                summary["error"] = "options_recommendations changed since the dry read; nothing written"
                return summary, evidence, 3
            written = sum(conn.execute(_UPDATE_SQL, {"basis": e.basis, "id": e.id}).rowcount
                          for e in evidence)
            after = table_fingerprint(conn)
            with_basis = conn.execute(text(
                "SELECT COUNT(*) FROM options_recommendations "
                "WHERE outcome IS NOT NULL AND settle_basis IS NOT NULL")).scalar()
            summary.update(written=written, table_after=after)
            if after != before:
                tx.rollback()
                summary["error"] = "another column changed; rolled back"
                return summary, evidence, 3
            if written != expect:
                tx.rollback()
                summary["error"] = f"{written} rows written, expected {expect}; rolled back"
                return summary, evidence, 6
        summary["basis_counts_after"] = basis_counts(conn)
        summary["scored_with_basis"] = int(with_basis or 0)
    return summary, evidence, 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--expect", type=int, required=True,
                    help="Refuse unless exactly this many scored rows lack a basis (#1583: 771).")
    ap.add_argument("--apply", action="store_true", help="Write the basis. Without it: a READ ONLY dry run.")
    ap.add_argument("--evidence", help="Write the per-row evidence as JSON to this file.")
    args = ap.parse_args(argv)
    if args.apply and not args.evidence:
        ap.error("--apply needs --evidence FILE: the per-row evidence is kept with the write")
    from config import settings

    summary, _evidence, code = run(create_engine(settings.DB_URL), expect=args.expect, apply=args.apply,
                                   evidence_path=args.evidence)
    print(json.dumps(summary, indent=2, default=str, sort_keys=True))
    return code


if __name__ == "__main__":
    sys.exit(main())
