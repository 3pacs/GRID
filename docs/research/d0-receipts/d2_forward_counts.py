"""Forward D2 session counts for D2-H2 (fly-shadow/1) and D2-H3 (bounce-shadow/1), counts only (#1129).

Admission prep for the two forward D2 hypotheses (contract §6.2, §8). Read-only. It opens both forward ledgers
with SQLite ``mode=ro`` and reads only the columns ``day, version, status, reason, graded_at`` of the counted
tables (``fly_days``; ``days``) and the ``day`` column of bounce-shadow's ``alerts``. It never selects a price,
credit, exit, net, settle, option proxy, regime value or ``detail`` column, so no outcome of either hypothesis is
read (contract §2.2, §7.3).

It also measures the live inputs those rows were graded from, again without values:

* option-mids lines (``<ET day>.jsonl``, 0DTE): per regular-session minute, only the line's timestamp ``t`` and
  its ``src`` tag (``schwab`` or ``rtd``); whether the entry line (15:00, else up to 15:02 ET) and the exit lines
  (15:50 and 15:55, else up to 3 minutes before) exist, and their ``src``. No quote, mid or spot is read;
* minute bars (``<ET day>.jsonl``): per regular-session minute, ``t`` and ``src``; whether the 15:29 and 15:59 bars
  exist;
* the dte0 levels-book regime samples (``level_snap_meta``): only ``ts_utc``, and only whether a sample exists in the
  10 minutes at or before 14:00 and 15:30 ET, as bounce-shadow/1 requires. The ``regime`` column is not read.

Sessions come from GRID's ``ingestion/market_calendar.py`` (NYSE regular sessions, 13:00 closes marked), not from
the ledgers. The output names files by basename and sha256 only.

Run from a GRID checkout, on the host that holds the forward files:
``python docs/research/d0-receipts/d2_forward_counts.py --fly-ledger F --bounce-ledger B --mids-dir M --bars-dir R
--signals-db S --grader G [--grader G ...] --end YYYY-MM-DD > d2_forward_counts.result.json``. Piped on stdin
from a GRID checkout as cwd (no file written on the host), set ``D2_COUNTS_QUERY_SHA256`` to the sha256 of the
piped bytes; the output says which way the hash was taken.
"""

from __future__ import annotations

import argparse
import collections
import hashlib
import json
import os
import sqlite3
import sys
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

_SELF = Path(__file__) if Path(__file__).is_file() else None
# From a checkout the repo root is three levels up; a script piped on stdin runs from the checkout as cwd.
sys.path.insert(0, str(_SELF.resolve().parents[3]) if _SELF else os.getcwd())
from ingestion import market_calendar as mc

ET = ZoneInfo("America/New_York")
START = date(2026, 11, 12)  # contract §6.2: both hypotheses run forward from 2026-11-12
FLY_COLS = ("day", "version", "status", "reason", "graded_at")
BOUNCE_COLS = ("day", "version", "status", "reason", "graded_at")
FLY_FLOOR, BOUNCE_FLOOR = 100, 50


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def ro(path: str) -> sqlite3.Connection:
    return sqlite3.connect(f"file:{path}?mode=ro", uri=True)


#: The only ledger reads: fixed statements, no outcome column (contract §2.2).
LEDGER_SQL = {
    "fly_days": "SELECT day, version, status, reason, graded_at FROM fly_days WHERE day >= ? AND day <= ? ORDER BY day",
    "days": "SELECT day, version, status, reason, graded_at FROM days WHERE day >= ? AND day <= ? ORDER BY day",
}


def rows(con: sqlite3.Connection, table: str, cols: tuple[str, ...], start: str, end: str) -> list[dict]:
    return [dict(zip(cols, r, strict=True)) for r in con.execute(LEDGER_SQL[table], (start, end))]


def et_hm(t: str) -> str:
    return datetime.fromisoformat(t).astimezone(ET).strftime("%H:%M")


def minute_src(path: str) -> dict[str, str]:
    """{ET 'HH:MM': src} for 09:30..15:59 lines; reads only ``t`` and ``src``."""
    out: dict[str, str] = {}
    try:
        with open(path, encoding="utf-8") as fh:
            for raw in fh:
                try:
                    d = json.loads(raw)
                    hm = et_hm(d["t"])
                except (ValueError, KeyError, TypeError):
                    continue
                if "09:30" <= hm <= "15:59":
                    out.setdefault(hm, str(d.get("src")))
    except OSError:
        return {}
    return out


def _shift(hm: str, minutes: int) -> str:
    h, m = divmod(int(hm[:2]) * 60 + int(hm[3:]) + minutes, 60)
    return f"{h:02d}:{m:02d}"


def mark(lines: dict[str, str], hm: str, fwd: int = 0, back: int = 0) -> dict:
    """The grader's line choice (fly_shadow.line_at): stamped ``hm``, else first within ``fwd`` after, else latest
    within ``back`` before. Returns the chosen minute and its src, or nulls."""
    for cand in [hm] + [_shift(hm, i) for i in range(1, fwd + 1)] + [_shift(hm, -i) for i in range(1, back + 1)]:
        if cand in lines:
            return {"minute": cand, "src": lines[cand]}
    return {"minute": None, "src": None}


def regime_sample(con: sqlite3.Connection, day: date, hm: str, max_age_min: int = 10) -> bool:
    at = datetime.combine(day, time(int(hm[:2]), int(hm[3:])), ET).astimezone(UTC)
    lo = at - timedelta(minutes=max_age_min)
    sql = ("SELECT count(*) FROM level_snap_meta WHERE source = 'levels_book' AND horizon = 'dte0' "
           "AND ts_utc <= ? AND ts_utc >= ?")
    return con.execute(sql, (at.isoformat(), lo.isoformat())).fetchone()[0] > 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for k in ("fly-ledger", "bounce-ledger", "mids-dir", "bars-dir", "signals-db"):
        ap.add_argument("--" + k, required=True)
    ap.add_argument("--grader", action="append", default=[], help="a grader file to hash (basename and sha256 only)")
    ap.add_argument("--end", required=True, help="last ET session day measured, YYYY-MM-DD")
    a = ap.parse_args(argv)
    end = date.fromisoformat(a.end)

    sessions = mc.trading_days_between(START, end)
    half = {d for d in sessions if mc.market_close_time(d) != time(16, 0)}
    s_iso = [d.isoformat() for d in sessions]

    fcon, bcon, scon = ro(a.fly_ledger), ro(a.bounce_ledger), ro(a.signals_db)
    fly = rows(fcon, "fly_days", FLY_COLS, START.isoformat(), a.end)
    bounce = rows(bcon, "days", BOUNCE_COLS, START.isoformat(), a.end)
    alerts = [r[0] for r in bcon.execute("SELECT day FROM alerts WHERE day >= ? AND day <= ? ORDER BY day",
                                         (START.isoformat(), a.end))]

    inputs = []
    for d in sessions:
        ds = d.isoformat()
        mids = minute_src(os.path.join(a.mids_dir, ds + ".jsonl"))
        bars = minute_src(os.path.join(a.bars_dir, ds + ".jsonl"))
        inputs.append({
            "day": ds,
            "half_day": d in half,
            "mids_minutes": len(mids), "mids_src": dict(collections.Counter(mids.values())),
            "entry_1500": mark(mids, "15:00", fwd=2), "exit_1550": mark(mids, "15:50", back=3),
            "exit_1555": mark(mids, "15:55", back=3),
            "bar_minutes": len(bars), "bar_src": dict(collections.Counter(bars.values())),
            "bar_1529": "15:29" in bars, "bar_1559": "15:59" in bars,
            "regime_sample_1400": regime_sample(scon, d, "14:00"),
            "regime_sample_1530": regime_sample(scon, d, "15:30"),
        })

    def tally(rs: list[dict]) -> dict:
        return dict(collections.Counter(f"{r['status']}:{r['reason'] or ''}" for r in rs))

    fly_days = {r["day"] for r in fly}
    bounce_days = {r["day"] for r in bounce}
    full = [d for d in s_iso if date.fromisoformat(d) not in half]
    out = {
        "schema": "d2-forward-counts/1",
        # Piped on stdin the script cannot hash itself: the caller passes the sha256 of the bytes it piped.
        "query_sha256": sha256_file(str(_SELF)) if _SELF else os.environ.get("D2_COUNTS_QUERY_SHA256"),
        "query_sha256_from": "file" if _SELF else "caller (script piped on stdin)",
        "reads": ("fly_days and days: day, version, status, reason, graded_at only; alerts: day only; option-mids and "
                  "bars lines: t and src only; level_snap_meta: ts_utc only (dte0 levels_book). No price, quote, "
                  "credit, exit, net, settle, option proxy, regime value or detail column is read."),
        "measured_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "window": {"forward_from": START.isoformat(), "through": a.end},
        "calendar": {"source": "ingestion/market_calendar.py", "sha256": sha256_file(mc.__file__),
                     "sessions": len(sessions), "half_days": sorted(d.isoformat() for d in half),
                     "full_sessions": len(full)},
        "snapshots": {name: {"sha256": sha256_file(p), "bytes": os.path.getsize(p)}
                      for name, p in (("fly-shadow ledger.db", a.fly_ledger), ("bounce-shadow ledger.db", a.bounce_ledger))},
        "graders": {os.path.basename(g): sha256_file(g) for g in a.grader},
        "D2-H2": {
            "ledger_table": "fly_days", "unit": "traded_sessions", "floor": FLY_FLOOR,
            "rows": fly, "versions": sorted({r["version"] for r in fly}),
            "by_status": tally(fly),
            "traded_sessions": sum(r["status"] == "traded" for r in fly),
            "sessions_without_row": [d for d in s_iso if d not in fly_days],
            "rows_on_non_sessions": sorted(fly_days - set(s_iso)),
        },
        "D2-H3": {
            "ledger_table": "days", "unit": "qualifying_sessions", "floor": BOUNCE_FLOOR,
            "rows": bounce, "versions": sorted({r["version"] for r in bounce}),
            "by_status": tally(bounce),
            "qualifying_sessions": sum(r["status"] == "traded" for r in bounce),
            "alerts": alerts,
            "sessions_without_row": [d for d in s_iso if d not in bounce_days],
            "rows_on_non_sessions": sorted(bounce_days - set(s_iso)),
        },
        "inputs_by_session": inputs,
    }
    json.dump(out, sys.stdout, indent=1, sort_keys=False)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
