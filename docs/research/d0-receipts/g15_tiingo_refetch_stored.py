#!/usr/bin/env python3
"""G15 retained evidence: every stored Tiingo close in a fixed sample against a fresh read today.

Answers review finding 2 on #1584. ``g15_tiingo_refetch.py`` compared only same-evening keys
(9,166). Revisions are a vendor question, not a pull-time question, so this script compares every
stored as-traded close key of the same fixed sample (any pull time), plus the tickers of the
re-pulled keys whose stored close changed (``g15_tiingo_repull_changed``), against today's Tiingo
read. Each ticker is classified by Tiingo's own exchange code and keyed by Tiingo's permanent id.

Read only, prices only, obs_date 2026-01-01..2026-11-25 only:
- griddb ``raw_series`` (source_catalog id 524 = 'TIINGO'), series ``YF:<T>:close``, in a READ
  ONLY transaction with a statement timeout;
- Tiingo ``/tiingo/fundamentals/meta`` (company list: permanent id, ticker, active, ADR flag),
  ``/tiingo/daily/<T>`` (exchange code) and ``/tiingo/daily/<T>/prices`` (no write anywhere).

Sample: sha256(ticker) hex starts with '0' or '1' (the same fixed rule as g15_tiingo_refetch.py),
plus every non-FX ticker named in the repull-changed chunks. FX pairs (``=`` in the symbol) are not
served by the daily endpoint and are classified ``fx`` without a fetch.

Per stored key it compares both the first stored value (earliest pull) and the latest stored value
with today's ``close``, grouped by pull class (same_evening / after_deadline / before_close, as in
g15_tiingo_same_evening.sql) and by exchange group.

Environment: DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD (or PG_PASSWORD), TIINGO_API_KEY.
It never prints or writes the key, the DB URL or a host name.
Usage: g15_tiingo_refetch_stored.py <repull_changed.jsonl> <out.json>
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import psycopg2
import requests

WINDOW = (date(2026, 1, 1), date(2026, 11, 25))
HOLIDAYS = {date(2026, 1, 1), date(2026, 1, 19), date(2026, 2, 16), date(2026, 4, 3),
            date(2026, 5, 25), date(2026, 6, 19), date(2026, 7, 3), date(2026, 9, 7)}
NY = ZoneInfo("America/New_York")
SAMPLE_PREFIXES = ("0", "1")
MIN_INTERVAL_S = 0.5
TOL = (1e-9, 1e-4, 1e-2)
EXCHANGE_LISTED = {"NYSE", "NASDAQ", "NYSE ARCA", "NYSE MKT", "NYSE AMERICAN", "AMEX", "BATS", "CBOE",
                   "IEX", "NYSE NAT"}

TICKERS_SQL = """
SELECT DISTINCT split_part(r.series_id, ':', 2)
FROM raw_series r
WHERE r.source_id = 524
  AND r.obs_date BETWEEN %(lo)s AND %(hi)s
  AND r.series_id LIKE 'YF:%%' AND r.series_id ~ '^YF:[^:]+:close$'
  AND r.pull_status = 'SUCCESS'
"""

ROWS_SQL = """
SELECT r.series_id, r.obs_date, r.pull_timestamp, r.value, r.id
FROM raw_series r
WHERE r.source_id = 524
  AND r.series_id = ANY(%(sids)s)
  AND r.obs_date BETWEEN %(lo)s AND %(hi)s
  AND r.pull_status = 'SUCCESS'
"""


def sessions() -> list[date]:
    d, out = WINDOW[0], []
    while d <= WINDOW[1]:
        if d.isoweekday() < 6 and d not in HOLIDAYS:
            out.append(d)
        d += timedelta(days=1)
    return out


def sampled(ticker: str) -> bool:
    return hashlib.sha256(ticker.encode("utf-8")).hexdigest().startswith(SAMPLE_PREFIXES)


def pull_class(first_ts: datetime, day: date) -> str:
    o_ts = datetime.combine(day, datetime.min.time().replace(hour=16), NY)
    d_ts = datetime.combine(day, datetime.min.time().replace(hour=20), NY)
    if first_ts < o_ts:
        return "before_close"
    return "same_evening" if first_ts <= d_ts else "after_deadline"


def exchange_group(code: str | None) -> str:
    if not code:
        return "unknown"
    c = code.strip().upper()
    if c in EXCHANGE_LISTED:
        return "exchange_listed"
    if "OTC" in c or "PINK" in c or "GREY" in c:
        return "otc"
    return f"other:{c}"


def rel(a: float, b: float) -> float:
    return abs(a / b - 1.0) if b else math.inf


def counter() -> dict[str, int]:
    return {"n": 0, "first_exact": 0, "latest_exact": 0,
            **{f"first_gt_{t:g}": 0 for t in TOL}, **{f"latest_gt_{t:g}": 0 for t in TOL}}


class Tiingo:
    def __init__(self) -> None:
        self.headers = {"Content-Type": "application/json",
                        "Authorization": f"Token {os.environ['TIINGO_API_KEY']}"}
        self.last = 0.0
        self.errors: dict[str, int] = {}

    def get(self, path: str, params: dict | None = None) -> object | None:
        wait = MIN_INTERVAL_S - (time.monotonic() - self.last)
        if wait > 0:
            time.sleep(wait)
        self.last = time.monotonic()
        for attempt in range(3):
            try:
                resp = requests.get(f"https://api.tiingo.com{path}", headers=self.headers,
                                    params=params or {}, timeout=60)
            except requests.RequestException as exc:
                key = exc.__class__.__name__
                if attempt == 2:
                    self.errors[key] = self.errors.get(key, 0) + 1
                    return None
                time.sleep(5)
                continue
            if resp.status_code == 200:
                return resp.json()
            if resp.status_code == 429 and attempt < 2:
                time.sleep(30)
                continue
            key = str(resp.status_code)
            self.errors[key] = self.errors.get(key, 0) + 1
            return None
        return None


def main(repull_path: str, out_path: str) -> int:
    started = datetime.now(timezone.utc)
    changed_keys = [k for line in open(repull_path, encoding="utf-8") if line.strip()
                    for k in json.loads(line)["keys"]]
    changed_tickers = sorted({k["series_id"].split(":")[1] for k in changed_keys})

    pw = os.environ.get("DB_PASSWORD") or os.environ.get("PG_PASSWORD")
    conn = psycopg2.connect(host=os.environ["DB_HOST"], port=os.environ.get("DB_PORT", "5432"),
                            dbname=os.environ["DB_NAME"], user=os.environ["DB_USER"], password=pw,
                            options="-c default_transaction_read_only=on -c statement_timeout=600s")
    conn.set_session(readonly=True, autocommit=False)
    cur = conn.cursor()
    cur.execute(TICKERS_SQL, {"lo": WINDOW[0], "hi": WINDOW[1]})
    universe = sorted(r[0] for r in cur.fetchall())
    sample = sorted({t for t in universe if sampled(t)} | set(changed_tickers))
    cur.execute(ROWS_SQL, {"sids": [f"YF:{t}:close" for t in sample], "lo": WINDOW[0], "hi": WINDOW[1]})
    stored: dict[tuple[str, date], list[tuple]] = {}
    for sid, od, ts, val, rid in cur.fetchall():
        stored.setdefault((sid.split(":")[1], od), []).append((ts, float(val), rid))
    conn.rollback()
    conn.close()

    api = Tiingo()
    meta = api.get("/tiingo/fundamentals/meta") or []
    meta_sha = hashlib.sha256(json.dumps(meta, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    by_ticker: dict[str, list[dict]] = {}
    for m in meta if isinstance(meta, list) else []:
        t = (m.get("ticker") or "").upper()
        if t:
            by_ticker.setdefault(t, []).append(m)

    sess = sessions()
    groups: dict[str, dict[str, dict[str, int]]] = {}
    diffs: list[dict] = []
    tickers_out: dict[str, dict] = {}
    no_fresh_row = 0
    for t in sample:
        info: dict = {"in_fixed_sample": sampled(t), "named_by_repull_changed": t in changed_tickers}
        if "=" in t:
            info.update(group="fx", fetched=False)
            tickers_out[t] = info
            continue
        comps = by_ticker.get(t.upper(), [])
        active = [c for c in comps if c.get("isActive")]
        info["perma_tickers"] = sorted(c.get("permaTicker") for c in comps if c.get("permaTicker"))
        info["perma_ticker_active"] = active[0].get("permaTicker") if len(active) == 1 else None
        info["is_adr"] = active[0].get("isADR") if len(active) == 1 else None
        dmeta = api.get(f"/tiingo/daily/{t}")
        info["exchange_code"] = dmeta.get("exchangeCode") if isinstance(dmeta, dict) else None
        group = exchange_group(info["exchange_code"])
        info["group"] = group
        data = api.get(f"/tiingo/daily/{t}/prices",
                       {"startDate": str(WINDOW[0]), "endDate": str(WINDOW[1]), "format": "json"})
        info["fetched"] = isinstance(data, list) and bool(data)
        if not info["fetched"]:
            tickers_out[t] = info
            continue
        fresh = {}
        for row in data:
            d = date.fromisoformat(row["date"][:10])
            if WINDOW[0] <= d <= WINDOW[1] and row.get("close") is not None:
                fresh[d] = float(row["close"])
        canon = json.dumps([[str(d), fresh[d]] for d in sorted(fresh)], separators=(",", ":"))
        info["payload_sha256"] = hashlib.sha256(canon.encode()).hexdigest()
        tickers_out[t] = info
        for d in sess:
            rows = stored.get((t, d))
            if not rows:
                continue
            rows = sorted(rows, key=lambda r: (r[0], r[2]))
            if d not in fresh:
                no_fresh_row += 1
                continue
            klass = pull_class(rows[0][0], d)
            c = groups.setdefault(group, {}).setdefault(klass, counter())
            first, latest, today = rows[0][1], rows[-1][1], fresh[d]
            xf, xl = rel(today, first), rel(today, latest)
            c["n"] += 1
            c["first_exact"] += xf == 0.0
            c["latest_exact"] += xl == 0.0
            for tol in TOL:
                c[f"first_gt_{tol:g}"] += xf > tol
                c[f"latest_gt_{tol:g}"] += xl > tol
            if xf > 1e-9 or xl > 1e-9:
                diffs.append({"ticker": t, "group": group, "exchange_code": info["exchange_code"],
                              "perma_ticker": info["perma_ticker_active"], "obs_date": str(d), "class": klass,
                              "n_rows": len(rows), "first_stored": first, "first_ts": rows[0][0].isoformat(),
                              "latest_stored": latest, "latest_ts": rows[-1][0].isoformat(),
                              "tiingo_today": today, "rel_first": xf, "rel_latest": xl})

    diffs.sort(key=lambda r: (r["group"], r["ticker"], r["obs_date"]))
    result = {
        "receipt": "g15_tiingo_refetch_stored",
        "script_sha256": hashlib.sha256(open(__file__, "rb").read()).hexdigest(),
        "repull_changed_sha256": hashlib.sha256(open(repull_path, "rb").read()).hexdigest(),
        "started_at": started.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "finished_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "window": {"obs_date_from": str(WINDOW[0]), "obs_date_to": str(WINDOW[1]), "sessions": len(sess)},
        "sample_rule": "sha256(ticker) hex starts with '0' or '1', plus tickers named by g15_tiingo_repull_changed",
        "universe_tickers": len(universe),
        "tickers": len(sample),
        "tiingo_company_list_sha256": meta_sha,
        "tiingo_company_list_rows": len(meta) if isinstance(meta, list) else None,
        "http_errors": api.errors,
        "stored_keys_without_fresh_row": no_fresh_row,
        "by_group_and_class": groups,
        "differences_gt_1e-9": diffs,
        "tickers_detail": tickers_out,
    }
    with open(out_path, "x", encoding="utf-8") as fh:
        json.dump(result, fh, indent=1, sort_keys=True)
        fh.write("\n")
    print(json.dumps({"tickers": len(sample), "errors": api.errors, "groups": groups, "diffs": len(diffs)}))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
