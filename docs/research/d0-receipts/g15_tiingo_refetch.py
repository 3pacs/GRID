#!/usr/bin/env python3
"""G15 retained evidence: GRID's same-evening Tiingo closes against a fresh Tiingo read today.

Contract d0-contract-v0 §5.1 and §9 G15. Read only, prices only.

Why this exists: ``ingestion/tiingo_pull.py`` writes a ``(series_id, source_id, obs_date)``
only when no SUCCESS row exists (first write wins), so the store keeps the first value and a
later upstream correction never reaches it. "Latest stored value" therefore cannot show a
Tiingo revision. This script reads the same dates from Tiingo again, today, and compares.

What it reads:
- griddb ``raw_series`` (source_catalog.name = 'TIINGO'), series ``YF:<T>:close`` and
  ``YF:<T>:adj_close``, obs_date 2026-01-01..2026-11-25 only, in a READ ONLY transaction
  with a statement timeout;
- Tiingo ``/tiingo/daily/<T>/prices`` for the same window (no write anywhere).

Sample: every ticker with a Tiingo close row in the window whose sha256(ticker) hex digest
starts with '0' or '1' (a fixed 1/8 sample chosen before any value was read).

Per ticker and session it records:
- close level: GRID's value held at D (latest SUCCESS row pulled at or before obs_date 20:00
  America/New_York, first pulled after the 16:00 close) against today's Tiingo ``close``;
- ratio invariance: for consecutive sessions where both closes were held same-evening, the
  stored as-traded ratio close_s / close_{s-1} against today's ``adjClose`` ratio. On a session
  with no dividend or split (today's ``divCash`` == 0 and ``splitFactor`` == 1) they should be
  equal: later corporate actions scale both adjusted closes by one factor. On an action session
  the adjusted ratio differs by the action and the model ratio is checked.

It never prints or writes the API key, the DB URL or a host name. Environment: DB_HOST,
DB_PORT, DB_NAME, DB_USER, DB_PASSWORD (or PG_PASSWORD), TIINGO_API_KEY.
Usage: g15_tiingo_refetch.py <out.json>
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
TOL = (1e-12, 1e-9, 1e-6, 1e-4, 1e-2)

TICKERS_SQL = """
SELECT DISTINCT split_part(r.series_id, ':', 2)
FROM raw_series r JOIN source_catalog s ON s.id = r.source_id AND s.name = 'TIINGO'
WHERE r.obs_date BETWEEN %(lo)s AND %(hi)s
  AND r.series_id LIKE 'YF:%%:close' AND r.series_id ~ '^YF:[^:]+:close$'
  AND r.pull_status = 'SUCCESS'
"""

ROWS_SQL = """
SELECT r.series_id, r.obs_date, r.pull_timestamp, r.value, r.id
FROM raw_series r JOIN source_catalog s ON s.id = r.source_id AND s.name = 'TIINGO'
WHERE r.series_id = ANY(%(sids)s)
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


def held_at_deadline(rows: list[tuple], day: date) -> tuple[float | None, str]:
    """GRID's value at D for one key, and its class (same_evening / before_close / after_deadline)."""
    o_ts = datetime.combine(day, datetime.min.time().replace(hour=16), NY)
    d_ts = datetime.combine(day, datetime.min.time().replace(hour=20), NY)
    rows = sorted(rows, key=lambda r: (r[0], r[2]))  # pull_timestamp, id
    first_ts = rows[0][0]
    if first_ts < o_ts:
        klass = "before_close"
    elif first_ts <= d_ts:
        klass = "same_evening"
    else:
        klass = "after_deadline"
    at_d = [r for r in rows if r[0] <= d_ts]
    return (at_d[-1][1] if at_d else None), klass


def rel(a: float, b: float) -> float:
    return abs(a / b - 1.0) if b else math.inf


def bucket(counter: dict[str, int], x: float) -> None:
    if x == 0.0:
        counter["exact"] += 1
    for t in TOL:
        if x > t:
            counter[f"gt_{t:g}"] += 1


def new_counter() -> dict[str, int]:
    return {"n": 0, "exact": 0, **{f"gt_{t:g}": 0 for t in TOL}}


def main(out_path: str) -> int:
    started = datetime.now(timezone.utc)
    pw = os.environ.get("DB_PASSWORD") or os.environ.get("PG_PASSWORD")
    conn = psycopg2.connect(host=os.environ["DB_HOST"], port=os.environ.get("DB_PORT", "5432"),
                            dbname=os.environ["DB_NAME"], user=os.environ["DB_USER"], password=pw,
                            options="-c default_transaction_read_only=on -c statement_timeout=600s")
    conn.set_session(readonly=True, autocommit=False)
    cur = conn.cursor()
    cur.execute(TICKERS_SQL, {"lo": WINDOW[0], "hi": WINDOW[1]})
    universe = sorted(r[0] for r in cur.fetchall())
    sample = [t for t in universe if sampled(t)]
    sids = [f"YF:{t}:{b}" for t in sample for b in ("close", "adj_close")]
    cur.execute(ROWS_SQL, {"sids": sids, "lo": WINDOW[0], "hi": WINDOW[1]})
    stored: dict[tuple[str, str, date], list[tuple]] = {}
    for sid, od, ts, val, rid in cur.fetchall():
        _, t, b = sid.split(":")
        stored.setdefault((t, b, od), []).append((ts, float(val), rid))
    conn.rollback()
    conn.close()

    sess = sessions()
    headers = {"Content-Type": "application/json",
               "Authorization": f"Token {os.environ['TIINGO_API_KEY']}"}
    level = new_counter()
    ratio_plain = new_counter()
    ratio_action_model = new_counter()
    level_revisions: list[dict] = []
    ratio_mismatch: list[dict] = []
    action_rows: list[dict] = []
    fetch = {"ok": 0, "http_error": {}, "empty": 0}
    missing_fresh = 0
    classes = {"same_evening": 0, "before_close": 0, "after_deadline": 0, "no_row": 0}
    payload_hashes: dict[str, str] = {}
    last = 0.0
    for t in sample:
        wait = MIN_INTERVAL_S - (time.monotonic() - last)
        if wait > 0:
            time.sleep(wait)
        last = time.monotonic()
        try:
            resp = requests.get(f"https://api.tiingo.com/tiingo/daily/{t}/prices", headers=headers,
                                params={"startDate": str(WINDOW[0]), "endDate": str(WINDOW[1]),
                                        "format": "json"}, timeout=30)
        except requests.RequestException as exc:
            fetch["http_error"][exc.__class__.__name__] = fetch["http_error"].get(exc.__class__.__name__, 0) + 1
            continue
        if resp.status_code != 200:
            k = str(resp.status_code)
            fetch["http_error"][k] = fetch["http_error"].get(k, 0) + 1
            continue
        data = resp.json()
        if not data:
            fetch["empty"] += 1
            continue
        fetch["ok"] += 1
        fresh = {}
        for row in data:
            d = date.fromisoformat(row["date"][:10])
            if WINDOW[0] <= d <= WINDOW[1]:
                fresh[d] = row
        canon = json.dumps([[str(d), fresh[d].get("close"), fresh[d].get("adjClose"),
                             fresh[d].get("divCash"), fresh[d].get("splitFactor")] for d in sorted(fresh)],
                           separators=(",", ":"))
        payload_hashes[t] = hashlib.sha256(canon.encode()).hexdigest()

        held: dict[date, float] = {}
        for d in sess:
            rows = stored.get((t, "close", d))
            if not rows:
                classes["no_row"] += 1
                continue
            v, klass = held_at_deadline(rows, d)
            classes[klass] += 1
            if klass != "same_evening" or v is None:
                continue
            held[d] = v
            f = fresh.get(d)
            if f is None or f.get("close") is None:
                missing_fresh += 1
                continue
            x = rel(float(f["close"]), v)
            level["n"] += 1
            bucket(level, x)
            if x > 0:
                level_revisions.append({"ticker": t, "obs_date": str(d), "held_at_d": v,
                                        "tiingo_today": float(f["close"]), "rel": x})
        for prev, cur_d in zip(sess, sess[1:]):
            if prev not in held or cur_d not in held:
                continue
            fp, fc = fresh.get(prev), fresh.get(cur_d)
            if not fp or not fc or not fp.get("adjClose") or not fc.get("adjClose"):
                continue
            raw_ratio = held[cur_d] / held[prev]
            adj_ratio = float(fc["adjClose"]) / float(fp["adjClose"])
            div = float(fc.get("divCash") or 0.0)
            split = float(fc.get("splitFactor") or 1.0)
            if div == 0.0 and split == 1.0:
                x = rel(adj_ratio, raw_ratio)
                ratio_plain["n"] += 1
                bucket(ratio_plain, x)
                if x > 1e-6:
                    ratio_mismatch.append({"ticker": t, "obs_date": str(cur_d), "raw_ratio_held": raw_ratio,
                                           "adj_ratio_today": adj_ratio, "rel": x})
            else:
                model = (held[cur_d] * split) / (held[prev] - div) if held[prev] - div else math.inf
                # Tiingo/CRSP style: adj ratio = C_s * split / (C_{s-1} - div) when C_{s-1} is the
                # same-basis prior close; checked, not assumed.
                x = rel(adj_ratio, model)
                ratio_action_model["n"] += 1
                bucket(ratio_action_model, x)
                action_rows.append({"ticker": t, "obs_date": str(cur_d), "divCash": div, "splitFactor": split,
                                    "raw_ratio_held": raw_ratio, "adj_ratio_today": adj_ratio,
                                    "model_ratio": model, "rel_adj_vs_model": x})

    level_revisions.sort(key=lambda r: (-r["rel"], r["ticker"], r["obs_date"]))
    ratio_mismatch.sort(key=lambda r: (-r["rel"], r["ticker"], r["obs_date"]))
    action_rows.sort(key=lambda r: (r["ticker"], r["obs_date"]))
    result = {
        "receipt": "g15_tiingo_refetch",
        "script_sha256": hashlib.sha256(open(__file__, "rb").read()).hexdigest(),
        "started_at": started.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "finished_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "window": {"obs_date_from": str(WINDOW[0]), "obs_date_to": str(WINDOW[1]), "sessions": len(sess)},
        "deadline_rule": "D = obs_date 20:00 America/New_York; same_evening = first pull after 16:00 and at or before D",
        "sample_rule": "sha256(ticker) hex starts with '0' or '1'",
        "universe_tickers": len(universe),
        "sample_tickers": len(sample),
        "fetch": fetch,
        "stored_close_key_classes_in_sample": classes,
        "same_evening_without_fresh_row": missing_fresh,
        "close_level_held_at_d_vs_tiingo_today": level,
        "ratio_no_action_raw_held_vs_adj_today": ratio_plain,
        "ratio_action_adj_today_vs_model": ratio_action_model,
        "close_level_revisions": level_revisions,
        "ratio_mismatches_gt_1e-6": ratio_mismatch,
        "action_sessions": action_rows,
        "tiingo_payload_sha256": hashlib.sha256(
            json.dumps(payload_hashes, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
        "tiingo_payload_sha256_by_ticker": payload_hashes,
    }
    with open(out_path, "x", encoding="utf-8") as fh:
        json.dump(result, fh, indent=1, sort_keys=True)
        fh.write("\n")
    print(json.dumps({k: result[k] for k in ("sample_tickers", "fetch", "close_level_held_at_d_vs_tiingo_today",
                                             "ratio_no_action_raw_held_vs_adj_today",
                                             "ratio_action_adj_today_vs_model")}))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
