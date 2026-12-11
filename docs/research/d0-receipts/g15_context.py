"""G15 retained evidence (contract d0-contract-v0 §5.1, §9 G15; issue #1129): receipt g15_context.

READ ONLY. Context for the review of #1645 (findings 3 and 4), from three sources:

* the named generation (g-55610e7331c3126c), 2026 rows only: for each dividend ex-date in
  g15_vintage_ratio_check.result.json's "worst" list whose relative difference exceeds 1e-2, the row and the
  row before it (close, adjClose, divCash, splitFactor) and the dividend as a share of the previous close; files
  are checked against the generation's manifest first, and no line dated before 2026 is parsed;
* the store's companies.csv rows for SUPN, KPTI, DYNR, FNMA, FMCC and CSBB (Tiingo's company list fields);
* Tiingo's ticker metadata endpoint (/tiingo/daily/<ticker>) for those tickers today: exchangeCode, startDate,
  endDate. That is the current listing venue, not a point-in-time one.

Usage: TIINGO_API_KEY=... python -I g15_context.py <store-dir> <generation> <ratio-result.json>
Prints one JSON object; the key is never printed.
"""
import csv
import datetime as dt
import hashlib
import json
import os
import sys
import urllib.request
from pathlib import Path

store, gen, ratio_path = Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3])
TICKERS = ("SUPN", "KPTI", "DYNR", "FNMA", "FMCC", "CSBB")
if (store / "panel" / "CURRENT").read_text().strip() != gen:
    raise SystemExit("CURRENT does not name the expected generation")
gdir = store / "panel" / gen
mbytes = (gdir / "panel-manifest.json").read_bytes()
files = json.loads(mbytes)["files"]
out = {"receipt": "g15_context", "asked_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
       "generation": gen, "panel_manifest_sha256": hashlib.sha256(mbytes).hexdigest(),
       "ratio_result_sha256": hashlib.sha256(ratio_path.read_bytes()).hexdigest(),
       "dividend_days_beyond_1e-2": [], "companies": [], "tiingo_ticker_meta": {}}
worst = json.loads(ratio_path.read_text())["worst"]
for w in worst:
    if w["kind"] != "dividend_at_s" or w["rel"] <= 1e-2:
        continue
    rel = f"prices/{w['perma']}.csv"
    data = (gdir / rel).read_bytes()
    if hashlib.sha256(data).hexdigest() != files[rel]["sha256"]:
        raise SystemExit(f"{rel} does not match the manifest")
    rows = [ln.split(",") for ln in data.decode().split("\n")[1:] if ln[:10] >= "2026-01-01"]
    idx = [i for i, r in enumerate(rows) if r[0][:10] == w["date"]][0]
    prev, cur = rows[idx - 1], rows[idx]
    pick = lambda r: {"date": r[0], "close": float(r[1]), "adjClose": float(r[6]), "divCash": float(r[11]),
                      "splitFactor": float(r[12])}
    out["dividend_days_beyond_1e-2"].append({"perma": w["perma"], "rel": w["rel"], "prev": pick(prev),
                                             "row": pick(cur),
                                             "dividend_over_prev_close": float(cur[11]) / float(prev[1])})
with open(store / "companies.csv", newline="") as fh:
    for row in csv.DictReader(fh):
        if row["ticker"] in TICKERS:
            out["companies"].append(row)
for t in TICKERS + ("US000000058141",):
    req = urllib.request.Request(f"https://api.tiingo.com/tiingo/daily/{t}",
                                 headers={"Content-Type": "application/json",
                                          "Authorization": f"Token {os.environ['TIINGO_API_KEY']}"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            m = json.loads(r.read())
        out["tiingo_ticker_meta"][t] = {k: m.get(k) for k in ("ticker", "name", "exchangeCode", "startDate", "endDate")}
    except Exception as e:  # noqa: BLE001 - record, never retry
        out["tiingo_ticker_meta"][t] = {"error": type(e).__name__, "detail": str(e)[:200]}
print(json.dumps(out, indent=1))
