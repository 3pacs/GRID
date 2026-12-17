"""G15 retained evidence (contract d0-contract-v0 §5.1, §9 G15; issue #1129): receipt g15_supn_reread.

READ ONLY. One question from g15_vintage_vs_held: for SUPN (Supernus Pharmaceuticals, permanent id
US000000002711, last traded 2026-11-04) the named generation's close differs from the close GRID held on 37
sessions of 2026-09-10..2026-10-30. Which value does Tiingo serve today? Asks Tiingo's prices endpoint, by
permanent id and by ticker, for 2026-09-01..2026-11-19 only (no development or holdout date), and prints the
served close per date beside nothing else. No D1 event or outcome is read.

Usage: TIINGO_API_KEY=... python -I g15_supn_reread.py   (prints one JSON object; the key is never printed)
"""
import datetime as dt
import json
import os
import urllib.request

out = {"receipt": "g15_supn_reread", "asked_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
       "window": ["2026-09-01", "2026-11-19"], "reads": {}}
for name in ("US000000002711", "SUPN"):
    url = (f"https://api.tiingo.com/tiingo/daily/{name}/prices?startDate=2026-09-01&endDate=2026-11-19&format=json")
    req = urllib.request.Request(url, headers={"Content-Type": "application/json",
                                               "Authorization": f"Token {os.environ['TIINGO_API_KEY']}"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            rows = json.loads(r.read())
        out["reads"][name] = {"status": 200, "rows": [{k: row.get(k) for k in ("date", "close", "adjClose", "divCash",
                                                                               "splitFactor")} for row in rows]}
    except Exception as e:  # noqa: BLE001 - record the failure, never retry
        out["reads"][name] = {"error": type(e).__name__, "detail": str(e)[:200]}
print(json.dumps(out, indent=1))
