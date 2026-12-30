"""G15 retained evidence (#1129), receipt g15_companies_csv: binds the company-list rows g15_context reported.

READ ONLY, no price. ``g15_context.py`` read six rows of the small-cap store's ``companies.csv`` without hashing it
(review of #1645, note 4). That file is written by ``analysis/smallcap_universe.build`` beside the generation; it is
not listed in the generation's ``panel-manifest.json`` and is not the company list whose sha256 ``fetch-state.json``
records (that is Tiingo's supported-tickers list the pull used). This receipt records the file's sha256, size and
modification time, and the file's rows for the permanent ids given, which the caller compares with the ``companies``
rows of ``g15_context.result.json`` (the ``compare`` step below).

Usage, on the store's host, then on the repository copy:
    python3 -I - <store-dir> <perma>... < g15_companies_csv.py > out.json
    python3 -I g15_companies_csv.py --compare out.json g15_context.result.json > g15_companies_csv.result.json
"""
import csv
import datetime as dt
import hashlib
import json
import os
import sys
from pathlib import Path

if sys.argv[1] == "--compare":
    got, ctx = json.load(open(sys.argv[2])), json.load(open(sys.argv[3]))

    def key(r: dict) -> str:
        return r["perma"]

    got["g15_context_rows"] = len(ctx["companies"])
    got["rows_equal_g15_context"] = sorted(got.pop("rows"), key=key) == sorted(ctx["companies"], key=key)
    print(json.dumps(got, indent=1, sort_keys=True))
    sys.exit(0)
store, permas = Path(sys.argv[1]), set(sys.argv[2:])
path = store / "companies.csv"
data = path.read_bytes()
print(json.dumps({
    "receipt": "g15_companies_csv",
    "measured_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
    "file": "companies.csv at the store root (written by smallcap_universe.build beside the generation; not in panel-manifest.json)",
    "sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data),
    "modified_utc": dt.datetime.fromtimestamp(os.stat(path).st_mtime, dt.timezone.utc).isoformat(timespec="seconds"),
    "rows": [r for r in csv.DictReader(data.decode().splitlines()) if r["perma"] in permas],
}, sort_keys=True))
