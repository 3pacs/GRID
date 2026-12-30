"""S&P 500 members' GICS sectors as Wikipedia listed them, one page revision a month (GRID#1210).

Usage:
    python -m ingestion.sp500_sector_history fetch --out DIR --first 2010-01 --last 2026-11
    python -m ingestion.sp500_sector_history extract --out DIR

GRID had only today's sector labels. The page "List of S&P 500 companies" gives a GICS sector per member, and
Wikipedia keeps every past version with its time. ``fetch`` asks for the version that stood at the start of each
month (00:00 UTC) and keeps its rendered HTML as served, with its sha256; ``extract`` reads the kept files and writes
``sectors.jsonl``: ``{"day", "symbol", "sector", "revision"}``. ``day`` is the month's first day, on which that version
was the public one, so a label is never dated earlier than it could be read. A resume skips a month already kept.

What this is: a hand-edited page. It can be late or wrong for a while, a company's sector is one label a month, and
GICS is S&P's and MSCI's classification. So the files stay out of the repository, and a version is refused whole when
its table is not found, its row count is outside ``ROWS``, or more than ``MAX_UNKNOWN`` labels are not GICS sectors;
``fetch`` then tries the versions before it, up to ``TRIES``. A month with none is listed as missing, never filled in.
Text of the page: CC BY-SA 4.0, https://en.wikipedia.org/wiki/List_of_S%26P_500_companies .
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from html.parser import HTMLParser
from pathlib import Path

API = "https://en.wikipedia.org/w/api.php"
PAGE = "List of S&P 500 companies"
USER_AGENT = "sp500-sector-history/1.0 (python-urllib; monthly page versions)"
ROWS = (470, 520)
MAX_UNKNOWN = 5
TRIES = 6
INTERVAL_S = 1.0
SECTORS = ("Communication Services", "Consumer Discretionary", "Consumer Staples", "Energy", "Financials", "Health Care",
           "Industrials", "Information Technology", "Materials", "Real Estate", "Telecommunication Services", "Utilities")
#: Spellings the page has used for the same sector.
SPELLINGS = {"telecommunications services": "Telecommunication Services", "telecommunications": "Telecommunication Services",
             "telecommunication service": "Telecommunication Services", "healthcare": "Health Care",
             "financial": "Financials", "industrial": "Industrials", "utility": "Utilities", "material": "Materials",
             "consumer discretionary products": "Consumer Discretionary", "communications services": "Communication Services",
             **{s.lower(): s for s in SECTORS}}


class SectorHistoryError(ValueError):
    """A page version this module cannot read whole."""


class _Tables(HTMLParser):
    """Every table of a page as rows of cell texts. Footnote marks and hidden sort keys are left out."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.tables: list[list[list[str]]] = []
        self._open: list[list[list[str]]] = []
        self._cell: list[str] | None = None
        self._skip = 0

    def handle_starttag(self, tag: str, attrs: list) -> None:
        if self._skip:
            self._skip += tag in ("sup", "style", "script", "span")
        elif tag in ("sup", "style", "script") or (tag == "span" and "display:none" in (dict(attrs).get("style") or "").replace(" ", "")):
            self._skip = 1
        elif tag == "table":
            self._open.append([])
        elif tag == "tr" and self._open:
            self._open[-1].append([])
        elif tag in ("td", "th") and self._open and self._open[-1]:
            self._open[-1][-1].append("")
            self._cell = self._open[-1][-1]

    def handle_endtag(self, tag: str) -> None:
        if self._skip:
            self._skip -= tag in ("sup", "style", "script", "span")
        elif tag == "table" and self._open:
            self.tables.append(self._open.pop())
            self._cell = None
        elif tag in ("td", "th"):
            self._cell = None

    def handle_data(self, data: str) -> None:
        if self._cell is not None and not self._skip:
            self._cell[-1] += data


def member_sectors(html: str) -> tuple[dict[str, str], list[str]]:
    """``{symbol: GICS sector}`` from one page version, and the rows left out (``symbol: label``)."""
    parser = _Tables()
    parser.feed(html)
    for table in parser.tables:
        rows = [[re.sub(r"\s+", " ", c).strip() for c in r] for r in table if r]
        if not rows:
            continue
        head = [c.lower() for c in rows[0]]
        symbol = next((i for i, c in enumerate(head) if c in ("symbol", "ticker", "ticker symbol")), None)
        sector = next((i for i, c in enumerate(head) if "sector" in c and "sub" not in c), None)
        if symbol is None or sector is None:
            continue
        out, left = {}, []
        for r in rows[1:]:
            if len(r) <= max(symbol, sector) or not r[symbol]:
                left.append("short row")
                continue
            name = SPELLINGS.get(r[sector].lower())
            ticker = r[symbol].upper().replace(" ", "")
            if name is None:
                left.append(f"{ticker}: {r[sector]}")
            elif out.setdefault(ticker, name) != name:
                raise SectorHistoryError(f"{ticker} is listed with two sectors")
        if not ROWS[0] <= len(out) <= ROWS[1]:
            raise SectorHistoryError(f"{len(out)} members with a sector")
        if len(left) > MAX_UNKNOWN:
            raise SectorHistoryError(f"{len(left)} rows without a GICS sector: {left[:3]}")
        return out, left
    raise SectorHistoryError("no table with a symbol and a sector")


def months(first: str, last: str) -> list[str]:
    """The first day of every month from ``first`` to ``last`` (``YYYY-MM``)."""
    (y, m), (y1, m1) = (tuple(int(x) for x in v.split("-")) for v in (first, last))
    if not (1 <= m <= 12 and 1 <= m1 <= 12 and (y, m) <= (y1, m1)):
        raise SectorHistoryError(f"not a range of months: {first} to {last}")
    return [f"{k // 12:04d}-{k % 12 + 1:02d}-01" for k in range(y * 12 + m - 1, y1 * 12 + m1)]


def http_get(params: dict, *, sleep: Callable[[float], None] = time.sleep, tries: int = 4) -> dict:
    """One API answer. Waits between requests, and backs off when the server is busy."""
    url = f"{API}?{urllib.parse.urlencode({**params, 'format': 'json', 'formatversion': 2, 'maxlag': 5})}"
    for n in range(tries):
        sleep(INTERVAL_S * 4 ** n)
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": USER_AGENT}), timeout=60) as r:  # nosec B310
                doc = json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code not in (429, 500, 502, 503, 504):
                raise
            continue
        except (TimeoutError, urllib.error.URLError):
            continue
        if "error" not in doc:
            return doc
        if doc["error"].get("code") not in ("maxlag", "ratelimited"):
            raise SectorHistoryError(f"the API refused: {doc['error'].get('code')}")
    raise SectorHistoryError("the API did not answer")


def _write(path: Path, data: bytes) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def fetch(out: Path, days: list[str], get: Callable[[dict], dict] = http_get) -> dict:
    """Keep each month's page version under ``out/raw``. Returns how many are kept and which months have none."""
    raw = Path(out) / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    missing = {}
    for day in days:
        meta = raw / f"{day}.json"
        if meta.exists():
            continue
        doc = get({"action": "query", "prop": "revisions", "titles": PAGE, "rvprop": "ids|timestamp", "rvlimit": TRIES,
                   "rvstart": f"{day}T00:00:00Z", "rvdir": "older"})
        why = "no version"
        for rev in doc["query"]["pages"][0].get("revisions", []):
            if rev["timestamp"] > f"{day}T00:00:00Z":
                raise SectorHistoryError(f"{day}: the API gave a later version, {rev['timestamp']}")
            page = get({"action": "parse", "oldid": rev["revid"], "prop": "text"})
            html = page["parse"]["text"].encode()
            try:
                member_sectors(html.decode())
            except SectorHistoryError as e:
                why = str(e)
                continue
            _write(raw / f"{day}.html.gz", gzip.compress(html, mtime=0))
            _write(meta, json.dumps({"day": day, "revision": rev["revid"], "revised_at": rev["timestamp"],
                                     "sha256": hashlib.sha256(html).hexdigest()}, sort_keys=True).encode())
            break
        else:
            missing[day] = why
    return {"kept": len(list(raw.glob("*.json"))), "missing": missing}


def extract(out: Path) -> dict:
    """``sectors.jsonl`` and ``sectors-report.json`` from the kept versions, each checked against its sha256."""
    lines, versions = [], []
    for meta in sorted((Path(out) / "raw").glob("*.json")):
        m = json.loads(meta.read_text())
        html = gzip.decompress((meta.parent / f"{m['day']}.html.gz").read_bytes())
        if hashlib.sha256(html).hexdigest() != m["sha256"]:
            raise SectorHistoryError(f"{m['day']}: the kept page does not match its sha256")
        labels, left = member_sectors(html.decode())
        lines += [json.dumps({"day": m["day"], "symbol": s, "sector": labels[s], "revision": m["revision"]}, sort_keys=True)
                  for s in sorted(labels)]
        versions.append({**m, "members": len(labels), "left_out": left})
    if not lines:
        raise SectorHistoryError("no page version is kept")
    body = ("\n".join(lines) + "\n").encode()
    _write(Path(out) / "sectors.jsonl", body)
    report = {"schema": "sp500-sector-history/1", "source": f"{API} ({PAGE})", "labels": len(lines),
              "sectors_sha256": hashlib.sha256(body).hexdigest(), "versions": versions}
    _write(Path(out) / "sectors-report.json", (json.dumps(report, indent=1, sort_keys=True) + "\n").encode())
    return {"months": len(versions), "labels": len(lines), "sectors_sha256": report["sectors_sha256"]}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    ap.add_argument("stage", choices=("fetch", "extract"))
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--first", default="2010-01")
    ap.add_argument("--last")
    a = ap.parse_args(argv)
    try:
        if a.stage == "fetch" and not a.last:
            raise SectorHistoryError("fetch needs --last")
        got = fetch(a.out, months(a.first, a.last)) if a.stage == "fetch" else extract(a.out)
    except (SectorHistoryError, OSError) as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1
    print(json.dumps(got, indent=1, sort_keys=True))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
