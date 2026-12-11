"""Staged EDGAR 8-K acceptance-datetime backfill (gap G2 of the D0 research contract, section 5.5).

D1 needs, for every 8-K in the development and holdout years, the instant EDGAR accepted it. GRID has
none before 2026-02 (``earnings_events`` starts there). This job collects it for free from the SEC and
writes **hashed files outside griddb**. There is no table and no DDL here: a table is a separate decision.

Stages (each is resumable and writes only under ``--out``)::

    plan     quarterly form index (form.gz) -> every 8-K / 8-K/A accession filed in the window, and its CIK.
             A quarter whose index holds no 8-K row is rebuilt from the SEC's daily form indexes, or refused
    fetch    one submissions history per planned CIK (plus its older pages) -> raw gzip + sha256 manifest
    extract  raw -> acceptance_8k.jsonl (UTC instants) + reconciliation.json against the plan
    verify   a seeded sample of accessions re-read from the filing's own header; every mismatch is reported

Why submissions histories and not one header per filing (the contract estimated about 1 M requests):
``acceptanceDateTime`` in the submissions record is the same acceptance instant and costs one request per
company, not per filing. That claim is not trusted: ``verify`` compares a sample against the filing header and
the job reports the mismatch count instead of asserting agreement.

Honest limits, recorded in every output rather than assumed away:
- ``retrieved_at`` is the collection time (2026), not the historical publication time. These rows prove when
  EDGAR *accepted* a filing, not when GRID could have seen it. Historical use stays PROXY / DIAGNOSTIC_ONLY
  under contract section 5.1, and the manifest says so.
- A planned accession with no acceptance time is listed in ``reconciliation.json``; it is never dropped.
- Nothing here touches the network except through the injected ``fetch`` callable, which tests replace.

The SEC identity is the repo's existing one (``ingestion.edgar.resolve_sec_identity``). Default rate is half
the SEC's 10 requests per second.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import random
import re
import sys
import time
import zlib
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Iterable
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
UTC = timezone.utc
SCHEMA = "edgar-acceptance-8k/1"
FORMS = ("8-K", "8-K/A")
INDEX_URL = "https://www.sec.gov/Archives/edgar/full-index/{y}/QTR{q}/form.gz"
DAILY_LIST_URL = "https://www.sec.gov/Archives/edgar/daily-index/{y}/QTR{q}/index.json"
DAILY_FILE_URL = "https://www.sec.gov/Archives/edgar/daily-index/{y}/QTR{q}/{name}"
SUBMISSIONS_URL = "https://data.sec.gov/submissions/{name}"
HEADER_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{nodash}/{acc}.hdr.sgml"
DEFAULT_INTERVAL_S = 0.2  # 5 requests/s, half the SEC limit

Fetch = Callable[[str], bytes]


class BackfillError(Exception):
    """The job cannot continue honestly (blocked by the SEC, corrupt state, bad input)."""


class Blocked(BackfillError):
    """HTTP 403 from the SEC: stop, do not retry around it."""


# ---------------------------------------------------------------------------------------------- plumbing


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def _atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".tmp{os.getpid()}")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def _utc_iso(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


# Same value as ``ingestion.edgar.DEFAULT_SEC_IDENTITY``; copied because importing that module needs the
# heavy ``edgar`` package, which a collection box should not have to install. A test pins the two together.
_DEFAULT_IDENTITY = "GRID Intelligence ops@stepdad.finance"


def sec_identity(identity: str | None = None) -> str:
    """Explicit identity, then the SEC_USER_AGENT environment variable, then the repo default.

    A value without a deliverable-looking address is replaced by the default (the SEC returns 403 otherwise).
    """
    import re

    for cand in (identity, os.environ.get("SEC_USER_AGENT")):
        if cand and re.search(r"@[A-Za-z0-9-]+\.[A-Za-z]{2,}", cand) and "@localhost" not in cand:
            return cand.strip()
    return _DEFAULT_IDENTITY


def make_http_fetch(identity: str | None = None, *, interval_s: float = DEFAULT_INTERVAL_S, retries: int = 4,
                    sleep: Callable[[float], None] = time.sleep, clock: Callable[[], float] = time.monotonic) -> Fetch:
    """The real fetcher: declared SEC identity, a floor on the gap between requests, bounded retries."""
    import requests

    headers = {"User-Agent": sec_identity(identity), "Accept-Encoding": "gzip, deflate"}
    last = [0.0]

    def fetch(url: str) -> bytes:
        for attempt in range(retries + 1):
            wait = interval_s - (clock() - last[0])
            if wait > 0:
                sleep(wait)
            last[0] = clock()
            try:
                r = requests.get(url, headers=headers, timeout=60)
            except requests.RequestException as e:  # network error: back off and retry
                if attempt == retries:
                    raise BackfillError(f"{url}: {e}") from e
                sleep(2.0 * (attempt + 1))
                continue
            if r.status_code == 403:
                raise Blocked(f"{url}: HTTP 403 (SEC fair-access block); stopping")
            if r.status_code == 404:
                raise FileNotFoundError(url)
            if r.status_code in (429, 500, 502, 503, 504):
                if attempt == retries:
                    raise BackfillError(f"{url}: HTTP {r.status_code} after {retries} retries")
                sleep(5.0 * (attempt + 1))
                continue
            if r.status_code != 200:
                raise BackfillError(f"{url}: HTTP {r.status_code}")
            return r.content
        raise BackfillError(f"{url}: exhausted retries")  # pragma: no cover

    return fetch


# ---------------------------------------------------------------------------------------------- plan


@dataclass(frozen=True)
class Planned:
    """One accession. ``ciks`` lists every co-registrant (one filing, several CIKs, is normal)."""

    accession: str
    ciks: tuple[str, ...]  # 10 digits each, sorted
    form: str
    filed: str  # YYYY-MM-DD


def quarters(start_year: int, end_year: int) -> list[tuple[int, int]]:
    if not (1994 <= start_year <= end_year):
        raise BackfillError(f"bad window {start_year}..{end_year}")
    return [(y, q) for y in range(start_year, end_year + 1) for q in (1, 2, 3, 4)]


_ROW = re.compile(r"^(8-K|8-K/A)\s+(.*\S)\s+(\d+)\s+(\d{4}-\d{2}-\d{2}|\d{8})\s+(\S+)\s*$")
_DAILY_NAME = re.compile(r"form\.([0-9]{4})([0-9]{2})([0-9]{2})\.idx(\.gz)?")  # used with fullmatch only
MAX_DAILY_GAP_DAYS = 5  # a weekend plus three closed days; the longest real run seen in 2012 is 4
MAX_WEEKDAYS_WITHOUT_FILE = 6  # federal holidays in a quarter (at most 4) plus two unplanned closures


def _index_text(raw: bytes, what: str = "index") -> str:
    if raw[:2] != b"\x1f\x8b":
        return raw.decode("latin-1")
    try:
        return gzip.decompress(raw).decode("latin-1")
    except (EOFError, OSError, zlib.error) as e:
        raise BackfillError(f"{what}: the gzip stream is cut short or corrupt ({type(e).__name__})") from e


def count_index_rows(text: str) -> int:
    """Rows of any form under the index header. Zero means the file is a header with no data."""
    lines = text.splitlines()
    head = next((i for i, ln in enumerate(lines) if ln.startswith("Form Type")), None)
    if head is None:
        raise BackfillError("form index has no 'Form Type' header")
    return sum(1 for ln in lines[head + 1:] if ln.strip() and not ln.lstrip().startswith(("Date Filed", "---")))


def parse_form_idx(text: str) -> list[Planned]:
    """Read a quarterly or daily form index. Only 8-K and 8-K/A rows are kept.

    The quarterly index writes the filing date as YYYY-MM-DD and the daily index as YYYYMMDD; both are
    returned as YYYY-MM-DD.

    The SEC's data columns are not aligned with its header line, so a row is read from its right-hand
    tokens (file name, date, CIK), never by column offsets. A row that starts with an 8-K form but does not
    parse is an error, not a skip. 8-K12B, 8-K15D5 and every other form are different forms and are ignored.
    """
    lines = text.splitlines()
    head = next((i for i, ln in enumerate(lines) if ln.startswith("Form Type")), None)
    if head is None:
        raise BackfillError("form index has no 'Form Type' header")
    out: list[Planned] = []
    for ln in lines[head + 1:]:
        if not (ln.startswith("8-K ") or ln.startswith("8-K/A ")):
            continue
        m = _ROW.match(ln)
        if not m:
            raise BackfillError(f"unreadable 8-K index row: {ln!r}")
        form, _name, cik, filed, fname = m.groups()
        acc = fname.rsplit("/", 1)[-1]
        acc = acc[:-4] if acc.endswith(".txt") else acc
        if not (len(acc) == 20 and acc[10] == "-" and acc[13] == "-"):
            raise BackfillError(f"unreadable accession in index row: {ln!r}")
        if len(filed) == 8:
            filed = f"{filed[:4]}-{filed[4:6]}-{filed[6:]}"
        try:
            date.fromisoformat(filed)
        except ValueError as e:
            raise BackfillError(f"bad filing date in 8-K index row: {ln!r}") from e
        out.append(Planned(acc, (cik.zfill(10),), form, filed))
    return out


def _quarter_of(d: date) -> tuple[int, int]:
    return d.year, (d.month - 1) // 3 + 1


def _quarter_bounds(y: int, q: int) -> tuple[date, date]:
    start = date(y, 3 * q - 2, 1)
    nxt = date(y + 1, 1, 1) if q == 4 else date(y, 3 * q + 1, 1)
    return start, nxt - timedelta(days=1)


def read_daily_quarter(out: Path, fetch: Fetch, y: int, q: int, *, today: date) -> dict:
    """Fetch and check every daily form index of one quarter (raw bytes kept, every file hashed).

    Fails closed on anything that could hide a missing day: no listing, an unreadable one, a name that
    starts with ``form`` but is not ``form.YYYYMMDD.idx[.gz]``, a file dated outside the quarter, two files
    for one day, no file near the start or the end of the quarter, a gap of more than
    ``MAX_DAILY_GAP_DAYS`` between files, more than ``MAX_WEEKDAYS_WITHOUT_FILE`` weekdays with no file,
    a listed file that is missing or has no rows of any form, or a row filed after its own file's day.

    The listing alone cannot tell a single missing weekday from a holiday, so every weekday with no file
    is written to the result (and the manifest) to be checked against the federal calendar.
    """
    tag = f"{y}Q{q}"
    list_url = DAILY_LIST_URL.format(y=y, q=q)
    try:
        listing = fetch(list_url)
    except FileNotFoundError as e:
        raise BackfillError(f"{tag}: there is no daily index listing") from e
    try:
        listed = [str(i["name"]) for i in json.loads(listing)["directory"]["item"]]
    except (ValueError, KeyError, TypeError) as e:
        raise BackfillError(f"{tag}: unreadable daily index listing: {e}") from e
    start, end = _quarter_bounds(y, q)
    last_due = min(end, today - timedelta(days=1))  # an unfinished quarter is covered up to yesterday
    days: dict[date, str] = {}
    for name in sorted(set(listed)):
        if not name.lower().startswith("form"):
            continue
        m = _DAILY_NAME.fullmatch(name)
        if not m:
            raise BackfillError(f"{tag}: daily listing has a form index under a name this job cannot read: {name!r}")
        try:
            day = date(int(m[1]), int(m[2]), int(m[3]))
        except ValueError as e:
            raise BackfillError(f"{tag}: daily index file {name} does not name a real date") from e
        if _quarter_of(day) != (y, q):
            raise BackfillError(f"{tag}: daily index file {name} is outside the quarter")
        if day in days:
            raise BackfillError(f"{tag}: two daily index files for {day.isoformat()}")
        days[day] = name
    if not days:
        raise BackfillError(f"{tag}: the daily listing has no form file")
    ordered = sorted(days)
    edges = [start - timedelta(days=1), *ordered, last_due + timedelta(days=1)]
    for a, b in zip(edges, edges[1:]):
        if (b - a).days - 1 > MAX_DAILY_GAP_DAYS:
            raise BackfillError(f"{tag}: no daily index file between {a.isoformat()} and {b.isoformat()} "
                                f"(more than {MAX_DAILY_GAP_DAYS} days); the listing is not complete")
    no_file = [d.isoformat() for n in range((last_due - start).days + 1)
               if (d := start + timedelta(days=n)).weekday() < 5 and d not in days]
    if len(no_file) > MAX_WEEKDAYS_WITHOUT_FILE:
        raise BackfillError(f"{tag}: {len(no_file)} weekdays have no daily index file "
                            f"(more than {MAX_WEEKDAYS_WITHOUT_FILE}); the listing is not complete")
    base = out / "raw" / "index" / "daily" / tag
    _atomic_write(base / "index.json", listing)
    files, rows = [], []
    for day in ordered:
        name = days[day]
        try:
            raw = fetch(DAILY_FILE_URL.format(y=y, q=q, name=name))
        except FileNotFoundError as e:
            raise BackfillError(f"{tag}: daily index file {name} is listed but missing") from e
        _atomic_write(base / name, raw)
        text = _index_text(raw, name)
        if count_index_rows(text) == 0:
            raise BackfillError(f"{tag}: daily index file {name} has no rows")
        got = parse_form_idx(text)
        for r in got:
            if date.fromisoformat(r.filed) > day:
                raise BackfillError(f"{tag}: {name} lists {r.accession} as filed {r.filed}, after the file's own day")
        rows.extend((name, r) for r in got)
        files.append({"name": name, "sha256": sha256_bytes(raw), "bytes": len(raw), "rows": len(got)})
    return {"quarter": tag, "listing_url": list_url, "listing_sha256": sha256_bytes(listing), "files": files,
            "weekdays_without_file": no_file, "rows": rows}


def plan_quarter_from_daily(out: Path, fetch: Fetch, y: int, q: int, *, today: date | None = None,
                            first_year: int | None = None, cache: dict | None = None) -> tuple[list[Planned], dict]:
    """Rebuild one quarter's 8-K rows from the SEC's daily form indexes.

    Used only when the quarterly index holds no 8-K row. Two quarters of daily files are read
    (``read_daily_quarter``, which fails closed):

    * the quarter's own files, every row kept (a row filed in an earlier quarter and disseminated in this
      one is kept and counted; a row filed before ``first_year`` is outside the job's window, so it is
      dropped and counted);
    * the following quarter's files, for rows *filed before that quarter began*. The SEC lists a filing on
      the day it is disseminated, so a filing dated on this quarter's last days can sit in the next
      quarter's files only. If the following quarter has not started there is nothing to read yet, and the
      result says so (``tail_read: false``).

    A quarter that still has no 8-K is an error: the plan never records an empty quarter as complete.

    The SEC sometimes lists one accession in two daily files with two filing dates (a re-dissemination).
    The later file's date is planned and every such case is written to the quarter's manifest. This does not
    decide which date is right: ``extract`` accepts a record only when its own filing date equals the planned
    one, so a wrong choice leaves that accession in ``missing.jsonl`` with a problem line, never accepted.
    One accession listed under two forms is still an error.
    """
    today = today or datetime.now(UTC).date()
    cache = {} if cache is None else cache
    tag = f"{y}Q{q}"

    def quarter(yy: int, qq: int) -> dict:
        if (yy, qq) not in cache:
            cache[(yy, qq)] = read_daily_quarter(out, fetch, yy, qq, today=today)
        return cache[(yy, qq)]

    own = quarter(y, q)
    ny, nq = (y + 1, 1) if q == 4 else (y, q + 1)
    next_start = _quarter_bounds(ny, nq)[0]
    tail = quarter(ny, nq) if next_start < today else None
    sources = [(f, r) for f, r in own["rows"]]
    if tail is not None:
        sources += [(f"{tail['quarter']}/{f}", r) for f, r in tail["rows"] if date.fromisoformat(r.filed) < next_start]
    by_acc: dict[str, Planned] = {}
    listings: dict[str, list[dict]] = {}
    before_window = 0
    for fname, r in sources:
        if first_year is not None and int(r.filed[:4]) < first_year:
            before_window += 1
            continue
        prev = by_acc.get(r.accession)
        if prev is None:
            by_acc[r.accession] = r
            listings[r.accession] = [{"file": fname, "filed": r.filed}]
            continue
        if prev.form != r.form:
            raise BackfillError(f"{tag}: accession {r.accession} is listed as {prev.form} and as {r.form} in the daily indexes")
        listings[r.accession].append({"file": fname, "filed": r.filed})
        by_acc[r.accession] = Planned(r.accession, tuple(sorted(set(prev.ciks) | set(r.ciks))), r.form, r.filed)
    rows = list(by_acc.values())
    if not rows:
        raise BackfillError(f"{tag}: no 8-K row in the quarterly index or in {len(own['files'])} daily index files")
    outside = sum(1 for r in rows if _quarter_of(date.fromisoformat(r.filed)) != (y, q))
    from_tail = sum(1 for a, ls in listings.items() if all("/" in x["file"] for x in ls))
    two_dates = [{"accession": a, "planned_filed": by_acc[a].filed, "listings": ls}
                 for a, ls in sorted(listings.items()) if len({x["filed"] for x in ls}) > 1]

    def part(d: dict | None) -> dict | None:
        return None if d is None else {k: d[k] for k in ("quarter", "listing_url", "listing_sha256", "files", "weekdays_without_file")}

    detail = (json.dumps({"schema": SCHEMA, "quarter": tag, "own": part(own), "tail": part(tail),
                          "accessions_listed_with_two_dates": two_dates}, indent=1, sort_keys=True) + "\n").encode()
    _atomic_write(out / "raw" / "index" / "daily" / f"{tag}.rebuild.json", detail)
    return rows, {"listing_url": own["listing_url"], "listing_sha256": own["listing_sha256"], "files": len(own["files"]),
                  "weekdays_without_file": own["weekdays_without_file"], "manifest_sha256": sha256_bytes(detail),
                  "filed_outside_quarter": outside, "filed_before_window_dropped": before_window,
                  "tail_read": tail is not None, "tail_quarter": tail["quarter"] if tail else None,
                  "tail_files": len(tail["files"]) if tail else 0, "accessions_only_in_tail": from_tail,
                  "accessions_listed_with_two_dates": len(two_dates)}


def stage_plan(out: Path, fetch: Fetch, start_year: int, end_year: int, *, today: date | None = None) -> dict:
    """Fetch every quarterly index in the window (raw bytes kept) and write plan.jsonl.

    A quarter that has not finished (or has not started) is refused: a planned set must be final. A
    finished quarter always holds 8-K filings, so a quarterly index with none is not taken as complete:
    that quarter is rebuilt from the daily indexes (``plan_quarter_from_daily``) or the plan stops.
    """
    today = today or datetime.now(UTC).date()
    planned: dict[str, Planned] = {}
    manifest = []
    daily_cache: dict = {}  # one read of each quarter's daily files, shared by neighbouring rebuilt quarters
    for y, q in quarters(start_year, end_year):
        if date(y, 3 * q - 2, 1) > today:
            raise BackfillError(f"{y}Q{q} has not started; the window must end before today")
        url = INDEX_URL.format(y=y, q=q)
        raw = fetch(url)
        _atomic_write(out / "raw" / "index" / f"{y}Q{q}.gz", raw)
        rows = parse_form_idx(_index_text(raw, f"{y}Q{q} quarterly index"))
        entry = {"quarter": f"{y}Q{q}", "url": url, "sha256": sha256_bytes(raw), "bytes": len(raw), "source": "full-index"}
        if not rows:
            rows, daily = plan_quarter_from_daily(out, fetch, y, q, today=today, first_year=start_year, cache=daily_cache)
            entry.update({"source": "daily-index", "quarterly_rows": 0, "daily": daily})
        for r in rows:
            prev = planned.get(r.accession)
            if prev and (prev.form, prev.filed) != (r.form, r.filed):
                raise BackfillError(f"accession {r.accession} appears twice with a different form or date")
            ciks = tuple(sorted(set(prev.ciks) | set(r.ciks))) if prev else r.ciks
            planned[r.accession] = Planned(r.accession, ciks, r.form, r.filed)
        manifest.append({**entry, "rows": len(rows)})
    lines = [json.dumps({**p.__dict__, "ciks": list(p.ciks)}, sort_keys=True) for p in sorted(planned.values(), key=lambda p: p.accession)]
    body = ("\n".join(lines) + "\n").encode()
    _atomic_write(out / "plan.jsonl", body)
    summary = {"schema": SCHEMA, "window": [start_year, end_year], "planned_accessions": len(planned),
               "planned_ciks": len({c for p in planned.values() for c in p.ciks}), "plan_sha256": sha256_bytes(body),
               "quarters_from_daily_index": [m["quarter"] for m in manifest if m["source"] == "daily-index"], "quarters": manifest}
    _atomic_write(out / "plan.summary.json", (json.dumps(summary, indent=1, sort_keys=True) + "\n").encode())
    return summary


def load_plan(out: Path) -> list[Planned]:
    p = out / "plan.jsonl"
    if not p.exists():
        raise BackfillError("no plan.jsonl: run the plan stage first")
    out = []
    for ln in p.read_text().splitlines():
        if ln:
            d = json.loads(ln)
            out.append(Planned(d["accession"], tuple(d["ciks"]), d["form"], d["filed"]))
    return out


# ---------------------------------------------------------------------------------------------- fetch


def _manifest_path(out: Path) -> Path:
    return out / "raw" / "submissions.manifest.jsonl"


def _load_manifest(out: Path) -> dict[str, dict]:
    p = _manifest_path(out)
    seen: dict[str, dict] = {}
    if p.exists():
        for ln in p.read_text().splitlines():
            if ln:
                e = json.loads(ln)
                seen[e["name"]] = e
    return seen


def _store_raw(out: Path, fetch: Fetch, name: str, seen: dict[str, dict], clock: Callable[[], datetime]) -> bytes | None:
    """Fetch one submissions file unless a verified copy is already stored; append its manifest line."""
    path = out / "raw" / "submissions" / (name + ".gz")
    if name in seen and path.exists():
        data = gzip.decompress(path.read_bytes())
        if sha256_bytes(data) == seen[name]["sha256"]:
            return data
    try:
        data = fetch(SUBMISSIONS_URL.format(name=name))
    except FileNotFoundError:
        entry = {"name": name, "status": "NOT_FOUND", "retrieved_at": _utc_iso(clock())}
        with _manifest_path(out).open("a") as fh:
            fh.write(json.dumps(entry, sort_keys=True) + "\n")
        seen[name] = entry
        return None
    _atomic_write(path, gzip.compress(data, mtime=0))
    entry = {"name": name, "status": "OK", "sha256": sha256_bytes(data), "bytes": len(data), "retrieved_at": _utc_iso(clock())}
    _manifest_path(out).parent.mkdir(parents=True, exist_ok=True)
    with _manifest_path(out).open("a") as fh:
        fh.write(json.dumps(entry, sort_keys=True) + "\n")
    seen[name] = entry
    return data


def stage_fetch(out: Path, fetch: Fetch, *, limit_ciks: int | None = None, start_year: int | None = None,
                end_year: int | None = None, clock: Callable[[], datetime] = lambda: datetime.now(UTC)) -> dict:
    """One submissions history per planned CIK, plus each older page that overlaps the window."""
    plan = load_plan(out)
    ciks = sorted({c for p in plan for c in p.ciks})
    if limit_ciks is not None:
        ciks = ciks[:limit_ciks]
    lo = f"{start_year}-01-01" if start_year else "0000-00-00"
    hi = f"{end_year}-12-31" if end_year else "9999-99-99"
    seen = _load_manifest(out)
    fetched = 0
    for cik in ciks:
        top = _store_raw(out, fetch, f"CIK{cik}.json", seen, clock)
        if top is None:
            continue
        for f in json.loads(top).get("filings", {}).get("files", []) or []:
            if f.get("filingTo", "9999") >= lo and f.get("filingFrom", "0000") <= hi:
                _store_raw(out, fetch, f["name"], seen, clock)
        fetched += 1
    return {"ciks_requested": len(ciks), "ciks_stored": fetched, "files_in_manifest": len(seen)}


# ---------------------------------------------------------------------------------------------- extract


def _parse_accept(s: str) -> datetime:
    """acceptanceDateTime as the SEC serves it ('2024-01-30T16:05:23.000Z', UTC). Refuses anything else."""
    if not (isinstance(s, str) and s.endswith("Z")):
        raise ValueError(f"not a UTC instant: {s!r}")
    return datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC)


def _columnar(block: dict) -> Iterable[dict]:
    keys = ("accessionNumber", "filingDate", "form", "acceptanceDateTime", "items")
    cols = [block.get(k) for k in keys]
    if cols[0] is None:
        return
    n = len(cols[0])
    for k, c in zip(keys, cols):
        if c is None or len(c) != n:
            raise BackfillError(f"submissions block column {k!r} is missing or ragged")
    for i in range(n):
        yield dict(zip(keys, (c[i] for c in cols)))


def stage_extract(out: Path) -> dict:
    plan = {p.accession: p for p in load_plan(out)}
    seen = _load_manifest(out)
    candidates: dict[str, list[dict]] = {}  # every valid source row per accession; none is dropped
    problems: list[dict] = []
    for name, e in sorted(seen.items()):
        if e.get("status") != "OK":
            continue
        path = out / "raw" / "submissions" / (name + ".gz")
        data = gzip.decompress(path.read_bytes())
        if sha256_bytes(data) != e["sha256"]:
            raise BackfillError(f"{name}: stored bytes do not match the manifest hash")
        doc = json.loads(data)
        cik = (doc.get("cik") or name.split("-")[0].replace("CIK", "").replace(".json", "")).zfill(10)
        blocks = [doc["filings"]["recent"]] if "filings" in doc else [doc]
        for b in blocks:
            for r in _columnar(b):
                acc = r["accessionNumber"]
                if acc not in plan:
                    continue  # outside the planned window or not an 8-K
                try:
                    acc_utc = _parse_accept(r["acceptanceDateTime"])
                except (ValueError, TypeError) as ex:
                    problems.append({"accession": acc, "problem": f"acceptance unreadable: {ex}"})
                    continue
                if cik not in plan[acc].ciks:
                    problems.append({"accession": acc, "problem": f"cik {cik} not among the index's {list(plan[acc].ciks)}"})
                    continue
                if r["filingDate"] != plan[acc].filed:
                    problems.append({"accession": acc, "problem": f"filingDate {r['filingDate']} != index {plan[acc].filed}"})
                    continue
                row = {"accession": acc, "ciks": list(plan[acc].ciks), "form": r["form"], "filing_date": r["filingDate"],
                       "acceptance_utc": _utc_iso(acc_utc), "items": [i for i in (r.get("items") or "").split(",") if i],
                       "source_file": name, "source_retrieved_at": e["retrieved_at"], "source_sha256": e["sha256"]}
                candidates.setdefault(acc, []).append(row)
    keep = ("form", "filing_date", "acceptance_utc", "items")
    accepted: dict[str, dict] = {}
    conflicts: list[dict] = []
    for acc in sorted(candidates):
        srcs = candidates[acc]
        if len({tuple(json.dumps(r[k]) for k in keep) for r in srcs}) > 1:
            # sources disagree: quarantined, never emitted as accepted; every source row is kept as evidence
            conflicts.append({"accession": acc, "ciks": srcs[0]["ciks"], "sources": srcs})
        else:
            accepted[acc] = {**srcs[0], "n_sources": len(srcs)}
    conflicted = {c["accession"] for c in conflicts}
    missing = sorted(set(plan) - set(accepted) - conflicted)

    def jl(items) -> bytes:
        items = list(items)
        return ("\n".join(json.dumps(i, sort_keys=True) for i in items) + ("\n" if items else "")).encode()

    files = {"acceptance_8k.jsonl": jl(accepted[a] for a in sorted(accepted)), "conflicts.jsonl": jl(conflicts),
             "missing.jsonl": jl({"accession": a} for a in missing), "problems.jsonl": jl(problems)}
    for fname, body in files.items():
        _atomic_write(out / fname, body)
    assert len(plan) == len(accepted) + len(conflicted) + len(missing)
    rec = {"schema": SCHEMA, "planned": len(plan), "accepted": len(accepted), "conflicted": len(conflicted),
           "missing": len(missing), "problem_count": len(problems),
           "rows_sha256": sha256_bytes(files["acceptance_8k.jsonl"]),
           "detail_files": {f: {"sha256": sha256_bytes(b), "lines": b.count(b"\n")}
                            for f, b in files.items() if f != "acceptance_8k.jsonl"},
           "counts_note": "planned = accepted + conflicted + missing. problem_count counts record-level defects and is a "
                          "separate diagnostic: one accession can have a problem and still be accepted from another source. "
                          "Full lists are in the detail files; nothing is truncated.",
           "limits": ["acceptance_utc is EDGAR's acceptance instant, not GRID's historical visibility",
                      "source_retrieved_at is the 2026 collection time; historical use is PROXY / DIAGNOSTIC_ONLY (contract 5.1)",
                      "a planned accession with no acceptance time is listed in missing.jsonl, never dropped",
                      "an accession whose co-registrant sources disagree is quarantined in conflicts.jsonl with every source row, "
                      "and is excluded from acceptance_8k.jsonl until resolved against the authoritative filing header"]}
    _atomic_write(out / "reconciliation.json", (json.dumps(rec, indent=1, sort_keys=True) + "\n").encode())
    return {k: rec[k] for k in ("planned", "accepted", "conflicted", "missing", "problem_count", "rows_sha256")}


# ---------------------------------------------------------------------------------------------- verify


def parse_header_acceptance(sgml: str) -> datetime:
    """ACCEPTANCE-DATETIME in a filing header is Eastern wall time 'YYYYMMDDHHMMSS'."""
    for ln in sgml.splitlines():
        if ln.startswith("<ACCEPTANCE-DATETIME>"):
            v = ln.split(">", 1)[1].strip()
            return datetime.strptime(v[:14], "%Y%m%d%H%M%S")
    raise ValueError("no ACCEPTANCE-DATETIME in header")


def _header_matches(naive_et: datetime, api_utc: datetime) -> bool:
    # a wall time in the repeated November hour has two instants; accept either (EDGAR is closed then anyway)
    return any(naive_et.replace(tzinfo=ET, fold=f).astimezone(UTC) == api_utc for f in (0, 1))


def stage_verify(out: Path, fetch: Fetch, *, sample: int, seed: int = 20261126) -> dict:
    p, rp = out / "acceptance_8k.jsonl", out / "reconciliation.json"
    if not (p.exists() and rp.exists()):
        raise BackfillError("no acceptance_8k.jsonl / reconciliation.json: run the extract stage first")
    actual = sha256_bytes(p.read_bytes())
    if actual != json.loads(rp.read_text())["rows_sha256"]:
        raise BackfillError("acceptance_8k.jsonl does not match the hash in reconciliation.json: re-run extract")
    rows = [json.loads(ln) for ln in p.read_text().splitlines() if ln]
    pick = random.Random(seed).sample(rows, min(sample, len(rows)))
    results, bad = [], 0
    for r in sorted(pick, key=lambda r: r["accession"]):
        url = HEADER_URL.format(cik=int(r["ciks"][0]), nodash=r["accession"].replace("-", ""), acc=r["accession"])
        try:
            hdr = parse_header_acceptance(fetch(url).decode("latin-1"))
            ok = _header_matches(hdr, _parse_accept(r["acceptance_utc"]))
            res = {"accession": r["accession"], "match": ok, "header_et": hdr.isoformat(), "api_utc": r["acceptance_utc"]}
        except (FileNotFoundError, ValueError) as e:
            ok, res = False, {"accession": r["accession"], "match": False, "error": str(e)}
        bad += not ok
        results.append(res)
    rec = {"schema": SCHEMA, "seed": seed, "extracted_rows_sha256": actual, "population": len(rows), "requested_sample": sample,
           "achieved_sample": len(results), "sampled": len(results), "mismatches": bad, "results": results,
           "scope": "sampled accepted (non-conflicted) rows only; quarantined conflicts are not verified here",
           "note": "a mismatch means the submissions record is not trusted for that accession; zero mismatches is evidence, not proof"}
    _atomic_write(out / "verify.json", (json.dumps(rec, indent=1, sort_keys=True) + "\n").encode())
    return {"sampled": len(results), "mismatches": bad}


# ---------------------------------------------------------------------------------------------- CLI


def main(argv: list[str] | None = None, *, fetch: Fetch | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    ap.add_argument("stage", choices=("plan", "fetch", "extract", "verify"))
    ap.add_argument("--out", required=True, type=Path, help="output directory; must be outside the repo and griddb")
    ap.add_argument("--start-year", type=int, default=2012)
    ap.add_argument("--end-year", type=int, default=2025)
    ap.add_argument("--limit-ciks", type=int, default=None, help="pilot: only the first N planned CIKs")
    ap.add_argument("--sample", type=int, default=200, help="verify: number of accessions to re-read from headers")
    ap.add_argument("--interval", type=float, default=DEFAULT_INTERVAL_S, help="seconds between requests (>= 0.1)")
    a = ap.parse_args(argv)
    if a.interval < 0.1:
        print("refusing: the SEC limit is 10 requests/s; --interval must be at least 0.1", file=sys.stderr)
        return 2
    out = a.out.resolve()
    repo = Path(__file__).resolve().parents[1]
    if repo == out or repo in out.parents:
        print("refusing: --out is inside the repository", file=sys.stderr)
        return 2
    fetch = fetch or make_http_fetch(interval_s=a.interval)
    try:
        if a.stage == "plan":
            res = stage_plan(out, fetch, a.start_year, a.end_year)
            res = {k: v for k, v in res.items() if k != "quarters"}
        elif a.stage == "fetch":
            res = stage_fetch(out, fetch, limit_ciks=a.limit_ciks, start_year=a.start_year, end_year=a.end_year)
        elif a.stage == "extract":
            res = stage_extract(out)
        else:
            res = stage_verify(out, fetch, sample=a.sample)
    except Blocked as e:
        print(f"BLOCKED: {e}", file=sys.stderr)
        return 3
    except BackfillError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1
    print(json.dumps(res, sort_keys=True))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
