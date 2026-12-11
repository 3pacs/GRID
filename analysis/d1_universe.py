"""D1 point-in-time liquid-equity universe (gap G3, GRID#1129; contract section 5.1).

Usage:
    python -m analysis.d1_universe build --events ACCEPTANCE.jsonl --identifiers SECURITY_MASTER.jsonl \\
        --meta TIINGO_META.json --data-dir SMALLCAP_STORE --out NEW_DIR

The contract's rule: an event is in the universe when its US-listed common stock's trailing 60-session median dollar
volume is at least $20M, measured over the 60 sessions ending the session before acceptance, from Tiingo EOD
including delisted names, with identity through ``security_master`` / ``security_identifiers`` valid at the event
date and ticker reuse resolved by CIK. No future-informed liquidity or universe selection.

**Sealed build (owner decision 2026-12-11 on #1129).** This builder reads close x volume inside the D1 holdout
(2019-2025). It writes only, per event, the 60-session median dollar volume, membership and the reason for any
exclusion: never a close, a volume, a return or an outcome. It prints counts only. It is reviewed and hash-pinned
before it runs on real data.

Inputs, all files (no database, no network):

* ``--events``: the G2 rows (``acceptance_8k.jsonl``, schema ``edgar-acceptance-8k/1``): accession, filer CIKs,
  acceptance instant (UTC), form, items. The D1 events are the 8-K accessions accepted 2012-01-01 .. 2025-12-31
  (New York date) in family D1-F1 (any Item 2.02) or D1-F2 (else any of 1.01, 2.01, 1.02), one event per accession.
  An 8-K/A amends an earlier report and is not an event; such rows are skipped and counted.
* ``--identifiers``: ``security_master`` and ``security_identifiers`` rows as JSON lines, ``{"t": "sm", ...}`` and
  ``{"t": "si", ...}`` (the shape ``scripts/build_security_master_all_issuers.py`` writes and the tables hold).
* ``--meta`` and ``--data-dir``: the small-cap store (``analysis/smallcap_universe.py``): Tiingo's company list and
  the current sealed panel generation, checked whole by ``smallcap_universe.current_panel``. A price file there is
  one company on Tiingo's permanent id, cut to its traded life; only common shares of US companies that are not
  depositary receipts or blank-check shells are in it.
* The XNYS session manifest pinned in ``CALENDAR`` (actual opens and closes, early closes included).

Rules, in order, per event (``status`` names the first that fails):

1. **Session before acceptance** ``s``: the last regular session whose actual close is strictly before the
   acceptance instant A (the P-1 session of section 5.1). The window is ``s`` and the 59 sessions before it.
2. **Security** (``NO_SECURITY_MASTER``, ``NO_TICKER_AT_A``): each filer CIK of the accession is looked up in
   ``security_master``. Its tickers held at A are the ``security_identifiers`` ticker rows whose validity contains
   A's New York date. A CIK with none held at A does not resolve.
3. **Price file** (``NO_PRICE_FILE_AT_A``): candidates are the panel companies whose Tiingo ticker, folded like
   ``security_master``'s (``normalize_ticker``), is one the CIK has ever held, and whose traded life contains ``s``.
   Tiingo's list carries a company's ticker as of its last traded day, so a CIK's later ticker can name its earlier
   life.
4. **Ticker reuse, resolved by CIK** (``FILE_NOT_OWNED``, ``MULTIPLE_SHARE_CLASSES``, ``AMBIGUOUS_PRICE_FILE``): a
   candidate is this CIK's file only if this CIK is the file's one owner (``Identity.owner_of``): the entities
   whose row for the file's ticker holds it on the file's last traded day are the claimants; if any of those rows
   is primary, only primary claimants count; exactly one claimant owns the file, and none or several leave it with
   no owner. There is no grace after a row ends: ``scripts/build_security_master_all_issuers.py`` already keeps a
   silent holding open 400 days past its last filing. A company with no ticker rows at all (a foreign private
   issuer filing no Form 3/4/5, say) owns no file. Another CIK can take such a file only if that CIK's own row for
   the file's ticker holds it on the file's last day: a stale tail of up to 400 days, or a stray filing. That
   residual is measurable from the outputs and the identity export, without prices.
   **Conflict** (``CONFLICTING_PRICE_FILES``): when this CIK owns a candidate, but another candidate trading on ``s``
   under one of the CIK's checked tickers is unexplained (it has no owner, or its owner held no ticker at A), the
   inputs contradict each other and the event is refused. The checked tickers are those the CIK held on ``s`` or on
   A's date. When no owned candidate is under one of those (the owned file carries a later ticker, as Tiingo labels
   a renamed company's file), they widen to every ticker the CIK held on or after ``s``, so the CIK's own unowned
   file under a later ticker is seen too. A candidate owned by a company that was itself listed at A is
   ordinary ticker reuse (a later holder renamed into the ticker, an acquirer adopting a target's ticker) and does
   not block the event. Candidates this CIK does not own are not used; with no owned candidate the status is
   ``FILE_NOT_OWNED``. Exactly one owned candidate resolves; owned candidates under different tickers are
   ``MULTIPLE_SHARE_CLASSES``, under one ticker ``AMBIGUOUS_PRICE_FILE``.
5. **Co-registrants** (``AMBIGUOUS_CO_REGISTRANTS``): the accession's CIKs that resolve must all name the same
   company, and none of them may be ambiguous or conflicting (``CONFLICTING_PRICE_FILES``,
   ``MULTIPLE_SHARE_CLASSES``, ``AMBIGUOUS_PRICE_FILE``); otherwise the event is refused. A co-registrant that does
   not resolve for another reason does not block the event. With none resolving, the status is the furthest rule
   any CIK reached.
6. **History** (``INSUFFICIENT_HISTORY``): the company's first traded day must be on or before the window's first
   session.
7. **Dollar volume** (``MISSING_BAR``, ``BAD_BAR``): per window session, raw close x raw volume from the bar that
   day; a bar with zero volume counts 0 (an observed day without a trade). Missing is not zero (section 7 rule 4):
   a window session with no bar refuses the event, and so does a bar with volume and no positive close.
8. **Floor**: the median of the 60 values (the mean of the middle two) at or above ``FLOOR_USD`` is ``MEMBER``,
   below it ``BELOW_FLOOR``.

Raw ``close`` and ``volume`` are used, never the adjusted columns: adjusted closes are back-adjusted with later
corporate actions and may not be used as levels (contract section 7.7). An event's value uses no bar dated after
``s``: ``window_values`` looks up the window's own days only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import statistics
import subprocess
import sys
from bisect import bisect_left
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from analysis import smallcap_universe as U
from ingestion.market_calendar import MANIFEST_ROOT
from intelligence.people_events_pipeline.rules import normalize_ticker

SCHEMA = "d1-universe/1"
ET = ZoneInfo("America/New_York")
FLOOR_USD = 20_000_000.0
WINDOW_SESSIONS = 60
FIRST_DAY, LAST_DAY = "2012-01-01", "2025-12-31"
DEV = ("2012-01-01", "2018-12-31")
F1_ITEMS = frozenset({"2.02"})
F2_ITEMS = frozenset({"1.01", "2.01", "1.02"})
CALENDAR = (("vs1-xnys-2007-11-01-2026-06-30.json",
             "9b8f0079f89eb6b5f744a6466373fb9af1af74abaafb01b68dc89e39984372ac"),)
#: The furthest rule reached, for an accession whose CIKs all fail to resolve.
_REACH = ("NO_SECURITY_MASTER", "NO_TICKER_AT_A", "NO_PRICE_FILE_AT_A", "FILE_NOT_OWNED",
          "CONFLICTING_PRICE_FILES", "MULTIPLE_SHARE_CLASSES", "AMBIGUOUS_PRICE_FILE")
_AMBIGUOUS = ("CONFLICTING_PRICE_FILES", "MULTIPLE_SHARE_CLASSES", "AMBIGUOUS_PRICE_FILE")
STATUSES = (*_REACH, "AMBIGUOUS_CO_REGISTRANTS", "INSUFFICIENT_HISTORY", "MISSING_BAR", "BAD_BAR", "BELOW_FLOOR",
            "MEMBER")
#: Code the result depends on beyond this module; their sha256s go into the summary.
DEPENDENCIES = ("analysis/smallcap_universe.py", "analysis/cross_section_factory.py",
                "intelligence/people_events_pipeline/rules.py")
OUTPUT = ("universe.jsonl", "summary.json")


class UniverseBuildError(ValueError):
    """An input this builder cannot read whole, or an output it may not write."""


# ------------------------------------------------------------------------------------------------ events


@dataclass(frozen=True)
class Event:
    accession: str
    ciks: tuple[int, ...]
    acceptance: datetime  # aware, UTC
    family: str
    window: str  # development | holdout


def family_of(items: list[str] | None) -> str | None:
    got = set(items or [])
    return "D1-F1" if got & F1_ITEMS else ("D1-F2" if got & F2_ITEMS else None)


def _utc(value: str) -> datetime:
    if not (isinstance(value, str) and value.endswith("Z")):
        raise UniverseBuildError(f"not a UTC instant: {value!r}")
    return datetime.strptime(value[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)


def load_events(path: Path) -> tuple[list[Event], dict[str, int]]:
    """The D1 events among the G2 rows, and counts of the rows skipped: 8-K/A amendments, no D1 family, accepted
    outside the two contract windows (New York date)."""
    out, seen, skipped = [], set(), Counter()
    with Path(path).open(encoding="utf-8") as f:
        for n, line in enumerate(f, start=1):
            r = json.loads(line)
            acc = r["accession"]
            if acc in seen:
                raise UniverseBuildError(f"line {n}: accession {acc} repeated")
            seen.add(acc)
            if r.get("form") not in ("8-K", "8-K/A"):
                raise UniverseBuildError(f"line {n}: form {r.get('form')!r} is not 8-K or 8-K/A")
            if r["form"] == "8-K/A":
                skipped["form_8k_a"] += 1
                continue
            fam = family_of(r.get("items"))
            a = _utc(r["acceptance_utc"])
            day = a.astimezone(ET).date().isoformat()
            if fam is None:
                skipped["no_d1_family"] += 1
                continue
            if not FIRST_DAY <= day <= LAST_DAY:
                skipped["outside_windows"] += 1
                continue
            ciks = tuple(sorted({int(c) for c in r["ciks"]}))
            if not ciks:
                raise UniverseBuildError(f"line {n}: accession {acc} has no filer CIK")
            out.append(Event(acc, ciks, a, fam, "development" if day <= DEV[1] else "holdout"))
    return sorted(out, key=lambda e: e.accession), dict(sorted(skipped.items()))


# ------------------------------------------------------------------------------------------------ identity


@dataclass(frozen=True)
class TickerRow:
    ticker: str  # folded
    valid_from: str
    valid_to: str | None
    primary: bool

    def holds(self, day: str) -> bool:
        return self.valid_from <= day and (self.valid_to is None or day <= self.valid_to)


def _is_day(value: object) -> bool:
    try:
        return isinstance(value, str) and date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


class Identity:
    """``security_master`` CIK -> entity, and each entity's dated ticker rows (folded)."""

    def __init__(self, path: Path) -> None:
        self.entity_of_cik: dict[int, str] = {}
        self.tickers: dict[str, list[TickerRow]] = defaultdict(list)
        self.holders: dict[str, list[tuple[str, TickerRow]]] = defaultdict(list)
        with Path(path).open(encoding="utf-8") as f:
            for n, line in enumerate(f, start=1):
                r = json.loads(line)
                if r.get("t") == "sm":
                    if r.get("cik") is None:
                        continue
                    cik = int(r["cik"])
                    if cik in self.entity_of_cik and self.entity_of_cik[cik] != r["entity_id"]:
                        raise UniverseBuildError(f"line {n}: CIK {cik} on two entities")
                    self.entity_of_cik[cik] = r["entity_id"]
                elif r.get("t") == "si" and r.get("id_scheme") == "ticker":
                    folded = normalize_ticker(r["id_value"])
                    if folded is None:
                        continue
                    start, end, primary = r.get("valid_from"), r.get("valid_to"), r.get("is_primary")
                    if not (_is_day(start) and (end is None or _is_day(end)) and isinstance(primary, bool)):
                        raise UniverseBuildError(f"line {n}: ticker row needs ISO valid_from/valid_to and a bool is_primary")
                    row = TickerRow(folded, start, end, primary)
                    self.tickers[r["entity_id"]].append(row)
                    self.holders[folded].append((r["entity_id"], row))
        if not self.entity_of_cik:
            raise UniverseBuildError("no security_master row with a CIK")

    def owner_of(self, ticker: str, last: str) -> str | None:
        """The one entity that owns the price file whose traded life ends on ``last`` under ``ticker``, or None.

        Claimants hold ``ticker`` on ``last``. If any claimant's row is primary, only primary claimants count. One
        claimant owns the file; none, or several, leave it with no owner."""
        rows = [(e, r) for e, r in self.holders.get(ticker, []) if r.holds(last)]
        if any(r.primary for _, r in rows):
            rows = [(e, r) for e, r in rows if r.primary]
        who = {e for e, _ in rows}
        return next(iter(who)) if len(who) == 1 else None


# ------------------------------------------------------------------------------------------------ prices


@dataclass(frozen=True)
class PriceFile:
    perma: str
    ticker: str  # folded Tiingo ticker
    first: str
    last: str
    path: Path


def _first_last_day(raw: bytes) -> tuple[str, str]:
    lines = [ln for ln in raw.splitlines() if ln.strip()]
    if len(lines) < 2 or lines[0].strip(b"\r") != U.PRICE_HEADER:
        raise UniverseBuildError("not a Tiingo daily file with at least one row")
    return lines[1].split(b",", 1)[0][:10].decode(), lines[-1].split(b",", 1)[0][:10].decode()


def load_price_files(meta: Path, data_dir: Path) -> tuple[list[PriceFile], dict, dict]:
    """Every panel company with a price file: id, folded ticker and traded life. Reads dates only."""
    gen_dir, files, export = U.current_panel(data_dir)
    companies = {c.perma: c for c in U.load_companies(meta)}
    out = []
    for name in sorted(files):
        if not name.startswith("prices/"):
            continue
        perma = name[len("prices/"):-len(".csv")]
        c = companies.get(perma)
        if c is None or not c.included:
            raise UniverseBuildError(f"{name}: not an included company in the company list")
        first, last = _first_last_day((gen_dir / name).read_bytes())
        out.append(PriceFile(perma, normalize_ticker(c.ticker) or "", first, last, gen_dir / name))
    return out, files, export


def dollar_volumes(raw: bytes) -> dict[str, float | None]:
    """Raw close x raw volume per bar of one company's panel file, checked whole by ``smallcap_universe.price_rows``.

    A bar with zero volume is 0 (no trade). A bar with volume but no close is ``None`` (unusable)."""
    out: dict[str, float | None] = {}
    for day, volume, line, _blank in U.price_rows(raw, "0001-01-01", "9999-12-31"):
        close_field = line.strip(b"\r\n").split(b",")[1].strip()
        if volume == 0:
            out[day] = 0.0
        else:
            close = float(close_field) if close_field else 0.0
            out[day] = close * volume if close > 0 else None
    return out


def window_values(bars: dict[str, float | None], window: list[str]) -> list[float] | str:
    """The 60 values of one event's window, or ``"MISSING_BAR"`` / ``"BAD_BAR"``. Only the window's own days are
    looked up, and the window ends on the session before acceptance, so no bar after that session enters an event."""
    vals = []
    for day in window:
        if day not in bars:
            return "MISSING_BAR"  # missing is not zero (contract section 7 rule 4)
        v = bars[day]
        if v is None:
            return "BAD_BAR"
        vals.append(v)
    return vals


# ------------------------------------------------------------------------------------------------ build


class Calendar:
    """The pinned XNYS session manifest (``CALENDAR``), read whole and checked against its sha256.

    ``ingestion.market_calendar.ManifestCalendar`` bounds a part to three years, so a sealed research reader keeps
    its own pinned parser, as the module's notes say. Each session is checked: a day key, opens at 09:30 New York,
    closes later the same day within 390 minutes, days strictly increasing."""

    def __init__(self, root: Path | None = None) -> None:
        name, pin = CALENDAR[0]
        raw = ((root or MANIFEST_ROOT) / name).read_bytes()
        if hashlib.sha256(raw).hexdigest() != pin:
            raise UniverseBuildError(f"calendar manifest {name} does not match its pin")
        doc = json.loads(raw)
        if (doc.get("schema"), doc.get("exchange"), doc.get("session_type")) != ("grid.xnys-session-manifest.v1", "XNYS", "RTH"):
            raise UniverseBuildError("calendar manifest is not an XNYS RTH session manifest")
        self.days: list[str] = []
        self.closes: list[datetime] = []
        for row in doc["sessions"]:
            day = row["key"].split(":")[1]
            opens, closes = datetime.fromisoformat(row["opens"]), datetime.fromisoformat(row["closes"])
            o_et, c_et = opens.astimezone(ET), closes.astimezone(ET)
            if (row["key"] != f"XNYS:{day}:RTH" or o_et.date().isoformat() != day or c_et.date().isoformat() != day
                    or o_et.strftime("%H:%M") != "09:30" or not 0 < (closes - opens).total_seconds() <= 390 * 60
                    or (self.days and day <= self.days[-1])):
                raise UniverseBuildError(f"calendar manifest session {row['key']!r} is malformed")
            self.days.append(day)
            self.closes.append(closes.astimezone(timezone.utc))
        self.version = f"pinned XNYS: {pin}"

    def session_before(self, a: datetime) -> int:
        """Index of the last session whose actual close is strictly before ``a``."""
        i = bisect_left(self.closes, a) - 1
        if i < 0 or not self.closes[i] < a:
            raise UniverseBuildError(f"no session closes before {a.isoformat()}")
        if i + 1 >= len(self.closes):
            raise UniverseBuildError(f"{a.isoformat()} is past the calendar's coverage")
        return i

    def window(self, i: int) -> list[str]:
        if i + 1 < WINDOW_SESSIONS:
            raise UniverseBuildError("the calendar holds fewer than 60 sessions before this event")
        return self.days[i + 1 - WINDOW_SESSIONS:i + 1]


def _resolve_cik(cik: int, day_a: str, s: str, ident: Identity, by_ticker: dict[str, list[PriceFile]]) -> tuple[str, PriceFile | None]:
    entity = ident.entity_of_cik.get(cik)
    if entity is None:
        return "NO_SECURITY_MASTER", None
    rows = ident.tickers.get(entity, [])
    if not any(r.holds(day_a) for r in rows):
        return "NO_TICKER_AT_A", None
    ever = {r.ticker for r in rows}
    cands = sorted({pf.perma: pf for t in ever for pf in by_ticker.get(t, []) if pf.first <= s <= pf.last}.values(),
                   key=lambda pf: pf.perma)
    if not cands:
        return "NO_PRICE_FILE_AT_A", None
    owned = [pf for pf in cands if ident.owner_of(pf.ticker, pf.last) == entity]
    if not owned:
        return "FILE_NOT_OWNED", None
    checked = {r.ticker for r in rows if r.holds(s) or r.holds(day_a)}
    if not any(pf.ticker in checked for pf in owned):
        checked = {r.ticker for r in rows if r.valid_to is None or r.valid_to >= s}
    for pf in cands:
        if pf in owned or pf.ticker not in checked:
            continue
        other = ident.owner_of(pf.ticker, pf.last)
        if other is None or not any(r.holds(day_a) for r in ident.tickers.get(other, [])):
            return "CONFLICTING_PRICE_FILES", None
    if len({pf.ticker for pf in owned}) > 1:
        return "MULTIPLE_SHARE_CLASSES", None
    if len(owned) > 1:
        return "AMBIGUOUS_PRICE_FILE", None
    return "RESOLVED", owned[0]


def build_rows(events: list[Event], ident: Identity, files: list[PriceFile], cal: Calendar) -> list[dict]:
    """One output row per event. Price files are read one company at a time, after identity is settled."""
    by_ticker: dict[str, list[PriceFile]] = defaultdict(list)
    for pf in files:
        if pf.ticker:
            by_ticker[pf.ticker].append(pf)
    rows: dict[str, dict] = {}
    todo: dict[str, list[tuple[Event, list[str], dict]]] = defaultdict(list)
    for e in events:
        i = cal.session_before(e.acceptance)
        s = cal.days[i]
        window = cal.window(i)
        day_a = e.acceptance.astimezone(ET).date().isoformat()
        reasons, chosen = {}, {}
        for cik in e.ciks:
            why, pf = _resolve_cik(cik, day_a, s, ident, by_ticker)
            reasons[str(cik)] = why
            if pf is not None:
                chosen[cik] = pf
        row = {"accession": e.accession, "acceptance_utc": e.acceptance.strftime("%Y-%m-%dT%H:%M:%SZ"),
               "family": e.family, "window": e.window, "session_before": s, "window_first": window[0],
               "ciks": [str(c) for c in e.ciks], "reasons": reasons, "perma": None, "resolved_ciks": [],
               "median_dollar_volume": None, "member": False}
        rows[e.accession] = row
        permas = {pf.perma for pf in chosen.values()}
        if not permas:
            row["status"] = max(reasons.values(), key=_REACH.index)
            continue
        if len(permas) > 1 or any(v in _AMBIGUOUS for v in reasons.values()):
            row["status"] = "AMBIGUOUS_CO_REGISTRANTS"
            continue
        pf = next(iter(chosen.values()))
        row["perma"] = pf.perma
        row["resolved_ciks"] = sorted(str(c) for c in chosen)
        if pf.first > window[0]:
            row["status"] = "INSUFFICIENT_HISTORY"
            continue
        todo[pf.perma].append((e, window, row))
    paths = {pf.perma: pf.path for pf in files}
    for perma in sorted(todo):
        bars = dollar_volumes(paths[perma].read_bytes())
        for _e, window, row in todo[perma]:
            got = window_values(bars, window)
            if isinstance(got, str):
                row["status"] = got
                continue
            med = statistics.median(got)
            row["median_dollar_volume"] = round(med, 2)
            row["member"] = med >= FLOOR_USD
            row["status"] = "MEMBER" if row["member"] else "BELOW_FLOOR"
    return [rows[a] for a in sorted(rows)]


def summarize(rows: list[dict]) -> dict:
    by: Counter = Counter((r["window"], r["family"], r["status"]) for r in rows)
    cells: dict[str, dict[str, int]] = defaultdict(dict)
    for (w, f, st), n in sorted(by.items()):
        cells[f"{f}/{w}"][st] = n
    years: dict[str, dict[str, int]] = defaultdict(dict)
    for (y, st), n in sorted(Counter((_et_year(r["acceptance_utc"]), r["status"]) for r in rows).items()):
        years[y][st] = n
    return {"events": len(rows), "members": sum(r["member"] for r in rows),
            "by_status": dict(sorted(Counter(r["status"] for r in rows).items())),
            "by_family_window_status": dict(cells), "by_acceptance_year_status": dict(years)}


def _et_year(acceptance_utc: str) -> str:
    return str(_utc(acceptance_utc).astimezone(ET).year)


def _sha(path: Path) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _code_revision() -> str | None:
    try:
        return subprocess.run(["git", "-C", str(Path(__file__).resolve().parents[1]), "rev-parse", "HEAD"],
                              capture_output=True, text=True, check=True).stdout.strip()  # nosec B603 B607
    except (OSError, subprocess.CalledProcessError):
        return None


def build(events_path: Path, identifiers: Path, meta: Path, data_dir: Path, out: Path) -> dict:
    """Write ``universe.jsonl`` and ``summary.json`` into ``out``, which must not exist. Returns the summary."""
    out = Path(out).resolve()
    repo = Path(__file__).resolve().parents[1]
    tmp = out.with_name("." + out.name + ".part")
    if out.exists() or tmp.exists():
        raise UniverseBuildError(f"{out} (or its .part) exists; a build is written once")
    if repo == out or repo in out.parents:
        raise UniverseBuildError("the output directory is inside the repository")
    events, skipped = load_events(events_path)
    ident = Identity(identifiers)
    files, panel_files, export = load_price_files(meta, data_dir)
    cal = Calendar()
    rows = build_rows(events, ident, files, cal)
    body = b"".join((json.dumps(r, sort_keys=True) + "\n").encode() for r in rows)
    summary = {
        "schema": SCHEMA,
        "rule": {"floor_usd": FLOOR_USD, "window_sessions": WINDOW_SESSIONS, "first_day": FIRST_DAY,
                 "last_day": LAST_DAY, "dollar_volume": "raw close x raw volume per window session; a zero-volume bar = 0; a session with no bar (MISSING_BAR) or a bar with volume and no positive close (BAD_BAR) refuses the event",
                 "session_before": "last regular session whose actual close is strictly before acceptance",
                 "identity": "filer CIK -> security_master entity holding a ticker on the acceptance date (New York) -> "
                             "the panel file under a ticker the entity ever held, whose traded life (first to last bar) "
                             "contains the session before acceptance, whose one owner on its last traded day is that entity (primary rows first); "
                             "refused if a file under a checked ticker trades then and has no owner, or an owner holding no ticker at acceptance; checked tickers: held on the session before or on the acceptance date, widened to every ticker held on or after the session before when no owned file is under any of them",
                 "co_registrants": "every filer CIK that resolves must name the same file, and none may be CONFLICTING_PRICE_FILES, MULTIPLE_SHARE_CLASSES or AMBIGUOUS_PRICE_FILE",
                 "events": "8-K (8-K/A skipped and counted) with Item 2.02 (D1-F1) or else 1.01/2.01/1.02 (D1-F2), "
                           "accepted 2012-01-01..2025-12-31 New York date; one event per accession"},
        "code": {"module_sha256": _sha(Path(__file__)), "revision": _code_revision(),
                 "dependencies_sha256": {d: _sha(repo / d) for d in DEPENDENCIES}},
        "calendar": cal.version,
        "inputs": {"events_sha256": _sha(events_path), "identifiers_sha256": _sha(identifiers),
                   "meta_sha256": _sha(meta), "panel_generation": export["generation"],
                   "store_pull": {k: v for k, v in U.fetch_state(data_dir).items() if k != "schema"},
                   "panel_price_files": sum(1 for n in panel_files if n.startswith("prices/"))},
        "rows_skipped": skipped,
        "universe_jsonl_sha256": hashlib.sha256(body).hexdigest(),
        "writes": "per event: membership, the 60-session median dollar volume and exclusion reasons; no close, "
                  "volume, return or outcome",
        **summarize(rows),
    }
    tmp.mkdir(parents=True)
    try:
        (tmp / "universe.jsonl").write_bytes(body)
        (tmp / "summary.json").write_text(json.dumps(summary, indent=1, sort_keys=True) + "\n")
        for p in tmp.iterdir():
            os.chmod(p, 0o444)
        os.replace(tmp, out)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)  # only the .part this call made
        raise
    os.chmod(out, 0o555)
    return summary


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    for flag in ("--events", "--identifiers", "--meta", "--data-dir", "--out"):
        b.add_argument(flag, required=True, type=Path)
    a = ap.parse_args(argv)
    try:
        s = build(a.events, a.identifiers, a.meta, a.data_dir, a.out)
    except (UniverseBuildError, U.UniverseError) as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1
    print(json.dumps({k: s[k] for k in ("events", "members", "by_status")}, sort_keys=True))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
