"""Live SEC 13F-HR ingestor for the ``institutional_holdings`` table.

This module replaces the static 2024-Q4 snapshot produced by
``scripts/populate_institutional_holdings.py`` with live quarterly data
pulled directly from SEC EDGAR. Every quarter — roughly 45 days after
quarter end — institutional investment managers with > $100M AUM must
file Form 13F-HR disclosing their long US equity positions.

Pipeline
--------
For each tracked filer CIK we:

1. Fetch ``https://data.sec.gov/submissions/CIK{padded}.json`` and find
   the most recent ``13F-HR`` or ``13F-HR/A`` filing. A quarter with an
   amendment is settled by the amendment's own cover page: a restatement
   replaces the original, NEW HOLDINGS is added to it (see
   ``SEC13FLiveIngestor._read_amended_quarter``).
2. Download the filing's ``index.json`` to locate the ``informationtable``
   XML attachment (the structured positions list).
3. Parse each ``<infoTable>`` entry into a dict with issuer, CUSIP,
   value, share count, and whether the line is a put or a call. The value is
   turned into whole USD by the unit the filing date asks for, unless the
   filing's own value per share contradicts it (``value_unit_13f``): some
   managers still report thousands. Such a quarter is stored without values.
   A filing with fewer lines than its cover page counts is not stored.
4. Resolve CUSIP -> ticker via an on-disk CUSIP map built from the
   FINRA FTD CSVs that GRID already ships in ``data/ftd_cnsfails*.csv``.
5. Upsert rows into ``institutional_holdings`` keyed by the unique index
   ``(holder_name, ticker, report_date)`` so amendments refresh existing
   rows instead of duplicating them. Put and call lines are not stored: the
   table has no column that says a row is an option.

A stored quarter is read again only when EDGAR lists an amendment that was
filed after what is stored, and only among the filer's newest
``_AMENDMENT_RECHECK_QUARTERS`` quarters.

The writer uses ``source='sec_13f_live'`` so rows produced here can be
distinguished from the hand-curated bootstrap rows
(``source='sec_13f_curated'``).

SEC rate limits
---------------
The SEC enforces a 10 req/sec ceiling. We sleep ``_EDGAR_RATE_DELAY``
(0.15s) between requests and identify ourselves via a ``User-Agent``
header — matching the pattern in
``ingestion/altdata/institutional_flows.py``.
"""

from __future__ import annotations

import csv
import glob
import os
import threading
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field, replace
from datetime import date
from datetime import datetime as _datetime
from itertools import chain
from typing import Any, Callable, Iterable, Iterator, TypeVar

import requests
from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

from ingestion.altdata import institutional_flows as _flows_13f
from ingestion.altdata.value_unit_13f import ValueUnit, in_dollars, settle_value_unit

# ── SEC EDGAR HTTP config ─────────────────────────────────────────────────────

_EDGAR_SUBMISSIONS_URL: str = "https://data.sec.gov/submissions/CIK{cik}.json"
_EDGAR_ARCHIVE_BASE: str = "https://www.sec.gov/Archives/edgar/data"

# The SEC requires a UA with contact info. Matches institutional_flows.py.
_EDGAR_HEADERS: dict[str, str] = {
    "User-Agent": "GRID-Research research@grid.local",
    "Accept-Encoding": "gzip, deflate",
}

_REQUEST_TIMEOUT: int = 30
_EDGAR_RATE_DELAY: float = 0.15

# A stored quarter is checked for a later amendment only while it is among the
# filer's newest this-many quarters on EDGAR (about a year; the ETF-flows
# writer reads four too). The check itself costs nothing, because the
# submissions index is fetched anyway. A pending amendment costs 2 requests
# for its cover page and about 3 for each filing the quarter is made of.
_AMENDMENT_RECHECK_QUARTERS: int = 4

# edgartools identity. The SEC requires a contact UA; edgartools enforces this
# globally via set_identity(). We mirror the UA used for the raw-HTTP fallback
# so both code paths present the same identity to EDGAR.
_EDGAR_IDENTITY: str = os.environ.get(
    "SEC_USER_AGENT", "GRID-Research research@grid.local"
)
_identity_set: bool = False


def _ensure_identity() -> None:
    """Set the edgartools global identity exactly once per process."""
    global _identity_set
    if _identity_set:
        return
    from edgar import set_identity

    set_identity(_EDGAR_IDENTITY)
    _identity_set = True


# ── edgartools HTTP/2 deadlock guard ─────────────────────────────────────────
#
# edgartools's HTTP layer (httpxthrottlecache) auto-enables HTTP/2 whenever the
# optional `h2` package happens to be importable -- no opt-in required
# (httpxthrottlecache/httpxclientmanager.py: `HTTP2 = importlib.util.find_spec
# ("h2") is not None`, used as the default for httpx_params["http2"]). That
# HTTP/2 path deadlocked repeatedly in prod fetching 13F infotables:
# faulthandler showed the main thread permanently blocked in
# httpcore/_sync/http2.py:131 acquiring a stream-allocation lock that takes no
# timeout of its own (pyrate_limiter's asyncio rate-limit bucket thread was
# still alive, so it was not a process-wide hang -- just this one call, forever).
#
# edgartools's public `configure_http()` has no `http2` parameter, so there is
# no supported way to ask for HTTP/1.1. We flip the same private knob
# `configure_http()` itself mutates (`edgar.httpclient.HTTP_MGR.httpx_params`)
# and recreate the client the same way it does when a setting changes.
_http1_forced: bool = False


def _ensure_http1_transport() -> None:
    """Force edgartools's shared HTTP client onto HTTP/1.1, once per process.

    HTTP/1.1 has no stream-multiplexing lock, so the httpcore deadlock class
    described above cannot occur on this transport.
    """
    global _http1_forced
    if _http1_forced:
        return
    from edgar import httpclient as _edgar_httpclient

    _edgar_httpclient.HTTP_MGR.httpx_params["http2"] = False
    if _edgar_httpclient.HTTP_MGR._client is not None:
        _edgar_httpclient.HTTP_MGR._client.close()
        _edgar_httpclient.HTTP_MGR._client = None
    _http1_forced = True


_T = TypeVar("_T")

# Hard ceiling on the whole edgartools attempt (resolve + fetch + parse), not
# just one HTTP request. Belt-and-suspenders alongside _ensure_http1_transport:
# httpcore's lock.acquire() that deadlocked in prod takes no timeout of its
# own, so no request-level timeout (edgartools's or httpx's default) can ever
# catch it -- disabling HTTP/2 removes that specific lock, but nothing rules
# out edgartools hanging some other way in the future, so every attempt is
# still capped from the outside.
_EDGARTOOLS_FETCH_TIMEOUT: float = 45.0


def _call_with_timeout(fn: Callable[..., _T], *args: Any, timeout: float, **kwargs: Any) -> _T:
    """Run ``fn(*args, **kwargs)`` with a hard wall-clock timeout.

    A genuine deadlock (like the httpcore lock above) never raises, so
    ``except Exception`` around a direct call cannot catch it -- there is
    nothing to catch, the call just never returns. Running it on a daemon
    thread and bounding it with ``Thread.join(timeout=)`` is the only way to
    cap a call we cannot make well-behaved from the outside: on timeout we
    raise ``TimeoutError`` (the caller treats this exactly like any other
    edgartools failure) and abandon the thread. It is daemonic, so a thread
    that stays stuck forever never blocks process exit.
    """
    result: list[_T] = []
    error: list[BaseException] = []

    def _run() -> None:
        try:
            result.append(fn(*args, **kwargs))
        except BaseException as exc:  # noqa: BLE001 - re-raised on the caller's thread below
            error.append(exc)

    thread = threading.Thread(target=_run, daemon=True)
    thread.start()
    thread.join(timeout)
    if thread.is_alive():
        name = getattr(fn, "__name__", repr(fn))
        raise TimeoutError(f"{name} did not return within {timeout}s")
    if error:
        raise error[0]
    return result[0]


# ── Filer universe ────────────────────────────────────────────────────────────
#
# GD0 §1.3 / §6 item 4 (owner decision, adopted 2026-09-28; **corrected**
# 2026-09-28 by the coordinator after an initial cut of this remediation
# shrank the tracked universe from ~50 filers to this module's original 35 --
# see ``ingestion/altdata/verified_13f_filers.py``'s module docstring for the
# full story). The single verified 13F filer-CIK map now lives in
# ``ingestion/altdata/verified_13f_filers`` -- built from the **union** of
# this module's original 35-entry list plus ``ingestion/edgar.py`` and
# ``ingestion/altdata/institutional_flows.py``'s old independent lists,
# every CIK checked against SEC's own registrant data. ``Filer``, ``FILERS``,
# ``filer_by_key`` and ``filer_by_cik`` are re-exported here (not a second
# copy) so existing callers (``SEC13FLiveIngestor.run()``,
# ``scripts/run_sec_13f_live.py``) keep working unchanged. This module has no
# reason of its own to run a *smaller* subset than the verified list --
# ``SEC13FLiveIngestor.run()`` already supports a per-call ``limit=`` for
# rate/testing purposes, so ``FILERS`` here is the full verified set, not an
# independently curated subset.
from ingestion.altdata.verified_13f_filers import (  # noqa: E402
    DROPPED_FILERS as DROPPED_FILERS,
    Filer as Filer,
    VERIFIED_FILERS as FILERS,
    filer_by_cik as filer_by_cik,
    filer_by_key as filer_by_key,
)


# ── CUSIP -> ticker resolution ───────────────────────────────────────────────


class CusipTickerMap:
    """Builds a CUSIP -> ticker map from the local FTD CSV corpus.

    GRID already ships historical FINRA FTD CSVs in ``data/ftd_cnsfails*.csv``.
    Each row has ``CUSIP`` and ``SYMBOL`` columns, so the full corpus
    yields a broad CUSIP -> ticker mapping that covers virtually every
    actively traded US equity. This is cheaper than paying for a CUSIP
    feed and more complete than any hardcoded top-500 list.

    The map is built lazily and cached on the instance.
    """

    def __init__(self, data_dirs: list[str] | None = None) -> None:
        """Initialise the CUSIP map.

        Parameters:
            data_dirs: Candidate directories containing FTD CSVs. If
                ``None``, derives sensible defaults relative to this
                module so the same code path works in both the local dev
                tree and the deployed ``grid_v4`` tree on the server.
        """
        if data_dirs is None:
            here = os.path.dirname(os.path.abspath(__file__))
            repo_root = os.path.abspath(os.path.join(here, "..", ".."))
            data_dirs = [
                os.path.join(repo_root, "data"),
                "/data/grid_v4/astrogrid_dedup/data",
                "/home/grid/grid_v4/data",
            ]
        self._data_dirs = data_dirs
        self._map: dict[str, str] | None = None

    def _build(self) -> dict[str, str]:
        """Scan FTD CSVs and materialise a CUSIP -> ticker map."""
        mapping: dict[str, str] = {}
        scanned = 0

        for data_dir in self._data_dirs:
            if not os.path.isdir(data_dir):
                continue
            for path in sorted(glob.glob(os.path.join(data_dir, "ftd_cnsfails*.csv"))):
                try:
                    with open(path, newline="", encoding="utf-8", errors="replace") as fh:
                        reader = csv.DictReader(fh)
                        for row in reader:
                            cusip = (row.get("CUSIP") or "").strip()
                            symbol = (row.get("SYMBOL") or "").strip().upper()
                            if not cusip or not symbol or "." in symbol:
                                continue
                            # Skip odd tickers that look like placeholders.
                            if not symbol.isascii() or len(symbol) > 6:
                                continue
                            # Prefer first observation — FTD files roll
                            # daily and the same CUSIP maps to the same
                            # symbol consistently. Later files may have
                            # reorgs; earlier wins keeps us stable.
                            mapping.setdefault(cusip, symbol)
                    scanned += 1
                except Exception as exc:
                    log.warning("Failed to read FTD csv {p}: {e}", p=path, e=str(exc))

        log.info(
            "CusipTickerMap: loaded {n} CUSIP->ticker pairs from {f} FTD CSVs",
            n=len(mapping),
            f=scanned,
        )
        return mapping

    def lookup(self, cusip: str) -> str | None:
        """Return the ticker for a CUSIP or ``None`` if unknown.

        The SEC 13F infotable sometimes stores a 9-char CUSIP and
        sometimes a shorter variant — we also try the 8-char prefix
        (CUSIP without the check digit) for resilience.
        """
        if self._map is None:
            self._map = self._build()
        if not cusip:
            return None
        cusip = cusip.strip().upper()
        hit = self._map.get(cusip)
        if hit:
            return hit
        if len(cusip) == 9:
            return self._map.get(cusip[:8] + cusip[-1])
        return None

    def size(self) -> int:
        """Return the number of CUSIP entries currently loaded."""
        if self._map is None:
            self._map = self._build()
        return len(self._map)


# ── 13F XML parsing ──────────────────────────────────────────────────────────


def _strip_ns(tag: str) -> str:
    """Drop ``{namespace}`` from an XML element tag."""
    return tag.split("}", 1)[1] if "}" in tag else tag


def parse_infotable_xml(xml_bytes: bytes) -> list[dict[str, Any]]:
    """Parse 13F ``informationtable.xml`` into position dicts.

    The schema uses a namespace ``http://www.sec.gov/edgar/document/thirteenf/informationtable``
    but older filings used ``http://www.sec.gov/document/thirteenf``. We
    iterate namespace-agnostically via local-name matching.

    Parameters:
        xml_bytes: Raw XML document bytes.

    Returns:
        A list of dicts, one per ``<infoTable>`` entry, with keys:
        ``name_of_issuer``, ``cusip``, ``value`` (as the filing reports it),
        ``shares``, ``share_type``, and ``put_call`` on an option line.
    """
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as exc:
        log.warning("13F XML parse error: {e}", e=str(exc))
        return []

    positions: list[dict[str, Any]] = []
    for entry in root.iter():
        if _strip_ns(entry.tag) != "infoTable":
            continue

        row: dict[str, Any] = {}
        for child in entry.iter():
            tag = _strip_ns(child.tag)
            text_val = (child.text or "").strip() if child.text else ""
            if tag == "nameOfIssuer":
                row["name_of_issuer"] = text_val
            elif tag == "cusip":
                row["cusip"] = text_val.upper()
            elif tag == "value":
                try:
                    row["value"] = round(float(text_val))
                except (ValueError, TypeError):
                    row["value"] = None
            elif tag == "sshPrnamt":
                try:
                    row["shares"] = int(float(text_val))
                except (ValueError, TypeError):
                    row["shares"] = None
            elif tag == "sshPrnamtType":
                row["share_type"] = text_val
            elif tag == "putCall" and text_val:
                row["put_call"] = text_val

        if row.get("cusip") and row.get("name_of_issuer"):
            positions.append(row)

    return positions


# ── Filing discovery + download ──────────────────────────────────────────────


def _get_json(url: str) -> dict[str, Any]:
    """Fetch a JSON document from EDGAR."""
    resp = requests.get(url, headers=_EDGAR_HEADERS, timeout=_REQUEST_TIMEOUT)
    resp.raise_for_status()
    return resp.json()


def _get_bytes(url: str) -> bytes:
    """Fetch raw bytes from EDGAR."""
    resp = requests.get(url, headers=_EDGAR_HEADERS, timeout=_REQUEST_TIMEOUT)
    resp.raise_for_status()
    return resp.content


@dataclass(frozen=True)
class LatestFiling:
    """Metadata for a filer's most recent 13F-HR filing.

    Attributes:
        accession: Raw accession number with dashes (e.g. ``0001067983-25-000019``).
        filing_date: Date the filing hit EDGAR (the ``filed_date`` we store).
        report_date: Quarter end the filing covers (the ``report_date`` we store).
            ``None`` only for an amendment EDGAR lists without one when no
            quarter it could amend is in the window: its cover names it.
        form: Form type (``13F-HR`` or ``13F-HR/A``).
        quarter_filings: Every filing EDGAR lists for the quarter, as index
            entries, when one of them is an amendment. Empty otherwise. The
            index does not say what kind of amendment it is, so this filing
            alone may not be the quarter's holdings.
        undated_amendments: Amendments EDGAR lists with no report date that
            were filed on or after this quarter's filing, so any of them may
            amend it. ``latest_quarter`` in each is the newest quarter on file
            when it was filed.
    """

    accession: str
    filing_date: date
    report_date: date | None
    form: str
    quarter_filings: tuple[dict[str, Any], ...] = field(default=(), compare=False)
    undated_amendments: tuple[dict[str, Any], ...] = field(default=(), compare=False)


def _index_entry(filing: LatestFiling) -> dict[str, Any]:
    """``filing`` in the shape the ETF-flows writer's amendment rules read."""
    return {
        "accession": filing.accession,
        "filing_date": filing.filing_date.isoformat(),
        "report_date": filing.report_date.isoformat() if filing.report_date else None,
        "form": filing.form,
        "is_amendment": filing.form.endswith("/A"),
    }


def _has_unread_amendment(entries: Iterable[dict[str, Any]], stored_filed: date) -> bool:
    """Whether an amendment in ``entries`` may not be in the stored quarter.

    The table keeps the filing date of what it holds, not the accession. So an
    amendment is unread when it was filed after that date, and also when it
    shares that date with another filing of the quarter, because the date then
    does not say which of the two is stored.
    """
    since = [e for e in entries if e["filing_date"] >= stored_filed.isoformat()]
    return any(e["is_amendment"] for e in since) and (
        len(since) > 1 or since[0]["filing_date"] > stored_filed.isoformat()
    )


def _submission_blocks(cik: str, include_older: bool) -> Iterator[dict[str, list[str]]]:
    """The ``recent`` block of a CIK's submissions, then the older pages if asked for."""
    filings = _get_json(_EDGAR_SUBMISSIONS_URL.format(cik=cik.zfill(10))).get("filings", {})
    yield filings.get("recent", {})
    for page in filings.get("files", []) if include_older else []:
        time.sleep(_EDGAR_RATE_DELAY)
        yield _get_json(f"{_EDGAR_SUBMISSIONS_URL.rsplit('/', 1)[0]}/{page['name']}")


def list_recent_13f_filings(cik: str, include_older: bool = False) -> list[LatestFiling]:
    """List every 13F-HR / 13F-HR/A filing in a CIK's ``recent`` submissions.

    The SEC submissions endpoint's ``filings.recent`` block holds up to
    ~1000 of the filer's most recent filings *of any form type*. Because
    quarterly 13F filers rarely file anything else, this block in practice
    covers many years of 13F history — which is what makes it safe to use
    for catch-up: a caller that has gone stale for one or more quarters
    (see ``SEC13FLiveIngestor._process_filer``) can diff this list against
    what is already on file and backfill exactly the missing quarters,
    bounded by whatever this endpoint returns (never an unbounded crawl).
    ``include_older`` also reads the older pages EDGAR lists beside that block.

    One entry per ``reportDate``: the last filing for it by (filing date,
    amendment, accession). Being last does not make an amendment the
    quarter's holdings, because NEW HOLDINGS lists only added positions. So
    a quarter with an amendment carries all its filings in
    ``quarter_filings`` for the caller to settle from the cover pages. An
    amendment with no ``reportDate`` is not a quarter of its own: every quarter
    it may amend carries it in ``undated_amendments``. When the window has no
    such quarter it is listed on its own, last, with ``report_date`` None.

    Returns:
        Filings sorted newest ``report_date`` first. Empty list if the
        CIK has no 13F-HR filings in the recent window.
    """
    forms: list[str] = []
    accessions: list[str] = []
    filing_dates: list[str] = []
    report_dates: list[str] = []
    for block in _submission_blocks(cik, include_older):
        forms += block.get("form", [])
        accessions += block.get("accessionNumber", [])
        filing_dates += block.get("filingDate", [])
        report_dates += block.get("reportDate", [])

    by_report_date: dict[date, list[LatestFiling]] = {}
    undated: list[LatestFiling] = []
    for i, form in enumerate(forms):
        if form not in ("13F-HR", "13F-HR/A"):
            continue
        try:
            fd = date.fromisoformat(filing_dates[i])
            rd = date.fromisoformat(report_dates[i]) if report_dates[i] else None
            accession = accessions[i]
        except (ValueError, IndexError):
            continue
        if rd is None:
            if form.endswith("/A"):
                undated.append(LatestFiling(accession=accession, filing_date=fd, report_date=None, form=form))
                continue
            rd = fd
        by_report_date.setdefault(rd, []).append(
            LatestFiling(accession=accession, filing_date=fd, report_date=rd, form=form)
        )

    first_filed = {rd: min(f.filing_date for f in filings) for rd, filings in by_report_date.items()}
    may_amend: dict[date, list[dict[str, Any]]] = {}
    alone: list[LatestFiling] = []
    for amendment in undated:
        quarters = [rd for rd, filed in first_filed.items() if filed <= amendment.filing_date]
        if not quarters:
            alone.append(amendment)
        for rd in quarters:
            may_amend.setdefault(rd, []).append({**_index_entry(amendment), "latest_quarter": max(quarters)})

    latest: list[LatestFiling] = []
    for rd, filings in by_report_date.items():
        last = max(filings, key=lambda f: (f.filing_date, f.form.endswith("/A"), f.accession))
        if rd in may_amend or any(f.form.endswith("/A") for f in filings):
            last = replace(
                last,
                quarter_filings=tuple(_index_entry(f) for f in filings),
                undated_amendments=tuple(may_amend.get(rd, ())),
            )
        latest.append(last)
    alone.sort(key=lambda f: f.filing_date, reverse=True)
    return sorted(latest, key=lambda f: f.report_date, reverse=True) + alone


def find_latest_13f(cik: str) -> LatestFiling | None:
    """Locate the most recent 13F-HR (or amendment) for a CIK.

    Thin convenience wrapper over :func:`list_recent_13f_filings` for
    callers that only care about the single newest filing.
    """
    filings = list_recent_13f_filings(cik)
    return filings[0] if filings else None


_PUT_CALL_COLUMNS: tuple[str, ...] = ("PutCall", "put_call")


def _infotable_df_to_positions(df: Any) -> list[dict[str, Any]]:
    """Convert an edgartools 13F infotable DataFrame into position dicts.

    edgartools returns one row per ``<infoTable>`` entry. Column names
    differ across edgartools major versions (4.x emits lower-case
    ``value``/``cusip``; 5.x emits ``Value``/``Cusip``), so we resolve
    every column case-insensitively to stay version-tolerant.

    Parameters:
        df: A pandas DataFrame as produced by ``ThirteenF.raw_infotable``.

    Returns:
        Position dicts matching :func:`parse_infotable_xml`'s output shape:
        ``name_of_issuer``, ``cusip``, ``value`` (in the table's own unit),
        ``shares``, ``share_type``, and ``put_call`` on an option line.
    """
    cols = {str(c).lower(): c for c in df.columns}

    def pick(*names: str) -> str | None:
        for n in names:
            hit = cols.get(n.lower())
            if hit is not None:
                return hit
        return None

    issuer_c = pick("Issuer", "nameOfIssuer", "name_of_issuer")
    cusip_c = pick("Cusip", "cusip")
    value_c = pick("Value", "value")
    shares_c = pick("SharesPrnAmount", "sshPrnamt", "shares")
    type_c = pick("Type", "SharesPrnType", "sshPrnamtType", "share_type")
    put_call_c = pick(*_PUT_CALL_COLUMNS)

    def as_int(val: Any) -> int | None:
        try:
            if val is None:
                return None
            return int(float(val))
        except (ValueError, TypeError):
            return None

    positions: list[dict[str, Any]] = []
    for record in df.to_dict("records"):
        cusip = str(record.get(cusip_c) or "").strip().upper() if cusip_c else ""
        issuer = str(record.get(issuer_c) or "").strip() if issuer_c else ""
        if not cusip or not issuer:
            continue
        position = {
            "name_of_issuer": issuer,
            "cusip": cusip,
            "value": as_int(record.get(value_c)) if value_c else None,
            "shares": as_int(record.get(shares_c)) if shares_c else None,
            "share_type": (
                str(record.get(type_c) or "").strip() if type_c else ""
            ),
        }
        put_call = record.get(put_call_c) if put_call_c else None
        if isinstance(put_call, str) and put_call.strip():   # None and NaN mean shares
            position["put_call"] = put_call.strip()
        positions.append(position)
    return positions


def _fetch_infotable_edgartools(filing: LatestFiling) -> list[dict[str, Any]]:
    """Parse a 13F infotable via edgartools.

    Resolves the filing by accession number and reads the already-parsed
    ``raw_infotable`` DataFrame, replacing the manual ``index.json`` directory
    walk and namespace-agnostic XML parsing of the raw path. ``raw_infotable``
    holds the values as reported. ``infotable`` is not used: depending on the
    edgartools version its values are scaled, unscaled, or scaled by a rule
    that is not ours. Raises on any failure, a version without
    ``raw_infotable`` included, so the caller can fall back to the raw path.
    """
    _ensure_identity()
    _ensure_http1_transport()
    from edgar import find

    resolved = find(filing.accession)
    thirteenf = resolved.obj() if hasattr(resolved, "obj") else resolved
    if not hasattr(thirteenf, "raw_infotable"):
        raise ValueError("edgartools has no raw_infotable, so the unit of its values is unknown")
    table = thirteenf.raw_infotable
    if table is None or getattr(table, "empty", False):
        return []
    if not {str(c).lower() for c in table.columns} & {c.lower() for c in _PUT_CALL_COLUMNS}:
        # Without it an option line reads as shares; the raw XML does say.
        raise ValueError("edgartools infotable has no put/call column")
    return _infotable_df_to_positions(table)


def fetch_infotable(cik: str, filing: LatestFiling) -> list[dict[str, Any]]:
    """Download one 13F filing's lines, ``value`` in whole USD.

    ``value`` is ``None`` on every line when the filing's own value per share
    contradicts the unit its date asks for (``value_unit_13f``).
    """
    lines = _fetch_reported_lines(cik, filing)
    return in_dollars(lines, _settled_unit(cik, filing.accession, lines, filing.filing_date))


def _settled_unit(
    cik: str, accession: str, lines: list[dict[str, Any]], filing_date: date | str | None,
) -> ValueUnit:
    """The unit of ``lines``, logged when it stays unsettled."""
    unit = settle_value_unit(lines, _flows_13f._13f_value_multiplier(filing_date))
    if lines and unit.multiplier is None:
        log.warning(
            "13F CIK={c}: the value unit of {a} filed={f} is unsettled ({w}: {b:.0%} of {n} share lines are "
            "under 1 a share), so no value is stored",
            c=cik, a=accession, f=filing_date, w=unit.basis, b=unit.below_one or 0.0, n=unit.priced_lines,
        )
    return unit


def _lines_counted_by_cover(cik: str, filing: LatestFiling) -> int | None:
    """``tableEntryTotal`` of the filing's cover page, ``None`` when it cannot be read."""
    url = f"{_EDGAR_ARCHIVE_BASE}/{int(cik)}/{filing.accession.replace('-', '')}/{_flows_13f._13F_COVER_DOCUMENT}"
    time.sleep(_EDGAR_RATE_DELAY)
    try:
        cover = _flows_13f._parse_13f_cover(_get_bytes(url))
    except Exception as exc:
        log.warning("13F CIK={c}: no cover page for {a}: {e}", c=cik, a=filing.accession, e=str(exc))
        return None
    return _flows_13f._parse_nonneg_int(cover.get("tableEntryTotal"))


def _fetch_reported_lines(cik: str, filing: LatestFiling) -> list[dict[str, Any]]:
    """Download and parse the infotable for a specific 13F filing, values as reported.

    Primary path uses edgartools, which resolves the filing and parses the
    structured positions table for us. If edgartools is unavailable, errors
    (e.g. an API change or transient resolution failure), or does not return
    within ``_EDGARTOOLS_FETCH_TIMEOUT`` seconds (it deadlocked repeatedly in
    prod on an httpcore HTTP/2 lock -- see ``_ensure_http1_transport`` /
    ``_call_with_timeout``), we fall back to the raw-HTTP path in
    :func:`_fetch_infotable_raw`, so a live pull never loses data or hangs
    forever over a library hiccup.

    A filing made before 2023-01-03 is read from the raw XML only. edgartools
    also reads the text tables older filings have, but its text parser leaves
    the put/call column blank, so an option there would pass for shares.
    """
    if _flows_13f._13f_value_multiplier(filing.filing_date) != 1:
        return _fetch_infotable_raw(cik, filing)
    try:
        positions = _call_with_timeout(
            _fetch_infotable_edgartools, filing, timeout=_EDGARTOOLS_FETCH_TIMEOUT
        )
        if positions:
            return positions
        log.debug(
            "edgartools returned no positions for {a}; trying raw path",
            a=filing.accession,
        )
    except Exception as exc:
        log.warning(
            "edgartools 13F parse failed for {a}; falling back to raw XML: {e}",
            a=filing.accession,
            e=str(exc),
        )
    return _fetch_infotable_raw(cik, filing)


def _fetch_infotable_raw(cik: str, filing: LatestFiling) -> list[dict[str, Any]]:
    """Raw-HTTP fallback: walk ``index.json`` and parse the infotable XML.

    Many modern 13F filings use randomised filenames (e.g. ``50240.xml``)
    rather than the canonical ``informationtable.xml``, so we use a
    multi-step strategy:

    1. Prefer files whose names contain ``infotable`` / ``information``.
    2. Otherwise probe any non-``primary_doc`` XML in the directory and
       keep the first one whose root contains an ``<infoTable>`` child.

    ``value`` is as reported; :func:`fetch_infotable` settles its unit.
    """
    acc_nodash = filing.accession.replace("-", "")
    base = f"{_EDGAR_ARCHIVE_BASE}/{int(cik)}/{acc_nodash}"
    index = _get_json(f"{base}/index.json")

    xml_candidates: list[str] = []
    preferred: str | None = None
    for item in index.get("directory", {}).get("item", []):
        name = (item.get("name") or "")
        lname = name.lower()
        if not lname.endswith(".xml"):
            continue
        if lname == "primary_doc.xml":
            continue
        if "infotable" in lname or "information" in lname:
            preferred = name
            break
        xml_candidates.append(name)

    if preferred:
        ordered = [preferred]
    else:
        ordered = xml_candidates

    if not ordered:
        log.warning(
            "No candidate infotable XML for CIK={c} accession={a}",
            c=cik, a=filing.accession,
        )
        return []

    for name in ordered:
        time.sleep(_EDGAR_RATE_DELAY)
        try:
            xml_bytes = _get_bytes(f"{base}/{name}")
        except Exception as exc:
            log.debug("Failed to fetch {n}: {e}", n=name, e=str(exc))
            continue
        positions = parse_infotable_xml(xml_bytes)
        if positions:
            return positions

    log.warning(
        "No parseable infotable in {n} XML candidates for CIK={c} accession={a}",
        n=len(ordered), c=cik, a=filing.accession,
    )
    return []


# ── Writer ───────────────────────────────────────────────────────────────────


_UPSERT_SQL = text(
    """
    INSERT INTO institutional_holdings
        (cik, holder_name, ticker, cusip, shares_held, value_usd,
         report_date, filed_date, source)
    VALUES
        (:cik, :holder, :ticker, :cusip, :shares, :value_usd,
         :report_date, :filed_date, 'sec_13f_live')
    ON CONFLICT (holder_name, ticker, report_date) DO UPDATE SET
        shares_held = EXCLUDED.shares_held,
        value_usd   = EXCLUDED.value_usd,
        cusip       = EXCLUDED.cusip,
        filed_date  = EXCLUDED.filed_date,
        source      = EXCLUDED.source
    """
)


# GD0 §6 item 4 coordinator fix (2026-09-28): scoped by ``cik``, not
# ``holder_name``. The unique index that guards ``_UPSERT_SQL`` is
# ``(holder_name, ticker, report_date)`` -- it has no idea two different
# strings are "the same filer." Scoping continuity by ``holder_name`` meant
# that the moment ``verified_13f_filers.py`` corrected a filer's
# ``display_name`` (almost every one of them -- e.g. "Citadel Advisors" ->
# "Citadel Advisors LLC"), this query would find zero rows for the new
# name, ``_process_filer`` would treat every historical quarter as
# never-seen, and the next run would re-pull and INSERT full duplicate
# history for that filer under the new name (1M+ rows at risk across the
# 72-filer map). ``cik`` is stable across a relabel -- that is the whole
# point of GD1's identifier work -- so continuity must key on it.
_KNOWN_REPORT_DATES_SQL = text(
    """
    SELECT DISTINCT report_date FROM institutional_holdings
    WHERE cik = :cik AND source = 'sec_13f_live'
    """
)


# What a stored quarter holds: MIN, so one row older than an amendment is enough
# to read the quarter again.
_STORED_FILED_DATE_SQL = text(
    """
    SELECT MIN(filed_date) FROM institutional_holdings
    WHERE cik = :cik AND report_date = :report_date AND source = 'sec_13f_live'
    """
)
_STORED_TICKERS_SQL = text(
    """
    SELECT DISTINCT ticker FROM institutional_holdings
    WHERE cik = :cik AND report_date = :report_date AND source = 'sec_13f_live'
    """
)


# Rename-collision guard for ``_upsert_positions`` (same fix, write side).
# Even with continuity keyed on ``cik``, a write must never be allowed to
# create a *second* holder_name key for a ``(cik, report_date)`` that
# already has rows under a different name -- that unique index still can't
# see the two names are the same filer, so it would duplicate the
# underlying 13F fact instead of updating it. This is the defensive
# backstop for cases _known_report_dates can't cover on its own (e.g. a
# caller passing an explicit ``filers=`` override, or a partially-applied
# historical backfill from before this fix shipped).
_EXISTING_HOLDER_NAMES_SQL = text(
    """
    SELECT DISTINCT holder_name FROM institutional_holdings
    WHERE cik = :cik AND report_date = :report_date AND source = 'sec_13f_live'
    """
)


@dataclass
class FilerResult:
    """Outcome of processing a single filer.

    Attributes:
        filer: Filer metadata.
        status: ``ok``, ``up_to_date``, ``no_filing``, ``no_positions``,
            ``withheld`` (nothing written, because the only quarters to write
            are the ones in ``withheld``) or ``error``. ``up_to_date`` means
            13F-HR filings exist for this filer but every ``report_date`` is
            already on file with no later amendment — the common case once the
            writer is running on a steady cadence.
        filing: The newest filing considered (if any).
        filings_processed: Number of *new* filings upserted this run (can
            be more than one right after a stale period — see
            ``_process_filer``'s catch-up behavior). A stored quarter read
            again for a later amendment counts too.
        positions_total: Total share positions parsed across processed filings.
        positions_matched: Positions successfully resolved to a ticker.
        rows_written: Rows upserted into ``institutional_holdings``.
        error: Error string (if status == ``error``).
        withheld: One line per quarter that was not written because its
            amendments could not be settled. A new quarter stays unknown and a
            stored one keeps its rows, so the next run tries it again.
        option_lines: Put and call lines left out of those filings' rows.
        unpriced: One line per quarter stored with rows that have shares and no
            value, because the value unit of a filing is unsettled.
    """

    filer: Filer
    status: str
    filing: LatestFiling | None = None
    filings_processed: int = 0
    positions_total: int = 0
    positions_matched: int = 0
    rows_written: int = 0
    error: str | None = None
    withheld: list[str] = field(default_factory=list)
    option_lines: int = 0
    unpriced: list[str] = field(default_factory=list)


# ── Orchestrator ─────────────────────────────────────────────────────────────


class _FilingReader(_flows_13f.InstitutionalFlowsPuller):
    """The ETF-flows 13F writer's filing reader, without its database side.

    That writer already decides what an amendment does to its quarter and
    reads each filing with proof that it is complete. Only those EDGAR reads
    are used here, so no source row is resolved and nothing is stored.

    It scales values by the filing date alone. Here each filing's value unit is
    checked first (``value_unit_13f``), before a supplement is compared with or
    added to the filing it supplements: one can be settled and the other not.

    ``units`` keeps the unit found for each accession read.
    """

    def __init__(self) -> None:
        self.units: dict[str, ValueUnit] = {}

    def _fetch_13f_filing(self, cik: str, filing: dict[str, Any]) -> _flows_13f.FilingSnapshot:
        snapshot = super()._fetch_13f_filing(cik, filing)
        reported = [
            {"shares": _flows_13f._parse_share_count(h.get("shares")), "share_type": h.get("share_type"),
             "put_call": h.get("put_call"),
             "value": None if h.get("value_usd") is None else h["value_usd"] // h["value_multiplier"]}
            for h in snapshot.holdings
        ]
        unit = _settled_unit(cik, snapshot.accession, reported, filing.get("filing_date"))
        self.units[snapshot.accession] = unit
        for holding, line in zip(snapshot.holdings, in_dollars(reported, unit)):
            holding["value_usd"], holding["value_multiplier"] = line["value"], unit.multiplier
            holding["unsettled_value"] = line.get("reported_value")
        return snapshot

    def read_in_full(self, cik: str, entry: dict[str, Any]) -> list[dict[str, Any]] | str:
        """The filing's lines, or why it could not be read in full (cover page, period, line count)."""
        snapshot = self._read_filing_snapshot(cik, entry)
        if not snapshot.complete:
            return str(snapshot.evidence.get("supplement_reason") or snapshot.status)
        return [
            {
                "name_of_issuer": h["name"],
                "cusip": h["cusip"].upper(),
                "value": h["value_usd"],
                "reported_value": h.get("unsettled_value"),
                "shares": _flows_13f._parse_share_count(h.get("shares")),
                "share_type": h.get("share_type", ""),
                "put_call": h.get("put_call"),
            }
            for h in snapshot.holdings
        ]


class SEC13FLiveIngestor:
    """Pull live 13F-HR filings and upsert into ``institutional_holdings``."""

    def __init__(self, engine: Engine, cusip_map: CusipTickerMap | None = None) -> None:
        """Initialise the ingestor.

        Parameters:
            engine: SQLAlchemy engine bound to the GRID database.
            cusip_map: Optional pre-built CUSIP map. Created lazily if ``None``.
        """
        self._engine = engine
        self._cusip_map = cusip_map or CusipTickerMap()

    def run(
        self,
        filers: list[Filer] | None = None,
        limit: int | None = None,
        verbose: bool = False,
    ) -> list[FilerResult]:
        """Run the ingestor.

        Parameters:
            filers: Specific filers to process. Defaults to ``FILERS``.
            limit: Process at most this many filers (after ``filers`` filter).
            verbose: Log per-position detail for debugging.

        Returns:
            One ``FilerResult`` per processed filer.
        """
        targets = list(filers or FILERS)
        if limit is not None:
            targets = targets[:limit]

        results: list[FilerResult] = []

        # Warm the CUSIP map once up front so the log message is clean.
        map_size = self._cusip_map.size()
        log.info("SEC 13F live ingestor starting — {n} filers, CUSIP map size={m}",
                 n=len(targets), m=map_size)

        for filer in targets:
            try:
                result = self._process_filer(filer, verbose=verbose)
            except Exception as exc:
                log.exception("Filer {k} failed: {e}", k=filer.key, e=str(exc))
                result = FilerResult(filer=filer, status="error", error=str(exc))
            results.append(result)
            time.sleep(_EDGAR_RATE_DELAY)

        ok = sum(1 for r in results if r.status == "ok")
        rows = sum(r.rows_written for r in results)
        log.info(
            "SEC 13F live ingestor complete — {ok}/{tot} filers ok, {r} rows written, {w} quarters withheld",
            ok=ok, tot=len(results), r=rows, w=sum(len(r.withheld) for r in results),
        )
        return results

    @staticmethod
    def _cover(
        cik: str, accession: str, covers: dict[str, tuple[str | None, str, date | None]], report_date: date | None = None,
    ) -> tuple[str | None, str, date | None]:
        """``(amendment type, how, quarter)`` from the cover page, read once per filer."""
        if accession not in covers:
            time.sleep(_EDGAR_RATE_DELAY)
            covers[accession] = _FilingReader()._classify_13f_amendment(cik, accession, report_date)
        return covers[accession]

    def _quarters_named_by_covers(
        self, filer: Filer, filings: list[LatestFiling], covers: dict[str, tuple[str | None, str, date | None]],
        known: set[date], stored_filed: dict[date, date], withheld: list[str],
    ) -> Iterator[LatestFiling]:
        """Quarters that only an undated amendment's cover names, oldest first.

        The index lists no filing for them, so nothing else would read them. An
        amendment listed beside a quarter counts once its cover has been read
        for that quarter. One listed alone is read here, for the newest
        ``_AMENDMENT_RECHECK_QUARTERS`` of them.
        """
        listed = {f.report_date for f in filings}
        entries = {e["accession"]: e for f in filings for e in f.undated_amendments if e["accession"] in covers}
        alone = [f for f in filings if f.report_date is None][:_AMENDMENT_RECHECK_QUARTERS]
        entries.update({f.accession: _index_entry(f) for f in alone})
        quarters: dict[date, list[dict[str, Any]]] = {}
        for accession, entry in entries.items():
            _type, how, period = self._cover(filer.cik, accession, covers)
            if period is None:
                if "latest_quarter" not in entry:  # listed alone; the others are withheld by quarter
                    withheld.append(f"unknown quarter: {accession} amends it, {how}")
            elif period not in listed:
                quarters.setdefault(period, []).append({**entry, "report_date": period.isoformat()})
        for period, amendments in sorted(quarters.items()):
            if period in known:
                filed = self._stored_filed_date(filer, period)
                if not _has_unread_amendment(amendments, filed):
                    continue
                stored_filed[period] = filed
            last = max(amendments, key=lambda e: (e["filing_date"], e["accession"]))
            yield LatestFiling(
                accession=last["accession"], filing_date=date.fromisoformat(last["filing_date"]),
                report_date=period, form=last["form"], quarter_filings=tuple(amendments),
            )

    def _read_amended_quarter(
        self, cik: str, filing: LatestFiling, covers: dict[str, tuple[str | None, str, date | None]],
        stored_filed: date | None = None, reader: _FilingReader | None = None,
    ) -> tuple[LatestFiling, list[dict[str, Any]]] | str | None:
        """``(standing filing, its full positions)``, or why the quarter is unknown.

        The rules are the ETF-flows 13F writer's own
        (``institutional_flows._select_latest_filings_by_report_date``): a
        RESTATEMENT replaces what was filed before it, NEW HOLDINGS is added
        to the filing it supplements and the sum stands under the
        supplement's filing date. An amendment of neither kind, a filing that
        cannot be read in full, or two filings that state one position
        differently leave the quarter unknown. It is never taken from the
        original or from the amendment alone.

        An amendment the index gives no report date takes its quarter from its
        cover. When the cover does not say, the newest quarter on file when it
        was filed is unknown. ``covers`` keeps what was read for this filer.

        ``stored_filed`` is the filing date of a quarter already stored. The
        answer is ``None`` when, once the covers have named their quarters, no
        amendment of this one is later than that. ``reader`` lets a caller see
        the value unit of each filing read.
        """
        reader = reader or _FilingReader()

        def cover(entry: dict[str, Any], report_date: date | None) -> tuple[str | None, str, date | None]:
            return self._cover(cik, entry["accession"], covers, report_date)

        entries = [dict(e) for e in filing.quarter_filings]
        for undated in filing.undated_amendments:
            _type, how, period = cover(undated, None)
            if period == filing.report_date:
                entries.append({**undated, "report_date": period.isoformat()})
            elif period is None and undated["latest_quarter"] == filing.report_date:
                return f"{undated['accession']} amends an unknown quarter: {how}"
        if stored_filed is not None and not _has_unread_amendment(entries, stored_filed):
            return None
        if not any(e["is_amendment"] for e in entries):
            time.sleep(_EDGAR_RATE_DELAY)
            lines = reader.read_in_full(cik, _index_entry(filing))
            return lines if isinstance(lines, str) else (filing, lines)
        for entry in entries:
            if entry["is_amendment"]:
                entry["amendment_type"], how, _period = cover(entry, filing.report_date)
                if entry["amendment_type"] is None:
                    entry["classification_reason"] = how

        selected = _flows_13f._select_latest_filings_by_report_date(entries)
        if not selected:
            return "NEW HOLDINGS amendment without the filing it supplements"
        standing = _flows_13f._as_amended_filing(selected[0])
        if standing.get("amendment_classification") == _flows_13f.UNCLASSIFIED_AMENDMENT:
            return f"{selected[0]['accession']} unclassified amendment: {selected[0]['classification_reason']}"
        time.sleep(_EDGAR_RATE_DELAY)
        lines = reader.read_in_full(cik, standing)
        if isinstance(lines, str):
            return lines
        settled = LatestFiling(
            accession=standing["accession"],
            filing_date=date.fromisoformat(standing["filing_date"]),
            report_date=filing.report_date,
            form=standing["form"],
        )
        return settled, lines

    def _known_report_dates(self, filer: Filer) -> set[date]:
        """``report_date``s already on file for this filer's ``sec_13f_live`` rows.

        Scoped to ``source = 'sec_13f_live'`` so the hand-curated
        ``sec_13f_curated`` bootstrap rows (different provenance, no
        ``filed_date`` guarantee) never mask a quarter this writer hasn't
        actually ingested yet.

        Scoped to ``cik``, not ``holder_name`` (GD0 §6 item 4 coordinator
        fix, 2026-09-28): ``institutional_holdings``'s unique index is
        ``(holder_name, ticker, report_date)``, so keying continuity on the
        display name means any correction to that name (verified_13f_filers
        .py corrected almost every one of them) makes every historical
        quarter look never-seen, triggering a full re-pull that INSERTs
        duplicate rows under the new name instead of recognizing them as
        already on file. ``cik`` doesn't change when a display name is
        corrected, so it is the right continuity key.
        """
        with self._engine.connect() as conn:
            rows = conn.execute(
                _KNOWN_REPORT_DATES_SQL, {"cik": filer.cik}
            )
            known: set[date] = set()
            for (value,) in rows:
                # Postgres (production) returns a native ``date``. SQLite
                # (unit tests, and the module's ``if __name__`` demo) can
                # hand back an ISO string for a raw-``text()`` DATE column
                # since there is no real DATE type to coerce through —
                # normalize both to ``date`` so the ``not in known`` check
                # in ``_process_filer`` actually matches.
                if isinstance(value, _datetime):
                    known.add(value.date())
                elif isinstance(value, date):
                    known.add(value)
                elif isinstance(value, str):
                    known.add(date.fromisoformat(value[:10]))
            return known

    def _stored_filed_date(self, filer: Filer, report_date: date) -> date:
        """Oldest ``filed_date`` stored for the quarter; ``date.min`` if none is recorded."""
        with self._engine.connect() as conn:
            value = conn.execute(
                _STORED_FILED_DATE_SQL, {"cik": filer.cik, "report_date": report_date}
            ).scalar()
        return _flows_13f._parse_13f_date(value) or date.min

    def _stored_but_not_in(
        self, filer: Filer, report_date: date, matched: list[tuple[dict[str, Any], str]],
    ) -> list[str]:
        """Tickers stored for the quarter that ``matched`` does not hold."""
        with self._engine.connect() as conn:
            stored = {
                row[0]
                for row in conn.execute(
                    _STORED_TICKERS_SQL, {"cik": filer.cik, "report_date": report_date}
                )
            }
        return sorted(stored - {ticker for _pos, ticker in matched})

    def _process_filer(self, filer: Filer, verbose: bool = False) -> FilerResult:
        """Process a single filer end-to-end.

        Fetches every 13F-HR/13F-HR/A filing EDGAR's ``recent`` submissions
        window has for this CIK (see :func:`list_recent_13f_filings`) and
        upserts whichever ``report_date``s are not already in
        ``institutional_holdings`` for this filer. This makes the writer
        self-healing after any gap (e.g. the 2026-04-12 -> 2026-09
        outage): the first run after a gap silently backfills every missed
        quarter still inside EDGAR's recent window instead of jumping
        straight to the newest quarter and leaving the skipped ones
        permanently missing.

        A stored quarter is read again when EDGAR lists an amendment later
        than what is stored, among the filer's newest
        ``_AMENDMENT_RECHECK_QUARTERS`` quarters. This writer never deletes a
        row. So an amended quarter that no longer holds a stored ticker is
        withheld and named: writing the rest would leave the removed position
        standing beside it. The stored rows stay as they were.
        """
        log.info("13F: {k} (CIK={c})", k=filer.key, c=filer.cik)

        filings = list_recent_13f_filings(filer.cik)
        if not filings:
            log.warning("No 13F-HR found for {k}", k=filer.key)
            return FilerResult(filer=filer, status="no_filing")

        known = self._known_report_dates(filer)
        new_filings = [f for f in filings if f.report_date and f.report_date not in known]
        stored_filed: dict[date, date] = {}
        for f in filings[:_AMENDMENT_RECHECK_QUARTERS]:      # newest first
            if f.report_date not in known or not f.quarter_filings:
                continue
            filed = self._stored_filed_date(filer, f.report_date)
            if _has_unread_amendment((*f.quarter_filings, *f.undated_amendments), filed):
                stored_filed[f.report_date] = filed
                new_filings.append(f)
        if not new_filings and filings[-1].report_date:
            return FilerResult(filer=filer, status="up_to_date", filing=filings[0])

        # Oldest-first so a multi-quarter catch-up ingests (and logs) in
        # chronological order — easier to audit than newest-first.
        new_filings.sort(key=lambda f: f.report_date)

        positions_total = 0
        positions_matched = 0
        rows_written = 0
        processed = 0
        option_lines = 0
        withheld: list[str] = []
        unpriced: list[str] = []
        covers: dict[str, tuple[str | None, str, date | None]] = {}
        last_filing = filings[0]
        # Lazy: the second part runs once the covers of the first have been read.
        by_cover = self._quarters_named_by_covers(filer, filings, covers, known, stored_filed, withheld)
        for filing in chain(new_filings, by_cover):
            log.info(
                "  -> {what} {form} filed={f} report={r} accession={a}",
                what="amended" if filing.report_date in stored_filed else "new",
                form=filing.form, f=filing.filing_date,
                r=filing.report_date, a=filing.accession,
            )
            # Unconditional: EDGAR rate-limits per-second across *all*
            # requests, not just infotable-to-infotable gaps. Without this,
            # the first fetch_infotable per filer fires immediately after
            # the submissions request that list_recent_13f_filings() just
            # made, with no delay between them.
            if filing.quarter_filings:
                settled = self._read_amended_quarter(
                    filer.cik, filing, covers, stored_filed.get(filing.report_date)
                )
                if settled is None:
                    continue
                if isinstance(settled, str):
                    log.warning(
                        "13F CIK={c}: withholding report={r}, its amendments are not settled ({w})",
                        c=filer.cik, r=filing.report_date, w=settled,
                    )
                    withheld.append(f"{filing.report_date}: {settled}")
                    continue
                filing, positions = settled
            else:
                time.sleep(_EDGAR_RATE_DELAY)
                positions = fetch_infotable(filer.cik, filing)
                counted = _lines_counted_by_cover(filer.cik, filing) if positions else 0
                if len(positions) != counted:
                    why = (f"{filing.accession} read {len(positions)} lines, its cover page counts "
                           f"{'unknown' if counted is None else counted}")
                    log.warning("13F CIK={c}: withholding report={r} ({w})", c=filer.cik, r=filing.report_date, w=why)
                    withheld.append(f"{filing.report_date}: {why}")
                    continue
            # An option line states the underlying's CUSIP, shares and value.
            # The table cannot say that a row is an option, so it is left out.
            shares = [pos for pos in positions if not pos.get("put_call")]
            matched: list[tuple[dict[str, Any], str]] = []
            for pos in shares:
                ticker = self._cusip_map.lookup(pos.get("cusip", ""))
                if ticker:
                    matched.append((pos, ticker))

            if filing.report_date in stored_filed:
                gone = self._stored_but_not_in(filer, filing.report_date, matched)
                if gone:
                    why = (
                        f"{filing.accession} leaves out {len(gone)} stored ticker(s) "
                        f"({', '.join(gone[:10])}{', ...' if len(gone) > 10 else ''}); no row is deleted"
                    )
                    log.warning(
                        "13F CIK={c}: keeping the stored rows of report={r} ({w})",
                        c=filer.cik, r=filing.report_date, w=why,
                    )
                    withheld.append(f"{filing.report_date}: {why}")
                    continue

            processed += 1
            positions_total += len(shares)
            option_lines += len(positions) - len(shares)
            positions_matched += len(matched)
            if not positions:
                continue

            if verbose:
                log.info(
                    "  -> {n} positions, {m} resolved to ticker",
                    n=len(shares), m=len(matched),
                )

            written = self._upsert_positions(filer, filing, matched)
            missing = {ticker for pos, ticker in matched if pos.get("value") is None}
            if written and missing:
                unpriced.append(f"{filing.report_date}: {len(missing)} of {written} rows ({filing.accession})")
            rows_written += written
            last_filing = filing

        if not processed and not withheld:
            return FilerResult(filer=filer, status="up_to_date", filing=filings[0])

        if rows_written == 0:
            return FilerResult(
                filer=filer,
                status="withheld" if withheld else "no_positions",
                filing=last_filing,
                filings_processed=processed,
                positions_total=positions_total,
                withheld=withheld,
                option_lines=option_lines,
            )

        return FilerResult(
            filer=filer,
            status="ok",
            filing=last_filing,
            filings_processed=processed,
            positions_total=positions_total,
            positions_matched=positions_matched,
            rows_written=rows_written,
            withheld=withheld,
            option_lines=option_lines,
            unpriced=unpriced,
        )

    def _upsert_positions(
        self,
        filer: Filer,
        filing: LatestFiling,
        matched: list[tuple[dict[str, Any], str]],
    ) -> int:
        """Upsert matched positions into ``institutional_holdings``.

        Within a single filing the same ticker can appear multiple times
        (e.g. one row per share class). We aggregate shares and value
        before writing so the ``(holder_name, ticker, report_date)``
        unique index is satisfied.

        Rename-collision guard (GD0 §6 item 4 coordinator fix, 2026-09-28):
        before writing, checks whether this ``(cik, report_date)`` already
        has rows under a *different* ``holder_name``. If so, refuses to
        write under ``filer.display_name`` and logs a clear error instead
        -- writing anyway would create a second holder_name key for the
        same underlying 13F fact (the unique index can't see that the two
        names are the same filer), i.e. a silent duplicate. This needs no
        migration: it's a read-before-write check against the existing
        schema, chosen over adding a new column/constraint because GD1's
        identifier work already establishes ``cik`` as the stable key and
        this problem is exactly "two labels, one cik" -- the fix belongs in
        the write path that creates labels, not in a new piece of schema.
        The one-time relabel (``relabel_13f_holders.sh``) is what clears
        this guard for existing mislabeled rows; new report_dates for a
        filer with no existing rows are never blocked by it.
        """
        agg: dict[str, dict[str, Any]] = {}
        for pos, ticker in matched:
            bucket = agg.setdefault(
                ticker,
                {
                    "ticker": ticker,
                    "cusip": pos.get("cusip"),
                    "shares": 0,
                    "value_usd": 0,
                },
            )
            bucket["shares"] += int(pos.get("shares") or 0)
            if pos.get("value") is None or bucket["value_usd"] is None:
                bucket["value_usd"] = None      # a sum with an unknown part is unknown
            else:
                bucket["value_usd"] += int(pos["value"])

        if not agg:
            return 0

        with self._engine.connect() as conn:
            existing_names = {
                row[0]
                for row in conn.execute(
                    _EXISTING_HOLDER_NAMES_SQL,
                    {"cik": filer.cik, "report_date": filing.report_date},
                )
                if row[0] is not None
            }
        conflicting = existing_names - {filer.display_name}
        if conflicting:
            log.error(
                "13F rename collision: CIK={c} report_date={r} already has "
                "institutional_holdings rows under {old} but the verified "
                "filer map says {new!r}. Refusing to write under the new "
                "name -- run the one-time relabel "
                "(grid-svr:/home/grid/backups/gd0_decisions_20260928/"
                "relabel_13f_holders.sh) first, then re-run this filer.",
                c=filer.cik, r=filing.report_date,
                old=sorted(conflicting), new=filer.display_name,
            )
            return 0

        rows_written = 0
        with self._engine.begin() as conn:
            for bucket in agg.values():
                conn.execute(
                    _UPSERT_SQL,
                    {
                        "cik": filer.cik,
                        "holder": filer.display_name,
                        "ticker": bucket["ticker"],
                        "cusip": bucket["cusip"],
                        "shares": bucket["shares"] or None,
                        "value_usd": bucket["value_usd"] or None,
                        "report_date": filing.report_date,
                        "filed_date": filing.filing_date,
                    },
                )
                rows_written += 1
        return rows_written


# ── Scheduler entry point ────────────────────────────────────────────────────


def run(engine: Engine | None = None, **kwargs: Any) -> dict[str, Any]:
    """Entry point for ``hermes_operator`` registry.

    Parameters:
        engine: SQLAlchemy engine (resolved via ``db.get_engine`` if None).
        **kwargs: Forwarded to ``SEC13FLiveIngestor.run``.

    Returns:
        Summary dict with totals per status for the operator log.
    """
    if engine is None:
        from db import get_engine
        engine = get_engine()
    ingestor = SEC13FLiveIngestor(engine=engine)
    results = ingestor.run(**kwargs)

    summary = {
        "filers_ok": sum(1 for r in results if r.status == "ok"),
        "filers_up_to_date": sum(1 for r in results if r.status == "up_to_date"),
        "filers_total": len(results),
        "rows_written": sum(r.rows_written for r in results),
        "positions_total": sum(r.positions_total for r in results),
        "positions_matched": sum(r.positions_matched for r in results),
        "option_lines_not_stored": sum(r.option_lines for r in results),
        "errors": [
            {"filer": r.filer.key, "error": r.error}
            for r in results if r.status == "error"
        ],
        "quarters_withheld": [
            {"filer": r.filer.key, "quarter": w} for r in results for w in r.withheld
        ],
        "quarters_without_values": [
            {"filer": r.filer.key, "quarter": u} for r in results for u in r.unpriced
        ],
    }
    log.info("sec_13f_live summary: {s}", s=summary)
    return summary
