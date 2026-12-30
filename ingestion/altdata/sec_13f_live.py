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
   A filing is stored only when it was read in full: its cover page must
   parse, name the same quarter and form, and count exactly the lines read.
   One reader does this for every quarter, amended or not (``_FilingReader``,
   the ETF-flows 13F writer's).
4. Resolve CUSIP -> ticker via an on-disk CUSIP map built from the
   FINRA FTD CSVs that GRID already ships in ``data/ftd_cnsfails*.csv``.
5. Upsert rows into ``institutional_holdings`` keyed by the unique index
   ``(holder_name, ticker, report_date)`` so amendments refresh existing
   rows instead of duplicating them. Put and call lines are not stored: the
   table has no column that says a row is an option.

A stored quarter is read again only when EDGAR lists an amendment that was
filed after what is stored, and only among the filer's newest
``_AMENDMENT_RECHECK_QUARTERS`` quarters.

A stored row is deleted in one case: a restatement of its quarter, read in
full, no longer lists the position (``SEC13FLiveIngestor._rows_to_remove``).
Only rows of that filer, that quarter and this source are deleted, and each is
copied to ``institutional_holdings_replaced`` first, in the transaction that
writes the restated quarter. When it is not certain that the restatement drops
a row, the whole stored quarter stays as it is and is reported as withheld.

A stored row that an amendment changes is copied to the same table first, as it
was. The changed row gets the time of the write as its ``created_at``: GRID did
not hold that version before. A row that stays the same keeps both. The
replacement of stored quarters (``replace_13f_holdings.py``) does the same.

Zero shares and a zero value are stored as 0. NULL means the filing does not say,
or that the unit of its values is not settled.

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
import time
from dataclasses import dataclass, field, replace
from datetime import date
from datetime import datetime as _datetime
from datetime import timezone
from itertools import chain
from typing import Any, Iterable, Iterator
from uuid import uuid4

import requests
from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import SQLAlchemyError

from ingestion.altdata import institutional_flows as _flows_13f
from ingestion.altdata.value_unit_13f import ValueUnit, in_dollars, settle_value_unit

# ── SEC EDGAR HTTP config ─────────────────────────────────────────────────────

_EDGAR_SUBMISSIONS_URL: str = "https://data.sec.gov/submissions/CIK{cik}.json"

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

# A restatement that drops more than this share of the stored rows is left for a
# person to look at. A filer can tick "restatement" on an amendment that lists
# only its additions, and nothing in the filing would show it.
_MOST_ROWS_A_RESTATEMENT_REMOVES: float = 0.5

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


# ── Filing discovery + download ──────────────────────────────────────────────


def _get_json(url: str) -> dict[str, Any]:
    """Fetch a JSON document from EDGAR."""
    resp = requests.get(url, headers=_EDGAR_HEADERS, timeout=_REQUEST_TIMEOUT)
    resp.raise_for_status()
    return resp.json()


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
        restated_on: Filing date of the restatement a settled quarter stands
            on. ``None`` when it stands on an original filing.
        declares_omissions: A cover page of the settled quarter says that
            positions were left out for confidential treatment.
    """

    accession: str
    filing_date: date
    report_date: date | None
    form: str
    quarter_filings: tuple[dict[str, Any], ...] = field(default=(), compare=False)
    undated_amendments: tuple[dict[str, Any], ...] = field(default=(), compare=False)
    restated_on: date | None = field(default=None, compare=False)
    declares_omissions: bool = field(default=False, compare=False)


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
        created_at  = COALESCE(:changed_at, institutional_holdings.created_at)
    WHERE institutional_holdings.cik = EXCLUDED.cik
      AND institutional_holdings.source = 'sec_13f_live'
    """
)
# The unique key names neither the filer nor the source, so another filer's row or
# a curated one can hold it. Such a row is never this writer's to change: the upsert
# above skips it, and this finds it first.
HELD_ELSEWHERE_SQL = text(
    """
    SELECT ticker FROM institutional_holdings
    WHERE holder_name = :holder_name AND report_date = :report_date
      AND (COALESCE(cik, '') <> :cik OR COALESCE(source, '') <> 'sec_13f_live')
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


# One writer at a time per filer and quarter. The replacement of stored quarters
# (``replace_13f_holdings.py``) takes the same lock: a row lock would not keep a
# new row out.
_QUARTER_LOCK_SQL = text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))")


def lock_quarter(conn: Connection, cik: str, report_date: date) -> None:
    """Hold the filer-quarter's writer lock until the transaction ends (PostgreSQL)."""
    if conn.dialect.name == "postgresql":
        conn.execute(text("SET LOCAL lock_timeout = '60s'"))
        conn.execute(_QUARTER_LOCK_SQL, {"key": f"institutional_holdings:{cik}:{report_date.isoformat()}"})


# What a stored quarter holds: MIN, so one row older than an amendment is enough
# to read the quarter again.
_STORED_FILED_DATE_SQL = text(
    """
    SELECT MIN(filed_date) FROM institutional_holdings
    WHERE cik = :cik AND report_date = :report_date AND source = 'sec_13f_live'
    """
)
_STORED_ROWS = """
    SELECT id, ticker, cusip, shares_held, value_usd, filed_date FROM institutional_holdings
    WHERE cik = :cik AND report_date = :report_date AND source = 'sec_13f_live'
    ORDER BY id
    """
_STORED_ROWS_SQL, _STORED_ROWS_LOCKED_SQL = text(_STORED_ROWS), text(_STORED_ROWS + " FOR UPDATE")

# Archiving one row before it is deleted or changed. The copy is made from the
# stored row itself, and the delete finds nothing to delete unless that copy is
# there. Both name the filer, the quarter and the source again beside the id.
# ``people_events_pipeline/readonly.py`` recognises these copies by the prefix.
LIVE_RUN_PREFIX: str = "13f-live-"
_ARCHIVE_ROW_SQL = text(
    """
    INSERT INTO institutional_holdings_replaced
        (run_id, row_id, change, cik, report_date, holder_name, ticker, cusip,
         shares_held, value_usd, filed_date, source, created_at, replaced_at)
    SELECT :run_id, id, :change, cik, report_date, holder_name, ticker, cusip,
           shares_held, value_usd, filed_date, source, created_at, :replaced_at
    FROM institutional_holdings
    WHERE id = :id AND cik = :cik AND report_date = :report_date AND source = 'sec_13f_live'
    """
)
_DELETE_ARCHIVED_SQL = text(
    """
    DELETE FROM institutional_holdings
    WHERE id = :id AND cik = :cik AND report_date = :report_date AND source = 'sec_13f_live'
      AND EXISTS (SELECT 1 FROM institutional_holdings_replaced r
                  WHERE r.run_id = :run_id AND r.row_id = institutional_holdings.id AND r.change = 'deleted')
    """
)


# Rename-collision guard for ``_write_quarter`` (same fix, write side).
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


def _named(tickers: Iterable[str]) -> str:
    """The first ten tickers, for a log line."""
    names = sorted(tickers)
    return ", ".join(names[:10]) + (", ..." if len(names) > 10 else "")


@dataclass(frozen=True)
class QuarterWrite:
    """What writing one quarter did.

    Attributes:
        rows: Rows upserted.
        removed: Tickers whose stored row was archived and deleted.
        changed: Stored rows archived and overwritten with other content.
        kept: Why nothing was written and the stored rows stay, if so.
    """

    rows: int = 0
    removed: tuple[str, ...] = ()
    changed: int = 0
    kept: str | None = None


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
        rows_removed: Stored rows archived and deleted because a restatement
            no longer lists them.
        removed: One line per quarter such rows were deleted from.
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
    rows_removed: int = 0
    rows_changed: int = 0
    removed: list[str] = field(default_factory=list)


# ── Orchestrator ─────────────────────────────────────────────────────────────


class _FilingReader(_flows_13f.InstitutionalFlowsPuller):
    """The ETF-flows 13F writer's filing reader, without its database side.

    That writer already decides what an amendment does to its quarter and
    reads each filing with proof that it is complete. Only those EDGAR reads
    are used here, so no source row is resolved and nothing is stored.

    It scales values by the filing date alone. Here each filing's value unit is
    checked first (``value_unit_13f``), before a supplement is compared with or
    added to the filing it supplements: one can be settled and the other not.

    ``units`` keeps the unit found for each accession read, ``omissions`` the
    accessions whose cover page declares confidential omissions.
    """

    def __init__(self) -> None:
        self.units: dict[str, ValueUnit] = {}
        self.omissions: set[str] = set()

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
        for holding, stated, line in zip(snapshot.holdings, reported, in_dollars(reported, unit)):
            holding["value_usd"], holding["value_multiplier"] = line["value"], unit.multiplier
            holding["accession"], holding["reported_value"] = snapshot.accession, stated["value"]
        return snapshot

    def read_in_full(self, cik: str, entry: dict[str, Any]) -> list[dict[str, Any]] | str:
        """The filing's lines, or why it could not be read in full (cover page, period, line count)."""
        snapshot = self._read_filing_snapshot(cik, entry)
        if not snapshot.complete:
            return str(snapshot.evidence.get("supplement_reason") or snapshot.status)
        if snapshot.evidence.get("confidential_omitted") is True:
            self.omissions.add(entry["accession"])
        return [
            {
                "name_of_issuer": h["name"],
                "cusip": h["cusip"].upper(),
                "value": h["value_usd"],
                "accession": h["accession"],
                "reported_value": h["reported_value"],
                "shares": _flows_13f._parse_share_count(h.get("shares")),
                "share_type": h.get("share_type", ""),
                "put_call": h.get("put_call"),
            }
            for h in snapshot.holdings
        ]


class SEC13FLiveIngestor:
    """Pull live 13F-HR filings and upsert into ``institutional_holdings``."""

    def __init__(self, engine: Engine, cusip_map: CusipTickerMap | None = None, dry_run: bool = False) -> None:
        """Initialise the ingestor.

        Parameters:
            engine: SQLAlchemy engine bound to the GRID database.
            cusip_map: Optional pre-built CUSIP map. Created lazily if ``None``.
            dry_run: Read EDGAR and the database and decide as usual, but only
                report what would be written and removed. Takes no lock.
        """
        self._engine = engine
        self._dry_run = dry_run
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
            "SEC 13F live ingestor complete{dry} — {ok}/{tot} filers ok, {r} rows written, "
            "{x} rows removed by restatements, {w} quarters withheld",
            dry=" (dry run, nothing changed)" if self._dry_run else "",
            ok=ok, tot=len(results), r=rows, x=sum(r.rows_removed for r in results),
            w=sum(len(r.withheld) for r in results),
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
        for that quarter. One listed alone counts once its cover has been
        read, and is read here for the newest ``_AMENDMENT_RECHECK_QUARTERS``.
        """
        listed = {f.report_date for f in filings}
        entries = {e["accession"]: e for f in filings for e in f.undated_amendments if e["accession"] in covers}
        alone = [f for f in filings if f.report_date is None]
        entries.update({f.accession: _index_entry(f) for i, f in enumerate(alone)
                        if i < _AMENDMENT_RECHECK_QUARTERS or f.accession in covers})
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
        stored_filed: date | None, reader: _FilingReader,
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
        amendment of this one is later than that. ``reader`` keeps the value
        unit of each filing it read.
        """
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
            restated_on=(
                date.fromisoformat(selected[0]["filing_date"])
                if selected[0].get("amendment_type") == "RESTATEMENT" else None
            ),
            declares_omissions=standing["accession"] in reader.omissions,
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

    @staticmethod
    def _rows_to_remove(
        stored: list[dict[str, Any]], filing: LatestFiling, held: set[str], lines: list[dict[str, Any]],
        unresolved: list[dict[str, Any]],
    ) -> list[dict[str, Any]] | str:
        """The stored rows ``filing`` drops, or why the stored quarter must stay.

        ``held`` are the tickers ``filing`` holds, ``lines`` its share lines and
        ``unresolved`` those of them without a known ticker. A row is dropped
        only by a restatement that was filed no earlier than the row's own
        filing and that does not list the row's CUSIP. A missing ticker alone is
        no proof: the CUSIP map can have changed since the row was stored.

        A stored row from a later filing than ``filing`` keeps the whole quarter,
        also when ``filing`` holds its ticker: another writer stored a newer
        version while this one was being read.
        """
        gone = [row for row in stored if row["ticker"] not in held]
        filed = {row["ticker"]: _flows_13f._parse_13f_date(row["filed_date"]) for row in stored}
        newer = [ticker for ticker, day in filed.items() if day is not None and day > filing.filing_date]
        if newer:
            return f"{_named(newer)} stored from a later filing than {filing.accession} of {filing.filing_date}"
        if not gone:
            return []

        def kept(why: str) -> str:
            return (f"{filing.accession} leaves out {len(gone)} stored ticker(s) "
                    f"({_named(row['ticker'] for row in gone)}); {why}, so no row is deleted")

        if filing.restated_on is None:
            return kept("the quarter does not stand on a restatement")
        if filing.declares_omissions:
            return kept("a cover page says positions were left out for confidential treatment")
        if not held:
            return kept("it has no share line with a known ticker")
        undated = [ticker for ticker, day in filed.items() if day is None]
        if undated:
            return kept(f"{_named(undated)} stored without a filing date, so may be from a later filing")
        later = [row["ticker"] for row in gone if filed[row["ticker"]] > filing.restated_on]
        if later:
            return kept(f"{_named(later)} may be from a filing after the restatement of {filing.restated_on}")
        cusips = {row["ticker"]: (row["cusip"] or "").strip().upper() for row in gone}
        listed = {str(line.get("cusip") or "").strip().upper() for line in lines}
        # The first six characters name the issuer: a line of the same issuer
        # that the map can't name may be the same position.
        unnamed = {str(line.get("cusip") or "").strip().upper()[:6] for line in unresolved}
        unsure = [t for t, cusip in cusips.items() if not cusip or cusip in listed or cusip[:6] in unnamed]
        if unsure:
            return kept(f"{_named(unsure)} may still be in it under another ticker")
        if len(gone) > _MOST_ROWS_A_RESTATEMENT_REMOVES * len(stored):
            return kept(f"that is {len(gone)} of {len(stored)} stored rows, too many to remove unseen")
        return gone

    @staticmethod
    def _archive_row(conn: Connection, row: dict[str, Any], change: str, key: dict[str, Any], now: _datetime) -> None:
        """Copy one stored row to the archive as it is, inside the caller's transaction.

        Raises:
            RuntimeError: the row was not copied exactly once.
        """
        if conn.execute(_ARCHIVE_ROW_SQL, {**key, "id": row["id"], "change": change, "replaced_at": now}).rowcount != 1:
            raise RuntimeError(f"{row['ticker']} of {key['cik']} {key['report_date']} was not archived")

    @classmethod
    def _remove_rows(cls, conn: Connection, rows: list[dict[str, Any]], key: dict[str, Any], now: _datetime) -> None:
        """Archive ``rows`` and delete them, inside the caller's transaction.

        Raises:
            RuntimeError: a row was not copied, or not deleted, exactly once.
        """
        for row in rows:
            cls._archive_row(conn, row, "deleted", key, now)
            if conn.execute(_DELETE_ARCHIVED_SQL, {**key, "id": row["id"]}).rowcount != 1:
                raise RuntimeError(f"{row['ticker']} of {key['cik']} {key['report_date']} was not deleted")

    @staticmethod
    def _is_changed(row: dict[str, Any], bucket: dict[str, Any], filed_date: date) -> bool:
        """Whether writing ``bucket`` over the stored ``row`` changes anything a filing states."""
        return (
            (row["cusip"], row["shares_held"], row["value_usd"], _flows_13f._parse_13f_date(row["filed_date"]))
            != (bucket["cusip"], bucket["shares"], bucket["value_usd"], filed_date)
        )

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
        ``_AMENDMENT_RECHECK_QUARTERS`` quarters. A stored ticker that a
        restatement no longer lists is archived and deleted with that write
        (``_rows_to_remove``). An amended quarter that lacks a stored ticker for
        any other reason is withheld and named: writing the rest would leave
        that position standing beside it. The stored rows stay as they were.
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
        removed: list[str] = []
        rows_removed = 0
        rows_changed = 0
        covers: dict[str, tuple[str | None, str, date | None]] = {}
        last_filing = filings[0]
        reader = _FilingReader()
        # Lazy: the second part runs once the covers of the first have been read.
        by_cover = self._quarters_named_by_covers(filer, filings, covers, known, stored_filed, withheld)
        for filing in chain(new_filings, by_cover):
            log.info(
                "  -> {what} {form} filed={f} report={r} accession={a}",
                what="amended" if filing.report_date in stored_filed else "new",
                form=filing.form, f=filing.filing_date,
                r=filing.report_date, a=filing.accession,
            )
            # EDGAR rate-limits all requests, so also wait after the submissions
            # request that list_recent_13f_filings() just made.
            if filing.quarter_filings:
                settled = self._read_amended_quarter(
                    filer.cik, filing, covers, stored_filed.get(filing.report_date), reader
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
                positions = reader.read_in_full(filer.cik, _index_entry(filing))
                if isinstance(positions, str):
                    why = f"{filing.accession} {positions}"
                    log.warning(
                        "13F CIK={c}: withholding report={r}, it was not read in full ({w})",
                        c=filer.cik, r=filing.report_date, w=why,
                    )
                    withheld.append(f"{filing.report_date}: {why}")
                    continue
            # An option line states the underlying's CUSIP, shares and value.
            # The table cannot say that a row is an option, so it is left out.
            shares = [pos for pos in positions if not pos.get("put_call")]
            matched: list[tuple[dict[str, Any], str]] = []
            unresolved: list[dict[str, Any]] = []
            for pos in shares:
                ticker = self._cusip_map.lookup(pos.get("cusip", ""))
                if ticker:
                    matched.append((pos, ticker))
                else:
                    unresolved.append(pos)
            if verbose:
                log.info(
                    "  -> {n} positions, {m} resolved to ticker",
                    n=len(shares), m=len(matched),
                )

            stored_before = filing.report_date in stored_filed
            try:
                write = self._write_quarter(filer, filing, matched, unresolved)
            except (SQLAlchemyError, RuntimeError) as exc:
                if not stored_before and isinstance(exc, SQLAlchemyError):
                    raise
                # Rolled back. The filer's later quarters can still be written.
                log.exception("13F CIK={c}: report={r} was not rewritten", c=filer.cik, r=filing.report_date)
                write = QuarterWrite(kept=f"{filing.accession} could not be written ({type(exc).__name__}: {exc})")
            if write.kept:
                log.warning(
                    "13F CIK={c}: keeping the stored rows of report={r} ({w})",
                    c=filer.cik, r=filing.report_date, w=write.kept,
                )
                withheld.append(f"{filing.report_date}: {write.kept}")
                continue

            processed += 1
            positions_total += len(shares)
            option_lines += len(positions) - len(shares)
            positions_matched += len(matched)
            if not positions:
                continue

            written = write.rows
            rows_changed += write.changed
            if write.removed:
                rows_removed += len(write.removed)
                removed.append(
                    f"{filing.report_date}: {len(write.removed)} rows not in {filing.accession} ({_named(write.removed)})")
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
            rows_removed=rows_removed,
            rows_changed=rows_changed,
            removed=removed,
        )

    def _write_quarter(
        self,
        filer: Filer,
        filing: LatestFiling,
        matched: list[tuple[dict[str, Any], str]],
        unresolved: Iterable[dict[str, Any]] = (),
    ) -> QuarterWrite:
        """Put a quarter's positions into ``institutional_holdings``, in one transaction.

        ``matched`` are the share lines with a ticker, ``unresolved`` those
        without. What is stored is read under the quarter's lock, so rows that
        another writer put there meanwhile are seen. A stored row that is not in
        ``matched`` is archived and deleted when ``_rows_to_remove`` says the
        filing dropped it. Otherwise nothing is written. A stored row whose
        content changes is archived before it is overwritten. Nothing is written
        either when a row of another filer or source holds a key it needs.

        Raises:
            RuntimeError: a row could not be archived, deleted or written. The
                transaction is rolled back.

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
                ticker, {"ticker": ticker, "cusip": pos.get("cusip"), "shares": 0, "value_usd": 0})
            for column, stated in (("shares", pos.get("shares")), ("value_usd", pos.get("value"))):
                if stated is None or bucket[column] is None:
                    bucket[column] = None       # a sum with an unknown part is unknown
                else:
                    bucket[column] += int(stated)

        rows_written = 0
        with self._engine.begin() as conn:
            if not self._dry_run:
                lock_quarter(conn, filer.cik, filing.report_date)
            key = {"cik": filer.cik, "report_date": filing.report_date}
            existing_names = {row[0] for row in conn.execute(_EXISTING_HOLDER_NAMES_SQL, key) if row[0] is not None}
            conflicting = existing_names - {filer.display_name}
            if conflicting and agg:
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
                return QuarterWrite(kept=f"its rows are stored under another holder name ({_named(conflicting)})")

            elsewhere = set(agg).intersection(
                conn.execute(HELD_ELSEWHERE_SQL, {**key, "holder_name": filer.display_name}).scalars())
            if elsewhere:
                return QuarterWrite(kept=(
                    f"another filer or source holds the holder name, ticker and date of {len(elsewhere)} "
                    f"row(s) of {filing.accession} ({_named(elsewhere)})"))

            row_locks = conn.dialect.name == "postgresql" and not self._dry_run
            stored = [dict(row) for row in conn.execute(
                _STORED_ROWS_LOCKED_SQL if row_locks else _STORED_ROWS_SQL, key).mappings()]
            unresolved = list(unresolved)
            gone = self._rows_to_remove(
                stored, filing, set(agg), [pos for pos, _ticker in matched] + unresolved, unresolved)
            if isinstance(gone, str):
                return QuarterWrite(kept=gone)
            removed = tuple(sorted(row["ticker"] for row in gone))
            changed = {
                row["ticker"]: row for row in stored
                if row["ticker"] in agg and self._is_changed(row, agg[row["ticker"]], filing.filing_date)
            }
            if self._dry_run:
                return QuarterWrite(rows=len(agg), removed=removed, changed=len(changed))
            now = _datetime.now(timezone.utc)
            # One id for the whole write, and never another write's: the archive's key is this id and the row's, and
            # two writes of a filing can fall in one second.
            run = {**key, "run_id": f"{LIVE_RUN_PREFIX}{filing.accession}-{now:%Y%m%dT%H%M%SZ}-{uuid4().hex}"}
            self._remove_rows(conn, gone, run, now)
            for row in changed.values():
                self._archive_row(conn, row, "updated", run, now)
            for bucket in agg.values():
                upserted = conn.execute(
                    _UPSERT_SQL,
                    {
                        "cik": filer.cik,
                        "holder": filer.display_name,
                        "ticker": bucket["ticker"],
                        "cusip": bucket["cusip"],
                        "shares": bucket["shares"],
                        "value_usd": bucket["value_usd"],
                        "report_date": filing.report_date,
                        "filed_date": filing.filing_date,
                        "changed_at": now if bucket["ticker"] in changed else None,
                    },
                )
                if upserted.rowcount != 1:
                    raise RuntimeError(
                        f"{bucket['ticker']} of {filer.cik} {filing.report_date} was not written: "
                        "another filer or source holds its key")
                rows_written += 1
        if removed:
            log.info(
                "13F CIK={c}: report={r} restated by {a}, {n} rows archived and deleted ({t})",
                c=filer.cik, r=filing.report_date, a=filing.accession, n=len(removed), t=_named(removed),
            )
        return QuarterWrite(rows=rows_written, removed=removed, changed=len(changed))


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
        "rows_removed": sum(r.rows_removed for r in results),
        "rows_changed": sum(r.rows_changed for r in results),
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
        "quarters_with_removed_rows": [
            {"filer": r.filer.key, "quarter": q} for r in results for q in r.removed
        ],
        "quarters_without_values": [
            {"filer": r.filer.key, "quarter": u} for r in results for u in r.unpriced
        ],
    }
    log.info("sec_13f_live summary: {s}", s=summary)
    return summary
