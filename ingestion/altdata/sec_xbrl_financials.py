"""SEC XBRL Company Facts ingestor for normalized capital_flows.

Pulls the SEC EDGAR XBRL Company Facts API for every US-listed ticker
in ``analysis.sector_map.SECTOR_MAP`` and writes normalized
``capital_flows`` rows (one per flow_type per fiscal_period).

Data source:
    - Base URL: ``https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json``
    - Ticker → CIK map: ``https://www.sec.gov/files/company_tickers.json``
    - Rate limit: 10 req/sec (SEC Fair Access). We sleep ~120ms between.
    - Auth: none. Requires a descriptive ``User-Agent`` header.

Taxonomies:
    - Domestic issuers report in the ``us-gaap`` taxonomy via 10-K / 10-Q.
    - Foreign private issuers (TSM, ASML, BHP, RIO, NTR, AZN, BP, NVO,
      SAN, TD, RY, SHOP, SE, BABA, JD, UL, BTI, NSRGY, FMX, KOF, DEO,
      BUD, HEINY, and others) report in ``ifrs-full`` via 20-F / 6-K,
      frequently in local currency (EUR, GBP, JPY, CHF, CAD, ...).
    - This puller tries us-gaap first, then falls back to ifrs-full,
      and auto-converts local currency to USD using the latest
      ``DEX*`` FX rates available in ``raw_series``. When no FX rate
      is available the local amount is still stored (with
      ``confidence='estimated'``) and the ``currency`` column records
      the source unit so downstream consumers can convert later.

Schema:
    Writes into ``capital_flows`` (migration 0021 + migration 0024 for
    the ``currency`` column). Unique constraint:
    ``(actor_id, fiscal_period, period_type, flow_type, counterparty_id,
    source_filing)``. All inserts use ``ON CONFLICT DO UPDATE`` so that
    higher-confidence SEC rows refresh (not duplicate) existing rows —
    the hand-curated seed data in ``data/seed/capital_flow_seed.json``
    remains as a floor.

Idempotency:
    - ``actor_id`` is the lowercase ticker (matches seed convention).
    - ``counterparty_id`` is written as ``NULL`` (not ``''``) so the
      ``capital_flow`` router's ``COALESCE(NULLIF(counterparty_id, ''))``
      dedup key folds cleanly across seed and SEC rows. Historically
      this puller wrote ``''`` for "no counterparty", which double-
      counted against the seed loader's NULL convention. PostgreSQL
      treats NULLs as distinct in UNIQUE constraints — so dedup relies
      on the row already existing under the same NULL key via the
      existing ON CONFLICT path (which handles NULL==NULL correctly
      on re-runs because we UPSERT per-tuple and never insert the same
      tuple twice in a single transaction).
    - Re-running this puller will UPDATE existing rows with the latest
      amount + as_of timestamp; it will never create duplicates.

Period integrity:
    Classifies facts from their explicit start/end duration, not form/fp.
    Only quarter/year durations are supported; cumulative YTD and missing
    contexts are omitted. Source strings retain interval/accession/filing/tag.
    This changes source keys, not legacy rows: rollout requires a separately
    approved historical reconciliation and dependent-rollup rebuild. Merely
    deploying this code or rerunning ingestion does not repair old rows.

Checkpointing:
    Progress is written to ``/tmp/grid_xbrl_checkpoint.json`` after every
    ticker. Resume logic: on startup we read the checkpoint and skip any
    tickers before (and including) the last successful one.

Runtime safety:
    - Per-request timeout: 30s.
    - Total runtime cap: 1 hour per invocation (resumable).
    - 404 / 403 → log warning and continue (some tickers have no XBRL).
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import math
import re
import os
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, NamedTuple

import requests
from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

from ingestion.altdata.sec_issuer_lookup import SEC_FILE, find_issuer


# ── Constants ───────────────────────────────────────────────────────────

_SEC_USER_AGENT: str = "GRID Intelligence ops@stepdad.finance"
_SEC_HEADERS: dict[str, str] = {
    "User-Agent": _SEC_USER_AGENT,
    "Accept": "application/json",
    "Host": "data.sec.gov",
}
_SEC_TICKER_HEADERS: dict[str, str] = {
    "User-Agent": _SEC_USER_AGENT,
    "Accept": "application/json",
}

_COMPANY_FACTS_URL: str = (
    "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
)
_COMPANY_TICKERS_URL: str = "https://www.sec.gov/files/company_tickers.json"

_REQUEST_TIMEOUT_SECS: int = 30
_RATE_LIMIT_DELAY_SECS: float = 0.12  # ~8.3 req/sec, safely under 10/sec cap
_MAX_RUNTIME_SECS: int = 3600  # 1 hour

_CHECKPOINT_PATH: Path = Path("/tmp/grid_xbrl_checkpoint.json")

# XBRL us-gaap tag → (flow_type, direction, candidate tags to try in order).
# For debt_issuance we compute a net: ProceedsFromIssuanceOfLongTermDebt
# minus RepaymentsOfLongTermDebt, only writing if the net is > 0.
_FLOW_MAPPINGS: list[dict[str, Any]] = [
    {
        # Tags listed lowest-priority first, highest-priority last.
        # Newer ASC 606 taxonomy (RevenueFromContract...) wins over
        # legacy ``Revenues`` / ``SalesRevenueNet``.
        "flow_type": "revenue",
        "direction": "in",
        "tags": [
            "SalesRevenueNet",
            "Revenues",
            "RevenueFromContractWithCustomerExcludingAssessedTax",
        ],
    },
    {
        # Order is lowest-priority first, highest-priority last.
        # CostsAndExpenses is the broadest aggregate (used by integrated
        # oil majors like XOM that don't break out a discrete COGS line);
        # we accept it as a last-resort fallback so gross_margin is at
        # least populated. Pure-COGS tags win when they exist.
        "flow_type": "cogs",
        "direction": "out",
        "tags": [
            "CostsAndExpenses",
            "CostOfGoodsAndServicesSold",
            "CostOfRevenue",
            "CostOfGoodsSold",
        ],
    },
    {
        # OperatingExpenses is the broader total; SG&A is a subset used
        # when no total is reported. Put the broader one last so it wins.
        "flow_type": "opex",
        "direction": "out",
        "tags": [
            "SellingGeneralAndAdministrativeExpense",
            "OperatingExpenses",
        ],
    },
    {
        "flow_type": "r_and_d",
        "direction": "out",
        "tags": ["ResearchAndDevelopmentExpense"],
    },
    {
        "flow_type": "capex",
        "direction": "out",
        "tags": ["PaymentsToAcquirePropertyPlantAndEquipment"],
    },
    {
        "flow_type": "interest_paid",
        "direction": "out",
        "tags": ["InterestExpense", "InterestPaid"],
    },
    {
        "flow_type": "tax",
        "direction": "out",
        "tags": ["IncomeTaxExpenseBenefit"],
    },
    {
        "flow_type": "dividends",
        "direction": "out",
        "tags": ["PaymentsOfDividendsCommonStock", "PaymentsOfDividends"],
    },
    {
        "flow_type": "buybacks",
        "direction": "out",
        "tags": ["PaymentsForRepurchaseOfCommonStock"],
    },
    {
        "flow_type": "acquisitions",
        "direction": "out",
        "tags": ["PaymentsToAcquireBusinessesNetOfCashAcquired"],
    },
    {
        "flow_type": "equity_issuance",
        "direction": "in",
        "tags": ["ProceedsFromIssuanceOfCommonStock"],
    },
]

# IFRS-full tag → flow_type mapping. Tried after us-gaap comes up empty
# for a given flow. Ordering within each list is lowest → highest
# priority, matching the us-gaap convention.
_IFRS_TAG_MAP: dict[str, list[str]] = {
    "revenue": [
        "Revenue",
        "RevenueFromContractsWithCustomers",
    ],
    "cogs": [
        "CostOfGoodsSold",
        "CostOfSales",
    ],
    "opex": [
        "GeneralAndAdministrativeExpense",
        "SellingGeneralAndAdministrativeExpense",
        "OperatingExpense",
    ],
    "r_and_d": [
        "ResearchAndDevelopmentExpense",
    ],
    "capex": [
        "PurchaseOfPropertyPlantAndEquipment",
    ],
    "interest_paid": [
        "InterestExpense",
        "FinanceCosts",
    ],
    "tax": [
        "IncomeTaxExpenseContinuingOperations",
    ],
    "dividends": [
        "DividendsPaid",
    ],
    "buybacks": [
        "PurchaseOfTreasuryShares",
    ],
    "acquisitions": [
        "CashFlowsFromUsedInObtainingControlOfSubsidiariesOrOtherBusinesses",
    ],
    "equity_issuance": [
        "ProceedsFromIssuingShares",
    ],
}

# Special: debt_issuance = net of proceeds minus repayments.
_DEBT_PROCEEDS_TAG: str = "ProceedsFromIssuanceOfLongTermDebt"
_DEBT_REPAY_TAG: str = "RepaymentsOfLongTermDebt"

# IFRS equivalents for the debt-issuance net calc.
_IFRS_DEBT_PROCEEDS_TAG: str = (
    "ProceedsFromBorrowingsClassifiedAsFinancingActivities"
)
_IFRS_DEBT_REPAY_TAG: str = (
    "RepaymentsOfBorrowingsClassifiedAsFinancingActivities"
)

_ANNUAL_FORMS: frozenset[str] = frozenset(
    {"10-K", "10-K/A", "20-F", "20-F/A", "40-F", "40-F/A"}
)
_QUARTER_FORMS: frozenset[str] = frozenset(
    {"10-Q", "10-Q/A", "6-K", "6-K/A"}
)

_PERIOD_SOURCE_MARKER = "[SEC-XBRL-PERIOD-V1]"

# Preferred currency order when a fact has multiple ``units`` entries.
# USD wins; then common reporting currencies.
_PREFERRED_CURRENCIES: tuple[str, ...] = (
    "USD", "EUR", "GBP", "JPY", "CHF", "CAD", "AUD", "CNY", "HKD",
    "SGD", "KRW", "TWD", "DKK", "SEK", "NOK", "BRL", "MXN", "INR",
    "ZAR", "ILS",
)

# Hard-coded FX fallback rates — USD per 1 unit of foreign currency —
# used ONLY when ``raw_series`` has no DEX* row for the pair. These are
# approximate early-2026 spot rates; any row using the fallback is
# marked ``confidence='estimated'``. Better than storing a raw local
# number with no USD equivalent at all.
_FX_FALLBACK_USD_PER_CCY: dict[str, float] = {
    "USD": 1.0,
    "EUR": 1.08,
    "GBP": 1.27,
    "JPY": 0.0066,   # ~151 JPY/USD
    "CHF": 1.11,
    "CAD": 0.74,
    "AUD": 0.66,
    "CNY": 0.14,
    "HKD": 0.128,
    "SGD": 0.74,
    "KRW": 0.00074,
    "TWD": 0.031,
    "DKK": 0.145,
    "SEK": 0.096,
    "NOK": 0.094,
    "BRL": 0.20,
    "MXN": 0.058,
    "INR": 0.012,
    "ZAR": 0.053,
    "ILS": 0.27,
}

# FRED DEX* series → (currency, "usd_per_ccy" | "ccy_per_usd").
# DEXUSEU = USD per EUR, etc.
_FRED_FX_SERIES: dict[str, tuple[str, str]] = {
    "DEXUSEU": ("EUR", "usd_per_ccy"),
    "DEXUSUK": ("GBP", "usd_per_ccy"),
    "DEXUSAL": ("AUD", "usd_per_ccy"),
    "DEXUSNZ": ("NZD", "usd_per_ccy"),
    "DEXJPUS": ("JPY", "ccy_per_usd"),
    "DEXCAUS": ("CAD", "ccy_per_usd"),
    "DEXSZUS": ("CHF", "ccy_per_usd"),
    "DEXCHUS": ("CNY", "ccy_per_usd"),
    "DEXHKUS": ("HKD", "ccy_per_usd"),
    "DEXSIUS": ("SGD", "ccy_per_usd"),
    "DEXKOUS": ("KRW", "ccy_per_usd"),
    "DEXTAUS": ("TWD", "ccy_per_usd"),
    "DEXDNUS": ("DKK", "ccy_per_usd"),
    "DEXSDUS": ("SEK", "ccy_per_usd"),
    "DEXNOUS": ("NOK", "ccy_per_usd"),
    "DEXBZUS": ("BRL", "ccy_per_usd"),
    "DEXMXUS": ("MXN", "ccy_per_usd"),
    "DEXINUS": ("INR", "ccy_per_usd"),
    "DEXSFUS": ("ZAR", "ccy_per_usd"),
    "DEXISUS": ("ILS", "ccy_per_usd"),
}


# ── Ticker universe ─────────────────────────────────────────────────────


def _sector_map_tickers() -> list[str]:
    """Return US-listed tickers from SECTOR_MAP in priority order.

    Priority = sector declaration order in SECTOR_MAP, then subsector
    declaration order, then actor order. Non-ticker actors and foreign
    unlisted actors (ticker == None) are skipped.
    """
    try:
        from analysis.sector_map import SECTOR_MAP
    except Exception as exc:
        log.error("Could not import SECTOR_MAP: {e}", e=str(exc))
        return []

    seen: set[str] = set()
    ordered: list[str] = []
    for _sector_name, sector in SECTOR_MAP.items():
        if not isinstance(sector, dict):
            continue
        for _sub_name, sub in (sector.get("subsectors") or {}).items():
            if not isinstance(sub, dict):
                continue
            for actor in sub.get("actors") or []:
                ticker = (actor.get("ticker") or "").strip().upper()
                if not ticker:
                    continue
                if ticker in seen:
                    continue
                seen.add(ticker)
                ordered.append(ticker)
    return ordered


# ── CIK lookup ──────────────────────────────────────────────────────────


def _fetch_ticker_to_cik_map() -> dict[str, str]:
    """Fetch and parse the SEC ticker→CIK mapping file.

    Returns:
        Dict mapping upper-case ticker symbol to 10-digit zero-padded CIK.
        Empty dict on failure.
    """
    try:
        resp = requests.get(
            _COMPANY_TICKERS_URL,
            headers=_SEC_TICKER_HEADERS,
            timeout=_REQUEST_TIMEOUT_SECS,
        )
        resp.raise_for_status()
        raw = resp.json()
    except requests.RequestException as exc:
        log.error("Failed to fetch SEC ticker map: {e}", e=str(exc))
        return {}
    except ValueError as exc:
        log.error("SEC ticker map JSON parse failed: {e}", e=str(exc))
        return {}

    out: dict[str, str] = {}
    # The SEC file is a dict of numeric-string keys → {cik_str, ticker, title}
    for _, entry in raw.items():
        if not isinstance(entry, dict):
            continue
        ticker = str(entry.get("ticker") or "").strip().upper()
        cik_raw = entry.get("cik_str")
        if not ticker or cik_raw is None:
            continue
        try:
            cik_padded = str(int(cik_raw)).zfill(10)
        except (TypeError, ValueError):
            continue
        # First occurrence wins (ticker map has some duplicates for
        # different share classes; the first is usually primary).
        out.setdefault(ticker, cik_padded)
    log.info("SEC ticker map loaded: {n} tickers", n=len(out))
    return out


# ── Company Facts fetch ─────────────────────────────────────────────────


_COMPANY_FACTS_NOT_FOUND: set[str] = set()


def company_facts_not_found(cik_padded: str) -> bool:
    """Whether the latest fetch returned HTTP 404 (no XBRL facts)."""
    return cik_padded in _COMPANY_FACTS_NOT_FOUND


def _stored_snapshot_ciks(engine: Any) -> dict[str, str] | None:
    """``actor_id`` to CIK for every issuer that has a stored SEC financial snapshot.

    ``None`` when the heads could not be read: that is "unknown", never an
    empty mapping. A covered issuer cannot be told from a symbol that never
    filed without it, so the caller must not report a CIK-less symbol as checked.
    """
    try:
        with engine.connect() as conn:
            rows = conn.execute(text(
                "SELECT h.actor_id, s.cik FROM sec_financial_snapshot_heads h "
                "JOIN sec_financial_snapshots s ON s.snapshot_id = h.snapshot_id")).fetchall()
    except Exception as exc:  # noqa: BLE001
        log.warning("SEC_XBRL: stored snapshot actors unreadable ({e}); CIK-less symbols are not classified this run",
                    e=type(exc).__name__)
        return None
    return {str(r[0]): str(r[1]) for r in rows if r and r[0] and r[1]}


_SUBMISSIONS_URL: str = "https://data.sec.gov/submissions/CIK{cik}.json"


class ReportDateEvidence(NamedTuple):
    """EDGAR submissions reportDate by accession, with the response it came from."""
    dates: dict[str, date]
    url: str
    sha256: str
    received_at: str
    body: bytes = b""


def report_dates_from_submissions(doc: Any, cik_padded: str) -> dict[str, date] | None:
    """``accession -> reportDate`` from a parsed EDGAR submissions document, or None.

    Only the expected envelope counts (the requested CIK, ``filings.recent`` with aligned
    ``accessionNumber`` / ``reportDate`` arrays). Only complete, well-formed rows are returned; an
    accession that appears more than once with different valid dates is conflicting evidence and is
    left out, whatever the row order. Pure: also used to re-derive archived evidence.
    """
    if not isinstance(doc, dict) or str(doc.get("cik") or "").zfill(10) != cik_padded:
        return None
    filings = doc.get("filings")
    recent = filings.get("recent") if isinstance(filings, dict) else None
    keys = ("accessionNumber", "reportDate")
    if not isinstance(recent, dict) or not all(isinstance(recent.get(k), list) for k in keys):
        return None
    if len(recent["accessionNumber"]) != len(recent["reportDate"]):
        return None
    out: dict[str, date] = {}
    conflicted: set[str] = set()
    for accession, reported in zip(recent["accessionNumber"], recent["reportDate"]):
        if not isinstance(accession, str) or not isinstance(reported, str) or not reported:
            continue                                   # a filing without a report date: no evidence for it
        try:
            when = date.fromisoformat(reported)
        except ValueError:
            continue
        if accession in conflicted:
            continue
        if accession in out and out[accession] != when:
            conflicted.add(accession)                  # two different dates: no evidence, in any order
            del out[accession]
            continue
        out[accession] = when
    return out


def _fetch_report_dates(cik_padded: str) -> ReportDateEvidence | None:
    """EDGAR submissions reportDate evidence for ``cik_padded`` with the raw response, or None.

    None when the answer is unavailable or not the expected shape (the caller then keeps the
    refusal: fail closed). The response's url, sha256, receipt time and bytes are returned so they can
    be archived next to the dates they produced.
    """
    url = _SUBMISSIONS_URL.format(cik=cik_padded)
    try:
        resp = requests.get(url, headers=_SEC_HEADERS, timeout=_REQUEST_TIMEOUT_SECS)
        received = datetime.now(timezone.utc)
        if resp.status_code != 200:
            log.warning("SEC submissions CIK={c} HTTP {s}", c=cik_padded, s=resp.status_code)
            return None
        doc = resp.json()
        body = resp.content
    except (requests.RequestException, ValueError) as exc:
        log.warning("SEC submissions CIK={c} unavailable: {e}", c=cik_padded, e=type(exc).__name__)
        return None
    if not isinstance(body, bytes) or not body:
        return None
    dates = report_dates_from_submissions(doc, cik_padded)
    if dates is None:
        return None
    return ReportDateEvidence(dates, url, hashlib.sha256(body).hexdigest(), received.isoformat(), body)


def _fetch_company_facts_response(cik_padded: str) -> tuple[bytes, datetime, datetime] | None:
    """Capture original successful response bytes and actual request boundaries."""
    from ingestion.altdata.sec_financial_snapshots import MAX_SOURCE_BYTES

    url = _COMPANY_FACTS_URL.format(cik=cik_padded)
    _COMPANY_FACTS_NOT_FOUND.discard(cik_padded)
    started = datetime.now(timezone.utc)
    try:
        resp = requests.get(url, headers=_SEC_HEADERS, timeout=_REQUEST_TIMEOUT_SECS)
    except requests.RequestException as exc:
        log.warning("SEC companyfacts CIK={c} network failure: {e}",
                    c=cik_padded, e=type(exc).__name__)
        return None
    received = datetime.now(timezone.utc)
    if resp.status_code == 404:
        _COMPANY_FACTS_NOT_FOUND.add(cik_padded)
        log.info("SEC companyfacts CIK={c} HTTP 404 (no XBRL facts filed)", c=cik_padded)
        return None
    if resp.status_code != 200:
        log.warning("SEC companyfacts CIK={c} HTTP {s}", c=cik_padded, s=resp.status_code)
        return None
    body = resp.content
    if not isinstance(body, bytes) or not 0 < len(body) <= MAX_SOURCE_BYTES:
        log.warning("SEC companyfacts CIK={c} invalid/oversized response body", c=cik_padded)
        return None
    return body, started, received


def _fetch_company_facts(cik_padded: str) -> dict[str, Any] | None:
    """Compatibility JSON reader shared with the independent shares puller."""
    captured = _fetch_company_facts_response(cik_padded)
    if captured is None:
        return None
    try:
        payload = json.loads(captured[0])
        return payload if isinstance(payload, dict) else None
    except (UnicodeError, ValueError):
        log.warning("SEC companyfacts CIK={c} invalid JSON", c=cik_padded)
        return None


# ── FX conversion ───────────────────────────────────────────────────────


def _load_fx_rates(engine: Engine) -> dict[str, float]:
    """Return {currency: USD-per-1-ccy} from FRED DEX* series in raw_series.

    We take the latest non-zero value for each mapped series. Falls back
    silently to an empty dict if the DB is unreachable — callers then
    use ``_FX_FALLBACK_USD_PER_CCY``.
    """
    out: dict[str, float] = {"USD": 1.0}
    if engine is None:
        return out
    try:
        with engine.connect() as conn:
            for series_id, (ccy, orient) in _FRED_FX_SERIES.items():
                row = conn.execute(
                    text(
                        "SELECT value FROM raw_series "
                        "WHERE series_id = :sid AND value > 0 "
                        "AND pull_status = 'SUCCESS' "
                        "ORDER BY obs_date DESC LIMIT 1"
                    ).bindparams(sid=series_id),
                ).fetchone()
                if not row:
                    continue
                try:
                    v = float(row[0])
                except (TypeError, ValueError):
                    continue
                if v <= 0:
                    continue
                if orient == "usd_per_ccy":
                    out[ccy] = v
                else:  # ccy_per_usd
                    out[ccy] = 1.0 / v
    except Exception as exc:
        log.warning("SEC_XBRL: FX rate load failed: {e}", e=str(exc))
    return out


def _convert_to_usd(
    amount: float,
    currency: str,
    fx_rates: dict[str, float],
) -> tuple[float, bool]:
    """Return (usd_amount, used_fallback).

    ``used_fallback`` is True when we fell back to the hardcoded table
    because ``fx_rates`` had no entry for this currency.
    """
    ccy_u = currency.upper()
    if ccy_u == "USD":
        return amount, False
    rate = fx_rates.get(ccy_u)
    if rate is not None and rate > 0:
        return amount * rate, False
    fallback = _FX_FALLBACK_USD_PER_CCY.get(ccy_u)
    if fallback is not None and fallback > 0:
        return amount * fallback, True
    # Unknown currency — keep the local value unconverted so downstream
    # consumers see *something* rather than nothing; flag as fallback
    # so confidence drops.
    return amount, True


# ── Fact extraction ─────────────────────────────────────────────────────


def _unit_entries_by_currency(
    facts: dict[str, Any], taxonomy: str, tag: str,
) -> dict[str, list[dict[str, Any]]]:
    """Return the ``units`` map for a (taxonomy, tag) pair.

    The XBRL Company Facts schema is
    ``facts[taxonomy][tag].units[{currency}]`` — e.g. ``units.USD``,
    ``units.EUR``, ``units.GBP``. We return the full dict so callers can
    pick the best currency key.
    """
    try:
        units = (
            facts.get("facts", {})
            .get(taxonomy, {})
            .get(tag, {})
            .get("units", {})
        )
    except AttributeError:
        return {}
    if not isinstance(units, dict):
        return {}
    # Only currency-like keys — skip "shares", "pure", "USD/shares" etc.
    out: dict[str, list[dict[str, Any]]] = {}
    for ukey, entries in units.items():
        if not isinstance(entries, list):
            continue
        u = str(ukey).strip().upper()
        # Accept 3-letter ISO codes only.
        if len(u) != 3 or not u.isalpha():
            continue
        out[u] = entries
    return out


def _pick_currency(units_by_ccy: dict[str, list[dict[str, Any]]]) -> str | None:
    """Pick the best currency key from a units dict.

    Priority: USD > preferred list > whatever's there alphabetically.
    """
    if not units_by_ccy:
        return None
    if "USD" in units_by_ccy:
        return "USD"
    for ccy in _PREFERRED_CURRENCIES:
        if ccy in units_by_ccy:
            return ccy
    # Deterministic fallback.
    return sorted(units_by_ccy.keys())[0]


def _extract_entries(
    facts: dict[str, Any], tag: str,
) -> tuple[list[dict[str, Any]], str, str] | tuple[None, None, None]:
    """Find entries for a tag across us-gaap then ifrs-full taxonomies.

    Returns ``(entries, taxonomy, currency)`` or ``(None, None, None)``
    if no currency-denominated entries exist under either taxonomy.
    Prefers us-gaap when both taxonomies have the same tag.
    """
    for taxonomy in ("us-gaap", "ifrs-full"):
        units_by_ccy = _unit_entries_by_currency(facts, taxonomy, tag)
        ccy = _pick_currency(units_by_ccy)
        if ccy is None:
            continue
        entries = units_by_ccy.get(ccy) or []
        if entries:
            return entries, taxonomy, ccy
    return None, None, None


def _pick_period_type(start: date, end: date) -> str | None:
    """Classify a reported duration, never its containing filing's form/fp.

    Inclusive bounds admit calendar quarters/years and 52/53-week fiscal
    calendars (including 14-week quarters). Other durations, including
    six-/nine-month YTD and transition periods, are unsupported here. Do not
    divide cumulative values or infer an unreported standalone quarter.
    """
    days = (end - start).days + 1
    if 80 <= days <= 100:
        return "quarter"
    if 350 <= days <= 380:
        return "annual"
    return None


def _normalize_entry(entry: dict[str, Any]) -> dict[str, Any] | None:
    """Validate duration and filing provenance for a monetary flow fact.

    ``fp`` describes the containing filing, not necessarily this fact's fiscal
    quarter. Keep it only as source metadata. Instant facts, unsupported
    durations, and facts without traceable filing/date metadata are omitted.
    """
    form = str(entry.get("form") or "")
    if form not in _ANNUAL_FORMS | _QUARTER_FORMS:
        return None
    try:
        start = date.fromisoformat(str(entry.get("start") or ""))
        end = date.fromisoformat(str(entry.get("end") or ""))
        filed = date.fromisoformat(str(entry.get("filed") or ""))
    except ValueError:
        return None
    period_type = _pick_period_type(start, end)
    accession = str(entry.get("accn") or "")
    if (period_type is None or filed < end
            or not re.fullmatch(r"[0-9]{10}-[0-9]{2}-[0-9]{6}", accession)):
        return None
    fp_label = str(entry.get("fp") or "")
    return {
        "period_start": start,
        "fiscal_period": end,
        "period_type": period_type,
        "filed_date": filed,
        "accession": accession,
        "source_filing": (
            f"{form} {_PERIOD_SOURCE_MARKER} filing_fp={fp_label or 'unknown'} "
            f"accn={accession} filed={filed.isoformat()} "
            f"period={start.isoformat()}/{end.isoformat()}"
        ),
    }


def _fact_amount(entry: dict[str, Any]) -> float | None:
    """Retain the existing flow-magnitude convention, rejecting invalid values."""
    value = entry.get("val")
    if value is None or isinstance(value, bool):
        return None
    try:
        amount = abs(float(value))
    except (TypeError, ValueError, OverflowError):
        return None
    return amount if math.isfinite(amount) else None


def _select_flow_rows(candidates: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Select one current fact per end/type, without input-order tie breaking.

    Tag preference is preserved, then the latest filed date wins. If equally
    ranked facts disagree on duration, currency or amount, omit that period
    rather than inventing a preference. A different form/fp is not a second
    economic period. This is a current normalized snapshot, not a PIT archive.
    """
    groups: dict[tuple[date, str], list[dict[str, Any]]] = {}
    for row in candidates:
        groups.setdefault((row["fiscal_period"], row["period_type"]), []).append(row)
    out: list[dict[str, Any]] = []
    for key in sorted(groups):
        group = groups[key]
        rank = max((r["_tag_priority"], r["filed_date"]) for r in group)
        best = [r for r in group if (r["_tag_priority"], r["filed_date"]) == rank]
        if any(r.get("_unavailable") for r in best):
            log.warning("SEC_XBRL: incomplete/conflicting {f} facts for {p}; omitted",
                        f=best[0]["flow_type"], p=key[0])
            continue
        contexts = {(r["period_start"], r["currency"], r["amount_local"])
                    for r in best}
        if len(contexts) != 1:
            log.warning("SEC_XBRL: conflicting {f} facts for {p}; omitted",
                        f=best[0]["flow_type"], p=key[0])
            continue
        # Equal values and contexts are duplicates; provenance selection is
        # deterministic even when Company Facts changes its array order.
        row = dict(max(best, key=lambda r: r["source_filing"]))
        row.pop("_tag_priority")
        out.append(row)
    return out


def _iter_tagged_entries(
    facts: dict[str, Any],
    candidate_tags: list[str],
    taxonomy: str,
) -> list[tuple[int, str, str, dict[str, Any]]]:
    """Yield ``(tag_priority, tag, currency, entry)`` tuples for a tag list.

    For each candidate tag we call ``_extract_entries`` which picks the
    best currency key for THAT tag's ``units`` dict independently.
    Different tags on the same company may resolve to different
    currencies (e.g. IFRS tags → EUR for a eurozone issuer).
    """
    out: list[tuple[int, str, str, dict[str, Any]]] = []
    for tag_priority, tag in enumerate(candidate_tags):
        entries, resolved_taxonomy, currency = _extract_entries(facts, tag)
        if not entries or resolved_taxonomy != taxonomy:
            continue
        for entry in entries:
            out.append((tag_priority, tag, currency or "USD", entry))
    return out


def _collect_simple_flow(
    facts: dict[str, Any],
    flow_type: str,
    direction: str,
    usgaap_tags: list[str],
    ifrs_tags: list[str],
    fx_rates: dict[str, float],
) -> list[dict[str, Any]]:
    """Collect only supported, explicitly dated monetary flow contexts.

    Prefer us-gaap then IFRS. Retain exact duration, filing and tag provenance
    in ``source_filing`` so the existing writer persists it without a schema
    change. YTD-only cash-flow facts remain missing, never quarterly guesses.
    """
    for taxonomy, tags in (("us-gaap", usgaap_tags), ("ifrs-full", ifrs_tags)):
        candidates: list[dict[str, Any]] = []
        for priority, tag, currency, entry in _iter_tagged_entries(facts, tags, taxonomy):
            normalized = _normalize_entry(entry)
            amount_local = _fact_amount(entry)
            if normalized is None:
                continue
            if amount_local is None:
                candidates.append({
                    **normalized, "flow_type": flow_type,
                    "_tag_priority": priority, "_unavailable": True,
                })
                continue
            amount_usd, used_fallback = _convert_to_usd(amount_local, currency, fx_rates)
            if not math.isfinite(amount_usd):
                continue
            candidates.append({
                **normalized,
                "flow_type": flow_type,
                "direction": direction,
                "amount_usd": amount_usd,
                "amount_local": amount_local,
                "currency": currency,
                "confidence": "estimated" if used_fallback else "confirmed",
                "source_filing": f"{normalized['source_filing']} tag={taxonomy}:{tag}",
                "xbrl_tag": tag,
                "taxonomy": taxonomy,
                "_tag_priority": priority,
            })
        if candidates:
            # Conflicting preferred-taxonomy facts do not license a fallback.
            return _select_flow_rows(candidates)
    return []


def _debt_context(normalized: dict[str, Any]) -> tuple[Any, ...]:
    """Both operands must describe the same interval in the same filing."""
    return (normalized["period_start"], normalized["fiscal_period"],
            normalized["period_type"], normalized["accession"],
            normalized["filed_date"])


def _collect_net_debt_issuance_one(
    facts: dict[str, Any],
    proceeds_tag: str,
    repay_tag: str,
    fx_rates: dict[str, float],
) -> list[dict[str, Any]]:
    """Net debt only when both reported operands share period/filing/unit.

    Absence of a matching repayment is unknown, not zero. A reported zero is
    valid. Do not subtract YTD repayments from quarterly proceeds, or combine
    values from different filings, currencies or taxonomies.
    """
    p_entries, p_tax, p_ccy = _extract_entries(facts, proceeds_tag)
    r_entries, r_tax, r_ccy = _extract_entries(facts, repay_tag)
    if not p_entries and not r_entries:
        return []
    if p_entries and r_entries and (p_tax != r_tax or p_ccy != r_ccy):
        return []
    taxonomy, currency = p_tax or r_tax, p_ccy or r_ccy
    contexts: dict[tuple[Any, ...], dict[str, Any]] = {}
    # Use the union, not just proceeds: repayment-only amendments and invalid
    # operands must be able to block an older positive result symmetrically.
    for side, entries in (("proceeds", p_entries), ("repayments", r_entries)):
        for entry in entries or []:
            normalized = _normalize_entry(entry)
            if normalized is None:
                continue
            context = contexts.setdefault(_debt_context(normalized), {
                "normalized": normalized, "proceeds": set(), "repayments": set(),
                "invalid": False,
            })
            if normalized["source_filing"] > context["normalized"]["source_filing"]:
                context["normalized"] = normalized
            amount = _fact_amount(entry)
            if amount is None:
                context["invalid"] = True
            else:
                context[side].add(amount)

    candidates: list[dict[str, Any]] = []
    for context in contexts.values():
        normalized = context["normalized"]
        if (context["invalid"] or len(context["proceeds"]) != 1
                or len(context["repayments"]) != 1):
            candidates.append({
                **normalized, "flow_type": "debt_issuance",
                "_tag_priority": 0, "_unavailable": True,
            })
            continue
        net_local = next(iter(context["proceeds"])) - next(iter(context["repayments"]))
        net_usd, used_fallback = _convert_to_usd(net_local, currency, fx_rates)
        if not math.isfinite(net_usd):
            candidates.append({
                **normalized, "flow_type": "debt_issuance",
                "_tag_priority": 0, "_unavailable": True,
            })
            continue
        tag = f"{proceeds_tag}-{repay_tag}"
        candidates.append({
            **normalized,
            "flow_type": "debt_issuance",
            "direction": "in",
            "amount_usd": net_usd,
            "amount_local": net_local,
            "currency": currency,
            "confidence": "estimated" if used_fallback else "confirmed",
            "source_filing": f"{normalized['source_filing']} tag={taxonomy}:{tag}",
            "xbrl_tag": tag,
            "taxonomy": taxonomy,
            "_tag_priority": 0,
        })
    # Resolve contradictory/current facts before filtering the positive-inflow
    # view: a newer zero/negative net must not resurrect an older positive one.
    return [row for row in _select_flow_rows(candidates) if row["amount_local"] > 0]


def _collect_net_debt_issuance(
    facts: dict[str, Any],
    fx_rates: dict[str, float],
) -> list[dict[str, Any]]:
    """Net debt issuance, trying us-gaap then ifrs-full."""
    # An unavailable or nonpositive preferred-taxonomy result is not
    # permission to replace it with a contradictory fallback inflow.
    if (_extract_entries(facts, _DEBT_PROCEEDS_TAG)[0]
            or _extract_entries(facts, _DEBT_REPAY_TAG)[0]):
        return _collect_net_debt_issuance_one(
            facts, _DEBT_PROCEEDS_TAG, _DEBT_REPAY_TAG, fx_rates,
        )
    return _collect_net_debt_issuance_one(
        facts, _IFRS_DEBT_PROCEEDS_TAG, _IFRS_DEBT_REPAY_TAG, fx_rates,
    )


def _collect_all_flows(
    facts: dict[str, Any],
    fx_rates: dict[str, float],
) -> list[dict[str, Any]]:
    """Return all flow-row dicts for a single company's facts payload."""
    out: list[dict[str, Any]] = []
    for spec in _FLOW_MAPPINGS:
        ifrs_tags = _IFRS_TAG_MAP.get(spec["flow_type"], [])
        out.extend(
            _collect_simple_flow(
                facts,
                flow_type=spec["flow_type"],
                direction=spec["direction"],
                usgaap_tags=spec["tags"],
                ifrs_tags=ifrs_tags,
                fx_rates=fx_rates,
            )
        )
    out.extend(_collect_net_debt_issuance(facts, fx_rates))
    return out


# ── DB writer ───────────────────────────────────────────────────────────


# For an emitted duration-validated row, replace earlier validated sources for
# the same actor/end/type/flow/NULL-counterparty key, even after accession/tag
# changes. The marker must be the second token after a recognized form; legacy
# unmarked rows are not swept. This is NOT a complete snapshot replacement:
# omitted/withdrawn/nonpositive revisions still need controlled reconciliation.
# Historical repair and rollup invalidation remain prerequisites for rollout.
# Otherwise deletes the exact (actor, fp, period_type, flow_type, source_filing)
# row with NULL counterparty *before* insert, so re-runs never create
# duplicates even though PG treats NULL as distinct in UNIQUE keys.
# Migration 0024 ALSO rebuilds the UNIQUE key with NULLS NOT DISTINCT,
# which makes this delete strictly a belt-and-braces measure — but it's
# cheap and keeps the writer correct on older DBs that haven't applied
# 0024 yet.
_DELETE_BEFORE_INSERT_SQL = text(
    """
    DELETE FROM capital_flows
    WHERE actor_id = :actor_id
      AND fiscal_period = :fiscal_period
      AND period_type = :period_type
      AND flow_type = :flow_type
      AND counterparty_id IS NULL
      AND (
          source_filing = :source_filing
          OR (
              :replace_validated
              AND split_part(source_filing, ' ', 1) IN (
                  '10-K', '10-K/A', '10-Q', '10-Q/A', '20-F', '20-F/A',
                  '40-F', '40-F/A', '6-K', '6-K/A'
              )
              AND split_part(source_filing, ' ', 2) = :validated_marker
          )
      )
    """
)

# Plain INSERT with no ON CONFLICT — the writer runs a DELETE first
# which guarantees there's no existing row to collide with. We
# deliberately skip ON CONFLICT because the original migration 0021
# unique constraint has ``counterparty_id`` in its key list and PG<15
# treats NULLs as DISTINCT, which means ON CONFLICT can never match a
# NULL counterparty row and silently inserts duplicates. Migration
# 0024 adds a functional unique index on
# ``COALESCE(NULLIF(counterparty_id, ''), '__none__')`` that does
# enforce uniqueness — but pointing ``ON CONFLICT`` at an expression-
# based index requires repeating the expression in the target clause
# (PG14 doesn't let you name the index), which is brittle. DELETE then
# INSERT is simpler and equally correct.
_INSERT_SQL = text(
    """
    INSERT INTO capital_flows (
        actor_id, fiscal_period, period_type, flow_type, direction,
        amount_usd, counterparty_id, source_filing, confidence,
        currency, as_of
    ) VALUES (
        :actor_id, :fiscal_period, :period_type, :flow_type, :direction,
        :amount_usd, NULL, :source_filing, :confidence,
        :currency, NOW()
    )
    """
)


def _write_rows(
    engine: Engine,
    actor_id: str,
    rows: list[dict[str, Any]],
) -> int:
    """Upsert rows into capital_flows. Returns number written.

    Strategy: replace the emitted validated economic key (or, for legacy
    callers, only the exact source key) with NULL counterparty, then INSERT. This is
    necessary because the original migration 0021 unique index treats
    NULLs as DISTINCT, so ON CONFLICT can't match NULL counterparties.
    Current schema is required; any SQL failure rolls back the transaction.
    Normal ingestion uses the immutable snapshot writer instead.
    """
    if not rows:
        return 0
    with engine.begin() as conn:
        for r in rows:
            params = {
                "actor_id": actor_id, "fiscal_period": r["fiscal_period"],
                "period_type": r["period_type"], "flow_type": r["flow_type"],
                "direction": r["direction"], "amount_usd": r["amount_usd"],
                "source_filing": r["source_filing"],
                "confidence": r.get("confidence") or "confirmed",
                "currency": r.get("currency") or "USD",
            }
            parts = params["source_filing"].split(" ", 2)
            conn.execute(_DELETE_BEFORE_INSERT_SQL, {
                **params,
                "replace_validated": (len(parts) >= 2 and parts[0] in _ANNUAL_FORMS | _QUARTER_FORMS
                                      and parts[1] == _PERIOD_SOURCE_MARKER),
                "validated_marker": _PERIOD_SOURCE_MARKER,
            })
            # Current schema is required. Do not catch SQL failures inside a
            # transaction or retry on an already-aborted PostgreSQL connection.
            conn.execute(_INSERT_SQL, params)
    return len(rows)



# ── Checkpoint ──────────────────────────────────────────────────────────


def _load_checkpoint() -> dict[str, Any]:
    """Load /tmp checkpoint. Returns empty dict if missing/corrupt."""
    if not _CHECKPOINT_PATH.exists():
        return {}
    try:
        return json.loads(_CHECKPOINT_PATH.read_text())
    except (OSError, ValueError) as exc:
        log.warning("checkpoint load failed: {e}", e=str(exc))
        return {}


def _save_checkpoint(
    completed: list[str], last_ticker: str, total_rows: int, attempted: list[str],
    deferred: list[str] | None = None,
) -> None:
    """Atomically write checkpoint to /tmp."""
    from ingestion.altdata.sec_financial_snapshots import NORMALIZER_VERSION

    payload = {
        "normalizer_version": NORMALIZER_VERSION,
        "last_ticker": last_ticker,
        "completed": completed,
        "attempted": attempted,
        "deferred": deferred or [],
        "total_rows": total_rows,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    try:
        tmp_path = _CHECKPOINT_PATH.with_suffix(".tmp")
        tmp_path.write_text(json.dumps(payload))
        os.replace(tmp_path, _CHECKPOINT_PATH)
    except OSError as exc:
        log.warning("checkpoint save failed: {e}", e=str(exc))


# ── Main runner ─────────────────────────────────────────────────────────


class SECXBRLFinancialsPuller:
    """Pulls SEC XBRL Company Facts and writes capital_flows rows.

    Attributes:
        engine: SQLAlchemy engine connected to griddb.
    """

    SOURCE_NAME: str = "SEC_XBRL_FINANCIALS"

    def __init__(self, db_engine: Engine) -> None:
        """Initialise the puller.

        Parameters:
            db_engine: SQLAlchemy engine connected to the GRID database.
        """
        self.engine = db_engine

    def pull_all(
        self,
        limit: int | None = None,
        resume: bool = True,
        tickers: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Pull XBRL Company Facts for SECTOR_MAP tickers.

        Parameters:
            limit: Maximum tickers to process this invocation (None = all).
            resume: If True, resume the current attempt sweep. Successful and
                failed attempts are distinct; every issuer is retried on the
                next sweep. Set False to force a new sweep.
            tickers: If provided, restrict the universe to these tickers
                only (case-insensitive). Useful for targeted re-runs of
                foreign-issuer IFRS filers.

        Returns:
            List of per-ticker result dicts.
        """
        start_ts = time.monotonic()

        universe = _sector_map_tickers()
        if not universe:
            log.error("SEC_XBRL: empty universe — aborting")
            return [{"status": "FAILED", "error": "empty universe"}]

        if tickers:
            allowed = {t.strip().upper() for t in tickers if t.strip()}
            universe_set = set(universe)
            # Make sure any explicit tickers not in SECTOR_MAP still get
            # pulled (e.g. NSRGY, HEINY — ADRs that may not be in the
            # canonical sector map).
            base = [t for t in universe if t in allowed]
            extras = sorted(allowed - universe_set)
            universe = base + extras

        from ingestion.altdata.sec_financial_snapshots import (
            NORMALIZER_VERSION, FlowDurationRefusal, prepare_snapshot,
        )
        from store.sec_financial_snapshots import write_snapshot

        checkpoint = _load_checkpoint() if resume else {}
        if checkpoint.get("normalizer_version") != NORMALIZER_VERSION:
            checkpoint = {}
        already_done: set[str] = set(checkpoint.get("completed") or [])
        already_attempted: set[str] = set(checkpoint.get("attempted") or already_done)
        if set(universe).issubset(already_attempted):
            # Failed issuers must not freeze successful issuers indefinitely.
            # Start another sweep after every issuer was attempted, not only
            # after every issuer succeeded. Failure never means completion.
            checkpoint, already_done, already_attempted = {}, set(), set()
        total_rows_before: int = int(checkpoint.get("total_rows") or 0)
        # Issuers that already have a stored snapshot, with its CIK: one of them
        # missing from the SEC ticker file (rename, delisting, a truncated file)
        # is still that company. None = the heads could not be read, so no
        # CIK-less symbol can be classified this run.
        stored_ciks = _stored_snapshot_ciks(self.engine)
        # Symbols a run could not classify (heads unreadable): neither attempted
        # nor retried ahead of the rest of the sweep, so a degraded heads read
        # cannot make bounded runs revisit the same window forever. They are
        # retried once every other symbol of the sweep has been attempted.
        deferred: set[str] = set(checkpoint.get("deferred") or [])
        pending = [t for t in universe if t not in already_attempted]
        if stored_ciks is not None or (pending and deferred and all(t in deferred for t in pending)):
            # The heads are readable again (the reason for the deferral is gone), or
            # only deferred symbols remain: retry them now.
            deferred = set()
        carried = frozenset(deferred)        # still deferred from earlier runs; skipped this run

        # Pre-load FX rates once so every ticker's facts can convert
        # non-USD amounts to USD without a DB hit per row.
        fx_rates = _load_fx_rates(self.engine)
        log.info(
            "SEC_XBRL: FX rates loaded for {n} currencies ({c})",
            n=len(fx_rates),
            c=",".join(sorted(fx_rates.keys())),
        )

        cik_map = _fetch_ticker_to_cik_map()
        if not cik_map:
            log.error("SEC_XBRL: CIK map empty — aborting")
            return [{"status": "FAILED", "error": "cik map empty"}]

        # Small courtesy delay after the first SEC call.
        time.sleep(_RATE_LIMIT_DELAY_SECS)

        results: list[dict[str, Any]] = []
        processed = 0
        rows_this_run = 0
        tolerated_total = 0
        stray_points_total = 0
        no_cik_tickers: list[str] = []
        unproven_issuers: list[str] = []
        refused_by_design: list[str] = []
        found_without_sec_file: dict[str, list[str]] = {}
        coverage_unavailable = 0
        completed_list: list[str] = sorted(already_done)
        attempted_list: list[str] = sorted(already_attempted)

        def record_attempt(ticker: str, *, success: bool = False) -> None:
            attempted_list.append(ticker)
            if success:
                completed_list.append(ticker)
            _save_checkpoint(completed_list.copy(), ticker, total_rows_before + rows_this_run,
                             attempted_list.copy(), deferred=sorted(deferred))

        for ticker in universe:
            if limit is not None and processed >= limit:
                log.info("SEC_XBRL: limit {n} reached — stopping", n=limit)
                break
            if time.monotonic() - start_ts > _MAX_RUNTIME_SECS:
                log.warning("SEC_XBRL: runtime cap reached — stopping")
                break

            if ticker in already_attempted or ticker in deferred:
                continue

            actor_id = ticker.lower()
            issuer = find_issuer(ticker, cik_map, stored_ciks)
            if issuer is None:
                processed += 1
                if stored_ciks is None:
                    # Unknown, not "never filed": a visible failed item, NOT
                    # recorded as attempted, and deferred behind the rest of the
                    # sweep so it is retried without starving later issuers.
                    log.warning("SEC_XBRL: {t} has no CIK and the stored snapshot heads are unreadable — deferred", t=ticker)
                    coverage_unavailable += 1
                    deferred.add(ticker)
                    _save_checkpoint(completed_list.copy(), ticker, total_rows_before + rows_this_run,
                                     attempted_list.copy(), deferred=sorted(deferred))
                    results.append({
                        "ticker": ticker, "status": "FAILED", "rows": 0,
                        "error": "coverage check unavailable: stored snapshot heads could not be read; retried later in the sweep",
                    })
                    continue
                if ticker in cik_map:
                    # Renamed, acquired, delisted or foreign in GRID's records, but
                    # listed by SEC: possibly for another company, so nothing is pulled.
                    log.warning("SEC_XBRL: {t} is not a current US ticker of its company and SEC lists it for CIK {c}; "
                                "no proof that it is the same one — skip", t=ticker, c=cik_map[ticker])
                    unproven_issuers.append(ticker)
                    results.append({
                        "ticker": ticker, "status": "NO_DATA", "reason": "UNPROVEN_ISSUER", "rows": 0,
                    })
                    record_attempt(ticker)
                    continue
                log.info("SEC_XBRL: {t} has no CIK — skip", t=ticker)
                no_cik_tickers.append(ticker)
                # NO_DATA is the pullers' "checked, nothing to fetch" leaf
                # that the outcome classifier already counts as a checked
                # item (ingestion/smart_scheduler.py); ``reason`` keeps the
                # specific cause. It used to be a status of its own,
                # NO_CIK, which the classifier logged as an item failure.
                results.append({
                    "ticker": ticker, "status": "NO_DATA", "reason": "NO_CIK", "rows": 0,
                })
                record_attempt(ticker)
                continue

            cik_padded = issuer.cik
            if issuer.basis != SEC_FILE:
                found_without_sec_file.setdefault(issuer.basis, []).append(ticker)
            captured = _fetch_company_facts_response(cik_padded)
            time.sleep(_RATE_LIMIT_DELAY_SECS)
            processed += 1
            if captured is None:
                results.append({
                    "ticker": ticker, "status": "FAILED", "rows": 0,
                    "error": "No successful complete SEC response; prior projection retained",
                })
                record_attempt(ticker)
                continue
            try:
                prepare_args = dict(
                    source_body=captured[0], actor_id=actor_id, cik=cik_padded,
                    request_started_at=captured[1], received_at=captured[2], fx_rates=fx_rates,
                )
                try:
                    snapshot = prepare_snapshot(**prepare_args)
                except ValueError as first_refusal:
                    if str(first_refusal) != "Invalid mapped financial-flow duration":
                        raise
                    # A recent start-less point may be an event-dated stray, which only
                    # independent report-period evidence can show: ask EDGAR submissions
                    # (reportDate by accession) and retry once. Unavailable => refuse.
                    evidence = _fetch_report_dates(cik_padded)
                    time.sleep(_RATE_LIMIT_DELAY_SECS)
                    if not evidence or not evidence.dates:
                        raise
                    snapshot = prepare_snapshot(**prepare_args, report_dates=evidence.dates)
                    if snapshot.report_dates:
                        snapshot = dataclasses.replace(
                            snapshot, report_date_source=(evidence.url, evidence.sha256, evidence.received_at),
                            report_date_source_body=evidence.body)
                outcome = write_snapshot(self.engine, snapshot)
                if outcome["status"] == "rejected_revision_regression":
                    raise ValueError("New capture regressed an existing filed revision; projection retained")
                if outcome["status"] == "rejected_stray_would_remove_rows":
                    raise ValueError("A tolerated start-less point would remove stored periods; projection retained")
            except FlowDurationRefusal as exc:
                if not exc.by_design:
                    log.warning("SEC_XBRL: {t} snapshot not admitted: {e} ({s})", t=ticker, e=exc,
                                s=", ".join(sorted(exc.shapes)))
                    results.append({"ticker": ticker, "status": "FAILED", "rows": 0, "error": str(exc),
                                    "refusal_shapes": sorted(exc.shapes)})
                    record_attempt(ticker)
                    continue
                # Refused on purpose, with the evidence in hand: a forward-dated entry, or a
                # start-less point that may stand in for a reporting period (owner, 2026-11-28:
                # such a run is not partial, real failures stay visible). The prior projection
                # is retained and nothing is written. Reported as its own checked item, never as
                # SUCCESS and never checkpointed complete; the SUMMARY and the log name the issuer.
                refused_by_design.append(ticker)
                log.warning("SEC_XBRL: {t} refused by design, prior projection retained: {p}", t=ticker,
                            p="; ".join(f"{sh} {tag} end {end} {accn}" for sh, _tx, tag, end, accn in exc.entries[:5]))
                results.append({"ticker": ticker, "status": "NO_DATA", "reason": "REFUSED_BY_DESIGN", "rows": 0,
                                "refusal_shapes": sorted(exc.shapes),
                                "refused_entries": [list(e) for e in exc.entries[:10]]})
                record_attempt(ticker)
                continue
            except Exception as exc:
                # The transactional writer already rolled back any SQL failure.
                # Never checkpoint failed admission as a completed ticker.
                reason = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
                log.warning("SEC_XBRL: {t} snapshot not admitted: {e}", t=ticker, e=reason)
                results.append({"ticker": ticker, "status": "FAILED", "rows": 0,
                                "error": reason})
                record_attempt(ticker)
                continue
            written = outcome["rows_written"]
            rows_this_run += written
            results.append({
                "ticker": ticker, "cik": cik_padded, "cik_basis": issuer.basis, "status": "SUCCESS", "rows": written,
                "candidates": len(snapshot.rows), "snapshot_id": snapshot.snapshot_id,
                "snapshot_status": outcome["status"], "rows_removed": outcome.get("rows_removed", 0),
                "tolerated_legacy_entries": snapshot.tolerated_legacy_entries,
            })
            tolerated_total += snapshot.tolerated_legacy_entries
            if snapshot.tolerated_stray_points:
                stray_points_total += len(snapshot.tolerated_stray_points)
                log.info("SEC_XBRL: {t} tolerated {n} stray start-less point(s) (EDGAR reportDate {d}): {p}",
                         t=ticker, n=len(snapshot.tolerated_stray_points),
                         d=", ".join(f"{a} {r}" for a, r in snapshot.report_dates[:5]),
                         p="; ".join(f"{tag} end {end} {accn}" for tag, end, accn in snapshot.tolerated_stray_points[:5]))
            record_attempt(ticker, success=True)

        if carried:
            # Deferred coverage from earlier runs is still unresolved and was skipped
            # this run so later symbols could make progress. It must not read as a
            # clean run: one explicit incomplete item carries the count (the
            # scheduler classifies per item and ignores SUMMARY counts).
            log.warning("SEC_XBRL: {n} symbol(s) deferred by earlier runs are still unresolved", n=len(carried))
            results.append({
                "status": "FAILED", "rows": 0,
                "error": (f"coverage incomplete: {len(carried)} symbol(s) deferred because the stored snapshot "
                          "heads were unreadable are still unresolved"),
            })

        elapsed = time.monotonic() - start_ts
        log.info(
            "SEC_XBRL complete — {p} tickers, {r} rows, {t} unusable legacy entries tolerated, "
            "{n} without a CIK, {c} found without the SEC ticker file, {b} refused by design ({bt}), {e:.1f}s",
            p=processed, r=rows_this_run, t=tolerated_total, n=len(no_cik_tickers),
            c=sum(map(len, found_without_sec_file.values())),
            b=len(refused_by_design), bt=", ".join(refused_by_design[:20]) or "none", e=elapsed,
        )
        results.append({
            "status": "SUMMARY",
            "tickers_processed": processed,
            "rows_written": rows_this_run,
            "tolerated_legacy_entries": tolerated_total,
            "tolerated_stray_points": stray_points_total,
            "no_cik": len(no_cik_tickers),
            "no_cik_tickers": no_cik_tickers[:50],
            "unproven_issuer_tickers": unproven_issuers[:50],
            # How each company outside SEC's ticker file was found.
            "found_without_sec_file": found_without_sec_file,
            "refused_by_design": len(refused_by_design),
            "refused_by_design_tickers": refused_by_design[:50],
            "coverage_check_unavailable": coverage_unavailable,      # new this run
            "coverage_deferred_outstanding": len(carried),           # carried from earlier runs
            "elapsed_seconds": round(elapsed, 1),
        })
        return results


if __name__ == "__main__":
    from db import get_engine

    puller = SECXBRLFinancialsPuller(db_engine=get_engine())
    out = puller.pull_all(limit=5)
    for r in out:
        print(r)
