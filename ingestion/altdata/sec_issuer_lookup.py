"""Find a ticker's SEC company number (CIK) after it left SEC's ticker file.

SEC's file lists present tickers only. A company that was bought, delisted or
renamed disappears from it, while its filings stay available under its CIK. The
financials puller used that file alone, so 31 companies could never get verified
data and 7 with stored snapshots failed every sweep as "CIK lost" (GRID #1959).
"""
from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import date
from functools import lru_cache
from pathlib import Path
from typing import Any, NamedTuple

import yaml

_FORMER_TICKERS_PATH = Path(__file__).with_name("sec_former_tickers.yaml")

REVIEWED = "reviewed_filing"
SUCCESSOR = "successor_ticker"
SEC_FILE = "sec_ticker_file"
STORED = "stored_snapshot"


class Issuer(NamedTuple):
    """A CIK and where it came from."""
    cik: str
    basis: str


def load_former_tickers(path: Path = _FORMER_TICKERS_PATH) -> dict[str, dict[str, Any]]:
    """Read and check the reviewed file. A malformed entry is an error, never skipped."""
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    entries = doc.get("FORMER_TICKERS") if isinstance(doc, dict) else None
    if not isinstance(entries, dict):
        raise ValueError(f"{path.name}: missing top-level mapping 'FORMER_TICKERS'")
    tables = doc.get("SEC_TABLES")
    if not isinstance(tables, dict) or not all(re.fullmatch(r"[0-9a-f]{64}", str(h)) for h in tables.values()):
        raise ValueError(f"{path.name}: 'SEC_TABLES' needs the sha256 of each table that was read")
    for ticker, entry in entries.items():
        ok = (
            isinstance(ticker, str) and ticker == ticker.strip().upper()
            and isinstance(entry, dict)
            and re.fullmatch(r"\d{10}", str(entry.get("cik"))) and isinstance(entry["cik"], str)
            and int(entry["cik"]) > 0
            and entry.get("name")
            and re.fullmatch(r"\d{10}-\d{2}-\d{6}", str(entry.get("form4")))
            and isinstance(entry.get("filed"), date)
        )
        if not ok:
            raise ValueError(f"{path.name}: {ticker}: needs cik (10 digits, quoted), name, form4 and filed")
        filed = entry["filed"]
        if f"{filed.year}q{(filed.month + 2) // 3}" not in tables:
            raise ValueError(f"{path.name}: {ticker}: the SEC table of its filing quarter is not in SEC_TABLES")
    ciks = [entry["cik"] for entry in entries.values()]
    if len(set(ciks)) != len(ciks):
        raise ValueError(f"{path.name}: two tickers share a cik")
    return entries


@lru_cache(maxsize=1)
def former_tickers() -> Mapping[str, dict[str, Any]]:
    return load_former_tickers()


def find_issuer(
    ticker: str, sec_file: Mapping[str, str], stored: Mapping[str, str] | None,
) -> Issuer | None:
    """The company behind ``ticker``, or None when nothing proves one.

    ``sec_file``: SEC's ticker to CIK. ``stored``: lower-case ticker to the CIK
    of its stored snapshot, or None when that could not be read.

    A symbol with a recorded status (renamed, acquired, delisted, or a foreign
    listing) can belong to another company in SEC's file, so the file alone
    proves nothing for it. It needs a reviewed entry, its recorded successor or its stored snapshot.
    """
    from analysis.sector_map import TICKER_STATUS, price_ticker

    entry = former_tickers().get(ticker)
    if entry is not None:
        return Issuer(entry["cik"], REVIEWED)
    status = (TICKER_STATUS.get(ticker) or {}).get("status")
    if status == "renamed":
        cik = sec_file.get(price_ticker(ticker) or "")
        if cik:
            return Issuer(cik, SUCCESSOR)
    elif status is None and sec_file.get(ticker):
        return Issuer(sec_file[ticker], SEC_FILE)
    stored_cik = (stored or {}).get(ticker.lower())
    return Issuer(stored_cik, STORED) if stored_cik else None
