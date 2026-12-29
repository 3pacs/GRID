"""Read the stored 13F quarters again into a side table, and compare the two.

Why
---
Every ``sec_13f_live`` row in ``institutional_holdings`` was written before the
December 2026 reader fixes, and a stored quarter is not read again. A read-only
count on 2026-12-25 found about 292,000 of 1,659,107 rows in filer-quarters
whose median value is under $1 a share, which suggests thousands stored as
dollars. Option lines were added into shares, and a quarter with an amendment
may hold the amendment alone. The last two leave no trace in the table, so only
the filings can answer.

What it does
------------
For each quarter stored now, the filing (settled with its amendments by the live
writer's own rules) is read again and its rows go to
``institutional_holdings_rebuild``. What happened to the quarter goes to
``institutional_holdings_rebuild_quarters``:

``read``       The rows come from filings read in full: as many lines as the cover
               page counts. A filing whose value unit is unsettled
               (``value_unit_13f``) gives rows without ``value_usd``. Such a row
               keeps what each filing states for it in ``reported_values``, by
               accession, so a unit settled later needs no new read.
``carried``    The filing is from before 13F tables were XML, so nothing here can
               read it. The stored rows are copied as they are. They are not
               verified: values, options and amendments may all be wrong.
``withheld``   No rows. The reason is recorded: amendments that do not settle, a
               quarter EDGAR no longer lists, a table that cannot be read.
``error``      No rows. The request failed; the next run tries it again.

``institutional_holdings`` is only ever read here, and nothing in GRID reads the
side table. Replacing the one with the other is a separate change, after someone
has looked at :meth:`HoldingsRebuild.compare`.
"""

from __future__ import annotations

import json
import time
from collections import Counter
from dataclasses import asdict, dataclass, field
from datetime import date
from typing import Any, Callable, Iterable

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

from ingestion.altdata import institutional_flows as _flows_13f
from ingestion.altdata import sec_13f_live as live
from ingestion.altdata.value_unit_13f import ValueUnit

# EDGAR took XML information tables only from 2013-05-20. A filing before that
# with no XML table is a text filing, not a broken one.
_XML_TABLES_SINCE = date(2013, 5, 20)

READ, CARRIED, WITHHELD, ERROR = "read", "carried", "withheld", "error"

_STORED_QUARTERS_SQL = text(
    "SELECT cik, report_date, COUNT(*) FROM institutional_holdings "
    "WHERE source = 'sec_13f_live' GROUP BY cik, report_date"
)
_DONE_QUARTERS_SQL = text(
    "SELECT cik, report_date FROM institutional_holdings_rebuild_quarters WHERE status <> 'error'"
)
_STORED_ROWS_SQL = text(
    "SELECT ticker, cusip, shares_held, value_usd, filed_date FROM institutional_holdings "
    "WHERE source = 'sec_13f_live' AND cik = :cik AND report_date = :report_date ORDER BY id"
)
_INSERT_ROW_SQL = text(
    "INSERT INTO institutional_holdings_rebuild "
    "(cik, holder_name, ticker, cusip, shares_held, value_usd, reported_values, report_date, filed_date) "
    "VALUES (:cik, :holder, :ticker, :cusip, :shares, :value, :reported, :report_date, :filed_date)"
)
_RECORD_QUARTER_SQL = text(
    "INSERT INTO institutional_holdings_rebuild_quarters "
    "(cik, report_date, status, reason, accession, form, filed_date, unit_evidence, rows_without_value, "
    " option_lines, unmatched_lines, rows_written, stored_rows) "
    "VALUES (:cik, :report_date, :status, :reason, :accession, :form, :filed_date, :unit_evidence, :rows_without_value, "
    " :option_lines, :unmatched_lines, :rows_written, :stored_rows) "
    "ON CONFLICT (cik, report_date) DO UPDATE SET "
    " status = EXCLUDED.status, reason = EXCLUDED.reason, accession = EXCLUDED.accession, form = EXCLUDED.form, "
    " filed_date = EXCLUDED.filed_date, unit_evidence = EXCLUDED.unit_evidence, "
    " rows_without_value = EXCLUDED.rows_without_value, option_lines = EXCLUDED.option_lines, "
    " unmatched_lines = EXCLUDED.unmatched_lines, rows_written = EXCLUDED.rows_written, "
    " stored_rows = EXCLUDED.stored_rows, rebuilt_at = CURRENT_TIMESTAMP"
)

# One line per ticker of every rebuilt quarter, on either side. A stored ticker
# can stand under two holder names of one CIK, so the stored side is not
# guaranteed to be one row; those lines are counted as they are.
_COMPARE_SQL = text(
    """
    WITH done AS (
        SELECT cik, report_date, status FROM institutional_holdings_rebuild_quarters
        WHERE status IN ('read', 'carried')
    ), stored AS (
        SELECT d.status, h.cik, h.report_date, h.ticker, h.shares_held, h.value_usd
        FROM institutional_holdings h
        JOIN done d ON d.cik = h.cik AND d.report_date = h.report_date
        WHERE h.source = 'sec_13f_live'
    ), rebuilt AS (
        SELECT d.status, r.cik, r.report_date, r.ticker, r.shares_held, r.value_usd
        FROM institutional_holdings_rebuild r
        JOIN done d ON d.cik = r.cik AND d.report_date = r.report_date
    )
    SELECT COALESCE(s.status, r.status) AS status,
           CASE WHEN r.ticker IS NULL THEN 'only stored'
                WHEN s.ticker IS NULL THEN 'only rebuilt'
                WHEN COALESCE(s.shares_held, 0) <> COALESCE(r.shares_held, 0) THEN 'shares differ'
                ELSE 'same shares' END AS shares,
           CASE WHEN r.ticker IS NULL OR s.ticker IS NULL THEN '-'
                WHEN s.value_usd IS NULL AND r.value_usd IS NULL THEN 'same value'
                WHEN s.value_usd IS NULL OR r.value_usd IS NULL THEN 'one value unknown'
                WHEN ABS(r.value_usd - s.value_usd) <= 0.01 * ABS(s.value_usd) THEN 'same value'
                WHEN ABS(r.value_usd - 1000 * s.value_usd) <= 10 * ABS(s.value_usd) THEN 'rebuilt value is 1,000 times larger'
                ELSE 'value differs' END AS value,
           COUNT(*) AS lines,
           COUNT(DISTINCT COALESCE(s.cik, r.cik) || ' ' || CAST(COALESCE(s.report_date, r.report_date) AS TEXT)) AS quarters
    FROM stored s
    FULL OUTER JOIN rebuilt r ON r.cik = s.cik AND r.report_date = s.report_date AND r.ticker = s.ticker
    GROUP BY 1, 2, 3
    ORDER BY 1, 2, 3
    """
)
_QUARTERS_BY_STATUS_SQL = text(
    "SELECT status, CASE WHEN status <> 'read' THEN 'not checked' WHEN rows_without_value = 0 THEN 'every value' "
    "WHEN rows_without_value = rows_written THEN 'no value' ELSE 'some values' END, "
    "COUNT(*), SUM(stored_rows), SUM(rows_written) "
    "FROM institutional_holdings_rebuild_quarters GROUP BY 1, 2 ORDER BY 1, 2"
)


@dataclass
class QuarterOutcome:
    """What became of one stored quarter, ready to be recorded."""

    status: str
    reason: str | None = None
    filing: live.LatestFiling | None = None
    units: dict[str, ValueUnit] = field(default_factory=dict)      # by accession
    rows: tuple[dict[str, Any], ...] = ()
    option_lines: int = 0
    unmatched_lines: int = 0


def _as_date(value: Any) -> date:
    parsed = _flows_13f._parse_13f_date(value)
    if parsed is None:
        raise ValueError(f"unreadable date {value!r}")
    return parsed


class HoldingsRebuild:
    """Fills and compares the side table. Never writes ``institutional_holdings``."""

    def __init__(self, engine: Engine, cusip_map: live.CusipTickerMap | None = None) -> None:
        self._engine = engine
        self._cusip_map = cusip_map or live.CusipTickerMap()
        self._writer = live.SEC13FLiveIngestor(engine=engine, cusip_map=self._cusip_map)

    # ── what there is to do ──────────────────────────────────────────────────

    def outstanding(self, filers: Iterable[live.Filer] | None = None) -> dict[str, dict[date, int]]:
        """``{cik: {quarter: stored rows}}`` for stored quarters without a final outcome."""
        wanted = {f.cik for f in filers} if filers is not None else None
        with self._engine.connect() as conn:
            done = {(cik, _as_date(rd)) for cik, rd in conn.execute(_DONE_QUARTERS_SQL)}
            stored = [(cik, _as_date(rd), n) for cik, rd, n in conn.execute(_STORED_QUARTERS_SQL)]
        todo: dict[str, dict[date, int]] = {}
        for cik, report_date, rows in stored:
            if (cik, report_date) not in done and (wanted is None or cik in wanted):
                todo.setdefault(cik, {})[report_date] = rows
        return todo

    # ── filling the side table ───────────────────────────────────────────────

    def run(
        self,
        filers: Iterable[live.Filer] | None = None,
        max_quarters: int | None = None,
        max_seconds: float | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> Counter[str]:
        """Read outstanding quarters again, newest first per filer, and record each.

        Each quarter is one transaction, so a run can stop anywhere and the next
        one carries on. Returns the number of quarters by status.

        Raises:
            RuntimeError: the CUSIP map is empty, so every quarter would be
                recorded as read with no rows.
        """
        started = clock()
        outcomes: Counter[str] = Counter()
        if not self._cusip_map.size():      # also builds it, before the clock matters
            raise RuntimeError("no CUSIP map: data/ftd_cnsfails*.csv is missing or unreadable")
        for cik, quarters in sorted(self.outstanding(filers).items()):
            filer = live.filer_by_cik(cik)
            listed: list[live.LatestFiling] | str | None = None
            covers: dict[str, Any] = {}
            for report_date in sorted(quarters, reverse=True):
                if max_quarters is not None and sum(outcomes.values()) >= max_quarters:
                    return outcomes
                if max_seconds is not None and clock() - started >= max_seconds:
                    log.info("13F rebuild: time is up after {n} quarters", n=sum(outcomes.values()))
                    return outcomes
                if listed is None:
                    listed = self._listed(cik) if filer else "not in the verified filer map"
                outcome = self._quarter(cik, report_date, listed, covers)
                self._record(cik, filer, report_date, quarters[report_date], outcome)
                outcomes[outcome.status] += 1
        return outcomes

    @staticmethod
    def _listed(cik: str) -> list[live.LatestFiling] | str:
        """EDGAR's filings, older index pages included: an amendment's original can be on one."""
        try:
            time.sleep(live._EDGAR_RATE_DELAY)
            return live.list_recent_13f_filings(cik, include_older=True)
        except Exception as exc:
            log.warning("13F rebuild CIK={c}: no filing index: {e}", c=cik, e=str(exc))
            return f"filing index: {type(exc).__name__}"

    def _named_by_a_cover(
        self, cik: str, report_date: date, listed: list[live.LatestFiling], covers: dict[str, Any],
    ) -> live.LatestFiling | str:
        """The quarter when only the cover of an undated amendment names it, or why there is none."""
        undated = {
            entry["accession"]
            for f in listed for entry in (f.undated_amendments if f.report_date else (live._index_entry(f),))
            if entry["filing_date"] > report_date.isoformat()
        }
        unknown = []
        for accession in sorted(undated):
            _type, how, period = self._writer._cover(cik, accession, covers)
            if period is None:
                unknown.append(f"{accession} amends an unknown quarter: {how}")
        for filing in self._writer._quarters_named_by_covers(live.filer_by_cik(cik), listed, covers, set(), {}, []):
            if filing.report_date == report_date:
                return filing
        return "; ".join(["EDGAR lists no 13F-HR for this quarter", *unknown])

    def _quarter(
        self, cik: str, report_date: date, listed: list[live.LatestFiling] | str, covers: dict[str, Any],
    ) -> QuarterOutcome:
        if isinstance(listed, str):
            return QuarterOutcome(ERROR if listed.startswith("filing index") else WITHHELD, listed)
        filing = next((f for f in listed if f.report_date == report_date), None)
        if filing is None:
            named = self._named_by_a_cover(cik, report_date, listed, covers)
            if isinstance(named, str):
                return QuarterOutcome(ERROR if "fetch_failed" in named else WITHHELD, named)
            filing = named
        try:
            time.sleep(live._EDGAR_RATE_DELAY)
            return self._read(cik, filing, covers)
        except Exception as exc:
            log.warning("13F rebuild CIK={c} report={r}: {e}", c=cik, r=report_date, e=str(exc))
            return QuarterOutcome(ERROR, f"{type(exc).__name__}: {str(exc)[:200]}", filing)

    def _read(self, cik: str, filing: live.LatestFiling, covers: dict[str, Any]) -> QuarterOutcome:
        reader = live._FilingReader()
        if filing.quarter_filings:
            settled = self._writer._read_amended_quarter(cik, filing, covers, None, reader)
            if isinstance(settled, tuple):
                filing, lines = settled
            else:
                lines = str(settled)
        else:
            lines = reader.read_in_full(cik, live._index_entry(filing))
        if isinstance(lines, str):
            if "fetch_failed" in lines:
                return QuarterOutcome(ERROR, lines, filing)
            if filing.filing_date < _XML_TABLES_SINCE:
                return self._carry(cik, filing)
            return QuarterOutcome(WITHHELD, lines, filing)

        shares = [line for line in lines if not line.get("put_call")]
        by_ticker: dict[str, list[dict[str, Any]]] = {}
        unmatched = 0
        for line in shares:
            ticker = self._cusip_map.lookup(line.get("cusip", ""))
            if ticker:
                by_ticker.setdefault(ticker, []).append(line)
            else:
                unmatched += 1
        return QuarterOutcome(
            READ, None, filing, reader.units,
            tuple(self._row(ticker, held, filing.filing_date) for ticker, held in by_ticker.items()),
            option_lines=len(lines) - len(shares), unmatched_lines=unmatched,
        )

    @staticmethod
    def _row(ticker: str, held: list[dict[str, Any]], filed_date: date) -> dict[str, Any]:
        """One ticker's lines as one row. A sum with an unknown part is unknown."""
        def total(key: str, lines: list[dict[str, Any]] = held) -> int | None:
            parts = [line.get(key) for line in lines]
            return None if None in parts else sum(int(part) for part in parts)

        value = total("value")
        by_filing: dict[str, list[dict[str, Any]]] = {}
        for line in held:
            by_filing.setdefault(line["accession"], []).append(line)
        reported = {accession: total("reported_value", lines) for accession, lines in by_filing.items()}
        return {"ticker": ticker, "cusip": held[0].get("cusip"), "shares": total("shares"), "value": value,
                "reported": json.dumps(reported) if value is None else None, "filed_date": filed_date}

    def _carry(self, cik: str, filing: live.LatestFiling) -> QuarterOutcome:
        """The stored rows of a text-era quarter, unchanged and unverified."""
        with self._engine.connect() as conn:
            stored = conn.execute(_STORED_ROWS_SQL, {"cik": cik, "report_date": filing.report_date}).fetchall()
        if len({row[0] for row in stored}) != len(stored):
            return QuarterOutcome(WITHHELD, "text filing, and a ticker is stored under two holder names", filing)
        return QuarterOutcome(
            CARRIED, "text filing: stored rows kept as they are, not verified", filing,
            rows=tuple({"ticker": ticker, "cusip": cusip, "shares": held, "value": value, "reported": None,
                        "filed_date": filed} for ticker, cusip, held, value, filed in stored))

    def _record(
        self, cik: str, filer: live.Filer | None, report_date: date, stored_rows: int, outcome: QuarterOutcome,
    ) -> None:
        filing = outcome.filing
        with self._engine.begin() as conn:
            live.lock_quarter(conn, cik, report_date)       # replace_13f_holdings.py reads both tables under it
            if outcome.rows:
                conn.execute(_INSERT_ROW_SQL, [
                    {"cik": cik, "holder": filer.display_name if filer else None, "ticker": row["ticker"],
                     "cusip": row["cusip"], "shares": row["shares"], "value": row["value"], "reported": row["reported"],
                     "report_date": report_date, "filed_date": row["filed_date"]}
                    for row in outcome.rows
                ])
            conn.execute(_RECORD_QUARTER_SQL, {
                "cik": cik, "report_date": report_date, "status": outcome.status, "reason": outcome.reason,
                "accession": filing.accession if filing else None, "form": filing.form if filing else None,
                "filed_date": filing.filing_date if filing else None,
                "unit_evidence": json.dumps({a: asdict(u) for a, u in outcome.units.items()}) if outcome.units else None,
                "rows_without_value": sum(1 for row in outcome.rows if row["value"] is None),
                "option_lines": outcome.option_lines, "unmatched_lines": outcome.unmatched_lines,
                "rows_written": len(outcome.rows), "stored_rows": stored_rows,
            })

    # ── looking at the result ────────────────────────────────────────────────

    def compare(self) -> dict[str, list[tuple[Any, ...]]]:
        """Read-only: quarters by status, and stored against rebuilt lines."""
        with self._engine.connect() as conn:
            return {
                "quarters": [tuple(r) for r in conn.execute(_QUARTERS_BY_STATUS_SQL)],
                "lines": [tuple(r) for r in conn.execute(_COMPARE_SQL)],
            }
