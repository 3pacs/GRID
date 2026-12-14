"""Shared fixtures for the forward-D1 producer tests (GRID #1129): synthetic EDGAR pages and a writer-role engine.

The EDGAR pages follow the shapes EDGAR serves (the latest-filings Atom feed, ``-index-headers.html``, the daily
form index), filled with invented companies. No test reaches the network.
"""

from __future__ import annotations

import gzip
import re
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

ET = ZoneInfo("America/New_York")


def writer_engine_for(db: Engine) -> Engine:
    """An engine on the same throwaway schema that runs every session as ``grid_d1_writer``."""
    with db.connect() as conn:
        schema = conn.execute(text("SELECT current_schema()")).scalar_one()
    return create_engine(db.url, connect_args={"options": f"-csearch_path={schema} -crole=grid_d1_writer"})


# ------------------------------------------------------------------------------------------------ EDGAR pages


def feed_entry(accession: str, form: str, cik: str, name: str, accepted_et: datetime, role: str = "Filer") -> str:
    ts = accepted_et.replace(tzinfo=ET).isoformat()
    nodash = accession.replace("-", "")
    return (f"<entry>\n<title>{form} - {name} ({cik}) ({role})</title>\n"
            f'<link rel="alternate" type="text/html" href="https://www.sec.gov/Archives/edgar/data/{int(cik)}/'
            f'{nodash}/{accession}-index.htm"/>\n<summary type="html">\n &lt;b&gt;Filed:&lt;/b&gt; '
            f"{accepted_et.date()} &lt;b&gt;AccNo:&lt;/b&gt; {accession}\n</summary>\n<updated>{ts}</updated>\n"
            f'<category scheme="https://www.sec.gov/" label="form type" term="{form}"/>\n'
            f"<id>urn:tag:sec.gov,2008:accession-number={accession}</id>\n</entry>")


def feed_page(entries: Iterable[str]) -> bytes:
    head = ('<?xml version="1.0" encoding="ISO-8859-1" ?>\n<feed xmlns="http://www.w3.org/2005/Atom">\n'
            "<title>Latest Filings</title>\n<updated>2027-03-01T17:00:00-05:00</updated>\n")
    return (head + "".join(entries) + "\n</feed>\n").encode("latin-1")


def _sgml_company(tag: str, cik: str, name: str, sic: str | None, form: str) -> str:
    assigned = f"<ASSIGNED-SIC>{sic.strip('[]')}\n" if sic and sic.startswith("[") else ""
    return (f"<{tag}>\n<COMPANY-DATA>\n<CONFORMED-NAME>{name}\n<CIK>{cik}\n{assigned}</COMPANY-DATA>\n"
            f"<FILING-VALUES>\n<FORM-TYPE>{form}\n</FILING-VALUES>\n</{tag}>\n")


def _text_company(label: str, cik: str, name: str, sic: str | None) -> str:
    sic_line = "" if sic is None else f"\t\tSTANDARD INDUSTRIAL CLASSIFICATION:\tSOME INDUSTRY {sic}\n"
    return (f"\n{label}:\n\n\tCOMPANY DATA:\t\n\t\tCOMPANY CONFORMED NAME:\t\t\t{name}\n"
            f"\t\tCENTRAL INDEX KEY:\t\t\t{cik}\n{sic_line}\t\tSTATE OF INCORPORATION:\t\t\tDE\n")


def index_headers(accession: str, form: str, accepted_et: datetime, *,
                  filers: Iterable[tuple[str, str, str | None]] = (),
                  subjects: Iterable[tuple[str, str, str | None]] = (),
                  filed_by: Iterable[tuple[str, str, str | None]] = (), items: Iterable[str] = (),
                  documents: Iterable[tuple[str, int, str]] = ()) -> bytes:
    """An ``-index-headers.html`` page. Each company is (CIK, name, SIC text such as ``"[4412]"`` or None for no
    SIC line); ``documents`` are (type, sequence, file name)."""
    stamp = accepted_et.strftime("%Y%m%d%H%M%S")
    filers, subjects, filed_by, items = list(filers), list(subjects), list(filed_by), list(items)
    sgml = [f"<SEC-HEADER>{accession}.hdr.sgml : {accepted_et:%Y%m%d}\n<ACCEPTANCE-DATETIME>{stamp}\n",
            f"<ACCESSION-NUMBER>{accession}\n<TYPE>{form}\n<PUBLIC-DOCUMENT-COUNT>1\n"]
    sgml += [f"<ITEMS>{i}\n" for i in items]
    sgml += [f"<FILING-DATE>{accepted_et:%Y%m%d}\n"]
    sgml += [_sgml_company("FILER", c, n, s, form) for c, n, s in filers]
    sgml += [_sgml_company("SUBJECT-COMPANY", c, n, s, form) for c, n, s in subjects]
    sgml += [_sgml_company("FILED-BY", c, n, s, form) for c, n, s in filed_by]
    sgml.append("</SEC-HEADER>\n")
    pre = [f"&lt;SEC-DOCUMENT&gt;{accession}-index.html : {accepted_et:%Y%m%d}\n",
           f"&lt;SEC-HEADER&gt;{accession}.hdr.sgml : {accepted_et:%Y%m%d}\n&lt;ACCEPTANCE-DATETIME&gt;{stamp}\n",
           f"ACCESSION NUMBER:\t\t{accession}\nCONFORMED SUBMISSION TYPE:\t{form}\n"]
    pre += ["ITEM INFORMATION:\t\tSomething\n" for _ in items]
    pre += [_text_company("FILER", c, n, s) for c, n, s in filers]
    pre += [_text_company("SUBJECT COMPANY", c, n, s) for c, n, s in subjects]
    pre += [_text_company("FILED BY", c, n, s) for c, n, s in filed_by]
    pre.append("&lt;/SEC-HEADER&gt;\n")
    for t, seq, fn in documents:
        pre.append(f"&lt;DOCUMENT&gt;\n&lt;TYPE&gt;{t}\n&lt;SEQUENCE&gt;{seq}\n&lt;FILENAME&gt;{fn}\n"
                   f"&lt;DESCRIPTION&gt;{t}\n&lt;TEXT&gt;\n<a href=\"{fn}\">Document {seq} - file: {fn}</a><br>\n"
                   "&lt;/DOCUMENT&gt;\n")
    page = (f"<HTML><HEAD><TITLE>SEC EDGAR Submission {accession}</TITLE>\n<!--\n" + "".join(sgml) + "-->\n"
            "</HEAD><BODY>\n<PRE>" + "".join(pre) + "</PRE>\n</BODY></HTML>\n")
    return page.encode("latin-1")


COVER_8K_NYSE = (b"<html><body><p>Securities registered pursuant to Section 12(b) of the Act:</p><table><tr><td>Title of "
                 b"each class</td><td>Trading Symbol(s)</td><td>Name of each exchange on which registered</td></tr>"
                 b"<tr><td>Common Stock, par value $0.01 per share</td><td>ZZZ</td><td>New York Stock Exchange</td>"
                 b"</tr></table><p>Indicate by check mark whether the registrant is an emerging growth company"
                 b"</p></body></html>")
FORM25_NYSE = (b"<html><body>The New York Stock Exchange hereby notifies the SEC of its intention to remove the "
               b"entire class of the stated securities from listing and registration. Common Stock, par value $0.01"
               b"</body></html>")


def daily_index(rows: Iterable[tuple[str, str, str, str]]) -> bytes:
    """A daily form index: (form, company, CIK, accession) rows."""
    head = ("Description:           Daily Index of EDGAR Dissemination Feed by Form Type\n\n"
            "Form Type   Company Name                                                  CIK         Date Filed  "
            "File Name\n" + "-" * 140 + "\n")
    lines = [f"{f:<12}{c:<62}{int(k):<12}20270301    edgar/data/{int(k)}/{a}.txt" for f, c, k, a in rows]
    return gzip.compress((head + "\n".join(lines) + "\n").encode("latin-1"))


class FakeSEC:
    """A fetch callable over a dict of URL -> bytes (or an exception to raise). Records every URL asked for."""

    def __init__(self, pages: Mapping[str, bytes | BaseException]) -> None:
        self.pages = dict(pages)
        self.asked: list[str] = []

    def __call__(self, url: str) -> bytes:
        self.asked.append(url)
        got = self.pages.get(url)
        if got is None:
            raise FileNotFoundError(url)
        if isinstance(got, BaseException):
            raise got
        return got


def utc(*a: int) -> datetime:
    return datetime(*a, tzinfo=UTC)


# ------------------------------------------------------------------------------------------------ Tiingo


class WeekdayCalendar:
    """Every weekday is a session closing at 16:00 New York time: a fixed calendar, so tests never depend on the
    exchange's holiday list."""

    def is_open(self, day) -> bool:
        return day.weekday() < 5

    def close_time(self, day):
        from datetime import time

        return time(16, 0)


TIINGO_HEADER = "date,close,high,low,open,volume,adjClose,adjHigh,adjLow,adjOpen,adjVolume,divCash,splitFactor"
_PRICES = re.compile(r"^https://api\.tiingo\.com/tiingo/daily/([^/]+)/prices\?startDate=(\d{4}-\d{2}-\d{2})"
                     r"&endDate=(\d{4}-\d{2}-\d{2})&format=csv$")


def tiingo_line(day, close: str, open_: str = "", volume: str = "1000", div: str = "0.0", split: str = "1.0") -> str:
    """One daily row as Tiingo writes it (the adjusted fields copy the raw ones; the capture never reads them)."""
    return f"{day.isoformat()},{close},{close},{close},{open_},{volume},{close},{close},{close},{open_},{volume},{div},{split}"


class FakeTiingo:
    """A ``get`` callable over the company list and per-id bars: ``bars[id][day] = (close, open, volume, div,
    split)`` as text. ``status[id]`` answers that id with another HTTP status. Records every URL asked for."""

    META = "https://api.tiingo.com/tiingo/fundamentals/meta"

    def __init__(self, meta: list[dict] | None, bars: Mapping[str, Mapping], status: Mapping[str, int] | None = None,
                 meta_status: int = 200) -> None:
        self.meta, self.bars, self.status, self.meta_status = meta, {k: dict(v) for k, v in bars.items()}, \
            dict(status or {}), meta_status
        self.asked: list[str] = []

    def __call__(self, url: str) -> tuple[int, bytes]:
        import json
        from datetime import date

        self.asked.append(url)
        if url == self.META:
            if self.meta_status != 200 or self.meta is None:
                return self.meta_status, b""
            return 200, json.dumps(self.meta).encode()
        m = _PRICES.match(url)
        if not m:
            return 404, b""
        ident, first, last = m.group(1), date.fromisoformat(m.group(2)), date.fromisoformat(m.group(3))
        if ident in self.status:
            return self.status[ident], b""
        days = sorted(d for d in self.bars.get(ident, {}) if first <= d <= last)
        if ident not in self.bars:
            return 200, b"[]"
        lines = [TIINGO_HEADER] + [tiingo_line(d, *self.bars[ident][d]) for d in days]
        return 200, ("\n".join(lines) + "\n").encode()

    def prices_asked(self) -> list[str]:
        return [u for u in self.asked if u != self.META]
