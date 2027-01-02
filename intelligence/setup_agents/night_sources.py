"""What the night research run reads: public sources GRID already holds, each with its receipt.

Three feeds, all read-only. Nothing is fetched from outside:

* **8-K filings** -- rows of ``d1_edgar_filings`` and the filing text the collector keeps on disk. The text is used
  only when it hashes to the row's own ``body_sha256``.
* **news** -- headlines of ``news_articles`` about index changes, closing funds, buybacks and spin-offs.
* **crypto funding** -- ``hyperliquid.<coin>.funding_1d``. Code finds the extremes; no model reads them.

A source counts only if GRID had it by the run's cutoff (``stored_at``, ``created_at``, ``pull_timestamp``). A keyword
filter picks the few filings that could hold a forced trade, and only short excerpts of those go to a model.
"""

from __future__ import annotations

import gzip
import hashlib
import html
import re
import statistics
import zlib
from collections.abc import Container, Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import text

from store import observations

ET = ZoneInfo("America/New_York")
MAX_DOC_BYTES = 10_000_000
MAX_EXCERPT = 6000
WINDOW = 600
#: Large amounts are worth reading too: how big the trade is often stands far from the sentence that announces it.
AMOUNT = re.compile(r"\$\s?\d[\d,.]{0,20}\s(?:million|billion)|\$\s?\d{1,3}(?:,\d{3}){2,5}\b"
                    r"|\b(?:\d{1,3}(?:,\d{3}){2,5}|\d{3},\d{3}|\d[\d.]{0,8} (?:million|billion)) (?:[a-z]{1,15} ){0,2}(?:shares|units|coins|tokens)\b", re.I)
AMOUNT_WINDOW = 250
MAX_AMOUNTS = 6

#: What to look for, strongest first: sources are read in this order. Written on the 1,370 filings of 2026-12-21 to
#: 12-31. Left out on purpose, because the same reasoning turns each of them down every time: planned share sales, reverse
#: splits and open-ended buyback programs (the company chooses), takeover and tender offers (the bidder buys at a fixed
#: price that is already public) and delistings (holders can sell before or wait, and the shares are mostly too small to
#: trade). Opus rejected every offer and delisting of those days for these reasons.
KINDS: dict[str, re.Pattern[str]] = {k: re.compile(v, re.I) for k, v in {
    "index_change": r"\b(?:add(?:ed|ition)?|remov(?:ed|al)|join\w{0,12}|inclu(?:ded|sion)|delet(?:ed|ion)|replac\w{1,12})\b[^.]{0,80}"
                    r"(?:S&P (?:500|MidCap 400|SmallCap 600)|Russell (?:1000|2000|3000)|Nasdaq-100|\bMSCI\b)",
    "liquidation": r"(?:\bclos\w{1,12} and liquidat\w{1,12}|plan of (?:complete )?liquidation|liquidation of the (?:trust|fund)\b"
                   r"|will (?:be )?liquidat\w{1,12})",
    "buyback": r"accelerated share repurchase|\bASR agreement",
    "margin": r"margin call|forced sale|prepaid forward|capped call",
    "redemption": r"notice of (?:full |partial |conditional )?redemption"
                  r"|(?:will|elected to|intends? to) redeem (?:all|any and all|the entire|\$)",
    "spin_off": r"\b(?:spin-?offs?|separation)\b[^.]{0,200}(?:record date|distribution date|expected to be completed|will receive)",
    "convertible": r"\b(?:offerings?|pric\w{1,12}|issu\w{1,12}|sales?)\b[^.]{0,120}convertible senior notes",
}.items()}
#: The kinds a headline alone can carry.
NEWS_KINDS = ("index_change", "liquidation", "buyback", "margin", "spin_off")
FUNDING_DAYS = 90
FUNDING_MIN_DAYS = 60
FUNDING_Z = 2.5
FUNDING_MAX_AGE_D = 2
#: A filing that reached GRID this long after it was filed is old news: counted, not read.
LATE = timedelta(days=7)
#: The news collectors cut a summary here without a mark.
NEWS_CUT = 500


@dataclass(frozen=True)
class Source:
    """One thing to read: what it is, exactly which version, and when GRID had it."""

    ref: str
    kind: str
    known_at: datetime
    url: str
    text: str
    flags: tuple[str, ...] = ()
    #: Set when code, not a model, read the source: the event it holds.
    event: dict[str, Any] | None = field(default=None, compare=False)
    #: The SEC numbers of the companies that filed it.
    filer: str = ""


_HIDDEN = re.compile(r"<(script|style|ix:header)\b", re.I)
#: Tags that a browser draws inside a line: no space where one stands.
_INLINE = re.compile(r"</?(?:a|abbr|b|big|em|font|i|ins|s|small|span|strong|sub|sup|u|ix:(?:nonnumeric|nonfraction|continuation))\b", re.I)
_CLOSES = {t: re.compile(rf"</{t}\s*>", re.I) for t in ("script", "style", "ix:header")}


def plain_text(raw: bytes) -> str:
    """The visible words of an HTML or text document, whitespace folded.

    One pass from left to right: a filer writes this document, so its shape must not decide how long this takes.
    """
    t = raw.decode("utf-8", "replace")
    out: list[str] = []
    pos, unclosed = 0, set()
    while (a := t.find("<", pos)) >= 0:
        out.append(t[pos:a])
        b = t.find(">", a)
        if b < 0:
            pos = a
            break
        pos = b + 1
        if not _INLINE.match(t, a):
            out.append(" ")
        tag = _HIDDEN.match(t, a)
        name = tag.group(1).lower() if tag else None
        if name and name not in unclosed:
            end = _CLOSES[name].search(t, b)
            if end:
                pos = end.end()
            else:
                unclosed.add(name)
    out.append(t[pos:])
    return _words("".join(out))


_PLAIN = {ord(c): None for c in "\u00ad\u200b\u200c\u200d\u2060\ufeff\u00ae\u2122\u2120"} | {0x2010: "-", 0x2011: "-"}


def _words(t: str) -> str:
    """Entities read, invisible and trade-mark characters out, one kind of hyphen, whitespace folded.

    An entity with an absurdly long number, which Python refuses, is dropped.
    """
    t = html.unescape(re.sub(r"&#[xX]?[0-9a-fA-F]{9,};?", " ", t)).translate(_PLAIN)
    return re.sub(r"\s+", " ", t).strip()


def safe_url(url: Any) -> str:
    """The link if it is a plain web address, otherwise nothing."""
    url = str(url or "").strip()
    return url if re.fullmatch(r"https?://[A-Za-z0-9.-]+(?::\d+)?(?:/[A-Za-z0-9._~:/?#@!$&'*+,;=%-]*)?", url) and len(url) <= 500 else ""


def kinds_in(body: str, only: Iterable[str] | None = None) -> tuple[str, ...]:
    return tuple(k for k in (only or KINDS) if KINDS[k].search(body))


def rank(source: Source) -> int:
    """Reading order: what code already read, then the strongest kind first."""
    order = list(KINDS)
    return min((order.index(f) for f in source.flags if f in order), default=-1 if source.event else len(order))


def excerpt(body: str, kinds: Iterable[str]) -> str:
    """The cover (name, ticker, exchange), the passages around the matches and then around large amounts, the nearest first.

    They stand in document order, every cut marked.

    Room goes to the strongest kind first, so the passage that put a filing near the front is never the one left out.
    """
    spans = [(0, min(900, len(body)))]
    ticker = re.search(r"Trading\s+Symbol", body, re.I)
    if ticker:
        spans.append((max(0, ticker.start() - 100), min(len(body), ticker.end() + 400)))
    hits = [[m for m, _ in zip(KINDS[k].finditer(body), range(2), strict=False)] for k in KINDS if k in set(kinds)]
    room = MAX_EXCERPT - 100 - sum(b - a for a, b in spans)
    for m in [h[i] for i in range(2) for h in hits if len(h) > i]:
        a, b = max(0, m.start() - WINDOW), min(len(body), m.end() + WINDOW)
        if b - a <= room:
            spans.append((a, b))
            room -= b - a
    near = [m.start() for h in hits for m in h]
    amounts = [m for m in AMOUNT.finditer(body) if not any(a <= m.start() and m.end() <= b for a, b in spans)]
    added = 0
    for m in sorted(amounts, key=lambda m: min(abs(m.start() - n) for n in near)):
        a, b = max(0, m.start() - AMOUNT_WINDOW), min(len(body), m.end() + AMOUNT_WINDOW)
        if added == MAX_AMOUNTS or b - a > room:
            break
        if not any(x <= m.start() and m.end() <= y for x, y in spans):
            spans.append((a, b))
            room -= b - a
            added += 1
    merged: list[list[int]] = []
    for a, b in sorted(spans):
        if merged and a <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], b)
        else:
            merged.append([a, b])
    return " [...] ".join(body[a:b] for a, b in merged) + (" [...]" if merged[-1][1] < len(body) else "")


_FILINGS = text(
    "SELECT row_id, accession, filer_ciks, acceptance_utc, items, source_url, body_sha256, row_sha256, stored_at "
    "FROM d1_edgar_filings WHERE form = '8-K' AND stored_at > :since AND stored_at <= :cutoff "
    "ORDER BY stored_at DESC, row_id DESC"
)


def filing_rows(conn: Any, since: datetime, cutoff: datetime) -> list[Any]:
    """The 8-K rows GRID stored in ``(since, cutoff]``, newest first."""
    return [r for r in conn.execute(_FILINGS, {"since": since, "cutoff": cutoff}) if r.stored_at <= cutoff]


def filings(rows: Iterable[Any], raw_dir: Path, seen: Container[str] = ()) -> tuple[list[Source], dict[str, int]]:
    """The filings whose text could hold a forced trade, in the order given, and the counts.

    Unpacking a week of documents takes seconds, so it needs no database connection, and a filing in ``seen`` is not unpacked again. A
    filing whose text is missing, or is not the text its row was hashed from, is counted and not read.
    """
    out: list[Source] = []
    counts = {"filings": 0, "read_before": 0, "no_text": 0, "too_big": 0, "hash_mismatch": 0, "late": 0, "no_match": 0}
    for r in rows:
        counts["filings"] += 1
        ref = f"d1_edgar_filings:{r.accession}:{r.row_sha256}"
        if ref in seen:
            counts["read_before"] += 1
            continue
        if r.acceptance_utc < r.stored_at - LATE:
            counts["late"] += 1
            continue
        stem = raw_dir / r.acceptance_utc.astimezone(ET).date().isoformat() / r.accession
        try:
            header = _gunzip(stem, "index-headers.html")
            doc = _gunzip(stem, "document")
            # The collector hashes this page too when it had to read the acceptance time from it.
            sgml = _gunzip(stem, "hdr.sgml") if Path(f"{stem}.hdr.sgml.gz").exists() else b""
        except TooBig:
            counts["too_big"] += 1
            continue
        except (OSError, EOFError, zlib.error):
            counts["no_text"] += 1
            continue
        if r.body_sha256 not in {hashlib.sha256(header + x + doc).hexdigest() for x in (b"", sgml)}:
            counts["hash_mismatch"] += 1
            continue
        try:
            body = plain_text(doc)
            found = kinds_in(body)
            words = excerpt(body, found) if found else ""
        except Exception:  # noqa: BLE001 - one odd document must not hide the others
            counts["no_text"] += 1
            continue
        if not found:
            counts["no_match"] += 1
            continue
        out.append(Source(ref=ref, kind="8-K", known_at=r.stored_at, url=safe_url(r.source_url), text=words, flags=found,
                          filer=",".join(sorted(r.filer_ciks))))
    return out, counts


class TooBig(Exception):
    """A document over :data:`MAX_DOC_BYTES`."""


def _gunzip(stem: Path, name: str) -> bytes:
    with gzip.open(f"{stem}.{name}.gz") as fh:
        data = fh.read(MAX_DOC_BYTES + 1)
    if len(data) > MAX_DOC_BYTES:
        raise TooBig(name)
    return data


_NEWS = text(
    "SELECT id, title, summary, url, source, created_at FROM news_articles "
    "WHERE created_at > :since AND created_at <= :cutoff AND source <> 'sec_edgar' ORDER BY created_at DESC, id DESC"
)


def news(conn: Any, since: datetime, cutoff: datetime) -> tuple[list[Source], dict[str, int]]:
    """Headlines about index changes, closing funds, buybacks, margin selling and spin-offs, newest first."""
    counts = {"headlines": 0}
    first: dict[str, Source] = {}
    for r in conn.execute(_NEWS, {"since": since, "cutoff": cutoff}):
        if r.created_at > cutoff:
            continue
        counts["headlines"] += 1
        title = re.sub(r"\s+", " ", r.title or "").strip()
        found = kinds_in(title, NEWS_KINDS)
        if not found:
            continue
        body = _words(f"{title}. {re.sub(r'<[^>]{0,2000}>', ' ', r.summary or '')}")
        if len(body) > MAX_EXCERPT or len(r.summary or "") >= NEWS_CUT:
            body = body[:MAX_EXCERPT - 6] + " [...]"
        digest = hashlib.sha256(body.encode("utf-8", "replace")).hexdigest()
        # Rows come newest first, so the copy that stays is the one GRID had first. Its name is its text, so that the
        # same words printed again next week are not new.
        first[title.lower()] = Source(ref=f"news_articles:{digest}", kind="news", known_at=r.created_at,
                                      url=safe_url(r.url), text=body, flags=found)
    return list(first.values()), counts


def crypto(conn: Any, coins: Iterable[str], cutoff: datetime) -> tuple[list[Source], dict[str, int]]:
    """Coins whose last full day of funding is extreme against the coin's own previous 90 days.

    ``z`` is measured on the days before the last one, so the day does not dilute its own baseline.
    """
    out: list[Source] = []
    counts = {"coins": 0, "coins_short_or_stale": 0}
    day = cutoff.astimezone(UTC).date()
    for coin in coins:
        counts["coins"] += 1
        sid = f"hyperliquid.{coin}.funding_1d"
        obs = observations.read_window_known_at(
            conn, sid, as_of=day, lag=None, start=day - timedelta(days=FUNDING_DAYS + FUNDING_MAX_AGE_D + 1),
            as_of_ts=cutoff, id_tiebreak=True,
        )
        obs = sorted(obs, key=lambda o: o.obs_date)
        if len(obs) < FUNDING_MIN_DAYS + 1 or (day - obs[-1].obs_date).days > FUNDING_MAX_AGE_D:
            counts["coins_short_or_stale"] += 1
            continue
        last, base = obs[-1], [o.value for o in obs[:-1]][-FUNDING_DAYS:]
        spread = statistics.stdev(base)
        if spread <= 0:
            continue
        z = (last.value - statistics.fmean(base)) / spread
        # A day of near-zero funding can be far from its own baseline without anyone paying to hold a position.
        if abs(z) < FUNDING_Z or abs(last.value) < abs(statistics.fmean(base)):
            continue
        payer, side = ("longs", "sell") if last.value > 0 else ("shorts", "buy")
        words = (f"{coin} perpetual futures on Hyperliquid, UTC day {last.obs_date}: {payer} paid "
                 f"{abs(last.value) * 100:.3f}% of position value that day ({abs(last.value) * 36500:.0f}% a year), "
                 f"{z:+.1f} standard deviations from the coin's previous {len(base)} days.")
        pulled = last.pull_timestamp
        known = pulled if pulled.tzinfo else pulled.replace(tzinfo=UTC)
        out.append(Source(
            ref=f"raw_series:{sid}:{last.obs_date}:{last.row_id}", kind="crypto_funding", known_at=known,
            url="https://app.hyperliquid.xyz/", text=words, flags=("crypto_crowding",),
            event={"party": f"leveraged {payer} in {coin}", "side": side, "instrument": coin, "kind": "crypto_crowding",
                   "what": f"crowded {payer} are paying to hold", "size": None, "when": None, "quote": words},
        ))
    return out, counts
