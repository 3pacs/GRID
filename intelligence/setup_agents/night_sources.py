"""What the night research run reads: public sources GRID already holds, each with its receipt.

Three feeds, all read-only. Nothing is fetched from outside:

* **8-K filings** -- rows of ``d1_edgar_filings`` and the filing text the collector keeps on disk. The text is used
  only when it hashes to the row's own ``body_sha256``.
* **news** -- headlines of ``news_articles`` about index changes, buybacks and tenders.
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
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import text

from store import observations

ET = ZoneInfo("America/New_York")
MAX_DOC_BYTES = 30_000_000
MAX_EXCERPT = 6000
WINDOW = 600

#: What to look for, strongest first: sources are read in this order. Written on the 1,370 filings of 2026-12-21 to
#: 12-31. Planned share sales, reverse splits and open-ended buyback programs are left out on purpose: the company
#: chooses them, and they were two thirds of the matches of the first version.
KINDS: dict[str, re.Pattern[str]] = {k: re.compile(v, re.I) for k, v in {
    "index_change": r"(?:add(?:ed|ition)?|remov(?:ed|al)|join\w*|inclu(?:ded|sion)|delet(?:ed|ion)|replac\w+)[^.]{0,80}"
                    r"(?:S&P (?:500|MidCap 400|SmallCap 600)|Russell (?:1000|2000|3000)|Nasdaq-100|\bMSCI\b)",
    "liquidation": r"(?:clos\w+ and liquidat\w+|plan of (?:complete )?liquidation|liquidation of the (?:trust|fund)\b"
                   r"|will (?:be )?liquidat\w+)",
    "buyback": r"accelerated share repurchase|\bASR agreement",
    "margin": r"margin call|forced sale|prepaid forward|capped call",
    "redemption": r"notice of (?:full |partial |conditional )?redemption"
                  r"|(?:will|elected to|intends? to) redeem (?:all|any and all|the entire|\$)",
    "spin_off": r"(?:spin-?off|separation)[^.]{0,200}(?:record date|distribution date|expected to be completed|will receive)",
    "convertible": r"(?:offering|pric\w+|issu\w+|sale)[^.]{0,120}convertible senior notes",
    "tender": r"(?:will commence|commenced|launched|results of|expiration of|completed)\b[^.]{0,60}(?:tender|exchange) offer",
    "delisting": r"(?:will be|has determined to|determination to) (?:delist|suspend)|voluntar\w+ delist"
                 r"|trading[^.]{0,40}will be suspended",
}.items()}
#: The kinds a headline alone can carry.
NEWS_KINDS = ("index_change", "liquidation", "buyback", "margin", "spin_off", "tender")
FUNDING_DAYS = 90
FUNDING_MIN_DAYS = 60
FUNDING_Z = 2.5
FUNDING_MAX_AGE_D = 2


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


def plain_text(raw: bytes) -> str:
    """The visible words of an HTML or text document, whitespace folded."""
    t = raw.decode("utf-8", "replace")
    t = re.sub(r"(?is)<(script|style|ix:header)\b.*?</\1\s*>", " ", t)
    t = html.unescape(re.sub(r"<[^>]{0,20000}>", " ", t))
    return re.sub(r"\s+", " ", t).strip()


def kinds_in(body: str, only: Iterable[str] | None = None) -> tuple[str, ...]:
    return tuple(k for k in (only or KINDS) if KINDS[k].search(body))


def rank(source: Source) -> int:
    """Reading order: what code already read, then the strongest kind first."""
    order = list(KINDS)
    return min((order.index(f) for f in source.flags if f in order), default=-1 if source.event else len(order))


def excerpt(body: str, kinds: Iterable[str]) -> str:
    """The cover (name, ticker, exchange) and the passages around each match, in document order, never joined silently."""
    spans = [(0, 900)]
    ticker = re.search(r"Trading\s+Symbol", body, re.I)
    if ticker:
        spans.append((max(0, ticker.start() - 100), ticker.end() + 400))
    for k in kinds:
        for m in list(KINDS[k].finditer(body))[:2]:
            spans.append((max(0, m.start() - WINDOW), min(len(body), m.end() + WINDOW)))
    merged: list[list[int]] = []
    for a, b in sorted(spans):
        if merged and a <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], b)
        else:
            merged.append([a, b])
    return " [...] ".join(body[a:b] for a, b in merged)[:MAX_EXCERPT]


_FILINGS = text(
    "SELECT row_id, accession, acceptance_utc, items, source_url, body_sha256, row_sha256, stored_at "
    "FROM d1_edgar_filings WHERE form = '8-K' AND stored_at > :since AND stored_at <= :cutoff "
    "AND acceptance_utc > :since ORDER BY stored_at DESC, row_id DESC"
)


def filings(conn: Any, raw_dir: Path, since: datetime, cutoff: datetime) -> tuple[list[Source], dict[str, int]]:
    """8-Ks GRID stored in ``(since, cutoff]`` whose text could hold a forced trade, newest first, and the counts.

    A filing whose text is missing, or is not the text its row was hashed from, is counted and not read.
    """
    out: list[Source] = []
    counts = {"filings": 0, "no_text": 0, "hash_mismatch": 0, "no_match": 0}
    for r in conn.execute(_FILINGS, {"since": since, "cutoff": cutoff}):
        counts["filings"] += 1
        day = r.acceptance_utc.astimezone(ET).date().isoformat()
        try:
            header = _gunzip(raw_dir / day / f"{r.accession}.index-headers.html.gz")
            doc = _gunzip(raw_dir / day / f"{r.accession}.document.gz")
        except (OSError, EOFError, ValueError):
            counts["no_text"] += 1
            continue
        if hashlib.sha256(header + doc).hexdigest() != r.body_sha256:
            counts["hash_mismatch"] += 1
            continue
        body = plain_text(doc)
        found = kinds_in(body)
        if not found:
            counts["no_match"] += 1
            continue
        out.append(Source(
            ref=f"d1_edgar_filings:{r.accession}:{r.row_sha256}", kind="8-K", known_at=r.stored_at, url=r.source_url,
            text=excerpt(body, found), flags=found,
        ))
    return out, counts


def _gunzip(path: Path) -> bytes:
    with gzip.open(path) as fh:
        data = fh.read(MAX_DOC_BYTES + 1)
    if len(data) > MAX_DOC_BYTES:
        raise ValueError("document too large")
    return data


_NEWS = text(
    "SELECT id, title, summary, url, source, created_at FROM news_articles "
    "WHERE created_at > :since AND created_at <= :cutoff AND source <> 'sec_edgar' ORDER BY created_at DESC, id DESC"
)


def news(conn: Any, since: datetime, cutoff: datetime) -> tuple[list[Source], dict[str, int]]:
    """Headlines about index changes, buybacks, tenders, margin selling and spin-offs, newest first."""
    out: list[Source] = []
    counts = {"headlines": 0}
    seen: set[str] = set()
    for r in conn.execute(_NEWS, {"since": since, "cutoff": cutoff}):
        counts["headlines"] += 1
        title = re.sub(r"\s+", " ", r.title or "").strip()
        found = kinds_in(title, NEWS_KINDS)
        if not found or title.lower() in seen:
            continue
        seen.add(title.lower())
        body = f"{title}. {re.sub(r'<[^>]{0,2000}>', ' ', r.summary or '')}"
        body = re.sub(r"\s+", " ", html.unescape(body)).strip()[:MAX_EXCERPT]
        digest = hashlib.sha256(body.encode()).hexdigest()
        out.append(Source(ref=f"news_articles:{r.id}:{digest}", kind="news", known_at=r.created_at, url=r.url or "",
                          text=body, flags=found))
    return out, counts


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
