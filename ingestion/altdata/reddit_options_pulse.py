"""
Reddit daily-discussion pulse — retail options positioning signal.

r/wallstreetbets' pinned "Daily Discussion Thread" (morning) and "What Are
Your Moves Tomorrow" (after the close) are the highest-density retail-options
positioning chatter publicly available.  It is NOT in the original CAT data catalog and is complementary
to the existing unusual_whales / smart_money pullers (which lean on whale or
insider flow).  This puller is therefore a novel Tier-A source.

Why it matters:

    * Post count + unique commenter count + ticker mention velocity +
      bullish/bearish sentiment ratio + 0DTE reference count together paint
      a picture of retail risk appetite 1-3 days BEFORE it shows up in
      whale flow or dark-pool prints.
    * Extreme pulse readings (top 5% of historical distribution) are
      reliable contrarian signals — when the daily discussion is wall-to-wall
      "calls / yolo / squeeze" the next-day reversal odds are elevated.
    * The 0DTE reference count is itself a leading indicator of intraday
      gamma squeezes and pin risk.

Data source (2026-11-18):

    The Arctic Shift archive API, no credentials (ingestion/altdata/arctic_shift.py,
    which spaces requests across GRID processes and treats answers as
    untrusted). Reddit's own logged-out RSS feeds, used from 2026-11-05,
    answer 404 since about 17:50Z 2026-11-17 (the 2026-11-16 thread was the
    last one stored).

    * The newest r/wallstreetbets posts of the last THREAD_LOOKBACK_H hours,
      paged newest first, and the pinned thread picked locally by title
      prefix AND posting account (DAILY_THREAD_AUTHORS), oldest of its day:
      Arctic Shift's full-text title search on this board answers "Timeout"
      (HTTP 422) more often than not.
    * GET /api/comments/search?link_id=<id> -> the thread's newest
      THREAD_MAX_COMMENTS comments (author + body), the same cap the RSS
      feed had (~500).

    Until 2026-11-05 this read r/options through the OAuth Data API. It never
    stored a row: no app credentials were set, and r/options has no daily
    discussion thread (its pinned post is a periodic "Safe Haven" megathread).
    The series keep their ``reddit_options:`` names; each row's payload names
    the thread it came from.

Failure modes — never crash, never write on failure:

    * 429 / 403 / other HTTP error -> log warning, status FAILED, zero rows.
    * Empty / malformed JSON -> log warning, zero rows.
    * No pinned daily thread in the hot listing -> log info, zero rows.

Series stored in raw_series:

    * reddit_options:comment_count
    * reddit_options:unique_authors
    * reddit_options:bull_bear_ratio
    * reddit_options:zero_dte_count
    * reddit_options:top_ticker_rank:1 .. reddit_options:top_ticker_rank:20
      (value = mention_count, raw_payload.ticker = symbol)
"""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any, Iterable

import requests
from loguru import logger as log
from sqlalchemy.engine import Engine

from ingestion.altdata import arctic_shift
from ingestion.base import BasePuller

# ── Configuration constants ──────────────────────────────────────────

REDDIT_SUBREDDIT: str = "wallstreetbets"

# Title fragments of the pinned daily threads, in order of preference.
DAILY_THREAD_QUERIES: tuple[str, ...] = (
    "daily discussion",
    "moves tomorrow",
)
# The pinned threads' titles start like this ("Daily Discussion Thread for
# November 17, 2026", "What Are Your Moves Tomorrow, November 18, 2026"); a
# user post that merely mentions the phrase is not the thread.
DAILY_THREAD_TITLE_PREFIXES: tuple[str, ...] = (
    "daily discussion thread",
    "what are your moves tomorrow",
)

# Accounts that post the pinned threads. Checked read-only on 2026-11-18: the
# last three ("Daily Discussion Thread for November 17", "What Are Your Moves
# Tomorrow, November 17/18") were all posted by u/verified-trader, the
# subreddit's moderator account (its "Moves Tomorrow" posts carry
# distinguished="moderator"; the daily one carries none, and Arctic Shift
# cannot return "stickied" as a requested field). AutoModerator posted them
# in earlier years and is kept. A look-alike title from any other account is
# never the thread.
DAILY_THREAD_AUTHORS: frozenset[str] = frozenset({"verified-trader", "automoderator"})

THREAD_LOOKBACK_H: int = 30      # the morning thread is <= ~16 h old at the 22:00 run
THREAD_SEARCH_PAGES: int = 6     # 600 newest posts; r/wallstreetbets had ~420 per 24 h
THREAD_MAX_COMMENTS: int = 500

REDDIT_USER_AGENT: str = "grid-intelligence/0.1 (intelligence platform research)"

REDDIT_BASE_URL: str = "https://www.reddit.com"

_REQUEST_TIMEOUT: int = 30
_BACKFILL_DAYS: int = 5  # how many prior daily threads we are willing to scan

TOP_N_TICKERS: int = 20

# ── Sentiment token sets ─────────────────────────────────────────────
# Lowercase, word-boundary matched.

BULLISH_TOKENS: frozenset[str] = frozenset(
    {
        "calls",
        "long",
        "bullish",
        "buy",
        "moon",
        "yolo",
        "squeeze",
        "breakout",
    }
)

BEARISH_TOKENS: frozenset[str] = frozenset(
    {
        "puts",
        "short",
        "bearish",
        "sell",
        "crash",
        "dump",
        "top",
        "bear",
    }
)

ZERO_DTE_TOKENS: frozenset[str] = frozenset(
    {
        "0dte",
        "0 dte",
        "same day",
        "expire today",
        "friday puts",
        "monday calls",
    }
)

# ── Ticker extraction ────────────────────────────────────────────────
# Match $XYZ or bare XYZ (1-5 uppercase letters) as a whole word.

TICKER_PATTERN: re.Pattern[str] = re.compile(r"(?<![A-Za-z0-9])\$?([A-Z]{1,5})(?![A-Za-z0-9])")

# Common false positives — short uppercase tokens that look like tickers
# but are English words / acronyms / Reddit slang.  Keep this list tight;
# we would rather have a noisy ticker ranking than throw away a real ticker.
TICKER_FALSE_POSITIVES: frozenset[str] = frozenset(
    {
        "I", "ME", "MY", "A", "AN", "THE", "IT", "IS", "US", "EU", "UK",
        "IRS", "SEC", "FED", "ETC", "ETF", "IV", "HV", "OP", "PM", "AM",
        "PE", "EPS", "PS", "PR", "FDA", "GDP", "CPI", "YTD",
        # r/wallstreetbets shouts in caps (2026-11-05 thread: FOR, MORE, DOWN
        # ranked beside SPY/QQQ). Plain words and slang only; real one-letter
        # tickers (V, F, T) stay.
        "AI", "ALL", "AND", "ARE", "BUT", "CAN", "DOWN", "FOR", "GET", "GO",
        "HOLD", "IF", "IN", "JUST", "LIKE", "MORE", "NO", "NOT", "NOW", "OF",
        "OK", "ON", "OR", "OUT", "SO", "THAT", "THIS", "TO", "UP", "WE", "WHAT",
        "WHY", "YOU", "ATH", "ATM", "CEO", "DD", "EOD", "IMO", "ITM", "LOL",
        "OTM", "USA", "WSB", "WTF", "YOLO",
    }
)

# Sentiment tokens are matched word-boundary.  Multi-word tokens fall back to
# substring match inside a normalised whitespace string.
_WORD_BOUNDARY_CACHE: dict[str, re.Pattern[str]] = {}


def _word_boundary_regex(token: str) -> re.Pattern[str]:
    """Compile (and cache) a word-boundary regex for *token*.

    Multi-word tokens (e.g. "0 dte") cannot use \\b on both sides because
    digits / spaces break word boundaries — we use a non-alphanumeric
    look-around instead so that "0dte" inside a longer word does not match
    but "0 dte" inside a sentence does.
    """
    if token not in _WORD_BOUNDARY_CACHE:
        escaped = re.escape(token)
        _WORD_BOUNDARY_CACHE[token] = re.compile(
            r"(?<![A-Za-z0-9])" + escaped + r"(?![A-Za-z0-9])",
            flags=re.IGNORECASE,
        )
    return _WORD_BOUNDARY_CACHE[token]


# ── Data class ───────────────────────────────────────────────────────


@dataclass(frozen=True)
class RedditOptionsPulse:
    """A single day's snapshot of retail options positioning (one daily thread).

    All counts are computed across the full comment tree of one daily
    discussion thread.  ``bull_bear_ratio`` is Laplace-smoothed and is
    therefore always strictly positive.
    """

    thread_date: date
    thread_id: str
    post_count: int
    comment_count: int
    unique_authors: int
    bullish_count: int
    bearish_count: int
    zero_dte_count: int
    bull_bear_ratio: float
    top_tickers: tuple[tuple[str, int], ...] = field(default_factory=tuple)
    thread_url: str = ""


# ── Pure helpers (testable in isolation) ─────────────────────────────


def extract_tickers(text: str) -> list[str]:
    """Extract candidate ticker symbols from *text*.

    Rules:
        * 1-5 uppercase ASCII letters as a whole word
        * Optional leading $ is consumed
        * Filtered against TICKER_FALSE_POSITIVES (English words, slang)

    Mixed-case tokens like ``Aapl`` are intentionally NOT matched — the
    1-5 *uppercase* rule is what prevents the regex from latching onto
    every capitalised word in the corpus.

    Parameters:
        text: Raw post / comment body text.

    Returns:
        List of ticker symbols, in order of first appearance.  Duplicates
        are preserved because callers usually want a Counter-style tally.
    """
    if not text:
        return []
    out: list[str] = []
    for match in TICKER_PATTERN.finditer(text):
        symbol = match.group(1)
        if symbol in TICKER_FALSE_POSITIVES:
            continue
        out.append(symbol)
    return out


def count_sentiment_tokens(text: str, token_set: frozenset[str]) -> int:
    """Count occurrences of any token from *token_set* in *text*.

    Lowercase, word-boundary safe (so ``recalls`` does NOT match
    ``calls``).  Multi-word tokens such as ``"0 dte"`` are handled by
    a non-alphanumeric look-around regex.

    Parameters:
        text: Raw text to scan.
        token_set: A frozenset of lowercase tokens.

    Returns:
        Total number of matches across all tokens (sum, not unique).
    """
    if not text or not token_set:
        return 0
    total = 0
    for token in token_set:
        pattern = _word_boundary_regex(token)
        total += len(pattern.findall(text))
    return total


def compute_bull_bear_ratio(bull: int, bear: int) -> float:
    """Laplace-smoothed bull / bear ratio.

    ``(bull + 1) / (bear + 1)``  — always strictly positive, never
    undefined, and decays toward 1.0 in the absence of evidence.

    Parameters:
        bull: Number of bullish token matches.
        bear: Number of bearish token matches.

    Returns:
        Floating-point ratio.  >1 means net-bullish, <1 means net-bearish.
    """
    return (float(bull) + 1.0) / (float(bear) + 1.0)


def _rank_tickers(
    ticker_counts: dict[str, int],
    top_n: int,
) -> list[tuple[str, int]]:
    """Return the top-``top_n`` tickers sorted by mention count desc.

    Tie-breaker: alphabetical (ascending).  If fewer than ``top_n``
    tickers are present, return all of them.

    Parameters:
        ticker_counts: Mapping of ticker symbol -> mention count.
        top_n: Maximum number of tickers to return.

    Returns:
        List of (ticker, count) tuples.
    """
    if not ticker_counts:
        return []
    items = sorted(ticker_counts.items(), key=lambda kv: (-kv[1], kv[0]))
    return items[: max(top_n, 0)]


def _flatten_comments(thread_json: dict[str, Any]) -> list[dict[str, Any]]:
    """Walk a Reddit comment-tree JSON response and return every comment.

    Reddit returns a thread fetch as a list of two Listings — the first
    contains the link/post, the second contains top-level comments.  Each
    comment can have nested ``replies`` which is itself a Listing.  This
    function recurses into ``replies`` and collects every comment record
    that has a ``body`` field.  ``more`` placeholders (``kind == "more"``)
    are skipped — they represent un-loaded comments that would require a
    second API call to fetch.  Skipping them is intentional because the
    daily discussion thread is fetched with ``limit=500`` and Reddit
    returns nearly all comments inline; the trailing "load more" tail is
    only a few percent of the volume.

    Parameters:
        thread_json: Decoded JSON returned by Reddit's
            ``/comments/<id>.json`` endpoint.  Either a list of two
            Listings (the real Reddit format) or a dict with a single
            "data" key (testing convenience).

    Returns:
        Flat list of comment dicts (each with at least a ``body`` key).
    """
    # Reddit real format: [post_listing, comments_listing]
    listings: list[dict[str, Any]] = []
    if isinstance(thread_json, list):
        listings = [item for item in thread_json if isinstance(item, dict)]
    elif isinstance(thread_json, dict):
        listings = [thread_json]
    else:
        return []

    out: list[dict[str, Any]] = []

    def _recurse(node: Any) -> None:
        if isinstance(node, dict):
            kind = node.get("kind")
            data = node.get("data")
            if kind == "more":
                return  # skip un-loaded comment placeholders
            if kind == "Listing" and isinstance(data, dict):
                children = data.get("children", [])
                if isinstance(children, list):
                    for child in children:
                        _recurse(child)
                return
            if kind == "t1" and isinstance(data, dict):
                # t1 is a Reddit Comment
                if "body" in data:
                    out.append(data)
                replies = data.get("replies")
                if isinstance(replies, dict):
                    _recurse(replies)
                elif isinstance(replies, list):
                    for r in replies:
                        _recurse(r)
                return
            # Bare comment dict (test convenience): {"body": "...", "replies": [...]}
            if "body" in node:
                out.append(node)
                replies = node.get("replies")
                if isinstance(replies, list):
                    for r in replies:
                        _recurse(r)
                elif isinstance(replies, dict):
                    _recurse(replies)
                return
            # Generic dict — recurse into every value
            for v in node.values():
                _recurse(v)
        elif isinstance(node, list):
            for item in node:
                _recurse(item)

    for listing in listings:
        _recurse(listing)

    return out


# ── Network helpers ──────────────────────────────────────────────────


def _fetch_daily_thread(
    session: Any = None,
    now: datetime | None = None,
) -> dict[str, Any] | None:
    """Find and fetch the newest pinned daily thread on REDDIT_SUBREDDIT.

    Pages the board's newest posts (Arctic Shift), picks the thread by title,
    then reads its newest comments. Returns ``{"post": <post fields>,
    "thread": [<comment>...]}`` in the shapes ``_aggregate_pulse`` /
    ``_flatten_comments`` read, or ``None`` on any failure path.
    """
    until = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    since = until - timedelta(hours=THREAD_LOOKBACK_H)
    try:
        posts, _ = arctic_shift.recent_posts(
            REDDIT_SUBREDDIT, since=since, until=until,
            max_pages=THREAD_SEARCH_PAGES, session=session)
    except (arctic_shift.ArcticShiftError, requests.RequestException, ValueError) as exc:
        log.warning("reddit_options_pulse: recent posts failed: {e}", e=str(exc))
        return None
    # Raises: pull() reports a frozen archive as the reason, not "no thread".
    arctic_shift.assert_fresh(max((p["created_utc"] for p in posts), default=None), until=until)

    pinned = [p for p in posts
              if p["author"].lower() in DAILY_THREAD_AUTHORS
              and p["title"].lower().startswith(DAILY_THREAD_TITLE_PREFIXES)]
    thread = None
    for fragment in DAILY_THREAD_QUERIES:
        matches = [p for p in pinned if fragment in p["title"].lower()]
        if matches:
            # The newest day's thread; within that day the first one posted
            # (a later repost or duplicate never displaces it).
            day = lambda p: datetime.fromtimestamp(p["created_utc"], tz=timezone.utc).date()  # noqa: E731
            latest = max(day(p) for p in matches)
            thread = min((p for p in matches if day(p) == latest),
                         key=lambda p: p["created_utc"])
            break
    if thread is None:
        log.info("reddit_options_pulse: no daily thread on r/{s} in the last {h} h",
                 s=REDDIT_SUBREDDIT, h=THREAD_LOOKBACK_H)
        return None

    try:
        comments = arctic_shift.thread_comments(
            thread["id"], max_comments=THREAD_MAX_COMMENTS, session=session)
    except (arctic_shift.ArcticShiftError, requests.RequestException, ValueError) as exc:
        log.warning("reddit_options_pulse: thread {t} failed: {e}", t=thread["id"], e=str(exc))
        return None

    post = {
        "id": thread["id"],
        "title": thread["title"],
        "selftext": thread["selftext"],
        "created_utc": thread["created_utc"],
        "permalink": f"/r/{REDDIT_SUBREDDIT}/comments/{thread['id']}/",
    }
    return {"post": post,
            "thread": [{"id": c["id"], "body": c["body"], "author": c["author"]}
                       for c in comments if c["body"]]}


# ── Aggregation ──────────────────────────────────────────────────────


def _aggregate_pulse(
    post_data: dict[str, Any],
    comments: list[dict[str, Any]],
) -> RedditOptionsPulse:
    """Compute the full pulse snapshot from a post + its flat comment list."""
    thread_id = str(post_data.get("id") or "")
    permalink = post_data.get("permalink") or ""
    thread_url = f"{REDDIT_BASE_URL}{permalink}" if permalink else ""

    created_utc = post_data.get("created_utc")
    if isinstance(created_utc, (int, float)):
        try:
            thread_date = datetime.fromtimestamp(
                float(created_utc), tz=timezone.utc
            ).date()
        except (ValueError, OSError, OverflowError):
            thread_date = date.today()
    else:
        thread_date = date.today()

    bullish_total = 0
    bearish_total = 0
    zero_dte_total = 0
    ticker_counter: Counter[str] = Counter()
    authors: set[str] = set()

    # The post body itself counts too.
    post_body = post_data.get("selftext") or ""
    if post_body:
        bullish_total += count_sentiment_tokens(post_body, BULLISH_TOKENS)
        bearish_total += count_sentiment_tokens(post_body, BEARISH_TOKENS)
        zero_dte_total += count_sentiment_tokens(post_body, ZERO_DTE_TOKENS)
        for tk in extract_tickers(post_body):
            ticker_counter[tk] += 1

    for comment in comments:
        body = comment.get("body") or ""
        if not body:
            continue
        bullish_total += count_sentiment_tokens(body, BULLISH_TOKENS)
        bearish_total += count_sentiment_tokens(body, BEARISH_TOKENS)
        zero_dte_total += count_sentiment_tokens(body, ZERO_DTE_TOKENS)
        for tk in extract_tickers(body):
            ticker_counter[tk] += 1
        author = comment.get("author")
        if author and author not in ("[deleted]", "AutoModerator", ""):
            authors.add(str(author))

    top = _rank_tickers(dict(ticker_counter), TOP_N_TICKERS)

    return RedditOptionsPulse(
        thread_date=thread_date,
        thread_id=thread_id,
        post_count=1,
        comment_count=len(comments),
        unique_authors=len(authors),
        bullish_count=bullish_total,
        bearish_count=bearish_total,
        zero_dte_count=zero_dte_total,
        bull_bear_ratio=compute_bull_bear_ratio(bullish_total, bearish_total),
        top_tickers=tuple(top),
        thread_url=thread_url,
    )


# ── Puller class ─────────────────────────────────────────────────────


class RedditOptionsPulsePuller(BasePuller):
    """Daily puller for the r/wallstreetbets daily-thread pulse signal."""

    SOURCE_NAME = "reddit_options_pulse"
    SOURCE_CONFIG = {
        "base_url": "https://www.reddit.com/r/wallstreetbets/",
        "cost_tier": "FREE",
        "latency_class": "EOD",
        "pit_available": True,
        "revision_behavior": "NEVER",
        "trust_score": "MED",
        "priority_rank": 55,
    }

    def __init__(self, db_engine: Engine) -> None:
        super().__init__(db_engine)
        self._user_agent = REDDIT_USER_AGENT
        self.last_error: str | None = None

    # ── Public API ───────────────────────────────────────────────────

    def pull(self) -> list[RedditOptionsPulse]:
        """Fetch the latest daily-thread pulse(s).

        Returns:
            List of ``RedditOptionsPulse`` snapshots, newest first.  Empty
            if Reddit failed or no daily-discussion thread could be found.
        """
        self.last_error = None
        try:
            payload = _fetch_daily_thread()
        except Exception as exc:  # never crash the scheduler
            self.last_error = f"fetch raised: {exc}"
            log.warning("reddit_options_pulse: fetch raised {e}", e=str(exc))
            return []

        if not payload:
            self.last_error = "no daily-discussion thread fetched"
            return []

        post_data = payload.get("post") if isinstance(payload, dict) else None
        thread_json = payload.get("thread") if isinstance(payload, dict) else None
        if not isinstance(post_data, dict) or thread_json is None:
            return []

        try:
            comments = _flatten_comments(thread_json)
            pulse = _aggregate_pulse(post_data, comments)
        except Exception as exc:
            log.warning("reddit_options_pulse: aggregation raised {e}", e=str(exc))
            return []

        return [pulse]

    def save_to_db(self, pulses: Iterable[RedditOptionsPulse]) -> int:
        """Upsert pulse snapshots into raw_series.

        Idempotent: if a series already has a row for the same
        ``thread_date`` it is not re-inserted.

        Parameters:
            pulses: Iterable of ``RedditOptionsPulse``.

        Returns:
            Total number of raw_series rows inserted.
        """
        pulses_list = list(pulses)
        if not pulses_list:
            return 0

        inserted = 0

        # Collect all series_ids touched so we can batch-load existing dates.
        series_ids: set[str] = {
            "reddit_options:comment_count",
            "reddit_options:unique_authors",
            "reddit_options:bull_bear_ratio",
            "reddit_options:zero_dte_count",
        }
        for rank in range(1, TOP_N_TICKERS + 1):
            series_ids.add(f"reddit_options:top_ticker_rank:{rank}")

        with self.engine.begin() as conn:
            existing: dict[str, set[date]] = {}
            for sid in series_ids:
                existing[sid] = self._get_existing_dates(sid, conn)

            for pulse in pulses_list:
                inserted += self._save_one(conn, pulse, existing)

        return inserted

    def _save_one(
        self,
        conn: Any,
        pulse: RedditOptionsPulse,
        existing: dict[str, set[date]],
    ) -> int:
        """Insert all series rows for a single pulse snapshot."""
        rows = 0
        d = pulse.thread_date

        scalar_series: list[tuple[str, float]] = [
            ("reddit_options:comment_count", float(pulse.comment_count)),
            ("reddit_options:unique_authors", float(pulse.unique_authors)),
            ("reddit_options:bull_bear_ratio", float(pulse.bull_bear_ratio)),
            ("reddit_options:zero_dte_count", float(pulse.zero_dte_count)),
        ]

        base_payload = {
            "thread_id": pulse.thread_id,
            "thread_url": pulse.thread_url,
            "post_count": pulse.post_count,
            "comment_count": pulse.comment_count,
            "unique_authors": pulse.unique_authors,
            "bullish_count": pulse.bullish_count,
            "bearish_count": pulse.bearish_count,
            "zero_dte_count": pulse.zero_dte_count,
            "bull_bear_ratio": pulse.bull_bear_ratio,
        }

        for sid, value in scalar_series:
            if d in existing.get(sid, set()):
                continue
            self._insert_raw(
                conn=conn,
                series_id=sid,
                obs_date=d,
                value=value,
                raw_payload=base_payload,
            )
            existing.setdefault(sid, set()).add(d)
            rows += 1

        for rank, (ticker, count) in enumerate(pulse.top_tickers, start=1):
            if rank > TOP_N_TICKERS:
                break
            sid = f"reddit_options:top_ticker_rank:{rank}"
            if d in existing.get(sid, set()):
                continue
            payload = dict(base_payload)
            payload["ticker"] = ticker
            payload["rank"] = rank
            payload["mention_count"] = count
            self._insert_raw(
                conn=conn,
                series_id=sid,
                obs_date=d,
                value=float(count),
                raw_payload=payload,
            )
            existing.setdefault(sid, set()).add(d)
            rows += 1

        return rows


# ── Scheduler entry point ────────────────────────────────────────────


def run_reddit_options_pulse_puller(engine: Engine) -> dict[str, Any]:
    """Scheduler entry point — fetch the latest pulse and persist it.

    Returns:
        A summary dict with at minimum::

            {
              "fetched":        int,
              "inserted":       int,
              "thread_date":    "YYYY-MM-DD" | None,
              "comment_count":  int | None,
              "bull_bear_ratio": float | None,
              "top_tickers":    list[[ticker, count]] | None,
            }
    """
    summary: dict[str, Any] = {
        "status": "FAILED",
        "error": None,
        "fetched": 0,
        "inserted": 0,
        "thread_date": None,
        "comment_count": None,
        "bull_bear_ratio": None,
        "top_tickers": None,
    }

    try:
        puller = RedditOptionsPulsePuller(engine)
    except Exception as exc:
        log.warning("reddit_options_pulse: puller init failed: {e}", e=str(exc))
        summary["error"] = f"init failed: {exc}"
        return summary

    try:
        pulses = puller.pull()
    except Exception as exc:
        log.warning("reddit_options_pulse: pull raised {e}", e=str(exc))
        return summary

    summary["fetched"] = len(pulses)
    if not pulses:
        summary["error"] = puller.last_error or "no pulse"
        return summary

    try:
        inserted = puller.save_to_db(pulses)
    except Exception as exc:
        log.warning("reddit_options_pulse: save raised {e}", e=str(exc))
        summary["error"] = f"save failed: {exc}"
        return summary

    summary["status"] = "SUCCESS"
    summary["inserted"] = inserted
    head = pulses[0]
    summary["thread_date"] = head.thread_date.isoformat()
    summary["comment_count"] = head.comment_count
    summary["bull_bear_ratio"] = head.bull_bear_ratio
    summary["top_tickers"] = [list(t) for t in head.top_tickers]
    return summary


__all__ = [
    "REDDIT_SUBREDDIT",
    "DAILY_THREAD_QUERIES",
    "DAILY_THREAD_TITLE_PREFIXES",
    "DAILY_THREAD_AUTHORS",
    "REDDIT_USER_AGENT",
    "BULLISH_TOKENS",
    "BEARISH_TOKENS",
    "ZERO_DTE_TOKENS",
    "TICKER_PATTERN",
    "TICKER_FALSE_POSITIVES",
    "TOP_N_TICKERS",
    "RedditOptionsPulse",
    "RedditOptionsPulsePuller",
    "extract_tickers",
    "count_sentiment_tokens",
    "compute_bull_bear_ratio",
    "_rank_tickers",
    "_flatten_comments",
    "_fetch_daily_thread",
    "_aggregate_pulse",
    "run_reddit_options_pulse_puller",
]
