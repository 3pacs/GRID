"""``status`` — activity and data quality only.

Pre-registration (Schedule): "Until then [60 valid sessions] the job
reports only activity and data quality (sessions logged, sessions excluded
and why, touches, trades), never returns or hit rates."

This module is written so that guarantee holds *by construction*, not by
convention: it never reads a record's `return_pct`, `pnl_usd`, or `held`
field, anywhere. It counts reach/trade *events*, never their outcomes.
Nothing here changes once 60 valid sessions is reached — `status` stays
outcome-free for the life of v1; only `evaluate` (run explicitly, once) is
allowed to look at results.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

from paper_log.gex_levels.config import (
    ALL_EXCLUSION_CODES,
    EXCL_MARKET_CLOSED,
    STOP_REVIEW_EXCLUSION_PCT,
    STOP_REVIEW_SESSION_COUNT,
)
from paper_log.gex_levels.reading import SessionPair, load_session_pairs
from paper_log.gex_levels.storage import PaperLogStore

# The registered stop rule, word for word (pre-registration, "Exclusions").
STOP_RULE_TEXT = (
    "If more than 10% of sessions are excluded (not counting `market_closed`) by the 30th "
    "session, v1 stops and the problem is fixed in a v2 with a new start date."
)

# The owner's rulings on this trial, kept as a tracked file beside the note
# that records them. `status` prints what that file says and nothing else:
# no ruling is written into this module.
OWNER_RULINGS_PATH = (
    Path(__file__).resolve().parents[2] / "docs" / "paper_log" / "gex-levels-v1-owner-rulings.json"
)
OWNER_RULINGS_SCHEMA = "paper-log-owner-rulings/1"
OWNER_RULINGS_TRIAL = "gex_levels_v1"


@dataclass(frozen=True)
class StatusReport:
    sessions_preopen: int
    sessions_postclose: int
    valid_sessions: int
    excluded_by_reason: dict[str, int] = field(default_factory=dict)
    real_reaches: int = 0
    placebo_reaches: int = 0
    real_trades: int = 0
    placebo_trades: int = 0
    # Set only when the stop rule was met at the 30th session.
    stop_review_advisory: str | None = None
    # What the stop rule found at the 30th session, the count since, and the
    # owner's rulings on record. Empty before the 30th session.
    stop_rule_lines: tuple[str, ...] = ()


def _count_reach_events(reaches_arm: dict[str, Any] | None) -> int:
    """How many levels in one arm ("real" or "placebo") were reached —
    a pure activity count, never *which* held/broke."""
    if not reaches_arm:
        return 0
    return sum(1 for outcome in reaches_arm.values() if outcome and outcome.get("status") == "reached")


def compute_status(log_dir: Path, rulings_path: Path | None = None) -> StatusReport:
    store = PaperLogStore(Path(log_dir))
    records = store.read_all()

    preopen = [r for r in records if r.get("kind") == "preopen"]
    postclose = [r for r in records if r.get("kind") == "postclose"]

    excluded_by_reason: dict[str, int] = {code: 0 for code in ALL_EXCLUSION_CODES}
    for r in preopen + postclose:
        if r.get("excluded"):
            reason = r.get("exclusion_reason") or "unknown"
            excluded_by_reason[reason] = excluded_by_reason.get(reason, 0) + 1
    excluded_by_reason = {k: v for k, v in excluded_by_reason.items() if v > 0}

    pairs = load_session_pairs(log_dir)
    valid_sessions = sum(1 for p in pairs.values() if p.valid)

    real_reaches = placebo_reaches = real_trades = placebo_trades = 0
    for r in postclose:
        if r.get("excluded"):
            continue
        reaches = r.get("reaches") or {}
        real_reaches += _count_reach_events(reaches.get("real"))
        placebo_reaches += _count_reach_events(reaches.get("placebo"))
        h3 = r.get("h3_trade") or {}
        if (h3.get("real") or {}).get("triggered"):
            real_trades += 1
        if (h3.get("placebo") or {}).get("triggered"):
            placebo_trades += 1

    stop_review_advisory, stop_rule_lines = _stop_review_advisory(
        list(pairs.values()), OWNER_RULINGS_PATH if rulings_path is None else Path(rulings_path)
    )

    return StatusReport(
        sessions_preopen=len(preopen),
        sessions_postclose=len(postclose),
        valid_sessions=valid_sessions,
        excluded_by_reason=excluded_by_reason,
        real_reaches=real_reaches,
        placebo_reaches=placebo_reaches,
        real_trades=real_trades,
        placebo_trades=placebo_trades,
        stop_review_advisory=stop_review_advisory,
        stop_rule_lines=stop_rule_lines,
    )


def _is_market_closed(pair: SessionPair) -> bool:
    return any(
        leg is not None and leg.get("exclusion_reason") == EXCL_MARKET_CLOSED
        for leg in (pair.preopen, pair.postclose)
    )


def _is_excluded(pair: SessionPair) -> bool:
    return any(leg is not None and leg.get("excluded") for leg in (pair.preopen, pair.postclose))


def _is_open(pair: SessionPair) -> bool:
    """Not excluded and no post-close record yet: the session can still be
    excluded when its post-close run happens."""
    return not _is_excluded(pair) and pair.postclose is None


def _stop_review_advisory(
    pairs: list[SessionPair], rulings_path: Path
) -> tuple[str | None, tuple[str, ...]]:
    """The registered stop rule (`STOP_RULE_TEXT`), applied as written.

    "by the 30th session" is one moment. The rate is taken over the first
    30 sessions by session date and the rule is met or not met there. The
    answer does not change afterwards: exclusions after the 30th session
    are reported as a count, and do not raise a review the rule does not
    call for. (Before 2026-12-11 this function re-applied the 10% limit to
    the running rate on every run "at or past" session 30, so the output
    asked for a stop the registration does not ask for.)

    `market_closed` days are not sessions ("no regular session that day"),
    so they are out of both the count of sessions and the count of
    exclusions. A session is excluded when either of its records is, the
    same reading `SessionPair.valid` uses.

    Returns `(advisory, lines)`. `advisory` is set only when the rule was
    met at the 30th session. `lines` is empty before the 30th session;
    after it, what the rule found there, the count to date, and the
    owner's rulings on record (or that the record could not be read).

    Informational only: nothing in this codebase halts the job over this.
    Counts of sessions and exclusions only, never an outcome.
    """
    sessions = sorted(
        (p for p in pairs if not _is_market_closed(p)), key=lambda p: str(p.session_date)
    )
    if len(sessions) < STOP_REVIEW_SESSION_COUNT:
        return None, ()

    first = sessions[:STOP_REVIEW_SESSION_COUNT]
    n_first = len(first)
    excluded_first = sum(1 for p in first if _is_excluded(p))
    pct_first = excluded_first / n_first
    met = pct_first > STOP_REVIEW_EXCLUSION_PCT
    limit = f"{STOP_REVIEW_EXCLUSION_PCT:.0%}"

    check = (
        f"stop rule, judged once at session {STOP_REVIEW_SESSION_COUNT} "
        f"({first[-1].session_date}): {excluded_first}/{n_first} sessions excluded "
        f"({pct_first:.1%}), not counting market_closed. "
    )
    if met:
        check += (
            f"That is more than {limit}: the rule is met. Pre-registration says v1 stops "
            "and the problem is fixed in a v2."
        )
    else:
        check += f"The rule needs more than {limit}: not met, so it does not stop v1."
    n_open = sum(1 for p in first if _is_open(p))
    if n_open:
        verb = "has" if n_open == 1 else "have"
        check += (
            f" ({n_open} of the {n_first} {verb} no post-close record yet, so this count "
            "is not final.)"
        )

    lines: list[str] = []
    if not met:
        lines.append(check)
    if len(sessions) > n_first:
        excluded_all = sum(1 for p in sessions if _is_excluded(p))
        lines.append(
            f"after session {STOP_REVIEW_SESSION_COUNT}: {excluded_all}/{len(sessions)} "
            f"sessions excluded to date ({excluded_all / len(sessions):.1%}), not counting "
            "market_closed. The rule is judged at session "
            f"{STOP_REVIEW_SESSION_COUNT} only; this count does not reopen it."
        )
    lines.extend(_owner_ruling_lines(rulings_path))
    return (check if met else None), tuple(lines)


def _owner_ruling_lines(rulings_path: Path) -> list[str]:
    """The owner's rulings, as the tracked record gives them: date, who,
    the quoted words and, under each, the question the words answered
    (quoted words alone can read as an instruction: "Start near-close").
    If the record is missing or cannot be read as what it should be, say
    so and show no ruling. Never a default."""
    try:
        rulings = _read_owner_rulings(rulings_path)
    except (OSError, ValueError, TypeError) as exc:
        unread = (
            f"owner ruling: the record could not be read ({rulings_path.name}: {exc}). "
            "No ruling is shown; that is not a statement that none was made."
        )
        return [unread]
    if not rulings:
        return [f"no owner ruling on record ({rulings_path.name})."]
    lines: list[str] = []
    for d, who, words, question in rulings:
        lines.append(f'owner ruling on record, {d} ({who}): "{words}"')
        lines.append(f"  asked: {question}")
    lines.append(
        f"rulings read from docs/paper_log/{rulings_path.name}. They record what was "
        "asked and answered on those dates; printing them installs nothing and asks "
        "for nothing."
    )
    return lines


def _read_owner_rulings(rulings_path: Path) -> list[tuple[str, str, str, str]]:
    """`(date, ruled_by, words, question)` per ruling, in file order. Raises
    `OSError`, `ValueError` or `TypeError` on anything short of a well-formed record."""
    try:
        raw = json.loads(rulings_path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise OSError(exc.strerror or type(exc).__name__) from exc
    except ValueError as exc:
        raise ValueError("not valid JSON") from exc
    if not isinstance(raw, dict):
        raise TypeError("not a JSON object")
    if raw.get("schema") != OWNER_RULINGS_SCHEMA:
        raise ValueError(f"schema is not {OWNER_RULINGS_SCHEMA}")
    if raw.get("trial") != OWNER_RULINGS_TRIAL:
        raise ValueError(f"trial is not {OWNER_RULINGS_TRIAL}")
    entries = raw.get("rulings")
    if not isinstance(entries, list):
        raise TypeError("rulings is not a list")

    out: list[tuple[str, str, str, str]] = []
    for i, entry in enumerate(entries, start=1):
        if not isinstance(entry, dict):
            raise TypeError(f"ruling {i} is not an object")
        values = [entry.get(k) for k in ("date", "ruled_by", "words", "question")]
        if not all(isinstance(v, str) and v.strip() for v in values):
            raise ValueError(f"ruling {i} lacks a date, ruled_by, words or question")
        d, who, words, question = (v.strip() for v in values)
        try:
            date.fromisoformat(d)
        except ValueError as exc:
            raise ValueError(f"ruling {i} has a date that is not YYYY-MM-DD") from exc
        out.append((d, who, words, question))
    return out


def format_status(report: StatusReport) -> str:
    lines = [
        "paper_log gex_levels v1 — status (activity and data quality only)",
        f"  preopen records:   {report.sessions_preopen}",
        f"  postclose records: {report.sessions_postclose}",
        f"  valid sessions:    {report.valid_sessions}",
        "  excluded by reason:",
    ]
    if report.excluded_by_reason:
        for reason, count in sorted(report.excluded_by_reason.items()):
            lines.append(f"    {reason}: {count}")
    else:
        lines.append("    (none)")
    lines.extend([
        f"  real-level reaches:    {report.real_reaches}",
        f"  placebo-level reaches: {report.placebo_reaches}",
        f"  real H3 trades:        {report.real_trades}",
        f"  placebo H3 trades:     {report.placebo_trades}",
    ])
    if report.stop_review_advisory:
        lines.append(f"  ADVISORY: {report.stop_review_advisory}")
    for line in report.stop_rule_lines:
        lines.append(f"  {line}")
    return "\n".join(lines)
