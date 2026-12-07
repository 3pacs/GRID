"""Record a rule-based postmortem for every eligible failure that has none (no LLM, no age limit).

The nightly batch (``intelligence.postmortem.batch_postmortem``) records every failure of the last
30 days and LLM-narrates the newest. Failures older than that which never got a postmortem (on
2026-11-27: 317,899 Oracle misses scored in May 2026, plus 864 recent ones) are recorded only by
this explicit run. It is never scheduled; running ``--apply`` against production is an owner decision.

"Eligible" is the recordable-miss rule of ``intelligence/miss_population.py``, the one the nightly
batch and the coverage count use: an AstroGrid prediction, a direction that cannot be graded, an
unscored or undated miss, or one dated after the run's ``now`` is not selected.

    python -m scripts.postmortem_backfill                      # dry run: counts, writes nothing
    python -m scripts.postmortem_backfill --apply --limit 1000 --max-seconds 600   # a budgeted slice
    python -m scripts.postmortem_backfill --apply --limit 1000 --max-seconds 600 --scored-before 2026-06-01

Every ``--apply`` run states a budget: ``--limit`` rows and ``--max-seconds`` (no new row is
started after it). A bulk run is staged: a timed first slice, the readers measured, then the
next slice (the PR's run sheet), never one unbounded pass.

A written row is the rule-based classifier's record: failure_category, root_cause, signals wrong and
right, the classifier's "what we missed", ``full_analysis.analysis_method = 'rules'`` and a NULL
analysis confidence. No LLM is called, so no GPU time and no paid provider. A failure older than
``POSTMORTEM_EVENT_WINDOW_DAYS`` emits no PostmortemCompleted (no trust update, no model-weight
decay). Idempotent and resumable: a failure with a postmortem is never selected again, and the store
writes at most one per prediction or trade. Readers window postmortems by the failure's own date
(``miss_on_or_after_sql``), so these rows never read as recent lessons.
"""

from __future__ import annotations

import argparse
import sys
import time
from datetime import date, datetime, timezone
from typing import Any, Callable, Iterator

from loguru import logger as log

import intelligence.postmortem as pm
from intelligence.miss_population import PREDICTIONS, TRADES, MissStore, PostgresMissStore, Window

PAGE_SIZE = 5000
PROGRESS_EVERY = 5000

# The recordable misses of intelligence/miss_population.py, the same rule the nightly batch selects by,
# without its 30-day window. A miss is never dated after ``now`` (the store would refuse its record).
SOURCES: tuple[str, ...] = (PREDICTIONS, TRADES)


def _now(now: datetime | None) -> datetime:
    return now if now is not None else datetime.now(timezone.utc)


def _window(now: datetime | None, scored_after: date | None, scored_before: date | None) -> Window:
    """``--scored-after`` (inclusive) and ``--scored-before`` (exclusive) as UTC days, ending at ``now``."""
    return Window.between_dates(_now(now), on_or_after=scored_after, before=scored_before)


def _store(engine: Any, store: MissStore | None) -> MissStore:
    return store if store is not None else PostgresMissStore(engine)


def count_unrecorded(
    engine: Any,
    scored_after: date | None = None,
    scored_before: date | None = None,
    *,
    now: datetime | None = None,
    store: MissStore | None = None,
) -> dict[str, Any]:
    """Unrecorded recordable misses per source, by UTC month of the miss."""
    misses = _store(engine, store)
    window = _window(now, scored_after, scored_before)
    out: dict[str, Any] = {}
    for source in SOURCES:
        by_month = misses.unrecorded_by_month(source, window)
        out[source] = {"by_month": by_month, "total": sum(by_month.values())}
    return out


def iter_unrecorded(
    engine: Any,
    source: str,
    scored_after: date | None = None,
    scored_before: date | None = None,
    page_size: int = PAGE_SIZE,
    *,
    now: datetime | None = None,
    store: MissStore | None = None,
) -> Iterator[Any]:
    """Ids of unrecorded recordable misses, newest first, in keyset pages.

    The keyset (miss instant, id) always advances, so a miss the writer refuses (and leaves unrecorded)
    is passed once per run, never re-selected in a loop. ``now`` is fixed for the whole iteration.
    """
    misses = _store(engine, store)
    window = _window(now, scored_after, scored_before)
    after: tuple[datetime, Any] | None = None
    while True:
        page = misses.unrecorded_page(source, window, after=after, page_size=int(page_size))
        if not page:
            return
        for cand in page:
            yield cand.id
        last = page[-1]
        after = (last.miss_at, last.id)
        if len(page) < page_size:
            return


def run_backfill(
    engine,
    *,
    limit: int | None = None,
    scored_after: date | None = None,
    scored_before: date | None = None,
    max_errors: int = 100,
    page_size: int = PAGE_SIZE,
    max_seconds: float | None = None,
    clock: Callable[[], float] = time.monotonic,
    now: datetime | None = None,
    store: MissStore | None = None,
    writers: dict[str, Callable[..., Any]] | None = None,
) -> dict[str, int]:
    """Record every selected failure (``narrate=False``) within ``limit`` rows and ``max_seconds``.

    Returns selected / written / skipped / error counts and ``stopped`` (1 when the time budget
    ended the run; the rest stays unrecorded and a later run resumes from it). ``now`` ends the
    window (None: the real clock, read once); ``store`` is the miss-population seam; ``writers``
    maps a source to its writer (None: the postmortem writers).
    """
    if writers is None:
        writers = {
            PREDICTIONS: pm.generate_prediction_postmortem,
            TRADES: pm.generate_postmortem,
        }
    run_now = _now(now)
    stats = {"selected": 0, "written": 0, "skipped": 0, "errors": 0, "stopped": 0}
    started = clock()
    for source in SOURCES:
        for ident in iter_unrecorded(engine, source, scored_after, scored_before, page_size, now=run_now, store=store):
            if limit is not None and stats["selected"] >= limit:
                return stats
            if max_seconds is not None and clock() - started >= max_seconds:
                stats["stopped"] = 1
                log.info("postmortem_backfill: time budget of {s}s spent; stopping", s=max_seconds)
                return stats
            stats["selected"] += 1
            try:
                if writers[source](engine, ident, narrate=False) is not None:
                    stats["written"] += 1
                else:
                    stats["skipped"] += 1   # refused by the writer, or already recorded meanwhile
            except Exception as exc:  # noqa: BLE001 - one bad row must not stop the run
                stats["errors"] += 1
                log.warning("postmortem_backfill: {s} {i} failed: {e}", s=source, i=ident, e=str(exc))
                if stats["errors"] >= max_errors:
                    log.error("postmortem_backfill: stopping after {n} errors", n=stats["errors"])
                    return stats
            if stats["selected"] % PROGRESS_EVERY == 0:
                log.info(
                    "postmortem_backfill: {sel} selected, {w} written, {sk} skipped, {er} errors, {t:.0f}s",
                    sel=stats["selected"], w=stats["written"], sk=stats["skipped"], er=stats["errors"],
                    t=clock() - started,
                )
    return stats


def _parse_date(value: str) -> date:
    return datetime.strptime(value, "%Y-%m-%d").date()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--apply", action="store_true", help="Write the records. Without it: counts only.")
    ap.add_argument("--limit", type=int, default=None, help="Record at most N failures this run.")
    ap.add_argument("--scored-after", type=_parse_date, default=None, help="Only failures on/after YYYY-MM-DD (UTC).")
    ap.add_argument("--scored-before", type=_parse_date, default=None, help="Only failures before YYYY-MM-DD (UTC).")
    ap.add_argument("--max-errors", type=int, default=100, help="Stop after this many failed rows.")
    ap.add_argument("--max-seconds", type=float, default=None,
                    help="Start no new row after this many seconds (required with --apply).")
    args = ap.parse_args(argv)

    from db import get_engine

    engine = get_engine()
    now = datetime.now(timezone.utc)   # one clock for the whole run: counts, selection and the final count
    before = count_unrecorded(engine, args.scored_after, args.scored_before, now=now)
    for name, info in before.items():
        print(f"{name}: {info['total']:,} unrecorded")
        for month, n in info["by_month"].items():
            print(f"  {month}: {n:,}")
    if not args.apply:
        print("\nDry run: nothing written. Add --apply --limit N --max-seconds S to record them "
              "(rule-based, no LLM).")
        return 0
    if args.limit is None or args.max_seconds is None:
        print("\n--apply needs an explicit budget: --limit N and --max-seconds S.")
        return 2

    stats = run_backfill(
        engine, limit=args.limit, scored_after=args.scored_after,
        scored_before=args.scored_before, max_errors=args.max_errors, max_seconds=args.max_seconds, now=now,
    )
    print(f"\nselected {stats['selected']:,}, written {stats['written']:,}, "
          f"skipped {stats['skipped']:,}, errors {stats['errors']:,}"
          + (" (stopped at the time budget)" if stats["stopped"] else ""))
    after = count_unrecorded(engine, args.scored_after, args.scored_before, now=now)
    for name, info in after.items():
        print(f"{name}: {info['total']:,} still unrecorded")
    return 1 if stats["errors"] else 0


if __name__ == "__main__":
    sys.exit(main())
