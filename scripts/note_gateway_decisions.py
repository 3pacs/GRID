"""Note the stored gateway decisions whose past-patterns result was never measured.

    python -m scripts.note_gateway_decisions --expect 287            # counts only
    python -m scripts.note_gateway_decisions --expect 287 --apply    # writes the notes

Writes only to ``gateway_decision_notes``. The decision rows are read, never
changed (they can't be: the table is insert-only). Without ``--apply`` the
connection is read-only.

``--expect`` is the number of matching decisions the operator was told about.
Any other count stops the run before a write. Running it twice adds nothing.
"""

from __future__ import annotations

import argparse
import sys

from sqlalchemy import text
from sqlalchemy.engine import Engine

from intelligence import gateway_decision_notes as notes


def run(engine: Engine, *, expect: int, apply: bool) -> int:
    """Exit code: 0 done, 1 the count is not the expected one."""
    with engine.begin() as conn:
        if not apply:
            conn.execute(text("SET TRANSACTION READ ONLY"))
        conn.execute(text("SET LOCAL lock_timeout = '5s'"))
        conn.execute(text("SET LOCAL statement_timeout = '60s'"))
        matched, read = notes.find_unmeasured_patterns(conn)
        print(f"decisions read: {read}; past-patterns result never measured: {len(matched)}")
        if len(matched) != expect:
            print(f"stopped: expected {expect}. Nothing was written.")
            return 1
        if not apply:
            print("counts only; nothing was written. Add --apply to write the notes.")
            return 0
        added = notes.add_notes(
            conn, matched, code=notes.UNMEASURED_PATTERN,
            path=notes.UNMEASURED_PATTERN_PATH, detail=notes.UNMEASURED_PATTERN_DETAIL,
        )
        print(f"notes added: {added}; already there: {len(matched) - added}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--expect", type=int, required=True)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    from db import get_engine

    return run(get_engine(), expect=args.expect, apply=args.apply)


if __name__ == "__main__":
    sys.exit(main())
