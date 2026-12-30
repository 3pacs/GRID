"""Note the stored gateway decisions whose past-patterns base rates were never measured.

    python -m scripts.note_gateway_decisions                                     # counts and a digest
    python -m scripts.note_gateway_decisions --apply --expect 287 --digest <hex> # writes the notes

Writes only to ``gateway_decision_notes``. The decision rows are read, never
changed (they can't be: the table is insert-only). Without ``--apply`` the
transaction is read-only.

``--expect`` and ``--digest`` are what the run without ``--apply`` printed: the
number of matching decisions and the hash over their ids and record hashes. If
either differs, nothing is written. Running it twice adds nothing.
"""

from __future__ import annotations

import argparse
import sys

from sqlalchemy import text
from sqlalchemy.engine import Engine

from intelligence import gateway_decision_notes as notes


def run(engine: Engine, *, apply: bool = False, expect: int | None = None, digest: str | None = None) -> int:
    """Exit code: 0 done, 1 the decisions are not the expected ones."""
    with engine.begin() as conn:
        # One snapshot for the scan and the writes.
        conn.execute(text(
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ" + ("" if apply else " READ ONLY")
        ))
        conn.execute(text("SET LOCAL lock_timeout = '5s'"))
        conn.execute(text("SET LOCAL statement_timeout = '60s'"))
        scan = notes.scan_patterns(conn)
        print(f"never measured: {len(scan.unmeasured)}; other: {scan.other}; unclassified: {scan.unclassified}")
        print(f"digest: {scan.digest}")
        if not apply:
            print("counts only; nothing was written.")
            return 0
        if (len(scan.unmeasured), scan.digest) != (expect, digest):
            print(f"stopped: expected {expect} decisions with digest {digest}. Nothing was written.")
            return 1
        added = sum(
            notes.add_note(
                conn, record_id, sha, code=notes.UNMEASURED_PATTERN,
                path=notes.UNMEASURED_PATTERN_PATH, detail=notes.UNMEASURED_PATTERN_DETAIL,
            )
            for record_id, sha in scan.unmeasured
        )
        print(f"notes added: {added}; already there: {len(scan.unmeasured) - added}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--expect", type=int)
    parser.add_argument("--digest")
    args = parser.parse_args(argv)
    if args.apply and (args.expect is None or args.digest is None):
        parser.error("--apply needs --expect and --digest from a run without it")
    from db import get_engine

    return run(get_engine(), apply=args.apply, expect=args.expect, digest=args.digest)


if __name__ == "__main__":
    sys.exit(main())
