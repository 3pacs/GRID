#!/usr/bin/env python3
"""Merge the monthly chunks of g15_tiingo_same_evening.sql into one result JSON (G15 evidence).

Counts add across chunks (the chunks are disjoint obs_date ranges). Distinct-ticker counts and
percentiles do not add; they stay per chunk under ``chunks``. Every chunk's raw output is kept
verbatim, so the totals can be re-derived.

Usage: g15_tiingo_same_evening_combine.py <chunks.jsonl> <query.sql> <runner.sh> <started> <finished> <out.json>
"""
from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path
from typing import Any

SUM_BY_BASIS = ("keys_total", "keys_with_more_than_one_success_row", "keys_latest_differs_from_first",
                "keys_latest_differs_from_first_rel_gt_1e-4", "keys_latest_differs_from_first_rel_gt_1e-2")
SUM_SAME_EVENING = ("keys", "sessions", "agree_exact", "revised", "revised_rel_gt_1e-9", "revised_rel_gt_1e-4",
                    "revised_rel_gt_1e-2", "keys_with_more_than_one_success_row", "keys_with_rows_after_deadline")


def _sha(path: str) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def combine(chunks: list[dict[str, Any]]) -> dict[str, Any]:
    totals: dict[str, Any] = {}
    for basis in ("close", "adj_close"):
        bb: dict[str, Any] = {k: 0 for k in SUM_BY_BASIS}
        bb["keys_by_class"] = {}
        se: dict[str, Any] = {k: 0 for k in SUM_SAME_EVENING}
        se["revision_rel_max"] = None
        bc: dict[str, Any] = {"keys": 0, "sessions": 0, "latest_differs_from_first": 0, "sample": []}
        revised: list[dict[str, Any]] = []
        nonsuccess = 0
        for c in chunks:
            nonsuccess += int((c.get("nonsuccess_rows") or {}).get(basis) or 0)
            b = (c.get("by_basis") or {}).get(basis) or {}
            for k in SUM_BY_BASIS:
                bb[k] += int(b.get(k) or 0)
            for klass, n in (b.get("keys_by_class") or {}).items():
                bb["keys_by_class"][klass] = bb["keys_by_class"].get(klass, 0) + int(n)
            s = (c.get("same_evening") or {}).get(basis) or {}
            for k in SUM_SAME_EVENING:
                se[k] += int(s.get(k) or 0)
            m = s.get("revision_rel_max")
            if m is not None:
                se["revision_rel_max"] = m if se["revision_rel_max"] is None else max(se["revision_rel_max"], m)
            p = (c.get("first_pull_before_close") or {}).get(basis) or {}
            for k in ("keys", "sessions", "latest_differs_from_first"):
                bc[k] += int(p.get(k) or 0)
            bc["sample"] += p.get("sample") or []
            revised += (c.get("same_evening_revised_top400") or {}).get(basis) or []
        se["agreement_rate"] = (se["agree_exact"] / se["keys"]) if se["keys"] else None
        totals[basis] = {"nonsuccess_rows": nonsuccess, "by_basis": bb, "same_evening": se,
                         "first_pull_before_close": bc, "same_evening_revised": revised}
    return totals


def main(argv: list[str]) -> int:
    chunks_path, sql, runner, started, finished, out = argv[1:7]
    chunks = [json.loads(line) for line in Path(chunks_path).read_text(encoding="utf-8").splitlines() if line.strip()]
    result = {
        "receipt": "g15_tiingo_same_evening",
        "query_sha256": _sha(sql),
        "runner_sha256": _sha(runner),
        "combiner_sha256": _sha(__file__),
        "chunks_jsonl_sha256": _sha(chunks_path),
        "started_at": Path(started).read_text().strip(),
        "finished_at": Path(finished).read_text().strip(),
        "window": {"obs_date_from": "2026-01-01", "obs_date_to": "2026-11-25"},
        "chunk_ranges": [c.get("chunk") for c in chunks],
        "totals": combine(chunks),
        "chunks": chunks,
    }
    with open(out, "x", encoding="utf-8") as fh:
        json.dump(result, fh, indent=1, sort_keys=True)
        fh.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
