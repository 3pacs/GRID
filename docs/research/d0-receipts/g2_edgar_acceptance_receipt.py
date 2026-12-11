"""Receipt for the registered G2 EDGAR 8-K acceptance files (GRID#1129, input ``sec.edgar.8k_acceptance``).

Reads the job's output directory and prints one JSON object: the sha256, size and line count of every
file the job wrote, the job's own stage summaries, and row counts by year, form, item family and
contract window. It reads acceptance instants, forms and item numbers only: no price, no return and
no outcome. The output directory itself is kept by the research owner outside the repository; this
receipt names it by content (sha256), never by location.

Usage, from the repository root at the recorded code revision:
    python -B docs/research/d0-receipts/g2_edgar_acceptance_receipt.py <out-dir> > g2_edgar_acceptance.result.json
"""

from __future__ import annotations

import hashlib
import json
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
MODULE = Path("ingestion/edgar_acceptance_backfill.py")
FILES = ("plan.jsonl", "plan.summary.json", "acceptance_8k.jsonl", "reconciliation.json", "missing.jsonl",
         "conflicts.jsonl", "problems.jsonl", "verify.json", "code_revision.txt",
         "raw/submissions.manifest.jsonl", "run.sh", "run.log")
JOB_SCRIPT = ("run.sh is the copy of the job that ran; it names private locations, so the repository keeps "
              "g2_edgar_acceptance_run.sh, the same job with those locations as arguments. run.log is its "
              "stdout and stderr; the stage summaries below are read from it.")
DEV = ("2012-01-01", "2018-12-31")
HOLDOUT = ("2019-01-01", "2025-12-31")
F1_ITEMS = {"2.02"}
F2_ITEMS = {"1.01", "2.01", "1.02"}


def file_facts(path: Path) -> dict:
    h = hashlib.sha256()
    lines = 0
    size = 0
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
            lines += chunk.count(b"\n")
            size += len(chunk)
    return {"bytes": size, "lines": lines, "sha256": h.hexdigest()}


def window_of(day: str) -> str:
    if DEV[0] <= day <= DEV[1]:
        return "development"
    if HOLDOUT[0] <= day <= HOLDOUT[1]:
        return "holdout"
    return "outside"


def main(out: Path) -> dict:
    files = {name: file_facts(out / name) for name in FILES}
    stages = []
    for line in (out / "run.log").read_text(encoding="utf-8").splitlines():
        if line.startswith("{"):
            stages.append(json.loads(line))
    by_year: Counter = Counter()
    by_form: Counter = Counter()
    by_window: Counter = Counter()
    family: Counter = Counter()
    family_window: Counter = Counter()
    filed_after_accept_day = 0
    filed_before_accept_day = 0
    multi_source = 0
    with (out / "acceptance_8k.jsonl").open(encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            a = datetime.fromisoformat(r["acceptance_utc"].replace("Z", "+00:00")).astimezone(ET)
            day = a.date().isoformat()
            by_year[day[:4]] += 1
            by_form[r["form"]] += 1
            w = window_of(day)
            by_window[w] += 1
            items = set(r.get("items") or [])
            fam = "D1-F1" if items & F1_ITEMS else ("D1-F2" if items & F2_ITEMS else "other")
            family[fam] += 1
            family_window[f"{fam}/{w}"] += 1
            if r["filing_date"] > day:
                filed_after_accept_day += 1
            elif r["filing_date"] < day:
                filed_before_accept_day += 1
            if r.get("n_sources", 1) > 1:
                multi_source += 1
    return {
        "schema": "d0-input-receipt/sec.edgar.8k_acceptance/1",
        "input_id": "sec.edgar.8k_acceptance",
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "code_revision": (out / "code_revision.txt").read_text(encoding="utf-8").strip(),
        "module": {"path": str(MODULE), "sha256": hashlib.sha256(MODULE.read_bytes()).hexdigest()},
        "query": "docs/research/d0-receipts/g2_edgar_acceptance_run.sh",
        "job_script": JOB_SCRIPT,
        "stages": stages,
        "files": files,
        "reconciliation": json.loads((out / "reconciliation.json").read_text(encoding="utf-8")),
        "rows": {
            "by_acceptance_year_et": dict(sorted(by_year.items())),
            "by_form": dict(sorted(by_form.items())),
            "by_contract_window": dict(sorted(by_window.items())),
            "by_family": dict(sorted(family.items())),
            "by_family_and_window": dict(sorted(family_window.items())),
            "filing_date_after_acceptance_day_et": filed_after_accept_day,
            "filing_date_before_acceptance_day_et": filed_before_accept_day,
            "accepted_from_more_than_one_source": multi_source,
            "family_rule": "D1-F1 = any Item 2.02; else D1-F2 = any of 1.01, 2.01, 1.02 (contract section 5.1, "
                           "one event per accession); windows by acceptance date in New York time (section 5.2)",
        },
        "reads": "acceptance instants, forms and item numbers only; no price, return or outcome",
    }


if __name__ == "__main__":
    print(json.dumps(main(Path(sys.argv[1])), indent=1, sort_keys=True))
