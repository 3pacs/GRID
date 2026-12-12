"""How long the forward D1 window needs to reach the §5.3 sample floor: an estimate from counts only (#1129).

Pure. It reads two committed receipts and no database, provider, price or outcome:

* ``d1_forward_counts.result.json``: the 2026 8-K accessions per family per week, as the existing SEC
  collector stored them (its own issuer set, before any liquidity or identity filter);
* ``g3_refusals_run2.result.json``: the published per-cell counts of the second G3 refusal run (#1677). Only
  the holdout cells' ``READ`` counts are used, divided by the seven holdout years, as the yearly number of
  events a full-EDGAR universe read. These counts were published in #1677; no holdout row is read here.

The §5.3 floor, per family x horizon cell, is at least 200 events in the top ranking quintile and at least 60
distinct event weeks. A family's two horizon cells hold the same events, so one estimate covers both; the +20
cell then needs 20 more sessions for its last outcomes to mature.

The model, fixed here:

* weeks: the 34 complete weeks from 2026-04-13 (the first week with steady rows) to 2026-11-30, in order;
* ``scale``: ``collector`` uses each week's stored count as is; ``full`` multiplies it by the ratio of the
  full-universe yearly read count to the collector's yearly count, so the 2026 seasonality is kept;
* ``q``: the share of read events in the top quintile. 0.2 if the development breakpoints split forward
  events as they split the events they were computed on; 0.1 as a pessimistic case;
* ``top_per_week``: mean top-quintile events per week; ``weeks_to_200_avg`` = 200 / that, rounded;
  ``weeks_to_200_worst_start``: the most weeks needed over every starting week of the cycle;
* ``qualifying_week_share``: the mean over weeks of 1 - (1 - q) ** n, the chance a week of n read events has
  at least one top-quintile event; ``weeks_to_60_event_weeks`` = 60 / that, rounded.

Run: ``python docs/research/d0-receipts/d1_forward_floor.py > d1_forward_floor.result.json``.
"""

from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
FIRST_WEEK = date(2026, 4, 13)
LAST_WEEK = date(2026, 11, 30)
HOLDOUT_YEARS = 7
WEEKS_PER_YEAR = 52.18
TOP_FLOOR = 200
WEEK_FLOOR = 60
SHARES = (0.2, 0.1)


def weeks() -> list[str]:
    out, d = [], FIRST_WEEK
    while d <= LAST_WEEK:
        out.append(d.isoformat())
        d += timedelta(days=7)
    return out


def estimate(counts: dict, run2: dict) -> dict:
    wk = weeks()
    per_week: dict[tuple[str, str], int] = {(w, f): int(n) for w, f, n, _ in counts["weekly"]}
    res: dict = {"schema": "d1-forward-floor/1", "weeks": {"first": wk[0], "last": wk[-1], "n": len(wk)},
                 "floor": {"top_quintile_events": TOP_FLOOR, "distinct_event_weeks": WEEK_FLOOR}, "families": {}}
    for fam in ("D1-F1", "D1-F2"):
        n = [per_week.get((w, fam), 0) for w in wk]
        per_year = sum(n) / len(wk) * WEEKS_PER_YEAR
        full = run2["cells"][f"{fam}/holdout"]["READ"] / HOLDOUT_YEARS
        cases = []
        for label, s in (("collector", 1.0), ("full", full / per_year)):
            rate = [v * s for v in n]
            for q in SHARES:
                top = sum(rate) * q / len(wk)
                worst = 0
                for start in range(len(wk)):
                    acc, k = 0.0, start
                    while acc < TOP_FLOOR:
                        acc += rate[k % len(wk)] * q
                        k += 1
                    worst = max(worst, k - start)
                share = sum(1 - (1 - q) ** r for r in rate) / len(wk)
                cases.append({"scale": label, "q": q, "top_per_week": round(top, 1),
                              "weeks_to_200_avg": round(TOP_FLOOR / top), "weeks_to_200_worst_start": worst,
                              "qualifying_week_share": round(share, 2),
                              "weeks_to_60_event_weeks": round(WEEK_FLOOR / share)})
        res["families"][fam] = {"collector_events": sum(n), "collector_per_year": round(per_year),
                                "weeks_with_no_event": sum(v == 0 for v in n),
                                "full_read_per_year": round(full), "full_scale": round(full / per_year, 2),
                                "cases": cases}
    return res


def main() -> None:
    counts = json.loads((HERE / "d1_forward_counts.result.json").read_text())
    run2 = json.loads((HERE / "g3_refusals_run2.result.json").read_text())
    print(json.dumps(estimate(counts, run2), indent=1))


if __name__ == "__main__":
    main()
