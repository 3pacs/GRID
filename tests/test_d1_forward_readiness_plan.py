"""The forward-D1 readiness plan (#1129): the historical park it records, the counts it rests on and its estimate.

* The manifest's D1 rows record the park with the second G3 refusal run's rates and the receipt's sha256.
* The 2026 counts receipt was made by the committed read-only query and holds no price-derived field.
* The time-to-floor receipt is what the committed estimator gives from the two receipts, and the plan's table
  shows those numbers.
* The plan lists the operator's approvals in order and names no host or server path.
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REC = ROOT / "docs/research/d0-receipts"
PLAN = (ROOT / "docs/research/d1-forward-readiness-plan-v0.md").read_text(encoding="utf-8")
MANIFEST = json.loads((ROOT / "docs/research/d0-coverage-manifest-v0.json").read_text(encoding="utf-8"))
RUN2_PATH = "docs/research/d0-receipts/g3_refusals_run2.result.json"
RUN2 = json.loads((ROOT / RUN2_PATH).read_text(encoding="utf-8"))
COUNTS = json.loads((REC / "d1_forward_counts.result.json").read_text(encoding="utf-8"))
FLOOR = json.loads((REC / "d1_forward_floor.result.json").read_text(encoding="utf-8"))


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, REC / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_the_manifest_records_the_park_with_the_second_runs_rates() -> None:
    sha = hashlib.sha256((ROOT / RUN2_PATH).read_bytes()).hexdigest()
    for h in MANIFEST["hypotheses"]:
        if h["id"] not in ("D1-F1", "D1-F2"):
            assert "historical_verdict" not in h
            continue
        v = h["historical_verdict"]
        assert (v["verdict"], v["parked"], v["parked_at"]) == ("HOLD", True, "2026-12-12")
        assert v["operator_ruling"] == "Park it, go forward"
        assert v["ruling_record"] == "3pacs/GRID#1129 comment 7655274407"
        assert v["receipt"] == {"path": RUN2_PATH, "sha256": sha, "merged_in": "3pacs/GRID#1677"}
        assert v["converts_by_calendar_time"] is False
        for window in ("development", "holdout"):
            cell = RUN2["cells"][f"{h['id']}/{window}"]
            assert v["rule1_exclusion_rate"][window] == cell["rule1_exclusion_rate"] > 0.10
        assert "historical: HOLD, parked" in h["status"] and "d1-forward-readiness-plan-v0.md" in h["status"]


def test_the_plans_rate_table_is_the_receipts() -> None:
    for fam in ("D1-F1", "D1-F2"):
        dev, ho = (RUN2["cells"][f"{fam}/{w}"]["rule1_exclusion_rate"] for w in ("development", "holdout"))
        assert f"| {fam} | {dev * 100:.1f} % | {ho * 100:.1f} % |" in PLAN


def test_the_counts_receipt_came_from_the_committed_read_only_query() -> None:
    mod = _load("d1_forward_counts")
    assert COUNTS["schema"] == "d1-forward-counts/1"
    assert COUNTS["query_sha256"] == mod.QUERY_SHA256
    src = (REC / "d1_forward_counts.py").read_text(encoding="utf-8")
    assert 'SET TRANSACTION READ ONLY' in src
    assert not re.search(r"\b(INSERT|UPDATE|DELETE|CREATE|ALTER|DROP)\b", " ".join(mod.QUERIES.values()))
    assert all("earnings_events" in q for q in mod.QUERIES.values())
    assert "filing_date >= DATE '2026-01-01'" in mod.BASE  # no D1 holdout row can be counted
    assert min(t[3] for t in COUNTS["totals"]) >= "2026-01-01"


def test_the_counts_add_up_and_none_was_stored_on_its_filing_date() -> None:
    totals = {fam: n for fam, n, *_ in COUNTS["totals"]}
    for fam in ("D1-F1", "D1-F2", "other"):
        assert sum(n for w, f, n, _ in COUNTS["weekly"] if f == fam) == totals[fam]
        assert sum(c for f, _, c in COUNTS["retrieval_lag_days"] if f == fam) == totals[fam]
    assert sum(c for _, c in COUNTS["stored_hour_utc"]) == totals["D1-F1"] + totals["D1-F2"]
    assert [r for r in COUNTS["retrieval_lag_days"] if r[1] <= 0] == []
    next_day = sum(c for f, lag, c in COUNTS["retrieval_lag_days"] if f != "other" and lag == 1)
    assert (totals["D1-F1"], totals["D1-F2"], next_day) == (1735, 610, 1517)
    assert "stored 1,735 D1-F1 accessions" in PLAN and "610 D1-F2 accessions" in PLAN
    assert "1,517 were stored the next day" in PLAN and "828 were stored 2 to 82 days later" in PLAN
    assert max(lag for f, lag, _ in COUNTS["retrieval_lag_days"] if f != "other") == 82
    hours = dict(COUNTS["stored_hour_utc"])
    assert (hours[6], hours[21] + hours[23], sum(hours.values()) - hours[6] - hours[21] - hours[23]) == (1856, 459, 30)
    assert "1,856 were stored at 06:00, 459 at 21:00 or 23:00, and 30 at other hours" in PLAN


def _keys(obj: object) -> list[str]:
    if isinstance(obj, dict):
        return [*obj, *(k for v in obj.values() for k in _keys(v))]
    if isinstance(obj, list):
        return [k for v in obj for k in _keys(v)]
    return []


def test_no_receipt_holds_a_price_derived_field() -> None:
    price = re.compile(r"close|volume|return|outcome|dollar|price", re.IGNORECASE)
    for body in (COUNTS, FLOOR):
        assert [k for k in _keys(body) if price.search(k)] == []


def test_the_floor_receipt_is_the_estimators_output_and_the_plans_table() -> None:
    mod = _load("d1_forward_floor")
    assert mod.estimate(COUNTS, RUN2) == FLOOR
    assert FLOOR["weeks"] == {"first": "2026-04-13", "last": "2026-11-30", "n": 34}
    assert FLOOR["floor"] == {"top_quintile_events": 200, "distinct_event_weeks": 60}
    for fam, f in FLOOR["families"].items():
        assert f["weeks_with_no_event"] == 0
        assert f["full_read_per_year"] == round(RUN2["cells"][f"{fam}/holdout"]["READ"] / 7)
        assert f"{f['full_read_per_year']:,} events a year" in PLAN
        for c in f["cases"]:
            weeks = c["weeks_to_60_event_weeks"]
            cell = f"**{weeks}**" if c["scale"] == "full" else str(weeks)
            row = (f"| {fam} | {c['scale']} | {c['q']} | {c['weeks_to_200_avg']} / "
                   f"{c['weeks_to_200_worst_start']} | {cell} |")
            assert row in PLAN, row
    full = [c["weeks_to_60_event_weeks"] for f in FLOOR["families"].values() for c in f["cases"] if c["scale"] == "full"]
    assert (min(full), max(full)) == (62, 70) and "about 62 to 70 weeks" in PLAN
    # the event-weeks floor binds: at full scale it takes longer than 200 top-quintile events, even at the worst start
    for f in FLOOR["families"].values():
        for c in f["cases"]:
            if c["scale"] == "full":
                assert c["weeks_to_60_event_weeks"] > c["weeks_to_200_worst_start"]


def test_the_approvals_are_listed_in_order() -> None:
    section = PLAN.split("## 6. Approvals Anik must give, in order", 1)[1].split("\n## ", 1)[0]
    items = re.findall(r"^(\d+)\. ", section, flags=re.MULTILINE)
    assert items == [str(n) for n in range(1, 11)]
    assert "1. Sign contract revision 9" in section and "10. Sign contract revision 10" in section
    assert "ef5e2b81" in section and "7651609970" in section
    assert "may go ahead of G15" in section and "DDL" in section
    assert "the independent reviewer qualifies each receipt producer" in PLAN


def test_the_plans_g13_and_frozen_spec_claims_match_the_repository() -> None:
    from analysis import d0_admission as A

    g13 = (ROOT / "docs/research/d0-g13-visibility-receipts-v0.md").read_text(encoding="utf-8")
    assert "CREATE TABLE people_event_visibility_receipts" in g13 and "G13 is sequenced after G15" in g13
    assert "sequenced after G15" in next(g["status"] for g in MANIFEST["gaps"] if g["id"] == "G13")
    assert "covers `people_events` only" in PLAN and "sequence G13 after G15" in PLAN
    for fam in ("D1-F1", "D1-F2"):
        spec = A.FROZEN_SPEC["hypotheses"][fam]
        assert spec["scope"] == "holdout" and spec["judged_historical_d1"] is True
        assert "G15" in spec["blocking_gaps"]
        assert spec["required_inputs"] == ["sec.edgar.8k_acceptance", "tiingo.eod_incl_delisted",
                                           "universe.liquid_us_equity_pit"]
    assert "`scope: forward_from`" in PLAN and "`judged_historical_d1: false`" in PLAN


def test_the_plan_builds_nothing_and_reads_no_holdout() -> None:
    assert "It builds no collector, timer, schema or identity rebuild." in PLAN
    assert "It reads no D1 holdout price or outcome" in PLAN


def test_nothing_new_names_a_host_or_server_path() -> None:
    bad = re.compile(r"grid-svr|gridz4|/data/|/home/|\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b|tailnet|\.local\b")
    for rel in ("docs/research/d1-forward-readiness-plan-v0.md", "docs/research/d0-receipts/d1_forward_counts.py",
                "docs/research/d0-receipts/d1_forward_counts.result.json", "docs/research/d0-receipts/d1_forward_floor.py",
                "docs/research/d0-receipts/d1_forward_floor.result.json"):
        text = (ROOT / rel).read_text(encoding="utf-8")
        assert not bad.search(text), rel
