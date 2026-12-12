"""G3 refusal kinds and identity look-ahead (analysis/d1_universe_refusals.py; owner ruling 2026-12-11, #1129)."""

from __future__ import annotations

import gzip
import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from analysis import d1_listing_venue as V
from analysis import d1_universe as G3
from analysis import d1_universe_refusals as R

ET = G3.ET
CAL = G3.Calendar()


def perma(n: int) -> str:
    return f"US{n:012d}"


def sm(cik: int) -> dict:
    return {"t": "sm", "cik": cik, "entity_id": f"sm_{cik:010d}", "name": f"CO {cik}"}


def si(cik: int, ticker: str, start: str, end: str | None = None, primary: bool = True,
       contested: bool = False) -> dict:
    return {"t": "si", "entity_id": f"sm_{cik:010d}", "id_scheme": "ticker", "id_value": ticker,
            "valid_from": start, "valid_to": end, "is_primary": primary, "conflict_flag": contested}


def row(acc: str, ciks: list[int], day: str, status: str, perma_n: int | None = None,
        resolved: list[int] | None = None, window: str = "development", family: str = "D1-F1",
        hour: int = 17) -> dict:
    a = datetime.fromisoformat(day).replace(hour=hour, tzinfo=ET).astimezone(timezone.utc)
    i = CAL.session_before(a)
    linked = status in R.LINKED
    return {"accession": acc, "acceptance_utc": a.strftime("%Y-%m-%dT%H:%M:%SZ"), "family": family,
            "window": window, "session_before": CAL.days[i], "window_first": CAL.window(i)[0],
            "ciks": [str(c) for c in ciks], "reasons": {}, "status": status,
            "perma": perma(perma_n) if linked else None,
            "resolved_ciks": [str(c) for c in (resolved if resolved is not None else ciks)] if linked else [],
            "median_dollar_volume": 1.0 if linked else None, "member": status == "MEMBER"}


def ev(day: str, kind: str, *ex: str, reason: str = "") -> V.Evidence:
    return V.Evidence(datetime.fromisoformat(day).replace(hour=16, tzinfo=timezone.utc), kind, frozenset(ex), reason)


IDENT = [
    sm(1), si(1, "AAA", "2008-01-01"),                       # clean: AAA held throughout
    sm(2), si(2, "OLD", "2008-01-01", "2016-12-31"), si(2, "NEW", "2017-01-01"),  # renamed after the event
    sm(3), si(3, "RRR", "2008-01-01"),                       # RRR is also another company's later file
    sm(4), si(4, "ZZZ", "2008-01-01"),                       # OTC company, member by dollar volume
    sm(5), si(5, "QQQ", "2008-01-01"),                       # no venue evidence at all
    sm(6), si(6, "SHR", "2008-01-01", "2016-12-31"),         # SHR held by 6 until 2016 ...
    sm(7), si(7, "SHR", "2017-01-01"),                       # ... then by 7; the file is labelled SHR, owner 7
    sm(8), si(8, "BBB", "2008-01-01"), si(8, "BBX", "2008-01-01"),  # a second ticker with its own file: a second class at A
    sm(11), si(11, "UUU", "2008-01-01"),                     # emptied by a removal only
    sm(13), si(13, "TTT", "2008-01-01"),                     # exchange transfer, Form 25 first
    sm(14), si(14, "DDD", "2008-01-01"),                     # its ticker is also an ADR's (not included) file
    sm(15), si(15, "EEE", "2008-01-01", "2016-06-14"), si(15, "FFF", "2016-06-15"),  # new ticker from the open of 06-15
    # CCC contested by 16 and 17 through 2016 (the export made 16 primary); 16 alone before and after
    sm(16), si(16, "CCC", "2008-01-01", "2015-12-31"), si(16, "CCC", "2016-01-01", "2016-12-31", contested=True),
    si(16, "CCC", "2017-01-01"),
    sm(17), si(17, "CCC", "2015-06-01", "2016-12-31", primary=False, contested=True),
    # 18 files as GGG; its old ticker HHH (with a file of its own) was contested after it gave it up
    sm(18), si(18, "HHH", "2008-01-01", "2012-12-31"), si(18, "GGG", "2013-01-01"),
    sm(19), si(19, "HHH", "2013-06-01", "2016-12-31", contested=True), si(18, "HHH", "2016-01-01", "2016-12-31", contested=True),
    # co-registrants 20 (TONE, clean) and 21 (TTWO, contested with 22, which the export made primary)
    sm(20), si(20, "TONE", "2008-01-01"),
    sm(21), si(21, "TTWO", "2008-01-01", primary=False, contested=True),
    sm(22), si(22, "TTWO", "2010-01-01", contested=True),
]
#: perma number -> Tiingo ticker (as of the company's last traded day)
META = {1: "AAA", 2: "NEW", 3: "RRR", 30: "RRR", 4: "ZZZ", 5: "QQQ", 6: "SHR", 8: "BBB", 80: "BBX", 11: "UUU",
        13: "TTT", 14: "DDD", 140: "DDD", 15: "FFF", 16: "CCC", 18: "GGG", 190: "HHH", 20: "TONE", 210: "TTWO"}
ADR = {140}
VENUE = {
    1: [ev("2005-03-01", "REG", "NYSE")],
    2: [ev("2005-03-01", "REG", "Nasdaq")],
    3: [ev("2005-03-01", "REG", "Nasdaq")],
    4: [ev("2005-03-01", "REG", "NYSE"), ev("2010-06-01", "REM", "NYSE"),   # delisted to OTC in 2010 ...
        ev("2015-01-05", "COVER", reason=V.COVER_OTC_ONLY)],                 # ... a cover shows it on OTC only
    6: [ev("2005-03-01", "REG", "NYSE")],
    8: [ev("2005-03-01", "REG", "NYSE")],
    9: [ev("2015-06-01", "COVER", reason=V.COVER_NONE)],                     # shell: cover says None
    10: [ev("2005-03-01", "REG", "NYSE"), ev("2015-06-01", "REM", "NYSE")],  # delisted 2 weeks before its event
    11: [ev("2005-03-01", "REG", "NYSE"), ev("2010-06-01", "REM", "NYSE")],  # a regional listing removed, say
    12: [ev("2015-06-01", "COVER", reason="8-K: no class read as common")],  # a title misread as another class
    13: [ev("2005-03-01", "REG", "NYSE"), ev("2016-06-10", "REM", "NYSE"), ev("2016-06-20", "REG", "Nasdaq")],
    14: [ev("2005-03-01", "REG", "NYSE")],
    15: [ev("2005-03-01", "REG", "NYSE")],
    16: [ev("2005-03-01", "REG", "NYSE")],
    18: [ev("2005-03-01", "REG", "NYSE")],
    20: [ev("2005-03-01", "REG", "NYSE")],
    21: [ev("2005-03-01", "REG", "NYSE")],
}


def world(tmp_path: Path, rows: list[dict]) -> dict:
    tmp_path.mkdir(parents=True, exist_ok=True)
    paths = {"universe": tmp_path / "universe.jsonl", "identifiers": tmp_path / "ident.jsonl",
             "meta": tmp_path / "meta.json", "venue": tmp_path / "venue.jsonl.gz"}
    paths["universe"].write_text("".join(json.dumps(r) + "\n" for r in rows))
    paths["identifiers"].write_text("".join(json.dumps(r) + "\n" for r in IDENT))
    paths["meta"].write_text(json.dumps([{"permaTicker": perma(n), "ticker": t, "name": f"Company {n} Inc",
                                          "isActive": True, "isADR": n in ADR} for n, t in META.items()]))
    with gzip.open(paths["venue"], "wt") as fh:
        for cik, evs in sorted(VENUE.items()):
            fh.write(json.dumps({"cik": cik, "evidence": [V.evidence_to_json(e) for e in evs]}) + "\n")
    pins = tuple(hashlib.sha256(paths[k].read_bytes()).hexdigest() for k in ("universe", "identifiers", "meta", "venue"))
    return {**paths, "pins": pins}


def run(tmp_path: Path, rows: list[dict]) -> tuple[dict, dict[str, dict]]:
    w = world(tmp_path / "in", rows)
    s = R.measure(w["universe"], w["identifiers"], w["meta"], w["venue"], tmp_path / "out", pins=w["pins"])
    classes = {json.loads(ln)["accession"]: json.loads(ln) for ln in (tmp_path / "out" / "classes.jsonl").read_text().splitlines()}
    return s, classes


def one(tmp_path: Path, r: dict) -> dict:
    return run(tmp_path, [r])[1][r["accession"]]


def test_a_clean_listed_member_is_read(tmp_path):
    assert one(tmp_path, row("a1", [1], "2016-06-15", "MEMBER", 1))["class"] == "READ"


def test_a_member_with_no_venue_evidence_is_excluded_never_assumed_listed(tmp_path):
    c = one(tmp_path, row("a5", [5], "2016-06-15", "MEMBER", 5))
    assert (c["class"], c["reason"]) == ("EXCLUDED", "VENUE_UNKNOWN")


def test_an_otc_member_proven_unlisted_by_a_cover_is_outside_not_excluded(tmp_path):
    c = one(tmp_path, row("a4", [4], "2016-06-15", "MEMBER", 4))
    assert (c["class"], c["reason"]) == ("OUTSIDE_NOT_LISTED", f"NOT_LISTED_AT_A: {V.COVER_OTC_ONLY}")


def test_a_refusal_with_a_cover_saying_none_is_kind_b(tmp_path):
    c = one(tmp_path, row("a9", [9], "2016-06-15", "NO_SECURITY_MASTER"))
    assert (c["class"], c["reason"]) == ("OUTSIDE_NOT_LISTED", f"NOT_LISTED_AT_A: {V.COVER_NONE}")


def test_a_state_emptied_by_a_removal_is_not_proof(tmp_path):
    # the set may never have held a listing made before EDGAR: missing data, kind (a)
    c = one(tmp_path, row("a11", [11], "2016-06-15", "MEMBER", 11))
    assert (c["class"], c["reason"]) == ("EXCLUDED", "VENUE_NOT_LISTED")


def test_a_cover_with_no_row_read_as_common_is_not_proof(tmp_path):
    c = one(tmp_path, row("a12", [12], "2016-06-15", "NO_SECURITY_MASTER"))
    assert (c["class"], c["reason"]) == ("EXCLUDED", "NO_SECURITY_MASTER")


def test_a_transfer_whose_form_25_comes_first_is_kind_a_not_outside(tmp_path):
    c = one(tmp_path, row("a13", [13], "2016-06-15", "MEMBER", 13))
    assert (c["class"], c["reason"]) == ("EXCLUDED", "VENUE_NOT_LISTED")


def test_a_refusal_with_no_evidence_either_way_is_kind_a(tmp_path):
    for status in ("NO_PRICE_FILE_AT_A", "NO_SECURITY_MASTER", "FILE_NOT_OWNED"):
        c = one(tmp_path / status, row("x", [99], "2016-06-15", status))
        assert (c["class"], c["reason"]) == ("EXCLUDED", status)


def test_kind_b_needs_every_filer_not_listed(tmp_path):
    c = one(tmp_path, row("m", [9, 99], "2016-06-15", "NO_TICKER_AT_A"))
    assert (c["class"], c["reason"]) == ("EXCLUDED", "NO_TICKER_AT_A")


def test_a_removal_before_a_leaves_a_refusal_kind_a(tmp_path):
    c = one(tmp_path, row("a10", [10], "2015-06-15", "NO_PRICE_FILE_AT_A"))
    assert (c["class"], c["reason"]) == ("EXCLUDED", "NO_PRICE_FILE_AT_A")


def test_a_ticker_shared_with_a_company_outside_the_included_list_is_reused(tmp_path):
    c = one(tmp_path, row("a14", [14], "2016-06-15", "MEMBER", 14))
    assert (c["class"], c["checks"]) == ("EXCLUDED", ["REUSED_TICKER"])


def test_classes_jsonl_holds_development_events_only(tmp_path):
    _, classes = run(tmp_path, [row("d1", [1], "2016-06-15", "MEMBER", 1),
                                row("h1", [1], "2020-06-15", "MEMBER", 1, window="holdout")])
    assert set(classes) == {"d1"}


def test_over_ten_percent_is_exact_not_rounded():
    rows = [R.parse_row(json.dumps(row(f"r{i}", [1], "2016-06-15", "MEMBER", 1))) for i in range(10_001)]
    excl = R.Decision("EXCLUDED", "VENUE_UNKNOWN")
    read = R.Decision("READ", "MEMBER")
    at = R.summarize(rows[:10_000], [excl] * 1_000 + [read] * 9_000)["D1-F1/development"]
    assert at["rule1_over_10_percent"] is False                     # exactly 10 %: not over
    over = R.summarize(rows, [excl] * 1_001 + [read] * 9_000)["D1-F1/development"]
    assert over["rule1_over_10_percent"] is True and round(over["rule1_exclusion_rate"], 4) == 0.1001


def test_a_removal_after_the_event_never_changes_it(tmp_path):
    c = one(tmp_path, row("a10e", [10], "2015-05-20", "NO_PRICE_FILE_AT_A"))
    assert (c["class"], c["reason"]) == ("EXCLUDED", "NO_PRICE_FILE_AT_A")


def test_below_floor_is_outside_and_not_an_exclusion(tmp_path):
    assert one(tmp_path, row("b1", [1], "2016-06-15", "BELOW_FLOOR", 1))["class"] == "OUTSIDE_BELOW_FLOOR"


def test_a_file_found_under_a_later_ticker_is_identity_look_ahead(tmp_path):
    c = one(tmp_path, row("a2", [2], "2016-06-15", "MEMBER", 2))
    assert (c["class"], c["reason"]) == ("EXCLUDED", "IDENTITY_LOOK_AHEAD")
    assert c["checks"] == ["LATER_TICKER", "OWNER_NOT_AT_A"]
    assert one(tmp_path / "late", row("a2b", [2], "2018-06-15", "MEMBER", 2))["class"] == "READ"


def test_a_reused_ticker_is_identity_look_ahead_even_below_the_floor(tmp_path):
    c = one(tmp_path, row("a3", [3], "2016-06-15", "BELOW_FLOOR", 3))
    assert (c["class"], c["checks"]) == ("EXCLUDED", ["REUSED_TICKER"])


def test_an_owner_settled_only_on_a_later_last_day_is_identity_look_ahead(tmp_path):
    # G3 resolved 6's event to the SHR file; on the acceptance date 6 holds SHR, but the file's owner was decided on
    # its last traded day (when 7 held SHR). At A the owner is 6, so the check passes; the mirror case is 7 early.
    assert one(tmp_path, row("a6", [6], "2016-06-15", "MEMBER", 6))["class"] == "READ"
    c = one(tmp_path / "b", row("a7", [7], "2016-06-15", "MEMBER", 6))
    assert c["checks"][:2] == ["LATER_TICKER", "OWNER_NOT_AT_A"]


def test_another_file_under_a_ticker_held_then_with_no_owner_is_identity_look_ahead(tmp_path):
    c = one(tmp_path, row("a8", [8], "2016-06-15", "MEMBER", 8))
    assert c["checks"] == ["OTHER_FILE_UNEXPLAINED_AT_A"]


def test_a_file_whose_ticker_is_on_a_contested_row_at_a_is_excluded_as_kind_a(tmp_path):
    # Operator ruling 2026-12-12 on #1129, "Yes, exclude them": the primary holder of a contested stretch was chosen
    # with facts that can postdate the event, so the event is (a) even though 16 holds CCC and owns it at A.
    c = one(tmp_path, row("c1", [16], "2016-06-15", "MEMBER", 16))
    assert (c["class"], c["reason"], c["checks"]) == ("EXCLUDED", "IDENTITY_LOOK_AHEAD", ["CONTESTED_TICKER_ROW"])
    assert one(tmp_path / "after", row("c2", [16], "2018-06-15", "MEMBER", 16))["class"] == "READ"
    # An acceptance before the open of 2017-01-03 is judged on 2016-12-30, still on the contested row.
    early = one(tmp_path / "edge", row("c3", [16], "2017-01-03", "MEMBER", 16, hour=7))
    assert early["checks"] == ["CONTESTED_TICKER_ROW"]
    # Below the floor it is (a) too, like every identity look-ahead.
    assert one(tmp_path / "floor", row("c4", [16], "2016-06-15", "BELOW_FLOOR", 16))["class"] == "EXCLUDED"


def test_a_contest_after_the_event_still_excludes_it_because_g3_settles_owners_on_the_last_day(tmp_path):
    # First review of #1676: no contest on the session before acceptance, but G3 chose the CCC file's owner on its
    # last traded day, which can fall in the 2016 contest. The link may rest on the export's choice: (a).
    c = one(tmp_path, row("c0", [16], "2014-06-16", "MEMBER", 16))
    assert c["checks"] == ["CONTESTED_TICKER_ROW"]


def test_a_contest_on_another_ticker_with_a_file_excludes_the_event(tmp_path):
    # 18's event links to its GGG file; its old ticker HHH carries another file whose owner G3 settled on that
    # file's last day, inside a contest. That settles whether the rival file conflicts: (a).
    c = one(tmp_path, row("g1", [18], "2015-06-15", "MEMBER", 18))
    assert "CONTESTED_TICKER_ROW" in c["checks"]
    # Once every contest touching its tickers has ended before the session, the check passes.
    assert "CONTESTED_TICKER_ROW" not in one(tmp_path / "late", row("g2", [18], "2018-06-15", "MEMBER", 18))["checks"]


def test_a_contest_on_an_unresolved_co_registrant_excludes_the_event(tmp_path):
    # Second review of #1676: 20 and 21 file together. G3 left 21 unresolved (FILE_NOT_OWNED, since the export made 22
    # primary for TTWO) and linked the event to 20's file. Had the export chosen 21, the event would have been
    # AMBIGUOUS_CO_REGISTRANTS. Its class rests on the contested choice: (a).
    c = one(tmp_path, row("k1", [20, 21], "2016-06-15", "MEMBER", 20, resolved=[20]))
    assert c["checks"] == ["CONTESTED_TICKER_ROW"]
    assert one(tmp_path / "alone", row("k2", [20], "2016-06-15", "MEMBER", 20))["class"] == "READ"
    # A co-registrant with no security_master entity is skipped (G3 stops it before any owner call).
    assert one(tmp_path / "noent", row("k3", [20, 99], "2016-06-15", "MEMBER", 20, resolved=[20]))["class"] == "READ"
    # A resolved CIK with no entity is still an input error.
    with pytest.raises(R.RefusalMeasureError, match="resolved CIK 99 has no security_master entity"):
        one(tmp_path / "noent2", row("k4", [20, 99], "2016-06-15", "MEMBER", 20, resolved=[20, 99]))


def test_an_export_without_a_conflict_flag_is_refused(tmp_path):
    w = world(tmp_path / "in", [row("a1", [1], "2016-06-15", "MEMBER", 1)])
    lines = [json.loads(ln) for ln in w["identifiers"].read_text().splitlines()]
    for r in lines:
        r.pop("conflict_flag", None)
    w["identifiers"].write_text("".join(json.dumps(r) + "\n" for r in lines))
    pins = (w["pins"][0], hashlib.sha256(w["identifiers"].read_bytes()).hexdigest(), *w["pins"][2:])
    with pytest.raises(R.RefusalMeasureError, match="conflict_flag"):
        R.measure(w["universe"], w["identifiers"], w["meta"], w["venue"], tmp_path / "out", pins=pins)


def test_summary_rates_count_only_kind_a_over_read_plus_a(tmp_path):
    rows = [row("r1", [1], "2016-06-15", "MEMBER", 1), row("r2", [1], "2016-07-15", "MEMBER", 1),
            row("r3", [1], "2016-08-15", "MEMBER", 1), row("x1", [5], "2016-06-15", "MEMBER", 5),
            row("o1", [4], "2016-06-15", "MEMBER", 4), row("o2", [9], "2016-06-15", "NO_SECURITY_MASTER"),
            row("f1", [1], "2016-06-15", "BELOW_FLOOR", 1),
            row("h1", [1], "2020-06-15", "MEMBER", 1, window="holdout")]
    s, _ = run(tmp_path, rows)
    c = s["cells"]["D1-F1/development"]
    assert (c["READ"], c["EXCLUDED"], c["OUTSIDE_NOT_LISTED"], c["OUTSIDE_BELOW_FLOOR"], c["eligible"]) == (3, 1, 2, 1, 4)
    assert c["rule1_exclusion_rate"] == 0.25 and c["rule1_over_10_percent"] is True
    assert s["cells"]["D1-F1/holdout"]["rule1_exclusion_rate"] == 0.0
    assert all(i["accession"] != "h1" for pool in s["audit_development_only"]["samples"].values() for i in pool)


def test_no_dollar_volume_reaches_the_outputs(tmp_path):
    r = row("a1", [1], "2016-06-15", "MEMBER", 1)
    r["median_dollar_volume"] = 987654321.5
    run(tmp_path, [r])
    for p in (tmp_path / "out").iterdir():
        assert "987654321" not in p.read_text()
        assert "median_dollar_volume" not in p.read_text()


def test_inputs_are_checked_against_their_pins_and_the_output_is_written_once(tmp_path):
    w = world(tmp_path / "in", [row("a1", [1], "2016-06-15", "MEMBER", 1)])
    bad = (w["pins"][0], w["pins"][1], w["pins"][2], "0" * 64)
    with pytest.raises(R.RefusalMeasureError, match="venue evidence"):
        R.measure(w["universe"], w["identifiers"], w["meta"], w["venue"], tmp_path / "o", pins=bad)
    R.measure(w["universe"], w["identifiers"], w["meta"], w["venue"], tmp_path / "o2", pins=w["pins"])
    with pytest.raises(R.RefusalMeasureError, match="written once"):
        R.measure(w["universe"], w["identifiers"], w["meta"], w["venue"], tmp_path / "o2", pins=w["pins"])


def test_a_row_with_an_unknown_status_or_a_misplaced_perma_is_refused():
    r = row("a1", [1], "2016-06-15", "MEMBER", 1)
    with pytest.raises(R.RefusalMeasureError):
        R.parse_row(json.dumps({**r, "status": "LISTED"}))
    with pytest.raises(R.RefusalMeasureError):
        R.parse_row(json.dumps({**r, "perma": None}))


def test_the_request_start_is_the_session_before_the_g3_window():
    r = R.parse_row(json.dumps(row("a1", [1], "2016-06-15", "MEMBER", 1)))
    w = R.request_start(r, CAL)
    i = CAL.days.index(r.window_first)
    assert w.date().isoformat() == CAL.days[i - 1] and w.tzinfo is ET and w.hour == 0
    assert w < r.acceptance - timedelta(days=80)


def test_the_pins_are_the_sealed_g3_inputs():
    summary = json.loads((Path(__file__).resolve().parents[1] / "docs/research/d0-receipts/g3_universe_summary.result.json").read_text())
    assert R.G3_UNIVERSE_SHA256 == summary["universe_jsonl_sha256"]
    assert R.IDENTIFIERS_SHA256 == summary["inputs"]["identifiers_sha256"]
    assert R.META_SHA256 == summary["inputs"]["meta_sha256"]


def test_the_venue_pin_is_the_receipted_venue_evidence():
    receipt = json.loads((Path(__file__).resolve().parents[1] / "docs/research/d0-receipts/g15_venue.result.json").read_text())
    assert R.VENUE_EVIDENCE_SHA256 == receipt["venue_evidence"]["sha256"]


def test_a_member_with_no_resolved_cik_is_venue_unknown(tmp_path):
    c = one(tmp_path, row("a0", [1], "2016-06-15", "MEMBER", 1, resolved=[]))
    assert (c["class"], c["reason"]) == ("EXCLUDED", "VENUE_UNKNOWN")


def test_a_ticker_taking_effect_at_the_open_after_an_early_morning_acceptance_is_a_later_fact(tmp_path):
    early = one(tmp_path / "e", row("a15", [15], "2016-06-15", "MEMBER", 15, hour=8))
    assert (early["class"], early["reason"], early["checks"]) == ("EXCLUDED", "IDENTITY_LOOK_AHEAD",
                                                                  ["LATER_TICKER", "OWNER_NOT_AT_A"])
    assert one(tmp_path / "l", row("a16", [15], "2016-06-16", "MEMBER", 15, hour=8))["class"] == "READ"
