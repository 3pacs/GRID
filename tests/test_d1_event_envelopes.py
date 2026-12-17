"""8-K evidence envelopes from the forward EDGAR store (GRID #1130, first slice). Pure: each replay result is
built by hand as ``ingestion.d1_forward.reader.Read``; the real store and replay are in
``tests/test_d1_forward_event_envelope_pg.py``."""

from __future__ import annotations

import io
import json
import re
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

from analysis import d1_event_envelopes as DE
from analysis import d1_selection as S
from analysis import d1_visibility as V
from analysis import evidence_envelope as E
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import qualified_versions as QV
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import universe_run as UR

ROOT = Path(__file__).resolve().parents[1]
A = datetime(2026, 12, 16, 21, 5, 0, tzinfo=UTC)  # 16:05 ET, after the close
C = datetime(2026, 12, 17, 1, 0, tzinfo=UTC)  # 20:00 ET, the deadline D


def row(acc: str = "0000999001-26-000001", *, form: str = "8-K", items=("2.02", "9.01"), row_id: int = 1,
        ciks=("0000999001",), stored: datetime | None = None, retrieved: datetime | None = None,
        sic: dict | None = None, producer: str = EC.PRODUCER_VERSION) -> dict:
    retrieved = retrieved or A + timedelta(minutes=3)
    r = {"row_id": row_id, "accession": acc, "form": form, "filer_ciks": list(ciks), "acceptance_utc": A,
         "items": None if items is None else list(items), "cover_12b": None,
         "filer_sic": sic if sic is not None else {c: "3571" for c in ciks},
         "source_url": f"https://www.sec.gov/Archives/edgar/data/999001/{acc.replace('-', '')}/{acc}-index-headers.html",
         "body_sha256": "a" * 64, "retrieved_at": retrieved, "stored_at": stored or retrieved + timedelta(seconds=1),
         "producer_version": producer, "run_id": "col-1"}
    r["row_sha256"] = V.row_sha256("d1_edgar_filings", r)
    return r


def read(rows: list[dict], status: str = V.VISIBLE, key: str | None = None) -> RD.Read:
    key = key or rows[0]["accession"]
    vis = tuple(rows) if status == V.VISIBLE else ()
    return RD.Read(key, status, vis, tuple(rows))


def test_an_f1_8k_binds_ids_type_source_and_clocks_with_named_bases() -> None:
    r = row(ciks=("0000999002", "0000999001"))
    h = DE.history_from_read(read([r]), C)
    assert (h.event_id, h.status, h.exclusion, h.revised) == ("sec-8k:0000999001-26-000001", V.VISIBLE, None, False)
    c = h.current.content
    assert c["event_type"] == {"kind": "SEC_8K", "form": "8-K", "items": ["2.02", "9.01"], "d1_family": "D1-F1"}
    assert c["issuer_ids"] == {"ids": ["cik:0000999001", "cik:0000999002"], "basis": DE.BASIS["issuer"]}
    assert c["security_ids"] == {"ids": [], "basis": "NOT_IN_SOURCE_ROW"}
    assert c["counterparty_ids"] == {"ids": [], "basis": "NOT_EXTRACTED"}
    assert c["source"]["content_sha256"] == r["row_sha256"] == V.row_sha256("d1_edgar_filings", r)
    assert c["source"]["claim_span"] == DE.CLAIM_SPAN and c["source"]["body_sha256"] == "a" * 64
    assert c["clocks"]["event_time"] == {"value": None, "basis": "NOT_CAPTURED"}
    assert c["clocks"]["first_public"] == {"value": A, "basis": "EDGAR_ACCEPTANCE"}
    assert c["clocks"]["retrieved"]["value"] == A + timedelta(minutes=3)
    assert c["relation"] == {"kind": E.ORIGINAL, "of": None, "basis": "FORM_8K"}
    assert c["provenance"]["producer_version"] == EC.PRODUCER_VERSION and c["provenance"]["rules"] == DE.RULES_VERSION


@pytest.mark.parametrize("items,family", [(("1.01",), "D1-F2"), (("2.01", "1.02"), "D1-F2"),
                                          (("2.02", "1.01"), "D1-F1"), (("5.02",), "OTHER"), (None, "OTHER")])
def test_the_family_is_the_ranking_rule_s(items, family) -> None:
    assert DE.history_from_read(read([row(items=items)]), C).current.content["event_type"]["d1_family"] == family


def test_an_amended_filing_is_its_own_event_and_never_overwrites_the_original() -> None:
    orig = DE.history_from_read(read([row()]), C)
    amend = DE.history_from_read(read([row("0000999001-26-000007", form="8-K/A", row_id=2)]), C)
    assert orig.event_id != amend.event_id
    assert orig.current.content["relation"]["kind"] == E.ORIGINAL
    assert amend.current.content["relation"] == {"kind": E.AMENDMENT, "of": None, "basis": "UNLINKED"}


def test_a_revised_filing_keeps_both_versions_in_stored_order_and_reads_as_revised() -> None:
    first = row(row_id=10)
    second = row(row_id=11, sic={"0000999001": "7372"}, stored=first["stored_at"] + timedelta(minutes=15),
                 retrieved=first["retrieved_at"] + timedelta(minutes=15))
    h = DE.history_from_read(read([second, first]), C)  # replay order is not stored order
    assert h.exclusion == S.EXCLUDED_REVISED_INPUT and h.revised
    assert [v.content["provenance"]["row_id"] for v in h.versions] == [10, 11]
    assert h.versions[1].supersedes == h.versions[0].version_id
    assert h.versions[0].content["attributes"]["filer_sic"] == {"0000999001": "3571"}  # the first is kept
    one = DE.history_from_read(read([first]), C)
    assert E.is_prefix(one, h)


@pytest.mark.parametrize("status,exclusion", [(V.NOT_VISIBLE, S.EXCLUDED_LATE_INPUT),
                                              (V.UNPROVEN, S.EXCLUDED_UNKNOWN_AVAILABILITY),
                                              (V.AMBIGUOUS, S.EXCLUDED_UNKNOWN_AVAILABILITY),
                                              (V.INCONSISTENT, S.EXCLUDED_UNKNOWN_AVAILABILITY)])
def test_a_filing_not_proven_visible_has_no_version_and_shows_no_content(status, exclusion) -> None:
    h = DE.history_from_read(read([row()], status), C)
    assert (h.versions, h.status, h.exclusion) == ((), status, exclusion)
    assert "2.02" not in json.dumps(h.record())


def test_visible_rows_with_an_exclusion_other_than_revised_fail_closed() -> None:
    # review note 4: the reader never returns rows with such an exclusion; if it ever did, nothing is shown
    h = DE.history_from_read(RD.Read("0000999001-26-000001", V.UNPROVEN, (row(),), (row(),)), C)
    assert (h.status, h.versions, h.exclusion) == (E.ENVELOPE_INVALID, (), S.EXCLUDED_UNKNOWN_AVAILABILITY)
    assert "exclusion EXCLUDED_UNKNOWN_AVAILABILITY" in h.reason


def test_a_missing_key_reads_missing() -> None:
    h = DE.history_from_read(RD.Read("0000999001-26-000009", RD.MISSING), C)
    assert (h.versions, h.exclusion) == ((), RD.MISSING)


def test_late_news_keeps_its_own_clocks() -> None:
    # retrieved two days after acceptance (a reconcile pick-up): the envelope keeps both clocks as they are
    late = row(retrieved=A + timedelta(days=2))
    h = DE.history_from_read(read([late]), A + timedelta(days=3))
    clocks = h.current.content["clocks"]
    assert clocks["retrieved"]["value"] - clocks["first_public"]["value"] == timedelta(days=2)


def test_visible_rows_with_clocks_out_of_order_fail_closed_for_that_event_only() -> None:
    bad = row(retrieved=A - timedelta(minutes=1))  # retrieved before acceptance
    h = DE.history_from_read(read([bad]), C)
    assert (h.status, h.versions, h.exclusion) == (E.ENVELOPE_INVALID, (), S.EXCLUDED_UNKNOWN_AVAILABILITY)
    assert "retrieved before first public" in h.reason


def test_a_row_stored_after_the_cutoff_never_becomes_a_version() -> None:
    # the replay never shows such a row as visible; if it did, the cutoff guard refuses it
    h = DE.history_from_read(read([row(stored=C + timedelta(seconds=1))]), C)
    assert h.status == E.ENVELOPE_INVALID and "after the cutoff" in h.reason


def test_a_venue_form_is_not_an_event() -> None:
    with pytest.raises(E.EnvelopeError, match="not an 8-K event form"):
        DE.content_of(row(form="25-NSE", items=None))


def test_the_event_forms_are_the_collector_s() -> None:
    assert tuple(DE.EVENT_FORMS) == tuple(EC.EVENT_FORMS)


def test_the_summary_counts_only() -> None:
    hs = [DE.history_from_read(read([row()]), C),
          DE.history_from_read(read([row("0000999001-26-000002", items=("1.01",))], V.UNPROVEN), C)]
    s = DE.summary(hs)
    assert s == {"events": 2, "versions": 1, "revised": 0, "by_status": {V.UNPROVEN: 1, V.VISIBLE: 1},
                 "by_exclusion": {S.EXCLUDED_UNKNOWN_AVAILABILITY: 1, "none": 1},
                 "by_family": {"D1-F1": 1, "UNREAD": 1}, "by_listing": {"none": 2}, "security_links": {"none": 2}}


def test_sql_is_constant_text_with_bound_parameters() -> None:
    src = (ROOT / "analysis/d1_event_envelopes.py").read_text(encoding="utf-8")
    assert not re.search(r"text\(f[\"']", src) and ".format(" not in src
    for p in (":forms", ":lo", ":hi", ":at"):
        assert p in str(DE._ACCESSIONS)
    assert "stored_at <= :at" in str(DE._ACCESSIONS)


def test_the_adapter_changes_no_qualified_file_and_reads_through_the_qualified_reader() -> None:
    rec = QV.load()
    assert QV.mismatches(rec) == []
    named = {p for e in rec["entries"] for p in QV.files_of(e)}
    assert not {"analysis/d1_event_envelopes.py", "analysis/evidence_envelope.py"} & named
    src = (ROOT / "analysis/d1_event_envelopes.py").read_text(encoding="utf-8")
    assert "RD.read_filings(" in src
    # receipts are read only to say how a key was listed (review note 1), never for content or visibility
    assert src.count("FROM ONLY d1_visibility_receipts") == 1
    assert str(DE._RECEIPTED_BY).startswith("SELECT DISTINCT key FROM ONLY d1_visibility_receipts")


def test_the_command_writes_a_run_line_then_one_line_per_event(monkeypatch) -> None:
    got: dict = {}

    def fake(engine, lo, hi, at, accepted, links=None):
        got.update(lo=lo, hi=hi, at=at, accepted=accepted, links=links)
        return [DE.history_from_read(read([row()]), at)]

    monkeypatch.setattr(DE, "read_histories", fake)
    def no_run_dir(settings=None):
        raise ST.D1StoreError("GRID_D1_RUN_DIR is not set")

    monkeypatch.setattr(ST, "run_dir", no_run_dir)
    out = io.StringIO()
    assert DE.main(["--from", "2026-12-16", "--to", "2026-12-17", "--at", "2026-12-17T01:00:00+00:00"],
                   engine=object(), accepted=["d1-edgar-collector-v1"], out=out) == 0
    lines = [json.loads(x) for x in out.getvalue().splitlines()]
    assert lines[0]["kind"] == "run" and lines[0]["summary"]["events"] == 1
    assert lines[0]["acceptance_from"] == "2026-12-16T05:00:00+00:00"  # New York midnight
    assert set(lines[0]["code"]["files_sha256"]) == set(DE.CODE)
    assert lines[1]["kind"] == "event" and lines[1]["versions"][0]["seq"] == 1
    assert got["at"] == C and got["accepted"] == ["d1-edgar-collector-v1"]
    assert (lines[0]["links_read"], lines[0]["link_problems"]) == (False, ["NO_RUN_DIR"])
    with pytest.raises(SystemExit):
        DE.main(["--from", "2026-12-16", "--to", "2026-12-16"], engine=object(), accepted=[], out=io.StringIO())
    with pytest.raises(SystemExit):
        DE.main(["--from", "2026-12-16", "--to", "2026-12-17", "--at", "2026-12-17T01:00:00"], engine=object(),
                accepted=[], out=io.StringIO())


def test_read_histories_refuses_naive_bounds() -> None:
    with pytest.raises(E.EnvelopeError, match="aware"):
        DE.read_histories(object(), datetime(2026, 12, 16), C, C, [])


# ------------------------------------------------------------------------------------------------ security links

ACC1, ACC2 = "0000999001-26-000001", "0000999002-26-000002"
SESSION = "2026-12-16"
ENDED = datetime(2026, 12, 17, 1, 1, 30, tzinfo=UTC)  # decide ends after 20:01 ET


def decision(acc: str, perma: str | None, **over) -> dict:
    d = {"accession": acc, "family": "D1-F1", "class": "READ" if perma else "EXCLUDED",
         "status": "READ" if perma else S.EXCLUDED_INPUT, "exclusion_kind": None if perma else "a",
         "reason": "MEMBER_LISTED" if perma else "NO_SECURITY", "perma": perma,
         "linked_ciks": ["0000999001"] if perma else [], "sector": "XLK" if perma else None,
         "median_dollar_volume": 2.5e7 if perma else None, "day0": SESSION}
    d.update(over)
    return d


def decide_run(root: Path, run_id: str, decisions: list[dict], *, ended: datetime = ENDED, status: str = "OK",
               version: str = UR.PRODUCER_VERSION, session: str = SESSION, lines_from: datetime | None = None) -> None:
    t = [lines_from or ended - timedelta(seconds=30)]

    def clock() -> datetime:
        t[0] += timedelta(milliseconds=1)
        return t[0]

    with ST.RunLog(root, UR.PRODUCER, version, run_id, clock=clock) as log:
        log.write("run_start", mode="decide", session=session, cutoff="2026-12-17T01:00:00.000000Z")
        for d in decisions:
            log.write("decision", **d)
        log.write("run_end", mode="decide", started_db=ST._iso(ended - timedelta(seconds=30)),
                  ended_db=ST._iso(ended), status=status, session=session, before_deadline=False)


def test_the_universe_run_producer_name_is_the_run_record_directory() -> None:
    assert DE.UNIVERSE_RUN == UR.PRODUCER


def test_a_decided_event_gets_a_security_link_known_at_its_run_end(tmp_path: Path) -> None:
    decide_run(tmp_path, "r1", [decision(ACC1, "US000000000001"), decision(ACC2, None)])
    links, problems = DE.decision_links(tmp_path, ENDED + timedelta(minutes=1), [UR.PRODUCER_VERSION])
    assert problems == [] and set(links) == {ACC1, ACC2}
    (x,) = links[ACC1]
    assert (x.kind, x.subject, x.ids) == (E.SECURITY, DE.event_id(ACC1), ("tiingo-perma:US000000000001",))
    assert x.body["basis"] == "IDENTITY_RUN_AT_D" and x.body["issuer_ids"] == ["cik:0000999001"]
    assert x.known_at == ENDED and x.body["effective"]["value"].isoformat() == SESSION
    assert x.body["decision"]["class"] == "READ" and "median_dollar_volume" not in x.body["decision"]
    lines = ST.read_records(tmp_path, UR.PRODUCER)
    line = next(r for r in lines if r["kind"] == "decision" and r["accession"] == ACC1)
    end = next(r for r in lines if r["kind"] == "run_end")
    assert x.body["source"]["line_sha256"] == line["sha256"] and x.body["source"]["run_end_sha256"] == end["sha256"]
    (y,) = links[ACC2]
    assert y.ids == () and y.body["basis"] == "NOT_LINKED_AT_D" and y.body["decision"]["reason"] == "NO_SECURITY"


def test_no_link_before_the_decision_log_ended(tmp_path: Path) -> None:
    decide_run(tmp_path, "r1", [decision(ACC1, "US000000000001")])
    assert DE.decision_links(tmp_path, ENDED - timedelta(microseconds=1), [UR.PRODUCER_VERSION]) == ({}, [])
    assert set(DE.decision_links(tmp_path, ENDED, [UR.PRODUCER_VERSION])[0]) == {ACC1}


def test_only_the_session_s_decision_log_counts(tmp_path: Path) -> None:
    decide_run(tmp_path, "failed", [decision(ACC1, "US000000000009")], status="FAILED",
               ended=ENDED - timedelta(minutes=5))
    decide_run(tmp_path, "first", [decision(ACC1, "US000000000001")])
    decide_run(tmp_path, "rerun", [decision(ACC1, "US000000000002")], ended=ENDED + timedelta(minutes=5))
    far = ENDED + timedelta(days=1)
    assert UR.decision_log(tmp_path, date.fromisoformat(SESSION)) == "first"  # the producer's own rule agrees
    links, _ = DE.decision_links(tmp_path, far, [UR.PRODUCER_VERSION])
    assert [x.ids for x in links[ACC1]] == [("tiingo-perma:US000000000001",)]
    assert links[ACC1][0].body["source"]["run_id"] == "first"


def test_a_decision_run_of_an_unaccepted_version_gives_no_link(tmp_path: Path) -> None:
    decide_run(tmp_path, "r1", [decision(ACC1, "US000000000001")], version="d1-universe-run-UNQUALIFIED")
    assert DE.decision_links(tmp_path, ENDED + timedelta(days=1), [UR.PRODUCER_VERSION]) == ({}, [])


def test_a_broken_run_record_withholds_every_link(tmp_path: Path) -> None:
    decide_run(tmp_path, "r1", [decision(ACC1, "US000000000001")])
    path = next((tmp_path / UR.PRODUCER).glob("runs-*.jsonl"))
    path.write_text(path.read_text(encoding="ascii").replace("US000000000001", "US000000000666"), encoding="ascii")
    links, problems = DE.decision_links(tmp_path, ENDED + timedelta(days=1), [UR.PRODUCER_VERSION])
    assert links == {} and len(problems) == 1 and "sha256" in problems[0]


def test_links_ride_beside_the_versions_and_are_checked_against_the_cutoff(tmp_path: Path) -> None:
    decide_run(tmp_path, "r1", [decision(ACC1, "US000000000001")])
    links, _ = DE.decision_links(tmp_path, ENDED, [UR.PRODUCER_VERSION])
    plain = DE.history_from_read(read([row(ACC1)]), ENDED)
    linked = DE.history_from_read(read([row(ACC1)]), ENDED, links=links[ACC1], listing=DE.LISTED_RECEIPT)
    assert [v.version_id for v in linked.versions] == [v.version_id for v in plain.versions]  # never in a version
    assert linked.links == links[ACC1] and linked.listing == DE.LISTED_RECEIPT
    assert DE.summary([linked])["security_links"] == {"IDENTITY_RUN_AT_D": 1}
    early = DE.history_from_read(read([row(ACC1)]), ENDED - timedelta(seconds=1), links=links[ACC1])
    assert early.status == E.ENVELOPE_INVALID and "after the cutoff" in early.reason and early.links == ()
    other = DE.history_from_read(read([row(ACC2)]), ENDED, links=links[ACC1])
    assert other.status == E.ENVELOPE_INVALID and "is not" in other.reason


def test_the_command_reads_links_from_the_run_dir(monkeypatch, tmp_path: Path) -> None:
    decide_run(tmp_path, "r1", [decision(ACC1, "US000000000001")])
    got: dict = {}

    def fake(engine, lo, hi, at, accepted, links=None):
        got["links"] = links
        return [DE.history_from_read(read([row(ACC1)]), at, links=(links or {}).get(ACC1, ()))]

    monkeypatch.setattr(DE, "read_histories", fake)
    out = io.StringIO()
    DE.main(["--from", "2026-12-16", "--to", "2026-12-17", "--at", "2026-12-17T02:00:00+00:00", "--run-dir",
             str(tmp_path)], engine=object(), accepted=[UR.PRODUCER_VERSION], out=out)
    run, ev = (json.loads(x) for x in out.getvalue().splitlines())
    assert (run["links_read"], run["link_problems"]) == (True, [])
    assert run["summary"]["security_links"] == {"IDENTITY_RUN_AT_D": 1}
    assert ev["links"][0]["body"]["ids"] == ["tiingo-perma:US000000000001"] and set(got["links"]) == {ACC1}


# ------------------------------------------------------------------------------------------------ #1744 review notes


def test_an_unaccepted_first_log_is_not_replaced_by_an_accepted_rerun(tmp_path: Path) -> None:
    # note 1: the session's decision log is its first OK decide run, whatever its version; if that version is not
    # accepted the session has no log. A later accepted rerun is still a rerun, never the log.
    decide_run(tmp_path, "first", [decision(ACC1, "US000000000001")], version="d1-universe-run-UNQUALIFIED")
    decide_run(tmp_path, "rerun", [decision(ACC1, "US000000000002")], ended=ENDED + timedelta(minutes=5))
    assert UR.decision_log(tmp_path, date.fromisoformat(SESSION)) == "first"
    assert DE.decision_links(tmp_path, ENDED + timedelta(days=1), [UR.PRODUCER_VERSION]) == ({}, [])
    lines = ST.read_records(tmp_path, UR.PRODUCER)
    assert DE.decision_logs_as_of(lines, ENDED + timedelta(days=1), [UR.PRODUCER_VERSION]) == {}


def test_a_run_end_line_written_after_the_cutoff_is_not_known_even_if_its_db_clock_is_earlier(tmp_path: Path) -> None:
    # note 2: both of the run end's clocks must be at or before C
    decide_run(tmp_path, "r1", [decision(ACC1, "US000000000001")], lines_from=ENDED + timedelta(seconds=10))
    c = ENDED + timedelta(seconds=1)  # ended_db <= c < every line's at
    lines = ST.read_records(tmp_path, UR.PRODUCER)
    end = next(r for r in lines if r["kind"] == "run_end")
    assert DE._t(end["ended_db"]) <= c < DE._t(end["at"])
    assert DE.decision_logs_as_of(lines, c, [UR.PRODUCER_VERSION]) == {}  # the rule itself, on every line
    assert DE.decision_links(tmp_path, c, [UR.PRODUCER_VERSION]) == ({}, [])
    assert set(DE.decision_links(tmp_path, DE._t(end["at"]), [UR.PRODUCER_VERSION])[0]) == {ACC1}


def _tamper(path: Path, seq: int) -> None:
    out = []
    for line in path.read_text(encoding="ascii").splitlines():
        body = json.loads(line)
        if body["seq"] == seq:
            body["reason"] = "TAMPERED"
        out.append(json.dumps(body, sort_keys=True, separators=(",", ":")))
    path.write_text("\n".join(out) + "\n", encoding="ascii")


def test_a_break_written_after_the_cutoff_does_not_change_an_earlier_read(tmp_path: Path) -> None:
    # note 4: each file is read and checked only up to its first line after C
    decide_run(tmp_path, "r1", [decision(ACC1, "US000000000001")])
    decide_run(tmp_path, "later", [decision(ACC2, "US000000000002")], session="2026-12-17",
               ended=ENDED + timedelta(hours=2))  # 22:01 New York: the same file, two hours on
    (path,) = (tmp_path / UR.PRODUCER).glob("runs-*.jsonl")
    c = ENDED + timedelta(minutes=1)
    before = DE.decision_links(tmp_path, c, [UR.PRODUCER_VERSION])
    last = max(json.loads(x)["seq"] for x in path.read_text(encoding="ascii").splitlines())
    _tamper(path, last)  # a line written after c
    assert ST.verify_chain(path) != []  # the whole file no longer verifies
    assert DE.decision_links(tmp_path, c, [UR.PRODUCER_VERSION]) == before and set(before[0]) == {ACC1}
    links, problems = DE.decision_links(tmp_path, ENDED + timedelta(days=2), [UR.PRODUCER_VERSION])
    assert links == {} and "sha256" in problems[0]  # a read after the break still fails closed
    _tamper(path, 2)  # a line written before c
    links, problems = DE.decision_links(tmp_path, c, [UR.PRODUCER_VERSION])
    assert links == {} and problems == [f"{path.name}: line 2: sha256 does not hash the line"]


def test_the_cut_comes_before_the_hash_check_at_the_first_line_after_the_cutoff(tmp_path: Path) -> None:
    # note 2 on #1745: tamper the first line after c (the later run's run_start); the read at c never checks it
    decide_run(tmp_path, "r1", [decision(ACC1, "US000000000001")])
    decide_run(tmp_path, "later", [decision(ACC2, "US000000000002")], session="2026-12-17",
               ended=ENDED + timedelta(hours=2))
    (path,) = (tmp_path / UR.PRODUCER).glob("runs-*.jsonl")
    c = ENDED + timedelta(minutes=1)
    lines = [json.loads(x) for x in path.read_text(encoding="ascii").splitlines()]
    first_after = next(r for r in lines if DE._t(r["at"]) > c)
    assert first_after["kind"] == "run_start" and first_after["run_id"] == "later"
    _tamper(path, first_after["seq"])
    links, problems = DE.decision_links(tmp_path, c, [UR.PRODUCER_VERSION])
    assert problems == [] and set(links) == {ACC1}
    ok, fault = DE._chain_prefix(path, c)
    assert fault is None and ok[-1]["seq"] == first_after["seq"] - 1


def _rechain(lines: list[str], change) -> list[str]:
    """The lines with ``change`` applied to each body, then every ``prev_sha256`` and ``sha256`` recomputed, so
    the chain's hashes are right whatever ``change`` did."""
    out, prev = [], ST.GENESIS
    for line in lines:
        body = json.loads(line)
        body.pop("sha256")
        change(body)
        body["prev_sha256"] = prev
        body["sha256"] = prev = ST._line_sha(body)
        out.append(json.dumps(body, sort_keys=True, separators=(",", ":")))
    return out


def _bad_seq(body: dict) -> None:
    if body["seq"] == 2:
        body["seq"] = 7


@pytest.mark.parametrize("damage,needle", [
    (lambda ls: _rechain(ls, _bad_seq), "seq 7 after 1"),  # note 1 on #1745: hashes right, seq wrong
    (lambda ls: ls[:1] + [""] + ls[1:], "blank"),
    (lambda ls: ls[:1] + ["{not json"] + ls[1:], "not a run-record line"),
    (lambda ls: ls[:1] + ls[2:], "prev_sha256"),
    (lambda ls: [ls[0], ls[0]] + ls[1:], "prev_sha256"),
])
def test_the_prefix_check_finds_the_faults_the_store_s_check_finds(tmp_path: Path, damage, needle) -> None:
    decide_run(tmp_path, "r1", [decision(ACC1, "US000000000001"), decision(ACC2, None)])
    path = next((tmp_path / UR.PRODUCER).glob("runs-*.jsonl"))
    ok, fault = DE._chain_prefix(path, ENDED + timedelta(days=1))
    assert fault is None and len(ok) == len(path.read_text(encoding="ascii").splitlines())
    path.write_text("\n".join(damage(path.read_text(encoding="ascii").splitlines())) + "\n", encoding="ascii")
    try:
        assert ST.verify_chain(path) != []  # the store's whole-file check finds it too
    except json.JSONDecodeError:
        pass  # ... or raises on a line that is not JSON; the prefix check reports it instead
    _, fault = DE._chain_prefix(path, ENDED + timedelta(days=1))
    assert fault is not None and needle in fault


def test_a_link_decision_carries_states_at_d_and_no_price_numbers(tmp_path: Path) -> None:
    # note 3: BELOW_FLOOR / ZERO_DAY0_MOVE are inputs at D; their numbers are not carried
    decide_run(tmp_path, "r1", [decision(ACC1, "US000000000001", **{"class": "OUTSIDE_BELOW_FLOOR",
                                                                  "status": "OUTSIDE_BELOW_FLOOR",
                                                                  "reason": "BELOW_FLOOR"}),
                                decision(ACC2, "US000000000002", **{"class": "NOT_ELIGIBLE", "status": "NOT_ELIGIBLE",
                                                                  "reason": "ZERO_DAY0_MOVE"},
                                         price_states={"US000000000002": "late"})])
    links, _ = DE.decision_links(tmp_path, ENDED, [UR.PRODUCER_VERSION])
    assert links[ACC1][0].body["decision"]["reason"] == "BELOW_FLOOR"
    assert links[ACC2][0].body["decision"]["reason"] == "ZERO_DAY0_MOVE"
    for x in (links[ACC1][0], links[ACC2][0]):
        assert set(x.body["decision"]) == {"family", "class", "status", "exclusion_kind", "reason", "sector", "day0"}
    assert "OUTCOME" not in json.dumps([x.record() for v in links.values() for x in v]).upper()
    doc = DE.__doc__
    assert "never outcomes" in doc and "BELOW_FLOOR" in doc and "ZERO_DAY0_MOVE" in doc
