"""8-K evidence envelopes from the forward EDGAR store (GRID #1130, first slice). Pure: each replay result is
built by hand as ``ingestion.d1_forward.reader.Read``; the real store and replay are in
``tests/test_d1_forward_event_envelope_pg.py``."""

from __future__ import annotations

import io
import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from analysis import d1_event_envelopes as DE
from analysis import d1_selection as S
from analysis import d1_visibility as V
from analysis import evidence_envelope as E
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import qualified_versions as QV
from ingestion.d1_forward import reader as RD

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
    assert c["security_ids"] == {"ids": [], "basis": "NOT_LINKED"}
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
                 "by_family": {"D1-F1": 1, "UNREAD": 1}}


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
    assert "RD.read_filings(" in src and "FROM ONLY d1_visibility_receipts" not in src


def test_the_command_writes_a_run_line_then_one_line_per_event(monkeypatch) -> None:
    got: dict = {}

    def fake(engine, lo, hi, at, accepted):
        got.update(lo=lo, hi=hi, at=at, accepted=accepted)
        return [DE.history_from_read(read([row()]), at)]

    monkeypatch.setattr(DE, "read_histories", fake)
    out = io.StringIO()
    assert DE.main(["--from", "2026-12-16", "--to", "2026-12-17", "--at", "2026-12-17T01:00:00+00:00"],
                   engine=object(), accepted=["d1-edgar-collector-v1"], out=out) == 0
    lines = [json.loads(x) for x in out.getvalue().splitlines()]
    assert lines[0]["kind"] == "run" and lines[0]["summary"]["events"] == 1
    assert lines[0]["acceptance_from"] == "2026-12-16T05:00:00+00:00"  # New York midnight
    assert set(lines[0]["code"]["files_sha256"]) == set(DE.CODE)
    assert lines[1]["kind"] == "event" and lines[1]["versions"][0]["seq"] == 1
    assert got["at"] == C and got["accepted"] == ["d1-edgar-collector-v1"]
    with pytest.raises(SystemExit):
        DE.main(["--from", "2026-12-16", "--to", "2026-12-16"], engine=object(), accepted=[], out=io.StringIO())
    with pytest.raises(SystemExit):
        DE.main(["--from", "2026-12-16", "--to", "2026-12-17", "--at", "2026-12-17T01:00:00"], engine=object(),
                accepted=[], out=io.StringIO())


def test_read_histories_refuses_naive_bounds() -> None:
    with pytest.raises(E.EnvelopeError, match="aware"):
        DE.read_histories(object(), datetime(2026, 12, 16), C, C, [])
