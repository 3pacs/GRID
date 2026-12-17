"""Clock 1 and the 8-K/A link from the stored EDGAR headers (analysis/d1_edgar_headers.py, GRID #1130).

Unit tests: the rows are dicts, the kept bytes are files under a throwaway run directory, the database clock and the
reader are stand-ins. ``tests/test_d1_edgar_headers_pg.py`` runs the same path on the store's own rows.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

from analysis import d1_edgar_headers as HD
from analysis import d1_event_envelopes as DE
from analysis import d1_research_cards as RC
from analysis import evidence_envelope as E
from ingestion import edgar_acceptance_backfill as EAB
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST
from tests.d1_forward_support import FakeSEC, index_headers

ET = EC.ET
CIK, OTHER = "0000999001", "0000999002"
A8K, A8KA, A8K2 = "0000999001-26-000010", "0000999001-26-000011", "0000999001-26-000012"
A8KA2 = "0000999001-26-000013"
T0 = datetime(2026, 12, 16, 16, 30, tzinfo=ET)


def page(acc: str, form: str, t: datetime, *, period: str | None = "20261215", periods: int = 1,
         cik: str = CIK, documents: tuple = ()) -> bytes:
    raw = index_headers(acc, form, t.replace(tzinfo=None), filers=[(cik, "ALPHA", "[4412]")],
                        items=["2.02"] if form.startswith("8-K") else [], documents=documents)
    if period is not None:
        raw = raw.replace(b"<FILING-DATE>", f"<PERIOD>{period}\n".encode() * periods + b"<FILING-DATE>", 1)
    return raw


def url(acc: str, cik: str = CIK) -> str:
    return f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc.replace('-', '')}/{acc}-index-headers.html"


def row(acc: str, form: str, t: datetime, ih: bytes, doc: bytes = b"", *, cik: str = CIK, n: int = 1) -> dict:
    return {"accession": acc, "form": form, "filer_ciks": [cik], "acceptance_utc": t.astimezone(UTC),
            "row_sha256": hashlib.sha256(f"{acc}{n}".encode()).hexdigest(),
            "body_sha256": hashlib.sha256(ih + doc).hexdigest(), "source_url": url(acc, cik)}


def keep(root: Path, r: dict, ih: bytes, doc: bytes | None = None) -> None:
    ihp, docp = HD.raw_paths(root, r)
    ihp.parent.mkdir(parents=True, exist_ok=True)
    ihp.write_bytes(gzip.compress(ih, mtime=0))
    if doc is not None:
        docp.write_bytes(gzip.compress(doc, mtime=0))


# ------------------------------------------------------------------------------------------------ one row


def test_kept_bytes_that_match_the_rows_hash_give_the_period(tmp_path: Path) -> None:
    ih = page(A8K, "8-K", T0)
    r = row(A8K, "8-K", T0, ih)
    keep(tmp_path, r, ih)
    assert HD.raw_paths(tmp_path, r)[0].parent == tmp_path / "edgar_collector" / "raw" / "2026-12-16"
    got = HD.header_of(tmp_path, r, None)
    assert got["bytes"] == HD.DISK and got["period"] == "2026-12-15" and got["period_basis"] == HD.PERIOD


def test_the_document_is_part_of_the_hash(tmp_path: Path) -> None:
    ih, doc = page(A8K, "8-K", T0, documents=(("8-K", 1, "a.htm"),)), b"<html>cover</html>"
    r = row(A8K, "8-K", T0, ih, doc)
    keep(tmp_path, r, ih, doc)
    assert HD.header_of(tmp_path, r, None)["bytes"] == HD.DISK
    keep(tmp_path, r, ih, b"<html>other</html>")
    got = HD.header_of(tmp_path, r, None)
    assert got["bytes"] == HD.MISMATCH and got["period"] is None and got["period_basis"] == HD.NOT_READ


def test_bytes_the_row_does_not_commit_to_are_never_read(tmp_path: Path) -> None:
    ih = page(A8K, "8-K", T0)
    r = row(A8K, "8-K", T0, ih)
    keep(tmp_path, r, page(A8K, "8-K", T0, period="20991231"))  # another period: a changed file
    got = HD.header_of(tmp_path, r, None)
    assert got["bytes"] == HD.MISMATCH and got["period"] is None
    assert HD.header_of(tmp_path / "none", r, None)["bytes"] == HD.NO_BYTES
    (HD.raw_paths(tmp_path, r)[0]).write_bytes(b"not gzip")
    assert HD.header_of(tmp_path, r, None)["bytes"] == HD.MISMATCH


def test_sec_is_read_only_when_the_kept_bytes_fail_and_only_bytes_that_match(tmp_path: Path) -> None:
    ih = page(A8K, "8-K", T0)
    r = row(A8K, "8-K", T0, ih)
    sec = FakeSEC({url(A8K): ih})
    keep(tmp_path, r, ih)
    assert HD.header_of(tmp_path, r, sec)["bytes"] == HD.DISK and sec.asked == []  # never fetched
    got = HD.header_of(tmp_path / "gone", r, sec)
    assert got["bytes"] == HD.SEC and got["period"] == "2026-12-15" and sec.asked == [url(A8K)]
    other = FakeSEC({url(A8K): page(A8K, "8-K", T0, period="20991231")})
    assert HD.header_of(tmp_path / "gone", r, other)["bytes"] == HD.MISMATCH
    assert HD.header_of(tmp_path / "gone", r, FakeSEC({}))["bytes"] == HD.MISMATCH  # 404
    failing = FakeSEC({url(A8K): EAB.BackfillError("network")})
    assert HD.header_of(tmp_path / "gone", r, failing)["bytes"] == HD.FETCH_FAILED
    with pytest.raises(EAB.Blocked):
        HD.header_of(tmp_path / "gone", r, FakeSEC({url(A8K): EAB.Blocked("403")}))


def test_sec_reads_the_document_when_the_page_alone_does_not_match(tmp_path: Path) -> None:
    ih, doc = page(A8K, "8-K", T0, documents=(("8-K", 1, "a8k.htm"),)), b"<html>cover</html>"
    r = row(A8K, "8-K", T0, ih, doc)
    base = url(A8K).rsplit("/", 1)[0]
    sec = FakeSEC({url(A8K): ih, f"{base}/a8k.htm": doc})
    assert HD.header_of(tmp_path, r, sec)["bytes"] == HD.SEC and sec.asked == [url(A8K), f"{base}/a8k.htm"]
    wrong = FakeSEC({url(A8K): ih, f"{base}/a8k.htm": b"<html>changed</html>"})
    assert HD.header_of(tmp_path, r, wrong)["bytes"] == HD.MISMATCH


@pytest.mark.parametrize(("kw", "want"), [({"period": None}, HD.NO_PERIOD), ({"periods": 2}, HD.NO_PERIOD),
                                          ({"period": "20261332"}, HD.NO_PERIOD), ({"period": "2026121"}, HD.NO_PERIOD)])
def test_a_header_without_one_valid_period_gives_none(tmp_path: Path, kw: dict, want: str) -> None:
    ih = page(A8K, "8-K", T0, **kw)
    r = row(A8K, "8-K", T0, ih)
    keep(tmp_path, r, ih)
    got = HD.header_of(tmp_path, r, None)
    assert got["bytes"] == HD.DISK and got["period"] is None and got["period_basis"] == want


def test_verified_bytes_of_another_accession_are_refused_not_read(tmp_path: Path) -> None:
    ih = page(A8K2, "8-K", T0)  # the right hash, the wrong filing
    r = row(A8K, "8-K", T0, ih)
    keep(tmp_path, r, ih)
    got = HD.header_of(tmp_path, r, None)
    assert got["period"] is None and got["period_basis"] == HD.REFUSED and "not accession" in got["why"]


# ------------------------------------------------------------------------------------------------ the record


class Clock:
    def __init__(self, start: datetime) -> None:
        self.t = start

    def __call__(self, *_a) -> datetime:
        self.t += timedelta(seconds=1)
        return self.t


@pytest.fixture()
def store(monkeypatch: pytest.MonkeyPatch) -> dict:
    """The reader and the database clock as stand-ins: ``rows`` is what the store makes visible."""
    state: dict = {"rows": {}, "clock": Clock(datetime(2026, 12, 17, 1, 15, tzinfo=UTC))}
    monkeypatch.setattr(HD.ST, "db_now", lambda _e: state["clock"]())
    monkeypatch.setattr(HD.DE, "accessions", lambda _e, lo, hi, at: sorted(state["rows"]))
    monkeypatch.setattr(HD.RD, "read_filings", lambda _e, keys, at, acc: {
        k: RD.Read(k, "VISIBLE", tuple(state["rows"][k])) for k in keys})
    return state


def _run(root: Path, state: dict, sec=None, run_id: str = "h1") -> dict:
    return HD.run(None, root, T0 - timedelta(days=1), T0 + timedelta(days=1), run_id=run_id, accepted=["v"],
                  fetch=sec, clock=state["clock"])


def _setup(root: Path, state: dict, acc: str = A8K, form: str = "8-K", t: datetime = T0, period: str = "20261215",
           cik: str = CIK, kept: bool = True) -> dict:
    ih = page(acc, form, t, period=period, cik=cik)
    r = row(acc, form, t, ih, cik=cik)
    if kept:
        keep(root, r, ih)
    state["rows"].setdefault(acc, []).append(r)
    return r


def test_a_run_records_each_visible_row_once(tmp_path: Path, store: dict) -> None:
    _setup(tmp_path, store)
    got = _run(tmp_path, store)
    assert got["counts"] == {HD.DISK: 1, "written": 1}
    again = _run(tmp_path, store, run_id="h2")
    assert again["counts"] == {HD.DISK: 1, "unchanged": 1}
    heads, problems = HD.recorded(tmp_path)
    assert problems == [] and [h["period"] for h in heads.values()] == ["2026-12-15"]
    assert ST.verify_chain(next((tmp_path / HD.PRODUCER).glob("runs-*.jsonl"))) == []


def test_an_unverified_row_is_logged_again_only_when_its_outcome_changes(tmp_path: Path, store: dict) -> None:
    r = _setup(tmp_path, store, kept=False)
    assert _run(tmp_path, store)["counts"] == {HD.NO_BYTES: 1, "written": 1}
    assert _run(tmp_path, store, run_id="h2")["counts"] == {HD.NO_BYTES: 1, "unchanged": 1}
    sec = FakeSEC({url(A8K): page(A8K, "8-K", T0)})
    assert _run(tmp_path, store, sec, run_id="h3")["counts"] == {HD.SEC: 1, "written": 1}
    heads, _ = HD.recorded(tmp_path)
    assert heads[(A8K, r["row_sha256"])]["bytes"] == HD.SEC  # the last line wins
    assert _run(tmp_path, store, run_id="h4")["counts"] == {HD.NO_BYTES: 1, "unchanged": 1}  # verified: kept


def test_every_visible_version_of_a_revised_event_gets_its_own_line(tmp_path: Path, store: dict) -> None:
    _setup(tmp_path, store)
    ih = page(A8K, "8-K", T0, period="20261214")
    r2 = row(A8K, "8-K", T0, ih, n=2)
    store["rows"][A8K].append(r2)
    got = _run(tmp_path, store)  # the kept file holds the first version's bytes, so the second's do not match
    assert got["counts"] == {HD.DISK: 1, HD.MISMATCH: 1, "written": 2}
    assert len(HD.recorded(tmp_path)[0]) == 2


def test_a_broken_record_stops_the_run_before_any_line(tmp_path: Path, store: dict) -> None:
    _setup(tmp_path, store)
    _run(tmp_path, store)
    (path,) = (tmp_path / HD.PRODUCER).glob("runs-*.jsonl")
    path.write_text(path.read_text().replace('"2026-12-15"', '"2026-12-14"'))
    size = path.stat().st_size
    with pytest.raises(HD.HeaderRecordError, match="does not verify"):
        _run(tmp_path, store, run_id="h2")
    assert path.stat().st_size == size and HD.header_links(tmp_path, datetime(2027, 1, 1, tzinfo=UTC))[0] == {}


def test_a_run_that_did_not_end_ok_records_nothing(tmp_path: Path, store: dict,
                                                  monkeypatch: pytest.MonkeyPatch) -> None:
    _setup(tmp_path, store)
    calls = []

    def crash_at_the_end(_e):
        calls.append(1)
        if len(calls) == 2:  # the run's end: every header line is already written
            raise RuntimeError("crash")
        return store["clock"]()

    with monkeypatch.context() as m:
        m.setattr(HD.ST, "db_now", crash_at_the_end)
        with pytest.raises(RuntimeError):
            _run(tmp_path, store, run_id="crashed")
    (path,) = (tmp_path / HD.PRODUCER).glob("runs-*.jsonl")
    assert '"kind":"header"' in path.read_text() and HD.recorded(tmp_path) == ({}, [])
    assert _links(tmp_path) == {}
    assert _run(tmp_path, store)["counts"]["written"] == 1  # the next run writes it


# ------------------------------------------------------------------------------------------------ links


FAR = datetime(2027, 1, 1, tzinfo=UTC)


def _links(root: Path, at: datetime = FAR) -> dict:
    got, problems = HD.header_links(root, at)
    assert problems == []
    return got


def test_each_header_gives_an_event_time_link_known_at_its_run_end(tmp_path: Path, store: dict) -> None:
    r = _setup(tmp_path, store)
    _run(tmp_path, store)
    (x,) = _links(tmp_path)[A8K]
    assert x.kind == E.EVENT_TIME and x.subject == DE.event_id(A8K) and x.ids == ()
    assert x.body["effective"] == {"value": date(2026, 12, 15), "basis": HD.PERIOD}
    end = [json.loads(s) for s in next((tmp_path / HD.PRODUCER).glob("runs-*.jsonl")).read_text().splitlines()][-1]
    assert x.known_at == DE._t(end["ended_db"]) and x.body["known_at_basis"] == HD.KNOWN_AT
    assert x.body["source"]["row_sha256"] == r["row_sha256"] and x.body["source"]["run_end_sha256"] == end["sha256"]
    assert _links(tmp_path, x.known_at - timedelta(microseconds=1)) == {}  # not known before the run ended
    # a read at C sees the record only up to its first line written after C, so the run end must be on disk too
    on_disk = max(x.known_at, DE._t(end["at"]))
    assert _links(tmp_path, on_disk - timedelta(microseconds=1)) == {} and A8K in _links(tmp_path, on_disk)


def test_an_unread_header_says_why_in_its_link(tmp_path: Path, store: dict) -> None:
    _setup(tmp_path, store, kept=False)
    _run(tmp_path, store)
    (x,) = _links(tmp_path)[A8K]
    assert x.body["effective"] == {"value": None, "basis": HD.NOT_READ} and x.body["source"]["bytes"] == HD.NO_BYTES


def _amends(root: Path) -> E.Link:
    (x,) = [y for y in _links(root)[A8KA] if y.kind == E.AMENDS]
    return x


def test_an_amendment_links_to_the_one_earlier_8k_of_its_filer_and_period(tmp_path: Path, store: dict) -> None:
    _setup(tmp_path, store)
    _setup(tmp_path, store, acc=A8KA, form="8-K/A", t=T0 + timedelta(days=1))
    _run(tmp_path, store)
    x = _amends(tmp_path)
    assert x.ids == (DE.event_id(A8K),) and x.body["basis"] == HD.AMENDS_ONE
    assert x.body["effective"] == {"value": date(2026, 12, 15), "basis": HD.PERIOD}
    assert [o["row_sha256"] for o in x.body["source"]["originals"]] == [store["rows"][A8K][0]["row_sha256"]]
    back = [y for y in _links(tmp_path)[A8K] if y.kind == E.AMENDED_BY]  # the original sees it too
    assert sorted(y.kind for y in _links(tmp_path)[A8K]) == [E.AMENDED_BY, E.EVENT_TIME]
    assert [(y.ids, y.body["basis"], y.known_at) for y in back] == [((DE.event_id(A8KA),), HD.AMENDS_ONE, x.known_at)]
    assert back[0].link_class == E.INFERRED and x.link_class == E.INFERRED


@pytest.mark.parametrize("case", ["other_period", "other_filer", "later_8k", "none"])
def test_no_earlier_8k_of_the_same_filer_and_period_gives_no_ids(tmp_path: Path, store: dict, case: str) -> None:
    if case == "other_period":
        _setup(tmp_path, store, period="20261201")
    elif case == "other_filer":
        _setup(tmp_path, store, cik=OTHER)
    elif case == "later_8k":
        _setup(tmp_path, store, t=T0 + timedelta(days=2))
    _setup(tmp_path, store, acc=A8KA, form="8-K/A", t=T0 + timedelta(days=1))
    _run(tmp_path, store)
    x = _amends(tmp_path)
    assert x.ids == () and x.body["basis"] == HD.AMENDS_NONE


def test_two_candidates_are_named_and_marked_ambiguous(tmp_path: Path, store: dict) -> None:
    _setup(tmp_path, store)
    _setup(tmp_path, store, acc=A8K2, t=T0 + timedelta(hours=2))
    _setup(tmp_path, store, acc=A8KA, form="8-K/A", t=T0 + timedelta(days=1))
    _run(tmp_path, store)
    x = _amends(tmp_path)
    assert x.ids == (DE.event_id(A8K), DE.event_id(A8K2)) and x.body["basis"] == HD.AMENDS_MANY


@pytest.mark.parametrize("case", ["not_kept", "no_period"])
def test_an_earlier_8k_of_the_filer_with_an_unknown_period_is_named_and_the_link_is_unsure(
        tmp_path: Path, store: dict, case: str) -> None:
    # note 1 on #1751: an original whose period was not read is not invisible; ONE or NONE would overclaim
    _setup(tmp_path, store)
    if case == "not_kept":
        _setup(tmp_path, store, acc=A8K2, t=T0 + timedelta(hours=2), kept=False)
    else:
        ih = page(A8K2, "8-K", T0 + timedelta(hours=2), period=None)
        r = row(A8K2, "8-K", T0 + timedelta(hours=2), ih)
        keep(tmp_path, r, ih)
        store["rows"][A8K2] = [r]
    _setup(tmp_path, store, acc=A8KA, form="8-K/A", t=T0 + timedelta(days=1))
    _run(tmp_path, store)
    x = _amends(tmp_path)
    assert x.ids == (DE.event_id(A8K), DE.event_id(A8K2)) and x.body["basis"] == HD.AMENDS_UNSURE
    assert len(x.body["source"]["originals"]) == 2


def test_an_unsure_original_alone_is_not_none(tmp_path: Path, store: dict) -> None:
    _setup(tmp_path, store, kept=False)
    _setup(tmp_path, store, acc=A8KA, form="8-K/A", t=T0 + timedelta(days=1))
    _run(tmp_path, store)
    x = _amends(tmp_path)
    assert x.ids == (DE.event_id(A8K),) and x.body["basis"] == HD.AMENDS_UNSURE


def test_an_8k_whose_period_is_read_and_differs_is_not_named_even_if_another_version_is_unread(
        tmp_path: Path, store: dict) -> None:
    _setup(tmp_path, store, period="20261201")
    ih = page(A8K, "8-K", T0, period="20261201")
    store["rows"][A8K].append(row(A8K, "8-K", T0, ih, b"v2", n=2))  # its second version's bytes do not match
    _setup(tmp_path, store, acc=A8KA, form="8-K/A", t=T0 + timedelta(days=1))
    _run(tmp_path, store)
    assert sorted(str(h["period"]) for h in HD.recorded(tmp_path)[0].values() if h["accession"] == A8K) == [
        "2026-12-01", "None"]
    x = _amends(tmp_path)
    assert x.ids == () and x.body["basis"] == HD.AMENDS_NONE


def test_a_second_amendment_amends_the_8k_not_the_first_amendment(tmp_path: Path, store: dict) -> None:
    # note 2 on #1751: only 8-Ks are originals
    _setup(tmp_path, store)
    _setup(tmp_path, store, acc=A8KA, form="8-K/A", t=T0 + timedelta(days=1))
    _setup(tmp_path, store, acc=A8KA2, form="8-K/A", t=T0 + timedelta(days=2))
    _run(tmp_path, store)
    (x,) = [y for y in _links(tmp_path)[A8KA2] if y.kind == E.AMENDS]
    assert x.ids == (DE.event_id(A8K),) and x.body["basis"] == HD.AMENDS_ONE


def test_an_amendment_is_known_only_once_its_original_is(tmp_path: Path, store: dict) -> None:
    _setup(tmp_path, store, acc=A8KA, form="8-K/A", t=T0 + timedelta(days=1))
    _run(tmp_path, store)
    first = _amends(tmp_path)
    assert first.body["basis"] == HD.AMENDS_NONE
    _setup(tmp_path, store)  # the original's header is recorded later
    _run(tmp_path, store, run_id="h2")
    later = _amends(tmp_path)
    assert later.body["basis"] == HD.AMENDS_ONE and later.known_at > first.known_at
    lines = [json.loads(s) for p in sorted((tmp_path / HD.PRODUCER).glob("runs-*.jsonl"))
             for s in p.read_text().splitlines()]
    first_end = next(r for r in lines if r["kind"] == "run_end" and r["run_id"] == "h1")
    got = [y for y in _links(tmp_path, DE._t(first_end["at"])).get(A8KA, ()) if y.kind == E.AMENDS]
    assert [y.body["basis"] for y in got] == [HD.AMENDS_NONE]  # at the first run's end, only the first answer


def test_all_links_merge_and_each_record_fails_closed_on_its_own(tmp_path: Path, store: dict) -> None:
    _setup(tmp_path, store)
    _run(tmp_path, store)
    links, problems = DE.all_links(tmp_path, FAR, ["v"])
    assert problems == [] and [x.kind for x in links[A8K]] == [E.EVENT_TIME]
    (tmp_path / DE.UNIVERSE_RUN).mkdir()
    (tmp_path / DE.UNIVERSE_RUN / "runs-2026-12-16.jsonl").write_text("not json\n")
    links, problems = DE.all_links(tmp_path, FAR, ["v"])
    assert [x.kind for x in links[A8K]] == [E.EVENT_TIME]  # the header links stand
    assert len(problems) == 1 and problems[0].startswith(f"{DE.UNIVERSE_RUN}: ")


def test_the_card_carries_clock_1_from_the_link(tmp_path: Path, store: dict) -> None:
    _setup(tmp_path, store)
    _run(tmp_path, store)
    (x,) = _links(tmp_path)[A8K]
    empty = E.EventHistory(DE.event_id(A8K), "MISSING", (), None, "", (), "")
    with_link = E.EventHistory(DE.event_id(A8K), "MISSING", (), None, "", (x,), "")
    assert RC.card_of(empty, FAR)["body"]["catalyst"]["event_time"] == {
        "value": None, "basis": DE.BASIS["event_time"], "link_id": None}
    got = RC.card_of(with_link, FAR)
    assert E.canonical(got["body"]["catalyst"]["event_time"]) == {
        "value": "2026-12-15", "basis": HD.PERIOD, "link_id": x.link_id}
    assert got["body"]["rules"] == RC.RULES_VERSION == "d1-research-cards-v4"
    with pytest.raises(E.EnvelopeError):
        RC.card_of(with_link, x.known_at - timedelta(seconds=1))  # a link known after the cutoff is refused


def test_the_command_prints_counts_and_fails_on_a_broken_record(tmp_path: Path, store: dict) -> None:
    _setup(tmp_path, store)
    out = io.StringIO()
    assert HD.main(["--from", "2026-12-15", "--to", "2026-12-18", "--run-dir", str(tmp_path)], engine=object(),
                   accepted=["v"], out=out) == 0
    line = json.loads(out.getvalue())
    assert line["run"]["counts"]["written"] == 1 and line["summary"]["by_period_basis"] == {HD.PERIOD: 1}
    assert "2026-12-15" not in json.dumps(line["summary"])  # counts only
    (path,) = (tmp_path / HD.PRODUCER).glob("runs-*.jsonl")
    path.write_text(path.read_text() + "{}\n")
    out = io.StringIO()
    assert HD.main(["--from", "2026-12-15", "--to", "2026-12-18", "--run-dir", str(tmp_path)], engine=object(),
                   accepted=["v"], out=out) == 1
    assert "does not verify" in json.loads(out.getvalue())["error"]


def test_the_module_reads_no_price_and_changes_no_recorded_file() -> None:
    import re

    from ingestion.d1_forward import qualified_versions as QV

    src = Path(HD.__file__).read_text(encoding="utf-8")
    assert "read_bars" not in src and "d1_price_bars" not in src and not re.search(r"(?<![\w.])text\(", src)
    rec = QV.load()
    assert QV.mismatches(rec) == []
    assert not any("d1_edgar_headers" in f for e in rec["entries"] for f in QV.files_of(e))


def test_a_run_end_on_disk_by_the_cutoff_but_ended_after_it_by_the_db_clock_is_not_known(
        tmp_path: Path, store: dict) -> None:
    _setup(tmp_path, store)
    host = Clock(datetime(2026, 12, 17, 1, 0, tzinfo=UTC))  # the host's line clock runs behind the DB clock
    HD.run(None, tmp_path, T0 - timedelta(days=1), T0 + timedelta(days=1), run_id="h1", accepted=["v"],
           clock=host)
    lines = [json.loads(s) for s in next((tmp_path / HD.PRODUCER).glob("runs-*.jsonl")).read_text().splitlines()]
    end = lines[-1]
    cut = DE._t(end["ended_db"]) - timedelta(seconds=1)
    assert DE._t(end["at"]) < cut  # every line is on disk by the cutoff ...
    assert _links(tmp_path, cut) == {}  # ... but the run had not ended by the database clock
    assert A8K in _links(tmp_path, DE._t(end["ended_db"]))


def test_a_run_end_that_is_not_ok_records_nothing(tmp_path: Path, store: dict) -> None:
    r = _setup(tmp_path, store)
    with ST.RunLog(tmp_path, HD.PRODUCER, HD.RECORD_VERSION, "failed", clock=store["clock"]) as log:
        log.write("header", **HD.header_of(tmp_path, r, None))
        t = store["clock"]().isoformat()
        log.write("run_end", started_db=t, ended_db=t, status="FAILED")
    assert HD.recorded(tmp_path) == ({}, []) and _links(tmp_path) == {}


def _two_versions(tmp_path: Path, store: dict, second: str | None) -> tuple:
    """A revised 8-K: version 1's bytes are kept (period 2026-12-15), version 2's come from SEC."""
    _setup(tmp_path, store)
    ih = page(A8K, "8-K", T0, period=second)
    store["rows"][A8K].append(row(A8K, "8-K", T0, ih, n=2))
    _run(tmp_path, store, sec=FakeSEC({url(A8K): ih}))
    links = _links(tmp_path)[A8K]
    assert len(links) == 2
    return links, E.EventHistory(DE.event_id(A8K), "MISSING", (), None, "", links, "")


@pytest.mark.parametrize("reverse", [False, True])
def test_event_time_links_that_disagree_give_no_date(tmp_path: Path, store: dict, reverse: bool) -> None:
    # note 3 on #1751: neither version's period wins by order
    links, h = _two_versions(tmp_path, store, "20261214")
    assert {x.body["effective"]["value"] for x in links} == {date(2026, 12, 15), date(2026, 12, 14)}
    if reverse:
        h = E.EventHistory(h.event_id, "MISSING", (), None, "", tuple(reversed(links)), "")
    assert RC.card_of(h, FAR)["body"]["catalyst"]["event_time"] == {
        "value": None, "basis": RC.EVENT_TIMES_DISAGREE, "link_id": None}


def test_versions_that_agree_or_a_version_unread_keep_the_date(tmp_path: Path, store: dict) -> None:
    _setup(tmp_path, store)
    _run(tmp_path, store)  # version 1 first, then version 2 in a later run: the later link is shown
    ih = page(A8K, "8-K", T0, period="20261215")
    store["rows"][A8K].append(row(A8K, "8-K", T0, ih, b"v2", n=2))
    _run(tmp_path, store, sec=FakeSEC({url(A8K): ih + b"v2"}), run_id="h2")
    links = _links(tmp_path)[A8K]
    h = E.EventHistory(DE.event_id(A8K), "MISSING", (), None, "", links, "")
    got = E.canonical(RC.card_of(h, FAR)["body"]["catalyst"]["event_time"])
    assert got["value"] == "2026-12-15" and got["basis"] == HD.PERIOD
    assert got["link_id"] == max(links, key=lambda y: y.known_at).link_id and links[0].known_at < links[1].known_at
    store["rows"].clear()
    root2 = tmp_path / "other"
    store["rows"].clear()
    links, h = _two_versions(root2, store, None)  # version 2 has no period in its header
    dated = next(x for x in links if x.body["effective"]["value"] is not None)
    got = E.canonical(RC.card_of(h, FAR)["body"]["catalyst"]["event_time"])
    assert got == {"value": "2026-12-15", "basis": HD.PERIOD, "link_id": dated.link_id}


def test_the_sec_rule_names_the_collector_s_lock_and_its_hours() -> None:
    # note 4 on #1751: the fetcher's rate is per process, so --sec shares the collector's lock outside poll hours
    doc = HD.__doc__
    lock = "/tmp/grid-d1-edgar-collector.lock"
    units = sorted(Path(__file__).resolve().parents[1].glob("deploy/systemd/grid-d1-edgar-*.service.template"))
    assert units and all(lock in u.read_text() for u in units)  # every collector unit takes it
    assert f"flock -w 1800 {lock}" in doc and "19:45" in doc and "06:00" in doc
    timers = {u.name: u.read_text() for u in units[0].parent.glob("grid-d1-edgar-*poll.timer.template")}
    cal = [ln for t in timers.values() for ln in t.splitlines() if ln.startswith("OnCalendar=")]
    assert sorted(cal) == ["OnCalendar=Mon..Fri *-*-* 06..18:00/15:00 America/New_York",
                           "OnCalendar=Mon..Fri *-*-* 19:00,15,30:00 America/New_York",
                           "OnCalendar=Mon..Fri *-*-* 19:45:00 America/New_York"]  # the hours the rule names


def test_sec_fetches_go_at_one_a_second_by_default_and_never_faster_than_the_collector(
        tmp_path: Path, store: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    # #1757 review: SEC's 10 requests a second are shared by every caller; this step takes 1 by default
    made: list[float] = []

    def make(identity=None, *, interval_s: float) -> FakeSEC:
        made.append(interval_s)
        return FakeSEC({})

    monkeypatch.setattr(HD.EAB, "make_http_fetch", make)
    args = ["--from", "2026-12-15", "--to", "2026-12-18", "--run-dir", str(tmp_path), "--sec"]
    assert HD.main(args, engine=object(), accepted=["v"], out=io.StringIO()) == 0
    assert made == [1.0] and HD.SEC_INTERVAL_S == 1.0 and HD.MIN_SEC_INTERVAL_S == HD.EAB.DEFAULT_INTERVAL_S == 0.2
    assert HD.main([*args, "--sec-interval", "0.5"], engine=object(), accepted=["v"], out=io.StringIO()) == 0
    assert made == [1.0, 0.5]
    for bad in ("0.1", "0", "nan", "-1"):
        with pytest.raises(SystemExit):
            HD.main([*args, "--sec-interval", bad], engine=object(), accepted=["v"], out=io.StringIO())
    assert made == [1.0, 0.5]


# ------------------------------------------------------------------------------------------------ the venue load

VSTART = datetime(2026, 12, 17, 0, 0, tzinfo=UTC)


def _venue(root: Path, run_id: str, start: datetime, *, ended: bool) -> None:
    """A venue_history run as ``store.RunLog`` writes it: a run_start, and a run_end only if it ended."""
    with ST.RunLog(root, HD.VENUE, "venue-v", run_id, clock=Clock(start)) as log:
        log.write("run_start", mode="load")
        if ended:
            log.write("run_end", mode="load", status="OK")


def _sec_run(root: Path, store: dict, now: datetime) -> tuple[dict, FakeSEC]:
    """The command with --sec, a row whose kept bytes are missing, and SEC holding the matching page."""
    ih = page(A8K, "8-K", T0)
    if A8K not in store["rows"]:
        _setup(root, store, kept=False)
    sec = FakeSEC({url(A8K): ih})
    out = io.StringIO()
    assert HD.main(["--from", "2026-12-15", "--to", "2026-12-18", "--run-dir", str(root), "--sec"], engine=object(),
                   accepted=["v"], fetch=sec, out=out, now=lambda: now) == 0
    return json.loads(out.getvalue()), sec


@pytest.mark.parametrize(("runs", "after", "skipped"), [
    ([], timedelta(hours=1), False),  # no venue load ever
    ([("v1", True)], timedelta(hours=1), False),  # ended
    ([("v1", False)], timedelta(hours=1), True),  # running
    ([("v1", False)], timedelta(hours=71), True),  # running long
    ([("v1", False)], timedelta(hours=73), False),  # older than 72 h: crashed
    ([("v1", True), ("v2", False)], timedelta(hours=1), True),  # the last run is open
    ([("v1", False), ("v2", True)], timedelta(hours=1), False),  # an earlier one crashed, the last ended
])
def test_no_sec_page_is_read_while_a_venue_history_run_is_open(tmp_path: Path, store: dict, runs, after,
                                                                skipped: bool) -> None:
    # #1757 review, R1 (a): the venue load fetches at the collector's rate; together they would take SEC's limit
    for n, (run_id, ended) in enumerate(runs):
        _venue(tmp_path, run_id, VSTART + timedelta(minutes=n), ended=ended)
    line, sec = _sec_run(tmp_path, store, VSTART + after)
    if skipped:
        assert line["sec"]["status"] == HD.SKIPPED_VENUE and "has no run_end" in line["sec"]["why"]
        assert sec.asked == [] and line["run"]["counts"] == {HD.NO_BYTES: 1, "written": 1}
    else:
        assert "sec" not in line and sec.asked == [url(A8K)] and line["run"]["counts"] == {HD.SEC: 1, "written": 1}


def test_a_venue_record_that_cannot_be_read_counts_as_open(tmp_path: Path, store: dict) -> None:
    (tmp_path / HD.VENUE).mkdir()
    (tmp_path / HD.VENUE / "runs-2026-12-17.jsonl").write_bytes(b"{not json\n")
    line, sec = _sec_run(tmp_path, store, VSTART)
    assert line["sec"]["status"] == HD.SKIPPED_VENUE and "cannot be read" in line["sec"]["why"] and sec.asked == []
    assert HD.venue_open(tmp_path / "none", VSTART) is None
    bare = tmp_path / "bare"
    (bare / HD.VENUE).mkdir(parents=True)
    (bare / HD.VENUE / "runs-2026-12-17.jsonl").write_text('{"kind": "run_start", "run_id": "v9"}\n')
    assert "no readable start" in HD.venue_open(bare, VSTART)


def test_without_sec_the_venue_record_is_not_read(tmp_path: Path, store: dict, monkeypatch) -> None:
    _setup(tmp_path, store)
    monkeypatch.setattr(HD, "venue_open", lambda *a: pytest.fail("read without --sec"))
    out = io.StringIO()
    assert HD.main(["--from", "2026-12-15", "--to", "2026-12-18", "--run-dir", str(tmp_path)], engine=object(),
                   accepted=["v"], out=out) == 0
    assert "sec" not in json.loads(out.getvalue())


def test_a_later_unread_version_does_not_blank_the_date(tmp_path: Path, store: dict) -> None:
    # note 1 on #1757: a dated link, then a later undated one (version 2's bytes never verify)
    _setup(tmp_path, store)
    _run(tmp_path, store)
    ih = page(A8K, "8-K", T0)
    store["rows"][A8K].append(row(A8K, "8-K", T0, ih, b"v2", n=2))
    _run(tmp_path, store, run_id="h2")
    links = _links(tmp_path)[A8K]
    dated, undated = links
    assert dated.known_at < undated.known_at and undated.body["effective"]["value"] is None
    h = E.EventHistory(DE.event_id(A8K), "MISSING", (), None, "", links, "")
    got = E.canonical(RC.card_of(h, FAR)["body"]["catalyst"]["event_time"])
    assert got == {"value": "2026-12-15", "basis": HD.PERIOD, "link_id": dated.link_id}



def test_an_ambiguous_amendment_puts_an_amended_by_link_on_every_candidate(tmp_path: Path, store: dict) -> None:
    _setup(tmp_path, store)
    _setup(tmp_path, store, acc=A8K2, t=T0 + timedelta(hours=2))
    _setup(tmp_path, store, acc=A8KA, form="8-K/A", t=T0 + timedelta(days=1))
    _run(tmp_path, store)
    links = _links(tmp_path)
    for acc in (A8K, A8K2):
        (back,) = [y for y in links[acc] if y.kind == E.AMENDED_BY]
        assert back.ids == (DE.event_id(A8KA),) and back.body["basis"] == HD.AMENDS_MANY
    _setup(tmp_path, store, acc=A8KA2, form="8-K/A", t=T0 + timedelta(days=2), period="20261201")
    _run(tmp_path, store, run_id="h2")
    assert not [y for y in _links(tmp_path).get(A8KA2, ()) if y.kind == E.AMENDED_BY]  # an amendment is no original
