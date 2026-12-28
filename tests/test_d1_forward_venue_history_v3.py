"""The venue-history load v3's pure parts (GRID #1129, #1131; ``ingestion/d1_forward/venue_history_v3.py``).

v3 adds one path to the frozen v2: a 1994–1995 ``.hdr.sgml`` page whose header is wrapped in ``<IMS-HEADER>``.
The fixtures are EDGAR's pages as served (``tests/fixtures/d1_venue_history_v3/manifest.json``). These tests show
that v3 reads them, and that wherever v2 returns a row v3 returns exactly v2's row, bytes and requests. No
database and no network.
"""

from __future__ import annotations

import ast
import builtins
import difflib
import hashlib
import inspect
import json
import textwrap
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from analysis import d1_listing_venue as LV
from analysis import d1_visibility as V
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import venue_history as VH
from ingestion.d1_forward import venue_history_v3 as V3
from tests.d1_forward_support import FakeSEC, index_headers

NOW = datetime(2026, 12, 17, tzinfo=UTC)
FIX3 = Path(__file__).parent / "fixtures" / "d1_venue_history_v3"
MAN3 = json.loads((FIX3 / "manifest.json").read_text(encoding="utf-8"))
FIX2 = Path(__file__).parent / "fixtures" / "d1_venue_history"
MAN2 = json.loads((FIX2 / "manifest.json").read_text(encoding="utf-8"))
IMS_ACCS = sorted(MAN3["submissions"])


def _pages(man: dict, fix: Path) -> dict[str, bytes]:
    out = {}
    for p in man["pages"]:
        if p["status"] == 200:
            raw = (fix / p["file"]).read_bytes()
            assert hashlib.sha256(raw).hexdigest() == p["sha256"]  # the bytes as EDGAR served them
            out[p["url"]] = raw
    return out


def _sec3() -> FakeSEC:
    return FakeSEC(_pages(MAN3, FIX3))


def _sub3(acc: str) -> dict:
    return MAN3["submissions"][acc]


def _get(mod, sec: FakeSEC, acc: str, cik: str, doc: str):
    return mod.fetch_venue_filing(sec, acc, cik, doc, lambda: NOW)


# ------------------------------------------------------------------------------------- the version and its code


def test_it_is_a_new_version_on_v2s_record_and_lock_with_v2s_code_list_plus_its_own_file() -> None:
    assert V3.PRODUCER_VERSION == "d1-venue-history-v3" != VH.PRODUCER_VERSION
    assert V3.PRODUCER == VH.PRODUCER == "venue_history"  # one run record and one run lock: never beside a v2 run
    assert V3.STORE == VH.STORE == EC.STORE
    assert V3.CODE == ("ingestion/d1_forward/venue_history_v3.py", *VH.CODE)
    assert Path(V3.__file__).as_posix().endswith(V3.CODE[0])
    assert len(set(V3.CODE)) == len(V3.CODE)


def test_the_qualified_v2_file_is_untouched() -> None:
    rec = json.loads((Path(__file__).parents[1] / "docs/research/d1-qualified-versions.json").read_text())
    v2 = next(e for e in rec["entries"] if e["version"] == VH.PRODUCER_VERSION)
    for rel, want in v2["named_files"].items():
        assert hashlib.sha256((Path(__file__).parents[1] / rel).read_bytes()).hexdigest() == want, rel
    assert "ingestion/d1_forward/venue_history_v3.py" not in v2["named_files"]  # v2's entry never names v3's file


class _AsV2(ast.NodeTransformer):
    """``VH.name`` read as the bare ``name`` v2's own code writes."""

    def visit_Attribute(self, node: ast.Attribute) -> ast.AST:
        self.generic_visit(node)
        if isinstance(node.value, ast.Name) and node.value.id == "VH":
            return ast.copy_location(ast.Name(node.attr, node.ctx), node)
        return node


def _code(fn) -> ast.FunctionDef:
    """``fn`` without its docstring, renamed ``_``, ``VH.`` prefixes dropped."""
    f = ast.parse(textwrap.dedent(inspect.getsource(fn))).body[0]
    assert isinstance(f, ast.FunctionDef)
    first = f.body[0]
    if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) and isinstance(first.value.value, str):
        f.body = f.body[1:]
    f.name = "_"
    return _AsV2().visit(f)


def _diff(v2_fn, v3_fn) -> list[str]:
    a, b = (ast.unparse(_code(fn)).splitlines() for fn in (v2_fn, v3_fn))
    return [ln for ln in difflib.unified_diff(a, b, lineterm="", n=0) if ln[:1] in "+-" and ln[:3] not in ("---", "+++")]


def _rebound(v3_fn) -> list[str]:
    """The global names ``v3_fn`` writes bare that resolve in v3 to something other than v2's object."""
    f = ast.parse(textwrap.dedent(inspect.getsource(v3_fn))).body[0]
    local = {a.arg for a in ast.walk(f) if isinstance(a, ast.arg)}
    local |= {n.id for n in ast.walk(f) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)}
    local |= {n.name for n in ast.walk(f) if isinstance(n, (ast.FunctionDef, ast.ExceptHandler)) and n.name}
    bare = {n.id for n in ast.walk(f) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)} - local - {"VH"}
    return sorted(n for n in bare if not hasattr(builtins, n) and getattr(V3, n) is not getattr(VH, n, None))


_LOAD_SIG = ("def _(engine: Any, read: Any, fetch: EC.Fetch, root: Path, *, company_list_session: date, until: date, "
             "dry_run: bool=False, keep_raw: bool=True, limit: int | None=None, run_id: str | None=None")
_RUN_START = ("        log.write('run_start', mode=mode, started_db=_iso(started), "
              "company_list=company_list_session.isoformat(), until=until.isoformat(), "
              "until_utc=_iso(until_instant(until)), limit=limit, code=code, "
              "collector_at_until=_collector_at(root, until)")
_GOT = ("    return Got(EC.Fetched(row, hashlib.sha256(hb).hexdigest(), None if doc_bytes is None else "
        "hashlib.sha256(doc_bytes).hexdigest(), status, raw), ")

#: (v2's function, v3's copy, v3's lines against v2's, the names v3 rebinds). Docstrings are not pinned.
COPIES = [
    (VH.collect, V3.collect, [], ["fetch_venue_filing"]),
    (VH.code_identity, V3.code_identity, [], ["CODE"]),
    (VH.load, V3.load, [
        f"-{_LOAD_SIG}) -> dict:",
        f"+{_LOAD_SIG}, retry_of: str | None=None) -> dict:",
        f"-{_RUN_START})",
        f"+{_RUN_START}, retry_of=retry_of)",
        ("+            only = None if retry_of is None else set(retry_ciks(root, retry_of, "
         "company_list_session=company_list_session, until=until))"),
        "+            if only is not None:",
        ("+                counts.update(retry_of=retry_of, retry_ciks=len(only), "
         "retry_ciks_unlinked=sorted(only - set(ciks)))"),
        "+                ciks = [k for k in ciks if k in only]",
    ], ["PRODUCER_VERSION", "code_identity", "collect", "retry_ciks"]),
    (VH.fetch_from_header, V3.fetch_from_ims_header, [
        "-    nodash = accession.replace('-', '')",
        "-    url = HDR_URL.format(cik=int(cik), nodash=nodash, acc=accession)",
        "+    url = hdr_url(accession, cik)",
        "-    h = parse_hdr_sgml(hb, accession)",
        "+    h = parse_ims_header(hb, accession)",
        f"-{_GOT}HEADER, h.date_only)",
        f"+{_GOT}IMS_HEADER, h.date_only)",
    ], ["IMS_HEADER", "hdr_url", "parse_ims_header"]),
]


@pytest.mark.parametrize(("v2_fn", "v3_fn", "lines", "rebound"), COPIES, ids=[c[1].__name__ for c in COPIES])
def test_each_copy_of_v2s_code_differs_from_v2_only_as_pinned(v2_fn, v3_fn, lines: list[str],
                                                              rebound: list[str]) -> None:
    """v3's copies of v2's functions: their code against v2's (a change to either side fails here), and the names
    that resolve to v3's own objects. Every other name is v2's object (``VH.x``, or the same import)."""
    assert _diff(v2_fn, v3_fn) == lines
    assert _rebound(v3_fn) == rebound


def test_the_copies_are_every_v3_function_that_shares_a_name_with_v2() -> None:
    def functions(mod) -> set[str]:
        return {n for n, o in vars(mod).items() if inspect.isfunction(o) and o.__module__ == mod.__name__}

    shared = functions(V3) & functions(VH)
    # fetch_venue_filing wraps v2's (it calls VH.fetch_venue_filing); main is v3's command line.
    assert shared == {c[1].__name__ for c in COPIES} - {"fetch_from_ims_header"} | {"fetch_venue_filing", "main"}
    assert "VH.fetch_venue_filing(once," in inspect.getsource(V3.fetch_venue_filing)


# ------------------------------------------------------------------------------- 1994-1995 pages, as EDGAR serves them


def test_the_fixtures_are_real_1994_and_1995_filings_with_no_index_headers_page_and_an_ims_header() -> None:
    missing = [p["url"] for p in MAN3["pages"] if p["status"] == 404]
    assert sorted(u.rsplit("/", 1)[1] for u in missing) == sorted(f"{a}-index-headers.html" for a in IMS_ACCS)
    for acc in IMS_ACCS:
        page = (FIX3 / f"{acc}.hdr.sgml").read_bytes().decode("latin-1")
        assert "<SEC-HEADER>" not in page and page.count("<IMS-HEADER>") == 1 and "ACCEPTANCE-DATETIME" not in page
        assert _sub3(acc)["acceptanceDateTime"][:4] in ("1994", "1995")


@pytest.mark.parametrize("acc", IMS_ACCS)
def test_v2_refuses_these_pages_as_no_sgml_header(acc: str) -> None:
    s = _sub3(acc)
    with pytest.raises(EC.HeaderError, match="no SGML header"):
        _get(VH, _sec3(), acc, s["cik"], s["primaryDocument"])


@pytest.mark.parametrize("acc", IMS_ACCS)
def test_v3_reads_them_date_only_at_edgars_own_instant(acc: str) -> None:
    s = _sub3(acc)
    sec = _sec3()
    g = _get(V3, sec, acc, s["cik"], s["primaryDocument"])
    r = g.fetched.row
    assert (g.basis, g.date_only, r["form"]) == (V3.IMS_HEADER, True, s["form"])
    assert r["acceptance_utc"] == VH._accepted(s["acceptanceDateTime"])  # 00:00 New York time of FILING-DATE
    assert r["acceptance_utc"].astimezone(VH.ET).time().isoformat() == "00:00:00"
    assert r["acceptance_utc"].astimezone(VH.ET).date().isoformat() == s["filingDate"]
    hb = (FIX3 / f"{acc}.hdr.sgml").read_bytes()
    doc = (FIX3 / f"{acc}.txt").read_bytes() if (FIX3 / f"{acc}.txt").exists() else b""
    assert r["source_url"] == V3.hdr_url(acc, s["cik"]) and r["source_url"].endswith(f"{acc}.hdr.sgml")
    assert r["body_sha256"] == hashlib.sha256(hb + doc).hexdigest()  # the page's own bytes, not a rewrapped copy
    assert g.fetched.raw[VH.HEADER] == hb
    assert r["cover_12b"] == EC.venue_reading(r["form"], r["acceptance_utc"], doc or None,
                                              "OK" if doc else "NONE")
    assert r["cover_12b"]["rule"] == LV.RULE_VERSION
    assert V.row_sha256("d1_edgar_filings", r)  # a row the store's hash accepts
    # one request per page: index-headers (404), the .hdr.sgml once, then the document
    assert len(sec.asked) == len(set(sec.asked)) == (3 if doc else 2)
    assert sec.asked[0].endswith("-index-headers.html") and sec.asked[1] == r["source_url"]
    if doc:
        assert sec.asked[2].endswith(f"{acc}.txt")  # no primary document named: the full submission, as v2


def test_the_header_fields_are_v2s_parse_of_the_ims_block() -> None:
    acc = "0000895813-95-000055"  # two filers, one with an empty ASSIGNED-SIC
    h = V3.parse_ims_header((FIX3 / f"{acc}.hdr.sgml").read_bytes(), acc).header
    assert h.filer_ciks == ("0000073088", "0000946925")
    assert h.filer_sic == {"0000073088": "4931", "0000946925": None}
    acc = "0000950127-95-000027"  # its FILING-DATE was changed once: the header's FILING-DATE is EDGAR's date
    h = V3.parse_ims_header((FIX3 / f"{acc}.hdr.sgml").read_bytes(), acc).header
    assert h.acceptance_utc == VH._accepted(_sub3(acc)["acceptanceDateTime"])
    assert h.filer_sic == {"0000042542": "2821", "0000946138": None}


def test_a_form_the_rule_does_not_read_fetches_no_document() -> None:
    acc = "0000022872-95-000004"  # a 1995 Form 10-12B: a registration change
    s = _sub3(acc)
    sec = _sec3()
    g = _get(V3, sec, acc, s["cik"], s["primaryDocument"])
    assert g.fetched.document_status == "NONE" and len(sec.asked) == 2
    assert g.fetched.row["cover_12b"]["kind"] == "BREAK"


# ------------------------------------------------------- wherever v2 returns a row, v3 returns exactly that row


def _v2_cases() -> list[tuple[str, str, str]]:
    """(accession, the CIK of its pages' URLs, primary document) for each filing of v2's fixtures."""
    out = []
    for a, s in MAN2["submissions"].items():
        urls = [p["url"] for p in MAN2["pages"] if f"/{a.replace('-', '')}/" in p["url"]]
        ciks = {u.split("/Archives/edgar/data/", 1)[1].split("/", 1)[0] for u in urls}
        assert len(ciks) == 1, a
        out.append((a, ciks.pop().zfill(10), s["primaryDocument"]))
    return out


@pytest.mark.parametrize(("acc", "cik", "doc"), _v2_cases())
def test_on_v2s_real_pages_v3_is_v2_byte_for_byte(acc: str, cik: str, doc: str) -> None:
    pages = _pages(MAN2, FIX2)
    a_sec, b_sec = FakeSEC(pages), FakeSEC(pages)
    a, b = _get(VH, a_sec, acc, cik, doc), _get(V3, b_sec, acc, cik, doc)
    assert a == b  # row, hashes, document status, raw bytes, basis and date_only
    assert V.row_sha256("d1_edgar_filings", a.fetched.row) == V.row_sha256("d1_edgar_filings", b.fetched.row)
    assert a_sec.asked == b_sec.asked  # the same requests, in the same order


@pytest.mark.parametrize(("form", "t", "doc"), [
    ("8-K", datetime(2026, 3, 2, 16, 5), b"<html>Securities registered pursuant to Section 12(b)</html>"),
    ("10-K", datetime(2025, 2, 27, 17, 1), b"<html>annual</html>"),
    ("25-NSE", datetime(2024, 6, 3, 9, 30), b"<xml/>"),
    ("8-A12B", datetime(2021, 1, 4, 0, 0), b"<html>8-A</html>"),  # a timed midnight: never date-only
    ("15-12B", datetime(2022, 1, 3, 12, 0), None),
])
def test_through_index_headers_v3_is_v2_byte_for_byte(form: str, t: datetime, doc: bytes | None) -> None:
    acc, cik = "0000999001-26-000001", "0000999001"
    base = f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc.replace('-', '')}/"
    pages = {base + f"{acc}-index-headers.html": index_headers(acc, form, t, filers=[(cik, "A", "[4911]")],
                                                               documents=[(form, 1, "d.htm")] if doc else [])}
    if doc:
        pages[base + "d.htm"] = doc
    a_sec, b_sec = FakeSEC(pages), FakeSEC(pages)
    a, b = _get(VH, a_sec, acc, cik, ""), _get(V3, b_sec, acc, cik, "")
    assert a == b and a.basis == VH.INDEX_HEADERS and not b.date_only
    assert a_sec.asked == b_sec.asked


def _hdr_page(acc: str, wrap: str = "SEC", accepted: str | None = "20030508151229") -> bytes:
    lines = [f"<{wrap}-HEADER>{acc}.hdr.sgml : 20030508"]
    if accepted:
        lines.append(f"<ACCEPTANCE-DATETIME>{accepted}")
    lines += [f"<ACCESSION-NUMBER>{acc}", "<TYPE>15-12B", "<FILING-DATE>20030508",
              "<FILER>", "<COMPANY-DATA>", "<CIK>0000999001", "<ASSIGNED-SIC>4911", "</COMPANY-DATA>", "</FILER>",
              f"</{wrap}-HEADER>"]
    return ("\n".join(lines) + "\n").encode()


@pytest.mark.parametrize("accepted", ["20030508151229", None])
def test_on_a_sec_header_v3_is_v2_byte_for_byte(accepted: str | None) -> None:
    acc, cik = "0000999001-03-000001", "0000999001"
    pages = {V3.hdr_url(acc, cik): _hdr_page(acc, "SEC", accepted)}
    a_sec, b_sec = FakeSEC(pages), FakeSEC(pages)
    a, b = _get(VH, a_sec, acc, cik, ""), _get(V3, b_sec, acc, cik, "")
    assert a == b and a.basis == VH.HEADER and a.date_only is (accepted is None)
    assert a_sec.asked == b_sec.asked


@pytest.mark.parametrize(("page", "why"), [
    (b"<html>no header</html>", "no SGML header"),                                    # neither block
    (_hdr_page("0000999001-03-000001", "IMS") * 2, "no SGML header"),                  # two IMS blocks
    (_hdr_page("0000999002-03-000001", "IMS"), "not accession"),                       # another filing's page
    (_hdr_page("0000999001-03-000001", "SEC").replace(b"<TYPE>15-12B", b"<TYPE>S-8"), "not collected"),
    (_hdr_page("0000999001-03-000001", "IMS").replace(b"<TYPE>15-12B", b"<TYPE>S-8"), "not collected"),
])
def test_a_page_v3_cannot_read_is_refused_as_v2_refuses_it(page: bytes, why: str) -> None:
    acc, cik = "0000999001-03-000001", "0000999001"
    with pytest.raises(EC.HeaderError, match=why):
        _get(V3, FakeSEC({V3.hdr_url(acc, cik): page}), acc, cik, "")


@pytest.mark.parametrize(("doc", "served", "status"), [
    ("", False, "NOT_FOUND"),         # the full submission .txt is a 404
    ("d1.paper", False, "PAPER"),     # a paper filing: no document to read, nothing asked for it
    ("", True, "OK"),
])
def test_the_ims_paths_document_is_read_as_v2s_header_path_reads_it(doc: str, served: bool, status: str) -> None:
    acc, cik = "0000999001-03-000001", "0000999001"
    doc_url = f"https://www.sec.gov/Archives/edgar/data/999001/000099900103000001/{acc}.txt"
    body = b"<DOCUMENT>Common Stock, New York Stock Exchange</DOCUMENT>"
    got = {}
    for mod, wrap in ((VH, "SEC"), (V3, "IMS")):
        page = _hdr_page(acc, wrap, None).replace(b"<TYPE>15-12B", b"<TYPE>8-A12B")
        sec = FakeSEC({V3.hdr_url(acc, cik): page} | ({doc_url: body} if served else {}))
        got[wrap] = (_get(mod, sec, acc, cik, doc), page, sec.asked)
    (a, _, a_asked), (b, ims, b_asked) = got["SEC"], got["IMS"]
    f = b.fetched
    assert b.basis == V3.IMS_HEADER and b.date_only and f.document_status == a.fetched.document_status == status
    assert b_asked == a_asked and (doc_url in b_asked) is (status != "PAPER")
    assert f.row["cover_12b"] == a.fetched.row["cover_12b"] == EC.venue_reading(
        "8-A12B", f.row["acceptance_utc"], body if served else None, status)
    assert f.document_sha256 == (hashlib.sha256(body).hexdigest() if served else None)
    assert f.row["body_sha256"] == hashlib.sha256(ims + (body if served else b"")).hexdigest()
    assert f.raw == {VH.HEADER: ims} | ({"document": body} if served else {})


def test_the_ims_path_refuses_a_primary_document_that_is_not_a_plain_file_name() -> None:
    acc, cik = "0000999001-03-000001", "0000999001"
    for mod, wrap in ((VH, "SEC"), (V3, "IMS")):
        page = _hdr_page(acc, wrap, None).replace(b"<TYPE>15-12B", b"<TYPE>8-A12B")
        sec = FakeSEC({V3.hdr_url(acc, cik): page})
        with pytest.raises(EC.HeaderError, match="not a plain file name"):
            _get(mod, sec, acc, cik, "sub/d1.htm")
        assert not any(u.endswith("d1.htm") for u in sec.asked)  # refused before any request for it


def test_an_ims_page_with_no_acceptance_is_date_only_and_one_with_it_is_timed() -> None:
    acc = "0000999001-03-000001"
    assert V3.parse_ims_header(_hdr_page(acc, "IMS", None), acc).date_only is True
    timed = V3.parse_ims_header(_hdr_page(acc, "IMS", "20030508000000"), acc)
    assert timed.date_only is False  # a timed midnight is never date-only
    assert timed.header.acceptance_utc == datetime(2003, 5, 8, 4, tzinfo=UTC)


def test_a_page_with_a_sec_header_never_takes_the_ims_path() -> None:
    acc = "0000999001-03-000001"
    both = _hdr_page(acc, "SEC") + _hdr_page(acc, "IMS")
    assert V3.ims_block(both) is None
    with pytest.raises(EC.HeaderError):
        V3.parse_ims_header(both, acc)


def test_a_missing_header_page_is_v2s_failure() -> None:
    acc, cik = "0000999001-03-000001", "0000999001"
    with pytest.raises(FileNotFoundError):
        _get(V3, FakeSEC({}), acc, cik, "")


def test_a_fetch_is_asked_once_per_url_and_a_404_is_kept() -> None:
    sec = FakeSEC({"u": b"x"})
    once = V3._Once(sec)
    assert once("u") == once("u") == b"x"
    for _ in range(2):
        with pytest.raises(FileNotFoundError):
            once("missing")
    assert sec.asked == ["u", "missing"]


# ------------------------------------------------------------------------------------------- --retry-of


def _run(root: Path, run_id: str, *, status: str = "PARTIAL", mode: str = "load", company_list: str = "2026-12-16",
         until: str = "2026-12-16", incomplete: list[str] | None = None) -> None:
    with ST.RunLog(root, VH.PRODUCER, VH.PRODUCER_VERSION, run_id) as log:
        log.write("run_start", mode=mode, company_list=company_list, until=until)
        log.write("run_end", mode=mode, status=status,
                  incomplete_ciks=incomplete if incomplete is not None else ["0000002601", "0000026172"])


def test_retry_of_reads_the_earlier_runs_incomplete_ciks(tmp_path) -> None:
    _run(tmp_path, "r1")
    _run(tmp_path, "r2", incomplete=["0000000001"])
    assert V3.retry_ciks(tmp_path, "r1", company_list_session=date(2026, 12, 16), until=date(2026, 12, 16)) == [
        "0000002601", "0000026172"]


@pytest.mark.parametrize(("kw", "args", "why"), [
    ({"status": "BLOCKED"}, {}, "ended BLOCKED"),
    ({"status": "FAILED"}, {}, "ended FAILED"),
    ({"mode": "dry-run"}, {}, "not a load"),
    ({"company_list": "2026-12-15"}, {}, "not this run's"),
    ({"until": "2026-12-15"}, {}, "not this run's"),
    ({"incomplete": ["2601"]}, {}, "ten-digit"),
    ({}, {"run": "nope"}, "not one finished"),
])
def test_retry_of_refuses_a_run_it_cannot_trust(tmp_path, kw: dict, args: dict, why: str) -> None:
    _run(tmp_path, "r1", **kw)
    with pytest.raises(VH.RunError, match=why):
        V3.retry_ciks(tmp_path, args.get("run", "r1"), company_list_session=date(2026, 12, 16),
                      until=date(2026, 12, 16))


def test_retry_of_refuses_a_run_with_no_run_end(tmp_path) -> None:
    with ST.RunLog(tmp_path, VH.PRODUCER, VH.PRODUCER_VERSION, "open") as log:
        log.write("run_start", mode="load", company_list="2026-12-16", until="2026-12-16")
    with pytest.raises(VH.RunError, match="not one finished"):
        V3.retry_ciks(tmp_path, "open", company_list_session=date(2026, 12, 16), until=date(2026, 12, 16))


def test_the_command_refuses_a_limit_below_one(tmp_path) -> None:
    with pytest.raises(SystemExit):
        V3.main(["load", "--company-list", "2026-12-16", "--until", "2026-12-16", "--limit", "0"], root=tmp_path)
