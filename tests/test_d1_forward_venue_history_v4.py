"""The venue-history load v4's pure parts (GRID #1129, #1131; ``ingestion/d1_forward/venue_history_v4.py``).

v4 adds one path to the frozen v3: an ``-index-headers.html`` page whose ``<ACCEPTANCE-DATETIME>`` value is empty,
read instead from the filing's ``.hdr.sgml`` by v2's header path. The fixtures are EDGAR's pages as served
(``tests/fixtures/d1_venue_history_v4/manifest.json``): the five 2018-10-01 filings the v2 load and its v3 retry
could not store. These tests show that v4 reads them at EDGAR's own instant, and that wherever v3 returns a row v4
returns exactly v3's row, bytes and requests. No database and no network.
"""

from __future__ import annotations

import ast
import builtins
import dataclasses
import difflib
import hashlib
import inspect
import json
import textwrap
from datetime import UTC, datetime
from pathlib import Path

import pytest

from analysis import d1_listing_venue as LV
from analysis import d1_visibility as V
from ingestion import edgar_acceptance_backfill as EAB
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import qualified_versions as QV
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import venue_history as VH
from ingestion.d1_forward import venue_history_v3 as V3
from ingestion.d1_forward import venue_history_v4 as V4
from tests.d1_forward_support import FakeSEC, index_headers
from tests.test_d1_forward_venue_history_v3 import (
    FIX2,
    FIX3,
    IMS_ACCS,
    MAN2,
    MAN3,
    _hdr_page,
    _pages,
    _v2_cases,
)

NOW = datetime(2026, 12, 18, tzinfo=UTC)
FIX4 = Path(__file__).parent / "fixtures" / "d1_venue_history_v4"
MAN4 = json.loads((FIX4 / "manifest.json").read_text(encoding="utf-8"))
EMPTY_ACCS = sorted(MAN4["submissions"])
ROOT = Path(__file__).parents[1]


def _sec4() -> FakeSEC:
    return FakeSEC(_pages(MAN4, FIX4))


def _sub4(acc: str) -> dict:
    return MAN4["submissions"][acc]


def _get(mod, sec: FakeSEC, acc: str, cik: str, doc: str):
    return mod.fetch_venue_filing(sec, acc, cik, doc, lambda: NOW)


def _url(acc: str, name: str) -> str:
    return next(p["url"] for p in MAN4["pages"] if p["file"] == f"{acc}{name}")


# ------------------------------------------------------------------------------------- the version and its code


def test_it_is_a_new_version_on_v2s_record_and_lock_with_v3s_code_list_plus_its_own_file() -> None:
    assert V4.PRODUCER_VERSION == "d1-venue-history-v4"
    assert len({V4.PRODUCER_VERSION, V3.PRODUCER_VERSION, VH.PRODUCER_VERSION}) == 3
    assert V4.PRODUCER == V3.PRODUCER == VH.PRODUCER == "venue_history"  # one run record and one run lock
    assert V4.STORE == VH.STORE == EC.STORE
    assert V4.CODE == ("ingestion/d1_forward/venue_history_v4.py", *V3.CODE)
    assert Path(V4.__file__).as_posix().endswith(V4.CODE[0])
    assert len(set(V4.CODE)) == len(V4.CODE)


def test_each_basis_label_is_pinned_and_distinct() -> None:
    """The ``fetched`` lines' basis labels, as literals: a renamed label would silently split the run record."""
    assert (VH.INDEX_HEADERS, VH.HEADER, V3.IMS_HEADER, V4.EMPTY_ACCEPTANCE) == (
        "index-headers", "hdr.sgml", "hdr.sgml/ims", "hdr.sgml/empty-index-acceptance")


def test_no_qualified_file_changes_and_only_v4s_entry_names_v4() -> None:
    record = QV.load()
    assert QV.mismatches(record) == []  # every recorded hash, v3's file and edgar_acceptance_backfill.py included
    others = [e for e in record["entries"] if e["version"] != V4.PRODUCER_VERSION]
    assert "ingestion/d1_forward/venue_history_v4.py" not in json.dumps(others)  # no other entry names v4's file


# ---------------------------------------------------------- v4's copies of v3's code: pinned, not hand-diffed


class _Bare(ast.NodeTransformer):
    """``VH.name`` and ``V3.name`` read as the bare ``name`` (v2's and v3's own code write them bare)."""

    def visit_Attribute(self, node: ast.Attribute) -> ast.AST:
        self.generic_visit(node)
        if isinstance(node.value, ast.Name) and node.value.id in ("VH", "V3"):
            return ast.copy_location(ast.Name(node.attr, node.ctx), node)
        return node


def _tree(fn) -> ast.FunctionDef:
    f = ast.parse(textwrap.dedent(inspect.getsource(fn))).body[0]
    assert isinstance(f, ast.FunctionDef)
    return f


def _code(fn) -> list[str]:
    """``fn`` without its docstring, renamed ``_``, ``VH.``/``V3.`` prefixes dropped."""
    f = _tree(fn)
    first = f.body[0]
    if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) and isinstance(first.value.value, str):
        f.body = f.body[1:]
    f.name = "_"
    return ast.unparse(_Bare().visit(f)).splitlines()


def _diff(v3_fn, v4_fn) -> list[str]:
    return [ln for ln in difflib.unified_diff(_code(v3_fn), _code(v4_fn), lineterm="", n=0)
            if ln[:1] in "+-" and ln[:3] not in ("---", "+++")]


def _rebound(v4_fn) -> list[str]:
    """The global names ``v4_fn`` writes bare that resolve in v4 to something other than v3's object."""
    f = _tree(v4_fn)
    local = {a.arg for a in ast.walk(f) if isinstance(a, ast.arg)}
    local |= {n.id for n in ast.walk(f) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)}
    local |= {n.name for n in ast.walk(f) if isinstance(n, (ast.FunctionDef, ast.ExceptHandler)) and n.name}
    local |= {a.asname or a.name for n in ast.walk(f) if isinstance(n, (ast.Import, ast.ImportFrom)) for a in n.names}
    bare = {n.id for n in ast.walk(f) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)} - local
    bare -= {"VH", "V3"}
    return sorted(n for n in bare if not hasattr(builtins, n) and getattr(V4, n) is not getattr(V3, n, None))


#: (v3's function, v4's copy, v4's lines against v3's, the names v4 rebinds). Docstrings are not pinned.
COPIES = [
    (V3.code_identity, V4.code_identity, [], ["CODE"]),
    (V3.collect, V4.collect, [], ["fetch_venue_filing"]),
    (V3.load, V4.load, [], ["PRODUCER_VERSION", "code_identity", "collect"]),
    (V3.main, V4.main, [
        ("-    ap = argparse.ArgumentParser(prog='python -m ingestion.d1_forward.venue_history_v3', description=__doc__, "
         "formatter_class=argparse.RawDescriptionHelpFormatter)"),
        ("+    ap = argparse.ArgumentParser(prog='python -m ingestion.d1_forward.venue_history_v4', description=__doc__, "
         "formatter_class=argparse.RawDescriptionHelpFormatter)"),
    ], ["load"]),
]


@pytest.mark.parametrize(("v3_fn", "v4_fn", "lines", "rebound"), COPIES, ids=[c[1].__name__ for c in COPIES])
def test_each_copy_of_v3s_code_differs_from_v3_only_as_pinned(v3_fn, v4_fn, lines: list[str],
                                                              rebound: list[str]) -> None:
    """v4's copies of v3's functions: their code against v3's (a change to either side fails here), and the names
    that resolve to v4's own objects. Every other name is v3's object (``VH.x``, ``V3.x`` or the same import)."""
    assert _diff(v3_fn, v4_fn) == lines
    assert _rebound(v4_fn) == rebound


def test_the_copies_are_every_v4_function_that_shares_a_name_with_v3() -> None:
    def functions(mod) -> set[str]:
        return {n for n, o in vars(mod).items() if inspect.isfunction(o) and o.__module__ == mod.__name__}

    # fetch_venue_filing wraps v3's (it calls V3.fetch_venue_filing).
    assert functions(V4) & functions(V3) == {c[1].__name__ for c in COPIES} | {"fetch_venue_filing"}
    assert "V3.fetch_venue_filing(once," in inspect.getsource(V4.fetch_venue_filing)
    assert "V3.retry_ciks(" in inspect.getsource(V4.load)  # --retry-of is v3's own check


# ------------------------------------------------------------------------------- 2018-10-01 pages, as EDGAR serves them


def test_the_fixtures_are_the_five_filings_with_an_empty_index_headers_acceptance() -> None:
    assert EMPTY_ACCS == ["0001193125-18-288458", "0001193125-18-288461", "0001193125-18-288466",
                          "0001193125-18-288550", "0001354457-18-000390"]
    pages = _pages(MAN4, FIX4)  # each file's sha256 is its manifest entry
    for acc in EMPTY_ACCS:
        sgml = EC._SGML.search(pages[_url(acc, "-index-headers.html")].decode("latin-1")).group(1)
        assert EC._sgml_values(sgml, "ACCEPTANCE-DATETIME") == [""]
        assert EC._sgml_values(sgml, "FILING-DATE") == ["20181001"]
        hdr = EC._SGML.search(pages[_url(acc, ".hdr.sgml")].decode("latin-1")).group(1)
        assert len(EC._sgml_values(hdr, "ACCEPTANCE-DATETIME")[0]) == 14  # the .hdr.sgml carries the instant
    assert {k: v for k, v in MAN4["neighbours"].items() if k != "note"} == {
        "0001193125-18-288459": "", "0001193125-18-288462": "", "0001193125-18-288464": "",
        "0001193125-18-288465": "", "0001354457-18-000391": "20181001165440"}  # the morning's pages, any filer


@pytest.mark.parametrize("acc", EMPTY_ACCS)
def test_v3_refuses_these_pages_for_the_empty_value(acc: str) -> None:
    s = _sub4(acc)
    with pytest.raises(EC.HeaderError, match="time data ''"):
        _get(V3, _sec4(), acc, s["cik"], s["primaryDocument"])


@pytest.mark.parametrize("acc", EMPTY_ACCS)
def test_v4_reads_them_from_the_hdr_sgml_at_edgars_own_instant(acc: str) -> None:
    s = _sub4(acc)
    sec = _sec4()
    g = _get(V4, sec, acc, s["cik"], s["primaryDocument"])
    f, row = g.fetched, g.fetched.row
    assert g.basis == V4.EMPTY_ACCEPTANCE and g.date_only is False
    api = VH._accepted(s["acceptanceDateTime"])
    assert row["acceptance_utc"] == api  # EDGAR's submissions instant, to the second
    hb = (FIX4 / f"{acc}.hdr.sgml").read_bytes()
    wall = EAB.parse_header_acceptance(EC._SGML.search(hb.decode("latin-1")).group(1))
    assert EAB._header_matches(wall, api)  # the header's New York wall time is that UTC instant
    assert row["form"] == s["form"] and row["source_url"] == _url(acc, ".hdr.sgml")
    doc = sec.pages.get(next((p["url"] for p in MAN4["pages"] if p["file"].startswith(f"{acc}.")
                              and not p["file"].endswith(".hdr.sgml")), ""))
    assert row["body_sha256"] == hashlib.sha256(hb + (doc or b"")).hexdigest()  # the pages as served
    assert f.raw == {VH.HEADER: hb} | ({"document": doc} if doc is not None else {})
    assert len(sec.asked) == len(set(sec.asked)) == 2 + (doc is not None)  # each page once
    assert sec.asked[:2] == [_url(acc, "-index-headers.html"), _url(acc, ".hdr.sgml")]
    assert row["acceptance_utc"] != datetime(1970, 1, 1, 5, tzinfo=UTC)  # the stand-in is never stored


@pytest.mark.parametrize("acc", EMPTY_ACCS)
def test_the_row_is_v2s_header_path_row_with_v4s_basis(acc: str) -> None:
    s = _sub4(acc)
    a = VH.fetch_from_header(_sec4(), acc, s["cik"], s["primaryDocument"], lambda: NOW)
    b = _get(V4, _sec4(), acc, s["cik"], s["primaryDocument"])
    assert b == dataclasses.replace(a, basis=V4.EMPTY_ACCEPTANCE)


@pytest.mark.parametrize("acc", EMPTY_ACCS)
def test_the_header_and_document_are_the_ones_the_index_headers_page_names(acc: str) -> None:
    s = _sub4(acc)
    ih = V4.empty_acceptance(_sec4().pages[_url(acc, "-index-headers.html")], acc)
    assert ih is not None
    row = _get(V4, _sec4(), acc, s["cik"], s["primaryDocument"]).fetched.row
    assert (row["form"], tuple(row["filer_ciks"]), row["filer_sic"]) == (ih.form, ih.filer_ciks, ih.filer_sic)
    if row["form"] not in LV.BREAK_FORMS:
        prim = ih.primary()
        assert prim is not None and _url(acc, f".{prim.filename}").endswith(f"/{prim.filename}")


def test_the_venue_readings_are_the_rules_own() -> None:
    got = {a: _get(V4, _sec4(), a, _sub4(a)["cik"], _sub4(a)["primaryDocument"]).fetched for a in EMPTY_ACCS}
    assert {a: (f.document_status, f.row["cover_12b"]["kind"]) for a, f in got.items()} == {
        "0001193125-18-288458": ("OK", "REG"), "0001193125-18-288461": ("NONE", "BREAK"),
        "0001193125-18-288466": ("NONE", "BREAK"), "0001193125-18-288550": ("OK", "NONE"),
        "0001354457-18-000390": ("OK", "REM")}


# ------------------------------------------------------- wherever v3 returns a row, v4 returns exactly that row


def _same(acc: str, cik: str, doc: str, pages: dict[str, bytes]) -> None:
    a_sec, b_sec = FakeSEC(pages), FakeSEC(pages)
    a, b = _get(V3, a_sec, acc, cik, doc), _get(V4, b_sec, acc, cik, doc)
    assert a == b  # row, hashes, document status, raw bytes, basis and date_only
    assert V.row_sha256("d1_edgar_filings", a.fetched.row) == V.row_sha256("d1_edgar_filings", b.fetched.row)
    assert a_sec.asked == b_sec.asked  # the same requests, in the same order


@pytest.mark.parametrize(("acc", "cik", "doc"), _v2_cases())
def test_on_v2s_real_pages_v4_is_v3_byte_for_byte(acc: str, cik: str, doc: str) -> None:
    _same(acc, cik, doc, _pages(MAN2, FIX2))


@pytest.mark.parametrize("acc", IMS_ACCS)
def test_on_v3s_real_1994_and_1995_pages_v4_is_v3_byte_for_byte(acc: str) -> None:
    s = MAN3["submissions"][acc]
    _same(acc, s["cik"], s["primaryDocument"], _pages(MAN3, FIX3))


@pytest.mark.parametrize(("form", "t", "doc"), [
    ("8-K", datetime(2026, 3, 2, 16, 5), b"<html>Securities registered pursuant to Section 12(b)</html>"),
    ("10-K", datetime(2025, 2, 27, 17, 1), b"<html>annual</html>"),
    ("25-NSE", datetime(2024, 6, 3, 9, 30), b"<xml/>"),
    ("8-A12B", datetime(2018, 10, 1, 6, 5, 4), b"<html>8-A</html>"),  # the same morning, value present
    ("15-12B", datetime(2022, 1, 3, 12, 0), None),
])
def test_through_index_headers_v4_is_v3_byte_for_byte(form: str, t: datetime, doc: bytes | None) -> None:
    acc, cik = "0000999001-18-000001", "0000999001"
    pages = {V4.index_headers_url(acc, cik): index_headers(acc, form, t, filers=[(cik, "ALFA", "[4911]")],
                                                           documents=[(form, 1, "d1.htm")])}
    if doc is not None:
        pages["https://www.sec.gov/Archives/edgar/data/999001/000099900118000001/d1.htm"] = doc
    _same(acc, cik, "", pages)


@pytest.mark.parametrize("accepted", ["20030508151229", None])
def test_on_a_sec_header_v4_is_v3_byte_for_byte(accepted: str | None) -> None:
    acc, cik = "0000999001-03-000001", "0000999001"
    _same(acc, cik, "", {V3.hdr_url(acc, cik): _hdr_page(acc, "SEC", accepted)})


# ------------------------------------------------------------------------------------- what v4 will not read

ACC, CIK = "0000999001-18-000001", "0000999001"
T = datetime(2018, 10, 1, 6, 5, 4)


CIK2 = "0000999002"


def _empty_ih(stamp: bytes = b"", *, acc: str = ACC, form: str = "15-12B", filers=((CIK, "ALFA", "[4911]"),),
              documents: tuple = ((None, 1, "d1.htm"),)) -> bytes:
    docs = [(form if t is None else t, n, f) for t, n, f in documents]
    page = index_headers(acc, form, T, filers=list(filers), documents=docs)
    return page.replace(b"<ACCEPTANCE-DATETIME>20181001060504\n", b"<ACCEPTANCE-DATETIME>" + stamp + b"\n", 1)


def _hdr(stamp: str | None = "20181001060504", *, form: str = "15-12B", cik: str = CIK,
         ciks: tuple[str, ...] = ()) -> bytes:
    lines = [f"<SEC-HEADER>{ACC}.hdr.sgml : 20181001"]
    if stamp is not None:
        lines.append(f"<ACCEPTANCE-DATETIME>{stamp}")
    lines += [f"<ACCESSION-NUMBER>{ACC}", f"<TYPE>{form}", "<FILING-DATE>20181001"]
    for c in ciks or (cik,):
        lines += ["<FILER>", "<COMPANY-DATA>", f"<CIK>{c}", "<ASSIGNED-SIC>4911", "</COMPANY-DATA>", "</FILER>"]
    lines.append("</SEC-HEADER>")
    return ("\n".join(lines) + "\n").encode()


DOC_URL = "https://www.sec.gov/Archives/edgar/data/999001/000099900118000001/"


def _try(ih: bytes, hdr: bytes | None, doc: str = "", served: dict[str, bytes] | None = None) -> tuple[FakeSEC, object]:
    pages = {V4.index_headers_url(ACC, CIK): ih} | ({V3.hdr_url(ACC, CIK): hdr} if hdr is not None else {})
    sec = FakeSEC(pages | (served or {}))
    return sec, _get(V4, sec, ACC, CIK, doc)


def test_a_synthetic_empty_value_is_read_from_the_hdr_sgml() -> None:
    sec, g = _try(_empty_ih(), _hdr())
    assert g.basis == V4.EMPTY_ACCEPTANCE and g.fetched.row["acceptance_utc"] == datetime(2018, 10, 1, 10, 5, 4,
                                                                                          tzinfo=UTC)
    assert sec.asked == [V4.index_headers_url(ACC, CIK), V3.hdr_url(ACC, CIK)]


def test_a_hdr_sgml_with_no_acceptance_tag_is_date_only_under_v2s_rule() -> None:
    _, g = _try(_empty_ih(), _hdr(None))
    assert g.basis == V4.EMPTY_ACCEPTANCE and g.date_only is True
    assert g.fetched.row["acceptance_utc"] == datetime(2018, 10, 1, 4, tzinfo=UTC)  # 00:00 New York


@pytest.mark.parametrize(("ih", "why"), [
    (_empty_ih(b"2018"), "does not match format"),                                     # malformed, not empty
    (_empty_ih(acc="0000999002-18-000001"), "not accession"),                          # another filing's page
    (_empty_ih().replace(b"<ACCEPTANCE-DATETIME>\n", b"<ACCEPTANCE-DATETIME>\n<ACCEPTANCE-DATETIME>\n", 1),
     "does not match format"),                                                         # two tags
    (_empty_ih().replace(b"<PRE>", b"<NOPRE>"), "no rendered header"),                 # unreadable otherwise
])
def test_a_page_with_any_other_defect_is_v3s_failure_and_asks_for_no_hdr_sgml(ih: bytes, why: str) -> None:
    pages = {V4.index_headers_url(ACC, CIK): ih, V3.hdr_url(ACC, CIK): _hdr()}
    sec = FakeSEC(pages)
    with pytest.raises(EC.HeaderError, match=why):
        _get(V4, sec, ACC, CIK, "")
    assert sec.asked == [V4.index_headers_url(ACC, CIK)]


@pytest.mark.parametrize(("hdr", "why"), [
    (_hdr(""), "time data ''"),                       # the .hdr.sgml is empty too: v2's parse refuses it
    (_hdr(form="15-12B/A"), "names form 15-12B/A"),   # another form than the index-headers page
    (_hdr(cik="0000999003"), "filers"),               # other filers
    (_hdr().replace(b"<TYPE>15-12B", b"<TYPE>S-8"), "not collected"),
])
def test_a_hdr_sgml_that_does_not_agree_is_refused(hdr: bytes, why: str) -> None:
    with pytest.raises(EC.HeaderError, match=why):
        _try(_empty_ih(), hdr)


TWO = ((CIK, "ALFA", "[4911]"), (CIK2, "BETA", "[4911]"))


@pytest.mark.parametrize(("ih_filers", "hdr_ciks"), [
    (TWO, (CIK,)),           # the .hdr.sgml names a strict subset of the page's filers
    (TWO[:1], (CIK, CIK2)),  # a strict superset
    (TWO, (CIK2,)),          # an overlapping other subset
])
def test_a_hdr_sgml_whose_filers_are_not_exactly_the_pages_is_refused(ih_filers, hdr_ciks) -> None:
    with pytest.raises(EC.HeaderError, match="filers"):
        _try(_empty_ih(filers=ih_filers), _hdr(ciks=hdr_ciks))
    _, g = _try(_empty_ih(filers=TWO), _hdr(ciks=(CIK2, CIK)))  # the same set, in any order, is read
    assert g.fetched.row["filer_ciks"] == [CIK, CIK2]


def test_an_index_headers_page_with_no_acceptance_tag_stays_v3s_failure() -> None:
    page = _empty_ih().replace(b"<ACCEPTANCE-DATETIME>\n", b"", 1)  # the SGML header has no tag at all
    assert b"<ACCEPTANCE-DATETIME>" not in page
    assert V4.empty_acceptance(page, ACC) is None
    pages = {V4.index_headers_url(ACC, CIK): page, V3.hdr_url(ACC, CIK): _hdr()}
    sec = FakeSEC(pages)
    with pytest.raises(EC.HeaderError, match="no ACCEPTANCE-DATETIME"):
        _get(V4, sec, ACC, CIK, "")
    assert sec.asked == [V4.index_headers_url(ACC, CIK)]  # absent is not empty: no .hdr.sgml


@pytest.mark.parametrize(("docs", "primary", "status"), [
    (((None, 1, "d1.htm"),), "d1.htm", "OK"),                       # the same file
    (((None, 1, "d1.htm"),), "xslF1X01/d1.htm", "OK"),              # an xsl rendering of the same file
    (((None, 1, "d1.paper"),), "d1.paper", "PAPER"),                # both paper
    (((None, 1, "d1.htm"),), "d2.htm", None),                       # another file
    (((None, 1, "d1.htm"),), "", None),                             # the full submission .txt
    ((("EX-99", 1, "x.htm"), ("EX-99", 2, "y.htm")), "", None),     # the page names none (no sequence 1 of the form)
    (((None, 1, "d1.htm"),), "d1.paper", None),                     # paper on one side only
])
def test_the_document_read_must_be_the_one_the_page_names(docs, primary: str, status: str | None) -> None:
    ih = _empty_ih(form="8-A12B", documents=docs)
    served = {DOC_URL + "d1.htm": b"<html>8-A</html>", DOC_URL + f"{ACC}.txt": b"<txt/>", DOC_URL + "d2.htm": b"x"}
    if status is None:
        pages = {V4.index_headers_url(ACC, CIK): ih, V3.hdr_url(ACC, CIK): _hdr(form="8-A12B")} | served
        sec = FakeSEC(pages)
        with pytest.raises(EC.HeaderError, match="primary document"):
            _get(V4, sec, ACC, CIK, primary)
        assert sec.asked == [V4.index_headers_url(ACC, CIK)]  # refused before any request
    else:
        _, g = _try(ih, _hdr(form="8-A12B"), primary, served)
        assert g.basis == V4.EMPTY_ACCEPTANCE and g.fetched.document_status == status


def test_a_form_whose_document_is_not_read_needs_no_document_agreement() -> None:
    _, g = _try(_empty_ih(form="15-12B"), _hdr(form="15-12B"), "other.htm")
    assert g.fetched.document_status == "NONE"


def test_a_missing_hdr_sgml_is_a_fetch_failure() -> None:
    with pytest.raises(FileNotFoundError):
        _try(_empty_ih(), None)


def test_empty_acceptance_reads_only_a_page_whose_one_defect_is_the_empty_value() -> None:
    assert V4.empty_acceptance(_empty_ih(), ACC).form == "15-12B"
    assert V4.empty_acceptance(index_headers(ACC, "15-12B", T, filers=[(CIK, "ALFA", "[4911]")]), ACC) is None
    assert V4.empty_acceptance(_empty_ih(b"2018"), ACC) is None
    assert V4.empty_acceptance(_empty_ih(), "0000999002-18-000001") is None
    assert V4.empty_acceptance(b"<html>no header</html>", ACC) is None


# ------------------------------------------------------------------------------------------- --retry-of


def _run(root: Path, run_id: str, version: str, **start) -> None:
    with ST.RunLog(root, VH.PRODUCER, version, run_id) as log:
        log.write("run_start", mode="load", company_list="2026-12-16", until="2026-12-16", **start)
        log.write("run_end", mode="load", status="PARTIAL", incomplete_ciks=["0000733269", "0000357020"])


def test_retry_of_admits_the_v3_retry_run(tmp_path) -> None:
    _run(tmp_path, "v2-full", VH.PRODUCER_VERSION)
    _run(tmp_path, "v3-retry", V3.PRODUCER_VERSION, retry_of="v2-full")
    (start,) = [r for r in ST.read_records(tmp_path, VH.PRODUCER, ["run_start"]) if r["run_id"] == "v3-retry"]
    assert start["producer_version"] == V3.PRODUCER_VERSION and start["retry_of"] == "v2-full"
    got = V3.retry_ciks(tmp_path, "v3-retry", company_list_session=datetime(2026, 12, 16).date(),
                        until=datetime(2026, 12, 16).date())
    assert got == ["0000357020", "0000733269"]


def test_the_command_refuses_a_limit_below_one(tmp_path) -> None:
    with pytest.raises(SystemExit):
        V4.main(["load", "--company-list", "2026-12-16", "--until", "2026-12-16", "--limit", "0"], root=tmp_path)
