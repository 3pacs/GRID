"""The forward EDGAR collector v2's pure parts (GRID #1129, #1130; ``ingestion/d1_forward/edgar_collector_v2.py``).

v2 adds one path to the frozen v1: an ``-index-headers.html`` page whose ``<ACCEPTANCE-DATETIME>`` value is empty,
its instant read from the filing's ``.hdr.sgml``. The fixtures are EDGAR's pages as served: the five 2018-10-01
filings of ``tests/fixtures/d1_venue_history_v4`` (every page of that morning has an empty value), and three filled
filings of ``tests/fixtures/d1_edgar_collector_v2`` (the filled 2018-10-01 neighbour and two current 8-Ks). These
tests show that v2 reads the five at EDGAR's own instant, that wherever v1 returns a row v2 returns exactly v1's row,
bytes and requests, and that v1's and v2's polls read as one stream under ruling (c). No database and no network.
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

from analysis import d1_forward_rules as R
from analysis import d1_selection as S
from ingestion import edgar_acceptance_backfill as EAB
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import edgar_collector_v2 as C2
from ingestion.d1_forward import qualified_versions as QV
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import venue_history as VH
from ingestion.d1_forward import venue_history_v4 as V4
from tests.d1_forward_support import COVER_8K_NYSE, FORM25_NYSE, FakeSEC, index_headers
from tests.test_d1_forward_venue_history_v3 import FIX2, MAN2, _pages
from tests.test_d1_forward_venue_history_v4 import FIX4, MAN4

NOW = datetime(2026, 12, 18, tzinfo=UTC)
FIXC = Path(__file__).parent / "fixtures" / "d1_edgar_collector_v2"
MANC = json.loads((FIXC / "manifest.json").read_text(encoding="utf-8"))
EMPTY_ACCS = sorted(MAN4["submissions"])


def _now() -> datetime:
    return NOW


def _cik_of(url: str) -> str:
    return url.split("/Archives/edgar/data/", 1)[1].split("/", 1)[0].zfill(10)


def _ih_url(man: dict, acc: str) -> str:
    return next(p["url"] for p in man["pages"] if p["url"].endswith(f"/{acc}-index-headers.html"))


def _outcome(mod, pages: dict[str, bytes], acc: str, cik: str) -> tuple[object, list[str]]:
    """What ``mod.fetch_filing`` makes of one filing: (its ``Fetched``, or the exception's type and text), and the
    URLs it asked for, in order."""
    sec = FakeSEC(pages)
    try:
        got: object = mod.fetch_filing(sec, acc, cik, _now)
    except Exception as exc:  # noqa: BLE001 - the outcome under comparison
        got = (type(exc).__name__, str(exc))
    return got, sec.asked


# ------------------------------------------------------------------------------------- the version and its code


def test_it_is_a_new_version_on_v1s_record_lock_and_mark_with_v1s_code_list_plus_its_own_file() -> None:
    assert C2.PRODUCER_VERSION == "d1-edgar-collector-v2" != EC.PRODUCER_VERSION
    assert C2.PRODUCER == EC.PRODUCER == "edgar_collector"  # one run record, one run lock, one state.json
    assert C2.STORE == EC.STORE and C2.ET is EC.ET
    assert C2.CODE == ("ingestion/d1_forward/edgar_collector_v2.py", *EC.CODE)
    assert Path(C2.__file__).as_posix().endswith(C2.CODE[0])
    assert len(set(C2.CODE)) == len(C2.CODE)


def test_each_basis_label_is_pinned_and_means_what_the_venue_loads_label_means() -> None:
    """The ``fetched`` lines' basis labels, as literals (a renamed label would silently split the run record), and
    the same strings the venue loads write for the same two readings."""
    assert (C2.INDEX_HEADERS, C2.EMPTY_ACCEPTANCE, C2.HEADER) == (
        "index-headers", "hdr.sgml/empty-index-acceptance", "hdr.sgml")
    assert (C2.INDEX_HEADERS, C2.EMPTY_ACCEPTANCE, C2.HEADER) == (VH.INDEX_HEADERS, V4.EMPTY_ACCEPTANCE, VH.HEADER)
    assert C2.HDR_URL == EAB.HEADER_URL


def test_no_qualified_file_changes_and_no_other_entry_names_v2() -> None:
    record = QV.load()
    assert QV.mismatches(record) == []  # every recorded hash, v1's file and edgar_acceptance_backfill.py included
    others = [e for e in record["entries"] if e["version"] != C2.PRODUCER_VERSION]
    assert "ingestion/d1_forward/edgar_collector_v2.py" not in json.dumps(others)


# ---------------------------------------------------------- v2's copies of v1's code: pinned, not hand-diffed


class _Bare(ast.NodeTransformer):
    """``EC.name`` reads as the bare ``name`` (v1's own code writes it bare)."""

    def visit_Attribute(self, node: ast.Attribute) -> ast.AST:
        self.generic_visit(node)
        if isinstance(node.value, ast.Name) and node.value.id == "EC":
            return ast.copy_location(ast.Name(node.attr, node.ctx), node)
        return node


def _tree(fn) -> ast.FunctionDef:
    f = ast.parse(textwrap.dedent(inspect.getsource(fn))).body[0]
    assert isinstance(f, ast.FunctionDef)
    return f


def _code(fn) -> list[str]:
    """``fn`` without its docstring or comments, renamed ``_``, ``EC.`` prefixes dropped."""
    f = _tree(fn)
    first = f.body[0]
    if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) and isinstance(first.value.value, str):
        f.body = f.body[1:]
    f.name = "_"
    return ast.unparse(_Bare().visit(f)).splitlines()


def _diff(v1_fn, v2_fn) -> list[str]:
    return [ln for ln in difflib.unified_diff(_code(v1_fn), _code(v2_fn), lineterm="", n=0)
            if ln[:1] in "+-" and ln[:3] not in ("---", "+++")]


def _rebound(v2_fn) -> list[str]:
    """The global names ``v2_fn`` writes bare that resolve in v2 to something other than v1's object."""
    f = _tree(v2_fn)
    local = {a.arg for a in ast.walk(f) if isinstance(a, ast.arg)}
    local |= {n.id for n in ast.walk(f) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)}
    local |= {n.name for n in ast.walk(f) if isinstance(n, (ast.FunctionDef, ast.ExceptHandler)) and n.name}
    local |= {a.asname or a.name for n in ast.walk(f) if isinstance(n, (ast.Import, ast.ImportFrom)) for a in n.names}
    bare = {n.id for n in ast.walk(f) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)} - local - {"EC"}
    return sorted(n for n in bare if not hasattr(builtins, n) and getattr(C2, n) is not getattr(EC, n, None))


_FETCHED = [
    ("-            log.write('fetched', accession=acc, form=f.row['form'], index_sha256=f.index_sha256, "
     "document_sha256=f.document_sha256, document_status=f.document_status, retrieved_at=_iso(f.row['retrieved_at']), "
     "acceptance_utc=_iso(f.row['acceptance_utc']))"),
    ("+            log.write('fetched', accession=acc, form=f.row['form'], index_sha256=f.index_sha256, "
     "document_sha256=f.document_sha256, document_status=f.document_status, retrieved_at=_iso(f.row['retrieved_at']), "
     "acceptance_utc=_iso(f.row['acceptance_utc']), basis=basis(f), hdr_sha256=hashlib.sha256(f.raw[HEADER])."
     "hexdigest() if HEADER in f.raw else None)"),
]
#: (v1's function, v2's copy, v2's lines against v1's, the names v2 rebinds). Docstrings are not pinned.
COPIES = [
    (EC.collect, C2.collect, _FETCHED, ["HEADER", "basis", "fetch_filing"]),
    (EC._start, C2._start, [], ["CODE"]),
    (EC.poll, C2.poll, [], ["PRODUCER_VERSION", "_start", "collect"]),
    (EC.reconcile, C2.reconcile, [], ["PRODUCER_VERSION", "_start", "collect"]),
    (EC.main, C2.main, [
        ("-    ap = argparse.ArgumentParser(prog='python -m ingestion.d1_forward.edgar_collector', "
         "description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)"),
        ("+    ap = argparse.ArgumentParser(prog='python -m ingestion.d1_forward.edgar_collector_v2', "
         "description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)"),
    ], ["poll", "reconcile"]),
]


@pytest.mark.parametrize(("v1_fn", "v2_fn", "lines", "rebound"), COPIES, ids=[c[1].__name__ for c in COPIES])
def test_each_copy_of_v1s_code_differs_from_v1_only_as_pinned(v1_fn, v2_fn, lines: list[str],
                                                              rebound: list[str]) -> None:
    """v2's copies of v1's functions: their code against v1's (a change to either side fails here), and the names
    that resolve to v2's own objects. Every other name is v1's object (``EC.x`` or the same import)."""
    assert _diff(v1_fn, v2_fn) == lines
    assert _rebound(v2_fn) == rebound


def test_the_copies_are_every_v2_function_that_shares_a_name_with_v1() -> None:
    def functions(mod) -> set[str]:
        return {n for n, o in vars(mod).items() if inspect.isfunction(o) and o.__module__ == mod.__name__}

    # fetch_filing wraps v1's (it calls EC.fetch_filing first, on every filing).
    assert functions(C2) & functions(EC) == {c[1].__name__ for c in COPIES} | {"fetch_filing"}
    assert "return EC.fetch_filing(keep, accession, cik, now)" in inspect.getsource(C2.fetch_filing)
    assert "EC.session_status(root, args.session)" in inspect.getsource(C2.main)  # status reads v1's and v2's polls


def _document_block(fn) -> str:
    """The one statement of ``fn`` that reads the primary document: the ``if`` on ``UNREAD_FORMS`` and
    ``BREAK_FORMS``, ``EC.`` prefixes dropped."""
    blocks = [n for n in ast.walk(_tree(fn)) if isinstance(n, ast.If) and "UNREAD_FORMS" in ast.unparse(n.test)]
    assert len(blocks) == 1
    return ast.unparse(_Bare().visit(blocks[0]))


def test_the_empty_paths_document_block_is_v1s() -> None:
    """Review note 1 of #1806: the empty path reads the primary document with a copy of v1's statement (the
    ``.paper``, no-document, plain-name and not-found branches, and no document for ``UNREAD_FORMS`` or a break).
    Pinned to v1's, so a change to either side fails here; the shapes below test it against v1's row as well."""
    assert _document_block(C2.fetch_from_empty_acceptance) == _document_block(EC.fetch_filing)
    assert "prim = hdr.primary()" in _document_block(EC.fetch_filing)


def test_empty_acceptance_is_the_venue_load_v4s_own_reading() -> None:
    """The page test is v4's (qualified with the venue load): the same code, the same tag and stand-in."""
    assert _code(C2.empty_acceptance) == _code(V4.empty_acceptance)
    assert (C2._TAG, C2._STAND_IN) == (V4._TAG, V4._STAND_IN) == ("ACCEPTANCE-DATETIME", "19700101000000")


def test_the_hdr_filers_are_read_as_v1_reads_the_page_filers() -> None:
    pages = _pages(MAN4, FIX4) | _pages(MANC, FIXC)
    n = 0
    for url, raw in pages.items():
        if url.endswith("-index-headers.html"):
            acc = url.rsplit("/", 1)[1].removesuffix("-index-headers.html")
            sgml = EC._SGML.search(raw.decode("latin-1")).group(1)
            ih = C2.empty_acceptance(raw, acc) or EC.parse_index_headers(raw, acc)
            assert C2._filers(sgml) == ih.filer_ciks
            n += 1
    assert n == 8


# ------------------------------------------------------------------------------- 2018-10-01 pages, as EDGAR serves them


def test_the_fixtures_are_the_five_empty_pages_and_three_filled_real_filings() -> None:
    assert EMPTY_ACCS == ["0001193125-18-288458", "0001193125-18-288461", "0001193125-18-288466",
                          "0001193125-18-288550", "0001354457-18-000390"]
    assert {s["form"] for s in MAN4["submissions"].values()} <= EC.FORMS  # each is a form v1 collects
    pages = _pages(MANC, FIXC)  # each file's sha256 is its manifest entry
    assert MANC["cases"][0]["accession"] == "0001354457-18-000391"  # the filled neighbour, 16:54 ET
    assert len([u for u in pages if u.endswith("-index-headers.html")]) == 3
    assert all(p["status"] == 200 for p in MANC["pages"])


@pytest.mark.parametrize("acc", EMPTY_ACCS)
def test_v1_refuses_these_pages_for_the_empty_value(acc: str) -> None:
    pages = _pages(MAN4, FIX4)
    url = _ih_url(MAN4, acc)
    with pytest.raises(EC.HeaderError, match="time data ''"):
        EC.fetch_filing(FakeSEC(pages), acc, _cik_of(url), _now)


#: The venue rule's reading of each (``cover_12b``), as the venue load v4 stores them.
KINDS = {"0001193125-18-288458": "REG", "0001193125-18-288461": "BREAK", "0001193125-18-288466": "BREAK",
         "0001193125-18-288550": "NONE", "0001354457-18-000390": "REM"}


@pytest.mark.parametrize("acc", EMPTY_ACCS)
def test_v2_reads_them_at_edgars_own_instant_and_otherwise_exactly_as_v1_reads_the_page(acc: str) -> None:
    pages = _pages(MAN4, FIX4)
    url = _ih_url(MAN4, acc)
    cik = _cik_of(url)
    hdr_url = C2.header_url(acc, cik)
    sec = FakeSEC(pages)
    f = C2.fetch_filing(sec, acc, cik, _now)
    row = f.row
    # EDGAR's own instant: the submissions API's acceptanceDateTime, and the .hdr.sgml's wall time by EAB's own test
    api = datetime.fromisoformat(MAN4["submissions"][acc]["acceptanceDateTime"])
    naive = EAB.parse_header_acceptance(EC._SGML.search(pages[hdr_url].decode("latin-1")).group(1))
    assert row["acceptance_utc"] == api and EAB._header_matches(naive, api)
    # each page asked for once: the index-headers page (v1's request, reused), the .hdr.sgml, then the document
    doc = [u for u in sec.asked if u not in (url, hdr_url)]
    assert sec.asked == [url, hdr_url, *doc] and len(doc) == (1 if f.document_status == "OK" else 0)
    assert C2.basis(f) == C2.EMPTY_ACCEPTANCE and set(f.raw) == {"index-headers.html", "hdr.sgml"} | (
        {"document"} if doc else set())
    body = pages[url] + pages[hdr_url] + (pages[doc[0]] if doc else b"")
    assert row["body_sha256"] == hashlib.sha256(body).hexdigest() and row["source_url"] == url
    assert f.index_sha256 == hashlib.sha256(pages[url]).hexdigest()
    # everything else is v1's reading of the same page with the instant written in
    stamp = naive.strftime("%Y%m%d%H%M%S").encode()
    filled = pages[url].replace(b"<ACCEPTANCE-DATETIME>\n", b"<ACCEPTANCE-DATETIME>" + stamp + b"\n", 1)
    v1 = EC.fetch_filing(FakeSEC(pages | {url: filled}), acc, cik, _now).row
    assert {k: v for k, v in row.items() if k != "body_sha256"} == {k: v for k, v in v1.items() if k != "body_sha256"}
    assert row["cover_12b"]["kind"] == KINDS[acc] and row["form"] == MAN4["submissions"][acc]["form"]


def test_the_venue_rule_reads_each_document_at_the_hdr_sgmls_instant_never_the_stand_in(monkeypatch) -> None:
    """The venue reading's output holds no instant, so this pins what the rule is given."""
    seen: list[tuple[str, datetime]] = []
    real = EC.venue_reading

    def spy(form: str, accepted: datetime, document: bytes | None, status: str) -> dict | None:
        seen.append((form, accepted))
        return real(form, accepted, document, status)

    monkeypatch.setattr(EC, "venue_reading", spy)
    pages = _pages(MAN4, FIX4)
    for acc in EMPTY_ACCS:
        C2.fetch_filing(FakeSEC(pages), acc, _cik_of(_ih_url(MAN4, acc)), _now)
    assert seen == [(MAN4["submissions"][a]["form"], datetime.fromisoformat(MAN4["submissions"][a][
        "acceptanceDateTime"])) for a in EMPTY_ACCS]


# -------------------------------------------------------------------- where v1 returns a row, v2 is v1 exactly


@pytest.mark.parametrize("acc", [c["accession"] for c in MANC["cases"]] + [
    a for a in MAN2["submissions"] if any(p["url"].endswith(f"/{a}-index-headers.html") for p in MAN2["pages"])])
def test_on_real_filled_pages_v2_is_v1_byte_for_byte(acc: str) -> None:
    pages = _pages(MANC, FIXC) | _pages(MAN2, FIX2)
    man = MANC if any(c["accession"] == acc for c in MANC["cases"]) else MAN2
    cik = _cik_of(_ih_url(man, acc))
    a, asked_a = _outcome(EC, pages, acc, cik)
    b, asked_b = _outcome(C2, pages, acc, cik)
    assert a == b and asked_a == asked_b  # the same row, hashes, raw bytes and requests; or the same refusal
    if man is MANC:
        assert isinstance(b, EC.Fetched) and C2.basis(b) == C2.INDEX_HEADERS


ACC = "0000999001-18-000001"
CIK = "0000999001"
CIK2 = "0000999002"
CIK3 = "0000999003"
T = datetime(2018, 10, 1, 6, 5, 4)
BASE = f"https://www.sec.gov/Archives/edgar/data/{int(CIK)}/{ACC.replace('-', '')}/"
IH_URL = C2.index_headers_url(ACC, CIK)
HDR_URL = C2.header_url(ACC, CIK)


def _page(stamp: bytes | None = None, *, form: str = "8-K", filers=((CIK, "ALFA", "[4911]"),), subjects=(),
          filed_by=(), items=("2.02",), documents=((None, 1, "d1.htm"),)) -> bytes:
    """A synthetic index-headers page; ``stamp`` replaces the SGML acceptance value (None keeps it filled)."""
    docs = [(form if t is None else t, n, f) for t, n, f in documents]
    page = index_headers(ACC, form, T, filers=list(filers), subjects=list(subjects), filed_by=list(filed_by),
                         items=list(items), documents=docs)
    if stamp is None:
        return page
    return page.replace(b"<ACCEPTANCE-DATETIME>20181001060504\n", b"<ACCEPTANCE-DATETIME>" + stamp + b"\n", 1)


SERVED = {BASE + "d1.htm": COVER_8K_NYSE, BASE + "f25.htm": FORM25_NYSE}

FILLED = {
    "8-K, items, filer and subject": _page(subjects=((CIK2, "BETA", "[1311]"),), items=("2.02", "9.01")),
    "8-K/A, read by no rule": _page(form="8-K/A"),
    "25-NSE filed by an exchange": _page(form="25-NSE", filed_by=((CIK3, "NYSE", None),), items=(),
                                         documents=((None, 1, "f25.htm"),)),
    "15-12B, a break": _page(form="15-12B", items=()),
    "8-A12B on paper": _page(form="8-A12B", items=(), documents=((None, 1, "x.paper"),)),
    "10-K whose document is missing": _page(form="10-K", items=(), documents=((None, 1, "gone.htm"),)),
    "8-K with no document": _page(documents=()),
    "a form v1 does not collect": _page(form="424B2", items=()),
    "a primary document name that is not plain": _page(documents=((None, 1, "a b.htm"),)),
    "a malformed acceptance, not empty": _page(b"2018"),
    "no acceptance tag": _page().replace(b"<ACCEPTANCE-DATETIME>20181001060504\n", b"", 1),
    "two empty acceptance tags": _page(b"\n<ACCEPTANCE-DATETIME>"),
    "an item that is not an EDGAR item": _page(items=("2.2",)),
}


@pytest.mark.parametrize("ih", list(FILLED.values()), ids=list(FILLED))
def test_on_synthetic_pages_v2_is_v1_and_never_asks_for_a_hdr_sgml(ih: bytes) -> None:
    pages = {IH_URL: ih, HDR_URL: _hdr()} | SERVED
    a, asked_a = _outcome(EC, pages, ACC, CIK)
    b, asked_b = _outcome(C2, pages, ACC, CIK)
    assert a == b and asked_a == asked_b and HDR_URL not in asked_b


# ------------------------------------------------------------------------------------- the empty path, synthetic


def _hdr(stamp: str | None = "20181001060504", *, acc: str = ACC, form: str = "8-K", filers=(CIK,), subjects=(),
         filed_by=(), items=("2.02",), count: str | None = "1", acc_tags: int = 1) -> bytes:
    lines = [f"<SEC-HEADER>{acc}.hdr.sgml : 20181001"]
    lines += [f"<ACCEPTANCE-DATETIME>{stamp}"] * (acc_tags if stamp is not None else 0)
    lines += [f"<ACCESSION-NUMBER>{acc}", f"<TYPE>{form}"]
    lines += [f"<PUBLIC-DOCUMENT-COUNT>{count}"] if count is not None else []
    lines += [f"<ITEMS>{i}" for i in items] + ["<FILING-DATE>20181001"]
    for blk, ciks in (("FILER", filers), ("SUBJECT-COMPANY", subjects), ("FILED-BY", filed_by)):
        for c in ciks:
            lines += [f"<{blk}>", "<COMPANY-DATA>", f"<CIK>{c}", "<ASSIGNED-SIC>4911", "</COMPANY-DATA>", f"</{blk}>"]
    lines.append("</SEC-HEADER>")
    return ("\n".join(lines) + "\n").encode()


def _try(ih: bytes, hdr: bytes | None) -> tuple[FakeSEC, object]:
    sec = FakeSEC({IH_URL: ih} | ({HDR_URL: hdr} if hdr is not None else {}) | SERVED)
    try:
        return sec, C2.fetch_filing(sec, ACC, CIK, _now)
    except Exception as exc:  # noqa: BLE001 - the outcome under test
        return sec, exc


#: Every page shape v1 reads (review note 1 of #1806): the empty path must read the document as v1 does on each.
SHAPES = {
    "8-K, items, filer and subject": {"subjects": ((CIK2, "BETA", "[1311]"),), "items": ("2.02", "9.01")},
    "8-K/A, read by no rule": {"form": "8-K/A"},
    "25-NSE filed by an exchange": {"form": "25-NSE", "filed_by": ((CIK3, "NYSE", None),), "items": (),
                                    "documents": ((None, 1, "f25.htm"),)},
    "15-12B, a break": {"form": "15-12B", "items": ()},
    "8-A12B on paper": {"form": "8-A12B", "items": (), "documents": ((None, 1, "x.paper"),)},
    "10-K whose document is missing": {"form": "10-K", "items": (), "documents": ((None, 1, "gone.htm"),)},
    "8-K with no document": {"documents": ()},
    "8-K whose primary document is not sequence 1": {"documents": (("EX-99.1", 1, "ex.htm"), (None, 2, "d1.htm"))},
}


@pytest.mark.parametrize("shape", list(SHAPES.values()), ids=list(SHAPES))
def test_on_every_shape_v1_reads_the_empty_path_reads_the_document_as_v1_does(shape: dict) -> None:
    """The empty path against v1 on the same page filled in: the same row (but for the hash, which also covers the
    .hdr.sgml), the same document reading and status, and v1's requests with the .hdr.sgml after the page."""
    kw = {"form": "8-K", "filers": ((CIK, "ALFA", "[4911]"),), "subjects": (), "filed_by": (), "items": ("2.02",),
          "documents": ((None, 1, "d1.htm"),)} | shape
    v1_sec = FakeSEC({IH_URL: _page(**kw)} | SERVED)
    v1 = EC.fetch_filing(v1_sec, ACC, CIK, _now)
    hb = _hdr(form=kw["form"], filers=tuple(c for c, _, _ in kw["filers"]),
              subjects=tuple(c for c, _, _ in kw["subjects"]), filed_by=tuple(c for c, _, _ in kw["filed_by"]),
              items=kw["items"])
    sec, f = _try(_page(b"", **kw), hb)
    assert isinstance(f, EC.Fetched) and C2.basis(f) == C2.EMPTY_ACCEPTANCE
    assert {k: v for k, v in f.row.items() if k != "body_sha256"} == {k: v for k, v in v1.row.items()
                                                                      if k != "body_sha256"}
    assert (f.document_status, f.document_sha256) == (v1.document_status, v1.document_sha256)
    assert {k: v for k, v in f.raw.items() if k not in ("hdr.sgml", "index-headers.html")} == {
        k: v for k, v in v1.raw.items() if k != "index-headers.html"}
    assert sec.asked == [IH_URL, HDR_URL, *v1_sec.asked[1:]]


def test_a_synthetic_empty_value_is_read_from_the_hdr_sgml() -> None:
    ih, hb = _page(b""), _hdr()
    sec, f = _try(ih, hb)
    assert isinstance(f, EC.Fetched) and C2.basis(f) == C2.EMPTY_ACCEPTANCE
    assert f.row["acceptance_utc"] == datetime(2018, 10, 1, 10, 5, 4, tzinfo=UTC)  # 06:05:04 EDT
    assert sec.asked == [IH_URL, HDR_URL, BASE + "d1.htm"]
    assert f.row["body_sha256"] == hashlib.sha256(ih + hb + COVER_8K_NYSE).hexdigest()
    assert f.row["items"] == ["2.02"] and f.row["filer_sic"] == {CIK: "4911"} and f.document_status == "OK"
    assert f.row["cover_12b"]["exchanges"] == ["NYSE"] and f.row["source_url"] == IH_URL


@pytest.mark.parametrize(("ih", "hdr"), [
    (_page(b"", subjects=((CIK2, "BETA", None),)), _hdr(filers=(CIK2,), subjects=(CIK,))),  # the same set, reordered
    (_page(b"", form="25-NSE", items=(), filed_by=((CIK3, "NYSE", None),), documents=((None, 1, "f25.htm"),)),
     _hdr(form="25-NSE", items=(), filed_by=(CIK3,))),  # FILED-BY is not a filer, on either page
    (_page(b"", form="15-12B", items=()), _hdr(form="15-12B", items=())),  # a break: no document
])
def test_the_same_filing_described_in_another_order_or_with_a_filed_by_block_is_read(ih: bytes, hdr: bytes) -> None:
    _, f = _try(ih, hdr)
    assert isinstance(f, EC.Fetched) and C2.basis(f) == C2.EMPTY_ACCEPTANCE


@pytest.mark.parametrize(("hdr", "why"), [
    (_hdr(""), "no single full ACCEPTANCE-DATETIME"),              # empty there too
    (_hdr(None), "no single full ACCEPTANCE-DATETIME"),            # absent: never a date-only instant
    (_hdr("2018"), "no single full ACCEPTANCE-DATETIME"),          # malformed
    (_hdr("201810010605041"), "no single full ACCEPTANCE-DATETIME"),  # fifteen digits
    (_hdr(acc_tags=2), "no single full ACCEPTANCE-DATETIME"),      # two values
    (_hdr(acc="0000999001-18-000002"), "not accession"),           # another filing's header
    (_hdr(form="8-K/A"), "does not name form 8-K alone"),          # another form
    (_hdr().replace(b"<TYPE>8-K\n", b"<TYPE>8-K\n<TYPE>8-K/A\n", 1), "does not name form 8-K alone"),  # two forms
    (_hdr("2018100106051"), "no single full ACCEPTANCE-DATETIME"),  # thirteen digits
    (_hdr(filers=(CIK2,)), "filers"),                              # other filers
    (_hdr(filers=(CIK, CIK2)), "filers"),                          # a strict superset
    (_hdr(items=("2.02", "9.01")), "ITEMS"),                       # other Items
    (_hdr(items=()), "ITEMS"),                                     # no Items
    (_hdr(count="2"), "PUBLIC-DOCUMENT-COUNT"),                    # another document count
    (_hdr(count=None), "PUBLIC-DOCUMENT-COUNT"),                   # no document count
    (b"<HTML>not a header</HTML>", "no SGML header"),              # not an SGML header
])
def test_a_hdr_sgml_that_does_not_describe_the_same_filing_is_refused_before_the_document(hdr: bytes,
                                                                                          why: str) -> None:
    sec, got = _try(_page(b""), hdr)
    assert isinstance(got, EC.HeaderError) and why in str(got)
    assert sec.asked == [IH_URL, HDR_URL]  # no document is asked for


@pytest.mark.parametrize(("page_filers", "hdr_filers"), [
    ((CIK, CIK2), (CIK,)),          # a strict subset
    ((CIK,), (CIK, CIK2)),          # a strict superset
    ((CIK, CIK2), (CIK, CIK3)),     # overlapping
])
def test_the_filers_must_be_exactly_the_pages(page_filers: tuple, hdr_filers: tuple) -> None:
    ih = _page(b"", filers=[(c, f"N{c}", "[4911]") for c in page_filers])
    sec, got = _try(ih, _hdr(filers=hdr_filers))
    assert isinstance(got, EC.HeaderError) and "filers" in str(got) and sec.asked == [IH_URL, HDR_URL]


def test_a_page_count_that_is_twice_stated_must_be_once_stated_on_the_hdr_too() -> None:
    """Both pages naming the same two counts is still refused: the count must be one value."""
    two = _page(b"").replace(b"<PUBLIC-DOCUMENT-COUNT>1\n", b"<PUBLIC-DOCUMENT-COUNT>1\n<PUBLIC-DOCUMENT-COUNT>1\n", 1)
    hb = _hdr().replace(b"<PUBLIC-DOCUMENT-COUNT>1\n", b"<PUBLIC-DOCUMENT-COUNT>1\n<PUBLIC-DOCUMENT-COUNT>1\n", 1)
    _, got = _try(two, hb)
    assert isinstance(got, EC.HeaderError) and "one PUBLIC-DOCUMENT-COUNT" in str(got)


def test_a_missing_hdr_sgml_is_a_fetch_failure_and_a_missing_document_is_v1s_not_found() -> None:
    sec, got = _try(_page(b""), None)
    assert isinstance(got, FileNotFoundError) and sec.asked == [IH_URL, HDR_URL]
    gone = _page(b"", documents=((None, 1, "gone.htm"),))
    sec, f = _try(gone, _hdr())
    assert isinstance(f, EC.Fetched) and f.document_status == "NOT_FOUND" and f.row["cover_12b"]["kind"] == "NONE"
    assert sec.asked == [IH_URL, HDR_URL, BASE + "gone.htm"] and set(f.raw) == {"index-headers.html", "hdr.sgml"}


@pytest.mark.parametrize(("ih", "why"), [
    (_page(b"", form="424B2", items=()), "form 424B2 is not collected"),
    (_page(b"", documents=((None, 1, "a b.htm"),)), "not a plain file name"),
])
def test_v1s_other_refusals_hold_on_the_empty_path(ih: bytes, why: str) -> None:
    sec, got = _try(ih, _hdr(form="424B2", items=()) if b"424B2" in ih else _hdr())
    assert isinstance(got, EC.HeaderError) and why in str(got)
    assert HDR_URL not in sec.asked if "424B2" in why else sec.asked == [IH_URL, HDR_URL]


def test_a_blocked_fetch_stops_on_the_empty_path_too() -> None:
    sec = FakeSEC({IH_URL: _page(b""), HDR_URL: EAB.Blocked("HTTP 403")})
    with pytest.raises(EAB.Blocked):
        C2.fetch_filing(sec, ACC, CIK, _now)


@pytest.mark.parametrize(("raw", "readable"), [
    (_page(b""), True),
    (_page(), False),                                                       # filled: v1 reads it
    (_page().replace(b"<ACCEPTANCE-DATETIME>20181001060504\n", b"", 1), False),  # absent
    (_page(b" "), True),                                                    # blank reads as empty (v1 strips)
    (_page(b"", items=("2.2",)), False),                                    # another defect
    (b"<HTML>no header</HTML>", False),
])
def test_empty_acceptance_reads_only_a_page_whose_one_defect_is_the_empty_value(raw: bytes, readable: bool) -> None:
    got = C2.empty_acceptance(raw, ACC)
    assert (got is not None) == readable
    if got is not None:
        assert got.acceptance_utc == datetime(1970, 1, 1, 5, tzinfo=UTC)  # the stand-in, never stored


# ------------------------------------------------------------------------- ruling (c): v1 and v2, one stream


DAY = date(2027, 3, 2)  # a Tuesday; the previous session is Monday 2027-03-01


def _write(root: Path, version: str, run: str, start: tuple, end: tuple | None, status: str = "OK",
           cont: bool | None = True) -> None:
    """A poll's lines as ``poll`` writes them (``run_start``, ``coverage``, ``run_end``), under ``version``."""
    et = lambda *a: datetime(*a, tzinfo=S.ET).astimezone(UTC)
    with ST.RunLog(root, EC.PRODUCER, version, run, clock=lambda: et(*start)) as log:
        log.write("run_start", mode="poll", started_db=EC._iso(et(*start)))
        if cont is not None:
            log.write("coverage", continuous=cont)
        if end is not None:
            log.write("run_end", mode="poll", started_db=EC._iso(et(*start)), ended_db=EC._iso(et(*end)),
                      status=status, continuous=cont)


def _mixed(root: Path, *, v1_gap: bool = False, v2_gap: bool = False) -> None:
    v1, v2 = EC.PRODUCER_VERSION, C2.PRODUCER_VERSION
    _write(root, v1, "a", (2027, 3, 1, 16, 0), (2027, 3, 1, 16, 1))
    # v1 meets an empty acceptance: PARTIAL, its mark held before the filing, still gap-free
    _write(root, v1, "b", (2027, 3, 2, 12, 0), (2027, 3, 2, 12, 1), "PARTIAL", not v1_gap)
    # the units switch to v2: it reads back to v1's held mark and stores the filing
    _write(root, v2, "c", (2027, 3, 2, 12, 15), (2027, 3, 2, 12, 16), "OK", not v2_gap)
    _write(root, v2, "z", (2027, 3, 2, 19, 45), (2027, 3, 2, 19, 47))


def test_c_reads_v1s_and_v2s_polls_as_one_stream(tmp_path: Path, capsys) -> None:
    _mixed(tmp_path)
    recs = ST.read_records(tmp_path, EC.PRODUCER, ["run_start", "coverage", "run_end"])
    assert {r["producer_version"] for r in recs} == {EC.PRODUCER_VERSION, C2.PRODUCER_VERSION}
    polls = R.polls_from_records(recs)
    assert [(p.run_id, p.status, p.continuous) for p in polls] == [
        ("a", "OK", True), ("b", "PARTIAL", True), ("c", "OK", True), ("z", "OK", True)]
    got = EC.session_status(tmp_path, DAY)
    assert (got.status, got.closing_run_id) == (R.OK, "z")
    assert C2.main(["status", "--session", DAY.isoformat()], root=tmp_path) == 0
    assert json.loads(capsys.readouterr().out)["status"] == R.OK
    assert all(ST.verify_chain(p) == [] for p in (tmp_path / EC.PRODUCER).glob("runs-*.jsonl"))  # one chain


@pytest.mark.parametrize(("kw", "bad"), [({"v1_gap": True}, "b"), ({"v2_gap": True}, "c")])
def test_c_a_gap_of_either_version_fails_the_session(tmp_path: Path, kw: dict, bad: str) -> None:
    _mixed(tmp_path, **kw)
    got = EC.session_status(tmp_path, DAY)
    assert got.status == R.FAILED and bad in got.reason


def test_c_a_v2_poll_stopped_before_run_end_reads_stopped_like_v1s(tmp_path: Path) -> None:
    _mixed(tmp_path)
    _write(tmp_path, C2.PRODUCER_VERSION, "k", (2027, 3, 2, 18, 0), None, cont=False)
    polls = {p.run_id: p for p in R.polls_from_records(ST.read_records(tmp_path, EC.PRODUCER))}
    assert (polls["k"].status, polls["k"].continuous) == (R.STOPPED, False)
    assert EC.session_status(tmp_path, DAY).status == R.FAILED


def test_the_cli_refuses_an_unknown_command_and_verifies_the_shared_chain(tmp_path: Path, capsys) -> None:
    with pytest.raises(SystemExit):
        C2.main(["load"], root=tmp_path)
    _mixed(tmp_path)
    assert C2.main(["verify-records"], root=tmp_path) == 0
    assert json.loads(capsys.readouterr().out.splitlines()[-1]) == {"broken": {}}


def test_the_hdr_instant_follows_v1s_new_york_convention_across_the_clock_change() -> None:
    """Winter and summer wall times read as v1 reads its own page's instant."""
    for stamp, want in (("20181105093000", datetime(2018, 11, 5, 14, 30, tzinfo=UTC)),
                        ("20180702093000", datetime(2018, 7, 2, 13, 30, tzinfo=UTC))):
        ih = EC.parse_index_headers(_page(stamp.encode()), ACC)
        assert ih.acceptance_utc == want
        got = C2.hdr_acceptance(_hdr(stamp), ACC, C2.empty_acceptance(_page(b""), ACC), _page(b""))
        assert got == want
