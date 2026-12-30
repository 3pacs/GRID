"""The live 13F writer archives a stored row before it deletes or changes it.

It deletes a row only when a restatement dropped it.

``Cases`` runs here on SQLite and in ``tests/test_replace_13f_holdings_pg.py`` on
PostgreSQL with the migrations' own tables. The network is the fake EDGAR of
``tests/thirteenf_holdings_support.py``.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import pandas as pd
import pytest
from sqlalchemy import event, text

from ingestion.altdata import sec_13f_live as live
from tests import test_replace_13f_holdings as shared
from tests import thirteenf_holdings_support as s

FILER = live.Filer("fixture_alpha", s.CIK_ALPHA, s.ALPHA)
OTHER = live.Filer("fixture_beta", s.CIK_BETA, s.BETA)
REPORT, FILED = s.quarter_dates(0)
BEFORE, BEFORE_FILED = s.quarter_dates(1)
RESTATED = FILED + timedelta(days=5)

# Six positions; the restatement drops the last two.
BOOK = {f"FXBK{i}0010": (f"BOOK {i} CORP", 40_000 + i, 1_000 + i) for i in range(6)}
BOOK_TICKERS = {f"T{i}" for i in range(6)}
CUSIPS = {cusip: f"T{i}" for i, cusip in enumerate(BOOK)}
KEPT = dict(list(BOOK.items())[:4])
KEPT_TICKERS, DROPPED = {"T0", "T1", "T2", "T3"}, {"T4", "T5"}


def two_filers(monkeypatch) -> s.FakeEdgar:
    """An EDGAR with two filers that hold the same book in the same two quarters."""
    fake = s.FakeEdgar()
    for cik, name in ((s.CIK_ALPHA, "A"), (s.CIK_BETA, "B")):
        fake.add(cik, s.Filing(f"{name}-1", BEFORE_FILED, BEFORE, dict(BOOK)))
        fake.add(cik, s.Filing(f"{name}-0", FILED, REPORT, dict(BOOK)))
    monkeypatch.setattr(live.requests, "get", fake.get)
    monkeypatch.setattr(live.time, "sleep", lambda *_a: None)
    return fake


def restate(edgar, holdings: dict, *, accession: str = "A-0R", filed: date = RESTATED, kind: str = "RESTATEMENT",
            **knobs) -> None:
    edgar.add(s.CIK_ALPHA, s.Filing(accession, filed, REPORT, dict(holdings), form="13F-HR/A", amendment_type=kind,
                                    **knobs))


def ingest(engine, filer: live.Filer = FILER, cusips: dict[str, str] = CUSIPS, **kwargs) -> live.FilerResult:
    known = live.CusipTickerMap(data_dirs=[])
    known._map = dict(cusips)
    (result,) = live.SEC13FLiveIngestor(engine=engine, cusip_map=known, **kwargs).run(filers=[filer])
    return result


def rows(engine) -> list[dict]:
    return shared.table(engine)


def archive(engine) -> list[dict]:
    return shared.table(engine, "institutional_holdings_replaced", "row_id")


def deleted(engine) -> list[dict]:
    return [r for r in archive(engine) if r["change"] == "deleted"]


def tickers(engine, cik: str = s.CIK_ALPHA, report: date = REPORT) -> set[str]:
    return {r["ticker"] for r in rows(engine) if (r["cik"], r["report_date"]) == (cik, report.isoformat())}


def change(engine, sql: str, **params) -> None:
    shared.change(engine, sql, **params)


class Cases:
    """``engine`` holds the empty tables."""

    @pytest.fixture()
    def edgar(self, monkeypatch):
        return two_filers(monkeypatch)

    def test_dropped_rows_are_archived_then_deleted_and_nothing_else_changes(self, engine, edgar):
        ingest(engine)
        ingest(engine, OTHER)
        change(engine, "INSERT INTO institutional_holdings (cik, holder_name, ticker, cusip, report_date, filed_date, source) "
                       "VALUES (:c, 'Curated name', 'T5', 'FXBK50010', :r, :f, 'sec_13f_curated')",
               c=s.CIK_ALPHA, r=REPORT, f=FILED)
        before = rows(engine)
        restate(edgar, KEPT)
        result = ingest(engine)

        assert (result.status, result.withheld, result.rows_written, result.rows_removed) == ("ok", [], 4, 2)
        assert result.removed == [f"{REPORT}: 2 rows not in A-0R (T4, T5)"]
        after = {r["id"]: r for r in rows(engine)}
        gone = [r for r in before if r["id"] not in after]
        assert {(r["cik"], r["report_date"], r["source"], r["ticker"]) for r in gone} == {
            (s.CIK_ALPHA, REPORT.isoformat(), "sec_13f_live", t) for t in DROPPED}
        # The other filer, the other quarter and the other source are byte for byte as they were.
        touched = lambda r: (r["cik"], r["report_date"], r["source"]) == (s.CIK_ALPHA, REPORT.isoformat(), "sec_13f_live")  # noqa: E731
        assert [r for r in before if not touched(r)] == [r for r in after.values() if not touched(r)]
        assert {r["filed_date"] for r in after.values() if touched(r)} == {RESTATED.isoformat()}

        copies = archive(engine)
        as_it_was = lambda c: {k: c["row_id" if k == "id" else k] for k in gone[0]}  # noqa: E731
        assert [as_it_was(c) for c in copies if c["change"] == "deleted"] == gone                   # every field
        # The four rows that stay are now from the restatement: their old filing date is only in the archive.
        assert [as_it_was(c) for c in copies if c["change"] == "updated"] == [
            r for r in before if touched(r) and r["ticker"] in KEPT_TICKERS]
        assert len(copies) == 6 and result.rows_changed == 4
        assert len({c["run_id"] for c in copies}) == 1 and copies[0]["run_id"].startswith("13f-live-A-0R-")

        # The next run finds nothing left to do.
        again = rows(engine)
        assert ingest(engine).status == "up_to_date"
        assert rows(engine) == again and archive(engine) == copies

    def test_a_restatement_with_a_later_supplement_still_removes(self, engine, edgar):
        ingest(engine)
        restate(edgar, KEPT)
        restate(edgar, {"FXMORE010": ("MORE CORP", 90_000, 1_000)}, accession="A-0N", filed=RESTATED + timedelta(days=2),
                kind="NEW HOLDINGS")
        result = ingest(engine, cusips={**CUSIPS, "FXMORE010": "MORE"})
        assert (result.status, result.rows_removed) == ("ok", 2)
        assert tickers(engine) == {*KEPT_TICKERS, "MORE"}
        assert {c["ticker"] for c in deleted(engine)} == DROPPED

    @pytest.mark.parametrize(("holdings", "knobs", "reason"), [
        (KEPT, {"infotable": "truncated"}, "entry_count_mismatch"),
        (KEPT, {"infotable": "missing"}, "missing_infotable"),
        (KEPT, {"cover_report_date": BEFORE}, "report_date"),
        (KEPT, {"kind": "SOMETHING ELSE"}, "unknown_amendment_type"),
        (KEPT, {"confidential_omitted": True}, "confidential treatment"),
        ({}, {}, "no share line with a known ticker"),
        (dict(list(BOOK.items())[:2]), {}, "4 of 6 stored rows, too many to remove unseen"),
        # Another line of the same issuer that has no known ticker.
        ({**KEPT, "FXBK40999": ("BOOK 4 CORP", 40_004, 1_004)}, {}, "T4 may still be in it under another ticker"),
    ])
    def test_a_doubtful_restatement_deletes_nothing(self, engine, edgar, holdings, knobs, reason):
        ingest(engine)
        before = rows(engine)
        restate(edgar, holdings, **knobs)
        for _attempt in range(2):
            result = ingest(engine)
            assert (result.status, result.rows_removed) == ("withheld", 0)
            assert len(result.withheld) == 1 and reason in result.withheld[0]
            assert rows(engine) == before and archive(engine) == []

    @pytest.mark.parametrize("renamed", [{}, {"FXBK40010": "NEW4"}])
    def test_a_position_the_map_no_longer_names_is_not_a_dropped_one(self, engine, edgar, renamed):
        """The restatement still lists the CUSIP; only our CUSIP map changed."""
        ingest(engine)
        before = rows(engine)
        restate(edgar, BOOK)
        cusips = {c: t for c, t in CUSIPS.items() if t != "T4"}
        result = ingest(engine, cusips={**cusips, **renamed})
        assert "T4 may still be in it under another ticker" in result.withheld[0]
        assert rows(engine) == before and archive(engine) == []

    @pytest.mark.parametrize(("ticker", "column", "value", "reason"), [
        ("T4", "cusip", None, "may still be in it"),
        ("T4", "filed_date", None, "without a filing date"),
        ("T4", "filed_date", RESTATED + timedelta(days=1), "from a later filing than A-0R"),
        # T0 is in the restatement: the older filing must not overwrite a newer version.
        ("T0", "filed_date", None, "without a filing date"),
        ("T0", "filed_date", RESTATED + timedelta(days=1), "from a later filing than A-0R"),
    ])
    def test_a_row_the_restatement_may_not_cover_stays(self, engine, edgar, ticker, column, value, reason):
        ingest(engine)
        change(engine, f"UPDATE institutional_holdings SET {column} = :v WHERE ticker = :t AND report_date = :r",  # noqa: S608
               v=value, t=ticker, r=REPORT)
        before = rows(engine)
        restate(edgar, KEPT)
        assert reason in ingest(engine).withheld[0]
        assert rows(engine) == before and archive(engine) == []

    def test_a_dropped_row_newer_than_the_restatement_stays(self, engine, edgar):
        """The quarter stands under a later supplement, but the restatement is older than the row."""
        ingest(engine)
        change(engine, "UPDATE institutional_holdings SET filed_date = :v WHERE ticker = 'T4' AND report_date = :r",
               v=RESTATED + timedelta(days=1), r=REPORT)
        before = rows(engine)
        restate(edgar, KEPT)
        restate(edgar, {"FXMORE010": ("MORE CORP", 90_000, 1_000)}, accession="A-0N", filed=RESTATED + timedelta(days=2),
                kind="NEW HOLDINGS")
        assert "T4 may be from a filing after the restatement" in ingest(
            engine, cusips={**CUSIPS, "FXMORE010": "MORE"}).withheld[0]
        assert rows(engine) == before and archive(engine) == []

    @pytest.mark.parametrize(("cik", "source"), [(s.CIK_ALPHA, "sec_13f_curated"), (s.CIK_BETA, "sec_13f_live"), (None, None)])
    @pytest.mark.parametrize("seen_late", [False, True])
    def test_a_key_held_by_another_filer_or_source_keeps_the_quarter(
            self, engine, edgar, monkeypatch, cik, source, seen_late):
        """Same holder name, ticker and quarter. Late: the row shows up only at the upsert, after the deletes."""
        ingest(engine)
        change(engine, "INSERT INTO institutional_holdings (cik, holder_name, ticker, cusip, shares_held, report_date, "
                       "filed_date, source) VALUES (:c, :h, 'MORE', 'FXMORE010', 7, :r, :f, :src)",
               c=cik, h=s.ALPHA, r=REPORT, f=FILED, src=source)
        before = rows(engine)
        restate(edgar, {**KEPT, "FXMORE010": ("MORE CORP", 90_000, 1_000)})
        cusips = {**CUSIPS, "FXMORE010": "MORE"}
        if seen_late:
            monkeypatch.setattr(live, "HELD_ELSEWHERE_SQL", text(live.HELD_ELSEWHERE_SQL.text + " AND 1 = 0"))
        else:
            assert "another filer or source" in ingest(engine, cusips=cusips, dry_run=True).withheld[0]
        result = ingest(engine, cusips=cusips)
        assert (result.status, result.rows_removed) == ("withheld", 0)
        assert "another filer or source" in result.withheld[0]
        assert rows(engine) == before and archive(engine) == []

    def test_a_kept_quarter_does_not_stop_the_next_one(self, engine, edgar):
        """The older quarter's key is held by a curated row; the newer quarter is still written."""
        change(engine, "INSERT INTO institutional_holdings (cik, holder_name, ticker, report_date, source) "
                       "VALUES (:c, :h, 'T0', :r, 'sec_13f_curated')", c=s.CIK_ALPHA, h=s.ALPHA, r=BEFORE)
        result = ingest(engine)
        assert result.status == "ok" and len(result.withheld) == 1 and result.withheld[0].startswith(str(BEFORE))
        assert tickers(engine) == BOOK_TICKERS and tickers(engine, report=BEFORE) == {"T0"}

    def test_a_new_holdings_amendment_never_removes(self, engine, edgar):
        """A stored ticker that neither filing lists is not this amendment's doing."""
        ingest(engine)
        change(engine, "INSERT INTO institutional_holdings (cik, holder_name, ticker, cusip, report_date, filed_date, source) "
                       "VALUES (:c, :h, 'ODD', 'FXODD0010', :r, :f, 'sec_13f_live')", c=s.CIK_ALPHA, h=s.ALPHA, r=REPORT, f=FILED)
        before = rows(engine)
        restate(edgar, {"FXMORE010": ("MORE CORP", 90_000, 1_000)}, kind="NEW HOLDINGS")
        result = ingest(engine, cusips={**CUSIPS, "FXMORE010": "MORE"})
        assert "(ODD); the quarter does not stand on a restatement" in result.withheld[0]
        assert rows(engine) == before and archive(engine) == []

    def test_rows_under_another_holder_name_stay(self, engine, edgar):
        ingest(engine)
        change(engine, "UPDATE institutional_holdings SET holder_name = 'Old name'")
        before = rows(engine)
        restate(edgar, KEPT)
        assert "another holder name" in ingest(engine).withheld[0]
        assert rows(engine) == before and archive(engine) == []

    @pytest.mark.parametrize("broken", [
        "INSERT INTO institutional_holdings_replaced", "DELETE FROM institutional_holdings", "INSERT INTO institutional_holdings\n"])
    def test_a_failed_statement_leaves_every_row_and_no_copy(self, engine, edgar, broken):
        """The archive, the delete and the upsert stand or fall together, at the second row as at the first."""
        ingest(engine)
        before = rows(engine)
        restate(edgar, KEPT)
        seen = []

        def fail(_conn, _cursor, statement, parameters, _context, _many):
            if broken in statement:
                seen.append(statement)
                if len(seen) == 2:
                    raise RuntimeError("disk full")
            return statement, parameters

        event.listen(engine, "before_cursor_execute", fail, retval=True)
        try:
            result = ingest(engine)
        finally:
            event.remove(engine, "before_cursor_execute", fail)
        assert len(seen) == 2
        assert (result.status, result.rows_removed) == ("withheld", 0) and "disk full" in result.withheld[0]
        assert rows(engine) == before and archive(engine) == []
        assert ingest(engine).rows_removed == 2                 # and the next run does it

    def test_without_an_archive_table_nothing_is_deleted(self, engine, edgar):
        ingest(engine)
        before = rows(engine)
        restate(edgar, KEPT)
        change(engine, "DROP TABLE institutional_holdings_replaced")
        assert "could not be written" in ingest(engine).withheld[0]
        assert rows(engine) == before

    def test_the_delete_itself_needs_the_copy(self, engine, edgar):
        """Not only the order of the statements: the delete looks for the archived row."""
        ingest(engine)
        row = next(r for r in rows(engine) if r["ticker"] == "T4" and r["report_date"] == REPORT.isoformat())
        key = {"id": row["id"], "cik": s.CIK_ALPHA, "report_date": REPORT, "run_id": "13f-live-x"}
        with engine.begin() as conn:
            assert conn.execute(live._DELETE_ARCHIVED_SQL, key).rowcount == 0
            for wrong in ({"cik": s.CIK_BETA}, {"report_date": BEFORE}):
                assert conn.execute(live._ARCHIVE_ROW_SQL, {**key, "change": "deleted", **wrong, "replaced_at": shared.NOW}).rowcount == 0
            assert conn.execute(live._ARCHIVE_ROW_SQL, {**key, "change": "deleted", "replaced_at": shared.NOW}).rowcount == 1
            for wrong in ({"cik": s.CIK_BETA}, {"report_date": BEFORE}, {"run_id": "13f-live-y"}):
                assert conn.execute(live._DELETE_ARCHIVED_SQL, {**key, **wrong}).rowcount == 0
            assert conn.execute(live._DELETE_ARCHIVED_SQL, key).rowcount == 1

    def test_a_dry_run_reports_the_same_and_changes_nothing(self, engine, edgar):
        ingest(engine)
        before = rows(engine)
        restate(edgar, KEPT)
        shown = ingest(engine, dry_run=True)
        assert rows(engine) == before and archive(engine) == []
        done = ingest(engine)
        assert (shown.status, shown.rows_written, shown.removed, shown.rows_changed) == (
            done.status, done.rows_written, done.removed, done.rows_changed)
        assert (shown.rows_removed, shown.rows_changed) == (2, 4)

    def test_a_row_overwritten_in_place_leaves_its_old_version_in_the_archive(self, engine, edgar):
        """GRID held other numbers until now, so the new ones do not take over the old row's age."""
        ingest(engine)
        change(engine, "UPDATE institutional_holdings SET created_at = '2026-01-02 03:04:05'")
        before = {r["ticker"]: r for r in rows(engine) if r["report_date"] == REPORT.isoformat()}
        restate(edgar, {**BOOK, "FXBK00010": ("BOOK 0 CORP", 77_000, 700)})
        result = ingest(engine)
        assert (result.status, result.rows_removed, result.rows_changed) == ("ok", 0, 6)

        after = {r["ticker"]: r for r in rows(engine) if r["report_date"] == REPORT.isoformat()}
        old = {c["ticker"]: c for c in archive(engine)}
        assert (old["T0"]["shares_held"], old["T0"]["value_usd"]) == (1_000, 40_000)
        assert (after["T0"]["shares_held"], after["T0"]["value_usd"]) == (700, 77_000)
        assert {c["change"] for c in old.values()} == {"updated"}
        assert len({c["run_id"] for c in old.values()}) == 1
        for ticker, row in before.items():
            assert (old[ticker]["row_id"], old[ticker]["created_at"], old[ticker]["filed_date"]) == (
                row["id"], "2026-01-02 03:04:05", FILED.isoformat())
            assert after[ticker]["id"] == row["id"]
            assert after[ticker]["created_at"] == old[ticker]["replaced_at"]

    def test_only_a_row_that_changes_is_archived_and_dated_again(self, engine, edgar):
        ingest(engine)
        change(engine, "UPDATE institutional_holdings SET created_at = '2026-01-02 03:04:05'")
        lines = [({"cusip": c, "shares": shares, "value": value}, CUSIPS[c]) for c, (_n, value, shares) in BOOK.items()]
        lines[1][0]["shares"] += 1
        filing = live.LatestFiling(accession="A-0", filing_date=FILED, report_date=REPORT, form="13F-HR")
        write = live.SEC13FLiveIngestor(engine=engine, cusip_map=live.CusipTickerMap(data_dirs=[]))._write_quarter(
            FILER, filing, lines)
        assert (write.rows, write.changed, write.kept) == (6, 1, None)
        assert [c["ticker"] for c in archive(engine)] == ["T1"]
        assert {r["ticker"] for r in rows(engine) if r["created_at"] != "2026-01-02 03:04:05"} == {"T1"}

    def test_a_stated_zero_is_stored_as_zero_and_an_unknown_as_null(self, engine, edgar):
        filing = live.LatestFiling(accession="A-0", filing_date=FILED, report_date=REPORT, form="13F-HR")
        lines = [({"cusip": "FXBK00010", "shares": 0, "value": 0}, "T0"),
                 ({"cusip": "FXBK10010", "shares": None, "value": None}, "T1"),
                 ({"cusip": "FXBK20010", "shares": 5, "value": 500}, "T2"),
                 ({"cusip": "FXBK20010", "shares": None, "value": 500}, "T2")]
        live.SEC13FLiveIngestor(engine=engine, cusip_map=live.CusipTickerMap(data_dirs=[]))._write_quarter(
            FILER, filing, lines)
        assert {r["ticker"]: (r["shares_held"], r["value_usd"]) for r in rows(engine)} == {
            "T0": (0, 0), "T1": (None, None), "T2": (None, 1_000)}

    def test_an_amended_position_is_known_from_when_it_was_changed_here(self, engine, edgar):
        """GRID held the old version until then, whatever day the restatement was filed."""
        from intelligence.people_events_pipeline import readonly

        ingest(engine)
        restate(edgar, KEPT)
        # T0 is restated under another CUSIP: the old identity and the new one were both corrected.
        edgar.filings[s.CIK_ALPHA][-1].holdings["FXBK09990"] = edgar.filings[s.CIK_ALPHA][-1].holdings.pop("FXBK00010")
        ingest(engine, cusips={**CUSIPS, "FXBK09990": "T0"})
        with engine.connect() as conn:
            found = conn.execute(text(readonly.guard_sql(readonly._HOLDINGS_CORRECTIONS_SQL)), {"since": BEFORE}).mappings().all()
        assert {(r["cik"], str(r["report_date"])[:10]) for r in found} == {(s.CIK_ALPHA, REPORT.isoformat())}
        assert {(r["ticker"], r["cusip"]) for r in found} == {
            *((t, c) for c, t in CUSIPS.items()), ("T0", "FXBK09990")}
        assert {str(r["corrected_at"])[:19] for r in found} == {c["replaced_at"] for c in archive(engine)}

    @staticmethod
    def _write(engine, monkeypatch, at: datetime, cusip: str, shares: int) -> live.QuarterWrite:
        """One write of T0 with the clock standing at ``at``."""
        clock = type("Clock", (datetime,), {"now": classmethod(lambda _cls, _tz=None: at)})
        monkeypatch.setattr(live, "_datetime", clock)
        filing = live.LatestFiling(accession="A-0", filing_date=FILED, report_date=REPORT, form="13F-HR")
        return live.SEC13FLiveIngestor(engine=engine, cusip_map=live.CusipTickerMap(data_dirs=[]))._write_quarter(
            FILER, filing, [({"cusip": cusip, "shares": shares, "value": 500}, "T0")])

    def test_two_corrections_of_one_row_in_the_same_second_are_both_archived(self, engine, edgar, monkeypatch):
        at = datetime(2026, 12, 30, 1, 2, 3, tzinfo=timezone.utc)
        assert [self._write(engine, monkeypatch, at, "FXBK00010", n).changed for n in (1, 2, 3)] == [0, 1, 1]
        assert sorted(c["shares_held"] for c in archive(engine)) == [1, 2]
        assert len({c["run_id"] for c in archive(engine)}) == 2
        assert [r["shares_held"] for r in rows(engine)] == [3]

    def test_a_cusip_corrected_twice_is_known_from_its_own_latest_correction(self, engine, edgar, monkeypatch):
        """Today's CUSIP is joined to both archived copies; the older one must not date it."""
        from intelligence.people_events_pipeline import adapters, readonly

        first, second, third = (datetime(2026, 12, day, 1, 2, 3, tzinfo=timezone.utc) for day in (10, 20, 30))
        for at, cusip in ((first, "FXBK00010"), (second, "FXBK09990"), (third, "FXBK08880")):
            self._write(engine, monkeypatch, at, cusip, 1)
        with engine.connect() as conn:
            found = conn.execute(text(readonly.guard_sql(readonly._HOLDINGS_CORRECTIONS_SQL)), {"since": BEFORE}).mappings().all()
        times = {key[2]: when for key, when in adapters._correction_times(pd.DataFrame(found)).items()}
        by_cusip = {c: when for c in ("FXBK00010", "FXBK09990", "FXBK08880") for k, when in times.items() if c in k}
        assert by_cusip == {"FXBK00010": second, "FXBK09990": third, "FXBK08880": third}


class TestSqlite(Cases):
    @pytest.fixture()
    def engine(self, monkeypatch):
        return shared.sqlite_engine(monkeypatch)


def test_the_scheduler_summary_names_removed_rows(monkeypatch):
    edgar = two_filers(monkeypatch)
    engine = shared.sqlite_engine(monkeypatch)
    ingest(engine)
    restate(edgar, KEPT)
    known = live.CusipTickerMap(data_dirs=[])
    known._map = dict(CUSIPS)
    monkeypatch.setattr(live, "CusipTickerMap", lambda *_a, **_k: known)
    summary = live.run(engine, filers=[FILER])
    assert (summary["rows_removed"], summary["rows_changed"]) == (2, 4)
    assert summary["quarters_with_removed_rows"] == [
        {"filer": FILER.key, "quarter": f"{REPORT}: 2 rows not in A-0R (T4, T5)"}]
