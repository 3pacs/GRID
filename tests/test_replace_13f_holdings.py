"""A rebuilt 13F quarter goes in place of the stored one, and comes back out.

``Cases`` runs here on SQLite and in ``tests/test_replace_13f_holdings_pg.py`` on
PostgreSQL with the migrations' own tables.
"""

from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, text

from ingestion.altdata.replace_13f_holdings import (
    HELD_ELSEWHERE,
    HoldingsReplacement,
    plan_id,
)

sqlite3.register_adapter(date, lambda d: d.isoformat())
sqlite3.register_adapter(datetime, lambda d: d.isoformat(sep=" "))

VERSIONS = Path(__file__).resolve().parents[1] / "migrations/versions"
CIK, HOLDER = "0000000001", "Fixture Alpha LP"
READ, FILED = date(2021, 12, 31), date(2022, 2, 14)
CARRIED, CARRIED_FILED = date(2004, 12, 31), date(2005, 2, 14)
WITHHELD, WITHHELD_FILED = date(2016, 9, 30), date(2016, 11, 14)
THEN = datetime(2026, 10, 5, 12, tzinfo=timezone.utc)
NOW = datetime(2026, 12, 29, 12, tzinfo=timezone.utc)

#                 ticker   shares  value
STORED_READ = [("SAME", 1_000, 40_000), ("THOU", 1_000, 50), ("OPTN", 3_000, 120_000), ("PUTS", 500, 9_000),
               ("NODOL", 10, 7)]
REBUILT_READ = [("SAME", 1_000, 40_000), ("THOU", 1_000, 50_000), ("OPTN", 1_000, 40_000), ("NODOL", 10, None),
                ("MISS", 200, 8_000)]


def ddl(monkeypatch) -> list[str]:
    monkeypatch.setitem(sys.modules, "alembic", SimpleNamespace(op=None))
    modules = []
    for name in ("holdings_rebuild_20261225", "holdings_replace_20261228"):
        spec = importlib.util.spec_from_file_location(name, VERSIONS / f"{name}.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        modules.append(module)
    old, new = modules
    return [old.ROWS, old.QUARTERS, new.REPLACED, new.REPLACED_INDEX, new.CHECKS]


def store(engine, report, filed, rows, *, holder=HOLDER, source="sec_13f_live") -> None:
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO institutional_holdings (cik, holder_name, ticker, cusip, shares_held, value_usd, report_date, "
            "filed_date, source, created_at) VALUES (:c, :h, :t, :u, :s, :v, :r, :f, :src, :at)"),
            [{"c": CIK, "h": holder, "t": t, "u": f"CUSIP{t}", "s": s, "v": v, "r": report, "f": filed, "src": source,
              "at": THEN} for t, s, v in rows])


def rebuild(engine, report, filed, status, rows, *, stored_rows, reason=None, rows_written=None) -> None:
    with engine.begin() as conn:
        for t, s, v in rows:
            conn.execute(text(
                "INSERT INTO institutional_holdings_rebuild (cik, report_date, ticker, holder_name, cusip, shares_held, "
                "value_usd, filed_date) VALUES (:c, :r, :t, :h, :u, :s, :v, :f)"),
                {"c": CIK, "r": report, "t": t, "h": HOLDER, "u": f"CUSIP{t}", "s": s, "v": v, "f": filed})
        conn.execute(text(
            "INSERT INTO institutional_holdings_rebuild_quarters (cik, report_date, status, reason, filed_date, "
            "rows_written, stored_rows) VALUES (:c, :r, :st, :why, :f, :w, :n)"),
            {"c": CIK, "r": report, "st": status, "why": reason, "f": filed,
             "w": len(rows) if rows_written is None else rows_written, "n": stored_rows})


def fill(engine) -> None:
    store(engine, READ, FILED, STORED_READ)
    store(engine, CARRIED, CARRIED_FILED, [("OLD", 5, 5)])
    store(engine, WITHHELD, WITHHELD_FILED, [("HELD", 6, 6)])
    rebuild(engine, READ, FILED, "read", REBUILT_READ, stored_rows=5)
    rebuild(engine, CARRIED, CARRIED_FILED, "carried", [("OLD", 5, 5)], stored_rows=1, reason="text filing")
    rebuild(engine, WITHHELD, None, "withheld", [], stored_rows=1, reason="entry_count_mismatch")


def table(engine, name="institutional_holdings", order="id") -> list[dict]:
    with engine.connect() as conn:
        return [{k: str(v)[:19] if k.endswith(("_date", "_at")) else (int(v) if k == "value_usd" and v is not None else v)
                 for k, v in row.items()}
                for row in conn.execute(text(f"SELECT * FROM {name} ORDER BY {order}")).mappings()]  # noqa: S608


def job(engine) -> HoldingsReplacement:
    return HoldingsReplacement(engine, now=lambda: NOW)


def apply(engine, **kwargs) -> dict:
    """Plan and apply in one go."""
    return job(engine).apply(job(engine).plan()[0], **kwargs)


def change(engine, sql: str, **params) -> None:
    with engine.begin() as conn:
        conn.execute(text(sql), params)


class Cases:
    """``engine`` holds the empty tables."""

    EXPECTED = {
        "quarters replaced": 1, "quarters unverified": 2, "rows updated": 3, "rows deleted": 1, "rows inserted": 1,
        "rows updated that lose their dollar value": 1,
    }

    def test_plan_counts_and_writes_nothing(self, engine):
        fill(engine)
        before = table(engine)
        assert job(engine).plan()[1] == self.EXPECTED
        assert table(engine) == before
        assert table(engine, "institutional_holdings_checks", "cik") == []

    def test_a_read_quarter_is_replaced_and_the_others_are_only_marked(self, engine):
        fill(engine)
        before = {row["ticker"]: row for row in table(engine)}
        assert apply(engine) == self.EXPECTED
        after = {row["ticker"]: row for row in table(engine)}

        assert {t: (r["shares_held"], r["value_usd"]) for t, r in after.items() if r["report_date"] == READ.isoformat()} \
            == {t: (s, v) for t, s, v in REBUILT_READ}
        for untouched in ("SAME", "OLD", "HELD"):
            assert after[untouched] == before[untouched]
        for updated in ("THOU", "OPTN", "NODOL"):
            assert after[updated]["id"] == before[updated]["id"]
            assert after[updated]["created_at"] > before[updated]["created_at"]     # known from now on, not before
        assert after["MISS"]["source"] == "sec_13f_live"

        marks = {m["report_date"]: (m["status"], m["reason"]) for m in table(engine, "institutional_holdings_checks", "cik")}
        assert marks == {READ.isoformat(): ("replaced", None), CARRIED.isoformat(): ("unverified", "text filing"),
                         WITHHELD.isoformat(): ("unverified", "entry_count_mismatch")}

        old = {row["ticker"]: row for row in table(engine, "institutional_holdings_replaced", "row_id")}
        assert {t: r["change"] for t, r in old.items()} == {
            "THOU": "updated", "OPTN": "updated", "NODOL": "updated", "PUTS": "deleted", "MISS": "inserted"}
        for kept in ("THOU", "OPTN", "NODOL", "PUTS"):
            assert {k: old[kept][k] for k in ("shares_held", "value_usd", "created_at", "filed_date", "source")} \
                == {k: before[kept][k] for k in ("shares_held", "value_usd", "created_at", "filed_date", "source")}

        assert apply(engine) == {}        # nothing twice

    def test_undo_puts_every_row_back(self, engine):
        fill(engine)
        before = table(engine)
        plan, _ = job(engine).plan()
        job(engine).apply(plan)
        assert job(engine).undo(plan_id(plan)) == {
            "rows put back": 5, "quarters no longer replaced": 1, "quarters no longer unverified": 2}
        assert table(engine) == before
        assert table(engine, "institutional_holdings_checks", "cik") == []

    @pytest.mark.parametrize("sql", [
        "UPDATE institutional_holdings SET shares_held = 9 WHERE ticker = 'SAME'",       # same filing date, same count
        "UPDATE institutional_holdings SET shares_held = 9 WHERE ticker = 'MISS'",
        "DELETE FROM institutional_holdings WHERE ticker = 'THOU'",                      # an updated row is gone
        "UPDATE institutional_holdings SET ticker = 'NEW' WHERE ticker = 'SAME'",
    ])
    def test_undo_leaves_a_quarter_that_changed_after_the_replacement(self, engine, sql):
        fill(engine)
        plan, _ = job(engine).plan()
        job(engine).apply(plan)
        change(engine, sql)
        before = table(engine)
        assert job(engine).undo(plan_id(plan)) == {
            "quarters left: they changed after the replacement": 1, "quarters no longer unverified": 2}
        assert table(engine) == before
        assert [m["status"] for m in table(engine, "institutional_holdings_checks", "cik")] == ["replaced"]

    @pytest.mark.parametrize("sql", [
        "UPDATE institutional_holdings SET shares_held = 200 WHERE ticker = 'THOU'",     # same filing date, same count
        "UPDATE institutional_holdings SET ticker = 'NEW' WHERE ticker = 'PUTS'",
        "UPDATE institutional_holdings SET cusip = 'OTHER' WHERE ticker = 'SAME'",
        "UPDATE institutional_holdings_rebuild SET shares_held = 1 WHERE ticker = 'THOU'",
        "UPDATE institutional_holdings_rebuild_quarters SET accession = 'A-2' WHERE status = 'read'",
    ])
    def test_apply_leaves_a_quarter_the_plan_did_not_see(self, engine, sql):
        fill(engine)
        plan, _ = job(engine).plan()
        change(engine, sql)
        before = table(engine)
        counts = job(engine).apply(plan)
        assert counts.pop("quarters unverified") == 2
        assert [(k.split(":")[0], n) for k, n in counts.items()] == [("quarters left", 1)]
        assert table(engine) == before

    @pytest.mark.parametrize("sql", [
        "UPDATE institutional_holdings_rebuild_quarters SET accession = 'A-2' WHERE status = 'read'",
        "DELETE FROM institutional_holdings_rebuild_quarters WHERE status = 'read'",
        "INSERT INTO institutional_holdings_checks (cik, report_date, status, before_sha, after_sha, rebuild_sha, run_id, "
        "checked_at) SELECT cik, report_date, 'unverified', '', '', '', 'other', '2026-12-29' "
        "FROM institutional_holdings_rebuild_quarters WHERE status = 'read'",
    ])
    def test_a_record_that_changes_after_the_list_was_read_is_seen(self, engine, monkeypatch, sql):
        """The side table's rows stay the same; only the record or the mark is another one."""
        fill(engine)
        plan, _ = job(engine).plan()
        before = table(engine)
        real = HoldingsReplacement._quarters

        def then_change(conn):
            quarters = real(conn)
            conn.execute(text(sql))
            conn.commit()
            return quarters

        monkeypatch.setattr(HoldingsReplacement, "_quarters", staticmethod(then_change))
        counts = job(engine).apply(plan)
        assert counts.pop("quarters unverified") == 2
        assert [(k.split(":")[0], n) for k, n in counts.items()] == [("quarters left", 1)]
        assert table(engine) == before

    def test_apply_does_only_what_the_plan_names(self, engine):
        fill(engine)
        plan, _ = job(engine).plan()
        plan["quarters"] = [q for q in plan["quarters"] if q["report_date"] == WITHHELD.isoformat()]
        assert job(engine).apply(plan) == {"quarters unverified": 1}
        with pytest.raises(ValueError, match="plan"):
            job(engine).apply({"quarters": []})

    def test_a_run_stops_and_goes_on(self, engine):
        fill(engine)
        plan, _ = job(engine).plan()
        plan = json.loads(json.dumps(plan))     # as saved
        assert job(engine).apply(plan, max_quarters=1) + job(engine).apply(plan, max_quarters=5) == self.EXPECTED
        assert {m["run_id"] for m in table(engine, "institutional_holdings_checks", "cik")} == {plan_id(plan)}

    def test_a_quarter_that_changed_since_the_rebuild_is_left_alone(self, engine):
        store(engine, READ, date(2022, 6, 1), STORED_READ)                       # a later amendment is stored
        rebuild(engine, READ, FILED, "read", REBUILT_READ, stored_rows=5)
        store(engine, CARRIED, CARRIED_FILED, [("A", 1, 1), ("B", 1, 1)])
        rebuild(engine, CARRIED, CARRIED_FILED, "read", [("A", 1, 2)], stored_rows=1)
        store(engine, WITHHELD, WITHHELD_FILED, [("A", 1, 1)], holder="Another Name")
        rebuild(engine, WITHHELD, WITHHELD_FILED, "read", [("A", 1, 2)], stored_rows=1)
        half, pending = date(2018, 3, 31), date(2018, 6, 30)
        store(engine, half, FILED, [("A", 1, 1)])
        rebuild(engine, half, FILED, "read", [("A", 1, 2)], stored_rows=1, rows_written=2)
        store(engine, pending, FILED, [("A", 1, 1)])
        rebuild(engine, pending, None, "error", [], stored_rows=1)
        before = table(engine)
        plan, counts = job(engine).plan()
        assert (plan["quarters"], job(engine).apply(plan)) == ([], {})
        assert counts == {
            "quarters left: a later filing is stored than the rebuild read": 1,
            "quarters left: its stored rows were added or removed since the rebuild": 1,
            "quarters left: it is stored under another holder name": 1,
            "quarters left: the side table does not hold what the rebuild recorded": 1,
            "quarters left: the rebuild has not read it yet": 1,
        }
        assert table(engine) == before
        assert table(engine, "institutional_holdings_checks", "cik") == []

    def test_a_quarter_is_never_emptied(self, engine):
        store(engine, READ, FILED, [("PUTS", 5, 5)])
        rebuild(engine, READ, FILED, "read", [], stored_rows=1)
        before = table(engine)
        assert apply(engine) == {"quarters unverified": 1}
        assert table(engine) == before

    def test_zero_shares_and_no_shares_are_the_same_statement(self, engine):
        store(engine, READ, FILED, [("ZERO", None, None)])
        rebuild(engine, READ, FILED, "read", [("ZERO", 0, None)], stored_rows=1)
        assert apply(engine) == {"quarters replaced": 1}

    def test_rows_of_another_source_stay(self, engine):
        store(engine, READ, FILED, [("CUR", 1, 1)], holder="Fixture Alpha", source="sec_13f_curated")
        fill(engine)
        apply(engine)
        assert [r["shares_held"] for r in table(engine) if r["source"] == "sec_13f_curated"] == [1]

    @pytest.mark.parametrize("cik, source", [("0000000002", "sec_13f_live"), (CIK, "sec_13f_curated")])
    def test_a_quarter_whose_new_row_is_held_elsewhere_is_left_and_the_run_goes_on(self, engine, cik, source):
        fill(engine)
        held = ("INSERT INTO institutional_holdings (cik, holder_name, ticker, shares_held, report_date, filed_date, "
                "source, created_at) VALUES (:c, :h, 'MISS', 9, :r, :f, :s, :at)")
        params = {"c": cik, "h": HOLDER, "r": READ, "f": FILED, "s": source, "at": THEN}
        left = {f"quarters left: {HELD_ELSEWHERE}": 1, "quarters unverified": 2}

        change(engine, held, **params)
        before = table(engine)
        plan, counts = job(engine).plan()
        assert counts == left
        assert [q["status"] for q in plan["quarters"]] == ["unverified", "unverified"]
        assert job(engine).apply(plan) == {"quarters unverified": 2}
        assert table(engine) == before

    def test_a_row_held_elsewhere_after_the_plan_does_not_stop_the_run(self, engine):
        fill(engine)
        plan, _ = job(engine).plan()
        change(engine,
               "INSERT INTO institutional_holdings (cik, holder_name, ticker, shares_held, report_date, filed_date, "
               "source, created_at) VALUES ('0000000002', :h, 'MISS', 9, :r, :f, 'sec_13f_live', :at)",
               h=HOLDER, r=READ, f=FILED, at=THEN)
        before = table(engine)
        assert job(engine).apply(plan) == {f"quarters left: {HELD_ELSEWHERE}": 1, "quarters unverified": 2}
        assert table(engine) == before
        assert [m["status"] for m in table(engine, "institutional_holdings_checks", "report_date")] == ["unverified"] * 2

    def test_a_run_stopped_by_a_held_key_goes_on_with_the_same_plan_and_is_undone(self, engine, monkeypatch):
        """What happened on 2026-12-29: a quarter was replaced, the next one stopped the run, the rest waited."""
        first, held, last = date(2022, 3, 31), READ, date(2021, 9, 30)             # the order a run takes them in
        for report in (first, held, last):
            store(engine, report, FILED, STORED_READ)
            rebuild(engine, report, FILED, "read", REBUILT_READ, stored_rows=5)
        change(engine,
               "INSERT INTO institutional_holdings (cik, holder_name, ticker, shares_held, report_date, filed_date, "
               "source, created_at) VALUES ('0000000002', :h, 'MISS', 9, :r, :f, 'sec_13f_live', :at)",
               h=HOLDER, r=held, f=FILED, at=THEN)
        before = table(engine)

        def marks() -> list[tuple[str, str, str]]:
            return [(m["report_date"], m["status"], m["run_id"])
                    for m in table(engine, "institutional_holdings_checks", "report_date")]

        with monkeypatch.context() as as_it_was:                                    # the run before the check existed
            as_it_was.setattr(HoldingsReplacement, "_held_elsewhere", staticmethod(lambda *_: False))
            plan, _ = job(engine).plan()
            assert [q["status"] for q in plan["quarters"]] == ["replaced"] * 3
            with pytest.raises(Exception, match="(?i)unique"):
                job(engine).apply(plan)
        run = plan_id(plan)
        assert marks() == [(str(first), "replaced", run)]
        stopped = table(engine)
        assert [r for r in stopped if r["report_date"] != str(first)] == [r for r in before if r["report_date"] != str(first)]

        one_quarter = {"rows updated": 3, "rows deleted": 1, "rows inserted": 1, "rows updated that lose their dollar value": 1}
        assert job(engine).apply(plan) == {f"quarters left: {HELD_ELSEWHERE}": 1, "quarters replaced": 1, **one_quarter}
        assert marks() == [(str(last), "replaced", run), (str(first), "replaced", run)]
        after = table(engine)
        assert [r for r in after if r["report_date"] == str(held)] == [r for r in before if r["report_date"] == str(held)]
        assert {r["ticker"] for r in after if r["report_date"] == str(last) and r["cik"] == CIK} == {t for t, _, _ in REBUILT_READ}
        assert job(engine).apply(plan) == {f"quarters left: {HELD_ELSEWHERE}": 1}     # nothing is done twice

        assert job(engine).undo(run) == {"rows put back": 10, "quarters no longer replaced": 2}
        assert table(engine) == before
        assert marks() == []

    def test_undo_of_an_unknown_run_is_refused(self, engine):
        with pytest.raises(ValueError, match="no quarter"):
            job(engine).undo("nope")

    def test_a_corrected_position_is_not_dated_back_to_its_filing(self, engine):
        """What the replacement put right was not known when the filing came out."""
        import pandas as pd

        from intelligence.people_events_pipeline import adapters, readonly

        def events():
            with engine.connect() as conn:
                frames = [pd.DataFrame([dict(r) for r in conn.execute(text(readonly.guard_sql(sql) or sql), params).mappings()])
                          for sql, params in ((readonly._HOLDINGS_SQL, {"since": date(2021, 1, 1), "limit": 1000}),
                                              (readonly._HOLDINGS_CORRECTIONS_SQL, {"since": date(2021, 1, 1)}))]
            found = adapters.thirteen_f_changes(*frames)[0]
            return {(str(e.event_date), e.entity_ticker): (e.known_at.date(), e.known_at_basis) for e in found.itertuples()}

        before, after = date(2021, 9, 30), date(2022, 3, 31)
        store(engine, before, date(2021, 11, 15), [("SAME", 900, 1), ("PUTS", 400, 1)])
        fill(engine)
        store(engine, after, date(2022, 5, 16), [("SAME", 1_100, 1), ("PUTS", 700, 1), ("LAST", 1, 1)])
        plan, _ = job(engine).plan()
        old = events()
        assert {basis for _day, basis in old.values()} == {"filing"}
        job(engine).apply(plan)
        new = events()

        filed, next_filed, fixed = date(2022, 2, 15), date(2022, 5, 17), NOW.date()
        assert new["2021-12-31", "SAME"] == (filed, "filing")                    # untouched: as before
        assert new["2022-03-31", "LAST"] == (next_filed, "filing")
        for corrected in (("2021-12-31", "MISS"), ("2021-12-31", "OPTN"), ("2021-12-31", "PUTS"),
                          ("2022-03-31", "MISS"), ("2022-03-31", "PUTS")):       # and what compares with that quarter
            assert new[corrected] == (fixed, "first_seen"), corrected
        job(engine).undo(plan_id(plan))
        assert events() == old

    def test_the_drawer_says_which_holdings_are_unverified(self, engine, monkeypatch):
        from api.routers import actor_detail

        have = {"institutional_holdings"}
        monkeypatch.setattr(actor_detail, "_table_exists", lambda _conn, name: name in have)
        fill(engine)
        apply(engine)
        flags = lambda t: [h["unverified"] for h in actor_detail._top_holders(engine, t)]  # noqa: E731
        assert flags("HELD") == [False]                                         # before the migration
        have.add("institutional_holdings_checks")
        assert (flags("HELD"), flags("OLD"), flags("THOU")) == ([True], [True], [False])
        with engine.begin() as conn:        # a later filing rewrote the row: the mark no longer covers it
            conn.execute(text("UPDATE institutional_holdings SET filed_date = :f WHERE ticker = 'HELD'"),
                         {"f": date(2017, 1, 5)})
        assert flags("HELD") == [False]


def sqlite_engine(monkeypatch):
    eng = create_engine("sqlite:///:memory:")
    with eng.begin() as conn:
        conn.execute(text(
            "CREATE TABLE institutional_holdings (id INTEGER PRIMARY KEY AUTOINCREMENT, cik TEXT, holder_name TEXT, "
            "ticker TEXT, cusip TEXT, shares_held INTEGER, value_usd INTEGER, report_date DATE, filed_date DATE, "
            "source TEXT, created_at TEXT, UNIQUE (holder_name, ticker, report_date))"))
        for statement in ddl(monkeypatch):
            conn.execute(text(statement))
    return eng


class TestSqlite(Cases):
    @pytest.fixture()
    def engine(self, monkeypatch):
        return sqlite_engine(monkeypatch)


@pytest.mark.parametrize("argv", [["apply"], ["apply", "--plan", "x"], ["apply", "--yes"], ["undo", "--run-id", "x"], ["undo", "--yes"]])
def test_the_script_changes_nothing_without_a_plan_and_a_yes(argv, monkeypatch):
    from scripts import replace_13f_holdings as script

    monkeypatch.setattr(script, "get_engine", lambda: pytest.fail("connected"))
    assert script.main(argv) == 2


def test_the_script_carries_out_the_saved_plan(monkeypatch, tmp_path, capsys):
    from scripts import replace_13f_holdings as script

    eng = sqlite_engine(monkeypatch)
    fill(eng)
    before = table(eng)
    monkeypatch.setattr(script, "get_engine", lambda: eng)
    saved = tmp_path / "plan.json"
    assert script.main(["plan", "--save", str(saved)]) == 0
    assert table(eng) == before
    with pytest.raises(FileExistsError):
        script.main(["plan", "--save", str(saved)])
    capsys.readouterr()
    assert script.main(["apply", "--plan", str(saved), "--yes"]) == 0
    run_id = capsys.readouterr().out.splitlines()[0].removeprefix("run id ")
    assert table(eng) != before
    assert script.main(["undo", "--run-id", run_id, "--yes"]) == 0
    assert table(eng) == before


def test_the_postgres_file_is_in_the_ci_manifest():
    manifest = json.loads((Path(__file__).parent / "postgres_ci_manifest.json").read_text(encoding="utf-8"))
    assert "tests/test_replace_13f_holdings_pg.py" in json.dumps(manifest)
