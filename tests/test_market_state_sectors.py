"""The market-state record's ``sectors`` group (market-state/6, #1417): the desk row read as an input.

Fixture: a desk-state SQLite file with the writer's own table and row shape (3pacs/gex desk-state/desk_state.py,
desk-sector-state/1). Sessions come from the pinned XNYS calendar: 2026-11-19 closed 21:00Z, 2026-11-20 is the
record's session, and the desk writer stamps a close's row about 06:45Z the next morning.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
from datetime import UTC, date, datetime
from types import SimpleNamespace

import pytest
from sqlalchemy import (
    Column,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    create_engine,
    text,
)

from intelligence.regime import desk_sectors as DS
from intelligence.regime import market_state as M
from scripts import market_state_sectors_parity as P

sqlite3.register_adapter(date, lambda d: d.isoformat())
sqlite3.register_adapter(datetime, lambda d: d.isoformat(sep=" "))

DAY, PREV, OLDER = date(2026, 11, 20), date(2026, 11, 19), date(2026, 11, 18)
END_OF_DAY = datetime(2026, 11, 21, 0, 0, tzinfo=UTC)      # the decision record's cutoff (exclusive)
CLOSE = datetime(2026, 11, 20, 21, 0, tzinfo=UTC)          # the provisional record's cutoff (inclusive)
VIX_CLOSE = 26.42                                                    # a value only the dropped vix part carries


def _rec(day: str, kind: str = "live") -> dict:
    """A desk-sector-state/1 body as the desk writer builds it, every part included."""
    return {
        "schema": "desk-sector-state/1", "data_through": day, "for_session": "2026-11-20",
        "for_session_is_expected": False, "kind": kind,
        "market": {"members": 497, "trend_pct": 0.061, "bend_pct": -0.402, "phase": "rising, slowing"},
        "sectors": {
            "Energy": {"group": "cyclical", "members": 22, "trend_pct": 4.013, "bend_pct": 1.2,
                       "phase": "rising, speeding up", "relative_trend_pct": 3.952, "leading": True},
            "Utilities": {"group": "defensive", "members": 31, "trend_pct": -2.5, "bend_pct": -0.3,
                          "phase": "falling, speeding up", "relative_trend_pct": -2.561, "leading": False},
            "Materials": {"group": "cyclical", "members": 26, "trend_pct": None, "bend_pct": None,
                          "phase": None, "relative_trend_pct": None, "leading": None},
        },
        "leaders": ["Energy", "Utilities"], "laggards": ["Utilities", "Energy"], "sectors_rising": 1,
        "fed_balance_sheet": {"phase": "shrinking", "obs_date": "2026-11-18", "growth_13w_pct": -1.1},
        "vix": {"third": "upper", "spike_state": "none", "obs_date": day, "close": VIX_CLOSE, "stale": False},
        "events": {"next_session": ["CPI"], "within_7_days": [{"date": "2026-11-24", "event": "CPI"}]},
        "overnight_rule": {"market_gate": True, "sectors_in": ["Energy"]},
        "market_level_record": "GRID market_state_daily (market-state/1, from 2019) is the authority",
        "inputs": {"members_sha256": "a" * 64, "labels_sha256": "b" * 64, "sector_assignment": "labels only",
                   "unlabelled_members": 3, "curve": "21-session mean of the equal-weight log index"},
        "read": f"Market rising, slowing. VIX {VIX_CLOSE}, upper third. Fed balance sheet shrinking.",
    }


def _db(tmp_path, rows) -> str:
    """rows: (day, computed_at text, body dict | raw text, schema, sha override)."""
    path = tmp_path / "state.db"
    con = sqlite3.connect(path)
    con.executescript("""
        CREATE TABLE desk_state (data_through TEXT PRIMARY KEY, kind TEXT NOT NULL, schema TEXT NOT NULL,
          record_json TEXT NOT NULL, record_sha256 TEXT NOT NULL, computed_at TEXT NOT NULL);
        CREATE TRIGGER desk_state_no_update BEFORE UPDATE ON desk_state BEGIN SELECT RAISE(ABORT, 'insert-only'); END;
    """)
    for row in rows:
        day, computed, body = row[:3]
        schema = row[3] if len(row) > 3 else "desk-sector-state/1"
        text_body = body if isinstance(body, str) else json.dumps(body, sort_keys=True)
        sha = row[4] if len(row) > 4 else hashlib.sha256(text_body.encode()).hexdigest()
        kind = body.get("kind", "live") if isinstance(body, dict) else "live"
        con.execute("INSERT INTO desk_state VALUES (?,?,?,?,?,?)", (day, kind, schema, text_body, sha, computed))
    con.commit()
    con.close()
    return str(path)


def _group(path, *, cutoff=END_OF_DAY, inclusive=False, as_of=DAY):
    return DS.sectors_group(path, as_of, cutoff, inclusive=inclusive, previous_session=M._previous_session(as_of),
                            session_close=M.session_close)


def _on_time(tmp_path):
    return _db(tmp_path, [("2026-11-18", "2026-11-19T06:45:08Z", _rec("2026-11-18")),
                          ("2026-11-19", "2026-11-20T06:45:08Z", _rec("2026-11-19"))])


# ── the group ────────────────────────────────────────────────────────────────

def test_on_time_row_is_the_group_with_its_own_clock(tmp_path):
    g = _group(_on_time(tmp_path))
    assert g["status"] == "ok" and g["rule"] == "desk-sectors/1"
    assert g["data_through"] == "2026-11-19" and g["age_sessions"] == 1 and g["kind"] == "live"
    assert g["computed_at"] == "2026-11-20T06:45:08+00:00"
    assert g["cutoff"] == {"at": "2026-11-21T00:00:00+00:00", "inclusive": False}
    assert g["sectors"]["Energy"] == {"group": "cyclical", "members": 22, "trend_pct": 4.013, "bend_pct": 1.2,
                                      "phase": "rising, speeding up", "relative_trend_pct": 3.952, "leading": True}
    assert g["sectors"]["Materials"]["phase"] is None           # unknown stays null, never filled
    assert g["market"] == {"members": 497, "trend_pct": 0.061, "bend_pct": -0.402, "phase": "rising, slowing"}
    assert g["leaders"] == ["Energy", "Utilities"] and g["sectors_rising"] == 1
    assert g["inputs"]["sector_assignment"] == "labels only" and g["problems"] == []


def test_the_duplicated_inputs_are_excluded(tmp_path):
    """#1417 decision 2: the Fed balance-sheet phase, the VIX third and the release calendar stay out."""
    g = _group(_on_time(tmp_path))
    for part in ("fed_balance_sheet", "vix", "events", "overnight_rule", "read", "market_level_record"):
        assert part not in g and part in g["excluded"]
    blob = json.dumps({k: v for k, v in g.items() if k != "excluded"})
    assert str(VIX_CLOSE) not in blob and "shrinking" not in blob and "CPI" not in blob
    assert set(DS.fold(DS.parse_row(("2026-11-19", "live", "desk-sector-state/1",
                                     json.dumps(_rec("2026-11-19"), sort_keys=True),
                                     hashlib.sha256(json.dumps(_rec("2026-11-19"), sort_keys=True).encode()).hexdigest(),
                                     "2026-11-20T06:45:08Z"))[0])) == set(DS.KEPT_PARTS)


def test_a_late_row_leaves_the_group_unavailable_never_an_older_row(tmp_path):
    """The previous close's row computed after the cutoff is not known; the older row is not shown as current."""
    path = _db(tmp_path, [("2026-11-18", "2026-11-19T06:45:08Z", _rec("2026-11-18")),
                          ("2026-11-19", "2026-11-21T06:45:08Z", _rec("2026-11-19"))])
    g = _group(path)
    assert g["status"] == "unavailable" and "sectors" not in g and "market" not in g
    assert "newest known row, for 2026-11-18" in g["reason"] and "not shown as current" in g["reason"]
    assert g["newest_known_row"]["data_through"] == "2026-11-18"
    assert any("2026-11-19 was computed at 2026-11-21T06:45:08+00:00, after the cutoff" in p for p in g["problems"])


def test_a_late_row_alone_reads_no_row(tmp_path):
    g = _group(_db(tmp_path, [("2026-11-19", "2026-11-21T06:45:08Z", _rec("2026-11-19"))]))
    assert g["status"] == "unavailable" and g["newest_known_row"] is None
    assert g["reason"].startswith("no desk row for a session on or before 2026-11-20 was known by the cutoff")


def test_the_cutoff_is_exclusive_for_the_decision_record_and_inclusive_for_the_provisional(tmp_path):
    at_end = _db(tmp_path, [("2026-11-19", "2026-11-21T00:00:00Z", _rec("2026-11-19"))])
    assert _group(at_end)["status"] == "unavailable"
    (tmp_path / "b").mkdir()
    at_close = _db(tmp_path / "b", [("2026-11-19", "2026-11-20T21:00:00Z", _rec("2026-11-19"))])
    g = _group(at_close, cutoff=CLOSE, inclusive=True)
    assert g["status"] == "ok" and g["cutoff"] == {"at": "2026-11-20T21:00:00+00:00", "inclusive": True}


def test_a_row_stamped_before_its_own_close_is_refused(tmp_path):
    g = _group(_db(tmp_path, [("2026-11-19", "2026-11-19T20:59:59Z", _rec("2026-11-19"))]))
    assert g["status"] == "unavailable"
    assert any("before that session's close 2026-11-19T21:00:00+00:00" in p for p in g["problems"])


def test_the_session_row_itself_counts_when_known_by_the_cutoff(tmp_path):
    """A row for the record's own session is used when its clock is at or before the cutoff (age 0)."""
    g = _group(_db(tmp_path, [("2026-11-20", "2026-11-20T21:30:00Z", _rec("2026-11-20"))]),
               cutoff=datetime(2026, 11, 20, 22, 0, tzinfo=UTC), inclusive=True)
    assert g["status"] == "ok" and g["age_sessions"] == 0 and g["data_through"] == "2026-11-20"


@pytest.mark.parametrize("label,row,why", [
    ("hash", ("2026-11-19", "2026-11-20T06:45:08Z", _rec("2026-11-19"), "desk-sector-state/1", "0" * 64),
     "stored hash does not match"),
    ("schema", ("2026-11-19", "2026-11-20T06:45:08Z", _rec("2026-11-19"), "desk-sector-state/2"), "schema"),
    ("naive clock", ("2026-11-19", "2026-11-20T06:45:08", _rec("2026-11-19")), "not an instant with an offset"),
    ("not json", ("2026-11-19", "2026-11-20T06:45:08Z", "{not json"), "body is not JSON"),
    ("body date", ("2026-11-19", "2026-11-20T06:45:08Z", _rec("2026-11-18")), "body's data_through"),
    ("trend text", ("2026-11-19", "2026-11-20T06:45:08Z",
                    {**_rec("2026-11-19"), "sectors": {"Energy": {"trend_pct": "4.0"}}}), "is not a finite number"),
    ("leader unknown", ("2026-11-19", "2026-11-20T06:45:08Z", {**_rec("2026-11-19"), "leaders": ["Tech"]}),
     "leaders is not a list of the row's sector names"),
])
def test_an_unusable_row_is_not_used_and_says_why(tmp_path, label, row, why):
    g = _group(_db(tmp_path, [row]))
    assert g["status"] == "unavailable" and any(why in p for p in g["problems"]), (label, g["problems"])


def test_missing_config_file_or_table_is_unavailable(tmp_path):
    assert _group(None)["reason"] == "GRID_DESK_STATE_DB is not configured"
    assert _group(str(tmp_path / "absent.db"))["reason"] == "the configured desk-state file does not exist"
    assert not (tmp_path / "absent.db").exists()                 # read-only: opening never creates the file
    empty = tmp_path / "empty.db"
    sqlite3.connect(empty).close()
    assert _group(str(empty))["reason"] == "desk_state could not be read (OperationalError)"


def test_the_file_is_opened_read_only(tmp_path):
    path = _on_time(tmp_path)
    con = DS.open_read_only(path)
    try:
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            con.execute("DELETE FROM desk_state")
    finally:
        con.close()


def test_the_path_comes_from_settings(monkeypatch):
    monkeypatch.setitem(sys.modules, "config", SimpleNamespace(settings=SimpleNamespace(GRID_DESK_STATE_DB=" /x.db ")))
    assert DS.configured_path() == "/x.db"
    monkeypatch.setitem(sys.modules, "config", SimpleNamespace(settings=SimpleNamespace(GRID_DESK_STATE_DB="")))
    assert DS.configured_path() is None


# ── the record ───────────────────────────────────────────────────────────────

@pytest.fixture()
def engine():
    eng = create_engine("sqlite://")
    md = MetaData()
    Table("source_catalog", md, Column("id", Integer, primary_key=True), Column("name", String, nullable=False))
    Table("raw_series", md,
          Column("series_id", String, nullable=False), Column("source_id", Integer, ForeignKey("source_catalog.id")),
          Column("obs_date", Date, nullable=False), Column("pull_timestamp", DateTime, nullable=False),
          Column("value", Float, nullable=False), Column("raw_payload", Text), Column("pull_status", String, nullable=False))
    md.create_all(eng)
    return eng


def test_the_record_version_is_bumped_and_carries_the_group(engine, tmp_path):
    assert M.RECORD_RULE == "market-state/7"
    rec = M.compute_market_state(engine, DAY, calendar={}, desk_state_db=_on_time(tmp_path)).to_dict()
    assert rec["rule"] == "market-state/7" and rec["sectors"]["status"] == "ok"
    assert rec["sectors"]["data_through"] == "2026-11-19"
    assert any(p.startswith("desk_state row availability") for p in rec["source_lineage"]["unqualified_read_paths"])
    assert "sectors" not in rec["variables"]                     # a group, not a standardized variable


def test_the_record_builds_without_the_file(engine, tmp_path, monkeypatch):
    rec = M.compute_market_state(engine, DAY, calendar={}, desk_state_db=str(tmp_path / "absent.db")).to_dict()
    assert rec["sectors"]["status"] == "unavailable" and rec["variables"]
    monkeypatch.setattr(DS, "configured_path", lambda: None)
    rec = M.compute_market_state(engine, DAY, calendar={}).to_dict()
    assert rec["sectors"]["reason"] == "GRID_DESK_STATE_DB is not configured"


def test_the_provisional_record_cuts_the_desk_row_at_the_close(engine, tmp_path):
    path = _db(tmp_path, [("2026-11-19", "2026-11-20T06:45:08Z", _rec("2026-11-19")),
                          ("2026-11-20", "2026-11-21T06:45:08Z", _rec("2026-11-20"))])
    rec = M.compute_market_state(engine, DAY, calendar={}, known_by=CLOSE, desk_state_db=path).to_dict()
    assert rec["sectors"]["data_through"] == "2026-11-19" and rec["sectors"]["cutoff"]["inclusive"] is True
    assert "desk_state" in rec["source_lineage"]["availability_cutoff"]["reads"]


def test_a_failing_read_never_sinks_the_record(engine, monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("x")
    monkeypatch.setattr(DS, "sectors_group", boom)
    rec = M.compute_market_state(engine, DAY, calendar={}, desk_state_db="/nowhere").to_dict()
    assert rec["sectors"]["status"] == "unavailable" and rec["sectors"]["reason"] == "error: RuntimeError"


# ── parity ───────────────────────────────────────────────────────────────────

def _records(engine, path):
    out = []
    for day in (date(2026, 11, 19), DAY):
        rec = json.loads(json.dumps(M.compute_market_state(engine, day, calendar={}, desk_state_db=path).to_dict()))
        out.append((day, rec))
    return out


def test_parity_agrees_on_every_session_both_have(engine, tmp_path):
    path = _on_time(tmp_path)
    records = _records(engine, path) + [(date(2026, 11, 17), {"rule": "market-state/5"})]
    out = DS.parity(records, path)
    assert out["compared"] == 2 and out["agree"] == 2 and out["disagree"] == []
    assert out["not_compared"] == {"no sectors group (record written before market-state/6)": 1}
    assert out["standalone_rows_in_range"] == 2


def test_parity_names_a_field_that_differs(engine, tmp_path):
    path = _on_time(tmp_path)
    records = _records(engine, path)
    records[1][1]["sectors"]["sectors"]["Energy"]["phase"] = "falling, slowing"
    records[0][1]["sectors"]["computed_at"] = "2026-11-19T07:00:00+00:00"
    out = DS.parity(records, path)
    assert out["agree"] == 0
    assert [d["fields"] for d in out["disagree"]] == [["computed_at"], ["sectors"]]


def test_parity_cli_reads_the_stored_records(engine, tmp_path, capsys):
    path = _on_time(tmp_path)
    M.ensure_table(engine)
    with engine.begin() as c:
        for day, rec in _records(engine, path):
            c.execute(text("INSERT INTO market_state_daily (as_of_date, rule, record) VALUES (:d, :r, :rec)"),
                      {"d": day, "r": rec["rule"], "rec": json.dumps(rec)})
    assert P.main(["--desk-db", path, "--to", "2026-11-20"], engine=engine) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["compared"] == 2 and out["agree"] == 2 and out["range"]["records"] == 2
    assert P.main(["--desk-db", str(tmp_path / "absent.db")], engine=engine) == 2
