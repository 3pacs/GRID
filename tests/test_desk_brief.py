"""Desk brief (3pacs/GRID#1164): clocks, labels, adapters and the wording guard, on synthetic records only."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import stat
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from analysis import desk_brief as B
from analysis import desk_brief_sources as S
from intelligence.regime import market_state as MS

DAY = date(2026, 11, 20)
PREV = date(2026, 11, 19)
SESSION = B.SessionTimes(DAY, datetime(2026, 11, 20, 14, 30, tzinfo=UTC), datetime(2026, 11, 20, 21, 0, tzinfo=UTC))
POST = B.default_as_of("post_close", SESSION)
PRE = B.default_as_of("pre_open", SESSION)


def z(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


# ── clocks ───────────────────────────────────────────────────────────────────

def test_registered_clocks():
    assert PRE == z("2026-11-20T14:00:00Z")                 # 09:00 ET
    assert POST == z("2026-11-21T03:20:00Z")                # 22:20 ET in winter
    summer = B.SessionTimes(date(2026, 7, 1), z("2026-07-01T13:30:00Z"), z("2026-07-01T20:00:00Z"))
    assert B.default_as_of("post_close", summer) == z("2026-07-02T02:20:00Z")   # after the Hermes window
    with pytest.raises(ValueError):
        B.default_as_of("midday", SESSION)


def test_parse_clock_refuses_naive():
    assert B.parse_clock("2026-11-20T21:30:01") is None
    assert B.parse_clock("2026-11-20T21:30:01Z") == z("2026-11-20T21:30:01Z")
    assert B.parse_clock("garbage") is None


def test_section_after_clock_drops_figures():
    s = B.Section("x", "X", "ok", "src", POST + timedelta(minutes=1), ("figure 1",), {"a": 1})
    out = B.clocked(s, POST)
    assert out.status == "after_clock" and out.lines == () and out.facts == {}


def test_empty_section_stays_empty():
    out = B.clocked(B.Section("x", "X", "empty", "src", None, (), {}, ("no file yet",)), POST)
    assert out.status == "empty"


def test_section_without_clock_is_unknown():
    out = B.clocked(B.Section("x", "X", "ok", "src", None, ("figure",)), POST)
    assert out.status == "unknown" and not out.lines


def test_live_read_grace_is_bounded():
    s = B.Section("r", "R", "ok", "url", POST + timedelta(minutes=3), ("x",), {"live": True})
    assert B.clocked(s, POST).status == "ok"
    late = B.Section("r", "R", "ok", "url", POST + timedelta(hours=2), ("x",), {"live": True})
    assert B.clocked(late, POST).status == "after_clock"


def test_build_brief_refuses_generation_before_clock():
    with pytest.raises(ValueError):
        B.build_brief("post_close", SESSION, POST, [], [], as_of_registered=True, generated_at=POST - timedelta(1))


# ── labels ───────────────────────────────────────────────────────────────────

def _trial(**kw):
    base = dict(trial_id="t/1", name="T", source="db:t", registration="REG.md", have=6, need=100, unit="sessions",
                clock=POST - timedelta(hours=6))
    base.update(kw)
    return B.Trial(**base)


def test_forward_trial_label_is_unproven_n_of_n():
    card = _trial().card(POST)
    assert card["label"] == "unproven, 6 of 100" and card["reasons"] == []


def test_met_count_still_unproven():
    assert _trial(have=100).card(POST)["label"].startswith("unproven, 100 of 100; sample requirement met")


def test_spent_and_elsewhere_labels():
    assert _trial(status="SPENT", have=213, need=30).card(POST)["label"].startswith("look spent")
    assert _trial(counts_in="trader-stage0").card(POST)["label"] == "counts kept under trader-stage0"


def test_records_rows_render_counts_only():
    sec, trials = S.records("u", POST, fetch=lambda u, t: _records("2026-11-21T03:21:00+00:00"))
    md = B.render_markdown(B.build_brief("post_close", SESSION, POST, [sec], trials, as_of_registered=True,
                                         generated_at=POST))
    assert "counts only (no per-session row)" in md and "no row for the session" not in md


def test_missing_count_is_labelled_not_found():
    assert _trial(need=None).card(POST)["label"] == "unproven; registered count not supplied"


def test_stale_trial_is_a_data_problem():
    b = B.build_brief("post_close", SESSION, POST, [], [_trial(clock=POST - timedelta(days=9))],
                      as_of_registered=True, generated_at=POST)
    assert any(p["source"] == "t/1" and "stale_observation" in p["detail"] for p in b["data_problems"])


def test_trial_read_after_clock_loses_counts():
    t = B.trial_clocked(_trial(clock=POST + timedelta(hours=1)), POST)
    assert t.have is None and "after the brief's clock" in t.withheld


def test_render_has_no_outcome_columns_and_states_clock():
    b = B.build_brief("post_close", SESSION, POST, [B.Section("m", "M", "ok", "s", POST, ("line",))],
                      [_trial(today="traded")], as_of_registered=True, generated_at=POST)
    md = B.render_markdown(b)
    assert "As of **2026-11-21T03:20:00Z**" in md and "unproven, 6 of 100" in md
    for word in ("mean", "hit rate", "P&L", "win rate"):
        assert word not in md


# ── ledger adapter ───────────────────────────────────────────────────────────

def _fly_db(tmp_path: Path) -> Path:
    p = tmp_path / "ledger.db"
    con = sqlite3.connect(p)
    con.execute("CREATE TABLE fly_days (day TEXT PRIMARY KEY, version TEXT, status TEXT, reason TEXT, graded_at TEXT, x2 REAL)")
    rows = [("2026-11-12", "traded", None, "2026-11-12T21:30:01+00:00"),
            ("2026-11-13", "traded", None, "2026-11-13T21:30:01+00:00"),
            ("2026-11-11", "traded", None, "2026-11-11T21:30:01+00:00"),     # before count_from
            ("2026-11-14", "traded", None, "2026-11-14T21:30:01"),           # naive clock: not counted
            ("2026-11-19", "traded", None, "2026-11-21T09:00:00+00:00"),     # graded after the brief's clock
            ("2026-11-20", "ungraded", "x2_no_line", "2026-11-20T21:30:01+00:00")]
    con.executemany("INSERT INTO fly_days VALUES (?, 'fly-shadow/1', ?, ?, ?, 1.5)", rows)
    con.commit()
    con.close()
    return p


FLY = {"id": "fly-shadow/1", "name": "Fly", "table": "fly_days", "day": "day", "clock": "graded_at",
       "status": "status", "reason": "reason", "counts": ["traded"], "count_from": "2026-11-12", "need": 100,
       "unit": "traded sessions", "decides": "15:00 ET"}


def test_ledger_trial_counts_and_withheld_reason(tmp_path):
    t = S.ledger_trial({**FLY, "db": str(_fly_db(tmp_path))}, "post_close", SESSION, PREV, POST)
    assert t.have == 2                                   # 11-12, 11-13; not 11-11, the naive row, or the late row
    assert t.today is None and t.withheld.startswith("ungraded: x2_no_line")
    assert "1 row(s) without a readable clock" in t.withheld


def test_backfilled_pre_open_shows_not_yet_decided(tmp_path):
    db = str(_fly_db(tmp_path))
    t = S.ledger_trial({**FLY, "db": db}, "pre_open", SESSION, PREV, PRE)
    assert t.today is None and "not yet recorded" not in (t.withheld or "")   # the 11-20 row came after 09:00
    post_early = S.ledger_trial({**FLY, "db": db}, "post_close", SESSION, PREV,
                                z("2026-11-20T21:00:00Z"))
    assert "not yet recorded at the brief's clock" in post_early.withheld


def test_ledger_trial_pre_open_says_when_it_decides(tmp_path):
    t = S.ledger_trial({**FLY, "db": str(_fly_db(tmp_path))}, "pre_open", SESSION, PREV, PRE)
    assert t.today is None and t.decides == "15:00 ET"


def test_ledger_trial_opens_read_only(tmp_path):
    db = _fly_db(tmp_path)
    con = S.ro_sqlite(db)
    with pytest.raises(sqlite3.OperationalError):
        con.execute("DELETE FROM fly_days")
    con.close()


def test_ledger_trial_refuses_unknown_identifier(tmp_path):
    t = S.ledger_trial({**FLY, "db": str(_fly_db(tmp_path)), "status": "status; DROP TABLE fly_days"},
                       "post_close", SESSION, PREV, POST)
    assert t.have is None and "read failed" in t.withheld


def test_missing_ledger_is_withheld_not_zero(tmp_path):
    t = S.ledger_trial({**FLY, "db": str(tmp_path / "nope.db")}, "post_close", SESSION, PREV, POST)
    assert t.have is None and "unreadable" in t.withheld


def test_previous_session_decision(tmp_path):
    p = tmp_path / "on.db"
    con = sqlite3.connect(p)
    con.execute("CREATE TABLE nights (decision_date TEXT, recorded_at TEXT, traded INTEGER, reason TEXT)")
    con.execute("CREATE TABLE outcomes (decision_date TEXT, graded_at TEXT, traded INTEGER)")
    con.execute("INSERT INTO nights VALUES ('2026-11-19', '2026-11-20T01:30:00Z', 1, 'gated in')")
    con.execute("INSERT INTO outcomes VALUES ('2026-11-18', '2026-11-20T01:30:00Z', 1)")
    con.commit()
    con.close()
    spec = {"id": "overnight-shadow/1", "name": "ON", "db": str(p), "table": "nights", "day": "decision_date",
            "clock": "recorded_at", "status": "traded", "reason": "reason", "counts": [1],
            "status_words": {"1": "traded the night"}, "count_table": "outcomes", "count_day": "decision_date",
            "count_clock": "graded_at", "count_status": "traded", "need": 250, "unit": "nights",
            "decision": "previous_session"}
    t = S.ledger_trial(spec, "pre_open", SESSION, PREV, PRE)
    assert t.today == "traded the night (2026-11-19)" and t.have == 1


def test_selector_choices_without_outcomes(tmp_path):
    p = tmp_path / "sel.db"
    con = sqlite3.connect(p)
    con.execute("CREATE TABLE decisions (day TEXT, chooser TEXT, choice TEXT, decided_at TEXT)")
    con.execute("CREATE TABLE outcomes (day TEXT, play TEXT, dollars REAL, graded_at TEXT)")
    con.execute("INSERT INTO decisions VALUES ('2026-11-20', 'default', 'no_trade', '2026-11-20T19:46:01+00:00')")
    con.execute("INSERT INTO outcomes VALUES ('2026-11-19', 'fly_1500', 42.0, '2026-11-19T21:10:01+00:00')")
    con.commit()
    con.close()
    t = S.selector({"id": "selector/1", "name": "Sel", "db": str(p)}, "post_close", SESSION, POST)
    assert t.today == "default: no_trade" and t.have == 1
    shown = {k: v for k, v in t.to_dict(POST).items() if k not in ("source", "registration")}
    assert "42" not in json.dumps(shown)


def test_plays_names_only(tmp_path):
    p = tmp_path / "plays.db"
    con = sqlite3.connect(p)
    con.execute("CREATE TABLE nights (decision_date TEXT, recorded_at TEXT, choices_json TEXT)")
    con.execute("CREATE TABLE outcomes (decision_date TEXT, graded_at TEXT)")
    choices = [{"play": "reversal_5d", "on": True, "expected_net_bp": 15.76, "p_positive": 0.99},
               {"play": "post_earnings_surprise", "on": False, "held_back": "279 nights of record, under 1000"}]
    con.execute("INSERT INTO nights VALUES ('2026-11-20', '2026-11-21T01:50:13Z', ?)", (json.dumps(choices),))
    con.commit()
    con.close()
    t = S.plays({"id": "desk-plays", "name": "Plays", "db": str(p)}, "post_close", SESSION, PREV, POST)
    assert t.today == "night of 2026-11-20: on reversal_5d" and "held back" in t.withheld
    shown = json.dumps({k: v for k, v in t.to_dict(POST).items() if k not in ("source", "registration")})
    assert "15.76" not in shown and "0.99" not in shown


# ── records, files, live state ───────────────────────────────────────────────

def _records(generated_at: str) -> bytes:
    return json.dumps({"schema": "gex-records/1", "status": "ok", "generated_at": generated_at,
                       "counts": {"INTERIM": 1}, "spent": [{"id": "x"}], "errors": {"trader": "unreadable"},
                       "forward": [{"id": "rules-2", "name": "BUY/SELL call", "source": "panel #7", "have": 12,
                                    "need": 100, "unit": "entries", "status": "INTERIM"}]}).encode()


def test_records_trials_counts_only():
    sec, trials = S.records("u", POST, fetch=lambda u, t: _records("2026-11-21T03:21:00+00:00"))
    assert sec.status == "ok" and "trader: unreadable" in sec.problems
    assert trials[0].card(POST)["label"] == "unproven, 12 of 100"
    b = B.build_brief("post_close", SESSION, POST, [sec], trials, as_of_registered=True, generated_at=POST)
    assert b["sections"][0]["status"] == "ok"           # read 60 s late: inside the live grace
    assert "read live 60 s after the brief's clock" in b["sections"][0]["lines"]
    assert not any(p["source"] == "records" and "read live" in p["detail"] for p in b["data_problems"])


def test_records_read_long_after_clock_not_used():
    sec, trials = S.records("u", POST, fetch=lambda u, t: _records("2026-11-22T12:00:00+00:00"))
    b = B.build_brief("post_close", SESSION, POST, [sec], trials, as_of_registered=False, generated_at=z("2026-11-22T12:00:00Z"))
    assert b["sections"][0]["status"] == "after_clock" and b["trials"][0]["have"] is None


def test_records_unreachable_is_unknown():
    def boom(u, t):
        raise OSError("refused")
    sec, trials = S.records("u", POST, fetch=boom)
    assert sec.status == "unknown" and trials == []


def test_desk_health_and_evening(tmp_path):
    h = tmp_path / "health"
    h.mkdir()
    (h / "2026-11-19.json").write_text(json.dumps({"day": "2026-11-19", "checked_at": "2026-11-20T07:55:02Z",
                                                    "checks": 10, "ok": ["prices"], "problems": ["fund files late"]}))
    (h / "2026-11-20.json").write_text(json.dumps({"day": "2026-11-20", "checked_at": "2026-11-21T07:55:02Z",
                                                    "checks": 10, "ok": [], "problems": []}))
    sec = S.desk_health(str(h), SESSION, POST)
    assert sec.status == "ok" and sec.facts["day"] == "2026-11-19" and sec.problems == ("2026-11-19: fund files late",)
    e = tmp_path / "evening"
    e.mkdir()
    (e / "2026-11-19.json").write_text(json.dumps({"day": "2026-11-19", "computed_at": "2026-11-20T03:02:00Z",
                                                    "text": {"body": "Stocks -1.0%"}, "missing": []}))
    pre = S.desk_evening(str(e), "pre_open", SESSION, PREV, PRE)
    post = S.desk_evening(str(e), "post_close", SESSION, PREV, POST)
    assert pre.lines == ("Stocks -1.0%",) and not pre.problems
    assert "not 2026-11-20" in post.problems[0]


def test_gex_withheld_is_a_problem_scheduled_stop_is_not():
    def state(reason):
        return lambda u, t: json.dumps({"served_at": POST.timestamp(), "current_gex": {"status": "unavailable", "reason": reason},
                                        "delayed_gex": {"status": "stale", "age_seconds": 600}}).encode()
    assert S.gex_state("u", POST, fetch=state("scheduled_stop")).problems == ()
    assert S.gex_state("u", POST, fetch=state("strike_window")).problems == ("current GEX withheld: strike_window",)


def test_paper_record_not_supplied(tmp_path):
    sec = S.paper_record(None, "post_close")
    assert sec.status == "not_supplied" and "no call is graded in R" in sec.problems[0]
    missing = S.paper_record(str(tmp_path / "summary.json"), "post_close", POST)
    assert missing.status == "not_supplied"


def _paper(tmp_path, **over):
    doc = {"schema": "desk-paper-summary/1", "run_id": "r1", "as_of": "2026-11-20T21:50:30Z", "paper_only": True,
           "errors": {"selector": "ledger locked"},
           "modules": [
               {"module_id": "fly-shadow/1", "name": "Fly", "look": {"status": "COLLECTING", "have": 6, "need": 100,
                "unit": "traded sessions"}, "grades": {"graded": 6, "no_trade": 1}, "stats": None,
                "stats_withheld": "registration: one look at 100", "stats_gross_only": {"mean_r": 9.9}},
               {"module_id": "x/1", "name": "Open one", "look": {"status": "LOOK DUE", "have": 30, "need": 30},
                "grades": {"graded": 30}, "stats": {"n": 30, "mean_r": 0.125, "null_mean_r": -0.05,
                                                     "excess_mean_r": 0.175}},
               {"module_id": "selector/llm", "name": "LLM chooser", "look": {"status": "NO LOOK"}, "grades": {},
                "stats": None}],
           "desk": {"modules": 3, "graded": 36, "looks": {"COLLECTING": 1, "LOOK DUE": 1, "NO LOOK": 1}}}
    doc.update(over)
    p = tmp_path / "summary.json"
    p.write_text(json.dumps(doc))
    return str(p)


def test_paper_record_follows_its_disclosure(tmp_path):
    sec = S.paper_record(_paper(tmp_path), "post_close", POST)
    text_ = "\n".join(sec.lines)
    assert sec.status == "ok" and sec.source_clock == z("2026-11-20T21:50:30Z")
    assert "outcomes withheld (registration: one look at 100)" in text_ and "9.9" not in text_   # no gross-only
    assert "mean +0.125 vs null -0.050" in text_                     # stats copied only where supplied
    assert "the owner runs the registered look once (not a pass)" in text_
    assert "description, not evidence" in text_ and "of None" not in text_
    assert any("selector: ledger locked" in p for p in sec.problems)


def test_paper_record_after_clock_and_stale(tmp_path):
    late = S.paper_record(_paper(tmp_path, as_of="2026-11-21T07:40:00Z"), "post_close", POST)
    b = B.build_brief("post_close", SESSION, POST, [late], [], as_of_registered=True, generated_at=POST)
    assert b["sections"][0]["status"] == "after_clock" and b["sections"][0]["lines"] == []
    old = S.paper_record(_paper(tmp_path, as_of="2026-11-18T21:50:00Z"), "post_close", POST)
    assert any("older than 36 h" in p for p in old.problems)


def test_paper_record_refuses_wrong_schema_or_not_paper(tmp_path):
    assert S.paper_record(_paper(tmp_path, schema="other/1"), "post_close", POST).status == "unknown"
    assert S.paper_record(_paper(tmp_path, paper_only=False), "post_close", POST).status == "unknown"


# The parity fixture. This block (PARITY_JSON, PARITY_SHA256, PARITY_MONTH, PARITY_EXPECTED) is the same, byte for
# byte, in 3pacs/gex agentic-20261105/tests/test_desk_measure.py and 3pacs/GRID tests/test_desk_brief.py: the
# monthly readout and the desk brief must count one synthetic summary the same way. Change it in both or in neither.
PARITY_JSON = (
    '[{"grades":{"graded":100},"look":{"have":100,"id":"p-pass","looked_at":"2026-11-03T21:00:00+00:00","need"'
    ':100,"result":"PASS","status":"SPENT","unit":"graded days"},"module_id":"p/pass","name":"p/pass","stats":'
    '{"excess_boot_lb":0.031,"excess_mean_r":0.12,"level":0.975,"mean_r":0.12,"n":100,"null_mean_r":0.0,"perm_'
    'p":0.004},"trades":120},{"grades":{"graded":100},"look":{"have":100,"id":"p-fail","looked_at":"2026-11-10'
    'T21:00:00+00:00","need":100,"result":"FAIL","status":"SPENT","unit":"graded days"},"module_id":"p/fail","'
    'name":"p/fail","stats":{"excess_boot_lb":0.031,"excess_mean_r":0.12,"level":0.975,"mean_r":0.12,"n":100,"'
    'null_mean_r":0.0,"perm_p":0.004},"trades":120},{"grades":{"graded":100},"look":{"have":100,"id":"p-under"'
    ',"looked_at":"2026-10-28T21:00:00+00:00","need":100,"result":"UNDERPOWERED","status":"SPENT","unit":"grad'
    'ed days"},"module_id":"p/under","name":"p/under","stats":{"excess_boot_lb":0.031,"excess_mean_r":0.12,"le'
    'vel":0.975,"mean_r":0.12,"n":100,"null_mean_r":0.0,"perm_p":0.004},"trades":120},{"grades":{"graded":100}'
    ',"look":{"citable":false,"have":100,"id":"p-lapsed","looked_at":"2026-10-20T21:00:00+00:00","need":100,"r'
    'esult":"PASS","status":"SPENT","unit":"graded days"},"module_id":"p/lapsed","name":"p/lapsed","stats":{"e'
    'xcess_boot_lb":0.031,"excess_mean_r":0.12,"level":0.975,"mean_r":0.12,"n":100,"null_mean_r":0.0,"perm_p":'
    '0.004},"trades":120},{"grades":{"graded":100},"look":{"agrees_with_source":false,"have":100,"id":"p-dispu'
    'ted","looked_at":"2026-11-05T21:00:00+00:00","need":100,"result":"PASS","status":"SPENT","unit":"graded d'
    'ays"},"module_id":"p/disputed","name":"p/disputed","stats":{"excess_boot_lb":0.2109,"excess_mean_r":0.511'
    ',"level":0.975,"mean_r":0.4321,"n":77,"null_mean_r":-0.0789,"perm_p":0.0017},"trades":120},{"grades":{"gr'
    'aded":100},"look":{"have":100,"id":"p-open","need":100,"status":"COLLECTING","unit":"graded days"},"modul'
    'e_id":"p/open","name":"p/open","stats":{"excess_boot_lb":0.2109,"excess_mean_r":0.511,"level":0.975,"mean'
    '_r":0.4321,"n":77,"null_mean_r":-0.0789,"perm_p":0.0017},"trades":120},{"grades":{"graded":100},"look":{"'
    'due":"decision look","have":100,"id":"p-due","need":100,"status":"LOOK DUE","unit":"graded days"},"module'
    '_id":"p/due","name":"p/due","stats":{"excess_boot_lb":0.2109,"excess_mean_r":0.511,"level":0.975,"mean_r"'
    ':0.4321,"n":77,"null_mean_r":-0.0789,"perm_p":0.0017},"trades":120},{"grades":{"graded":100},"look":{"hav'
    'e":100,"id":"p-nolook","need":100,"status":"NO LOOK","unit":"graded days"},"module_id":"p/nolook","name":'
    '"p/nolook","stats":{"excess_boot_lb":0.2109,"excess_mean_r":0.511,"level":0.975,"mean_r":0.4321,"n":77,"n'
    'ull_mean_r":-0.0789,"perm_p":0.0017},"trades":120},{"grades":{"graded":100},"look":{"cleared":0,"have":10'
    '0,"id":"q-L1","k":12,"looked_at":"2026-11-12T22:00:00+00:00","need":100,"result":"LOOK TAKEN","status":"S'
    'PENT","unit":"graded days"},"module_id":"q/L1","name":"q/L1","stats":null,"trades":null},{"grades":{"grad'
    'ed":100},"look":{"agrees_with_source":false,"citable":false,"cleared":4177,"have":100,"id":"q-L2","k":931'
    '1,"looked_at":"2026-11-19T22:00:00+00:00","need":100,"result":"LOOK TAKEN","source_suspect":true,"status"'
    ':"SPENT","unit":"graded days"},"module_id":"q/L2","name":"q/L2","stats":null,"trades":null}]'
)
PARITY_SHA256 = '31395d9acd4f44637103e293bc57dca3d0af177c30ef9e00bd039f25be8c37a9'
PARITY_MONTH = '2026-11'
PARITY_EXPECTED = {
    'passed': ['p/pass'], 'retired': ['p/fail', 'p/lapsed'], 'unresolved': ['p/under', 'p/disputed'],
    'in_month': {'passed': 1, 'retired': 1, 'unresolved': 1},
    'thesis': {'p/pass': 'strengthened', 'p/fail': 'weakened', 'p/under': 'unresolved', 'p/lapsed': 'unresolved',
               'p/disputed': 'unresolved'},
    # q/L2 stored a positive cleared count, but its source disputes it: unresolved, counts withheld
    'queue': {'q/L1': 'unresolved', 'q/L2': 'unresolved'},
    'queue_counts': {'q/L1': (0, 12), 'q/L2': (None, None)},
    # figures the fixture gives only to rows whose R or counts must stay out: the disputed look, the disputed
    # queue-wide look and every look not spent
    'kept_out': ['0.4321', '0.432', '0.0789', '0.079', '0.511', '0.2109', '0.211', '0.0017', '4177', '9311'],
}


def _spent(mid, result, looked_at, **look):
    stats = look.pop("stats", {"n": 100, "mean_r": 0.12, "null_mean_r": 0.0, "excess_mean_r": 0.12})
    return {"module_id": mid, "name": mid, "trades": 120, "grades": {"graded": 100}, "stats": stats,
            "look": {"id": mid.replace("/", "-"), "status": "SPENT", "have": 100, "need": 100, "unit": "graded days",
                     "result": result, "looked_at": looked_at, **look}}


def test_paper_record_without_a_month_is_unchanged(tmp_path):
    sec = S.paper_record(_paper(tmp_path), "post_close", POST)
    assert "measure" not in sec.facts and not any("desk measure" in line for line in sec.lines)


def test_desk_measure_with_no_spent_look_is_zero_and_says_so(tmp_path):
    """Collecting, look-due and no-look modules add nothing to the measure; a displayed running mean is not a pass."""
    sec = S.paper_record(_paper(tmp_path), "post_close", POST, month="2026-11")
    assert sec.lines[-1] == ("desk measure, 2026-11 (to date in brackets): forward looks passed 0 (0), "
                             "modules retired 0 (0), looks closed unresolved 0 (0); no look has been spent")
    m = sec.facts["measure"]
    assert (m["month"], m["passed"]["to_date"], m["retired"]["to_date"], m["unresolved"]["to_date"]) == ("2026-11", 0, 0, 0)
    assert m["queue_looks"] == []


def test_desk_measure_counts_pass_fail_unresolved_and_a_lapsed_pass(tmp_path):
    mods = [_spent("a/pass", "PASS", "2026-11-03T21:00:00+00:00"),
            _spent("b/fail", "FAIL", "2026-11-10T21:00:00+00:00"),
            _spent("c/under", "UNDERPOWERED", "2026-10-28T21:00:00+00:00"),
            _spent("d/lapsed", "PASS", "2026-10-20T21:00:00+00:00", citable=False),
            _spent("e/citable", "PASS", "2026-10-21T21:00:00+00:00", citable=True),
            {"module_id": "f/collect", "name": "f/collect", "trades": 3, "grades": {},
             "look": {"status": "COLLECTING", "have": 3, "need": 100}, "stats": {"n": 3, "mean_r": 0.77}}]
    sec = S.paper_record(_paper(tmp_path, modules=mods), "post_close", POST, month="2026-11")
    tail = sec.lines[-5:]
    assert tail[0] == ("desk measure, 2026-11 (to date in brackets): forward looks passed 1 (2), "
                       "modules retired 1 (2), looks closed unresolved 0 (1)")
    assert tail[1] == "passed its forward look: a/pass (2026-11-03); e/citable (2026-10-21)"
    assert tail[2] == "retired: b/fail (look failed, 2026-11-10); d/lapsed (pass no longer citable, 2026-10-20)"
    assert tail[3] == "closed unresolved: c/under (UNDERPOWERED, 2026-10-28)"
    assert tail[4] == "results logged in 2026-11: a/pass strengthened; b/fail weakened"
    assert sec.lines[-6].startswith("desk: 3 modules")              # the measure follows the summary's own desk line
    m = sec.facts["measure"]
    assert [(k, m[k]["in_month"], m[k]["to_date"]) for k in ("passed", "retired", "unresolved")] == [
        ("passed", 1, 2), ("retired", 1, 2), ("unresolved", 0, 1)]
    assert [(r["result"], r["thesis"]) for r in m["retired"]["modules"]] == [("FAIL", "weakened"), ("PASS", "unresolved")]
    assert not any("0.77" in line for line in tail)                 # the measure adds no figure of its own
    october = S.paper_record(_paper(tmp_path, modules=mods), "post_close", POST, month="2026-10")
    assert october.lines[-1] == ("results logged in 2026-10: e/citable strengthened; d/lapsed unresolved; "
                                 "c/under unresolved")           # a lapsed pass keeps its PASS; its thesis is unresolved now


def test_desk_measure_a_spent_look_that_differs_from_its_source_is_unresolved_with_no_figures(tmp_path):
    odd = {"n": 100, "mean_r": 0.4321, "null_mean_r": -0.0789, "excess_mean_r": 0.511}
    mods = [_spent("a/disputed-pass", "PASS", "2026-11-03T21:00:00Z", agrees_with_source=False, stats=odd),
            _spent("b/disputed-fail", "FAIL", "2026-11-04T21:00:00Z", agrees_with_source=False, stats=odd),
            _spent("c/agreed", "PASS", "2026-11-05T21:00:00Z", agrees_with_source=True)]
    sec = S.paper_record(_paper(tmp_path, modules=mods), "post_close", POST, month="2026-11")
    text_ = "\n".join(sec.lines)
    m = sec.facts["measure"]
    assert [r["module_id"] for r in m["passed"]["modules"]] == ["c/agreed"] and m["retired"]["to_date"] == 0
    assert [(r["module_id"], r["thesis"]) for r in m["unresolved"]["modules"]] == [
        ("a/disputed-pass", "unresolved"), ("b/disputed-fail", "unresolved")]
    assert ("desk measure, 2026-11 (to date in brackets): forward looks passed 1 (1), modules retired 0 (0), "
            "looks closed unresolved 2 (2)") in text_
    assert ("closed unresolved: a/disputed-pass (stored result PASS, the record differs from its source, 2026-11-03); "
            "b/disputed-fail (stored result FAIL, the record differs from its source, 2026-11-04)") in text_
    start = next(i for i, line in enumerate(sec.lines) if line.startswith("desk measure, 2026-11"))
    measure_text = "\n".join(sec.lines[start:]) + json.dumps(sec.facts["measure"])
    for leaked in ("0.432", "0.079", "0.511"):
        assert leaked not in measure_text                           # no R in the measure's lines or facts
    without = S.paper_record(_paper(tmp_path, modules=mods), "post_close", POST)
    assert sec.lines[:len(without.lines)] == without.lines          # every earlier line is as it was before the measure


def test_desk_measure_parity_fixture_counts_as_the_monthly_readout_counts_it(tmp_path):
    """The same block and the same expectations are in 3pacs/gex agentic-20261105/tests/test_desk_measure.py."""
    assert hashlib.sha256(PARITY_JSON.encode()).hexdigest() == PARITY_SHA256
    lines, facts = S.desk_measure(json.loads(PARITY_JSON), PARITY_MONTH)
    for key in ("passed", "retired", "unresolved"):
        assert [r["module_id"] for r in facts[key]["modules"]] == PARITY_EXPECTED[key]
        assert (facts[key]["in_month"], facts[key]["to_date"]) == (PARITY_EXPECTED["in_month"][key], len(PARITY_EXPECTED[key]))
    assert {r["module_id"]: r["thesis"] for key in ("passed", "retired", "unresolved")
            for r in facts[key]["modules"]} == PARITY_EXPECTED["thesis"]
    assert {q["module_id"]: q["thesis"] for q in facts["queue_looks"]} == PARITY_EXPECTED["queue"]
    assert {q["module_id"]: (q["cleared"], q["k"]) for q in facts["queue_looks"]} == PARITY_EXPECTED["queue_counts"]
    out = "\n".join(lines) + json.dumps(facts)
    for figure in PARITY_EXPECTED["kept_out"]:
        assert figure not in out                                    # an open result's R stays out of the new lines
    with_month = S.paper_record(_paper(tmp_path, modules=json.loads(PARITY_JSON)), "post_close", POST, month=PARITY_MONTH)
    without = S.paper_record(_paper(tmp_path, modules=json.loads(PARITY_JSON)), "post_close", POST)
    assert with_month.lines[:len(without.lines)] == without.lines   # the existing brief lines are unchanged
    assert list(with_month.lines[len(without.lines):]) == lines


def test_desk_measure_adds_no_figure_for_a_look_that_is_not_spent(tmp_path):
    """COLLECTING, LOOK DUE and NO LOOK: the measure counts nothing and names nothing, whatever the summary carries."""
    odd = {"n": 77, "mean_r": 0.4321, "null_mean_r": -0.0789, "excess_mean_r": 0.511}
    mods = [{"module_id": f"m/{i}", "name": f"m/{i}", "trades": 77, "grades": {}, "stats": odd,
             "look": {"status": status, "have": 77, "need": 100}} for i, status in enumerate(("COLLECTING", "LOOK DUE", "NO LOOK"))]
    sec = S.paper_record(_paper(tmp_path, modules=mods), "post_close", POST, month="2026-11")
    assert sec.lines[-1].endswith("looks closed unresolved 0 (0); no look has been spent")
    assert "0.432" not in sec.lines[-1] and "0.432" not in json.dumps(sec.facts["measure"])


def test_desk_measure_names_a_queue_wide_look_apart(tmp_path):
    lab = {"module_id": "exit-lab/L1", "name": "exit lab, look 1", "trades": None, "grades": {}, "stats": None,
           "look": {"id": "exit-lab-L1", "status": "SPENT", "result": "LOOK TAKEN", "looked_at": "2026-11-12T22:00:00Z",
                    "cleared": 0, "k": 12, "sessions": 60, "sessions_need": 60}}
    due = {"module_id": "exit-lab/L2", "name": "exit lab, look 2", "trades": None, "grades": {}, "stats": None,
           "look": {"status": "LOOK DUE", "sessions": 121, "sessions_need": 120}}
    sec = S.paper_record(_paper(tmp_path, modules=[lab, due]), "post_close", POST, month="2026-11")
    assert sec.lines[-3].startswith("desk measure, 2026-11 (to date in brackets): forward looks passed 0 (0), "
                                    "modules retired 0 (0), looks closed unresolved 0 (0)")
    assert "no look has been spent" not in sec.lines[-3]
    assert sec.lines[-2] == "queue-wide looks taken (not modules): exit lab, look 1 (2026-11-12, cleared 0 of 12)"
    assert sec.lines[-1] == "results logged in 2026-11: exit lab, look 1 unresolved"
    lab["look"]["cleared"] = 2
    again = S.paper_record(_paper(tmp_path, modules=[lab]), "post_close", POST, month="2026-12")
    assert again.facts["measure"]["queue_looks"][0]["thesis"] == "strengthened"
    assert not any(line.startswith("results logged") for line in again.lines)               # looked in November


def test_desk_measure_withholds_the_counts_of_a_queue_wide_look_its_source_disputes():
    """The paper record marks a look copied from a lab whose source is flagged SPENT with agrees_with_source false
    and keeps the stored candidate counts. The measure names it apart, unresolved, without those counts."""
    def lab(n, day, **look):
        return {"module_id": f"exit-lab/L{n}", "name": f"exit lab, look {n}", "trades": None, "stats": None,
                "look": {"id": f"exit-lab-L{n}", "status": "SPENT", "result": "LOOK TAKEN", "looked_at": f"2026-11-{day}T22:00:00Z",
                         **look}}
    passed = {"module_id": "a/pass", "name": "a pass", "trades": 120,
              "look": {"id": "a-pass", "status": "SPENT", "result": "PASS", "looked_at": "2026-11-03T21:00:00Z"}}
    modules = [lab(1, 12, cleared=4177, k=9311, source_suspect=True, citable=False, agrees_with_source=False),
               lab(2, 13, cleared=3, k=12), passed]
    lines, facts = S.desk_measure(modules, "2026-11")
    assert lines[0] == ("desk measure, 2026-11 (to date in brackets): forward looks passed 1 (1), modules retired 0 (0), "
                        "looks closed unresolved 0 (0)")                          # the trade totals are unchanged
    assert lines[2] == ("queue-wide looks taken (not modules): exit lab, look 1 (2026-11-12, source disputed; counts "
                        "withheld); exit lab, look 2 (2026-11-13, cleared 3 of 12)")
    assert lines[3] == "results logged in 2026-11: a pass strengthened; exit lab, look 1 unresolved; exit lab, look 2 strengthened"
    assert [(q["module_id"], q["look_id"], q["looked_at"], q["cleared"], q["k"], q["thesis"], q["differs_from_source"])
            for q in facts["queue_looks"]] == [
        ("exit-lab/L1", "exit-lab-L1", "2026-11-12T22:00:00Z", None, None, "unresolved", True),
        ("exit-lab/L2", "exit-lab-L2", "2026-11-13T22:00:00Z", 3, 12, "strengthened", False)]
    for leaked in ("4177", "9311"):
        assert leaked not in "\n".join(lines) + json.dumps(facts)


def test_desk_measure_is_dropped_with_the_section_when_the_summary_is_after_the_clock(tmp_path):
    late = S.paper_record(_paper(tmp_path, as_of="2026-11-21T07:40:00Z", modules=[_spent("a/pass", "PASS", "2026-11-03T21:00:00Z")]),
                          "post_close", POST, month="2026-11")
    b = B.build_brief("post_close", SESSION, POST, [late], [], as_of_registered=True, generated_at=POST)
    assert b["sections"][0]["status"] == "after_clock" and b["sections"][0]["facts"] == {}


def test_desk_measure_wording_does_not_trip_the_finding_words(tmp_path):
    """The local wording is dropped when it uses a word that states a finding; the measure's own lines use none."""
    sec = S.paper_record(_paper(tmp_path, modules=[_spent("a/pass", "PASS", "2026-11-03T21:00:00Z"),
                                                   _spent("b/fail", "FAIL", "2026-11-10T21:00:00Z")]),
                         "post_close", POST, month="2026-11")
    for line in sec.lines[-4:]:
        assert B.FINDING_WORDS.search(line) is None, line


def test_collect_gives_the_paper_record_the_session_month(tmp_path, monkeypatch):
    from scripts import desk_brief as CLI

    seen = {}
    monkeypatch.setattr(S, "paper_record", lambda path, kind, as_of, **kw: seen.update(kw) or B.Section(
        "paper_record", "Paper", "not_supplied", "x"))
    for name in ("market_state", "desk_sector_state", "calendar", "desk_evening", "receipts", "gex_state", "desk_health"):
        monkeypatch.setattr(S, name, lambda *a, **k: B.Section("s", "S", "not_supplied", "x"))
    monkeypatch.setattr(S, "records", lambda *a, **k: (B.Section("records", "R", "not_supplied", "x"), []))
    month_end = B.SessionTimes(date(2026, 11, 30), datetime(2026, 11, 30, 14, 30, tzinfo=UTC),
                               datetime(2026, 11, 30, 21, 0, tzinfo=UTC))
    as_of = B.default_as_of("post_close", month_end)
    assert as_of.strftime("%Y-%m") == "2026-12"                    # the clock is already in the next UTC month
    cfg = {"desk_evening_dir": "x", "records_url": "x", "receipts_dir": "x", "gex_state_url": "x", "desk_health_dir": "x"}
    CLI.collect("post_close", month_end, date(2026, 11, 27), as_of, cfg, None)
    assert seen == {"month": "2026-11"}


# ── market state (sqlite engine: same table and writer as production) ────────

def test_market_state_latest_before_clock(tmp_path):
    eng = create_engine(f"sqlite:///{tmp_path / 'ms.db'}")
    MS.ensure_table(eng)
    rec = {"variables": {"vix": {"status": "ok", "label": "high", "robust_z": 3.1, "obs_date": "2026-11-19"},
                         "dix": {"status": "ok", "label": "normal", "robust_z": 0.2},
                         "dealer_gamma": {"status": "no_baseline"}},
           "gamma_state": {"status": "ok", "regime": "SHORT_GAMMA", "spot_vs_flip": "below", "obs_date": "2026-11-19"},
           "events": {"within_14d": [{"date": "2026-11-25", "event": "gdp"}]}, "coverage": {"ok": 2}}
    with eng.begin() as c:
        c.execute(text("INSERT INTO market_state_daily (as_of_date, rule, record, computed_at) VALUES "
                       "('2026-11-19', 'market-state/1', :r, '2026-11-20 23:15:41')"), {"r": json.dumps(rec)})
        c.execute(text("INSERT INTO market_state_daily (as_of_date, rule, record, computed_at) VALUES "
                       "('2026-11-20', 'market-state/1', :r, '2026-11-21 23:15:00')"), {"r": json.dumps(rec)})
    sec = S.market_state(eng, "post_close", SESSION, POST, PREV)
    assert sec.status == "ok" and sec.facts["record_date"] == "2026-11-19"   # 11-20's row was computed after the clock
    assert any("vix high (z +3.10" in line for line in sec.lines)
    assert any("dealer_gamma (no_baseline)" in line for line in sec.lines)
    assert sec.problems == ()                           # the writer's normal one-session lag is not a problem
    late = S.market_state(eng, "post_close", SESSION, POST, DAY)
    assert "normally has 2026-11-20" in late.problems[0]
    pre = S.market_state(eng, "pre_open", SESSION, PRE)
    assert pre.status == "empty"                       # 11-19's row was computed after 09:00 ET on 11-20


def test_market_state_2_stale_inputs_are_not_usable(tmp_path):
    # market-state/2 (#1303): a stale input keeps its reading but is not ok, so the brief must not call it notable.
    eng = create_engine(f"sqlite:///{tmp_path / 'ms.db'}")
    MS.ensure_table(eng)
    rec = {"variables": {"vix": {"status": "stale", "label": "high", "robust_z": 3.1, "obs_date": "2026-11-12",
                                 "freshness": {"status": "stale", "age": 5, "unit": "sessions", "limit": 2}}},
           "gamma_state": {"status": "stale", "regime": "SHORT_GAMMA", "obs_date": "2026-11-18"},
           "coverage": {"ok": 0, "stale": 1}}
    with eng.begin() as c:
        c.execute(text("INSERT INTO market_state_daily (as_of_date, rule, record, computed_at) VALUES "
                       "('2026-11-19', 'market-state/2', :r, '2026-11-20 23:15:41')"), {"r": json.dumps(rec)})
    sec = S.market_state(eng, "post_close", SESSION, POST, PREV)
    assert sec.status == "ok" and "rule market-state/2" in sec.lines[0]
    assert "away from normal: none" in sec.lines and "not usable: vix (stale)" in sec.lines
    assert "dealer gamma: stale" in sec.lines and any("stale 1" in line for line in sec.lines)


# ── provisional market state at the close (#1312, display only) ──────────────

_DECISION = {"variables": {"vix": {"status": "ok", "label": "high", "robust_z": 3.1, "obs_date": "2026-11-18"}},
             "events": {"within_14d": [{"date": "2026-11-25", "event": "gdp"}]}, "coverage": {"ok": 1},
             "pending": {"release_surprise": "x"}}


def _provisional_rec(day="2026-11-20", **over):
    closes = {"2026-11-20": "2026-11-20T21:00:00+00:00", "2026-11-19": "2026-11-19T21:00:00+00:00"}[day]
    rec = {"as_of": day, "rule": "market-state/2", "provisional": True, "decision_use": "display_only",
           "label": MS.PROVISIONAL_LABEL.format(day=day, cutoff=closes), "availability_cutoff": closes,
           "variables": {"hy_spread": {"status": "ok", "label": "low", "robust_z": -2.2, "obs_date": "2026-11-19"},
                         "dealer_gamma": {"status": "stale"}},
           "gamma_state": {"status": "stale", "obs_date": "2026-11-19"},
           "events": {"within_14d": [{"date": "2026-11-27", "event": "provisional-only-event"}]},
           "coverage": {"ok": 1, "stale": 1}}
    rec.update(over)
    return rec


def _ms_engine(tmp_path, decision=(), provisional=()):
    """decision / provisional: (session, computed_at as stored, record) rows."""
    tmp_path.mkdir(parents=True, exist_ok=True)
    eng = create_engine(f"sqlite:///{tmp_path / 'ms.db'}")
    MS.ensure_table(eng)
    with eng.begin() as c:
        for day, at, rec in decision:
            c.execute(text("INSERT INTO market_state_daily (as_of_date, rule, record, computed_at) VALUES "
                           "(:d, 'market-state/2', :r, :at)"), {"d": day, "r": json.dumps(rec), "at": at})
    if provisional:
        MS.ensure_provisional_table(eng)
        with eng.begin() as c:
            for day, at, rec in provisional:
                c.execute(text("INSERT INTO market_state_provisional (as_of_date, rule, record, computed_at) VALUES "
                               "(:d, 'market-state/2', :r, :at)"), {"d": day, "r": json.dumps(rec), "at": at})
    return eng


def test_post_close_shows_the_provisional_record_apart_from_the_decision_record(tmp_path):
    eng = _ms_engine(tmp_path, decision=[("2026-11-19", "2026-11-20 23:15:41", _DECISION)],
                     provisional=[("2026-11-20", "2026-11-20 21:15:30", _provisional_rec())])
    sec = S.market_state(eng, "post_close", SESSION, POST, PREV)
    assert sec.status == "ok" and sec.problems == ()
    assert "market_state_provisional" in sec.source and sec.source.startswith("griddb market_state_daily")
    # The decision record's lines come first, exactly as without a provisional record; every line the
    # provisional record adds is prefixed.
    assert sec.lines == (
        "record for session 2026-11-19 (rule market-state/2), computed 2026-11-20T23:15:41Z",
        "coverage: ok 1",
        "away from normal: vix high (z +3.10, observed 2026-11-18)",
        ("PROVISIONAL (display only): record for session 2026-11-20 (rule market-state/2), from the inputs GRID "
         "held at the close (2026-11-20T21:00:00Z); computed 2026-11-20T21:15:30Z, 16 min after the close. The "
         "session's decision record is written the next evening (#1191) and nothing that decides reads this one"),
        "PROVISIONAL (display only): coverage: ok 1, stale 1",
        "PROVISIONAL (display only): away from normal: hy_spread low (z -2.20, observed 2026-11-19)",
        "PROVISIONAL (display only): not usable: dealer_gamma (stale)",
        "PROVISIONAL (display only): dealer gamma: stale",
    )
    alone = S.market_state(_ms_engine(tmp_path / "alone", decision=[("2026-11-19", "2026-11-20 23:15:41", _DECISION)]),
                           "post_close", SESSION, POST, PREV)
    assert sec.lines[:3] == alone.lines and alone.source == "griddb market_state_daily"
    # The decision record's facts are its own; the provisional record's sit under their own key.
    assert sec.facts["record_date"] == "2026-11-19" and sec.source_clock == z("2026-11-20T23:15:41Z")
    assert sec.facts["notable"] == ["vix high (z +3.10, observed 2026-11-18)"]
    assert sec.facts["events"] == _DECISION["events"] and sec.facts["pending"] == ["release_surprise"]
    p = sec.facts["provisional"]
    assert p["record_date"] == "2026-11-20" and p["decision_use"] == "display_only"
    assert p["table"] == "market_state_provisional" and p["computed_at"] == "2026-11-20T21:15:30Z"
    assert p["availability_cutoff"] == "2026-11-20T21:00:00Z" and p["minutes_after_close"] == 16
    assert p["notable"] == ["hy_spread low (z -2.20, observed 2026-11-19)"]
    assert p["label"].startswith("Provisional, display only")
    assert "provisional-only-event" not in json.dumps({k: v for k, v in sec.facts.items() if k != "provisional"})
    # The calendar section copies the decision record's release list, never the provisional one's.
    cal = S.calendar(SESSION, POST, market_events=sec.facts.get("events"))
    assert not any("provisional-only-event" in ln for ln in cal.lines)
    md = B.render_markdown(B.build_brief("post_close", SESSION, POST, [sec], [], as_of_registered=True,
                                         generated_at=POST))
    assert "- PROVISIONAL (display only): record for session 2026-11-20" in md


def test_provisional_record_not_shown_once_the_decision_record_is_there(tmp_path):
    eng = _ms_engine(tmp_path, decision=[("2026-11-19", "2026-11-20 23:15:41", _DECISION),
                                         ("2026-11-20", "2026-11-21 01:00:00", _DECISION)],
                     provisional=[("2026-11-20", "2026-11-20 21:15:30", _provisional_rec())])
    sec = S.market_state(eng, "post_close", SESSION, POST, PREV)
    assert sec.facts["record_date"] == "2026-11-20" and "provisional" not in sec.facts
    assert not any("PROVISIONAL" in ln for ln in sec.lines) and sec.source == "griddb market_state_daily"


def test_pre_open_never_shows_a_provisional_record(tmp_path):
    eng = _ms_engine(tmp_path, decision=[("2026-11-18", "2026-11-19 23:15:41", _DECISION)],
                     provisional=[("2026-11-19", "2026-11-19 21:15:30", _provisional_rec("2026-11-19")),
                                  ("2026-11-20", "2026-11-20 13:00:00", _provisional_rec())])
    sec = S.market_state(eng, "pre_open", SESSION, PRE)
    assert sec.status == "ok" and sec.facts["record_date"] == "2026-11-18"
    assert "provisional" not in sec.facts and not any("PROVISIONAL" in ln for ln in sec.lines)
    assert sec.source == "griddb market_state_daily" and sec.problems == ()


def test_provisional_after_the_brief_clock_is_not_shown(tmp_path):
    eng = _ms_engine(tmp_path, decision=[("2026-11-19", "2026-11-20 23:15:41", _DECISION)],
                     provisional=[("2026-11-20", "2026-11-21 03:20:01", _provisional_rec())])
    sec = S.market_state(eng, "post_close", SESSION, POST, PREV)
    assert "provisional" not in sec.facts and not any("PROVISIONAL" in ln for ln in sec.lines)
    assert sec.problems == ()


@pytest.mark.parametrize("at, rec, why", [
    ("2026-11-20 20:59:00", _provisional_rec(), "before the session's close 2026-11-20T21:00:00Z"),
    ("2026-11-20 21:15:30", _provisional_rec(provisional=False), "does not declare itself provisional"),
    ("2026-11-20 21:15:30", _provisional_rec(decision_use="decision"), "does not declare itself provisional"),
    ("2026-11-20 21:15:30", _provisional_rec(as_of="2026-11-19"), "for that session"),
    # Written by a writer that read to the end of the day (no cutoff), or cut somewhere other than the close.
    ("2026-11-20 21:15:30", _provisional_rec(availability_cutoff=None), "not the session's close"),
    ("2026-11-20 23:30:00", _provisional_rec(availability_cutoff="2026-11-20T23:30:00+00:00"),
     "not the session's close 2026-11-20T21:00:00Z"),
])
def test_provisional_record_that_breaks_its_rules_is_a_problem_not_a_line(tmp_path, at, rec, why):
    eng = _ms_engine(tmp_path, decision=[("2026-11-19", "2026-11-20 23:15:41", _DECISION)],
                     provisional=[("2026-11-20", at, rec)])
    sec = S.market_state(eng, "post_close", SESSION, POST, PREV)
    assert sec.status == "ok" and sec.facts["record_date"] == "2026-11-19" and "provisional" not in sec.facts
    assert not any("PROVISIONAL" in ln for ln in sec.lines)
    assert len(sec.problems) == 1 and why in sec.problems[0] and "not shown" in sec.problems[0]


def test_provisional_without_any_decision_record_keeps_the_section_empty(tmp_path):
    eng = _ms_engine(tmp_path, provisional=[("2026-11-20", "2026-11-20 21:15:30", _provisional_rec())])
    sec = S.market_state(eng, "post_close", SESSION, POST, PREV)
    assert sec.status == "empty" and sec.problems == ("no record computed before the brief's clock",)
    assert sec.lines and all(ln.startswith("PROVISIONAL (display only): ") for ln in sec.lines)
    assert set(sec.facts) == {"provisional"}


# ── event calendar (the pinned parts in the repo) ────────────────────────────

def test_calendar_unknown_past_forward_part():
    # the last pinned forward part ends 2027-03-31 (#1310): April days are unknown, not quiet
    late = B.SessionTimes(date(2027, 3, 31), z("2027-03-31T13:30:00Z"), z("2027-03-31T20:00:00Z"))
    sec = S.calendar(late, z("2027-03-31T13:00:00Z"), horizon=3)
    assert sec.status == "ok"
    assert sec.lines[0] == "2027-03-31 (this session): no FOMC, CPI or NFP"
    assert [line for line in sec.lines if "do not answer" in line] == [
        "2027-04-01: the pinned event parts do not answer for this day at this clock (unknown, not quiet)",
        "2027-04-02: the pinned event parts do not answer for this day at this clock (unknown, not quiet)",
    ]


def test_calendar_answers_january_2027_from_the_2027_part():
    # Review note 4 on #1842: from 2027-01-01 the brief read "unknown, not quiet"; the 2027-01-01..03-31 part answers.
    cpi_day = B.SessionTimes(date(2027, 1, 13), z("2027-01-13T14:30:00Z"), z("2027-01-13T21:00:00Z"))
    sec = S.calendar(cpi_day, z("2027-01-13T14:00:00Z"), horizon=5)
    assert sec.status == "ok"
    assert not any("do not answer" in line for line in sec.lines)
    assert not any("no event part answers" in p for p in sec.problems)
    assert sec.lines[0] == "2027-01-13 (this session): CPI 08:30 ET"
    # CPI and NFP count only from their own day; 2027-01-18 is a holiday, so the next sessions are 14, 15, 19, 20
    assert [f["day"] for f in sec.facts["days"]] == ["2027-01-13", "2027-01-14", "2027-01-15", "2027-01-19", "2027-01-20"]
    assert all(f["known"] == [] for f in sec.facts["days"][1:])
    # the week of the January FOMC: the meeting counts from 2026-12-31 under the research rule
    fomc_week = B.SessionTimes(date(2027, 1, 25), z("2027-01-25T14:30:00Z"), z("2027-01-25T21:00:00Z"))
    sec = S.calendar(fomc_week, z("2027-01-25T14:00:00Z"), horizon=3)
    assert list(sec.lines[:3]) == ["2027-01-25 (this session): no FOMC, CPI or NFP", "2027-01-26: no FOMC, CPI or NFP",
                             "2027-01-27: FOMC 14:00 ET"]


def test_calendar_session():
    sec = S.calendar(SESSION, PRE, market_events={"within_14d": [{"date": "2026-11-25", "event": "gdp"}]})
    assert sec.lines[0] == "2026-11-20 (this session): no FOMC, CPI or NFP"
    assert any("gdp 2026-11-25" in line for line in sec.lines)


# ── wording guard ────────────────────────────────────────────────────────────

def _brief():
    return B.build_brief("post_close", SESSION, POST, [B.Section("m", "M", "ok", "s", POST, ("6 sessions traded",))],
                         [_trial()], as_of_registered=True, generated_at=POST)


def _reply(text_: str):
    return lambda url, body, timeout: json.dumps({"choices": [{"message": {"content": text_}}]}).encode()


def test_narrate_refuses_paid_or_remote_hosts():
    calls = []
    out = B.narrate(_brief(), url="https://openrouter.ai/api", model="m", post=lambda *a: calls.append(a))
    assert out["text"] is None and "not a local GPU model host" in out["withheld"] and calls == []


def test_narrate_keeps_grounded_wording():
    out = B.narrate(_brief(), url="http://gridz4:8080", model="m",
                    post=_reply("<think>x</think>The fly trial has 6 of 100 traded sessions. Nothing is graded in R yet."))
    assert out["text"].startswith("The fly trial has 6 of 100")


def test_narrate_drops_invented_numbers_and_finding_words():
    assert B.narrate(_brief(), url="http://gridz4:8080", model="m",
                     post=_reply("The fly made 37.5 percent."))["text"] is None
    out = B.narrate(_brief(), url="http://gridz4:8080", model="m", post=_reply("The fly shows an edge."))
    assert out["text"] is None and "edge" in out["withheld"]


def test_narrate_model_failure_leaves_brief():
    def boom(*a):
        raise TimeoutError
    assert B.narrate(_brief(), url="http://gridz4:8080", model="m", post=boom)["withheld"].startswith("model call failed")


# ── writer ───────────────────────────────────────────────────────────────────

def test_write_once_owner_only(tmp_path):
    from scripts.desk_brief import write_once

    out = tmp_path / "briefs"
    assert write_once(out, "2026-11-20-post_close", {"a": 1}, "# x\n") is True
    assert write_once(out, "2026-11-20-post_close", {"a": 2}, "# y\n") is False
    assert stat.S_IMODE(os.stat(out).st_mode) == 0o700
    for p in out.iterdir():
        assert stat.S_IMODE(os.stat(p).st_mode) == 0o600
    assert json.loads((out / "2026-11-20-post_close.json").read_text()) == {"a": 1}


def test_sources_config_is_valid():
    cfg = S.load_config(Path(__file__).resolve().parents[1] / "config" / "desk_brief_sources.json")
    for spec in cfg["ledgers"]:
        for k in ("table", "day", "clock", "status"):
            assert S.IDENT.match(spec[k]), (spec["id"], k)
        assert spec.get("need") is None or isinstance(spec["need"], int)


# ── factory slots (panel-factory/1) ──────────────────────────────────────────

def _panel(tmp_path, slots, generated_at="2026-11-21T03:19:00+00:00", **block):
    p = tmp_path / "panel.json"
    p.write_text(json.dumps({"generated_at": generated_at, "factory": {
        "version": "panel-factory/1", "status": "ok", "family": {"k": 10, "used": 0},
        "features": {"z_history_have_min": 1, "z_history_needed": 60}, "slots": slots, **block}}))
    db = tmp_path / "signals.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE factory_fires (trial_id TEXT, day TEXT, decision TEXT, z REAL, fired INTEGER, side INTEGER, "
                "abstain TEXT, recorded_at TEXT)")
    con.execute("CREATE TABLE factory_feature_values (day TEXT, decision TEXT, feature TEXT, raw REAL, eligible INTEGER, "
                "reasons TEXT, recorded_at TEXT)")
    con.execute("INSERT INTO factory_fires VALUES ('s1', '2026-11-20', '14:00', 0.4, 0, 0, 'z_history_short', "
                "'2026-11-20T19:00:01+00:00')")
    con.execute("INSERT INTO factory_fires VALUES ('s2', '2026-11-20', '11:00', 2.4, 1, -1, NULL, '2026-11-20T16:00:01+00:00')")
    con.executemany("INSERT INTO factory_feature_values VALUES ('2026-11-20', '10:00', ?, 1.0, ?, '[]', "
                    "'2026-11-20T15:00:01+00:00')", [("a", 1), ("b", 0), ("c", 1)])
    con.commit()
    con.close()
    return str(p), str(db)


def test_no_slot_registered_is_said_plainly(tmp_path):
    panel, db = _panel(tmp_path, [])
    sec, trials = S.factory_slots(panel, db, "post_close", SESSION, POST)
    assert sec.status == "ok" and trials == []
    assert sec.lines[0] == "no slot registered (0 of 10)"
    assert "feature history: 1 of 60 sessions" in sec.lines[1]
    assert "2 of 3 eligible" in sec.lines[2]


def test_slots_say_fire_or_abstain_and_stay_unproven(tmp_path):
    slots = [{"trial_id": "s1", "name": "Slot one", "state": "collecting", "resolved_fires": 3, "min_n": 100,
              "citable": False},
             {"trial_id": "s2", "name": "Slot two", "state": "collecting", "resolved_fires": 7, "min_n": 100,
              "citable": False}]
    panel, db = _panel(tmp_path, slots)
    sec, trials = S.factory_slots(panel, db, "post_close", SESSION, POST)
    by = {t.trial_id: t for t in trials}
    assert by["s1"].withheld == "no fire at 14:00: z_history_short" and by["s1"].today is None
    assert by["s2"].today == "fired at 11:00 (side -1)"
    assert by["s2"].card(POST)["label"] == "unproven, 7 of 100"
    cit = B.Trial(**{**by["s2"].__dict__, "citable": True})
    assert cit.card(POST)["label"].startswith("citable per its owner's record")


def test_slot_fire_after_clock_not_shown(tmp_path):
    slots = [{"trial_id": "s1", "name": "Slot one", "state": "collecting", "resolved_fires": 3, "min_n": 100}]
    panel, db = _panel(tmp_path, slots)
    sec, trials = S.factory_slots(panel, db, "pre_open", SESSION, PRE)
    assert trials[0].today is None and trials[0].withheld is None    # recorded 19:00Z, after 09:00 ET


def _slot(tid, state, **kw):
    return {"trial_id": tid, "name": tid, "state": state, "resolved_fires": 100, "min_n": 100, **kw}


def test_slot_states_never_read_as_a_plain_pass(tmp_path):
    slots = [_slot("p", "pass", citable=True), _slot("r", "retirement_check_due", citable=False),
             _slot("l", "lapsed", citable=False), _slot("d", "look_due", citable=False),
             _slot("u", "underpowered_due", resolved_fires=40, citable=False)]
    panel, db = _panel(tmp_path, slots)
    _, trials = S.factory_slots(panel, db, "post_close", SESSION, POST)
    lab = {t.trial_id: t.card(POST)["label"] for t in trials}
    st = {t.trial_id: t.status for t in trials}
    assert lab["p"].startswith("citable per its owner's record")
    assert lab["r"] == "passed, re-check owed; not citable"
    assert lab["l"] == "passed, then lapsed; not citable"
    assert lab["d"] == "unproven, 100 of 100; sample requirement met, validation pending"
    assert st["d"] == "look due: the owner runs the one look"
    assert lab["u"] == "unproven, 40 of 100" and "owner's look is owed" in st["u"]


def test_citable_only_for_pass(tmp_path):
    panel, db = _panel(tmp_path, [_slot("x", "retirement_check_due", citable=True)])
    _, trials = S.factory_slots(panel, db, "post_close", SESSION, POST)
    assert not trials[0].citable and "re-check owed" in trials[0].card(POST)["label"]


def test_panel_factory_2_and_calendar_exhausted(tmp_path):
    slots = [_slot("p", "pass", citable=True, citable_withheld="the calendar ended; re-pin first")]
    panel, db = _panel(tmp_path, slots, version="panel-factory/2", status="calendar_exhausted",
                       calendar={"first_day": "2026-11-11", "last_day": "2027-12-31", "exhausted": True})
    sec, trials = S.factory_slots(panel, db, "post_close", SESSION, POST)
    assert sec.status == "ok"
    assert "calendar ended 2027-12-31: nothing recorded since, nothing citable" in sec.lines
    assert any("calendar ended 2027-12-31" in p for p in sec.problems)
    assert not trials[0].citable
    assert trials[0].card(POST)["label"] == "passed its look; not citable (the calendar ended; re-pin first)"


def test_factory_block_error_is_a_problem(tmp_path):
    panel, db = _panel(tmp_path, [], status="error", error="signals.db locked")
    sec, _ = S.factory_slots(panel, db, "post_close", SESSION, POST)
    assert sec.problems == ("factory block status error: signals.db locked",)


# ── desk-state sector layer (#1209) ──────────────────────────────────────────

def _sector_rec(day: str) -> dict:
    return {"schema": "desk-sector-state/1", "data_through": day, "kind": "live", "for_session": "2026-11-20",
            "read": "Market rising, speeding up (+0.1 % over 63 sessions); 3 of 11 sectors rising.",
            "market": {"phase": "rising, speeding up", "trend_pct": 0.06}, "sectors_rising": 1,
            "leaders": ["Energy"], "laggards": ["Utilities"],
            "sectors": {"Energy": {"group": "cyclical", "phase": "rising, slowing", "trend_pct": 4.0,
                                   "relative_trend_pct": 3.9, "leading": True},
                        "Utilities": {"group": "defensive", "phase": "falling, speeding up", "trend_pct": -2.0,
                                      "relative_trend_pct": -2.1, "leading": False}},
            "fed_balance_sheet": {"phase": "flat", "growth_13w_pct": -0.02},
            "vix": {"third": "middle", "spike_state": "none", "stale": False},
            "events": {"next_session": [], "within_7_days": [{"date": "2026-11-25", "event": "GDP"}]},
            "overnight_rule": {"market_gate": True, "sectors_in": ["Energy"]}}


def _sector_db(tmp_path, rows) -> str:
    import hashlib

    p = tmp_path / "state.db"
    con = sqlite3.connect(p)
    con.execute("CREATE TABLE desk_state (data_through TEXT PRIMARY KEY, kind TEXT NOT NULL, schema TEXT NOT NULL, "
                "record_json TEXT NOT NULL, record_sha256 TEXT NOT NULL, computed_at TEXT NOT NULL)")
    for day, computed, *rest in rows:
        body = json.dumps(_sector_rec(day), sort_keys=True)
        sha = rest[0] if rest else hashlib.sha256(body.encode()).hexdigest()
        schema = rest[1] if len(rest) > 1 else "desk-sector-state/1"
        con.execute("INSERT INTO desk_state VALUES (?,?,?,?,?,?)", (day, "live", schema, body, sha, computed))
    con.commit()
    con.close()
    return str(p)


def test_sector_state_previous_close_before_the_clock(tmp_path):
    db = _sector_db(tmp_path, [("2026-11-18", "2026-11-19T06:45:08Z"), ("2026-11-19", "2026-11-20T06:45:08Z"),
                               ("2026-11-20", "2026-11-21T06:45:08Z")])
    for kind, as_of in (("pre_open", PRE), ("post_close", POST)):
        sec = B.clocked(S.desk_sector_state(db, kind, SESSION, PREV, as_of, PREV), as_of)
        assert sec.status == "ok" and sec.facts["record_date"] == "2026-11-19" and not sec.problems, (kind, sec)
        assert sec.source_clock == z("2026-11-20T06:45:08Z")
        assert sec.lines[0] == "row for session 2026-11-19 (live), computed 2026-11-20T06:45:08Z"
        assert sec.lines[1].startswith("Market rising, speeding up")
        assert "Energy (cyclical): rising, slowing, trend +4.0 %, against the market +3.9 %, leading" in sec.lines
        assert "overnight rule's gate: market open; sectors let through: Energy" in sec.lines
        assert "releases within 7 days: GDP 2026-11-25" in sec.lines
        assert sec.facts["sectors"]["Utilities"]["phase"] == "falling, speeding up"
        assert not any(B.FINDING_WORDS.search(x) for x in sec.lines)


def test_sector_state_older_row_is_a_problem_the_lag_is_not(tmp_path):
    db = _sector_db(tmp_path, [("2026-11-18", "2026-11-19T06:45:08Z")])
    sec = S.desk_sector_state(db, "post_close", SESSION, PREV, POST, PREV)
    assert sec.status == "ok" and sec.facts["record_date"] == "2026-11-18"
    assert sec.problems == ("latest row is for 2026-11-18; the writer normally has 2026-11-19 by now",)


def test_sector_state_refuses_naive_clock_bad_hash_and_other_schema(tmp_path):
    db = _sector_db(tmp_path, [("2026-11-17", "2026-11-18T06:45:08Z"), ("2026-11-18", "2026-11-19 06:45:08"),
                               ("2026-11-19", "2026-11-20T06:45:08Z", "0" * 64)])
    sec = S.desk_sector_state(db, "pre_open", SESSION, PREV, PRE, PREV)
    assert sec.facts["record_date"] == "2026-11-17"
    assert any("stored hash does not match" in p for p in sec.problems)
    assert any("has no offset" in p for p in sec.problems)
    assert any("normally has 2026-11-19" in p for p in sec.problems)


def test_sector_state_other_schema_not_used(tmp_path):
    import hashlib

    db = _sector_db(tmp_path, [])
    body = json.dumps(_sector_rec("2026-11-19"))
    con = sqlite3.connect(db)
    con.execute("INSERT INTO desk_state VALUES (?,?,?,?,?,?)", ("2026-11-19", "live", "desk-sector-state/2", body,
                                                                 hashlib.sha256(body.encode()).hexdigest(), "2026-11-20T06:45:08Z"))
    con.commit()
    con.close()
    sec = S.desk_sector_state(db, "pre_open", SESSION, PREV, PRE, PREV)
    assert sec.status == "empty" and any("not desk-sector-state/1" in p for p in sec.problems)


def test_sector_state_missing_empty_unread_and_not_configured(tmp_path):
    assert S.desk_sector_state(None, "pre_open", SESSION, PREV, PRE, PREV).status == "not_supplied"
    assert S.desk_sector_state(str(tmp_path / "nope.db"), "pre_open", SESSION, PREV, PRE, PREV).status == "unknown"
    empty = S.desk_sector_state(_sector_db(tmp_path, []), "pre_open", SESSION, PREV, PRE, PREV)
    assert empty.status == "empty" and empty.problems == ("no row computed before the brief's clock",)
    (tmp_path / "late").mkdir()
    late = _sector_db(tmp_path / "late", [("2026-11-19", "2026-11-20T23:00:00Z")])
    assert S.desk_sector_state(late, "pre_open", SESSION, PREV, PRE, PREV).status == "empty"


def test_sector_state_row_for_a_closed_day_is_not_used(tmp_path):
    """The desk writer once wrote a row dated 2026-12-25 (seen on the server, read-only). The post-close brief of
    the next session, 12-28, showed it as a session's row. It is refused now and the row before it is shown."""
    session = S.session_times(date(2026, 12, 28))
    prev = S.previous_session(date(2026, 12, 28))
    assert prev == date(2026, 12, 24)
    db = _sector_db(tmp_path, [("2026-12-23", "2026-12-24T06:45:15Z"), ("2026-12-24", "2026-12-25T06:45:13Z"),
                               ("2026-12-25", "2026-12-26T06:45:14Z")])
    post = B.default_as_of("post_close", session)
    sec = S.desk_sector_state(db, "post_close", session, prev, post, prev)
    assert sec.status == "ok" and sec.facts["record_date"] == "2026-12-24"
    assert sec.lines[0] == "row for session 2026-12-24 (live), computed 2026-12-25T06:45:13Z"
    assert sec.problems == ("row for 2026-12-25: the exchange was closed that day (pinned XNYS calendar); not used",)
    # the pre-open brief never reads past the previous session, so it neither uses nor reports the row
    pre = S.desk_sector_state(db, "pre_open", session, prev, B.default_as_of("pre_open", session), prev)
    assert pre.facts["record_date"] == "2026-12-24" and not pre.problems


def test_sector_state_only_a_closed_day_row_is_empty_with_the_reason(tmp_path):
    session = S.session_times(date(2026, 12, 28))
    prev = S.previous_session(date(2026, 12, 28))
    db = _sector_db(tmp_path, [("2026-12-25", "2026-12-26T06:45:14Z")])
    sec = S.desk_sector_state(db, "post_close", session, prev, B.default_as_of("post_close", session), prev)
    assert sec.status == "empty"
    assert sec.problems == ("no row computed before the brief's clock",
                            "row for 2026-12-25: the exchange was closed that day (pinned XNYS calendar); not used")


def test_sector_state_closed_day_check_judges_only_days_the_calendar_covers():
    from analysis.factory_session_calendar import PINS, FactoryCalendar

    closed = S._closed_day_check(FactoryCalendar(pins=PINS))
    assert closed("2026-12-25") and closed("2026-12-26") and closed("2027-01-01")     # holiday, Saturday, holiday
    assert not closed("2026-12-24") and not closed("2026-12-28")                      # half-day session, session
    assert not closed("2015-06-13")       # a Saturday before the pinned parts begin: not judged
    assert not closed("2031-01-01")       # after they end: not judged
    assert not closed("12/25/2026") and not closed("")


def test_sector_state_says_so_when_the_calendar_cannot_be_read(tmp_path, monkeypatch):
    import analysis.factory_session_calendar as FSC

    def boom(*a, **k):
        raise OSError("no manifest")

    monkeypatch.setattr(FSC, "FactoryCalendar", boom)
    db = _sector_db(tmp_path, [("2026-11-19", "2026-11-20T06:45:08Z")])
    sec = S.desk_sector_state(db, "pre_open", SESSION, PREV, PRE, PREV)
    assert sec.status == "ok" and sec.facts["record_date"] == "2026-11-19"
    assert sec.problems == ("pinned calendar could not be read (OSError); rows are not checked for closed days",)


def test_sector_state_opens_read_only(tmp_path):
    db = _sector_db(tmp_path, [("2026-11-19", "2026-11-20T06:45:08Z")])
    con = S.ro_sqlite(db)
    with pytest.raises(sqlite3.OperationalError):
        con.execute("DELETE FROM desk_state")
    con.close()


def test_sector_state_finds_an_old_row_behind_many_later_ones(tmp_path):
    rows = [("2026-10-01", "2026-10-02T06:45:08Z")]
    rows += [(f"2026-11-{d:02d}", "2026-11-21T06:45:08Z") for d in range(1, 20)]   # all written after the clock
    sec = S.desk_sector_state(_sector_db(tmp_path, rows), "pre_open", SESSION, PREV, PRE, PREV)
    assert sec.status == "ok" and sec.facts["record_date"] == "2026-10-01"
    assert "Fed balance sheet: flat" in sec.lines and "VIX: middle third, none" in sec.lines


def test_sector_state_vix_line_without_a_third(tmp_path):
    import hashlib

    rec = _sector_rec("2026-11-19")
    rec["vix"] = {"spike_state": "spike day", "stale": False}
    body = json.dumps(rec)
    db = _sector_db(tmp_path, [])
    con = sqlite3.connect(db)
    con.execute("INSERT INTO desk_state VALUES (?,?,?,?,?,?)", ("2026-11-19", "live", "desk-sector-state/1", body,
                                                                 hashlib.sha256(body.encode()).hexdigest(), "2026-11-20T06:45:08Z"))
    con.commit()
    con.close()
    sec = S.desk_sector_state(db, "pre_open", SESSION, PREV, PRE, PREV)
    assert "VIX: spike day" in sec.lines and not any("None" in x for x in sec.lines)


def _put_body(db: str, day: str, body_obj, kind: str = "live", computed: str = "2026-11-20T06:45:08Z") -> None:
    import hashlib

    body = json.dumps(body_obj)
    con = sqlite3.connect(db)
    con.execute("INSERT INTO desk_state VALUES (?,?,?,?,?,?)", (day, kind, "desk-sector-state/1", body,
                                                                 hashlib.sha256(body.encode()).hexdigest(), computed))
    con.commit()
    con.close()


def _malformed(day: str):
    good = _sector_rec(day)
    yield "a JSON list", [], "is a JSON list, not an object"
    yield "a JSON number", 3, "is a JSON int, not an object"
    yield "body schema", dict(good, schema="desk-sector-state/2"), "body's schema"
    yield "body kind", dict(good, kind="backfill"), "body's kind"
    yield "body date", dict(good, data_through="2026-11-18"), "body's data_through"
    yield "sectors list", dict(good, sectors=[]), "sectors is not an object of objects"
    yield "sector not object", dict(good, sectors={"Energy": 4.0}), "sectors is not an object of objects"
    yield "trend text", dict(good, sectors={"Energy": dict(good["sectors"]["Energy"], trend_pct="4")}), "trend_pct is not a finite number"
    yield "leading text", dict(good, sectors={"Energy": dict(good["sectors"]["Energy"], leading="yes")}), "leading is not true or false"
    yield "vix list", dict(good, vix=[]), "vix is not an object"
    yield "leaders text", dict(good, leaders="Energy"), "leaders is not a list of names"
    yield "events list of text", dict(good, events={"within_7_days": ["GDP"]}), "within_7_days is not a list of objects"
    yield "sectors_in text", dict(good, overnight_rule={"market_gate": True, "sectors_in": "Energy"}), "sectors_in is not a list"
    yield "vix stale text", dict(good, vix=dict(good["vix"], stale="false")), "vix.stale is not true or false"
    yield "vix third number", dict(good, vix=dict(good["vix"], third=2)), "vix.third is not text"
    yield "fed date", dict(good, fed_balance_sheet={"phase": "flat", "obs_date": "11/11/2026"}), "fed_balance_sheet.obs_date is not a YYYY-MM-DD date"
    yield "fed impossible date", dict(good, fed_balance_sheet={"obs_date": "2026-02-30"}), "fed_balance_sheet.obs_date is not a YYYY-MM-DD date"
    yield "fed after horizon", dict(good, fed_balance_sheet={"obs_date": "2026-11-20"}), "fed_balance_sheet.obs_date is after"
    yield "vix non-leap date", dict(good, vix={"obs_date": "2026-02-29"}), "vix.obs_date is not a YYYY-MM-DD date"
    yield "vix after horizon", dict(good, vix={"obs_date": "2026-11-20"}), "vix.obs_date is after"
    yield "vix basic ISO date", dict(good, vix={"obs_date": "20261119"}), "vix.obs_date is not a YYYY-MM-DD date"
    yield "vix newline", dict(good, vix={"obs_date": "2026-11-19\n"}), "vix.obs_date is not a YYYY-MM-DD date"
    yield "event impossible date", dict(good, events={"within_7_days": [{"event": "GDP", "date": "2026-13-01"}]}), "within_7_days has an entry without"
    yield "event newline", dict(good, events={"within_7_days": [{"event": "GDP", "date": "2026-11-25\n"}]}), "within_7_days has an entry without"
    yield "market trend inf", dict(good, market={"phase": "rising", "trend_pct": float("inf")}), "market.trend_pct is not a finite number"
    yield "sector trend nan", dict(good, sectors={"Energy": dict(good["sectors"]["Energy"], trend_pct=float("nan"))}), "trend_pct is not a finite number"
    yield "gate text", dict(good, overnight_rule={"market_gate": "yes", "sectors_in": ["Energy"]}), "overnight_rule.market_gate is not true or false"
    yield "empty event", dict(good, events={"within_7_days": [{}]}), "within_7_days has an entry without an event name"
    yield "event bad date", dict(good, events={"within_7_days": [{"event": "GDP", "date": None}]}), "within_7_days has an entry without"


def test_sector_state_malformed_newer_row_falls_back_to_the_valid_one(tmp_path):
    for i, (label, body, reason) in enumerate(_malformed("2026-11-19")):
        d = tmp_path / str(i)
        d.mkdir()
        db = _sector_db(d, [("2026-11-18", "2026-11-19T06:45:08Z")])
        _put_body(db, "2026-11-19", body)
        sec = B.clocked(S.desk_sector_state(db, "pre_open", SESSION, PREV, PRE, PREV), PRE)
        assert sec.status == "ok" and sec.facts["record_date"] == "2026-11-18", label
        assert any(p.startswith("row for 2026-11-19:") and reason in p and p.endswith("not used") for p in sec.problems), (label, sec.problems)
        alone = tmp_path / f"alone{i}"
        alone.mkdir()
        db2 = _sector_db(alone, [])
        _put_body(db2, "2026-11-19", body)
        only = S.desk_sector_state(db2, "pre_open", SESSION, PREV, PRE, PREV)
        assert only.status == "empty" and any(reason in p for p in only.problems), label


def test_sector_state_valid_leap_observations_and_known_future_schedule(tmp_path):
    day = "2024-02-29"
    body = _sector_rec(day)
    body["fed_balance_sheet"]["obs_date"] = day
    body["vix"]["obs_date"] = day
    body["events"]["within_7_days"] = [{"date": "2024-03-01", "event": "GDP"}]
    prev = date.fromisoformat(day)
    session = B.SessionTimes(date(2024, 3, 1), z("2024-03-01T14:30:00Z"), z("2024-03-01T21:00:00Z"))
    computed = z("2024-03-01T06:45:08Z")
    db = _sector_db(tmp_path, [])
    _put_body(db, day, body, computed=computed.isoformat())
    before = S.desk_sector_state(db, "pre_open", session, prev, computed - timedelta(seconds=1), prev)
    assert before.status == "empty" and not before.facts
    visible = S.desk_sector_state(db, "pre_open", session, prev, computed, prev)
    assert visible.status == "ok" and not visible.problems
    assert visible.facts["fed_balance_sheet"]["obs_date"] == visible.facts["vix"]["obs_date"] == day
    assert "releases within 7 days: GDP 2024-03-01" in visible.lines


def test_sector_state_gate_unstated_is_not_closed(tmp_path):
    d = tmp_path / "unstated"
    d.mkdir()
    db = _sector_db(d, [])
    _put_body(db, "2026-11-19", dict(_sector_rec("2026-11-19"), overnight_rule={"sectors_in": ["Energy"]}))
    sec = S.desk_sector_state(db, "pre_open", SESSION, PREV, PRE, PREV)
    assert "overnight rule's gate: market not stated; sectors let through: Energy" in sec.lines
    d = tmp_path / "closed"
    d.mkdir()
    db = _sector_db(d, [])
    _put_body(db, "2026-11-19", dict(_sector_rec("2026-11-19"), overnight_rule={"market_gate": False, "sectors_in": []}))
    assert "overnight rule's gate: market closed; sectors let through: none" in \
        S.desk_sector_state(db, "pre_open", SESSION, PREV, PRE, PREV).lines


def test_sector_state_line_building_failure_is_unknown_not_an_abort(tmp_path, monkeypatch):
    db = _sector_db(tmp_path, [("2026-11-19", "2026-11-20T06:45:08Z")])

    def boom(*a, **k):
        raise TypeError("shape")

    monkeypatch.setattr(S, "_sector_section", boom)
    sec = S.desk_sector_state(db, "pre_open", SESSION, PREV, PRE, PREV)
    assert sec.status == "unknown" and sec.problems[0] == "row for 2026-11-19 could not be read into lines (TypeError)"


def test_sector_state_json_overflow_is_not_a_number(tmp_path):
    import hashlib

    db = _sector_db(tmp_path, [("2026-11-18", "2026-11-19T06:45:08Z")])
    body = json.dumps(_sector_rec("2026-11-19")).replace('"trend_pct": 0.06', '"trend_pct": 1e309')
    assert "1e309" in body
    con = sqlite3.connect(db)
    con.execute("INSERT INTO desk_state VALUES (?,?,?,?,?,?)", ("2026-11-19", "live", "desk-sector-state/1", body,
                                                                 hashlib.sha256(body.encode()).hexdigest(), "2026-11-20T06:45:08Z"))
    con.commit()
    con.close()
    sec = S.desk_sector_state(db, "pre_open", SESSION, PREV, PRE, PREV)
    assert sec.facts["record_date"] == "2026-11-18"
    assert any("market.trend_pct is not a finite number" in p for p in sec.problems)


def test_sector_state_huge_json_integer_is_skipped_not_unknown(tmp_path):
    import hashlib

    for i, lit in enumerate(("1" + "0" * 309, "10000000000")):
        d = tmp_path / str(i)
        d.mkdir()
        db = _sector_db(d, [("2026-11-18", "2026-11-19T06:45:08Z")])
        body = json.dumps(_sector_rec("2026-11-19")).replace('"trend_pct": 0.06', '"trend_pct": ' + lit)
        assert lit in body
        con = sqlite3.connect(db)
        con.execute("INSERT INTO desk_state VALUES (?,?,?,?,?,?)", ("2026-11-19", "live", "desk-sector-state/1", body,
                                                                     hashlib.sha256(body.encode()).hexdigest(), "2026-11-20T06:45:08Z"))
        con.commit()
        con.close()
        sec = S.desk_sector_state(db, "pre_open", SESSION, PREV, PRE, PREV)
        assert sec.status == "ok" and sec.facts["record_date"] == "2026-11-18", lit[:5]
        assert any("market.trend_pct is not a finite number" in p for p in sec.problems)


# ── flow_events (market-state/5, #1310) in the calendar section ─────────────

_FLOW = {"rule": "flow-calendar/1", "derived": "rule", "status": "ok", "today": [],
         "within_14d": [{"event": "opex", "date": "2026-11-20"}, {"event": "cpi", "date": "2026-11-19"},
                        {"event": "month_end", "date": "2026-11-30"}],
         "fomc_blackout": {"status": "not_in_blackout", "next_meeting": "2026-12-09", "next_start": "2026-11-28",
                           "days_to_start": 9, "basis": "rule"},
         "release_coverage": {"status": "ok", "ended": [], "covers_to": {}}}
_HEAD = "flow dates (flow-calendar/1, rule-derived, from the record for session 2026-11-19)"


def _flow_line(sec):
    return [ln for ln in sec.lines if ln.startswith("flow dates")]


def test_calendar_flow_events_lines_from_the_record():
    sec = S.calendar(SESSION, PRE, market_events={"within_14d": []}, flow_events=_FLOW, record_day="2026-11-19")
    # The 11-19 date is before the brief's session; the horizon ends at the record's session + 14 days.
    assert _flow_line(sec) == [f"{_HEAD}, 2026-11-20 to 2026-12-03: opex 2026-11-20, month_end 2026-11-30"]
    assert "FOMC blackout: next starts 2026-11-28 (meeting 2026-12-09)" in sec.lines
    assert sec.facts["flow_events"] is _FLOW and sec.problems == ()


@pytest.mark.parametrize(("record_day", "line", "problems"), [
    # horizon 2026-11-20 = the brief's session: still a span, one day long, and no problem
    ("2026-11-06", ("flow dates (flow-calendar/1, rule-derived, from the record for session 2026-11-06), "
                    "2026-11-20 to 2026-11-20: opex 2026-11-20"), ()),
    # horizon 2026-11-19, the day before the brief's session: no backwards span, the list is unknown, and a problem
    ("2026-11-05", ("flow dates (flow-calendar/1, rule-derived, from the record for session 2026-11-05): unknown "
                    "(the record's 14-day horizon ended 2026-11-19, before this session 2026-11-20)"),
     (("flow dates unknown: the 14-day horizon of the record for session 2026-11-05 ended 2026-11-19, "
       "before this session 2026-11-20"),)),
])
def test_calendar_flow_events_from_a_record_older_than_its_horizon(record_day, line, problems):
    """A record more than 14 days before the brief's session names no span that runs backwards (#1809 review),
    and the unknown list is a section problem, not only a line (#1813 review note 1)."""
    within = [e for e in _FLOW["within_14d"] if e["date"] <= "2026-11-20"]      # what a record that old would list
    sec = S.calendar(SESSION, PRE, flow_events={**_FLOW, "within_14d": within}, record_day=record_day)
    assert _flow_line(sec) == [line]
    assert "FOMC blackout: next starts 2026-11-28 (meeting 2026-12-09)" in sec.lines   # still re-derived
    assert sec.problems == problems


@pytest.mark.parametrize(("blackout", "line"), [
    ({"status": "unknown", "reason": "the stored FOMC statement days end 2026-12-09"},
     "FOMC blackout: unknown (the stored FOMC statement days end 2026-12-09)"),
    # the record names a meeting whose window ended before the brief's session, and no later one
    ({"status": "in_blackout", "meeting": "2026-11-05", "start": "2026-10-25", "end": "2026-11-06"},
     ("FOMC blackout: unknown (the record names meeting 2026-11-05, whose window ended 2026-11-06; "
      "it names no later meeting)")),
])
def test_calendar_flow_events_unknown_blackout_is_a_problem(blackout, line):
    sec = S.calendar(SESSION, PRE, flow_events={**_FLOW, "fomc_blackout": blackout}, record_day="2026-11-19")
    assert line in sec.lines
    assert sec.problems == (line,)


def test_calendar_flow_events_blackout_and_ended_lists():
    flow = {**_FLOW, "within_14d": [],
            "fomc_blackout": {"status": "in_blackout", "meeting": "2026-12-09", "start": "2026-11-28",
                              "end": "2026-12-10"},
            "release_coverage": {"status": "partial", "ended": ["cpi", "nfp", "ppi"]}}
    late = B.SessionTimes(date(2026, 12, 1), z("2026-12-01T14:30:00Z"), z("2026-12-01T21:00:00Z"))
    sec = S.calendar(late, z("2026-12-01T12:00:00Z"), flow_events=flow, record_day="2026-11-30")
    assert _flow_line(sec) == [("flow dates (flow-calendar/1, rule-derived, from the record for session 2026-11-30), "
                                "2026-12-01 to 2026-12-14: none")]
    assert "FOMC blackout: in it, 2026-11-28 to 2026-12-10 (meeting 2026-12-09)" in sec.lines
    assert ("release lists with no later date, as of the record for session 2026-11-30 (partial): cpi, nfp, ppi"
            in sec.lines)
    assert sec.problems == ("release lists ended in the market-state calendar: cpi, nfp, ppi",)


def test_calendar_blackout_is_rechecked_at_the_briefs_session():
    from intelligence.regime import flow_calendar as FC
    from intelligence.regime.market_state import session_table
    fomc = {"fomc": [date(2026, 12, 9)]}

    def brief(record, brief_day):
        flow = FC.flow_state(record, session_table(), fomc)
        sess = B.SessionTimes(brief_day, datetime.combine(brief_day, datetime.min.time(), UTC),
                              datetime.combine(brief_day, datetime.min.time(), UTC))
        return flow, S.calendar(sess, sess.opens, flow_events=flow, record_day=record.isoformat())

    flow, sec = brief(date(2026, 11, 25), date(2026, 11, 30))       # record before the window, brief inside it
    assert flow["fomc_blackout"]["status"] == "not_in_blackout"
    assert "FOMC blackout: in it, 2026-11-28 to 2026-12-10 (meeting 2026-12-09)" in sec.lines
    flow, sec = brief(date(2026, 12, 10), date(2026, 12, 14))       # record inside the window, brief after it
    assert flow["fomc_blackout"]["status"] == "in_blackout"
    assert ("FOMC blackout: unknown (the record names meeting 2026-12-09, whose window ended 2026-12-10; "
            "it names no later meeting)") in sec.lines


@pytest.mark.parametrize(("day", "line"), [
    (date(2026, 11, 27), "FOMC blackout: next starts 2026-11-28 (meeting 2026-12-09)"),        # the day before
    (date(2026, 11, 28), "FOMC blackout: in it, 2026-11-28 to 2026-12-10 (meeting 2026-12-09)"),   # first day
    (date(2026, 12, 10), "FOMC blackout: in it, 2026-11-28 to 2026-12-10 (meeting 2026-12-09)"),   # last day
    (date(2026, 12, 11), ("FOMC blackout: unknown (the record names meeting 2026-12-09, whose window ended "
                          "2026-12-10; it names no later meeting)")),                              # the day after
])
def test_blackout_line_counts_the_windows_first_and_last_day_as_inside(day, line):
    """Both ends of the window are inside it, as in ``flow_calendar.blackout_state`` (#1809 review note)."""
    from intelligence.regime import flow_calendar as FC

    assert FC.blackout_window(date(2026, 12, 9)) == (date(2026, 11, 28), date(2026, 12, 10))
    for b in ({"status": "not_in_blackout", "next_meeting": "2026-12-09"},
              {"status": "in_blackout", "meeting": "2026-12-09"}):
        assert S._blackout_line(b, day) == line, b["status"]


@pytest.mark.parametrize("meeting", ["2016-12-14", "not-a-date"])
def test_calendar_blackout_with_no_window_for_its_meeting_is_unknown_and_a_problem(meeting):
    """A meeting before the 2017 blackout rule, or one that is not a date, has no window: unknown, and a problem
    (#1831 review note 1: this path had no test)."""
    for b in ({"status": "not_in_blackout", "next_meeting": meeting},
              {"status": "in_blackout", "meeting": meeting}):
        line = f"FOMC blackout: unknown (no blackout window for meeting {meeting})"
        assert S._blackout_state(b, DAY) == (line, False), b["status"]
        sec = S.calendar(SESSION, PRE, flow_events={**_FLOW, "fomc_blackout": b}, record_day="2026-11-19")
        assert line in sec.lines
        assert sec.problems == (line,)


@pytest.mark.parametrize(("b", "known"), [
    ({"status": "not_in_blackout", "next_meeting": "2026-12-09"}, True),     # next starts
    ({"status": "in_blackout", "meeting": "2026-11-21"}, True),              # in it
    ({"status": "in_blackout", "meeting": "2026-11-05"}, False),             # window ended, no later meeting
    ({"status": "unknown", "reason": "r"}, False),                           # the record says unknown
    ({"status": "in_blackout"}, False),                                      # no meeting named
    ({"status": "not_in_blackout", "next_meeting": "2016-12-14"}, False),    # no window
])
def test_blackout_state_known_flag_on_every_path(b, known):
    assert S._blackout_state(b, DAY)[1] is known
    assert S._blackout_line(b, DAY) == S._blackout_state(b, DAY)[0]


@pytest.mark.parametrize(("state", "problems"), [
    # the problem follows the returned state, not the line's wording (#1831 review note 1)
    (("FOMC blackout: unknown, but reworded", True), ()),
    (("a reworded line that does not start with the old prefix", False),
     ("a reworded line that does not start with the old prefix",)),
])
def test_calendar_blackout_problem_follows_the_state_not_the_wording(monkeypatch, state, problems):
    monkeypatch.setattr(S, "_blackout_state", lambda b, day: state)
    sec = S.calendar(SESSION, PRE, flow_events=_FLOW, record_day="2026-11-19")
    assert state[0] in sec.lines
    assert sec.problems == problems


def test_flow_lines_decides_every_flow_problem_itself():
    """The ended-release-lists problem comes from ``_flow_lines`` with the others, not from ``calendar``."""
    flow = {**_FLOW, "release_coverage": {"status": "partial", "ended": ["cpi", "ppi"]}}
    _, problems = S._flow_lines(flow, "2026-11-19", DAY)
    assert problems == ["release lists ended in the market-state calendar: cpi, ppi"]
    assert S.calendar(SESSION, PRE, flow_events=flow, record_day="2026-11-19").problems == tuple(problems)


def test_unknown_flow_lines_reach_the_briefs_data_problems():
    """End to end: each unknown flow line is listed under the brief's known data problems."""
    flow = {"rule": "flow-calendar/1", "status": "unavailable", "reason": "error: KeyError",
            "fomc_blackout": {"status": "not_in_blackout", "next_meeting": "2016-12-14"},
            "release_coverage": {"status": "partial", "ended": ["nfp"]}}
    sec = S.calendar(SESSION, PRE, flow_events=flow, record_day="2026-11-19")
    brief = B.build_brief("pre_open", SESSION, PRE, [sec], [], as_of_registered=True, generated_at=PRE)
    details = [p["detail"] for p in brief["data_problems"] if p["source"] == "calendar"]
    assert details == ["flow dates unavailable in the record for session 2026-11-19 (error: KeyError)",
                       "FOMC blackout: unknown (no blackout window for meeting 2016-12-14)",
                       "release lists ended in the market-state calendar: nfp"]
    assert all(p["status"] == "reported" for p in brief["data_problems"] if p["source"] == "calendar")
    md = B.render_markdown(brief)
    known = md.split("## Known data problems", 1)[1]
    for d in details:
        assert f"- calendar (reported): {d}" in known


def test_calendar_flow_events_unavailable_still_shows_blackout_and_ended():
    flow = {"rule": "flow-calendar/1", "status": "unavailable", "reason": "error: KeyError",
            "fomc_blackout": {"status": "unknown", "reason": "the stored FOMC statement days end 2027-11-03"},
            "release_coverage": {"status": "partial", "ended": ["cpi"]}}
    sec = S.calendar(SESSION, PRE, flow_events=flow, record_day="2026-11-19")
    assert _flow_line(sec) == [f"{_HEAD}: unavailable (error: KeyError)"]
    assert "FOMC blackout: unknown (the stored FOMC statement days end 2027-11-03)" in sec.lines
    assert any(ln.startswith("release lists with no later date") for ln in sec.lines)
    # every unknown flow line is a problem too (#1813 review note 1), ahead of the ended-lists problem
    assert sec.problems == ("flow dates unavailable in the record for session 2026-11-19 (error: KeyError)",
                            "FOMC blackout: unknown (the stored FOMC statement days end 2027-11-03)",
                            "release lists ended in the market-state calendar: cpi")
    sec = S.calendar(SESSION, PRE, flow_events=_FLOW)                # no record day: no horizon date to name
    assert _flow_line(sec)[0].startswith("flow dates (flow-calendar/1, rule-derived, from the market-state record), "
                                         "from 2026-11-20 within the record's 14-day horizon: ")


def test_calendar_record_before_market_state_5_says_so():
    sec = S.calendar(SESSION, PRE, market_events={"within_14d": []})
    assert ("flow dates: the market-state record has no flow_events block (written before market-state/5)"
            in sec.lines)
    assert not any(ln.startswith("flow dates") for ln in S.calendar(SESSION, PRE).lines)   # no record read at all


def test_calendar_flow_events_from_the_real_rule():
    from intelligence.regime import flow_calendar as FC
    from intelligence.regime.market_state import session_table
    flow = FC.flow_state(date(2026, 11, 19), session_table(),
                         {"fomc": [date(2026, 12, 9)], "cpi": [date(2026, 12, 10)]})
    sec = S.calendar(SESSION, PRE, flow_events=flow, record_day="2026-11-19")
    line = _flow_line(sec)[0]
    assert line == (f"{_HEAD}, 2026-11-20 to 2026-12-03: opex_monthly 2026-11-20, market_holiday 2026-11-26, "
                    "half_day 2026-11-27, month_end 2026-11-30")


def test_market_state_facts_carry_the_decision_records_flow_events(tmp_path):
    rec = {**_DECISION, "flow_events": _FLOW}
    eng = _ms_engine(tmp_path, decision=[("2026-11-19", "2026-11-20 01:00:00", rec)])
    sec = S.market_state(eng, "pre_open", SESSION, PRE, date(2026, 11, 19))
    assert sec.facts["flow_events"] == _FLOW


def test_provisional_flow_events_never_reach_the_calendar(tmp_path):
    prov = {**_provisional_rec(), "flow_events": {**_FLOW, "within_14d": [{"event": "prov-only", "date": "2026-11-21"}]}}
    eng = _ms_engine(tmp_path, decision=[("2026-11-19", "2026-11-20 23:15:41", {**_DECISION, "flow_events": _FLOW})],
                     provisional=[("2026-11-20", "2026-11-20 21:15:30", prov)])
    sec = S.market_state(eng, "post_close", SESSION, POST, date(2026, 11, 20))
    assert sec.facts["flow_events"] == _FLOW and "provisional" in sec.facts
    cal = S.calendar(SESSION, POST, flow_events=sec.facts["flow_events"], record_day=sec.facts["record_date"])
    assert not any("prov-only" in ln for ln in cal.lines)


# ── treasury_events (market-state/7, #1310) in the calendar section ─────────

_EST, _REF = "treasury_borrowing_estimates", "treasury_quarterly_refunding"
_TREASURY = {"rule": "treasury-calendar/1", "status": "ok", "today": [], "ended": [],
             "next": {_EST: {"date": "2027-02-01"}, _REF: {"date": "2027-02-03"}}}
_T_HEAD = "Treasury dates (treasury-calendar/1, published schedule, day only, from the record for session {})"


def _brief_day(day):
    return B.SessionTimes(date.fromisoformat(day), z(f"{day}T14:30:00Z"), z(f"{day}T21:00:00Z"))


@pytest.mark.parametrize(("record_day", "session", "block", "tail", "missing"), [
    ("2027-01-28", "2027-01-29", _TREASURY, f"{_EST} 2027-02-01, {_REF} 2027-02-03", None),
    # a date on the brief's own session is still ahead of a pre-open reader
    ("2027-01-29", "2027-02-01", _TREASURY, f"{_EST} 2027-02-01, {_REF} 2027-02-03", None),
    # the estimates day has passed since the record: dropped, and said to be missing
    ("2027-01-29", "2027-02-02", _TREASURY, f"{_REF} 2027-02-03", _EST),
    # the record is the session's own: its ``today`` is the session
    ("2027-02-01", "2027-02-01", {**_TREASURY, "status": "partial", "today": [_EST], "ended": [_EST],
                                  "next": {_REF: {"date": "2027-02-03"}}},
     f"{_EST} 2027-02-01, {_REF} 2027-02-03", None),
    # the record's ``today`` is the day before the session: it is over
    ("2027-02-01", "2027-02-02", {**_TREASURY, "status": "partial", "today": [_EST], "ended": [_EST],
                                  "next": {_REF: {"date": "2027-02-03"}}}, f"{_REF} 2027-02-03", _EST),
    ("2027-02-04", "2027-02-05", {**_TREASURY, "status": "stale", "ended": [_EST, _REF], "next": {}},
     "none known", f"{_EST}, {_REF}"),
])
def test_calendar_treasury_line(record_day, session, block, tail, missing):
    # The pinned event and session parts are not under test and end before some of these days.
    lines, problems = S._treasury_lines(block, record_day, _brief_day(session).day)
    assert lines == [f"{_T_HEAD.format(record_day)}: {tail}"]
    want = [f"no Treasury date on or after {session} in the record for session {record_day}: {missing}"]
    assert problems == (want if missing else [])


@pytest.mark.parametrize("status", ["unknown", "unavailable"])
def test_calendar_treasury_block_without_dates_is_a_problem(status):
    block = {"rule": "treasury-calendar/1", "status": status, "reason": "why"}
    sec = S.calendar(SESSION, PRE, treasury_events=block, record_day="2026-11-19")
    line = f"{_T_HEAD.format('2026-11-19')}: {status} (why)"
    assert line in sec.lines and sec.problems == (line,) and sec.facts["treasury_events"] is block


def test_calendar_treasury_line_reaches_the_section_and_an_older_record_has_none():
    sec = S.calendar(SESSION, PRE, treasury_events=_TREASURY, record_day="2026-11-19")
    assert f"{_T_HEAD.format('2026-11-19')}: {_EST} 2027-02-01, {_REF} 2027-02-03" in sec.lines
    assert sec.problems == ()
    old = S.calendar(SESSION, PRE, treasury_events=None, record_day="2026-11-19")
    assert not any("Treasury" in ln for ln in old.lines) and "treasury_events" not in old.facts


def test_market_state_facts_carry_the_treasury_block(tmp_path):
    eng = _ms_engine(tmp_path, decision=[("2026-11-19", "2026-11-20 01:00:00",
                                          {**_DECISION, "treasury_events": _TREASURY})])
    assert S.market_state(eng, "pre_open", SESSION, PRE, date(2026, 11, 19)).facts["treasury_events"] == _TREASURY


def test_collect_passes_the_records_flow_events_to_the_calendar(monkeypatch):
    from scripts import desk_brief as DB
    seen = {}
    ms = B.Section("market_state", "Market state", "ok", "s", POST, (),
                   {"events": {"within_14d": []}, "flow_events": _FLOW, "treasury_events": _TREASURY,
                    "record_date": "2026-11-19"})
    dummy = B.Section("x", "X", "ok", "s")
    monkeypatch.setattr(DB.S, "market_state", lambda *a, **k: ms)
    monkeypatch.setattr(DB.S, "calendar", lambda *a, **k: seen.update(k) or dummy)
    monkeypatch.setattr(DB.S, "records", lambda *a, **k: (dummy, []))
    for name in ("desk_sector_state", "paper_record", "desk_evening", "receipts", "gex_state", "desk_health"):
        monkeypatch.setattr(DB.S, name, lambda *a, **k: dummy)
    cfg = {"desk_evening_dir": "d", "records_url": "u", "receipts_dir": "r", "gex_state_url": "g",
           "desk_health_dir": "h"}
    DB.collect("pre_open", SESSION, date(2026, 11, 19), PRE, cfg, engine=object())
    assert seen == {"market_events": {"within_14d": []}, "flow_events": _FLOW, "treasury_events": _TREASURY,
                    "record_day": "2026-11-19"}
