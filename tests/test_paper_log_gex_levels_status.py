"""Tests for `status` — must report activity/data-quality counts only,
NEVER any outcome (return, held/broke, win rate). See status.py's module
docstring: this is enforced "by construction", and the tests below try
hard to catch a regression, not just confirm the happy path.
"""

from __future__ import annotations

import json
import re
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from paper_log.gex_levels.status import compute_status, format_status
from paper_log.gex_levels.storage import PaperLogStore

RUN_AT = datetime(2026, 9, 24, 12, 0, tzinfo=timezone.utc)


def _preopen(d: date, *, excluded: bool = False, reason: str | None = None) -> dict:
    return {
        "kind": "preopen", "run_at": RUN_AT, "session_date": d, "code_sha": "x",
        "excluded": excluded, "exclusion_reason": reason,
    }


def _postclose(
    d: date, *, excluded: bool = False, reason: str | None = None,
    reaches: dict | None = None, h3_trade: dict | None = None,
) -> dict:
    return {
        "kind": "postclose", "run_at": RUN_AT, "session_date": d, "code_sha": "x",
        "excluded": excluded, "exclusion_reason": reason,
        "reaches": reaches, "h3_trade": h3_trade,
    }


def _reach(status: str, held: bool | None) -> dict:
    return {"status": status, "side": "above", "bar_time": None, "held": held}


def _trade(triggered: bool, return_pct: float | None = None) -> dict:
    return {
        "triggered": triggered, "regime_rule": "follow", "direction": "long" if triggered else None,
        "trigger_level_name": "call_wall" if triggered else None, "trigger_time": None,
        "raw_entry_price": None, "raw_exit_price": None, "entry_price_after_cost": None,
        "exit_price_after_cost": None, "return_pct": return_pct, "pnl_usd": None,
    }


def test_counts_preopen_and_postclose_records(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path)
    store.append(_preopen(date(2026, 9, 21)))
    store.append(_postclose(date(2026, 9, 21)))
    store.append(_preopen(date(2026, 9, 22)))

    report = compute_status(tmp_path)
    assert report.sessions_preopen == 2
    assert report.sessions_postclose == 1


def test_valid_sessions_requires_both_legs_non_excluded(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path)
    store.append(_preopen(date(2026, 9, 21)))
    store.append(_postclose(date(2026, 9, 21)))  # valid pair

    store.append(_preopen(date(2026, 9, 22), excluded=True, reason="no_chain"))
    store.append(_postclose(date(2026, 9, 22), excluded=True, reason="no_chain"))  # excluded pair

    store.append(_preopen(date(2026, 9, 23)))  # postclose not run yet — not valid, not excluded

    report = compute_status(tmp_path)
    assert report.valid_sessions == 1


def test_excluded_by_reason_tallies_across_both_kinds(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path)
    store.append(_preopen(date(2026, 9, 21), excluded=True, reason="stale_chain"))
    store.append(_postclose(date(2026, 9, 21), excluded=True, reason="stale_chain"))
    store.append(_preopen(date(2026, 9, 22), excluded=True, reason="market_closed"))

    report = compute_status(tmp_path)
    assert report.excluded_by_reason == {"stale_chain": 2, "market_closed": 1}


def test_reach_and_trade_counts_from_valid_postclose_only(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path)
    store.append(_preopen(date(2026, 9, 21)))
    store.append(_postclose(
        date(2026, 9, 21),
        reaches={
            "real": {"gamma_flip": _reach("reached", True), "put_wall": _reach("none", None), "call_wall": _reach("gap_through", None)},
            "placebo": {"gamma_flip": _reach("reached", False), "put_wall": None, "call_wall": _reach("none", None)},
        },
        h3_trade={"real": _trade(True, 0.01), "placebo": _trade(False)},
    ))
    # An excluded postclose's reach/trade data must NOT be counted.
    store.append(_preopen(date(2026, 9, 22), excluded=True, reason="stale_chain"))
    store.append(_postclose(
        date(2026, 9, 22), excluded=True, reason="stale_chain",
        reaches={"real": {"gamma_flip": _reach("reached", True)}, "placebo": {}},
        h3_trade={"real": _trade(True, 0.99), "placebo": _trade(True, 0.99)},
    ))

    report = compute_status(tmp_path)
    assert report.real_reaches == 1
    assert report.placebo_reaches == 1
    assert report.real_trades == 1
    assert report.placebo_trades == 0


def test_stop_review_advisory_excludes_market_closed_from_denominator(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path)
    # 25 valid, 4 excluded for a real reason, 5 market_closed (set aside
    # entirely) -> 29 "real" sessions: the 30th has not happened, so the
    # rule is not judged yet.
    for i in range(25):
        store.append(_preopen(date(2026, 1, 1) + _d(i)))
    for i in range(4):
        store.append(_preopen(date(2026, 2, 1) + _d(i), excluded=True, reason="stale_chain"))
    for i in range(5):
        store.append(_preopen(date(2026, 3, 1) + _d(i), excluded=True, reason="market_closed"))

    report = compute_status(tmp_path, rulings_path=RULINGS)
    assert report.stop_review_advisory is None
    assert report.stop_rule_lines == ()

    # One more real (excluded) session is the 30th.
    store.append(_preopen(date(2026, 4, 1), excluded=True, reason="stale_chain"))
    report2 = compute_status(tmp_path, rulings_path=RULINGS)
    assert report2.stop_review_advisory is not None
    assert "market_closed" in report2.stop_review_advisory
    assert "5/30" in report2.stop_review_advisory  # 5 excluded / 30 real sessions
    assert "ADVISORY: " + report2.stop_review_advisory in format_status(report2)


def _d(i: int):
    from datetime import timedelta
    return timedelta(days=i)


# ── The stop rule is judged once, at the 30th session ──────────────────────

RULINGS = Path(__file__).resolve().parents[1] / "docs" / "paper_log" / "gex-levels-v1-owner-rulings.json"
NOTE = RULINGS.with_name("gex-levels-v1-note-20261208-ref-mismatch.md")
PREREG = RULINGS.with_name("gex-levels-v1-preregistration.md")

# The shape of the live log on 2026-12-10, rebuilt from the counts and dates
# in the 2026-12-08 note (no live record is read here): 54 sessions from
# 2026-09-25, one market_closed day, nothing excluded in the first 30
# (the 30th is 2026-11-05), 11 excluded after it. The eleventh date is a
# stand-in; the note lists ten.
_LIVE_EXCLUDED = {
    date(2026, 11, 12): "ref_mismatch", date(2026, 11, 16): "ref_mismatch",
    date(2026, 11, 18): "ref_mismatch", date(2026, 11, 19): "ref_mismatch",
    date(2026, 11, 20): "ref_mismatch", date(2026, 11, 23): "stale_chain",
    date(2026, 11, 24): "ref_mismatch", date(2026, 11, 25): "ref_mismatch",
    date(2026, 11, 30): "ref_mismatch", date(2026, 12, 7): "ref_mismatch",
    date(2026, 12, 9): "ref_mismatch",
}
_LIVE_CLOSED = date(2026, 11, 26)


def _write_live_shape(store: PaperLogStore, *, through: date = date(2026, 12, 10)) -> None:
    d = date(2026, 9, 25)
    while d <= through:
        if d.weekday() < 5:
            if d == _LIVE_CLOSED:
                store.append(_preopen(d, excluded=True, reason="market_closed"))
                store.append(_postclose(d, excluded=True, reason="market_closed"))
            elif d in _LIVE_EXCLUDED:
                store.append(_preopen(d, excluded=True, reason=_LIVE_EXCLUDED[d]))
                store.append(_postclose(d, excluded=True, reason=_LIVE_EXCLUDED[d]))
            else:
                store.append(_preopen(d))
                store.append(_postclose(d))
        d += _d(1)


def test_stop_rule_rate_is_the_rate_at_session_30_not_met(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path)
    _write_live_shape(store, through=date(2026, 11, 5))

    report = compute_status(tmp_path, rulings_path=RULINGS)
    assert report.stop_review_advisory is None
    check = report.stop_rule_lines[0]
    assert "session 30 (2026-11-05)" in check
    assert "0/30" in check
    assert "not met" in check


def test_exclusions_after_session_30_do_not_raise_a_review(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path)
    _write_live_shape(store)

    report = compute_status(tmp_path, rulings_path=RULINGS)
    assert report.valid_sessions == 43
    # 11 of 54 is 20.4%, over the limit, and after the 30th session: the
    # rule as written does not call for a review, so none is raised.
    assert report.stop_review_advisory is None
    text = format_status(report)
    assert "ADVISORY" not in text
    assert "session 30 (2026-11-05): 0/30 sessions excluded (0.0%)" in text
    assert "not met" in text
    assert "11/54 sessions excluded to date (20.4%)" in text
    assert "does not reopen" in text


def test_stop_rule_met_at_session_30_stays_met_whatever_comes_after(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path)
    for i in range(26):
        store.append(_preopen(date(2026, 1, 1) + _d(i)))
    for i in range(4):
        store.append(_preopen(date(2026, 2, 1) + _d(i), excluded=True, reason="stale_chain"))
    # 4/30 = 13.3% at the 30th session. Forty clean sessions later the
    # running rate is 4/70 = 5.7%; the verdict at session 30 does not move.
    for i in range(40):
        store.append(_preopen(date(2026, 3, 1) + _d(i)))

    report = compute_status(tmp_path, rulings_path=RULINGS)
    assert report.stop_review_advisory is not None
    assert "4/30" in report.stop_review_advisory
    assert "session 30 (2026-02-04)" in report.stop_review_advisory
    assert "4/70" in format_status(report)


@pytest.mark.parametrize(("n_excluded", "met"), [(3, False), (4, True)])
def test_stop_rule_needs_more_than_ten_percent_not_ten_percent(
    tmp_path: Path, n_excluded: int, met: bool
) -> None:
    # "more than 10%": 3 of 30 is exactly 10.0% and does not meet the rule;
    # 4 of 30 does.
    store = PaperLogStore(tmp_path)
    for i in range(30):
        d = date(2026, 1, 1) + _d(i)
        if i < n_excluded:
            store.append(_preopen(d, excluded=True, reason="stale_chain"))
        else:
            store.append(_preopen(d))
            store.append(_postclose(d))

    report = compute_status(tmp_path, rulings_path=RULINGS)
    assert (report.stop_review_advisory is not None) is met
    text = format_status(report)
    assert f"{n_excluded}/30 sessions excluded" in text
    if not met:
        assert "(10.0%)" in text
        assert "not met" in text
        assert "ADVISORY" not in text


def test_session_30_is_by_session_date_not_by_write_order(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path)
    # Five excluded sessions written first but dated last: they are
    # sessions 31-35, so the first 30 are clean.
    for i in range(5):
        store.append(_preopen(date(2026, 3, 1) + _d(i), excluded=True, reason="stale_chain"))
    for i in range(30):
        store.append(_preopen(date(2026, 1, 1) + _d(i)))
        store.append(_postclose(date(2026, 1, 1) + _d(i)))

    report = compute_status(tmp_path, rulings_path=RULINGS)
    assert report.stop_review_advisory is None
    assert "0/30" in report.stop_rule_lines[0]


def test_session_excluded_at_postclose_counts_as_excluded(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path)
    for i in range(30):
        d = date(2026, 1, 1) + _d(i)
        store.append(_preopen(d))
        if i < 4:
            store.append(_postclose(d, excluded=True, reason="bars_missing"))
        else:
            store.append(_postclose(d))

    report = compute_status(tmp_path, rulings_path=RULINGS)
    assert report.stop_review_advisory is not None
    assert "4/30" in report.stop_review_advisory


def test_stop_rule_says_when_first_30_are_not_all_closed(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path)
    for i in range(30):
        d = date(2026, 1, 1) + _d(i)
        store.append(_preopen(d))
        if i < 29:
            store.append(_postclose(d))

    report = compute_status(tmp_path, rulings_path=RULINGS)
    assert "1 of the 30 has no post-close record yet, so this count is not final" in report.stop_rule_lines[0]


def test_owner_ruling_on_record_is_printed_with_date_and_words(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path)
    _write_live_shape(store)

    text = format_status(compute_status(tmp_path, rulings_path=RULINGS))
    assert 'owner ruling on record, 2026-12-08 (Anik): "Yes, keep v1"' in text
    assert 'owner ruling on record, 2026-12-09 (Anik): "Start near-close"' in text
    assert 'owner ruling on record, 2026-12-09 (Anik): "Count toward the 60"' in text
    assert "gex-levels-v1-owner-rulings.json" in text


def test_each_ruling_is_printed_with_the_question_it_answered(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path)
    _write_live_shape(store)

    lines = format_status(compute_status(tmp_path, rulings_path=RULINGS)).splitlines()
    record = json.loads(RULINGS.read_text(encoding="utf-8"))
    for ruling in record["rulings"]:
        at = next(i for i, line in enumerate(lines) if f'"{ruling["words"]}"' in line)
        assert lines[at + 1].strip() == f"asked: {ruling['question']}"
    assert any("installs nothing" in line for line in lines)


def test_ruling_met_case_shows_the_question_beside_the_words(tmp_path: Path) -> None:
    # If the rule were met, "Yes, keep v1" would print near the ADVISORY.
    # Its question says what it was an answer to.
    store = PaperLogStore(tmp_path)
    for i in range(30):
        store.append(_preopen(date(2026, 1, 1) + _d(i), excluded=i < 4, reason="stale_chain" if i < 4 else None))

    text = format_status(compute_status(tmp_path, rulings_path=RULINGS))
    assert "ADVISORY" in text
    assert "asked: Whether v1 keeps running to 60 valid sessions" in text


def test_default_rulings_path_is_the_tracked_record(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path)
    _write_live_shape(store)
    assert '"Yes, keep v1"' in format_status(compute_status(tmp_path))


def test_missing_ruling_record_fails_closed(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path / "log")
    _write_live_shape(store)

    text = format_status(compute_status(tmp_path / "log", rulings_path=tmp_path / "absent.json"))
    assert "could not be read" in text
    assert "No ruling is shown" in text
    assert "keep v1" not in text
    assert "ruling on record" not in text
    # The stop-rule arithmetic does not depend on the record.
    assert "0/30 sessions excluded" in text


@pytest.mark.parametrize("body", [
    "{not json",
    "[]",
    json.dumps({"schema": "something-else/9", "trial": "gex_levels_v1", "rulings": []}),
    json.dumps({"schema": "paper-log-owner-rulings/1", "trial": "another_trial", "rulings": []}),
    json.dumps({"schema": "paper-log-owner-rulings/1", "trial": "gex_levels_v1", "rulings": "Yes, keep v1"}),
    json.dumps({"schema": "paper-log-owner-rulings/1", "trial": "gex_levels_v1",
                "rulings": [{"date": "2026-12-08", "ruled_by": "Anik"}]}),
    json.dumps({"schema": "paper-log-owner-rulings/1", "trial": "gex_levels_v1",
                "rulings": [{"date": "08/12/2026", "ruled_by": "Anik", "words": "Yes, keep v1"}]}),
    json.dumps({"schema": "paper-log-owner-rulings/1", "trial": "gex_levels_v1",
                "rulings": [{"date": "2026-12-08", "ruled_by": "Anik", "words": "  "}]}),
    json.dumps({"schema": "paper-log-owner-rulings/1", "trial": "gex_levels_v1",
                "rulings": [{"date": "2026-12-08", "ruled_by": "Anik", "words": "Yes, keep v1"}]}),
])
def test_unreadable_ruling_record_fails_closed(tmp_path: Path, body: str) -> None:
    store = PaperLogStore(tmp_path / "log")
    _write_live_shape(store)
    bad = tmp_path / "rulings.json"
    bad.write_text(body, encoding="utf-8")

    text = format_status(compute_status(tmp_path / "log", rulings_path=bad))
    assert "could not be read" in text
    assert "ruling on record" not in text
    assert "keep v1" not in text


def test_empty_ruling_record_says_none_on_record(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path / "log")
    _write_live_shape(store)
    empty = tmp_path / "rulings.json"
    empty.write_text(json.dumps(
        {"schema": "paper-log-owner-rulings/1", "trial": "gex_levels_v1", "rulings": []}
    ), encoding="utf-8")

    text = format_status(compute_status(tmp_path / "log", rulings_path=empty))
    assert "no owner ruling on record" in text


def _date_written_before(note: str, words: str) -> str:
    """The last date the note gives before the quoted words: the date that
    goes with them, not any date found somewhere in the note."""
    quoted = f'"{words}"'
    assert note.count(quoted) == 1
    return re.findall(r"\d{4}-\d{2}-\d{2}", note[: note.index(quoted)])[-1]


def test_tracked_rulings_quote_the_note_word_for_word() -> None:
    record = json.loads(RULINGS.read_text(encoding="utf-8"))
    note = " ".join(NOTE.read_text(encoding="utf-8").split())
    assert record["note"] == NOTE.name
    assert len(record["rulings"]) == 3
    for ruling in record["rulings"]:
        assert _date_written_before(note, ruling["words"]) == ruling["date"]
    # Both dates are in the note, so "the date appears somewhere" would
    # pass a ruling filed under the other one. This check does not.
    assert _date_written_before(note, "Yes, keep v1") != "2026-12-09"
    assert _date_written_before(note, "Start near-close") != "2026-12-08"


def test_stop_rule_text_is_the_registration_word_for_word() -> None:
    from paper_log.gex_levels import status as status_mod

    rule = (
        "If more than 10% of sessions are excluded (not counting `market_closed`) by the 30th "
        "session, v1 stops and the problem is fixed in a v2 with a new start date."
    )
    assert rule in " ".join(PREREG.read_text(encoding="utf-8").split())
    assert rule == status_mod.STOP_RULE_TEXT


def test_live_shape_output_has_no_outcome_words(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path)
    _write_live_shape(store)
    text = format_status(compute_status(tmp_path, rulings_path=RULINGS)).lower()
    for forbidden in ("held", "broke", "return", "pnl", "win", "hit rate", "profit", "loss"):
        assert forbidden not in text, f"status output leaked outcome-shaped text: {forbidden!r}"


def test_format_status_never_mentions_outcome_words(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path)
    store.append(_preopen(date(2026, 9, 21)))
    store.append(_postclose(
        date(2026, 9, 21),
        reaches={
            "real": {"gamma_flip": _reach("reached", True), "put_wall": _reach("reached", False), "call_wall": _reach("none", None)},
            "placebo": {"gamma_flip": _reach("reached", True), "put_wall": None, "call_wall": None},
        },
        h3_trade={"real": _trade(True, 0.1234), "placebo": _trade(True, -0.0456)},
    ))

    report = compute_status(tmp_path)
    text = format_status(report).lower()

    for forbidden in ("held", "broke", "return", "pnl", "win", "hit rate", "profit", "loss", "0.1234", "0.0456"):
        assert forbidden not in text, f"status output leaked outcome-shaped text: {forbidden!r}"


def test_format_status_is_human_readable(tmp_path: Path) -> None:
    store = PaperLogStore(tmp_path)
    store.append(_preopen(date(2026, 9, 21)))
    report = compute_status(tmp_path)
    text = format_status(report)
    assert "preopen records:   1" in text
    assert "activity and data quality only" in text
