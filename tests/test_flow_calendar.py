"""intelligence.regime.flow_calendar (flow-calendar/1, #1310): rule-derived market-flow dates on the pinned sessions.

Every expected date below is the date the exchange actually used, so a rule that drifts from the exchange fails.
"""

from __future__ import annotations

from datetime import date, timedelta

import pytest

from intelligence.regime import flow_calendar as FC
from intelligence.regime import market_state as M

TABLE = M.session_table()
FOMC = [date(2025, 1, 29), date(2026, 10, 28), date(2026, 12, 9), date(2027, 1, 27)]
CAL = {"cpi": [date(2026, 11, 10), date(2026, 12, 10)], "fomc": FOMC}


def test_the_session_table_is_the_records_own_pinned_calendar():
    start, end, days, _ = M.xnys_sessions()
    assert (TABLE.start, TABLE.end, TABLE.days) == (start, end, days)
    assert TABLE.early_closes <= set(days)


@pytest.mark.parametrize("year, month, expected", [
    (2026, 12, date(2026, 12, 18)),   # an ordinary third Friday
    (2019, 4, date(2019, 4, 18)),     # Good Friday 2019-04-19: the Thursday before
    (2022, 4, date(2022, 4, 14)),     # Good Friday 2022-04-15
])
def test_monthly_expiry_is_the_third_friday_or_the_session_before(year, month, expected):
    assert FC.opex_day(year, month, TABLE) == expected


def test_third_friday_is_a_friday_between_the_15th_and_the_21st_in_every_month():
    for year in range(2018, 2028):
        for month in range(1, 13):
            day = FC.third_friday(year, month)
            assert day.weekday() == 4 and 15 <= day.day <= 21 and day.month == month


@pytest.mark.parametrize("year, month, expected", [
    (2026, 12, date(2026, 12, 16)),   # Wednesday, 30 days before Friday 2027-01-15
    (2024, 3, date(2024, 3, 20)),
    (2019, 3, date(2019, 3, 19)),     # the Friday 30 days later (2019-04-19) is Good Friday: Tuesday
    (2022, 3, date(2022, 3, 15)),     # the same, Good Friday 2022-04-15
    (2024, 6, date(2024, 6, 18)),     # the Wednesday itself (Juneteenth) is closed: Tuesday
])
def test_vix_expiry_follows_the_cboe_rule(year, month, expected):
    day = FC.vix_expiry_day(year, month, TABLE)
    assert day == expected and TABLE.is_session(day)


def test_ordinary_vix_expiries_are_wednesdays():
    days = FC.flow_dates(date(2023, 1, 1), date(2023, 12, 31), TABLE)["vix_expiry"]
    assert len(days) == 12 and all(d.weekday() == 2 for d in days)


def test_month_and_quarter_end_are_the_last_session():
    assert FC.month_end_day(2026, 10, TABLE) == date(2026, 10, 30)      # the 31st is a Saturday
    dates = FC.flow_dates(date(2026, 1, 1), date(2026, 12, 31), TABLE)
    assert len(dates["month_end"]) == 12 and dates["month_end"][-1] == date(2026, 12, 31)
    assert dates["quarter_end"] == [date(2026, 3, 31), date(2026, 6, 30), date(2026, 9, 30), date(2026, 12, 31)]
    # Juneteenth 2026 is the third Friday of June, so that quad witching is Thursday the 18th.
    assert dates["quad_witching"] == [date(2026, 3, 20), date(2026, 6, 18), date(2026, 9, 18), date(2026, 12, 18)]
    assert set(dates["quad_witching"]) <= set(dates["opex_monthly"]) and len(dates["opex_monthly"]) == 12


def test_holidays_and_half_days_come_from_the_session_table():
    dates = FC.flow_dates(date(2026, 11, 20), date(2027, 1, 4), TABLE)
    assert dates["market_holiday"] == [date(2026, 11, 26), date(2026, 12, 25), date(2027, 1, 1)]
    assert dates["half_day"] == [date(2026, 11, 27), date(2026, 12, 24)]
    assert not any(TABLE.is_session(d) for d in dates["market_holiday"])
    assert all(TABLE.is_session(d) for d in dates["half_day"])


def test_a_date_the_table_cannot_derive_is_left_out_not_guessed():
    # The table ends 2027-12-31: December 2027's VIX expiry needs the third Friday of January 2028.
    assert FC.vix_expiry_day(2027, 12, TABLE) is None
    assert FC.opex_day(2028, 1, TABLE) is None and FC.month_end_day(2028, 1, TABLE) is None
    assert FC.flow_dates(date(2028, 1, 1), date(2028, 3, 1), TABLE) == {k: [] for k in FC.KINDS}
    short = FC.SessionTable(date(2026, 12, 1), date(2026, 12, 20), tuple(d for d in TABLE.days
                            if date(2026, 12, 1) <= d <= date(2026, 12, 20)), frozenset())
    assert FC.month_end_day(2026, 12, short) is None      # the month is not wholly covered
    assert FC.opex_day(2026, 12, short) == date(2026, 12, 18)


@pytest.mark.parametrize("statement, start, end", [
    (date(2025, 1, 29), date(2025, 1, 18), date(2025, 1, 30)),     # the Fed's published window for Jan 28-29
    (date(2026, 12, 9), date(2026, 11, 28), date(2026, 12, 10)),
    (date(2024, 11, 7), date(2024, 10, 26), date(2024, 11, 8)),     # a Thursday statement: ends Friday, not a week on
    (date(2018, 11, 8), date(2018, 10, 27), date(2018, 11, 9)),
])
def test_blackout_window(statement, start, end):
    assert FC.blackout_window(statement) == (start, end)
    assert start.weekday() == 5 and end == statement + timedelta(days=1)


def test_blackout_ends_the_day_after_a_thursday_statement():
    days = [date(2024, 11, 7), date(2024, 12, 18)]
    assert FC.blackout_state(date(2024, 11, 8), days)["status"] == "in_blackout"
    after = FC.blackout_state(date(2024, 11, 9), days)
    assert after["status"] == "not_in_blackout" and after["next_meeting"] == "2024-12-18"


def test_blackout_state_inside_between_and_unknown():
    inside = FC.blackout_state(date(2026, 12, 1), FOMC)
    assert inside["status"] == "in_blackout" and inside["meeting"] == "2026-12-09"
    assert (inside["start"], inside["end"]) == ("2026-11-28", "2026-12-10") and "assumed" in inside["basis"]
    assert FC.blackout_state(date(2026, 11, 28), FOMC)["status"] == "in_blackout"      # first day
    assert FC.blackout_state(date(2026, 12, 10), FOMC)["status"] == "in_blackout"      # last day: Thursday after
    after = FC.blackout_state(date(2026, 12, 11), FOMC)
    assert after["status"] == "not_in_blackout" and after["next_meeting"] == "2027-01-27"
    assert after["next_start"] == "2027-01-16" and after["days_to_start"] == 36
    assert FC.blackout_state(date(2027, 2, 1), FOMC)["status"] == "unknown"            # the stored days have ended
    assert FC.blackout_state(date(2026, 12, 1), [])["status"] == "unknown"
    assert FC.blackout_window(date(2016, 12, 14)) is None                              # before the 2017 rule
    assert FC.blackout_state(date(2016, 12, 10), [date(2016, 12, 14)])["status"] == "unknown"


def test_release_coverage_names_the_lists_that_have_ended():
    assert FC.release_coverage(date(2026, 12, 1), CAL) == {
        "status": "ok", "ended": [], "covers_to": {"cpi": "2026-12-10", "fomc": "2027-01-27"}}
    # The last CPI date is the as_of day itself: nothing later is listed, so the list has ended.
    partial = FC.release_coverage(date(2026, 12, 10), CAL)
    assert partial["status"] == "partial" and partial["ended"] == ["cpi"]
    assert FC.release_coverage(date(2027, 1, 27), CAL)["status"] == "stale"
    assert FC.release_coverage(date(2026, 12, 1), {})["status"] == "unavailable"
    assert FC.release_coverage(date(2026, 12, 1), {"cpi": [], "fomc": FOMC})["ended"] == ["cpi"]


def test_events_status_alone_hides_an_ended_list_and_flow_events_shows_it():
    as_of = date(2026, 12, 14)
    assert M.events_state(as_of, CAL)["status"] == "ok"                    # FOMC runs on, so the block says ok
    assert FC.flow_state(as_of, TABLE, CAL)["release_coverage"]["ended"] == ["cpi"]


def test_flow_state_today_next_and_horizon():
    st = FC.flow_state(date(2026, 12, 18), TABLE, CAL)
    assert st["status"] == "ok" and st["rule"] == "flow-calendar/1" and st["derived"] == "rule"
    assert st["today"] == ["opex_monthly", "quad_witching"]
    assert st["next"]["half_day"] == {"date": "2026-12-24", "days_away": 6}
    assert st["next"]["market_holiday"] == {"date": "2026-12-25", "days_away": 7}
    assert st["next"]["month_end"]["date"] == st["next"]["quarter_end"]["date"] == "2026-12-31"
    assert st["next"]["opex_monthly"]["date"] == "2027-01-15" and st["next"]["vix_expiry"]["date"] == "2027-01-20"
    assert st["no_next"] == [] and st["table_covers_to"] == "2027-12-31"
    assert st["within_14d"] == [
        {"event": "half_day", "date": "2026-12-24"}, {"event": "market_holiday", "date": "2026-12-25"},
        {"event": "month_end", "date": "2026-12-31"}, {"event": "quarter_end", "date": "2026-12-31"},
        {"event": "market_holiday", "date": "2027-01-01"}]
    assert st["fomc_blackout"]["status"] == "not_in_blackout"


def test_flow_state_never_reads_a_day_as_its_own_next():
    for day in (date(2026, 12, 16), date(2026, 12, 18), date(2026, 12, 24), date(2026, 12, 31)):
        st = FC.flow_state(day, TABLE, CAL)
        assert all(v["days_away"] > 0 for v in st["next"].values())
        assert all(e["date"] > day.isoformat() for e in st["within_14d"])


def test_flow_state_near_and_past_the_end_of_the_table():
    near = FC.flow_state(date(2027, 12, 20), TABLE, CAL)
    assert near["status"] == "ok" and "vix_expiry" in near["no_next"] and "opex_monthly" in near["no_next"]
    # Christmas 2027 is a Saturday, so Friday the 24th is closed: a holiday, and no half-day is left in the table.
    assert near["next"]["market_holiday"]["date"] == "2027-12-24" and "half_day" in near["no_next"]
    assert near["next"]["month_end"]["date"] == "2027-12-31"
    past = FC.flow_state(TABLE.end + timedelta(days=1), TABLE, CAL)
    assert past["status"] == "unavailable" and "outside the session table" in past["reason"]
    assert past["release_coverage"]["status"] == "stale" and "today" not in past


def test_next_is_looked_for_to_the_end_of_the_table_not_a_fixed_window():
    # From the day after Thanksgiving 2021 the next half-day is a year away (2022-11-25); it is still found.
    st = FC.flow_state(date(2021, 11, 26), TABLE, CAL)
    assert st["today"] == ["half_day"] and st["next"]["half_day"] == {"date": "2022-11-25", "days_away": 364}
    assert st["no_next"] == []


def test_the_session_table_follows_a_reset_of_the_pinned_calendar_cache(monkeypatch):
    first = M.session_table()
    monkeypatch.setattr(M, "_xnys_cache", None)
    second = M.session_table()
    assert second is not first and second == first and M.session_table() is second


def test_a_non_session_day_has_no_today_kinds_but_holiday():
    st = FC.flow_state(date(2026, 12, 25), TABLE, CAL)
    assert st["today"] == ["market_holiday"]
