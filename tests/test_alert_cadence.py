"""Tests for alerts/cadence.py (GRID-STALE-SOURCES-AUDIT-20260929.md).

Pure-function coverage — no database needed. Exercises:
  * override-map precedence over catalog metadata over the DAILY default
  * business-day-aware grace for DAILY (weekend + a holiday case)
  * never-pulled sources are always stale
  * the SEC_FTD-style SEMIMONTHLY tier
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from alerts import cadence


def _dt(y, m, d, h=0):
    return datetime(y, m, d, h, tzinfo=timezone.utc)


# ── cadence_for_source precedence ────────────────────────────────────────


class TestCadenceForSource:
    def test_placeholder_daily_update_frequency_defers_to_latency_class(self):
        # Live catalog 2026-11-04: update_frequency='DAILY' on 106/107 active
        # rows; latency_class holds the real cadence (NYFED_GSCPI = MONTHLY).
        got = cadence.cadence_for_source(
            "some_new_source", update_frequency="DAILY", latency_class="MONTHLY",
        )
        assert got == cadence.MONTHLY

    def test_daily_update_frequency_without_latency_class_stays_daily(self):
        got = cadence.cadence_for_source("some_new_source", update_frequency="DAILY")
        assert got == cadence.DAILY

    def test_override_map_hit_is_case_and_whitespace_insensitive(self):
        assert cadence.cadence_for_source("BLS") == cadence.MONTHLY
        assert cadence.cadence_for_source(" bls ") == cadence.MONTHLY
        assert cadence.cadence_for_source("Bls") == cadence.MONTHLY

    def test_override_map_wins_over_catalog_metadata(self):
        # BLS's catalog update_frequency famously says DAILY (the audit's
        # "110 of 111" finding) — the override must win regardless.
        got = cadence.cadence_for_source("BLS", update_frequency="DAILY")
        assert got == cadence.MONTHLY

    def test_sec_ftd_gets_the_semimonthly_tier(self):
        assert cadence.cadence_for_source("sec_ftd") == cadence.SEMIMONTHLY

    def test_quarterly_override(self):
        assert cadence.cadence_for_source("buyback_execution") == cadence.QUARTERLY

    def test_unmapped_source_falls_back_to_update_frequency(self):
        got = cadence.cadence_for_source("some_new_source", update_frequency="monthly")
        assert got == cadence.MONTHLY

    def test_unmapped_source_falls_back_to_latency_class_when_no_update_frequency(self):
        got = cadence.cadence_for_source("some_new_source", latency_class="WEEKLY")
        assert got == cadence.WEEKLY

    def test_intraday_latency_class_is_an_explicit_daily_key(self):
        # INTRADAY is in the live source_catalog_latency_class_check (8 live
        # rows on 2026-10-20) but had no _METADATA_CADENCE key, so it reached
        # DAILY only through the DEFAULT_CADENCE fallback. Pin it as explicit.
        assert cadence._METADATA_CADENCE["INTRADAY"] is cadence.DAILY
        got = cadence.cadence_for_source("some_new_source", latency_class="intraday")
        assert got is cadence.DAILY

    def test_update_frequency_takes_priority_over_latency_class(self):
        got = cadence.cadence_for_source(
            "some_new_source", update_frequency="QUARTERLY", latency_class="WEEKLY",
        )
        assert got == cadence.QUARTERLY

    def test_unrecognized_metadata_values_fall_through_to_default(self):
        got = cadence.cadence_for_source("some_new_source", update_frequency="FORTNIGHTLY")
        assert got == cadence.DEFAULT_CADENCE

    def test_fully_unknown_source_gets_conservative_daily_default(self):
        assert cadence.cadence_for_source("totally_unclassified_source") == cadence.DAILY
        assert cadence.DEFAULT_CADENCE == cadence.DAILY


# ── is_excluded ──────────────────────────────────────────────────────────


class TestIsExcluded:
    def test_exclusion_set_holds_only_owner_retired_sources(self):
        # Populated only with owner sign-off (audit §5 item 4):
        # tiingo_fundamentals was retired by the owner on 2026-11-08; the
        # QuiverQuant and Twelve Data catalog rows on 2026-12-06 (owner:
        # "cut quiver, turn off both pullers"; ingestion/retired_feeds.py).
        assert cadence.RETIRED_SOURCE_EXCLUSIONS == frozenset({
            "tiingo_fundamentals",
            "quiverquant", "quiverquant_bulk", "congress_trading",
            "twelvedata", "twelvedata_stats", "twelvedata_splits", "twelvedata_dividends",
        })
        assert cadence.is_excluded(" TIINGO_FUNDAMENTALS ") is True
        assert cadence.is_excluded("CONGRESS_TRADING") is True
        assert cadence.is_excluded("TWELVEDATA") is True

    def test_nothing_else_is_excluded(self):
        assert cadence.is_excluded("GDELT_BULK") is False
        assert cadence.is_excluded("any_source") is False
        assert cadence.is_excluded("TIINGO") is False
        assert cadence.is_excluded("SEC_INSIDER") is False      # the free Form 4 stand-in stays watched
        assert cadence.is_excluded("CONGRESS_GOV") is False     # legislation, not trades


class TestHfArchiveCadence:
    @pytest.mark.parametrize("catalog_frequency", ["DAILY", "REALTIME", "MONTHLY"])
    def test_archive_override_wins_over_catalog_metadata(self, catalog_frequency):
        assert cadence.cadence_for_source(
            " HF_Financial_News ",
            update_frequency=catalog_frequency,
            latency_class="REALTIME",
        ) == cadence.WEEKLY

    @pytest.mark.parametrize(
        "elapsed,expected_stale",
        [
            (timedelta(hours=168), False),  # Next scheduled weekly check.
            (timedelta(days=8, seconds=-1), False),
            (timedelta(days=8), False),
            (timedelta(days=8, seconds=1), True),
        ],
    )
    def test_archive_alert_uses_eight_calendar_day_boundary(self, elapsed, expected_stale):
        last_success = _dt(2026, 9, 20, 3)  # Sunday legacy weekly check.
        archive_cadence = cadence.cadence_for_source("hf_financial_news")
        assert cadence.is_stale(
            last_success, last_success + elapsed, archive_cadence,
        ) is expected_stale

    def test_archive_still_flags_missing_or_long_overdue_success(self):
        now = _dt(2026, 9, 29)
        archive_cadence = cadence.cadence_for_source("hf_financial_news")
        assert cadence.is_excluded("hf_financial_news") is False
        assert cadence.is_stale(None, now, archive_cadence) is True
        assert cadence.is_stale(now - timedelta(days=15), now, archive_cadence) is True


# ── is_stale / age_hours ─────────────────────────────────────────────────


class TestIsStale:
    def test_never_pulled_is_always_stale(self):
        assert cadence.is_stale(None, _dt(2026, 9, 28), cadence.DAILY) is True
        assert cadence.age_hours(None, _dt(2026, 9, 28)) is None

    def test_daily_within_grace_is_fresh(self):
        # A Tuesday->Wednesday gap (no weekend involved): 20h < 30h grace.
        last = _dt(2026, 9, 22, 8)  # Tuesday 08:00
        now = _dt(2026, 9, 23, 4)   # Wednesday 04:00 (+20h)
        assert cadence.is_stale(last, now, cadence.DAILY) is False

    def test_daily_past_grace_on_a_weekday_is_stale(self):
        last = _dt(2026, 9, 22, 8)   # Tuesday 08:00
        now = _dt(2026, 9, 23, 20)   # Wednesday 20:00 (+36h, no weekend)
        assert cadence.is_stale(last, now, cadence.DAILY) is True

    def test_weekly_within_cadence_is_fresh(self):
        last = _dt(2026, 9, 20)
        now = _dt(2026, 9, 25)  # +5 days, well under the 8-day grace
        assert cadence.is_stale(last, now, cadence.WEEKLY) is False

    def test_weekly_past_cadence_is_stale(self):
        last = _dt(2026, 9, 1)
        now = _dt(2026, 9, 15)  # +14 days > 8-day grace
        assert cadence.is_stale(last, now, cadence.WEEKLY) is True

    def test_monthly_within_cadence_is_fresh(self):
        last = _dt(2026, 8, 1)
        now = _dt(2026, 9, 10)  # ~40 days, within the ~43-day grace
        assert cadence.is_stale(last, now, cadence.MONTHLY) is False


class TestDailyBusinessDayAwareGrace:
    """The audit's business-day-aware requirement: weekends (and a small
    set of US market holidays) don't count against a DAILY source."""

    def test_friday_pull_is_not_stale_monday_morning(self):
        # Friday 2026-09-18 08:00 -> Monday 2026-09-21 10:00 is 74h of wall
        # clock, well past the plain 30h grace, but only ~26h of it is
        # business time (Fri 08:00->24:00 = 16h, then Mon 00:00->10:00 =
        # 10h; Sat/Sun don't count).
        last = _dt(2026, 9, 18, 8)   # Friday
        now = _dt(2026, 9, 21, 10)   # Monday
        assert cadence.is_stale(last, now, cadence.DAILY) is False

    def test_friday_pull_is_stale_if_still_missing_tuesday(self):
        last = _dt(2026, 9, 18, 8)   # Friday
        now = _dt(2026, 9, 22, 20)   # Tuesday (one full extra business day late)
        assert cadence.is_stale(last, now, cadence.DAILY) is True

    def test_weekday_gap_is_unaffected_by_weekend_logic(self):
        # A Wednesday->Thursday gap should behave identically to the plain
        # (non-business-day-aware) case since no weekend falls inside it.
        last = _dt(2026, 9, 23, 8)   # Wednesday
        now = _dt(2026, 9, 25, 20)   # Friday (+60h, no weekend crossed)
        assert cadence.is_stale(last, now, cadence.DAILY) is True

    def test_holiday_adjacent_to_a_weekend_extends_the_grace(self):
        # Memorial Day 2026 falls on Monday 2026-05-25, right after a
        # weekend -- a classic 3-day-weekend gap. A source pulled Friday
        # 2026-05-22 08:00 and not checked again until Tuesday 2026-05-26
        # 10:00 has three non-business days in between (Sat, Sun, the
        # Monday holiday) plus the plain 30h grace -- must not be flagged.
        # (Without the holiday in the calendar, grace would only cover the
        # weekend -- 30h + 48h = 78h -- and this same 98h gap WOULD be
        # flagged; the holiday is what keeps it fresh.)
        last = _dt(2026, 5, 22, 8)
        now = _dt(2026, 5, 26, 10)
        assert cadence.is_stale(last, now, cadence.DAILY) is False

    def test_holiday_extension_does_not_cover_a_second_missed_business_day(self):
        last = _dt(2026, 5, 22, 8)
        now = _dt(2026, 5, 27, 20)  # Wednesday -- one more business day late
        assert cadence.is_stale(last, now, cadence.DAILY) is True

    @pytest.mark.parametrize(
        "year,expected",
        [
            (2026, {
                "2026-01-01", "2026-01-19", "2026-02-16", "2026-05-25",
                "2026-06-19", "2026-07-04", "2026-09-07", "2026-11-26",
                "2026-12-25",
            }),
        ],
    )
    def test_computed_holiday_set_matches_known_dates(self, year, expected):
        holidays = cadence._us_market_holidays(year)
        assert {d.isoformat() for d in holidays} == expected


def test_annual_latency_class_maps_to_quarterly_not_default_daily():
    """ANNUAL is in the live source_catalog CHECK (pushshift_reddit declares it);
    without a key it fell to DEFAULT_CADENCE (DAILY) and would flag a yearly
    archive stale after 30 h."""
    from alerts.cadence import QUARTERLY, cadence_for_source

    assert cadence_for_source("pushshift_reddit", latency_class="ANNUAL") is QUARTERLY


def test_world_bank_is_annual_data_on_the_coarsest_tier():
    assert cadence.cadence_for_source("world_bank", update_frequency="DAILY", latency_class="EOD") is cadence.QUARTERLY


def test_live_catalog_monthly_and_weekly_rows_resolve_from_latency_class():
    # Comtrade (MONTHLY) and ecb_ilm_ltro (WEEKLY) were stale-flagged on
    # 2026-11-04 although healthy: update_frequency='DAILY' masked them.
    assert cadence.cadence_for_source("Comtrade", update_frequency="DAILY", latency_class="MONTHLY") is cadence.MONTHLY
    assert cadence.cadence_for_source("ecb_ilm_ltro", update_frequency="DAILY", latency_class="WEEKLY") is cadence.WEEKLY


# ── DAILY on New York dates (tiingo, GRID #1129) ─────────────────────────


def test_tiingo_is_daily_on_new_york_dates() -> None:
    got = cadence.cadence_for_source("tiingo")
    assert got is cadence.DAILY_NEW_YORK
    assert (got.kind, got.grace_hours, got.business_day_aware, got.day_tz) == ("DAILY", 30.0, True, "America/New_York")


def test_a_friday_run_that_ends_on_saturday_utc_is_not_stale_on_monday() -> None:
    # Tiingo_Prices at 20:05 New York: Friday's run ends 01:20 Saturday UTC (EST); Monday's ends 01:20 Tuesday UTC.
    friday = datetime(2026, 12, 12, 1, 20, tzinfo=timezone.utc)
    before_mondays_run_ends = datetime(2026, 12, 15, 1, 19, tzinfo=timezone.utc)
    assert not cadence.is_stale(friday, before_mondays_run_ends, cadence.DAILY_NEW_YORK)
    # by UTC dates only Sunday is excused: the case DAILY_NEW_YORK exists for
    assert cadence.is_stale(friday, before_mondays_run_ends, cadence.DAILY)
    # a source that really missed Monday's run is still caught
    assert cadence.is_stale(friday, datetime(2026, 12, 16, 7, 30, tzinfo=timezone.utc), cadence.DAILY_NEW_YORK)


def test_new_york_dates_keep_a_weekday_gap_at_the_plain_daily_grace() -> None:
    tue = datetime(2026, 12, 16, 1, 20, tzinfo=timezone.utc)  # Tuesday's run, ended 20:20 EST
    assert not cadence.is_stale(tue, tue + timedelta(hours=30), cadence.DAILY_NEW_YORK)
    assert cadence.is_stale(tue, tue + timedelta(hours=30, minutes=1), cadence.DAILY_NEW_YORK)
