"""Tests for intelligence.forced_flow_monitor and alerts.waterfall_watch."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from unittest.mock import patch

import pytest

from intelligence.forced_flow_monitor import (
    CalendarCoverageError,
    CalendarEvent,
    CalendarWindow,
    FomcSchedule,
    ForcedFlowThreshold,
    GammaRegimeSnapshot,
    MorningBriefing,
    _third_friday,
    build_morning_briefing,
    calendar_window,
    load_fomc_schedule,
    build_posture,
    check_gamma_regime,
    run_forced_flow_cycle,
    scan_thresholds,
    upcoming_calendar_events,
)


# ── Date math helpers ────────────────────────────────────────────────────


@pytest.mark.unit
def test_third_friday_march_2026():
    """2026-03-20 is the third Friday of March 2026 (quarterly OPEX)."""
    assert _third_friday(2026, 3) == date(2026, 3, 20)


@pytest.mark.unit
def test_third_friday_december_2026():
    """2026-12-18 is the third Friday of December 2026."""
    assert _third_friday(2026, 12) == date(2026, 12, 18)


@pytest.mark.unit
def test_third_friday_always_friday():
    """The computed date is always a Friday across all 12 months of 2026."""
    for month in range(1, 13):
        assert _third_friday(2026, month).weekday() == 4


# ── Calendar enumeration ────────────────────────────────────────────────


@pytest.mark.unit
def test_upcoming_events_includes_march_quarterly():
    """Scanning from March 10 2026 should pick up March 20 quarterly OPEX."""
    events = upcoming_calendar_events(ref_date=date(2026, 3, 10), lookahead_days=15)
    kinds = {e.kind for e in events}
    assert "QUARTERLY_OPEX" in kinds
    assert "AUTOCALL_OBS" in kinds  # quarterly OPEX implies autocall obs
    q_opex = next(e for e in events if e.kind == "QUARTERLY_OPEX")
    assert q_opex.event_date == date(2026, 3, 20)


@pytest.mark.unit
def test_upcoming_events_includes_monthly_opex():
    """Scanning from April 10 should include April monthly OPEX (not quarterly)."""
    events = upcoming_calendar_events(ref_date=date(2026, 4, 10), lookahead_days=15)
    monthly = [e for e in events if e.kind == "MONTHLY_OPEX"]
    assert len(monthly) >= 1
    # April 2026 third Friday = April 17 (not a quarter-end month)
    assert any(e.event_date == date(2026, 4, 17) for e in monthly)


@pytest.mark.unit
def test_upcoming_events_includes_jheqx_roll():
    """March has a JHEQX roll on the last business day."""
    events = upcoming_calendar_events(ref_date=date(2026, 3, 25), lookahead_days=10)
    jheqx = [e for e in events if e.kind == "JHEQX_ROLL"]
    assert any(e.event_date == date(2026, 3, 31) for e in jheqx)


@pytest.mark.unit
def test_upcoming_events_includes_fomc():
    """FOMC statement days come from the Fed-sourced release-dates file."""
    events = upcoming_calendar_events(ref_date=date(2026, 1, 23), lookahead_days=10)
    assert any(e.kind == "FOMC" and e.event_date == date(2026, 1, 28) for e in events)


# ── Calendar sources (D0 gap G12): XNYS Sessions and the FOMC table ────────


def _fomc(*days: date, start: date = date(2026, 1, 1)) -> FomcSchedule:
    return FomcSchedule(days=tuple(days), covers_from=start, covers_through=max(days),
                        source="test", sha256="0" * 64)


@pytest.mark.unit
def test_a_holiday_is_not_a_trading_day():
    """Thanksgiving 2026-11-26 is skipped: the FOMC statement on 12-09 is the 10th Session after 11-24,
    where weekday arithmetic counted 11 and the 10-day window would have missed it."""
    w = calendar_window(date(2026, 11, 24), 10)
    assert w.horizon == date(2026, 12, 9)
    fomc = next(e for e in w.events if e.kind == "FOMC")
    assert (fomc.event_date, fomc.trading_days_out) == (date(2026, 12, 9), 10)


@pytest.mark.unit
@pytest.mark.parametrize(("ref", "expiry", "kind"), [
    (date(2027, 6, 10), date(2027, 6, 17), "QUARTERLY_OPEX"),   # Juneteenth observed Fri 2027-06-18
    (date(2025, 4, 10), date(2025, 4, 17), "MONTHLY_OPEX"),     # Good Friday 2025-04-18
])
def test_opex_moves_to_the_session_before_a_closed_third_friday(ref, expiry, kind):
    events = upcoming_calendar_events(ref, 10)
    assert [e.event_date for e in events if e.kind == kind] == [expiry]
    assert _third_friday(expiry.year, expiry.month) == expiry + timedelta(days=1)


@pytest.mark.unit
def test_an_early_close_is_carried_from_the_manifest():
    """The day after Thanksgiving closes at 13:00 ET; the window lists it and an event on it says so."""
    w = calendar_window(date(2026, 11, 24), 10)
    assert w.early_closes == [{"date": "2026-11-27", "close_et": "13:00"}]
    assert all(e.close_et == "16:00" for e in w.events)
    ev = upcoming_calendar_events(date(2026, 11, 24), 10, fomc=_fomc(date(2026, 11, 27), date(2026, 12, 9)))
    early = next(e for e in ev if e.event_date == date(2026, 11, 27))
    assert (early.close_et, early.trading_days_out) == ("13:00", 2)
    assert early.label.endswith("early close 13:00 ET")
    assert early.to_dict()["close_et"] == "13:00"


@pytest.mark.unit
def test_the_window_crosses_a_year_boundary():
    """From 2026-12-28: the 2026 Q4 roll on 12-31, New Year's Day closed, January OPEX in 2027."""
    w = calendar_window(date(2026, 12, 28), 15)
    assert w.horizon == date(2027, 1, 20)          # 15 Sessions: Jan 1 and MLK day (Jan 18) skipped
    got = {(e.kind, e.event_date, e.trading_days_out) for e in w.events}
    assert ("JHEQX_ROLL", date(2026, 12, 31), 3) in got
    assert ("MONTHLY_OPEX", date(2027, 1, 15), 13) in got   # weekdays would say 14


@pytest.mark.unit
def test_a_window_past_the_fomc_table_refuses():
    """Past the last listed statement day the FOMC answer is unknown, never "no FOMC"."""
    table = _fomc(date(2026, 12, 9))
    assert [e.event_date for e in upcoming_calendar_events(date(2026, 11, 24), 10, fomc=table)
            if e.kind == "FOMC"] == [date(2026, 12, 9)]
    with pytest.raises(CalendarCoverageError, match="FOMC schedule covers"):
        upcoming_calendar_events(date(2026, 11, 25), 10, fomc=table)
    with pytest.raises(CalendarCoverageError, match="FOMC schedule covers"):
        upcoming_calendar_events(date(2026, 11, 24), 10, fomc=_fomc(date(2026, 12, 9), start=date(2026, 11, 25)))


@pytest.mark.unit
def test_the_real_fomc_table_refuses_past_its_last_listed_day():
    table = load_fomc_schedule()
    assert table.days[0] >= table.covers_from and table.covers_through == table.days[-1]
    assert {date(2026, 12, 9), date(2024, 11, 7), date(2020, 4, 29)} <= set(table.days)
    with pytest.raises(CalendarCoverageError):
        table.between(table.covers_through - timedelta(days=5), table.covers_through + timedelta(days=1))


@pytest.mark.unit
def test_a_window_past_the_xnys_manifests_refuses():
    with pytest.raises(CalendarCoverageError, match="outside the pinned XNYS calendar"):
        calendar_window(date(2028, 1, 3), 10, fomc=_fomc(date(2028, 6, 1)))
    with pytest.raises(CalendarCoverageError, match="run past the pinned XNYS calendar"):
        calendar_window(date(2027, 12, 20), 10, fomc=_fomc(date(2028, 6, 1)))


@pytest.mark.unit
def test_an_fomc_day_that_is_not_a_session_refuses():
    with pytest.raises(CalendarCoverageError, match="not an XNYS Session"):
        upcoming_calendar_events(date(2026, 11, 24), 10, fomc=_fomc(date(2026, 11, 26), date(2026, 12, 9)))


@pytest.mark.unit
def test_lookahead_is_a_positive_session_count():
    for bad in (0, -1, 1.5):
        with pytest.raises(ValueError):
            calendar_window(date(2026, 11, 24), bad)


@pytest.mark.unit
def test_upcoming_events_sorted_by_date():
    events = upcoming_calendar_events(ref_date=date(2026, 3, 1), lookahead_days=60)
    dates = [e.event_date for e in events]
    assert dates == sorted(dates)


@pytest.mark.unit
def test_upcoming_events_empty_in_quiet_window():
    """A short lookahead in a quiet window may still return something — but
    confirms the function does not crash and returns a list."""
    events = upcoming_calendar_events(ref_date=date(2026, 4, 1), lookahead_days=1)
    assert isinstance(events, list)


# ── Threshold scanning ───────────────────────────────────────────────────


def _make_regime(
    regime: str = "LONG_GAMMA",
    spot: float = 500.0,
    flip: float | None = 495.0,
    put_wall: float | None = 490.0,
    call_wall: float | None = 510.0,
    gex: float = 1e9,
) -> GammaRegimeSnapshot:
    return GammaRegimeSnapshot(
        regime=regime,
        spot=spot,
        gamma_flip=flip,
        put_wall=put_wall,
        call_wall=call_wall,
        aggregate_gex=gex,
        snapshot_date="2026-04-14",
    )


@pytest.mark.unit
def test_scan_thresholds_returns_five_conditions():
    regime = _make_regime()
    thresholds = scan_thresholds(regime, events=[])
    assert len(thresholds) == 5
    names = {t.name for t in thresholds}
    assert names == {
        "gamma_flip_proximity",
        "short_gamma_regime",
        "put_wall_proximity",
        "high_impact_catalyst_within_5d",
        "compound_regime_catalyst",
    }


@pytest.mark.unit
def test_scan_thresholds_flip_proximity_tripped_when_close():
    """Spot 500, flip 498 → 0.4% distance → tripped (threshold 1.5%)."""
    regime = _make_regime(spot=500.0, flip=498.0)
    thresholds = scan_thresholds(regime, events=[])
    flip_t = next(t for t in thresholds if t.name == "gamma_flip_proximity")
    assert flip_t.tripped is True


@pytest.mark.unit
def test_scan_thresholds_flip_proximity_not_tripped_when_far():
    """Spot 500, flip 470 → 6% distance → not tripped."""
    regime = _make_regime(spot=500.0, flip=470.0)
    thresholds = scan_thresholds(regime, events=[])
    flip_t = next(t for t in thresholds if t.name == "gamma_flip_proximity")
    assert flip_t.tripped is False


@pytest.mark.unit
def test_scan_thresholds_short_gamma_regime_tripped():
    regime = _make_regime(regime="SHORT_GAMMA", gex=-1e9)
    thresholds = scan_thresholds(regime, events=[])
    sg_t = next(t for t in thresholds if t.name == "short_gamma_regime")
    assert sg_t.tripped is True


@pytest.mark.unit
def test_scan_thresholds_catalyst_tripped_when_within_5d():
    """A JHEQX roll 3 days out should trip the catalyst threshold."""
    regime = _make_regime()
    event = CalendarEvent(
        event_date=date(2026, 4, 17),
        kind="JHEQX_ROLL",
        label="JHEQX roll",
        trading_days_out=3,
    )
    thresholds = scan_thresholds(regime, events=[event])
    cat_t = next(t for t in thresholds if t.name == "high_impact_catalyst_within_5d")
    assert cat_t.tripped is True


@pytest.mark.unit
def test_scan_thresholds_catalyst_not_tripped_beyond_5d():
    """A FOMC 8 days out should not trip the 5-day catalyst threshold."""
    regime = _make_regime()
    event = CalendarEvent(
        event_date=date(2026, 4, 22),
        kind="FOMC",
        label="FOMC",
        trading_days_out=8,
    )
    thresholds = scan_thresholds(regime, events=[event])
    cat_t = next(t for t in thresholds if t.name == "high_impact_catalyst_within_5d")
    assert cat_t.tripped is False


@pytest.mark.unit
def test_scan_thresholds_compound_risk():
    """Short gamma + catalyst within 3 days = compound risk tripped."""
    regime = _make_regime(regime="SHORT_GAMMA", gex=-1e9)
    event = CalendarEvent(
        event_date=date(2026, 4, 16),
        kind="QUARTERLY_OPEX",
        label="Quarterly OPEX",
        trading_days_out=2,
    )
    thresholds = scan_thresholds(regime, events=[event])
    comp_t = next(t for t in thresholds if t.name == "compound_regime_catalyst")
    assert comp_t.tripped is True


@pytest.mark.unit
def test_scan_thresholds_unknown_regime_no_trip():
    """UNKNOWN regime should not trip short-gamma or compound conditions."""
    regime = GammaRegimeSnapshot(
        regime="UNKNOWN", spot=0.0, gamma_flip=None,
        put_wall=None, call_wall=None, aggregate_gex=0.0,
        snapshot_date="2026-04-14",
    )
    thresholds = scan_thresholds(regime, events=[])
    sg_t = next(t for t in thresholds if t.name == "short_gamma_regime")
    assert sg_t.tripped is False


# ── Posture generation ──────────────────────────────────────────────────


@pytest.mark.unit
def test_build_posture_short_gamma_has_trend_directive():
    regime = _make_regime(regime="SHORT_GAMMA")
    posture = build_posture(regime, events=[], thresholds=[])
    assert "trend" in posture["thesis"].lower()


@pytest.mark.unit
def test_build_posture_long_gamma_has_pinning_directive():
    regime = _make_regime(regime="LONG_GAMMA")
    posture = build_posture(regime, events=[], thresholds=[])
    assert "pinning" in posture["thesis"].lower()


@pytest.mark.unit
def test_build_posture_unknown_regime_reduces_size():
    regime = GammaRegimeSnapshot(
        regime="UNKNOWN", spot=0.0, gamma_flip=None,
        put_wall=None, call_wall=None, aggregate_gex=0.0,
        snapshot_date="2026-04-14",
    )
    posture = build_posture(regime, events=[], thresholds=[])
    assert "reduce size" in posture["thesis"].lower()


@pytest.mark.unit
def test_build_posture_compound_risk_prepends_waterfall_alert():
    regime = _make_regime(regime="SHORT_GAMMA")
    compound = ForcedFlowThreshold(
        name="compound_regime_catalyst",
        description="test",
        current_value=1.0,
        threshold_value=1.0,
        tripped=True,
    )
    posture = build_posture(regime, events=[], thresholds=[compound])
    assert "WATERFALL ALERT" in posture["thesis"]


# ── Orchestration ───────────────────────────────────────────────────────


@pytest.mark.unit
def test_build_morning_briefing_without_dealer_data(mock_engine):
    """When dealer_gamma returns nothing, briefing still builds with UNKNOWN regime."""
    with patch(
        "intelligence.forced_flow_monitor.check_gamma_regime",
        return_value=GammaRegimeSnapshot(
            regime="UNKNOWN", spot=0.0, gamma_flip=None,
            put_wall=None, call_wall=None, aggregate_gex=0.0,
            snapshot_date="2026-04-14",
        ),
    ):
        briefing = build_morning_briefing(mock_engine)

    assert isinstance(briefing, MorningBriefing)
    assert briefing.regime.regime == "UNKNOWN"
    assert len(briefing.thresholds) == 5
    assert 0 <= briefing.waterfall_risk_score <= 4
    assert briefing.posture["thesis"]


@pytest.mark.unit
def test_check_gamma_regime_handles_missing_import(mock_engine):
    """When dealer_gamma import fails, returns UNKNOWN regime without raising."""
    with patch.dict("sys.modules", {"physics.dealer_gamma": None}):
        result = check_gamma_regime(mock_engine)
    assert result.regime == "UNKNOWN"


@pytest.mark.unit
def test_check_gamma_regime_reads_latest_completed_spy_capture(mock_engine):
    """The monitor runs ~06:00 UTC, before the day's capture exists, so it
    must read the latest completed SPY capture (not today's UTC date)."""
    profile = {
        "ticker": "SPY",
        "snap_date": "2026-11-11",
        "chain_snap_date": "2026-11-10",
        "spot": 500.0,
        "regime": "SHORT_GAMMA",
        "gamma_flip": 501.0,
        "put_wall": 490.0,
        "call_wall": 512.0,
        "gex_aggregate": -123_000_000,
        "chain_age_seconds": 55_000,
    }

    with patch("physics.dealer_gamma.DealerGammaEngine") as engine_cls:
        engine_cls.return_value.compute_latest_completed_gex_profile.return_value = profile
        result = check_gamma_regime(mock_engine)

    # Schwab captures admitted: the briefing reaches only the owner (owner decision 2026-12-17).
    engine_cls.assert_called_once_with(db_engine=mock_engine, include_schwab=True)
    engine_cls.return_value.compute_latest_completed_gex_profile.assert_called_once_with("SPY")
    engine_cls.return_value.get_market_gex_summary.assert_not_called()
    assert result.regime == "SHORT_GAMMA"
    assert result.spot == 500.0
    assert result.gamma_flip == 501.0
    assert result.put_wall == 490.0
    assert result.call_wall == 512.0
    assert result.aggregate_gex == -123_000_000
    assert result.snapshot_date == "2026-11-10"


@pytest.mark.unit
def test_check_gamma_regime_unknown_when_no_completed_capture(mock_engine):
    """No admissible capture (or no verified SPY spot) maps to UNKNOWN --
    never a fabricated NEUTRAL/0 regime."""
    with patch("physics.dealer_gamma.DealerGammaEngine") as engine_cls:
        engine_cls.return_value.compute_latest_completed_gex_profile.return_value = {
            "ticker": "SPY", "error": "no completed capture",
        }
        result = check_gamma_regime(mock_engine)

    assert result.regime == "UNKNOWN"
    assert result.gamma_flip is None
    assert result.put_wall is None
    assert result.call_wall is None


@pytest.mark.unit
def test_check_gamma_regime_unknown_when_profile_read_raises(mock_engine):
    with patch("physics.dealer_gamma.DealerGammaEngine") as engine_cls:
        engine_cls.return_value.compute_latest_completed_gex_profile.side_effect = RuntimeError("db")
        result = check_gamma_regime(mock_engine)
    assert result.regime == "UNKNOWN"


@pytest.mark.unit
def test_scan_thresholds_no_trip_when_regime_unknown_from_missing_data():
    """UNKNOWN regime (missing spot) must not trip any threshold that is
    driven by regime/flip/wall data — only a real calendar catalyst may."""
    regime = GammaRegimeSnapshot(
        regime="UNKNOWN", spot=0.0, gamma_flip=None,
        put_wall=None, call_wall=None, aggregate_gex=0.0,
        snapshot_date="2026-09-24",
    )
    thresholds = scan_thresholds(regime, events=[])
    tripped = {t.name for t in thresholds if t.tripped}
    assert tripped == set()


@pytest.mark.unit
def test_waterfall_cycle_no_alert_when_regime_unknown_from_missing_spot(mock_engine):
    """End-to-end: missing spot -> UNKNOWN regime -> zero tripped thresholds
    -> run_forced_flow_cycle never calls send_waterfall_alert."""
    unknown_regime = GammaRegimeSnapshot(
        regime="UNKNOWN", spot=0.0, gamma_flip=None,
        put_wall=None, call_wall=None, aggregate_gex=0.0,
        snapshot_date="2026-09-24",
    )
    with patch(
        "intelligence.forced_flow_monitor.check_gamma_regime",
        return_value=unknown_regime,
    ), patch(
        "intelligence.forced_flow_monitor.calendar_window",
        return_value=CalendarWindow(ref_date=date(2026, 9, 24), horizon=date(2026, 10, 8), events=[],
                                    early_closes=[], provenance={}),
    ), patch(
        "intelligence.forced_flow_monitor._read_alert_history", return_value=[],
    ), patch(
        "intelligence.forced_flow_monitor._insert_briefing", return_value=1,
    ), patch(
        "alerts.waterfall_watch.deliver_waterfall_alert"
    ) as mock_alert:
        result = run_forced_flow_cycle(mock_engine)

    assert result["status"] == "ok"
    assert result["regime"] == "UNKNOWN"
    assert result["waterfall_risk_score"] == 0
    assert result["tripped_conditions"] == []
    mock_alert.assert_not_called()


@pytest.mark.unit
def test_briefing_to_dict_is_json_safe():
    """MorningBriefing.to_dict() must be JSON-serializable."""
    import json

    briefing = MorningBriefing(
        generated_at=datetime.now(timezone.utc).isoformat(),
        regime=_make_regime(),
        upcoming_events=[CalendarEvent(
            event_date=date(2026, 4, 17),
            kind="JHEQX_ROLL",
            label="JHEQX roll",
            trading_days_out=3,
        )],
        thresholds=[ForcedFlowThreshold(
            name="test",
            description="test",
            current_value=1.0,
            threshold_value=1.0,
            tripped=True,
        )],
        waterfall_risk_score=1,
        posture={"lever": "x", "condition": "y", "thesis": "z", "invalidation": "w"},
    )
    payload = briefing.to_dict()
    json.dumps(payload)  # must not raise


# ── Alert wiring ────────────────────────────────────────────────────────


@pytest.mark.unit
def test_waterfall_alert_subject_contains_score():
    from alerts.waterfall_watch import build_alert_subject

    briefing = MorningBriefing(
        generated_at="2026-04-14T06:30:00+00:00",
        regime=_make_regime(regime="SHORT_GAMMA"),
        upcoming_events=[],
        thresholds=[],
        waterfall_risk_score=3,
        posture={"lever": "", "condition": "", "thesis": "", "invalidation": ""},
    )
    subject = build_alert_subject(briefing)
    assert "0/0 checked" in subject
    assert "3 reported" in subject
    assert "SHORT_GAMMA" in subject


@pytest.mark.unit
def test_waterfall_alert_below_threshold_does_not_send():
    from alerts.waterfall_watch import send_waterfall_alert_if_triggered

    briefing = MorningBriefing(
        generated_at="2026-04-14T06:30:00+00:00",
        regime=_make_regime(),
        upcoming_events=[],
        thresholds=[],
        waterfall_risk_score=1,  # below default threshold of 2
        posture={"lever": "", "condition": "", "thesis": "", "invalidation": ""},
    )
    assert send_waterfall_alert_if_triggered(briefing, threshold=2) is False


@pytest.mark.unit
def test_waterfall_alert_send_handles_missing_email_layer():
    """If alerts.email layer cannot be imported, send_waterfall_alert returns False gracefully."""
    from alerts.waterfall_watch import send_waterfall_alert

    briefing = MorningBriefing(
        generated_at="2026-04-14T06:30:00+00:00",
        regime=_make_regime(regime="SHORT_GAMMA"),
        upcoming_events=[],
        thresholds=[],
        waterfall_risk_score=3,
        posture={"lever": "a", "condition": "b", "thesis": "c", "invalidation": "d"},
    )

    # Force the _send call to fail (simulating SMTP / config issue) — should not raise
    with patch("alerts.email._send", side_effect=RuntimeError("smtp down")):
        result = send_waterfall_alert(briefing)
    # Either False (graceful) or True if settings path short-circuits; must not raise
    assert result in (True, False)



def _email_briefing(regime=None, events=None):
    regime = regime or _make_regime(regime="SHORT_GAMMA")
    return MorningBriefing(
        generated_at="2026-04-14T06:30:00+00:00", regime=regime,
        upcoming_events=events or [], thresholds=scan_thresholds(regime, events or []),
        waterfall_risk_score=3,
        posture={"lever": "hedge <risk>", "condition": "x", "thesis": "all detail", "invalidation": "y"},
    )


def test_waterfall_summary_distinguishes_missing_from_clear_conditions():
    from alerts.waterfall_watch import _build_html_body
    unknown = GammaRegimeSnapshot("UNKNOWN", 0, None, None, None, 0, "2026-04-14")
    html = _build_html_body(_email_briefing(regime=unknown))
    assert "0/1 checked conditions tripped" in html
    # Three of the four independent conditions need the regime; the compound one is not a condition.
    assert "4 supplied conditions: 1 checked, 3 missing-input conditions" in html
    assert "Compound setup (short gamma with a high-impact date within 3 sessions): unknown (missing input)" in html
    assert "not a probability" in html
    assert "Aggregate GEX:</strong> n/a" in html
    assert "MISSING" in html
    assert "hedge &lt;risk&gt;" in html


def test_waterfall_keeps_all_events_and_labels_old_unconfirmed_dates():
    from alerts.waterfall_watch import _build_html_body
    events = [CalendarEvent(date(2026, 4, 14+i), "FOMC", f"Event <{i}>", i) for i in range(8)]
    html = _build_html_body(_email_briefing(events=events))
    assert "Event &lt;7&gt;" in html
    assert "2026-04-21" in html
    assert "past date; outcome unconfirmed" in html
    assert "Snapshot age:" in html
    assert "not rechecked" in html
    assert "font-size:32px" in html


def test_waterfall_send_uses_same_subject_as_public_builder():
    from alerts.waterfall_watch import build_alert_subject, send_waterfall_alert
    from types import SimpleNamespace
    briefing = _email_briefing()
    with patch("alerts.email._get_settings", return_value=SimpleNamespace(ALERT_EMAIL_ENABLED=True)), patch("alerts.email._send") as send:
        assert send_waterfall_alert(briefing)
    assert send.call_args.args[0] == build_alert_subject(briefing)
    assert "checked conditions tripped" in send.call_args.args[1][0]["body"]



@pytest.mark.parametrize("value", [None, float("nan"), float("inf"), True, "bad"])
def test_waterfall_nonfinite_measurement_is_missing_not_passed(value):
    from alerts.waterfall_watch import _format_threshold_line
    line = _format_threshold_line({"name": "test <name>", "description": "<detail>",
                                   "current_value": value, "threshold_value": 1, "tripped": False})
    assert "MISSING" in line
    assert "&lt;name&gt;" in line and "&lt;detail&gt;" in line


def test_waterfall_future_event_remains_scheduled_and_dated():
    from alerts.waterfall_watch import _format_event_line
    from datetime import timedelta
    day = datetime.now(timezone.utc).date() + timedelta(days=3)
    line = _format_event_line({"event_date": day.isoformat(), "label": "FOMC", "trading_days_out": 3})
    assert day.isoformat() in line
    assert "scheduled; occurrence unconfirmed" in line
    assert "T+3 trading days from briefing" in line


def test_waterfall_missing_event_date_does_not_become_today():
    from alerts.waterfall_watch import _format_event_line
    line = _format_event_line({"label": "<event>"})
    assert "date unavailable" in line and "today" not in line
    assert "&lt;event&gt;" in line


def test_waterfall_disabled_does_not_send():
    from alerts.waterfall_watch import send_waterfall_alert
    from types import SimpleNamespace
    with patch("alerts.email._get_settings", return_value=SimpleNamespace(ALERT_EMAIL_ENABLED=False)), patch("alerts.email._send") as send:
        assert send_waterfall_alert(_email_briefing()) is False
    send.assert_not_called()



def test_waterfall_future_snapshot_and_upcoming_recap():
    from alerts.waterfall_watch import _build_html_body, _date, _format_threshold_line
    from dataclasses import replace
    from datetime import timedelta
    now = datetime.now(timezone.utc)
    future = now.date() + timedelta(days=3)
    assert _date(now) == now.date()
    regime = replace(_make_regime(), snapshot_date=future.isoformat())
    events = [CalendarEvent(future, "FOMC", "Next <event>", 3)]
    html = _build_html_body(_email_briefing(regime=regime, events=events))
    assert "Snapshot date is in the future" in html
    assert f"Next listed date: Next &lt;event&gt; on {future}" in html
    assert "MISSING" in _format_threshold_line({"name": "test", "current_value": 1,
                                                "threshold_value": None, "tripped": True})
