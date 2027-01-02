"""
GRID Alerts — Waterfall Watch.

Sends a newsletter-style email when the forced_flow_monitor decides one is
due: two or more of its four independent forced-flow conditions tripped and
either no alert is open or the picture got worse since the last one, and one
"cleared" email when the count falls back under two (the decision lives in
``intelligence.forced_flow_monitor.decide_alert``). The compound setup, short
gamma with a catalyst within 3 Sessions, combines two of the four: it is
shown and never counted. This
is the practical expression of the discipline from
docs/playbooks/opex_waterfall.md: stop trading from a directional view and
start trading from "who is about to be forced to transact, and in which
direction".

The alert is intentionally loud because by the time the waterfall starts,
the dealer is already selling into the spot — discretionary traders only
have edge if they move before the forced seller does.
"""

from __future__ import annotations

import html
import math
from datetime import date, datetime, timezone
from typing import TYPE_CHECKING, Any

from loguru import logger as log

if TYPE_CHECKING:
    from intelligence.forced_flow_monitor import MorningBriefing


SUBJECT_PREFIX = "GRID Waterfall Watch"
# Same name as intelligence.forced_flow_monitor.COMPOUND_CONDITION (a test pins them equal): the check
# that combines two others. It is shown on its own line and left out of every count.
COMPOUND_CONDITION = "compound_regime_catalyst"


# ── Formatting Helpers ──────────────────────────────────────────────────


def _esc(value: Any) -> str:
    return html.escape(str(value), quote=True)


def _number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def _date(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _threshold_state(th: dict[str, Any], regime: str | None = None) -> str:
    """A missing measurement is not a passed check; calendar absence is distinct."""
    if regime == "UNKNOWN" and th.get("name") in {"short_gamma_regime", "compound_regime_catalyst"}:
        return "MISSING"
    if _number(th.get("threshold_value")) is None:
        return "MISSING"
    if _number(th.get("current_value")) is None:
        if th.get("name") == "high_impact_catalyst_within_5d" and th.get("tripped") is False:
            return "NO LISTED EVENT"
        return "MISSING"
    if th.get("tripped") is True:
        return "TRIPPED"
    return "NOT TRIPPED" if th.get("tripped") is False else "MISSING"


def _check_counts(briefing: "MorningBriefing") -> tuple[int, int, int]:
    """Tripped, checked and missing among the independent conditions (the compound setup is not one)."""
    states = [_threshold_state(th.to_dict(), briefing.regime.regime) for th in briefing.thresholds
              if th.name != COMPOUND_CONDITION]
    missing = states.count("MISSING")
    return states.count("TRIPPED"), len(states) - missing, missing


def _is_cleared(briefing: "MorningBriefing") -> bool:
    return (getattr(briefing, "alert", None) or {}).get("decision") == "cleared"


def _chain_lines(briefing: "MorningBriefing") -> list[str]:
    """Which options chain and which close the regime was computed from."""
    regime = briefing.regime
    chain = getattr(briefing, "chain", None) or {}
    lines = []
    completed = chain.get("capture_completed_at") or getattr(regime, "chain_completed_at", None)
    behind = chain.get("sessions_behind")
    if completed or behind is not None:
        line = f"Options chain: {regime.snapshot_date}"
        if completed:
            line += f", capture completed {str(completed)[:16].replace('T', ' ')} UTC"
        if behind is not None:
            line += (". It is from the latest completed session." if behind == 0
                     else f". It misses {behind} completed session(s).")
        lines.append(line)
    spot_day = chain.get("spot_obs_date") or getattr(regime, "spot_obs_date", None)
    if spot_day:
        lines.append(f"The regime, flip distance and put-wall check are computed at the SPY close of {spot_day}, "
                     "the close before the chain was captured.")
    if chain.get("schwab_private") or getattr(regime, "schwab_private", False):
        lines.append("Private use: these numbers may come from the owner's Schwab captures. Do not forward.")
    return lines


def _format_event_line(event: dict[str, Any]) -> str:
    event_date = _date(event.get("event_date"))
    today = datetime.now(timezone.utc).date()
    status = "date unavailable; occurrence unconfirmed"
    if event_date:
        status = ("past date; outcome unconfirmed" if event_date < today
                  else "scheduled; occurrence unconfirmed")
    days = event.get("trading_days_out")
    relative = f"; T+{_esc(days)} trading days from briefing" if days is not None else ""
    return (f"<strong>{_esc(event.get('label') or event.get('kind') or 'Unnamed event')}</strong>: "
            f"{_esc(event_date or 'n/a')} ({status}{relative})")


def _format_threshold_line(th: dict[str, Any], regime: str | None = None) -> str:
    cur, threshold = _number(th.get("current_value")), _number(th.get("threshold_value"))
    cur_str = f"{cur:.2f}" if cur is not None else "n/a"
    thr_str = f"{threshold:.2f}" if threshold is not None else "n/a"
    status = _threshold_state(th, regime)
    if status == "MISSING" and regime == "UNKNOWN":
        cur_str = "n/a (regime inputs unavailable)"
    note = " Combines two checks above; not counted in the score." if th.get("name") == COMPOUND_CONDITION else ""
    return (f"{status} <strong>{_esc(th.get('name'))}</strong>: {_esc(th.get('description'))} "
            f"(current={cur_str}, threshold={thr_str}){note}")


def _build_html_body(briefing: "MorningBriefing") -> str:
    """Summary-first briefing with supplied-check coverage and source dates."""
    regime, posture = briefing.regime, briefing.posture
    tripped, checked, missing = _check_counts(briefing)
    today = datetime.now(timezone.utc).date()
    snapshot_date = _date(regime.snapshot_date)
    snapshot_age = (today - snapshot_date).days if snapshot_date else None
    snapshot_note = "Snapshot age: unavailable; source freshness unverified."
    if snapshot_age is not None:
        snapshot_note = f"Snapshot age: {snapshot_age} day(s) as of {today}; conditions were not rechecked by this email."
        if snapshot_age < 0:
            snapshot_note = "Snapshot date is in the future; source freshness unverified."
    generated_date = _date(briefing.generated_at)
    briefing_note = ""
    if generated_date and generated_date < today:
        briefing_note = f" Briefing is {(today - generated_date).days} day(s) old; this is a historical snapshot."
    independent = [th for th in briefing.thresholds if th.name != COMPOUND_CONDITION]
    summary_lines = []
    why = (getattr(briefing, "alert", None) or {}).get("reason")
    if why:
        summary_lines.append(f"Why this email: {why}.")
    summary_lines += [
        f"{len(independent)} supplied conditions: {checked} checked, {missing} missing-input conditions.",
        f"Monitor-reported risk score: {briefing.waterfall_risk_score}. "
        "The displayed count uses the supplied checks; it is not a probability, "
        "and it has not been tested against what the market did next.",
    ]
    names = [th.name.replace("_", " ") for th in independent
             if _threshold_state(th.to_dict(), regime.regime) == "TRIPPED"]
    summary_lines.append("Tripped: " + (", ".join(names) if names else "none in the available checks"))
    compound = next((th for th in briefing.thresholds if th.name == COMPOUND_CONDITION), None)
    if compound is not None:
        state = {"TRIPPED": "ON", "NOT TRIPPED": "off"}.get(
            _threshold_state(compound.to_dict(), regime.regime), "unknown (missing input)")
        summary_lines.append(f"Compound setup (short gamma with a high-impact date within 3 sessions): {state}. "
                             "It combines two of the conditions above and is not counted.")
    summary_lines += _chain_lines(briefing)
    if missing:
        summary_lines.append("Missing measurements are not all-clear conditions. Review data coverage before relying on the posture.")
    if briefing.waterfall_risk_score != tripped:
        summary_lines.append("Reported score differs from the available tripped checks; treat the headline as supplied-check coverage.")
    dated_events = sorted(((_date(e.event_date), e) for e in briefing.upcoming_events if _date(e.event_date)),
                          key=lambda pair: pair[0])
    upcoming = [(day, event) for day, event in dated_events if day >= today]
    past = sum(day < today for day, _ in dated_events)
    if upcoming:
        day, event = upcoming[0]
        summary_lines.append(f"Next listed date: {event.label} on {day}, scheduled and unconfirmed. "
                             f"{len(briefing.upcoming_events)} supplied calendar events shown; {past} past dates.")
    else:
        summary_lines.append(f"{len(briefing.upcoming_events)} supplied calendar events shown; {past} past dates. "
                             "No future dated event in this payload; calendar completeness is unverified.")
    summary_lines.append(f"Regime snapshot date: {regime.snapshot_date}. {snapshot_note}{briefing_note}")
    summary = "".join(f"<p>{_esc(line)}</p>" for line in summary_lines)

    def numeric(value: Any, spec: str = '.2f') -> str:
        number = _number(value)
        return format(number, spec) if number is not None else "n/a"

    spot = _number(regime.spot)
    spot_str = numeric(spot) if spot is not None and spot > 0 else "n/a"
    gex_str = numeric(regime.aggregate_gex, ',.0f') if regime.regime != "UNKNOWN" else "n/a"
    event_lines = "".join(f"<li>{_format_event_line(e.to_dict())}</li>" for e in briefing.upcoming_events)
    event_lines = event_lines or "<li>No calendar events supplied; schedule coverage unconfirmed.</li>"
    threshold_lines = "".join(f"<li>{_format_threshold_line(t.to_dict(), regime.regime)}</li>"
                              for t in briefing.thresholds) or "<li>No threshold checks supplied.</li>"
    cleared = _is_cleared(briefing)
    headline_color, headline_lead = ("#22C55E", "Cleared: ") if cleared else ("#EF4444", "")
    spot_day = (getattr(briefing, "chain", None) or {}).get("spot_obs_date") or getattr(regime, "spot_obs_date", None)
    spot_label = f"SPY reference close ({_esc(spot_day)})" if spot_day else "SPY spot (est)"
    return f"""
    <div style="font-size:32px;font-weight:800;color:{headline_color};">
        {headline_lead}{tripped}/{checked} checked conditions tripped
    </div>
    {summary}
    <p><strong>Regime:</strong> {_esc(regime.regime)}<br>
    <strong>{spot_label}:</strong> {spot_str}<br>
    <strong>Gamma flip:</strong> {numeric(regime.gamma_flip)}<br>
    <strong>Aggregate GEX:</strong> {gex_str}</p>
    <h3 style="color:#1A6EBF;">Supplied Forced-Flow Dates</h3>
    <ul>{event_lines}</ul>
    <h3 style="color:#1A6EBF;">Threshold Checks</h3>
    <ul>{threshold_lines}</ul>
    <h3 style="color:#F59E0B;">Standing Posture</h3>
    <p><strong>LEVER:</strong> {_esc(posture.get('lever', 'n/a'))}<br>
    <strong>CONDITION:</strong> {_esc(posture.get('condition', 'n/a'))}<br>
    <strong>THESIS:</strong> {_esc(posture.get('thesis', 'n/a'))}<br>
    <strong>INVALIDATION:</strong> {_esc(posture.get('invalidation', 'n/a'))}</p>
    <p style="color:#8AA0B5;font-size:12px;">
        Briefing generated at {_esc(briefing.generated_at)}. Generation time does not establish source freshness.
        Discipline: <code>docs/playbooks/opex_waterfall.md</code>
    </p>
    """


# ── Public API ──────────────────────────────────────────────────────────


def send_waterfall_alert(briefing: "MorningBriefing") -> bool:
    """Send a waterfall-watch email alert for the given briefing.

    Returns True on best-effort send success, False if alert emails are
    disabled, the alert layer is unavailable, or send fails. Never raises.
    """
    try:
        from alerts.email import _get_settings, _send
    except Exception as exc:
        log.warning("waterfall_watch: alerts.email import failed: {e}", e=str(exc))
        return False

    try:
        cfg = _get_settings()
        if not getattr(cfg, "ALERT_EMAIL_ENABLED", False):
            log.debug("waterfall_watch: alert email disabled, skipping send")
            return False
    except Exception:
        # If settings can't be read, fall through and still attempt the send
        pass

    score = briefing.waterfall_risk_score
    subject = build_alert_subject(briefing)
    body_html = _build_html_body(briefing)

    try:
        # Use the newsletter renderer for consistent brand styling
        accent = "green" if _is_cleared(briefing) else (
            "red" if score >= 3 or getattr(briefing, "compound_setup", False) else "amber")
        sections = [{
            "title": "Waterfall Watch: at a glance",
            "body": body_html,
            "accent": accent,
        }]
        _send(subject, sections)
        if getattr(briefing.regime, "schwab_private", False) is False:
            log.info("waterfall_watch: alert queued - monitor score {s}", s=score)
        else:
            log.info("waterfall_watch: alert queued (private use)")
        return True
    except Exception as exc:
        log.warning("waterfall_watch: send failed: {e}", e=str(exc))
        return False


def deliver_waterfall_alert(briefing: "MorningBriefing") -> str:
    """Send the e-mail and wait for the mail relay's answer. Never raises.

    Returns ``alerts.email``'s outcome: "sent" (the relay accepted it),
    "failed" (mail is off, or it was refused or never reached the relay:
    nothing went out) or "uncertain" (the connection broke while the message
    was going out). ``send_waterfall_alert`` hands the message to a thread
    and cannot tell these apart; the forced-flow cycle, which runs on
    Hermes's own thread, records the answer.
    """
    try:
        from alerts.email import _send_sync

        subject = build_alert_subject(briefing)
        accent = "green" if _is_cleared(briefing) else (
            "red" if briefing.waterfall_risk_score >= 3 or getattr(briefing, "compound_setup", False) else "amber")
        sections = [{"title": "Waterfall Watch: at a glance", "body": _build_html_body(briefing), "accent": accent}]
    except Exception as exc:
        log.warning("waterfall_watch: e-mail not built, nothing sent: {e}", e=type(exc).__name__)
        return "failed"
    try:
        outcome = _send_sync(subject, sections)
    except Exception as exc:
        log.warning("waterfall_watch: send raised, outcome unknown: {e}", e=type(exc).__name__)
        return "uncertain"
    return outcome if outcome in ("sent", "failed", "uncertain") else "uncertain"


def send_waterfall_alert_if_triggered(
    briefing: "MorningBriefing",
    threshold: int = 2,
) -> bool:
    """Convenience wrapper: only send if briefing meets the threshold."""
    if briefing.waterfall_risk_score >= threshold:
        return send_waterfall_alert(briefing)
    return False


def build_alert_subject(briefing: "MorningBriefing") -> str:
    """Expose subject-line construction for testability."""
    tripped, checked, _ = _check_counts(briefing)
    regime = " ".join(str(briefing.regime.regime).split())
    prefix = f"{SUBJECT_PREFIX} cleared" if _is_cleared(briefing) else SUBJECT_PREFIX
    chain = getattr(briefing, "chain", None) or {}
    chain_note = ""
    if chain.get("snapshot_date"):
        chain_note = f"; chain {' '.join(str(chain['snapshot_date']).split())}"
        behind = chain.get("sessions_behind")
        if isinstance(behind, int) and not isinstance(behind, bool) and behind > 0:
            chain_note += f", {behind} session(s) behind"
    return (f"{prefix} - {tripped}/{checked} checked tripped "
            f"({regime}; {briefing.waterfall_risk_score} reported{chain_note})")
