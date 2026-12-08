"""
Adapter to publish alpha research signals into GRID's SignalRegistry.

Converts computed signal DataFrames into RegisteredSignal objects
and registers them for Oracle consumption.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Any

import numpy as np
import pandas as pd
from sqlalchemy.engine import Engine

from intelligence.signal_registry import (
    Direction,
    RegisteredSignal,
    SignalRegistry,
    SignalType,
    make_signal_id,
)


# 2026-04-28: explicit signal-type registry. Each factor signal has a
# behavioural type — contrarian (top=BEARISH) or momentum (top=BULLISH).
# Treating ALL signals as contrarian (the old default) inverted every
# momentum signal, including dual_horizon_equity which was the #1 wrong-
# prediction contributor in the last 30d (n=579).
_FACTOR_SIGNAL_TYPES: dict[str, str] = {
    # Contrarian: high cross-sectional rank = overbought = bearish next-period
    "vol_price_divergence": "contrarian",
    # Momentum: high cross-sectional rank = recent winner = continues bullish
    "dual_horizon_equity": "momentum",
    "dual_horizon_momentum": "momentum",
    "vol_regime_adaptive_momentum": "momentum",
    "vol_regime_equity": "momentum",
    "vol_regime_adaptive_equity": "momentum",
    "trend_volume_gate": "momentum",
}


def publish_factor_signals(
    engine: Engine,
    signal_name: str,
    signal_panel: pd.DataFrame,
    as_of_date: date | None = None,
    top_pct: float = 0.20,
    confidence: float = 0.6,
    valid_hours: int = 24,
    signal_type: str | None = None,
    *,
    max_lag_rows: int = 0,
    universe: str | None = None,
) -> int:
    """
    Publish a cross-sectional factor signal to SignalRegistry.

    Takes the latest row of the signal panel and converts ticker ranks into
    directional signals based on the signal's behavioural type
    (`_FACTOR_SIGNAL_TYPES`, override via `signal_type` param):

      - "contrarian" (top=BEARISH, bottom=BULLISH): vol_price_divergence
      - "momentum"   (top=BULLISH, bottom=BEARISH): dual_horizon_*, vol_regime_*
      - unknown:     publish as NEUTRAL (no direction asserted)

    ``max_lag_rows`` lets a ticker blank on the last row use its own value
    from up to that many rows earlier (``session_panels.latest_cross_section``);
    0 is the last row alone. ``universe`` names the calendar view the panel
    was computed on and, when given, stamps it and each ticker's row date
    (``session_date``) into the metadata.

    Returns number of signals registered.
    """
    if as_of_date is None:
        as_of_date = date.today()
    sig_type = (signal_type or _FACTOR_SIGNAL_TYPES.get(signal_name, "unknown")).lower()

    if signal_panel.empty:
        return 0

    from alpha_research.data.session_panels import latest_cross_section

    latest, row_dates = latest_cross_section(signal_panel, max_lag_rows=max_lag_rows)
    if len(latest) < 5:
        return 0

    now = datetime.now(timezone.utc)
    valid_until = now + timedelta(hours=valid_hours)
    source = f"alpha_research:{signal_name}"

    signals: list[RegisteredSignal] = []
    top_threshold = 1.0 - top_pct
    bottom_threshold = top_pct

    for ticker, rank_value in latest.items():
        if np.isnan(rank_value):
            continue

        # Direction from rank — depends on signal's behavioural type.
        if sig_type == "momentum":
            # top = recent winner = continues up
            if rank_value >= top_threshold:
                direction = Direction.BULLISH
            elif rank_value <= bottom_threshold:
                direction = Direction.BEARISH
            else:
                direction = Direction.NEUTRAL
        elif sig_type == "contrarian":
            # top = overbought = mean-revert down
            if rank_value >= top_threshold:
                direction = Direction.BEARISH
            elif rank_value <= bottom_threshold:
                direction = Direction.BULLISH
            else:
                direction = Direction.NEUTRAL
        else:
            # Unknown signal type — don't assert a direction. The signal
            # still gets published so trace_evolver can learn from the
            # rank value, but it stops voting directionally on its own.
            direction = Direction.NEUTRAL

        # Signal strength: distance from 0.5 center
        strength = abs(rank_value - 0.5) * 2  # 0 at center, 1 at extremes

        sig = RegisteredSignal(
            signal_id=make_signal_id(source, f"{ticker}:{as_of_date}"),
            source_module=source,
            signal_type=SignalType.DIRECTIONAL,
            direction=direction,
            value=float(strength),
            confidence=confidence,
            valid_from=now,
            valid_until=valid_until,
            ticker=str(ticker),
            z_score=float(rank_value - 0.5) * 2,
            freshness_hours=float(valid_hours),
            metadata={
                "signal_name": signal_name, "rank": float(rank_value),
                **({"universe": universe, "session_date": row_dates[ticker].isoformat()}
                   if universe is not None else {}),
            },
            provenance=f"alpha_research/{signal_name} as_of {as_of_date}",
        )
        signals.append(sig)

    if not signals:
        return 0

    return SignalRegistry.register(signals, engine)


def publish_regime_signal(
    engine: Engine,
    signal_name: str,
    state: str,
    confidence: float,
    metadata: dict[str, Any] | None = None,
    valid_hours: int = 24,
) -> int:
    """
    Publish a regime signal (VIX exposure, credit cycle, etc.).

    Regime signals are ticker-agnostic and apply to the whole portfolio.
    """
    now = datetime.now(timezone.utc)
    valid_until = now + timedelta(hours=valid_hours)
    source = f"alpha_research:{signal_name}"

    # 2026-04-28: regime states are NOT directional bets.
    #
    # Postmortem analysis on 30d of failed predictions found that regime
    # signals published with directional mappings hit 0% accuracy across
    # n=199+ predictions per signal:
    #   - alpha_research:credit_cycle:    0/199 right
    #   - alpha_research:vix_exposure:    0/199 right (subset of failures)
    #   - alpha_research:dual_horizon...: 579 wrong (separate factor signal)
    #
    # Why: a slow-moving regime variable (credit cycle, VIX/MA ratio) carries
    # no information about NEXT-DAY price direction. "Calm VIX" doesn't mean
    # market goes up tomorrow; "credit expansion" can persist for quarters
    # without the index moving. Treating regime state as a daily directional
    # signal is pure noise.
    #
    # Correct architecture: regime signals should drive POSITION SIZING,
    # STRATEGY SELECTION, and the weighting of OTHER directional signals
    # (per credit_cycle's own signal_families.prefer/avoid output that
    # oracle currently ignores).
    #
    # Stopgap: publish all regime signals with Direction.NEUTRAL so they
    # stop being treated as directional bets. Oracle will keep them in the
    # signals payload (so trace_evolver can still learn from regime + outcome
    # pairs) but the conviction stack won't multiply by their direction.
    direction = Direction.NEUTRAL

    sig = RegisteredSignal(
        signal_id=make_signal_id(source, f"regime:{state}:{now.date()}"),
        source_module=source,
        signal_type=SignalType.REGIME,
        direction=direction,
        value=confidence,
        confidence=confidence,
        valid_from=now,
        valid_until=valid_until,
        freshness_hours=float(valid_hours),
        metadata={"state": state, **(metadata or {})},
        provenance=f"alpha_research/{signal_name}",
    )

    return SignalRegistry.register([sig], engine)


#: Calendar views the factor signals are computed and ranked on
#: (``alpha_research.data.session_panels``). Equities rank against equities
#: on completed XNYS sessions; continuous (24/7) instruments against each
#: other on completed UTC days.
EQUITY_SESSIONS_UNIVERSE = "us_equity_completed_sessions"
CONTINUOUS_DAYS_UNIVERSE = "continuous_completed_utc_days"


def _factor_universes(
    prices: pd.DataFrame, now: datetime, *, start: date | None = None,
) -> list[tuple[str, pd.DataFrame]]:
    """The non-empty calendar views of ``prices`` a factor signal runs on, at ``now``.

    The equity view is on the XNYS session spine from ``start`` (default: the
    panel's first date), so a completed session with no data is a gap.
    """
    from alpha_research.data.session_panels import (
        completed_equity_sessions,
        completed_utc_days,
        split_by_trading_calendar,
    )

    equities, continuous = split_by_trading_calendar(prices)
    views = [
        (EQUITY_SESSIONS_UNIVERSE, completed_equity_sessions(equities, now, start=start)),
        (CONTINUOUS_DAYS_UNIVERSE, completed_utc_days(continuous, now)),
    ]
    return [(name, view) for name, view in views if not view.empty and len(view.columns)]


def _ranks_on_observed_prices(ranks: pd.DataFrame, prices: pd.DataFrame) -> pd.DataFrame:
    """``ranks`` only where the ticker has a price on that row, re-ranked among those tickers.

    ``vol_price_divergence`` scores a ticker with no price as 0 (no
    extension), so a session with no close, or with one ticker's close
    missing, would rank fabricated zeros. Masking them and re-ranking gives
    the percentile the raw score has among the tickers that printed (rank is
    order-preserving); for the momentum factors, already NaN there, it is
    the identity. A ticker without a close is then read from its own
    previous session, or not at all (``latest_cross_section``).
    """
    observed = prices.reindex(index=ranks.index, columns=ranks.columns).notna()
    return ranks.where(observed).rank(axis=1, pct=True)


def _utc_now() -> datetime:
    """The wall clock, in UTC; the one seam tests pin."""
    return datetime.now(timezone.utc)


def _live_clock() -> tuple[date, datetime]:
    """``(today, wall clock)``: one sampled UTC instant and its UTC date.

    The date is the instant's UTC date, never the host's local date, so the
    vintage day of the live call matches the UTC-day vintages
    (``store/pit.py``) and the explicit-date check on every host time zone.
    """
    wall_clock = _utc_now().astimezone(timezone.utc)
    return wall_clock.date(), wall_clock


def _decision_clock(as_of_date: date | None) -> tuple[date, datetime]:
    """``(as_of_date, sessions_complete_by)`` for ``publish_all_alpha_signals``.

    The contract is a decision date; its docstring has the rules. The instant
    returned only picks which sessions are complete; it never narrows the
    vintages read, which are day-granular.
    """
    today, wall_clock = _live_clock()
    if as_of_date is None:
        return today, wall_clock
    if as_of_date > wall_clock.astimezone(timezone.utc).date():
        raise ValueError(
            f"decision date {as_of_date} is after today's UTC date: its vintages do not exist yet"
        )
    from store.pit import retraction_cutoff  # the last instant of the UTC day, as the PIT read means it

    return as_of_date, min(retraction_cutoff(as_of_date), wall_clock)


def publish_all_alpha_signals(
    engine: Engine, as_of_date: date | None = None,
) -> dict:
    """
    Run all alpha research signals and publish to SignalRegistry.

    The three factor signals are computed per calendar universe
    (``_factor_universes``): equities on XNYS sessions whose close is
    complete (see "Decision date" below), continuous instruments on UTC days
    that have ended. Before 2026-12-01 they ran on the mixed panel
    and ranked its last row, which blanked every equity on Mondays, after
    holidays and whenever "today" held a 24/7 print or a partial value
    (``alpha_research/data/session_panels.py`` has the production counts).
    Each universe's ranks are published under the same source; a ticker
    whose close for the newest completed session has not landed is ranked
    from its own previous session (``max_lag_rows=1``), and every row says
    which universe and session it describes. The equity view is reindexed
    onto every completed XNYS session (``completed_equity_sessions``), so a
    session with no data is a gap: returns are not bridged across it and a
    value older than one session is not published.

    Decision date (day-granular). The contract is a date, not an instant.
    ``as_of_date`` is the point-in-time vintage day of every read
    (``store/pit.py``): a value counts only if its vintage, the UTC day of
    the pull it was resolved from, is on or before ``as_of_date``, whatever
    hour that pull landed. A past ``as_of_date`` reads every vintage of that
    day and every XNYS session complete by the end of that UTC day. With no
    ``as_of_date`` (the live Hermes call) the date is today's UTC date (not
    the host's local date) and the sessions are those complete at the wall
    clock; an ``as_of_date`` of today does
    the same, so a session still in progress is never read as complete. A
    date after today's UTC date is refused (``ValueError``). There is no
    intraday decision instant and no intraday point-in-time claim: proving
    what was known at an hour of a past day needs timestamped receipts,
    which ``resolved_series`` does not provide.

    Returns dict of signal_name → count registered.
    """
    from alpha_research.data.panel_builder import build_price_panel
    from alpha_research.signals.credit_cycle import compute_credit_cycle
    from alpha_research.signals.exposure_scaler import compute_vix_exposure_scalar
    from alpha_research.signals.quanta_alpha import (
        vol_price_divergence,
        vol_regime_adaptive_equity,
        dual_horizon_equity,
    )

    as_of_date, sessions_complete_by = _decision_clock(as_of_date)

    results = {}

    # 1. Factor signals, each on its calendar universes:
    #    vol-price divergence (proven signal: Sharpe 0.94 on GRID data) and
    #    the equity-tuned momentum signals.
    start_date = as_of_date - timedelta(days=120)
    prices = build_price_panel(
        engine, start_date=start_date, end_date=as_of_date, as_of_date=as_of_date,
    )
    if not prices.empty:
        factors = (
            ("vol_price_divergence", vol_price_divergence, {}),
            ("vol_regime_equity", vol_regime_adaptive_equity, {"top_pct": 0.20, "confidence": 0.5}),
            ("dual_horizon_equity", dual_horizon_equity, {"top_pct": 0.20, "confidence": 0.5}),
        )
        universes = _factor_universes(prices, sessions_complete_by, start=start_date)
        for name, compute, kwargs in factors:
            results[name] = 0
            for universe, view in universes:
                published = publish_factor_signals(
                    engine, name, _ranks_on_observed_prices(compute(view), view), as_of_date,
                    max_lag_rows=1, universe=universe, **kwargs,
                )
                results[name] = results.get(name, 0) + published

    # 2. VIX Exposure Scalar
    vix_result = compute_vix_exposure_scalar(engine, as_of_date)
    if vix_result.get("regime_hint") != "unknown":
        results["vix_exposure"] = publish_regime_signal(
            engine,
            "vix_exposure",
            vix_result["regime_hint"],
            confidence=min(abs(vix_result.get("ratio", 1.0) - 1.0) * 2, 1.0),
            metadata=vix_result,
        )

    # 3. Credit Cycle
    credit = compute_credit_cycle(engine, as_of_date)
    if credit.get("confidence", 0) > 0:
        results["credit_cycle"] = publish_regime_signal(
            engine,
            "credit_cycle",
            credit["state"],
            confidence=credit["confidence"],
            metadata=credit,
        )

    return results
