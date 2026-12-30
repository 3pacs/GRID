"""
GRID Intelligence Scheduler — background loop for periodic intelligence tasks.

Runs hourly briefings, capital flow refreshes, daily context pulls,
taxonomy audits, celestial briefings, dealer flow briefings, and options
recommendations. Three jobs — nightly bulk hypothesis generation
(``_nightly_research``), the weekly scanner-weights writer
(``_options_tracker``), and hourly legacy paper trading
(``_paper_trading_signals``) — are held off by default per the 2026-09-28
owner decision (GRID-WAVE3-HELD-WRITERS-TRIAGE-20260927.md §6) and are
only registered with `schedule` when their respective
``GRID_ENABLE_*_JOB`` flag is set; see the "Schedule registration"
section below. The daily Taiwan Strait OSINT job
(``_taiwan_strait_osint_daily``) is likewise held off by default behind
``GRID_ENABLE_TAIWAN_STRAIT_OSINT_JOB`` (owner decision 2026-09-29).

Extracted from api/main.py lifespan to keep the API entry point lean
and make the scheduler independently testable.
"""

from __future__ import annotations

import time
from typing import Any, Callable

import schedule as _sched
from loguru import logger as log

_ACTOR_NEWS_BATCH_BUDGET_SECONDS = 30.0


def _run_logged_altdata_job(
    engine: Any,
    puller_name: str,
    source_name: str,
    runner: Callable[[Any], dict[str, Any]],
) -> dict[str, Any]:
    """Run a ``{"fetched", "inserted"}`` altdata job and record it in pull_log.

    The wage-tracker and buyback jobs ran daily here but never wrote
    pull_log, so a pull_log-based triage (2026-11-07) reported them as
    "stopped" while journald showed every run. A run that fetched nothing
    is FAILED; one that fetched rows but found none new is SUCCESS with a
    ``NO_NEW_DATA`` note and 0 rows (the same marker SmartScheduler uses).
    """
    from sqlalchemy import text

    from ingestion.pull_context import PullContext

    source_id: int | None = None
    try:
        with engine.connect() as conn:
            row = conn.execute(
                text("SELECT id FROM source_catalog WHERE name = :n"),
                {"n": source_name},
            ).fetchone()
            source_id = int(row[0]) if row else None
    except Exception as exc:  # noqa: BLE001
        log.warning("source_catalog lookup failed for {s}: {e}", s=source_name, e=str(exc))

    with PullContext(engine, puller_name, source_id=source_id) as ctx:
        result = runner(engine)
        fetched = int(result.get("fetched", 0) or 0)
        inserted = int(result.get("inserted", 0) or 0)
        ctx.record_rows(inserted)
        if fetched == 0:
            ctx.set_status("FAILED", "fetched 0 rows")
        elif inserted == 0:
            ctx.set_note(f"NO_NEW_DATA: {fetched} fetched, 0 new")
    return result


def run_intelligence_loop() -> None:
    """Background loop: hourly briefings, 4h capital flows, daily wiki + crypto.

    This function blocks forever (designed to run in a daemon thread).
    All task failures are caught and logged — the loop never crashes.
    """
    from config import Settings

    _s = Settings()  # gates the three Wave 3 held-writer jobs below

    # ── Task definitions ────────────────────────────────────────────────

    def _hourly_briefing() -> None:
        try:
            from ollama.market_briefing import MarketBriefingEngine
            from db import get_engine as _ge
            mbe = MarketBriefingEngine(db_engine=_ge())
            mbe.generate_briefing("hourly", save=True)
            log.info("Hourly briefing generated (intelligence loop)")
        except Exception as exc:
            log.debug("Hourly briefing failed: {e}", e=str(exc))

    def _capital_flow_refresh() -> None:
        try:
            from analysis.capital_flows import CapitalFlowResearchEngine
            from db import get_engine as _ge
            cfe = CapitalFlowResearchEngine(db_engine=_ge())
            cfe.run_research(force=True)
            log.info("Capital flow refresh complete (intelligence loop)")
        except Exception as exc:
            log.debug("Capital flow refresh failed: {e}", e=str(exc))

    def _daily_context() -> None:
        try:
            from ingestion.wiki_history import WikiHistoryPuller
            from db import get_engine as _ge
            wp = WikiHistoryPuller(db_engine=_ge())
            data = wp.pull_today()
            wp.save_to_db(data)
            log.info("Wiki history ingested: {n} events", n=len(data.get("wiki_events", [])))
        except Exception as exc:
            log.debug("Wiki history failed: {e}", e=str(exc))

        try:
            from ingestion.coingecko import CoinGeckoPuller
            from db import get_engine as _ge
            cg = CoinGeckoPuller(_ge())
            cg.pull_all()
            log.info("CoinGecko crypto prices refreshed (intelligence loop)")
        except Exception as exc:
            log.debug("CoinGecko pull failed: {e}", e=str(exc))

        try:
            from ingestion.social_sentiment import SocialSentimentPuller
            from db import get_engine as _ge
            sp = SocialSentimentPuller(db_engine=_ge())
            result = sp.pull_all()
            sp.save_to_db(result)
            log.info("Social sentiment: {s}", s=result.get("summary", ""))
        except Exception as exc:
            log.debug("Social sentiment failed: {e}", e=str(exc))

    def _nightly_research() -> None:
        try:
            from analysis.research_agent import run_full_research
            from db import get_engine as _ge
            result = run_full_research(_ge())
            log.info("Nightly research complete: {r}", r=str(result)[:200])
        except Exception as exc:
            log.debug("Nightly research failed: {e}", e=str(exc))

    def _taxonomy_audit() -> None:
        try:
            from analysis.taxonomy_audit import run_taxonomy_audit
            from db import get_engine as _ge
            report = run_taxonomy_audit(_ge())
            fixes = len(report.get("auto_fixes", []))
            recs = len(report.get("recommendations", []))
            log.info(
                "Taxonomy audit: {f} auto-fixes, {r} recommendations, {c}% coverage",
                f=fixes, r=recs, c=report.get("stats", {}).get("coverage_pct", 0),
            )
        except Exception as exc:
            log.debug("Taxonomy audit failed: {e}", e=str(exc))

    # _price_fallback (ingestion/price_fallback.py) is retired: it wrote
    # backdated resolved_series vintages directly and every write failed on
    # the production schema (E1-V7 / DATA-FIX DFa).

    def _paper_trading_signals() -> None:
        try:
            from trading.signal_executor import execute_signals
            from db import get_engine as _ge
            result = execute_signals(_ge())
            log.info(
                "Paper trading: {o} opened, {c} closed",
                o=result.get("trades_opened", 0), c=result.get("trades_closed", 0),
            )
        except Exception as exc:
            log.debug("Paper trading signals failed: {e}", e=str(exc))

    def _celestial_briefing() -> None:
        try:
            from ollama.celestial_briefing import generate_celestial_briefing
            from db import get_engine as _ge
            result = generate_celestial_briefing(_ge())
            log.info("Celestial briefing generated: {n} chars", n=len(result.get("content", "")))
        except Exception as exc:
            log.debug("Celestial briefing failed: {e}", e=str(exc))

    def _weekly_astro_correlations() -> None:
        try:
            from analysis.astro_correlations import AstroCorrelationEngine
            from db import get_engine as _ge
            ace = AstroCorrelationEngine(_ge())
            results = ace.get_cached_or_compute(force_refresh=True)
            log.info("Weekly astro correlations: {n} significant pairs", n=len(results))
        except Exception as exc:
            log.debug("Astro correlations failed: {e}", e=str(exc))

    def _dealer_flow_briefing() -> None:
        try:
            from ollama.dealer_flow_briefing import generate_dealer_flow_briefing
            from db import get_engine as _ge
            result = generate_dealer_flow_briefing(_ge())
            log.info("Dealer flow briefing generated: {n} chars", n=len(result.get("content", "")))
        except Exception as exc:
            log.debug("Dealer flow briefing failed: {e}", e=str(exc))

    def _options_recommendations() -> None:
        try:
            from trading.options_recommender import OptionsRecommender
            from db import get_engine as _ge
            rec = OptionsRecommender(db_engine=_ge())
            recs = rec.generate_recommendations()
            log.info("Options recommendations generated: {n} recommendations", n=len(recs))
        except Exception as exc:
            log.debug("Options recommendations failed: {e}", e=str(exc))

    def _options_tracker() -> None:
        try:
            from trading.options_tracker import run_improvement_cycle
            from db import get_engine as _ge
            result = run_improvement_cycle(_ge())
            log.info(
                "Options tracker cycle complete — scored={s}",
                s=result.get("scoring_summary", {}).get("scored", 0),
            )
        except Exception as exc:
            log.debug("Options tracker failed: {e}", e=str(exc))

    def _crucix_ingest() -> None:
        """Bridge Crucix OSINT data into GRID every 15 minutes."""
        try:
            from ingestion.crucix_bridge import CrucixBridgePuller
            from db import get_engine as _ge
            puller = CrucixBridgePuller(_ge())
            result = puller.pull_all()
            log.info(
                "Crucix bridge: {s} series, {n} news, {sig} signals",
                s=result.get("rows_inserted", 0),
                n=result.get("news_inserted", 0),
                sig=result.get("signals_inserted", 0),
            )
        except Exception as exc:
            log.debug("Crucix bridge failed: {e}", e=str(exc))

    def _actor_news_top200() -> None:
        """INTEL-1: pull free-source news for top-200 weighted actors daily."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.actor_news_puller import (
                ActorNewsPuller,
                enumerate_sector_map_actors,
            )
            puller = ActorNewsPuller(_ge())
            actors = enumerate_sector_map_actors(priority_only=True)[:200]
            counts = puller.pull_batch(
                actors, sources=["google_news", "gdelt", "wikipedia"],
                budget_seconds=_ACTOR_NEWS_BATCH_BUDGET_SECONDS,
            )
            fetched = counts["source_rows_fetched"]
            log.info(
                "Actor news daily: {a}/{total} actors completed, {n} news fetched, {b} bios fetched; "
                "deferred={d}, failed={f}, stop={stop}",
                a=counts["actors_completed"], total=counts["actors_requested"],
                n=sum(count for source, count in fetched.items() if source != "wikipedia"),
                b=fetched.get("wikipedia", 0), d=len(counts["deferred_actor_ids"]),
                f=len(counts["failed_actor_ids"]), stop=counts["stop_reason"],
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("Actor news daily failed: {e}", e=str(exc))

    def _actor_news_weekly_tail() -> None:
        """INTEL-1: pull free-source news for the long-tail (~3.3K) actors weekly."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.actor_news_puller import (
                ActorNewsPuller,
                enumerate_sector_map_actors,
            )
            puller = ActorNewsPuller(_ge())
            # Skip top-200 (handled daily); sweep the rest.
            actors = enumerate_sector_map_actors(priority_only=False)[200:]
            counts = puller.pull_batch(
                actors, sources=["google_news", "wikipedia", "sec_edgar", "crossref"],
                budget_seconds=_ACTOR_NEWS_BATCH_BUDGET_SECONDS,
            )
            fetched = counts["source_rows_fetched"]
            log.info(
                "Actor news weekly tail: {a}/{total} actors completed, {n} news fetched, {b} bios fetched; "
                "deferred={d}, failed={f}, stop={stop}",
                a=counts["actors_completed"], total=counts["actors_requested"],
                n=sum(count for source, count in fetched.items() if source != "wikipedia"),
                b=fetched.get("wikipedia", 0), d=len(counts["deferred_actor_ids"]),
                f=len(counts["failed_actor_ids"]), stop=counts["stop_reason"],
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("Actor news weekly tail failed: {e}", e=str(exc))

    # ── Schedule registration ───────────────────────────────────────────

    _sched.every(15).minutes.do(_crucix_ingest)
    # Wave 3 owner decision (2026-09-28, GRID-WAVE3-HELD-WRITERS-TRIAGE-
    # 20260927.md §6): this job trades hypothesis_registry-derived
    # strategies (noise-generator lineage) on contaminated *_full resolved
    # features with no future-date bound. Held off by default — see
    # config.GRID_ENABLE_LEGACY_PAPER_TRADING_JOB for the full writer
    # trail. Not registered with `schedule` unless explicitly enabled, so
    # it is never dispatched, attempted, or timed (mirrors the Hermes
    # DAILY_INTEL_INITIAL_ALLOWLIST hold semantics in scripts/
    # hermes_operator.py). Re-enabling is a reviewed code/config change.
    if getattr(_s, "GRID_ENABLE_LEGACY_PAPER_TRADING_JOB", False):
        _sched.every(1).hours.do(_paper_trading_signals)
    _sched.every(1).hours.do(_hourly_briefing)
    _sched.every(4).hours.do(_capital_flow_refresh)
    # Note (2026-04-20): Moved from 02:00 → 02:45 to avoid overlap with
    # hermes_operator's 02:00–02:10 hypothesis discovery + backtest scan.
    # Both services run at the same hour; staggering prevents DB contention
    # and duplicate hypothesis writes. See scripts/hermes_operator.py
    # "Daily at 2:00 AM" block.
    # Wave 3 owner decision (2026-09-28, same triage doc §6): this job
    # built 77,261 hypotheses a night and was failing to insert them into
    # hypothesis_registry, plus spending nightly ORACLE GPU time on sector
    # research. Held off by default — see
    # config.GRID_ENABLE_BULK_HYPOTHESIS_JOB.
    if getattr(_s, "GRID_ENABLE_BULK_HYPOTHESIS_JOB", False):
        _sched.every().day.at("02:45").do(_nightly_research)
    _sched.every().day.at("03:15").do(_taxonomy_audit)
    _sched.every().day.at("06:00").do(_daily_context)
    _sched.every().day.at("07:00").do(_options_recommendations)
    _sched.every().day.at("10:00").do(_celestial_briefing)
    _sched.every().day.at("15:00").do(_dealer_flow_briefing)
    _sched.every().day.at("18:00").do(_daily_context)
    _sched.every().sunday.at("03:00").do(_weekly_astro_correlations)
    # Wave 3 owner decision (2026-09-28, same triage doc §6): this job
    # writes scanner_weights, a model/weight-registry class of write Hermes
    # already holds elsewhere. Held off by default — see
    # config.GRID_ENABLE_SCANNER_WEIGHTS_JOB.
    if getattr(_s, "GRID_ENABLE_SCANNER_WEIGHTS_JOB", False):
        _sched.every(7).days.do(_options_tracker)
    _sched.every().day.at("03:30").do(_actor_news_top200)
    _sched.every().sunday.at("04:00").do(_actor_news_weekly_tail)

    def _journal_verdicts_daily() -> None:
        """Close the decision-journal loop on a schedule (LEVER-PACKAGE §7 T0.2).

        ``DecisionJournal.record_outcome`` had no scheduled caller — verdicts
        only arrived when someone ran ``scripts/backfill_journal_verdicts.py``
        by hand, so the oracle's journal-feedback multiplier
        (``oracle/engine.py::_get_journal_feedback``) learned from whatever
        happened to be backfilled. Runs after the 06:30 realized-alpha job.
        """
        try:
            from scripts.backfill_journal_verdicts import run as _score_journal
            summary = _score_journal(dry_run=False)
            log.info(
                "journal verdicts daily: scored={s} skipped={k}",
                s=summary.get("scored", summary.get("updated", 0)),
                k=summary.get("skipped", 0),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("journal verdicts daily failed: {e}", e=str(exc))

    _sched.every().day.at("06:45").do(_journal_verdicts_daily)

    def _sentiment_outcomes_daily() -> None:
        """Close the sentiment-prediction loop on a schedule (2026-10-23).

        ``_hourly_briefing`` logs one ``sentiment_predictions`` row per UTC
        day (``intelligence/sentiment_scorer.py::log_prediction``), but
        ``score_past_predictions`` -- the step that fills ``realized_return``
        / ``outcome`` / ``scored_at`` -- had no live caller. The only one in
        the tree is ``scripts/grid_cron.sh sentiment``, and the crontab never
        installed it (docs/planning/LEVER-PACKAGE.md, T3). Measured on
        griddb 2026-10-23: 205 rows since 2026-04-02, every one ``PENDING``.

        Outcome-only. It does not compute or log a prediction -- the hourly
        briefing already did that -- and it passes ``update_weights=False``,
        so recording outcomes never inserts a ``sentiment_weights`` version.
        Learned-weight promotion for this closer is an operator decision:
        ``config.GRID_ENABLE_SENTIMENT_WEIGHT_PROMOTION`` (default off, same
        held-writer semantics as the Wave 3 flags). Runs 06:50 UTC: after
        the 22:02Z close pull the scorer reads, after the 06:45
        journal-verdicts closer, before the 07:00 options job.
        """
        try:
            from db import get_engine as _ge
            from intelligence.sentiment_scorer import score_past_predictions
            promote = bool(getattr(_s, "GRID_ENABLE_SENTIMENT_WEIGHT_PROMOTION", False))
            summary = score_past_predictions(_ge(), update_weights=promote)
            log.info(
                "sentiment outcomes daily: scored={s} correct={c} accuracy={a} "
                "weight_promotion={w}{m}",
                s=summary.get("scored", 0), c=summary.get("correct", 0),
                a=summary.get("accuracy"), w=summary.get("weight_promotion"),
                m=(" " + str(summary.get("message") or summary.get("error") or "")).rstrip(),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("sentiment outcomes daily failed: {e}", e=str(exc))

    _sched.every().day.at("06:50").do(_sentiment_outcomes_daily)

    def _trial_outcomes_daily() -> None:
        """Score what each trial readout actually did (2026-09-10).

        ``trial_signals`` shipped with ``fwd_return_30d`` and a comment
        saying a post-hoc job filled it. None existed — 135 rows, 0 scored.
        Without this GRID has no record of any readout it flagged, so
        ``intelligence/catalyst_ev.py`` can only offer a borrowed industry
        base rate for P(success). This is the job that replaces that
        borrowed number with GRID's own tape.

        Runs daily and only over windows that have fully elapsed, so a
        readout is scored once, ~30 days after it lands.
        """
        try:
            from db import get_engine as _ge
            from intelligence.trial_outcomes import score_trial_outcomes

            summary = score_trial_outcomes(_ge())
            log.info(
                "trial outcomes: {r}/{rc} readouts, {s}/{sc} signals scored, {u} unpriced",
                r=summary.get("readouts_scored"), rc=summary.get("readouts_considered"),
                s=summary.get("signals_scored"), sc=summary.get("signals_considered"),
                u=summary.get("unpriced"),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("trial outcomes scoring failed: {e}", e=str(exc))

    _sched.every().day.at("07:15").do(_trial_outcomes_daily)

    def _derived_features_daily() -> None:
        """Recompute the stored derived features (2026-11-11).

        ``scripts/compute_derived_features.py`` is the only writer of
        sp500_mom_*, sp500_adline*, sp500_pct_above_200ma, hy_spread_*,
        copper_gold_*, vix_3m_ratio, dxy_3m_chg, cpi_yoy, real_ffr and the
        systemic_* stress series, and it had no scheduled caller: it last
        ran by hand ~2026-03-24, and every PIT read since returned those
        March values as the latest (features/lab.py, the oracle pruning
        set, the LLM reasoners). It writes only new or changed rows, never
        over a target another source keeps fresh, and warns when an output
        stops advancing.
        """
        try:
            from scripts.compute_derived_features import run as _derive

            summary = _derive(dry_run=False) or {}
            stale = summary.get("stale") or []
            (log.warning if stale else log.info)(
                "derived features daily: features={f} inserted={i} skipped={k} stale={s}",
                f=summary.get("features", 0), i=summary.get("inserted", 0),
                k=summary.get("skipped", 0), s=",".join(stale) or "none",
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("derived features daily failed: {e}", e=str(exc))

    _sched.every().day.at("07:30").do(_derived_features_daily)

    def _long_horizon_sweep() -> None:
        """Weekly 90-day decision sweep (LEVER-PACKAGE §7 T2.2).

        The long-horizon stack (edge-scanner playbooks → ``should_i_trade``
        with the coverage-gated conviction stack) existed but nothing ran
        it, and the oracle only ever wrote ~35-day predictions. This sweep
        runs ``rank_universe`` at 90 days and persists the report to
        ``universe_ranking_history`` so multi-month verdicts accumulate a
        track record.

        Universe (2026-09-10): the edge scanner's playbook pool — 33
        mid/large caps — **plus** the Long Plays pool
        (``intelligence.long_plays.long_plays_universe``: trial gems,
        catalyst names and enriched sub-$2 B small caps). The two had
        drifted apart, so the names the Long Plays board exists to
        surface could never earn sweep coverage: the board's coverage
        gate asked the sweep about tickers the sweep had never scored.

        Ranking only (GRID #1423): the sweep has no point-in-time price,
        so it never attempts the ticket stage and never issues a ticket.
        """
        try:
            from db import get_engine as _ge
            from intelligence.long_plays import long_plays_universe
            from intelligence.market_edge_scanner import TARGET_UNIVERSE
            from intelligence.universe_ranker import TRIGGER_WEEKLY_SWEEP, persist_ranking, rank_universe

            engine = _ge()
            playbook_pool = {str(t).strip().upper() for t in TARGET_UNIVERSE if t}
            try:
                board_pool = {str(t).strip().upper() for t in long_plays_universe(engine) if t}
            except Exception as exc:  # noqa: BLE001
                log.warning("long-horizon sweep: long_plays_universe unavailable: {e}", e=str(exc))
                board_pool = set()
            universe = sorted(playbook_pool | board_pool)

            report = rank_universe(
                engine,
                universe,
                horizon_days=90,
                parallel=True,
                top_k=25,
            )
            row_id = persist_ranking(engine, report, trigger=TRIGGER_WEEKLY_SWEEP)
            log.info(
                "long-horizon sweep: {s}/{a} tickers ({p} playbook + {b} long-plays), "
                "regime={r}, verdicts={v}, top={t}, row={row}",
                s=report.tickers_succeeded, a=report.tickers_attempted,
                p=len(playbook_pool), b=len(board_pool - playbook_pool),
                r=report.regime_signature,
                # the per-ticker record ids stay in the stored row, not the log line
                v={k: n for k, n in report.verdict_counts.items() if k != "decision_record_ids"},
                t=[x.ticker for x in report.top_k[:5]],
                row=row_id,
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("long-horizon sweep failed: {e}", e=str(exc))

    _sched.every().sunday.at("05:00").do(_long_horizon_sweep)

    def _long_plays_weekly() -> None:
        """Weekly Long Plays board (multi-year 10x/100x candidates).

        Composes frontier themes, edge-scanner playbooks, trial catalysts,
        options asymmetry, the 90 d sweep verdicts and the engine's realized
        alpha into ``long_plays_board`` (``intelligence/long_plays.py``).
        Runs 30 min after the 05:00 sweep so the coverage gate sees this
        week's verdicts. Every number on the board is a labelled proxy.
        """
        try:
            from db import get_engine as _ge
            from intelligence.long_plays import build_long_plays_board, persist_board

            engine = _ge()
            board = build_long_plays_board(engine, top_k=25)
            row_id = persist_board(engine, board)
            log.info(
                "long plays weekly: universe={u}, candidates={c}, entry={e}, top5={t}, row={row}, stand_down={sd}",
                u=board.get("universe_size"),
                c=len(board.get("candidates") or []),
                e=board.get("entry_candidates"),
                t=[(c["ticker"], c["stance"]) for c in (board.get("candidates") or [])[:5]],
                row=row_id,
                sd=board.get("stand_down_reason"),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("long plays weekly failed: {e}", e=str(exc))

    _sched.every().sunday.at("05:30").do(_long_plays_weekly)

    def _curated_graph_analytics_weekly() -> None:
        """Louvain communities / PageRank on the curated (named market actor) subgraph.

        The full actor graph is 3.4M nodes dominated by the ICIJ / PEP /
        sanctions dumps, so its communities describe offshore service
        providers. This weekly pass writes ``actor_analytics_curated``, which
        the lever map reads for its actor-community section.
        """
        try:
            from scripts.graph_analytics import run_graph_analytics

            result = run_graph_analytics(scope="curated")
            log.info("curated graph analytics weekly: {r}", r=result)
        except Exception as exc:  # noqa: BLE001
            log.warning("curated graph analytics weekly failed: {e}", e=str(exc))

    _sched.every().sunday.at("04:30").do(_curated_graph_analytics_weekly)

    def _actor_universe_daily() -> None:
        """Full actor-universe graph analytics (~3.5M actors, ~11M edges).

        ``intelligence/actors/universe.py`` runs as a niced child process
        (its igraph work would hold this loop's GIL for minutes) and writes
        a new ``actor_graph_*`` version that /actor-network and
        /actor-universe/* read. ``GRID_ACTOR_UNIVERSE_JOB=0`` disables it.
        It skips only a run that finished within ``DAILY_MIN_AGE_HOURS``.
        """
        try:
            from intelligence.actors.universe import DAILY_MIN_AGE_HOURS, maybe_launch

            maybe_launch(max_age_hours=DAILY_MIN_AGE_HOURS, trigger="daily 03:40")
        except Exception as exc:  # noqa: BLE001
            log.warning("actor universe daily launch failed: {e}", e=str(exc))

    def _actor_universe_catch_up():  # returns schedule.CancelJob
        """Once after start: run now if the newest version is >26h old or missing."""
        try:
            from intelligence.actors.universe import CATCH_UP_MAX_AGE_HOURS, maybe_launch

            maybe_launch(max_age_hours=CATCH_UP_MAX_AGE_HOURS, trigger="startup catch-up")
        except Exception as exc:  # noqa: BLE001
            log.warning("actor universe catch-up failed: {e}", e=str(exc))
        return _sched.CancelJob

    _sched.every().day.at("03:40").do(_actor_universe_daily)
    _sched.every(3).minutes.do(_actor_universe_catch_up)

    # ── Trial gems → enriched small caps → board (daily chain, 2026-09-10) ──
    # Hermes' _SOURCE_REGISTRY carries interval_h for these but nothing runs
    # fn-based entries on that interval, and the 06:00 cron for the ingestor
    # silently failed for five months on a missing log directory. Schedule the
    # chain here so it does not depend on either: ingest CT.gov, score the
    # signal (sub-$2B gate enforced), enrich the small caps' fundamentals.
    def _trial_ingestor_daily() -> None:
        try:
            from db import get_engine as _ge
            from grid.ingestors.trial_ingestor import run as _ingest
            summary = _ingest(_ge())
            log.info("trial ingestor daily: {s}", s=summary)
        except Exception as exc:  # noqa: BLE001
            log.warning("trial ingestor daily failed: {e}", e=str(exc))

    def _trial_signal_daily() -> None:
        try:
            from db import get_engine as _ge
            from grid.signals.trial_signal import run_daily as _score
            summary = _score(_ge(), top_n=60)
            log.info("trial signal daily: {s}", s=summary)
        except Exception as exc:  # noqa: BLE001
            log.warning("trial signal daily failed: {e}", e=str(exc))

    def _small_cap_enrichment_daily() -> None:
        try:
            from db import get_engine as _ge
            from ingestion.altdata.small_cap_enrichment import pull_all as _enrich
            summary = _enrich(_ge())
            log.info("small-cap enrichment daily: {s}", s=summary)
        except Exception as exc:  # noqa: BLE001
            log.warning("small-cap enrichment daily failed: {e}", e=str(exc))

    # Order matters: the signal's cap gate reads company_profiles.market_cap,
    # which the enrichment writes — so enrich before scoring.
    _sched.every().day.at("05:40").do(_trial_ingestor_daily)
    _sched.every().day.at("05:52").do(_small_cap_enrichment_daily)
    _sched.every().day.at("06:05").do(_trial_signal_daily)

    def _actor_trust_cog_recompute() -> None:
        """INTEL-2: recompute trust-vs-cog classification for every lever puller."""
        try:
            from db import get_engine as _ge
            from intelligence.actor_trust_cog import score_all_actors
            counts = score_all_actors(_ge())
            log.info(
                "actor_trust_cog weekly: {t} trust, {c} cog, {m} mixed, {u} unknown ({n} total)",
                t=counts.get("trust", 0), c=counts.get("cog", 0),
                m=counts.get("mixed", 0), u=counts.get("unknown", 0),
                n=counts.get("total", 0),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("actor_trust_cog weekly failed: {e}", e=str(exc))

    _sched.every().sunday.at("05:00").do(_actor_trust_cog_recompute)

    def _calibration_snapshot_and_drift() -> None:
        """ALPHA-7: daily per-horizon calibration snapshot + drift detection.

        Runs once per day at 02:00 UTC (between the news cycle wrap and the
        morning briefing). Writes a row to oracle_calibration_history for
        every (model, horizon) pair that has enough scored predictions,
        then runs drift detection against the trailing 30-day baseline
        and logs any alerts. The alerts are also forwarded to alerts.email
        when running on the server so the operator sees a summary on drift
        events.
        """
        try:
            from db import get_engine as _ge
            from oracle.calibration import (
                detect_calibration_drift,
                snapshot_calibration_history,
            )
            engine_cal = _ge()
            counts = snapshot_calibration_history(engine_cal)
            alerts = detect_calibration_drift(
                engine_cal, window_days=30, sigma_threshold=2.0,
            )
            log.info(
                "calibration daily: {m} models, {b} buckets snapshot, "
                "{a} drift alert(s)",
                m=counts.get("models", 0), b=counts.get("buckets", 0),
                a=len(alerts),
            )
            if alerts:
                for a in alerts:
                    log.warning(
                        "DRIFT [{sev}] {m}/{h}d {metric}: cur={cur:.4f} "
                        "base={mean:.4f}±{std:.4f} z={z:.2f}σ",
                        sev=a.severity.upper(), m=a.model_name,
                        h=a.horizon_days, metric=a.metric,
                        cur=a.current, mean=a.baseline_mean,
                        std=a.baseline_std, z=a.z_score,
                    )
        except Exception as exc:  # noqa: BLE001
            log.warning("calibration daily failed: {e}", e=str(exc))

    _sched.every().day.at("02:15").do(_calibration_snapshot_and_drift)

    def _oracle_recalibration_exploratory_daily() -> None:
        """S10 (2026-11-06): exploratory recalibration + conformal intervals.

        Reads official forward oracle scores and #976's hindsight rescores
        (``oracle_prediction_rescores``, official = FALSE), refreshes
        expiry-clustered reliability curves per horizon / model family, and
        evaluates split and adaptive conformal intervals on a held-out time
        block. Writes ONLY to ``oracle_calibration_exploratory`` (append-only,
        official = FALSE by CHECK). It never touches ``oracle_predictions``,
        ``oracle_models`` (running metrics, weights, promotion state),
        ``oracle_calibration_history`` or E2 outputs, and nothing live reads
        its output. Runs 02:35 UTC, after the 02:15 live calibration
        snapshot; a second run on the same UTC date inserts nothing.
        """
        try:
            from db import get_engine as _ge
            from oracle.calibration import run_exploratory_recalibration
            summary = run_exploratory_recalibration(_ge())
            holdout = summary.get("holdout") or {}
            aci = holdout.get("aci") or {}
            log.info(
                "oracle recalibration (exploratory): {n} rows, status={s}, "
                "aci_coverage={c}, abstain={a}, inserted={i}",
                n=summary.get("n_rows", 0), s=summary.get("status"),
                c=(aci.get("coverage") or {}).get("mean"),
                a=(aci.get("abstention_rate") or {}).get("mean"),
                i=summary.get("inserted", 0),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("oracle recalibration (exploratory) failed: {e}", e=str(exc))

    _sched.every().day.at("02:35").do(_oracle_recalibration_exploratory_daily)

    def _api_precompute_tick() -> None:
        """W3-2 (2026-11-06): precompute the slowest API read endpoints.

        Starts at most one background worker (``intelligence/api_precompute.py``)
        that runs every due job -- regime analogs, globe, influence, signals
        snapshot, smart heatmap, cross-reference narrative, associations,
        architecture stats, 100x options scan -- and writes
        ``api_precomputed_results``, which those endpoints now only read.
        The worker thread keeps a minutes-long job off this loop.
        Kill switch: ``GRID_API_PRECOMPUTE_ENABLED=0``.
        """
        try:
            from intelligence.api_precompute import start_background_tick
            start_background_tick()
        except Exception as exc:  # noqa: BLE001
            log.warning("api precompute tick failed to start: {e}", e=str(exc))

    _sched.every(5).minutes.do(_api_precompute_tick)

    def _realized_alpha_daily() -> None:
        """GRID-4 §8.1 truth gate: rolling realized alpha vs SPY, net of
        5 bp/side, for every paper trade and scored oracle prediction.

        Runs 06:30 UTC — after the 02:15 calibration snapshot and the 06:00
        daily context, before US cash open — and upserts one row per
        (as_of, source, horizon) into realized_alpha_daily plus the
        per-trade decomposition into realized_alpha_trades.
        """
        try:
            from db import get_engine as _ge
            from alpha_research.realized_alpha import run_daily
            summary = run_daily(_ge())
            log.info(
                "realized alpha daily: {s} scored, {k} skipped, spy={spy}, "
                "headline={h}",
                s=summary.get("scored", 0), k=summary.get("skipped", 0),
                spy=summary.get("spy_feature"),
                h=summary.get("headline_annualized"),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("realized alpha daily failed: {e}", e=str(exc))

    _sched.every().day.at("06:30").do(_realized_alpha_daily)

    # ── SWEEP: new puller hooks (CAT-25/27/30/49/71/81) ────────────────

    def _fed_h8_weekly() -> None:
        """CAT-27: H.8 bank balance sheet weekly puller."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.h8_bank_balance import run_h8_puller
            result = run_h8_puller(_ge())
            log.info(
                "h8 bank balance: {f} fetched, {i} new ({s} series)",
                f=result.get("fetched", 0), i=result.get("inserted", 0),
                s=len(result.get("series", {})),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("h8 weekly failed: {e}", e=str(exc))

    def _mmf_composition_weekly() -> None:
        """CAT-30: Money market fund composition weekly puller."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.mmf_composition import run_mmf_puller
            result = run_mmf_puller(_ge())
            log.info(
                "mmf composition: {f} fetched, {i} new",
                f=result.get("fetched", 0), i=result.get("inserted", 0),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("mmf composition weekly failed: {e}", e=str(exc))

    def _treasury_auction_daily() -> None:
        """CAT-25: Treasury auction results EOD puller."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.treasury_auction import run_treasury_auction_puller
            result = run_treasury_auction_puller(_ge())
            log.info(
                "treasury auction: {a} auctions, {r} rows, {i} new",
                a=result.get("auctions", 0), r=result.get("rows", 0),
                i=result.get("inserted", 0),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("treasury auction daily failed: {e}", e=str(exc))

    def _freight_cass_ata_monthly() -> None:
        """CAT-81: Cass Freight + ATA Truck Tonnage monthly puller."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.freight_cass_ata import run_freight_puller
            result = run_freight_puller(_ge())
            log.info(
                "freight cass/ata: {f} fetched, {i} new",
                f=result.get("fetched", 0), i=result.get("inserted", 0),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("freight cass/ata monthly failed: {e}", e=str(exc))

    def _wage_tracker_monthly() -> None:
        """CAT-49: Atlanta Fed Wage Growth Tracker monthly puller."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.wage_tracker import run_wage_tracker_puller
            result = _run_logged_altdata_job(
                _ge(), "atlanta_fed_wage_tracker", "atlanta_fed_wage_tracker",
                run_wage_tracker_puller,
            )
            log.info(
                "wage tracker: {f} fetched, {i} new",
                f=result.get("fetched", 0), i=result.get("inserted", 0),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("wage tracker monthly failed: {e}", e=str(exc))

    def _cot_extremes_weekly() -> None:
        """CAT-35: CFTC COT extremes scan (consumes existing cftc_cot data)."""
        try:
            from db import get_engine as _ge
            from intelligence.cot_extremes import rank_contrarian_signals, scan_extremes_report
            report = scan_extremes_report(_ge())
            if not report["available"]:
                # Fail closed: code-keyed CFTC history missing (backfill
                # pending). Never fall back to the mixed-market legacy ids.
                log.warning(
                    "COT extremes weekly: unavailable -- {r} ({u} market/metric pairs skipped)",
                    r=report["reason"], u=len(report["unavailable"]),
                )
                return
            extremes = report["extremes"]
            ranked = rank_contrarian_signals(extremes)
            top = ranked[:10]
            log.info(
                "COT extremes weekly: {n} scanned, {e} extreme, {m} elevated",
                n=len(extremes),
                e=sum(1 for x in extremes if x.severity == "extreme"),
                m=sum(1 for x in extremes if x.severity == "elevated"),
            )
            for ext in top:
                log.info(
                    "  {c}/{m}: {s} {d} z={z:.2f}",
                    c=ext.contract, m=ext.metric, s=ext.severity,
                    d=ext.direction, z=ext.z_score,
                )
        except Exception as exc:  # noqa: BLE001
            log.warning("COT extremes weekly failed: {e}", e=str(exc))

    def _eight_k_clusters_daily() -> None:
        """CAT-61: 8-K cluster detection over the last 90 days of filings."""
        try:
            from db import get_engine as _ge
            from intelligence.eight_k_clustering import scan_for_clusters
            alerts = scan_for_clusters(_ge())
            log.info(
                "8-K clusters: {n} tickers flagged ({c} critical, {e} elevated, {w} warn)",
                n=len(alerts),
                c=sum(1 for a in alerts if a.severity_label == "critical"),
                e=sum(1 for a in alerts if a.severity_label == "elevated"),
                w=sum(1 for a in alerts if a.severity_label == "warn"),
            )
            for a in alerts[:10]:
                log.info(
                    "  {t}: {n} filings, severity={sev} ({lbl}), top={top}",
                    t=a.ticker, n=a.filing_count,
                    sev=round(a.composite_severity, 2),
                    lbl=a.severity_label, top=a.top_item,
                )
        except Exception as exc:  # noqa: BLE001
            log.warning("8-K clusters daily failed: {e}", e=str(exc))

    # Scheduling:
    #   H.8 weekly → Fridays 17:00 UTC (after Fed release)
    #   MMF weekly → Wednesdays 22:00 UTC
    #   Treasury auction → daily 23:00 UTC
    #   Freight monthly → 21st 12:00 UTC
    #   Wage tracker monthly → 15th 12:00 UTC
    #   COT extremes → Saturdays 01:00 UTC (after CFTC Friday release)
    #   8-K clusters → daily 02:30 UTC
    _sched.every().friday.at("17:00").do(_fed_h8_weekly)
    _sched.every().wednesday.at("22:00").do(_mmf_composition_weekly)
    _sched.every().day.at("23:00").do(_treasury_auction_daily)
    _sched.every().day.at("12:00").do(_freight_cass_ata_monthly)
    _sched.every().day.at("12:05").do(_wage_tracker_monthly)
    _sched.every().saturday.at("01:00").do(_cot_extremes_weekly)
    _sched.every().day.at("02:30").do(_eight_k_clusters_daily)

    def _refinery_cracks_weekly() -> None:
        """CAT-54: refinery utilization + 3-2-1 crack spreads weekly."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.refinery_cracks import run_refinery_cracks_puller
            result = run_refinery_cracks_puller(_ge())
            log.info(
                "refinery/cracks: {f} fetched, {i} new",
                f=result.get("fetched", 0), i=result.get("inserted", 0),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("refinery/cracks weekly failed: {e}", e=str(exc))

    def _credit_card_spending_weekly() -> None:
        """CAT-75: credit card outstanding + delinquency weekly."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.credit_card_spending import run_credit_card_puller
            result = run_credit_card_puller(_ge())
            log.info(
                "credit card spending: {f} fetched, {i} new",
                f=result.get("fetched", 0), i=result.get("inserted", 0),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("credit card weekly failed: {e}", e=str(exc))

    def _buyback_execution_quarterly() -> None:
        """CAT-67: corporate buyback execution rate vs authorization."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.buyback_execution import run_buyback_puller
            result = _run_logged_altdata_job(
                _ge(), "buyback_execution", "buyback_execution",
                run_buyback_puller,
            )
            log.info(
                "buyback execution: {f} fetched, {i} new",
                f=result.get("fetched", 0), i=result.get("inserted", 0),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("buyback quarterly failed: {e}", e=str(exc))

    # Cadence:
    #   Refinery cracks → Thu 16:00 UTC (EIA Wed 10:30 ET release)
    #   Credit card → Fri 18:00 UTC (FRED weekly update)
    #   Buyback execution → 21st 13:00 UTC (Z.1 Flow of Funds is quarterly)
    #   SEMI book-to-bill → 21st 11:00 UTC (monthly ~3-week lag)
    #   ECB TLTRO → Mon 09:00 UTC (ECB publishes weekly balance-sheet updates)
    def _pboc_omo_daily() -> None:
        """CAT-3: PBoC open-market-operation announcements (official pbc.gov.cn).

        2026-09-29: switched from ingestion.altdata.pboc_omo (akshare; the
        preferred functions do not exist and its fallbacks wrote mislabeled
        FR007/LPR data frozen in 2020) to pboc_omo_official, which writes
        under its own source_catalog row ``pboc_omo_announcements``.
        """
        try:
            from db import get_engine as _ge
            from ingestion.altdata.pboc_omo_official import (
                run_pboc_omo_announcements_puller,
            )
            result = run_pboc_omo_announcements_puller(_ge())
            log.info(
                "PBoC OMO announcements: status={s}, {a} parsed, {i} inserted, latest={d}",
                s=result.get("status"),
                a=result.get("announcements", 0),
                i=result.get("rows_inserted", 0),
                d=result.get("latest_op_date"),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("PBoC OMO announcements daily failed: {e}", e=str(exc))

    def _container_freight_weekly() -> None:
        """CAT-82: Drewry WCI + SCFI weekly container freight rates."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.container_freight import run_container_freight_puller
            result = run_container_freight_puller(_ge())
            log.info(
                "Container freight: {f} fetched, {i} new (source={s})",
                f=result.get("fetched", 0),
                i=result.get("inserted", 0),
                s=result.get("source", "none"),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("Container freight weekly failed: {e}", e=str(exc))

    _sched.every().thursday.at("16:00").do(_refinery_cracks_weekly)
    _sched.every().friday.at("18:00").do(_credit_card_spending_weekly)
    _sched.every().day.at("13:00").do(_buyback_execution_quarterly)
    # Retired 2026-11-04 (owner): semi_book_to_bill (SEMI ended the report;
    # FRED ids never existed), ecb_tltro (TLTRO-III matured Dec 2024;
    # ecb_ilm_ltro covers it), taiwan_exports (FRED ids and data.gov.tw
    # endpoint gone). Catalog rows set active=FALSE the same day.
    # Cadence:
    #   PBoC OMO → daily 01:30 UTC (PBoC publishes after Beijing market close)
    #   Taiwan exports → daily 10:30 UTC (MOEA monthly ~3-week lag; poll daily
    #     for idempotent dedup)
    #   Container freight → Fridays 17:00 UTC (Drewry Thu release, SCFI Fri
    #     release)
    _sched.every().day.at("01:30").do(_pboc_omo_daily)
    _sched.every().friday.at("17:00").do(_container_freight_weekly)

    def _lme_warehouse_daily() -> None:
        """CAT-51: LME daily warehouse stocks + cancelled-warrant ratio."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.lme_warehouse import run_lme_warehouse_puller
            result = run_lme_warehouse_puller(_ge())
            log.info(
                "LME warehouse: {f} fetched, {i} new (source={s})",
                f=result.get("fetched", 0),
                i=result.get("inserted", 0),
                s=result.get("source", "none"),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("LME warehouse daily failed: {e}", e=str(exc))

    def _iron_ore_ports_daily() -> None:
        """CAT-52: Chinese iron ore port stocks + throughput."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.iron_ore_ports import run_iron_ore_ports_puller
            result = run_iron_ore_ports_puller(_ge())
            log.info(
                "iron ore ports: {f} fetched, {i} new (source={s})",
                f=result.get("fetched", 0),
                i=result.get("inserted", 0),
                s=result.get("source", "none"),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("iron ore ports daily failed: {e}", e=str(exc))

    def _taiwan_strait_osint_daily() -> None:
        """CAT-91: daily PLA activity around Taiwan (MND report as republished
        by the ROC Air Force HQ at air.mnd.gov.tw).

        2026-09-29: the old www.mnd.gov.tw pages 404 and the new MND site's
        robots.txt disallows all non-Googlebot agents, so this job now runs
        rocaf_pla_activity (own source_catalog row ``rocaf_pla_activity``,
        series ``pla_activity:*``). Still registered only when
        GRID_ENABLE_TAIWAN_STRAIT_OSINT_JOB is set.
        """
        try:
            from db import get_engine as _ge
            from ingestion.altdata.rocaf_pla_activity import run_rocaf_pla_activity_puller
            result = run_rocaf_pla_activity_puller(_ge())
            log_fn = log.warning if result.get("status") == "FAILED" else log.info
            log_fn(
                "PLA activity (ROCAF/MND): status={st}, {n} reports, {i} rows, "
                "latest={d} sorties={a}",
                st=result.get("status"),
                n=result.get("reports", 0),
                i=result.get("rows_inserted", 0),
                d=result.get("latest_report_date"),
                a=result.get("latest_aircraft_sorties"),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("PLA activity daily failed: {e}", e=str(exc))

    # Cadence:
    #   LME warehouse → daily 09:00 UTC (LME publishes ~08:00 London)
    #   Iron ore ports → Fri 10:00 UTC (Mysteel weekly Thursday release)
    #   Taiwan Strait → daily 23:30 UTC (MND publishes Taiwan morning)
    # Held off by default (2026-09-29): both LME URLs return a Cloudflare
    # managed challenge (HTTP 403) to non-browser clients, so every run
    # fetched nothing. Registered only when GRID_ENABLE_LME_WAREHOUSE_JOB
    # is set -- see config.GRID_ENABLE_LME_WAREHOUSE_JOB.
    if getattr(_s, "GRID_ENABLE_LME_WAREHOUSE_JOB", False):
        _sched.every().day.at("09:00").do(_lme_warehouse_daily)
    _sched.every().friday.at("10:00").do(_iron_ore_ports_daily)
    # Held off by default (owner decision 2026-09-29): the MND source URLs
    # 404 and the job used to write placeholder rows as SUCCESS. Not
    # registered with `schedule` unless GRID_ENABLE_TAIWAN_STRAIT_OSINT_JOB
    # is set — see config.GRID_ENABLE_TAIWAN_STRAIT_OSINT_JOB.
    if getattr(_s, "GRID_ENABLE_TAIWAN_STRAIT_OSINT_JOB", False):
        _sched.every().day.at("23:30").do(_taiwan_strait_osint_daily)

    def _credit_index_proxies_daily() -> None:
        """CAT-7 / CAT-13 / CAT-42: FRED ICE BofA cash-bond OAS proxies
        for paywalled Markit / S&P credit indices."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.credit_index_proxies import run_credit_index_proxies_puller
            result = run_credit_index_proxies_puller(_ge())
            log.info(
                "credit proxies: {f} fetched, {i} new (groups={g})",
                f=result.get("fetched", 0),
                i=result.get("inserted", 0),
                g=result.get("groups", {}),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("credit index proxies daily failed: {e}", e=str(exc))

    def _ais_ground_truth_4h() -> None:
        """Novel: AIS ship-at-berth count across 15 global ports.
        Cross-check layer for CAT-51 / CAT-52 / CAT-82 reported stats."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.ais_ground_truth import run_ais_ground_truth_puller
            result = run_ais_ground_truth_puller(_ge())
            log.info(
                "AIS ground truth: {f} fetched, {i} new, scraped={s}, failed={fl}",
                f=result.get("fetched", 0),
                i=result.get("inserted", 0),
                s=len(result.get("ports_scraped", [])),
                fl=len(result.get("ports_failed", [])),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("AIS ground truth 4h failed: {e}", e=str(exc))

    def _social_port_activity_daily() -> None:
        """Novel: Reddit + YouTube + nitter + Bilibili port activity
        velocity across 15 global ports. Cross-check for CAT-51/52/82."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.social_port_activity import run_social_port_activity_puller
            result = run_social_port_activity_puller(_ge())
            log.info(
                "social port activity: {f} fetched, {i} new, "
                "source_mix={sm}",
                f=result.get("fetched", 0),
                i=result.get("inserted", 0),
                sm=result.get("source_mix", {}),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("social port activity daily failed: {e}", e=str(exc))

    # Cadence:
    #   Credit proxies → daily 14:00 UTC (FRED updates end-of-day NY)
    #   AIS ground truth → every 4 hours (matches VesselFinder cadence)
    #   Social port activity → daily 06:00 UTC (off-peak for all social APIs)
    _sched.every().day.at("14:00").do(_credit_index_proxies_daily)
    _sched.every(4).hours.do(_ais_ground_truth_4h)
    _sched.every().day.at("06:00").do(_social_port_activity_daily)

    def _shipping_fudge_detector_4h() -> None:
        """Capstone: cross-reference reported shipping stats (CAT-51/52/82)
        against AIS + social ground-truth, fire fudge alerts on divergence."""
        try:
            from db import get_engine as _ge
            from intelligence.shipping_fudge_detector import (
                run_shipping_fudge_detector,
            )
            report = run_shipping_fudge_detector(_ge())
            log.info(
                "shipping fudge detector: {n} checks, {r} red flags",
                n=len(report.checks), r=len(report.red_flags),
            )
            for flag in report.red_flags[:5]:
                log.warning("FUDGE [{a}] {i}", a=flag.assessment, i=flag.implication)
        except Exception as exc:  # noqa: BLE001
            log.warning("shipping fudge detector 4h failed: {e}", e=str(exc))

    # Runs on the same 4h cadence as AIS ground truth so the detector
    # always sees the freshest observed deltas.
    _sched.every(4).hours.do(_shipping_fudge_detector_4h)

    def _jodi_oil_monthly() -> None:
        """Novel: JODI global oil inventory monthly puller — covers
        Saudi/UAE/Russia/Iran/etc. producers that EIA/IEA don't detail."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.jodi_oil import run_jodi_oil_puller
            result = run_jodi_oil_puller(_ge())
            log.info(
                "JODI oil: {f} fetched, {i} new (source={s}, countries={c})",
                f=result.get("fetched", 0),
                i=result.get("inserted", 0),
                s=result.get("source", "none"),
                c=len(result.get("countries_seen", [])),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("JODI oil monthly failed: {e}", e=str(exc))

    def _sge_premium_daily() -> None:
        """Novel: Shanghai Gold Exchange premium vs London daily —
        cleanest public real-time China physical gold demand signal."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.sge_premium import run_sge_premium_puller
            result = run_sge_premium_puller(_ge())
            log.info(
                "SGE premium: {f} fetched, {i} new, latest=${p:.2f}/oz "
                "({sev}, source={s})",
                f=result.get("fetched", 0),
                i=result.get("inserted", 0),
                p=result.get("latest_premium_usd") or 0.0,
                sev=result.get("latest_severity", "unknown"),
                s=result.get("source", "none"),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("SGE premium daily failed: {e}", e=str(exc))

    def _reddit_options_pulse_daily() -> None:
        """Novel: Reddit /r/options daily discussion thread pulse —
        retail positioning leads meme/AI-momentum moves by 1-3 days."""
        try:
            from db import get_engine as _ge
            from ingestion.altdata.reddit_options_pulse import (
                run_reddit_options_pulse_puller,
            )
            result = run_reddit_options_pulse_puller(_ge())
            log.info(
                "Reddit options pulse: thread={t}, comments={c}, "
                "bull_bear={bb:.2f}, 0dte={z}",
                t=result.get("thread_date", "none"),
                c=result.get("comment_count", 0),
                bb=result.get("bull_bear_ratio") or 0.0,
                z=result.get("zero_dte_count", 0),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("Reddit options pulse daily failed: {e}", e=str(exc))

    # Cadence:
    #   JODI oil → 25th 12:00 UTC (JODI publishes ~3 weeks after month-end)
    #   SGE premium → daily 08:00 UTC (Shanghai close + London open overlap)
    #   Reddit options pulse → daily 22:00 UTC (after US close, capturing
    #     the full post-close retail narrative)
    _sched.every().day.at("12:00").do(_jodi_oil_monthly)
    _sched.every().day.at("08:00").do(_sge_premium_daily)
    _sched.every().day.at("22:00").do(_reddit_options_pulse_daily)

    # ── SWEEP: unscheduled intelligence modules ────────────────────────

    def _fci_compute_6h() -> None:
        """CAT-124: Financial Conditions Index composite refresh."""
        try:
            from db import get_engine as _ge
            from intelligence.financial_conditions_index import compute_fci
            r = compute_fci(_ge())
            log.info(
                "FCI: score={s:.3f} regime={reg} components={c}",
                s=r.score, reg=r.regime, c=len(r.components or []),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("FCI compute failed: {e}", e=str(exc))

    def _hmm_transition_matrix_daily() -> None:
        """CAT-121: refit the regime transition matrix from the last 2y
        of regime_labels history."""
        try:
            from db import get_engine as _ge
            from intelligence.hmm_regime_transitions import fit_from_db
            matrix = fit_from_db(_ge(), lookback_days=730)
            if matrix is None:
                log.info("HMM transition matrix: insufficient history")
            else:
                log.info(
                    "HMM transition matrix refit: {n} states, {s} samples",
                    n=len(matrix.states), s=matrix.transitions_observed,
                )
        except Exception as exc:  # noqa: BLE001
            log.warning("HMM transition matrix daily failed: {e}", e=str(exc))

    def _thesis_invalidation_hourly() -> None:
        """CAT-190: sweep every active thesis against its invalidation
        conditions. Fires the auto-size-down policy on triggers."""
        try:
            from db import get_engine as _ge
            from intelligence.thesis_invalidation_monitor import run_monitor
            result = run_monitor(_ge())
            log.info(
                "thesis invalidation: {t} predictions scanned, "
                "{i} triggered, {e} errors",
                t=result.predictions_scanned,
                i=result.triggered_count,
                e=len(result.errors),
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("thesis invalidation hourly failed: {e}", e=str(exc))

    def _credit_novelty_daily() -> None:
        """CAT-152 + CAT-162: per-ticker 10-K risk factor novelty and
        credit event PD for a rotating slice of the top-weighted tickers.

        Keeps each nightly run bounded (<= 30 tickers) so it can't
        starve the intelligence loop.
        """
        try:
            from db import get_engine as _ge
            from sqlalchemy import text as _t
            from intelligence.risk_factor_novelty import compute_novelty
            from intelligence.credit_event_probability import (
                compute_credit_event_probability,
            )

            eng = _ge()
            try:
                with eng.connect() as conn:
                    rows = conn.execute(
                        _t(
                            "SELECT ticker FROM actor_registry "
                            "WHERE ticker IS NOT NULL AND weight > 0 "
                            "ORDER BY weight DESC NULLS LAST LIMIT 30"
                        )
                    ).fetchall()
                tickers = [r[0] for r in rows if r and r[0]]
            except Exception as exc:  # noqa: BLE001
                log.debug("credit_novelty: ticker pull failed: {e}", e=str(exc))
                tickers = []

            novelty_hits = 0
            pd_computed = 0
            for t in tickers:
                try:
                    n = compute_novelty(eng, t)
                    if n is not None and n.is_novel:
                        novelty_hits += 1
                except Exception as exc:  # noqa: BLE001
                    log.debug("novelty {t} skipped: {e}", t=t, e=str(exc))
                try:
                    pd_res = compute_credit_event_probability(eng, t)
                    if pd_res is not None:
                        pd_computed += 1
                except Exception as exc:  # noqa: BLE001
                    log.debug("credit PD {t} skipped: {e}", t=t, e=str(exc))

            log.info(
                "credit/novelty daily: {n} tickers scanned, {h} novel filings, "
                "{p} PDs computed",
                n=len(tickers), h=novelty_hits, p=pd_computed,
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("credit/novelty daily failed: {e}", e=str(exc))

    # Cadence:
    #   FCI     → every 6 h (macro conditions don't change faster)
    #   HMM     → daily 04:00 UTC (after overnight regime labels update)
    #   Thesis  → hourly (active risk monitoring)
    #   Credit/novelty → daily 04:30 UTC
    _sched.every(6).hours.do(_fci_compute_6h)
    _sched.every().day.at("04:00").do(_hmm_transition_matrix_daily)
    _sched.every(1).hours.do(_thesis_invalidation_hourly)
    _sched.every().day.at("04:30").do(_credit_novelty_daily)

    log.info(
        "Intelligence loop started — hourly briefings, 4h capital flows, "
        "6h price fallback, nightly research, daily context, weekly astro "
        "correlations, dealer flow briefing, daily options recommendations, "
        "weekly options tracker"
    )

    # ── Run forever ─────────────────────────────────────────────────────
    # Delay first run_pending by 120s so the API can serve requests before
    # heavy LLM/HTTP jobs fire (hourly tasks trigger immediately otherwise).
    time.sleep(120)
    log.info("Intelligence loop active — first run_pending cycle starting")

    # Pool checkout/checkin is service-wide for this process: run_pending()
    # dispatches every scheduled intelligence task from this single loop, and
    # all of them share the one db.get_engine() singleton — there is no
    # second engine or worker process in this service to double-count or
    # miss.
    _tick = 0
    _POOL_LOG_EVERY_N_TICKS = 10  # ~5 min at the 30s tick below

    while True:
        _sched.run_pending()
        _tick += 1
        if _tick % _POOL_LOG_EVERY_N_TICKS == 0:
            try:
                from db import get_engine, get_pool_stats, reset_pool_peak
                pool_stats = get_pool_stats(get_engine())
                log.info(
                    "DB pool (intelligence loop) — checked_out={co}/{cap} now, "
                    "peak_since_last_log={pk} "
                    "(pool_size={ps}, max_overflow={mo}, checked_in={ci})",
                    co=pool_stats["checked_out"], cap=pool_stats["capacity"],
                    pk=pool_stats["peak_checked_out"],
                    ps=pool_stats["pool_size"], mo=pool_stats["max_overflow"],
                    ci=pool_stats["checked_in"],
                )
                reset_pool_peak(pool_stats["checked_out"])
            except Exception as exc:
                log.warning("Pool stats logging failed: {e}", e=str(exc))
        time.sleep(30)


if __name__ == "__main__":
    run_intelligence_loop()
