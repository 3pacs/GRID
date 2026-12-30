"""
GRID entity mapping module.

Maps raw series identifiers (e.g. FRED codes, yfinance ticker fields) to
canonical feature names in the ``feature_registry``.  Provides fuzzy matching
to suggest mappings for unmapped series.
"""

from __future__ import annotations

import difflib
import re
from datetime import date, datetime, timezone
from typing import Any

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine


SELECTED_SOURCE_NAMES = {
    "fx_rates": "yfinance",
    "ag_commodity_futures": "YFINANCE_COMMODITY_FUTURES",
    "finra_short_volume": "FINRA_SHORT_VOLUME",
    "sec_ftd": "SEC_FTD",
    "nyfed_gscpi": "NYFED_GSCPI",
    "baltic_exchange": "Baltic_Exchange",
    "quiverquant": "quiverquant",
}
SELECTED_ROW_CAP = 4096
SELECTED_QUERY_TIMEOUT_MS = 5000


def validate_selected_request(
    selections: list[dict] | None, *, as_of: datetime, start_date: date,
    vintage_policy: str = "LATEST_AS_OF",
) -> dict:
    """Validate a finite caller-declared selection without reading or registering.

    Names and IDs are expectations, not evidence that a registry row exists.
    The selected mapper verifies them against separately supplied registry rows.
    """
    if not isinstance(as_of, datetime) or as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("as_of must be an aware datetime")
    cutoff = as_of.astimezone(timezone.utc)
    if type(start_date) is not date or not 0 <= (cutoff.date() - start_date).days <= 251:
        raise ValueError("observation range must contain 1..252 UTC dates")
    if type(vintage_policy) is not str or vintage_policy not in ("FIRST_RELEASE", "LATEST_AS_OF"):
        raise ValueError("invalid vintage_policy")
    if selections is None:
        selections = []
    if type(selections) is not list or len(selections) > 7:
        raise ValueError("at most seven selections are allowed")
    allowed = {"source_key", "scope", "ticker_or_cusip", "series_id",
               "expected_source_name", "feature_name", "feature_id", "freshness_policy"}
    scopes = {"ticker", "cusip", "global", "currency", "contract", "index"}
    selected = {}
    feature_ids = set()
    for original in selections:
        if type(original) is not dict or set(original) - allowed:
            raise ValueError("invalid selection fields")
        row = dict(original)
        key = row.get("source_key")
        if type(key) is not str or key not in SELECTED_SOURCE_NAMES or key in selected:
            raise ValueError("source_key must be unique and closed")
        for field in ("scope", "ticker_or_cusip", "series_id", "expected_source_name", "feature_name"):
            value = row.get(field)
            if value is not None and (type(value) is not str or not value or
                                      value != value.strip() or len(value) > 128 or
                                      any(ord(c) < 32 for c in value)):
                raise ValueError("invalid selection string")
        if row.get("scope") is not None and row["scope"] not in scopes:
            raise ValueError("invalid selection scope")
        if row.get("expected_source_name") not in (None, SELECTED_SOURCE_NAMES[key]):
            raise ValueError("source name does not match source_key")
        fid = row.get("feature_id")
        if fid is not None and (type(fid) is not int or not 0 < fid <= 2**63 - 1):
            raise ValueError("feature_id must be a positive integer")
        if (fid is None) != (row.get("feature_name") is None):
            raise ValueError("feature name and ID must be supplied together")
        if fid is not None:
            if fid in feature_ids:
                raise ValueError("selected feature bindings must be distinct")
            feature_ids.add(fid)
        if all(row.get(f) is not None for f in
               ("series_id", "expected_source_name", "feature_name", "feature_id")):
            if row.get("scope") not in scopes:
                raise ValueError("bound selection needs an explicit scope")
            if row["scope"] != "global" and row.get("ticker_or_cusip") is None:
                raise ValueError("bound scope needs an explicit identity")
        sid = row.get("series_id")
        patterns = {
            "fx_rates": r"FX:[A-Z]{3}:close",
            "ag_commodity_futures": r"YF:[A-Z0-9^=._-]{1,32}:close",
            "finra_short_volume": r"finra:short_volume:[A-Z0-9.-]{1,32}",
            "sec_ftd": r"sec:ftd_balance:[A-Z0-9]{9}",
            "nyfed_gscpi": r"NYFED:gscpi",
            "baltic_exchange": r"baltic\.(?:bdi|capesize|panamax|supramax|handysize)",
        }
        if sid is not None and key in patterns and not re.fullmatch(patterns[key], sid):
            raise ValueError("series namespace does not match source_key")
        expected_scopes = {"fx_rates": "currency", "ag_commodity_futures": "contract",
                           "finra_short_volume": "ticker", "sec_ftd": "cusip",
                           "nyfed_gscpi": "global", "baltic_exchange": "index",
                           "quiverquant": "ticker"}
        if row.get("scope") is not None and row["scope"] != expected_scopes[key]:
            raise ValueError("scope does not match source family")
        if sid is not None and row.get("ticker_or_cusip") is not None:
            identities = {"fx_rates": sid.split(":")[1] if key == "fx_rates" else None,
                          "ag_commodity_futures": sid.split(":")[1] if key == "ag_commodity_futures" else None,
                          "finra_short_volume": sid.rsplit(":", 1)[-1],
                          "sec_ftd": sid.rsplit(":", 1)[-1],
                          "baltic_exchange": sid.rsplit(".", 1)[-1].upper()}
            if key in identities and identities[key] != row["ticker_or_cusip"]:
                raise ValueError("declared identity does not match selected series")
        policy = row.get("freshness_policy")
        if policy is not None:
            if (type(policy) is not dict or set(policy) != {"max_age_days"} or
                    type(policy["max_age_days"]) is not int or
                    not 0 <= policy["max_age_days"] <= 252):
                raise ValueError("invalid declared freshness policy")
            row["freshness_policy"] = dict(policy)
        selected[key] = row
    return {"selections": [selected.get(k, {"source_key": k}) for k in SELECTED_SOURCE_NAMES],
            "as_of": cutoff, "start_date": start_date, "vintage_policy": vintage_policy}


def series_family(series_id: str) -> str:
    """Prefix a raw series_id is grouped under in miss reports.

    The text before the first ``:`` or ``.`` (``YF:SPY:close`` -> ``YF``,
    ``hf_news.bloomberg`` -> ``hf_news``). A feature-shaped id with neither
    separator groups by its first underscore segment (``gdelt_opec_tone`` ->
    ``gdelt``) so producer output stays visible in the report; an id with no
    separator at all (FRED-style ``T10Y2Y``) is ``bare``. Grouping only;
    never used for resolution.
    """
    sid = series_id.strip()
    cut = min((i for i in (sid.find(":"), sid.find(".")) if i > 0), default=-1)
    if cut > 0:
        return sid[:cut]
    under = sid.find("_")
    return sid[:under] if under > 0 else "bare"


def is_feature_shaped(series_id: str) -> bool:
    """True for ids written with a feature name rather than a feed separator.

    Producers such as the scheduled GDELT theme queries write
    ``series_id = feature`` (``gdelt_opec_tone``); such an id without an
    entity_map entry is producer output the feature channel cannot carry,
    not evidence of an entity-grained raw feed with its own readers.
    """
    sid = series_id.strip()
    return ":" not in sid and "." not in sid


def canonical_feature_name(series_id: str) -> str:
    """Convert a raw series id into the canonical ``feature_registry.name``.

    Centralised here so every auto-registration code path normalizes the
    same way. A raw dotted id (``ephemeris.tithi_index``) and its
    underscore form (``ephemeris_tithi_index``) MUST resolve to the same
    feature_registry row — never two. Any code that mints a new
    feature_registry row from a raw series_id should call this first (or
    use ``EntityMap.ensure_canonical_feature``) rather than inserting the
    raw series_id as ``name`` directly.

    See the 2026-03-29 ephemeris duplication (F8 investigation,
    docs/... GRID-FUTURE-DATED-ROWS-20260927.md): feature_ids 27734-27739
    (canonical, underscore) and 27740-27745 (duplicate, raw dotted) were
    created 10 minutes apart because the writer did not normalize first.
    """
    return series_id.strip().replace(".", "_")


# Hardcoded seed mappings: raw series_id -> feature_registry.name
SEED_MAPPINGS: dict[str, str] = {
    "T10Y2Y": "yld_curve_2s10s",
    "T10Y3M": "yld_curve_3m10y",
    "DFF": "fed_funds_rate",
    "VIXCLS": "vix_spot",
    "USSLIND": "conf_board_lei",
    "CPIAUCSL": "cpi_index",       # Raw CPI index level (~327), NOT YoY change
    "YF:^GSPC:close": "sp500_full",   # TYPO-FIX: sp500_close not in registry, sp500_full exists
    "YF:^VIX:close": "vix_spot",      # TYPO-FIX: vix_spot_yf not in registry, vix_spot exists
    "YF:HG=F:close": "copper",        # TYPO-FIX: copper_futures_close not in registry, copper exists
    "YF:GC=F:close": "gold_full",     # TYPO-FIX: gold_futures_close not in registry, gold_full exists
    # HYG / LQD / TLT: ``*_full`` is fed by ``YF:<T>:adj_close`` only (the V2
    # comprehensions below). Their raw ``close`` used to map here as well,
    # which put two adjustment bases into one feature -- see
    # PRICE BASIS POLICY further down and docs/reference/PRICE_PANEL_BASIS.md.
    "YF:UUP:close": "uup_etf_close",      # UUP ETF price (~$27), NOT DXY
    "YF:DX-Y.NYB:close": "dxy_index",     # Actual US Dollar Index (~104)
    # Sector-map proxy ETFs and tickers
    # ``*_full`` = adj_close basis (PRICE BASIS POLICY below); ``*_close`` = raw close.
    "YF:TSM:adj_close": "tsm_full",   # tsm_close not in registry, tsm_full exists
    "YF:SMH:close": "smh_close",
    "YF:KRE:adj_close": "kre_full",   # kre_close not in registry, kre_full exists
    "YF:ICLN:close": "icln_close",
    "YF:LIT:close": "lit_close",
    "YF:XBI:adj_close": "xbi_full",   # xbi_close not in registry, xbi_full exists
    "YF:ITA:close": "ita",            # TYPO-FIX: ita_close not in registry, ita exists

    # ── Unmapped FRED macro series ──────────────────────────────────────────
    "PAYEMS": "nonfarm_payrolls",
    "UNRATE": "unemployment_rate",
    "HOUST": "housing_starts",
    "DSPIC96": "real_disp_income",
    "M2SL": "m2_money_supply",
    "WALCL": "fed_balance_sheet",
    "BAMLH0A0HYM2": "hy_oas_spread",
    "BAMLC0A0CM": "ig_oas_spread",
    "TEDRATE": "ted_spread",
    "T5YIE": "breakeven_5y",
    "T10YIE": "yc_breakeven_10y",
    "DGS1": "yc_1y",
    "DGS2": "yc_2y",
    "DGS5": "yc_5y",
    # Live 10Y feeds the registered treasury_10y (owner decision 2026-11-04);
    # yc_10y was never registered, so its live rows were dropped.
    "DGS10": "treasury_10y",
    "DGS30": "yc_30y",
    "DFII10": "yc_real_10y",
    "UMCSENT": "umich_sentiment",
    "ICSA": "initial_claims",
    "RETAILSMNSA": "retail_sales_nsa",
    "INDPRO": "industrial_production",
    "RSAFS": "retail_sales_sa",
    "BOPGTB": "trade_balance",
    "WTREGEN": "treasury_general_acct",
    "PERMIT": "building_permits",
    "CCSA": "continued_claims",
    "PCEPI": "pce_deflator",
    "PCEPILFE": "core_pce",
    "TCU": "capacity_utilization",
    "NAPM": "ism_pmi_mfg",
    "MANEMP": "manufacturing_employment",

    # ── Unmapped FRED FX series ─────────────────────────────────────────────
    "DEXUSEU": "eurusd_fred",
    "DEXJPUS": "usdjpy_fred",
    "DEXCAUS": "usdcad_fred",
    "DEXSZUS": "usdchf_fred",
    "DEXUSUK": "gbpusd_fred",

    # ── Unmapped YFinance FX pairs ──────────────────────────────────────────
    "YF:EURUSD=X:close": "eurusd",
    "YF:GBPUSD=X:close": "gbpusd",
    "YF:USDJPY=X:close": "usdjpy",
    "YF:AUDUSD=X:close": "audusd",
    "YF:USDCHF=X:close": "usdchf",
    "YF:USDCAD=X:close": "usdcad",
    "YF:NZDUSD=X:close": "nzdusd",

    # ── Yield curve series (stored with feature name as series_id) ──────────
    "yc_1y": "yc_1y",
    "yc_5y": "yc_5y",
    # yield_curve_full writes the 10Y as raw "yc_10y" (live); it resolves into
    # treasury_10y, which the dashboard/canvas/regime/thesis code reads.
    "yc_10y": "treasury_10y",
    "yc_30y": "yc_30y",
    "yc_real_10y": "yc_real_10y",
    "yc_breakeven_10y": "yc_breakeven_10y",
    "yc_term_premium": "yc_term_premium",
    "THREEFYTP10": "yc_term_premium",
    "yc_5s30s_spread": "yc_5s30s_spread",
    "yc_butterfly_2_5_10": "yc_butterfly_2_5_10",

    # ── Repo/money market series (stored with feature name as series_id) ────
    "sofr_rate": "sofr_rate",
    "reverse_repo_usage": "reverse_repo_usage",
    "sofr_spread_to_ffr": "sofr_spread_to_ffr",
    "rrp_as_pct_of_peak": "rrp_as_pct_of_peak",
    "treasury_bill_spread": "treasury_bill_spread",

    # ── Systemic/OFR series (stored with feature name as series_id) ─────────
    # NEEDS_REGISTRY: ofr_fsm_* features need to be added to feature_registry
    # "ofr_fsm_credit": "ofr_fsm_credit",       # DEAD: no matching feature in registry
    # "ofr_fsm_funding": "ofr_fsm_funding",      # DEAD: no matching feature in registry
    # "ofr_fsm_leverage": "ofr_fsm_leverage",    # DEAD: no matching feature in registry
    # "ofr_fsm_composite": "ofr_fsm_composite",  # DEAD: no matching feature in registry
    # ── Systemic derived features (computed from existing data) ────────────
    "systemic_stress_composite": "systemic_stress_composite",
    "systemic_credit_stress": "systemic_credit_stress",
    "systemic_funding_stress": "systemic_funding_stress",

    # ── Trade series (stored with feature name as series_id) ────────────────
    "eci_usa": "eci_usa",
    "eci_china": "eci_china",
    # "eci_global_dispersion": "eci_global_dispersion",  # DEAD: no matching feature in registry
    "trade_volume_yoy": "trade_volume_yoy",
    "us_china_trade_balance": "us_china_trade_balance",
    # "wiod_gvc_participation": "wiod_gvc_participation",  # DEAD: no matching feature in registry
    "korea_exports_total": "korea_exports_total",
    "korea_semi_exports": "korea_semi_exports",

    # ── Alternative series (stored with feature name as series_id) ──────────
    "viirs_us_lights": "viirs_us_lights",
    "viirs_china_lights": "viirs_china_lights",
    "viirs_em_lights": "viirs_em_lights",

    # ── Celestial/Lunar series (stored with feature name as series_id) ─────
    "lunar_phase": "lunar_phase",
    "lunar_illumination": "lunar_illumination",
    "days_to_new_moon": "days_to_new_moon",
    "days_to_full_moon": "days_to_full_moon",
    "lunar_eclipse_proximity": "lunar_eclipse_proximity",
    "solar_eclipse_proximity": "solar_eclipse_proximity",

    # ── Celestial/Planetary series ─────────────────────────────────────────
    "mercury_retrograde": "mercury_retrograde",
    "jupiter_saturn_angle": "jupiter_saturn_angle",
    "mars_volatility_index": "mars_volatility_index",
    "planetary_stress_index": "planetary_stress_index",
    "venus_cycle_phase": "venus_cycle_phase",

    # ── Celestial/Solar series ─────────────────────────────────────────────
    "sunspot_number": "sunspot_number",
    "solar_flux_10_7cm": "solar_flux_10_7cm",
    "geomagnetic_kp_index": "geomagnetic_kp_index",
    "geomagnetic_ap_index": "geomagnetic_ap_index",
    "solar_wind_speed": "solar_wind_speed",
    "solar_storm_probability": "solar_storm_probability",
    "solar_cycle_phase": "solar_cycle_phase",

    # ── Celestial/Vedic series ─────────────────────────────────────────────
    "nakshatra_index": "nakshatra_index",
    "nakshatra_quality": "nakshatra_quality",
    "tithi": "tithi",
    "rahu_ketu_axis": "rahu_ketu_axis",
    "dasha_cycle_phase": "dasha_cycle_phase",

    # ── Celestial/Chinese series ───────────────────────────────────────────
    "chinese_zodiac_year": "chinese_zodiac_year",
    "chinese_element": "chinese_element",
    "chinese_yin_yang": "chinese_yin_yang",
    "feng_shui_flying_star": "feng_shui_flying_star",
    "chinese_lunar_month": "chinese_lunar_month",
    "iching_hexagram_of_day": "iching_hexagram_of_day",

    # ── Patent velocity series (stored with feature name as series_id) ─────
    "patent_velocity_software": "patent_velocity_software",
    "patent_velocity_cleanenergy": "patent_velocity_cleanenergy",
    "patent_velocity_biotech": "patent_velocity_biotech",
    "patent_velocity_electrical": "patent_velocity_electrical",
    "patent_velocity_pharma": "patent_velocity_pharma",
    "patent_velocity_therapeutic": "patent_velocity_therapeutic",
    "patent_velocity_mechanical_energy": "patent_velocity_mechanical_energy",
    "patent_velocity_telecom": "patent_velocity_telecom",
    "patent_velocity_auto": "patent_velocity_auto",
    "innovation_composite": "innovation_composite",

    # ── OI (Opportunity Insights) series ───────────────────────────────────
    "oi_consumer_spend": "oi_consumer_spend",
    "oi_employment_overall": "oi_employment_overall",
    "oi_spend_low_income": "oi_spend_low_income",
    "oi_spend_high_income": "oi_spend_high_income",
    "oi_k_shape_ratio": "oi_k_shape_ratio",

    # ── AIS port arrivals (stored with feature name as series_id) ──────────
    "ais_port_arrivals_la": "ais_port_arrivals_la",
    "ais_port_arrivals_rotterdam": "ais_port_arrivals_rotterdam",
    "ais_port_arrivals_shanghai": "ais_port_arrivals_shanghai",
    "ais_port_arrivals_singapore": "ais_port_arrivals_singapore",
    "global_port_congestion": "global_port_congestion",

    # ── News sentiment series (stored with feature name as series_id) ──────
    "news_avg_confidence": "news_avg_confidence",
    "news_bearish_ratio": "news_bearish_ratio",
    "news_bullish_ratio": "news_bullish_ratio",
    "news_volume_daily": "news_volume_daily",

    # ── Volatility of volatility (stored with feature name as series_id) ──
    "vvix": "vvix",

    # ── GDELT series (stored with feature name as series_id) ───────────────
    "gdelt_recession_tone": "gdelt_recession_tone",
    "gdelt_fed_tone": "gdelt_fed_tone",
    "gdelt_trade_conflict_volume": "gdelt_trade_conflict_volume",
    "gdelt_tone_usa": "gdelt_tone_usa",
    "gdelt_event_count": "gdelt_event_count",

    # ── GDELT actor tones + country tensions (GDELTPuller.pull_recent,
    # scheduled in ingestion/scheduler.py; physics/momentum.py reads these
    # as a composite for the stepdad.finance news card) ────────────────────
    "gdelt_actor_powell_tone": "gdelt_actor_powell_tone",
    "gdelt_actor_lagarde_tone": "gdelt_actor_lagarde_tone",
    "gdelt_actor_xi_tone": "gdelt_actor_xi_tone",
    "gdelt_actor_putin_tone": "gdelt_actor_putin_tone",
    "gdelt_actor_mbs_tone": "gdelt_actor_mbs_tone",
    "gdelt_actor_yellen_tone": "gdelt_actor_yellen_tone",
    "gdelt_actor_ueda_tone": "gdelt_actor_ueda_tone",
    "gdelt_tension_us_china": "gdelt_tension_us_china",
    "gdelt_tension_us_russia": "gdelt_tension_us_russia",
    "gdelt_tension_us_iran": "gdelt_tension_us_iran",
    "gdelt_tension_china_taiwan": "gdelt_tension_china_taiwan",
    "gdelt_tension_russia_ukraine": "gdelt_tension_russia_ukraine",
    "gdelt_tension_israel_iran": "gdelt_tension_israel_iran",
    "gdelt_tension_india_china": "gdelt_tension_india_china",

    # ── Supply chain series (stored with feature name as series_id) ────────
    "supply_chain.ism_deliveries": "supply_chain.ism_deliveries",
    "supply_chain.ism_backlog": "supply_chain.ism_backlog",
    "supply_chain.ism_inventories": "supply_chain.ism_inventories",
    "supply_chain.ism_prices": "supply_chain.ism_prices",
    "container_index": "container_index",

    # ── Baltic shipping series ─────────────────────────────────────────────
    "baltic.bdi": "baltic.bdi",
    "baltic.capesize": "baltic.capesize",
    "baltic.panamax": "baltic.panamax",
    "baltic.supramax": "baltic.supramax",

    # ── CFTC COT positioning series (pattern: cftc.{MARKET_CODE}.{metric}) ─
    # Keyed by cftc_contract_market_code, e.g. cftc.13874A.net_speculative
    # (E-mini S&P 500). Registry: ingestion/altdata/cftc_markets.py.
    # Legacy name-matched ids (cftc.SP500.*, cftc.GOLD.* ...) mixed several
    # markets per id; they are frozen history, not mapped to features.

    # ── Comtrade series (puller writes labels directly as series_id) ───────
    "us_exports_total": "us_exports_total",
    "us_exports_total_yoy": "trade_volume_yoy",
    "us_china_bilateral": "us_china_trade_balance",
    "us_china_bilateral_yoy": "us_china_bilateral_yoy",
    "global_semi_trade": "global_semi_trade",
    "global_iron_trade": "global_iron_trade",
    "global_crude_trade": "global_crude_trade",
    "global_wheat_trade": "global_wheat_trade",

    # ── VIIRS divergence (stored with feature name as series_id) ───────────
    "china_viirs_macro_divergence": "china_viirs_macro_divergence",

    # ── USDA NASS (stored with feature name as series_id) ──────────────────
    "corn_yield_forecast": "corn_yield_forecast",
    "wheat_planted_acres": "wheat_planted_acres",
    "soybean_yield_forecast": "soybean_yield_forecast",
    "crop_progress_corn": "crop_progress_corn",
    "cattle_inventory": "cattle_inventory",

    # ── Eurostat series (stored with feature name as series_id) ───────────
    "eurozone_hicp_yoy": "eurozone_hicp_yoy",
    "eurozone_unemployment": "eurozone_unemployment",
    "eu_industrial_output": "eu_industrial_output",

    # ── Fed speeches / FOMC computed series ───────────────────────────────
    "fomc_hawkish_score": "fomc_hawkish_score",
    "fomc_days_since_meeting": "fomc_days_since_meeting",
    "fomc_days_to_meeting": "fomc_days_to_meeting",
    "fed_speech_frequency": "fed_speech_frequency",
    "fed_tone_7d_avg": "fed_tone_7d_avg",

    # ── Google Trends series (stored with feature name as series_id) ──────
    "gt_recession_interest": "gt_recession_interest",
    "gt_unemployment_interest": "gt_unemployment_interest",
    "gt_inflation_interest": "gt_inflation_interest",
    "gt_stock_market_crash": "gt_stock_market_crash",
    "gt_housing_bubble": "gt_housing_bubble",
    "gt_fed_rate_cut": "gt_fed_rate_cut",
    "gt_economic_composite": "gt_economic_composite",

    # ── AAII sentiment (prefix: aaii.) ────────────────────────────────────
    "aaii.bullish_pct": "aaii_bullish_pct",
    "aaii.bearish_pct": "aaii_bearish_pct",
    "aaii.neutral_pct": "aaii_neutral_pct",
    "aaii.bull_bear_spread": "aaii_bull_bear_spread",

    # ── CNN Fear & Greed (prefix: feargreed.) ─────────────────────────────
    "feargreed.cnn_value": "feargreed_cnn_value",
    "feargreed.cnn_previous_close": "feargreed_cnn_previous_close",
    # TYPO-FIX 2026-09-11: feargreed_crypto_value has no feature_registry row
    # (verified on griddb), so this mapping resolved to None and every one of
    # the ~30 rows/30d this puller writes was dropped. crypto_fear_greed
    # (registry id 199) is the registered feature for exactly this series.
    "feargreed.crypto_value": "crypto_fear_greed",

    # ── Philadelphia Fed ADS Index ────────────────────────────────────────
    "ads.business_conditions_index": "ads_business_conditions",

    # ── San Francisco Fed news tone (2026-12-29) ──────────────────────────
    # NEEDS_REGISTRY: no feature_registry row yet, so nothing is resolved.
    # Read it from raw_series through store/observations.py.
    "sffed.news_sentiment": "sffed_news_sentiment",

    # ── Hyperliquid perpetuals (2026-12-29) ───────────────────────────────
    # NEEDS_REGISTRY: no feature_registry row yet, so nothing is resolved.
    # Read them from raw_series through store/observations.py. The other
    # tracked coins (HL_COINS in the puller) are stored but not mapped.
    "hyperliquid.BTC.funding_1d": "btc_perp_funding_1d",
    "hyperliquid.ETH.funding_1d": "eth_perp_funding_1d",
    "hyperliquid.SOL.funding_1d": "sol_perp_funding_1d",
    "hyperliquid.BTC.open_interest_usd": "btc_perp_open_interest_usd",
    "hyperliquid.ETH.open_interest_usd": "eth_perp_open_interest_usd",
    "hyperliquid.SOL.open_interest_usd": "sol_perp_open_interest_usd",

    # ── NY Fed series (prefix: nyfed.) ────────────────────────────────────
    "nyfed.nowcast_gdp_q1": "nyfed_nowcast_gdp_q1",
    "nyfed.nowcast_gdp_q2": "nyfed_nowcast_gdp_q2",
    "nyfed.soma_total_par_bn": "nyfed_soma_total",
    "nyfed.soma_treasury_par_bn": "nyfed_soma_treasury",
    "nyfed.soma_mbs_par_bn": "nyfed_soma_mbs",
    "nyfed.tsy_ops_total_bn": "nyfed_tsy_ops_total",

    # ── FINRA ATS (prefix: finra.) ────────────────────────────────────────
    "finra.ats_total_volume": "finra_ats_total_volume",
    "finra.ats_dark_pct": "finra_ats_dark_pct",
    "finra.short_interest_total": "finra_short_interest_total",

    # ── FINRA Reg SHO daily short-volume aggregates (finra_short_volume_agg.py)
    # Per-symbol finra:short_volume:<SYM> series stay unmapped by design.
    "finra:short_volume_agg:market_ratio": "finra_short_volume_ratio_market",
    "finra:short_volume_agg:spy_ratio": "finra_short_volume_ratio_spy",
    "finra:short_volume_agg:qqq_ratio": "finra_short_volume_ratio_qqq",
    "finra:short_volume_agg:iwm_ratio": "finra_short_volume_ratio_iwm",
    # DIX (ingestion/altdata/finra_dix.py; migration finra_dix_feature_20261113)
    "finra:dix_sp500": "finra_dix_sp500",

    # ── WorldNews series (wn_*) ──────────────────────────────────────────
    "wn_geopolitical_article_count": "wn_geopolitical_article_count",
    "wn_geopolitical_sentiment_avg": "wn_geopolitical_sentiment_avg",
    "wn_geopolitical_global_spread": "wn_geopolitical_global_spread",
    "wn_monetary_article_count": "wn_monetary_article_count",
    "wn_monetary_sentiment_avg": "wn_monetary_sentiment_avg",
    "wn_monetary_global_spread": "wn_monetary_global_spread",
    "wn_fiscal_article_count": "wn_fiscal_article_count",
    "wn_fiscal_sentiment_avg": "wn_fiscal_sentiment_avg",
    "wn_fiscal_global_spread": "wn_fiscal_global_spread",
    "wn_trade_article_count": "wn_trade_article_count",
    "wn_trade_sentiment_avg": "wn_trade_sentiment_avg",
    "wn_trade_global_spread": "wn_trade_global_spread",
    "wn_energy_article_count": "wn_energy_article_count",
    "wn_energy_sentiment_avg": "wn_energy_sentiment_avg",
    "wn_energy_global_spread": "wn_energy_global_spread",
    "wn_labor_article_count": "wn_labor_article_count",
    "wn_labor_sentiment_avg": "wn_labor_sentiment_avg",
    "wn_labor_global_spread": "wn_labor_global_spread",
    "wn_financial_article_count": "wn_financial_article_count",
    "wn_financial_sentiment_avg": "wn_financial_sentiment_avg",
    "wn_financial_global_spread": "wn_financial_global_spread",
    "wn_technology_article_count": "wn_technology_article_count",
    "wn_technology_sentiment_avg": "wn_technology_sentiment_avg",
    "wn_technology_global_spread": "wn_technology_global_spread",
    "wn_climate_article_count": "wn_climate_article_count",
    "wn_climate_sentiment_avg": "wn_climate_sentiment_avg",
    "wn_climate_global_spread": "wn_climate_global_spread",
    "wn_health_article_count": "wn_health_article_count",
    "wn_health_sentiment_avg": "wn_health_sentiment_avg",
    "wn_health_global_spread": "wn_health_global_spread",
    "wn_total_volume": "wn_total_volume",
    "wn_fear_index": "wn_fear_index",
    "wn_breadth": "wn_breadth",
}

# V2 mappings for international, trade, physical, and alternative data
NEW_MAPPINGS_V2: dict[str, str] = {
    # BLS (raw BLS series IDs from bls.py)
    # Same series as FRED PAYEMS / UNRATE (2026-09: 159044 / 4.2 from both),
    # so they resolve into the existing features as a second source with
    # conflict checking (owner decision 2026-11-04), not as duplicate
    # bls_* features.
    "CES0000000001": "nonfarm_payrolls",
    "LNS14000000": "unemployment_rate",
    "CUUR0000SA0": "bls_cpi_u_all",
    "PRS85006092": "bls_nonfarm_productivity",
    "JTS00000000JOL": "bls_jolts_openings",
    # The id above is not a BLS series ("Series does not exist"), so JOLTS was
    # never stored. ingestion/bls.py now pulls the real one (2026-11-04):
    # total nonfarm job openings, SA level -- 2026 M09 = 7523. The old key is
    # kept; it is harmless.
    "JTS000000000000000JOL": "bls_jolts_openings",
    # FRED republishes the same JOLTS level (thousands, SA).
    "JTSJOL": "bls_jolts_openings",

    # ECB
    "ECB:BSI.M.U2.Y.V.M30.X.1.U2.2300.Z01.A": "ecb_m3_yoy",
    "ECB:FM.M.DE.EUR.FR.BB.GVT.YLD.10Y": "euro_bund_10y",

    # OECD CLI
    "OECD:CLI:USA": "oecd_cli_us",
    "OECD:CLI:G-7": "oecd_cli_g7",
    "OECD:CLI:CHN": "oecd_cli_china",

    # BIS
    "BIS:total_credit:USA": "bis_credit_gdp_gap_us",
    "BIS:total_credit:CHN": "bis_credit_gdp_gap_cn",

    # AKShare China
    "AK:macro_china_money_supply:M2": "china_m2_yoy",
    "AK:macro_china_new_financial_credit:TSF": "china_tss_yoy",
    "AK:macro_china_industrial_production_yoy": "china_indpro_yoy",
    "AK:macro_china_pmi_yearly:NBS": "china_pmi_mfg",

    # BCB Brazil
    "BCB:11": "brazil_selic_rate",
    "BCB:13522": "brazil_ipca_yoy",
    "BCB:20539": "brazil_credit_growth",

    # KOSIS Korea
    "KOSIS:exports:total": "korea_exports_total",
    "KOSIS:exports:semi": "korea_semi_exports",

    # MAS Singapore
    "MAS:sora": "singapore_sora",

    # Opportunity Insights
    "OI:spend_all": "oi_consumer_spend",
    "OI:spend_all_q1": "oi_spend_low_income",
    "OI:spend_all_q4": "oi_spend_high_income",
    "OI:emp_combined": "oi_employment_overall",

    # OFR — NEEDS_REGISTRY: ofr_fsm_* features need to be added to feature_registry
    # "OFR:fsm_credit": "ofr_fsm_credit",       # DEAD: no matching feature in registry
    # "OFR:fsm_funding": "ofr_fsm_funding",      # DEAD: no matching feature in registry
    # "OFR:fsm_composite": "ofr_fsm_composite",  # DEAD: no matching feature in registry

    # USDA NASS
    "NASS:CORN:YIELD": "corn_yield_forecast",
    "NASS:WHEAT:PLANTED": "wheat_planted_acres",

    # ECI
    "ATLAS:ECI:USA": "eci_usa",
    "ATLAS:ECI:CHN": "eci_china",

    # Comtrade
    "COMTRADE:842:0:TOTAL": "trade_volume_yoy",
    "COMTRADE:842:156:TOTAL": "us_china_trade_balance",

    # VIIRS
    "VIIRS:us": "viirs_us_lights",
    "VIIRS:china": "viirs_china_lights",

    # Patents
    "USPTO:G06": "patent_velocity_software",
    "USPTO:Y02": "patent_velocity_cleanenergy",

    # Options signals (from ingestion/options.py)
    "OPT:SPY:pcr": "spy_pcr",
    "OPT:SPY:max_pain": "spy_max_pain",
    "OPT:SPY:iv_skew": "spy_iv_skew",
    "OPT:SPY:total_oi": "spy_total_oi",
    "OPT:SPY:opt_vol": "spy_opt_vol",
    "OPT:SPY:iv_atm": "spy_iv_atm",
    "OPT:SPY:iv_25d_put": "spy_iv_25d_put",
    "OPT:SPY:iv_25d_call": "spy_iv_25d_call",
    "OPT:SPY:term_slope": "spy_term_slope",
    "OPT:SPY:oi_conc": "spy_oi_conc",
    "OPT:QQQ:pcr": "qqq_pcr",
    "OPT:QQQ:iv_skew": "qqq_iv_skew",
    "OPT:QQQ:iv_atm": "qqq_iv_atm",
    "OPT:IWM:pcr": "iwm_pcr",
    "OPT:IWM:iv_skew": "iwm_iv_skew",
    "OPT:IWM:iv_atm": "iwm_iv_atm",

    # EIA energy data
    "EIA:eia_brent_spot": "eia_brent_spot",
    "EIA:eia_crude_price": "eia_crude_price",
    "EIA:eia_cushing_crude_stocks": "eia_cushing_crude_stocks",
    "EIA:eia_crude_refinery_input": "eia_crude_refinery_input",
    "EIA:eia_distillate_production": "eia_distillate_production",
    "EIA:eia_distillate_stocks": "eia_distillate_stocks",
    "EIA:eia_gasoline_production": "eia_gasoline_production",
    "EIA:eia_jet_fuel_stocks": "eia_jet_fuel_stocks",
    "EIA:eia_natgas_futures_1m": "eia_natgas_futures_1m",
    "EIA:eia_natgas_futures_4m": "eia_natgas_futures_4m",
    "EIA:eia_natgas_henry_hub": "eia_natgas_henry_hub",
    "EIA:eia_electricity_coal": "eia_electricity_coal",
    "EIA:eia_electricity_demand": "eia_electricity_demand",
    "EIA:eia_electricity_natgas": "eia_electricity_natgas",
    "EIA:eia_electricity_nuclear": "eia_electricity_nuclear",
    "EIA:eia_electricity_solar": "eia_electricity_solar",
    "EIA:eia_electricity_total": "eia_electricity_total",
    "EIA:eia_electricity_wind": "eia_electricity_wind",

    # Weather degree days (Open-Meteo)
    "METEO:weather_nyc_hdd": "weather_nyc_hdd",
    "METEO:weather_nyc_cdd": "weather_nyc_cdd",
    "METEO:weather_chicago_hdd": "weather_chicago_hdd",
    "METEO:weather_chicago_cdd": "weather_chicago_cdd",
    "METEO:weather_houston_hdd": "weather_houston_hdd",
    "METEO:weather_houston_cdd": "weather_houston_cdd",
    "METEO:weather_london_hdd": "weather_london_hdd",
    "METEO:weather_london_cdd": "weather_london_cdd",
    "METEO:weather_tokyo_hdd": "weather_tokyo_hdd",
    "METEO:weather_tokyo_cdd": "weather_tokyo_cdd",

    # OFR Financial Stress Monitor — NEEDS_REGISTRY
    # "OFR:ofr_fsm_composite": "ofr_fsm_composite",  # DEAD: no matching feature in registry
    # "OFR:ofr_fsm_credit": "ofr_fsm_credit",        # DEAD: no matching feature in registry
    # "OFR:ofr_fsm_funding": "ofr_fsm_funding",       # DEAD: no matching feature in registry

    # GDELT
    "GDELT:gdelt_avg_tone": "gdelt_avg_tone",

    # Stablecoins (CoinGecko)
    "CG:usdt_supply": "usdt_supply",
    "CG:usdc_supply": "usdc_supply",

    # Analyst ratings
    "ANALYST:ci_analyst_buy": "ci_analyst_buy",
    "ANALYST:ci_analyst_sell": "ci_analyst_sell",
    "ANALYST:ci_analyst_hold": "ci_analyst_hold",
    "ANALYST:cmcsa_analyst_buy": "cmcsa_analyst_buy",
    "ANALYST:cmcsa_analyst_sell": "cmcsa_analyst_sell",
    "ANALYST:cmcsa_analyst_hold": "cmcsa_analyst_hold",
    "ANALYST:dvn_analyst_buy": "dvn_analyst_buy",
    "ANALYST:dvn_analyst_sell": "dvn_analyst_sell",
    "ANALYST:dvn_analyst_hold": "dvn_analyst_hold",
    "ANALYST:eog_analyst_buy": "eog_analyst_buy",
    "ANALYST:eog_analyst_sell": "eog_analyst_sell",
    "ANALYST:eog_analyst_hold": "eog_analyst_hold",
    "ANALYST:gd_analyst_buy": "gd_analyst_buy",
    "ANALYST:gd_analyst_sell": "gd_analyst_sell",
    "ANALYST:gd_analyst_hold": "gd_analyst_hold",
    "ANALYST:intc_analyst_buy": "intc_analyst_buy",
    "ANALYST:intc_analyst_sell": "intc_analyst_sell",
    "ANALYST:intc_analyst_hold": "intc_analyst_hold",
    "ANALYST:pypl_analyst_buy": "pypl_analyst_buy",
    "ANALYST:pypl_analyst_sell": "pypl_analyst_sell",
    "ANALYST:pypl_analyst_hold": "pypl_analyst_hold",
    "ANALYST:rtx_analyst_buy": "rtx_analyst_buy",
    "ANALYST:rtx_analyst_sell": "rtx_analyst_sell",
    "ANALYST:rtx_analyst_hold": "rtx_analyst_hold",
    # NEEDS_REGISTRY: analyst ratings for ETFs, crypto, and thematic tickers
    # These mappings are correct but feature_registry entries don't exist yet.
    # "ANALYST:spy_analyst_buy": "spy_analyst_buy",       # DEAD: no matching feature in registry
    # "ANALYST:spy_analyst_sell": "spy_analyst_sell",      # DEAD: no matching feature in registry
    # "ANALYST:spy_analyst_hold": "spy_analyst_hold",      # DEAD: no matching feature in registry
    # "ANALYST:qqq_analyst_buy": "qqq_analyst_buy",        # DEAD: no matching feature in registry
    # "ANALYST:qqq_analyst_sell": "qqq_analyst_sell",      # DEAD: no matching feature in registry
    # "ANALYST:qqq_analyst_hold": "qqq_analyst_hold",      # DEAD: no matching feature in registry
    # "ANALYST:iwm_analyst_buy": "iwm_analyst_buy",        # DEAD: no matching feature in registry
    # "ANALYST:iwm_analyst_sell": "iwm_analyst_sell",      # DEAD: no matching feature in registry
    # "ANALYST:iwm_analyst_hold": "iwm_analyst_hold",      # DEAD: no matching feature in registry
    # "ANALYST:xle_analyst_buy": "xle_analyst_buy",        # DEAD: no matching feature in registry
    # "ANALYST:xle_analyst_sell": "xle_analyst_sell",      # DEAD: no matching feature in registry
    # "ANALYST:xle_analyst_hold": "xle_analyst_hold",      # DEAD: no matching feature in registry
    # "ANALYST:xlf_analyst_buy": "xlf_analyst_buy",        # DEAD: no matching feature in registry
    # "ANALYST:xlf_analyst_sell": "xlf_analyst_sell",      # DEAD: no matching feature in registry
    # "ANALYST:xlf_analyst_hold": "xlf_analyst_hold",      # DEAD: no matching feature in registry
    # "ANALYST:ita_analyst_buy": "ita_analyst_buy",        # DEAD: no matching feature in registry
    # "ANALYST:ita_analyst_sell": "ita_analyst_sell",      # DEAD: no matching feature in registry
    # "ANALYST:ita_analyst_hold": "ita_analyst_hold",      # DEAD: no matching feature in registry
    # "ANALYST:tlt_analyst_buy": "tlt_analyst_buy",        # DEAD: no matching feature in registry
    # "ANALYST:tlt_analyst_sell": "tlt_analyst_sell",      # DEAD: no matching feature in registry
    # "ANALYST:tlt_analyst_hold": "tlt_analyst_hold",      # DEAD: no matching feature in registry
    # "ANALYST:gld_analyst_buy": "gld_analyst_buy",        # DEAD: no matching feature in registry
    # "ANALYST:gld_analyst_sell": "gld_analyst_sell",      # DEAD: no matching feature in registry
    # "ANALYST:gld_analyst_hold": "gld_analyst_hold",      # DEAD: no matching feature in registry
    # "ANALYST:ura_analyst_buy": "ura_analyst_buy",        # DEAD: no matching feature in registry
    # "ANALYST:ura_analyst_sell": "ura_analyst_sell",      # DEAD: no matching feature in registry
    # "ANALYST:ura_analyst_hold": "ura_analyst_hold",      # DEAD: no matching feature in registry
    # "ANALYST:btc_analyst_buy": "btc_analyst_buy",        # DEAD: no matching feature in registry
    # "ANALYST:btc_analyst_sell": "btc_analyst_sell",      # DEAD: no matching feature in registry
    # "ANALYST:btc_analyst_hold": "btc_analyst_hold",      # DEAD: no matching feature in registry
    # "ANALYST:eth_analyst_buy": "eth_analyst_buy",        # DEAD: no matching feature in registry
    # "ANALYST:eth_analyst_sell": "eth_analyst_sell",      # DEAD: no matching feature in registry
    # "ANALYST:eth_analyst_hold": "eth_analyst_hold",      # DEAD: no matching feature in registry
    # "ANALYST:sol_analyst_buy": "sol_analyst_buy",        # DEAD: no matching feature in registry
    # "ANALYST:sol_analyst_sell": "sol_analyst_sell",      # DEAD: no matching feature in registry
    # "ANALYST:sol_analyst_hold": "sol_analyst_hold",      # DEAD: no matching feature in registry

    # ── Fed liquidity equation (fed_liquidity.py) ────────────────────────
    # Owner decision 2026-11-04: the live series feed the registered names
    # that stopped updating on 2026-04-02, instead of new duplicate names.
    "RRPONTSYD": "reverse_repo_usage",
    "WSHOSHO": "fed_treasury_holdings",
    "SWPT": "central_bank_liq_swaps",
    # H8B1023NCBCMG is monthly C&I-loan growth, not bank reserves (FRED
    # metadata); TOTRESNS is total reserves. Owner decision 2026-11-04.
    "H8B1023NCBCMG": "ci_loans_growth",
    "TOTRESNS": "bank_reserves_at_fed",
    "COMPUTED:fed_net_liquidity": "fed_net_liquidity",
    "COMPUTED:fed_net_liquidity_change_1w": "fed_net_liquidity_change_1w",
    "COMPUTED:fed_net_liquidity_change_1m": "fed_net_liquidity_change_1m",
    # All-history peak; repo_market's window-peak copy was dropped.
    "COMPUTED:reverse_repo_pct_of_peak": "rrp_as_pct_of_peak",
    "COMPUTED:tga_drawdown": "tga_drawdown",

    # ── ETF flow proxies (institutional_flows.py) ──────────────────────
    "ETF_FLOW:SPY:5d": "etf_flow_spy_5d",
    "ETF_FLOW:SPY:20d": "etf_flow_spy_20d",
    "ETF_FLOW:SPY:accel": "etf_flow_spy_accel",
    "ETF_FLOW:QQQ:5d": "etf_flow_qqq_5d",
    "ETF_FLOW:QQQ:20d": "etf_flow_qqq_20d",
    "ETF_FLOW:QQQ:accel": "etf_flow_qqq_accel",
    "ETF_FLOW:IWM:5d": "etf_flow_iwm_5d",
    "ETF_FLOW:IWM:20d": "etf_flow_iwm_20d",
    "ETF_FLOW:IWM:accel": "etf_flow_iwm_accel",
    "ETF_FLOW:TLT:5d": "etf_flow_tlt_5d",
    "ETF_FLOW:TLT:20d": "etf_flow_tlt_20d",
    "ETF_FLOW:TLT:accel": "etf_flow_tlt_accel",
    "ETF_FLOW:HYG:5d": "etf_flow_hyg_5d",
    "ETF_FLOW:HYG:20d": "etf_flow_hyg_20d",
    "ETF_FLOW:HYG:accel": "etf_flow_hyg_accel",
    "ETF_FLOW:GLD:5d": "etf_flow_gld_5d",
    "ETF_FLOW:GLD:20d": "etf_flow_gld_20d",
    "ETF_FLOW:GLD:accel": "etf_flow_gld_accel",
    "ETF_FLOW:EEM:5d": "etf_flow_eem_5d",
    "ETF_FLOW:EEM:20d": "etf_flow_eem_20d",
    "ETF_FLOW:EEM:accel": "etf_flow_eem_accel",
    "ETF_FLOW:XLK:5d": "etf_flow_xlk_5d",

    # Ephemeris engine (AstroGrid canonical history)
    "ephemeris.mercury.longitude": "ephemeris_mercury_longitude",
    "ephemeris.venus.longitude": "ephemeris_venus_longitude",
    "ephemeris.mars.longitude": "ephemeris_mars_longitude",
    "ephemeris.jupiter.longitude": "ephemeris_jupiter_longitude",
    "ephemeris.saturn.longitude": "ephemeris_saturn_longitude",
    "ephemeris.mercury_retrograde": "ephemeris_mercury_retrograde",
    "ephemeris.venus_retrograde": "ephemeris_venus_retrograde",
    "ephemeris.mars_retrograde": "ephemeris_mars_retrograde",
    "ephemeris.jupiter_retrograde": "ephemeris_jupiter_retrograde",
    "ephemeris.saturn_retrograde": "ephemeris_saturn_retrograde",
    "ephemeris.aspect_count": "ephemeris_aspect_count",
    "ephemeris.hard_aspect_count": "ephemeris_hard_aspect_count",
    "ephemeris.soft_aspect_count": "ephemeris_soft_aspect_count",
    "ephemeris.lunar_phase": "ephemeris_lunar_phase",
    "ephemeris.lunar_illumination": "ephemeris_lunar_illumination",
    "ephemeris.lunar_age_days": "ephemeris_lunar_age_days",
    "ephemeris.tithi_index": "ephemeris_tithi_index",
    "ephemeris.phase_bucket": "ephemeris_phase_bucket",
    "ephemeris.nakshatra_index": "ephemeris_nakshatra_index",
    "ephemeris.nakshatra_pada": "ephemeris_nakshatra_pada",
    "ETF_FLOW:XLK:20d": "etf_flow_xlk_20d",
    "ETF_FLOW:XLK:accel": "etf_flow_xlk_accel",
    "ETF_FLOW:XLF:5d": "etf_flow_xlf_5d",
    "ETF_FLOW:XLF:20d": "etf_flow_xlf_20d",
    "ETF_FLOW:XLF:accel": "etf_flow_xlf_accel",
    "ETF_FLOW:XLE:5d": "etf_flow_xle_5d",
    "ETF_FLOW:XLE:20d": "etf_flow_xle_20d",
    "ETF_FLOW:XLE:accel": "etf_flow_xle_accel",
    "ETF_FLOW:XLV:5d": "etf_flow_xlv_5d",
    "ETF_FLOW:XLV:20d": "etf_flow_xlv_20d",
    "ETF_FLOW:XLV:accel": "etf_flow_xlv_accel",

    # Computed/derived features
    "COMPUTED:copper_gold_ratio": "copper_gold_ratio",
    "COMPUTED:copper_gold_slope": "copper_gold_slope",
    "COMPUTED:vix_1m_chg": "vix_1m_chg",
    "COMPUTED:vix_3m_ratio": "vix_3m_ratio",
    "COMPUTED:sp500_mom_3m": "sp500_mom_3m",
    "COMPUTED:sp500_mom_12_1": "sp500_mom_12_1",
    "COMPUTED:dxy_3m_chg": "dxy_3m_chg",
    "COMPUTED:hy_spread_3m_chg": "hy_spread_3m_chg",
    "COMPUTED:fed_funds_3m_chg": "fed_funds_3m_chg",
    "COMPUTED:spy_macd": "spy_macd",
    "COMPUTED:conf_board_lei_slope": "conf_board_lei_slope",

    # Crypto volumes (yfinance)
    "YF:ETH-USD:volume": "eth_total_volume",
    "YF:SOL-USD:volume": "sol_total_volume",
    "YF:BTC-USD:volume": "btc_total_volume",

    # ── Crypto spot prices (2026-09-11) ───────────────────────────────────
    # The *volume* series above were mapped; the prices never were, so
    # YF:BTC-USD:close and YF:ETH-USD:close have been landing in raw_series
    # daily (31 rows each in the 30 d to 2026-09-11, newest 2026-09-11) and
    # going nowhere. Their features already exist: btc_usd_full id=2787,
    # eth_usd_full id=2788, sol_usd_full id=2789 (verified on griddb), so
    # these are mappings only, no feature_registry insert needed.
    # Crypto has no splits or dividends, so ``close`` is the basis and
    # ``adj_close`` (numerically identical at Yahoo) is deliberately NOT
    # mapped: one price field per feature (PRICE BASIS POLICY below).
    "YF:BTC-USD:close": "btc_usd_full",
    "YF:ETH-USD:close": "eth_usd_full",
    # SOL is pre-positioned, not a live win: sol_usd_full is registered but
    # YF:SOL-USD:close had 0 rows in the 30 d to 2026-09-11 — the puller is
    # not currently producing it. Mapping it now is inert and becomes correct
    # the moment it does, rather than being a second thing to remember.
    "YF:SOL-USD:close": "sol_usd_full",
    "YF:TAO-USD:close": "tao_chain_market_cap",
    "YF:TAO-USD:volume": "tao_chain_total_volume",
    "YF:BRK-B:adj_close": "brk-b_full",   # adj_close basis (PRICE BASIS POLICY)

    # CBOE indices (bulk CSV)
    "CBOE:VIX": "vix_spot",
    "CBOE:VIX3M": "vix3m_spot",
    "CBOE:VIX9D": "vix9d_spot",
    # COR3M replaces Cboe's discontinued ICJ (correlation_index, last obs
    # 2021-11-19); registered by migrations/versions/ghost_features_20261104.py.
    "CBOE:COR3M": "implied_correlation_3m",
    "CBOE:SKEW": "skew_index",
    # ingestion/altdata/cboe_indices.py writes SKEW with the feature name as
    # series_id (like vvix). Only the one-off bulk pull wrote CBOE:SKEW, so
    # without this the daily rows never resolved and skew_index stopped at
    # 2026-03-25 (D0 gap G11, #1129).
    "skew_index": "skew_index",

    # Binance crypto (bulk ZIP)
    "BINANCE:BTCUSDT:close": "btc_full",       # TYPO-FIX: btc_close not in registry, btc_full exists
    "BINANCE:BTCUSDT:volume": "btc_total_volume",
    "BINANCE:ETHUSDT:close": "eth_full",       # TYPO-FIX: eth_close not in registry, eth_full exists
    "BINANCE:ETHUSDT:volume": "eth_total_volume",
    "BINANCE:SOLUSDT:close": "sol_full",       # TYPO-FIX: sol_close not in registry, sol_full exists
    "BINANCE:SOLUSDT:volume": "sol_total_volume",
    "BINANCE:TAOUSDT:close": "tao_chain_market_cap",
    "BINANCE:TAOUSDT:volume": "tao_chain_total_volume",
    # Aliases for what ingestion/altdata/binance_puller.py actually writes
    # (``binance.{SYMBOL}.{field}``, binance_puller.py:96). The colon-form keys
    # above never matched a live row, so BTC/ETH/SOL klines sat in raw_series
    # unresolved (LEVER-PACKAGE.md §5.2, data-plane audit Q1). Added 2026-09-10.
    "binance.BTCUSDT.close": "btc_full",
    "binance.BTCUSDT.volume": "btc_total_volume",
    "binance.ETHUSDT.close": "eth_full",
    "binance.ETHUSDT.volume": "eth_total_volume",
    "binance.SOLUSDT.close": "sol_full",
    "binance.SOLUSDT.volume": "sol_total_volume",

    # CoinGecko bulk
    "CG:bitcoin:close": "btc_full",            # TYPO-FIX: btc_close not in registry, btc_full exists
    "CG:bitcoin:volume": "btc_total_volume",
    "CG:ethereum:close": "eth_full",           # TYPO-FIX: eth_close not in registry, eth_full exists
    "CG:ethereum:volume": "eth_total_volume",
    "CG:solana:close": "sol_full",             # TYPO-FIX: sol_close not in registry, sol_full exists
    "CG:solana:volume": "sol_total_volume",
    "CG:bittensor:close": "tao_chain_market_cap",
    "CG:bittensor:volume": "tao_chain_total_volume",

    # CoinGecko live USD spot quotes (ingestion/coingecko.py writes
    # CG:<coingecko id>:usd to raw_series; E1-V6). These are the *_usd_full
    # features the puller used to write into resolved_series directly, now
    # reached through the resolver. The value is the FIRST spot quote GRID
    # stored for that UTC quote day -- not a daily close, whatever the legacy
    # feature_registry description says. BTC, ETH and SOL are deliberately
    # NOT mapped: btc_usd_full / eth_usd_full / sol_usd_full are fed by the
    # yfinance daily close (YF:BTC-USD:close, YF:ETH-USD:close,
    # YF:SOL-USD:close above), and a spot quote from a second series would race
    # it for the same (feature, obs_date, vintage_date) key (the resolver
    # inserts ON CONFLICT DO NOTHING, so first writer wins).
    # tests/test_e1_registry_writer_fixes.py keeps every CG target single-fed.
    # CG:bitcoin:usd stays in raw_series (thesis_scorer reads it directly).
    **{f"CG:{cg_id}:usd": f"{ticker}_usd_full" for ticker, cg_id in (
        ("bnb", "binancecoin"), ("xrp", "ripple"),
        ("tao", "bittensor"), ("doge", "dogecoin"), ("ada", "cardano"),
        ("avax", "avalanche-2"), ("link", "chainlink"), ("dot", "polkadot"),
        ("matic", "matic-network"), ("uni", "uniswap"), ("aave", "aave"),
        ("mkr", "maker"), ("snx", "havven"), ("crv", "curve-dao-token"),
        ("shib", "shiba-inu"), ("ltc", "litecoin"), ("atom", "cosmos"),
        ("near", "near"),
    )},

    # DeFi (DeFiLlama + DexScreener)
    "DEFILLAMA:solana_dex_volume": "dex_sol_volume_24h",
    "DEFILLAMA:solana_tvl": "dex_sol_liquidity",
    # Alias for what ingestion/altdata/defi_llama_puller.py actually writes
    # (``defillama.chain_tvl.{chain}``, defi_llama_puller.py:363). Added 2026-09-10.
    "defillama.chain_tvl.solana": "dex_sol_liquidity",
    "DEXSCR:sol_txn_count": "dex_sol_txn_count_24h",
    "DEXSCR:sol_buy_sell_ratio": "dex_sol_buy_sell_ratio",
    "DEXSCR:sol_momentum_24h": "dex_sol_momentum_24h",
    "DEXSCR:sol_boosted_tokens": "dex_sol_boosted_tokens",

    # Polymarket
    "POLYMARKET:btc": "polymarket_btc",

    # ── Self-mappings for international pullers (write feature name directly) ─
    # ECB (puller writes feature name as series_id)
    "ecb_m3_yoy": "ecb_m3_yoy",
    "ecb_bank_lending_yoy": "ecb_bank_lending_yoy",
    "euro_bund_10y": "euro_bund_10y",
    "euro_btp_bund_spread": "euro_btp_bund_spread",
    "eurusd_ecb_daily": "eurusd_ecb_daily",

    # OECD CLI (puller writes feature name as series_id)
    "oecd_cli_us": "oecd_cli_us",
    "oecd_cli_g7": "oecd_cli_g7",
    "oecd_cli_china": "oecd_cli_china",

    # BIS (puller writes feature name as series_id)
    "bis_credit_gdp_gap_us": "bis_credit_gdp_gap_us",
    "bis_credit_gdp_gap_cn": "bis_credit_gdp_gap_cn",
    "bis_credit_gdp_gap_de": "bis_credit_gdp_gap_de",
    "bis_global_cbflow_usd": "bis_global_cbflow_usd",
    "bis_property_prices_g20": "bis_property_prices_g20",

    # AKShare China (puller writes feature name as series_id)
    "china_m2_yoy": "china_m2_yoy",
    "china_tss_yoy": "china_tss_yoy",
    "china_indpro_yoy": "china_indpro_yoy",
    "china_pmi_mfg": "china_pmi_mfg",
    "china_credit_impulse": "china_credit_impulse",

    # BCB Brazil (puller writes feature name as series_id)
    "brazil_selic_rate": "brazil_selic_rate",
    # BCB code 1 / 3545 under their correct names (owner decision 2026-11-04).
    "brazil_usd_brl_fx": "brazil_usd_brl",
    "brazil_fx_reserves": "brazil_fx_reserves",
    "brazil_ipca_yoy": "brazil_ipca_yoy",
    "brazil_credit_growth": "brazil_credit_growth",

    # RBI India (puller writes feature name as series_id)
    "india_repo_rate": "india_repo_rate",
    "india_iip_yoy": "india_iip_yoy",
    "india_fx_reserves": "india_fx_reserves",

    # ABS Australia (puller writes feature name as series_id)
    "australia_rba_rate": "australia_rba_rate",
    "australia_cpi_qoq": "australia_cpi_qoq",
    "australia_unemployment": "australia_unemployment",
    "australia_iron_exports": "australia_iron_exports",
    "australia_gdp_qoq": "australia_gdp_qoq",

    # KOSIS Korea (puller writes feature name as series_id)
    # NOTE: korea_exports_total -> korea_exports_yoy is in SEED_MAPPINGS
    "korea_auto_exports": "korea_auto_exports",
    "korea_iip_yoy": "korea_iip_yoy",
    "korea_cpi_yoy": "korea_cpi_yoy",

    # MAS Singapore (puller writes feature name as series_id)
    "singapore_sora": "singapore_sora",

    # ECI Atlas (puller writes feature name as series_id)
    "eci_usa": "eci_usa",
    "eci_china": "eci_china",
    # "eci_global_dispersion": "eci_global_dispersion",  # DEAD: no matching feature in registry

    # WIOD (puller writes feature name as series_id)
    # "wiod_gvc_participation": "wiod_gvc_participation",  # DEAD: no matching feature in registry

    # OFR (puller writes feature name as series_id — duplicate for resolution)
    # NEEDS_REGISTRY: ofr_fsm_* features need to be added to feature_registry
    # "ofr_fsm_credit": "ofr_fsm_credit",       # DEAD: no matching feature in registry
    # "ofr_fsm_funding": "ofr_fsm_funding",      # DEAD: no matching feature in registry
    # "ofr_fsm_leverage": "ofr_fsm_leverage",    # DEAD: no matching feature in registry
    # "ofr_fsm_composite": "ofr_fsm_composite",  # DEAD: no matching feature in registry
    "ofr_fsi": "ofr_financial_stress",
    "ofr_repo_volume": "ofr_repo_volume",
    "ofr_repo_rate_1d": "ofr_repo_rate_1d",

    # Yield curve puller (stores as treasury_Xy, sofr, reverse_repo)
    "sofr": "sofr_rate",
    "reverse_repo": "reverse_repo_usage",
    "treasury_10y": "treasury_10y",
    "treasury_2y": "yc_2y",
    "treasury_30y": "yc_30y",

    # AstroGrid scorecard universe — canonical close prices. qqq_full is fed
    # by YF:QQQ:adj_close (V2 comprehension), never by the raw close.
    "YF:CL=F:close": "cl_close",

    # ── CBOE vol self-mappings (puller writes feature name as series_id) ──
    "put_call_ratio": "put_call_ratio",
    # Same daily options page (migration cboe_equity_pcr_20261123).
    "equity_put_call_ratio": "equity_put_call_ratio",
    "correlation_index": "correlation_index",

    # ── Pump.fun mappings (puller writes PUMP:{signal} as series_id) ──────
    "PUMP:pump_new_tokens_count": "pump_fun_daily_deploys",
    "PUMP:pump_graduated_count": "pump_fun_daily_grads",
    "PUMP:pump_grad_rate": "pump_fun_grad_rate",
    "PUMP:pump_koth_mcap": "pump_fun_koth_mcap",
    "PUMP:pump_latest_avg_mcap": "pump_fun_latest_avg_mcap",
    "PUMP:pump_live_token_count": "pump_fun_live_token_count",
    "PUMP:pump_koth_reply_count": "pump_fun_koth_reply_count",
    "PUMP:pump_graduated_avg_mcap": "pump_fun_graduated_avg_mcap",

    # ── GDELT avg_tone self-mapping (parse_gdelt.py writes directly) ──────
    "gdelt_avg_tone": "gdelt_avg_tone",

    # ── FRED proxy mappings (fill_missing_features.py writes FRED:{name}) ─
    "FRED:bis_credit_gap_us": "bis_credit_gap_us",
    "FRED:repo_volume": "repo_volume",
    "FRED:hy_spread_proxy": "hy_spread_proxy",
    "FRED:real_ffr": "real_ffr",
    "FRED:dxy_index": "dxy_index",
    "FRED:dxy_3m_chg": "dxy_3m_chg",
    "FRED:vix_1m_chg": "vix_1m_chg",
    "FRED:vix_3m_ratio": "vix_3m_ratio",
    "FRED:conf_board_lei_slope": "conf_board_lei_slope",
    "FRED:hy_spread_3m_chg": "hy_spread_3m_chg",
    "FRED:fed_funds_3m_chg": "fed_funds_3m_chg",

    # ── Self-mappings for features where puller writes feature name ────────
    "bis_credit_gap_us": "bis_credit_gap_us",
    "repo_volume": "repo_volume",

    # ── WEB scraper mappings (web_scraper.py writes WEB:{name}) ───────────
    "WEB:bis_credit_gap_us": "bis_credit_gap_us",
    "WEB:repo_volume": "repo_volume",
    "WEB:ism_pmi_new_orders": "ism_pmi_new_orders",

    # ── Tiingo/yfinance ticker → _full features ────────────────────
    #
    # PRICE BASIS POLICY (2026-11-08, docs/reference/PRICE_PANEL_BASIS.md):
    # exactly ONE price field feeds a ``{ticker}_full`` feature.
    #
    #   * ``YF:<T>:adj_close`` (Tiingo ``adjClose`` and Yahoo ``Adj Close``:
    #     split- AND dividend-adjusted as of the pull) is the basis of every
    #     equity/ETF ``_full`` feature.
    #   * ``YF:<T>:close`` never maps onto a ``_full`` feature except for the
    #     instruments in RAW_CLOSE_FULL_FEATURES (no corporate actions, or
    #     pinned by contract -- spy_full is the unadjusted SPY close receipt,
    #     price_close_contract.SPY_CLOSE_FEATURE).
    #
    # Until this policy both fields mapped onto one feature. The resolver
    # resolves per series_id, so ``close`` and ``adj_close`` each produced a
    # candidate for the same (feature, obs_date, vintage) and whichever
    # insert ran first won; on days only one field was pulled it won alone.
    # Successive vintages of one obs_date therefore alternated between raw
    # and adjusted closes (NVDA 2021-07-19: 751.19 vs 18.74), LATEST_AS_OF
    # read the flips as -97 % "splits", and the universal split adjuster
    # compounded them into first-to-last ratios of 10^201 for XLP
    # (docs/reports/HIGH-SHARPE-INVENTORY-20261108.md §3).
    # ``price_basis_conflicts()`` and tests/test_full_panel_basis.py keep
    # this policy from regressing.
    #
    # Mega caps and index ETFs — adj_close basis (SPY excluded: see below)
    **{f"YF:{t}:adj_close": f"{t.lower()}_full" for t in [
        "QQQ", "IWM", "DIA",
        "AAPL", "MSFT", "GOOGL", "AMZN", "NVDA", "META", "TSLA",
        "JPM", "V", "MA", "UNH", "JNJ", "PG", "HD", "BAC",
        "AVGO", "COST", "LLY", "MRK", "PFE", "ABBV", "TMO", "PEP", "KO",
        "CRM", "AMD", "INTC", "GS", "BLK", "LMT", "RTX", "GD",
        "CVX", "XOM", "EOG", "DVN", "PYPL", "CMCSA", "SIRI",
        "NFLX", "DIS", "CSCO", "ORCL", "ADBE", "ACN", "IBM", "TXN", "QCOM",
        "WMT", "LOW", "TGT", "SBUX", "MCD", "NKE",
        "CAT", "DE", "MMM", "HON", "GE", "BA",
        "AXP", "C", "WFC", "MS", "SCHW",
        "T", "VZ", "TMUS",
        "NEE", "DUK", "SO", "D",
        "AMT", "PLD", "CCI", "SPG",
        "COIN", "MSTR",
    ]},
    # SPY is the one equity ``_full`` on the raw close: spy_full is the
    # receipted unadjusted SPY close (price_close_contract.py, written only
    # by Resolver._resolve_spy_close_receipt). YF:SPY:adj_close is NOT
    # mapped -- the resolver already refused to let it occupy a spy_full
    # vintage, and an unmapped series cannot be mistaken for a feed.
    "YF:SPY:close": "spy_full",
    # Sector ETFs — adj_close basis
    **{f"YF:{t}:adj_close": f"{t.lower()}_full" for t in [
        "XLK", "XLF", "XLE", "XLV", "XLI", "XLY", "XLP", "XLU", "XLRE", "XLB", "XLC",
    ]},
    # Bond/commodity ETFs — adj_close basis
    **{f"YF:{t}:adj_close": f"{t.lower()}_full" for t in [
        "GLD", "SLV", "USO", "UNG",
        "TLT", "IEF", "SHY", "LQD", "HYG", "JNK", "EMB", "MUB",
    ]},
    # Reddit board stats (2026-11-17): the reddit_<sub> ("active users") and
    # reddit_<sub>_subs ("subscribers") features registered by the one-shot
    # 2026-03-21 scripts/load_alt_data.py run, fed again by
    # SocialSentimentPuller.pull_ticker_series from the Reddit Data API once
    # an owner-registered app exists (ingestion/altdata/reddit_oauth.py).
    **{f"REDDIT:{sub}:active_users": f"reddit_{sub}" for sub in [
        "wallstreetbets", "bitcoin", "cryptocurrency", "stocks", "economics",
    ]},
    **{f"REDDIT:{sub}:subscribers": f"reddit_{sub}_subs" for sub in [
        "wallstreetbets", "bitcoin", "cryptocurrency", "stocks", "economics",
    ]},
    # ── 2026-11-21 intel data path (PR A): NEEDS_REGISTRY, all of them ──
    # Every target below is a NEW feature name with no feature_registry row
    # in schema.sql or any migration, and no other static feed
    # (tests/test_entity_map_intel_mappings.py pins both). get_feature_id only
    # resolves registered names, so these rows are dropped at resolution (one
    # warning per process, named in the resolver's per-run summary) until a
    # registration migration lands; nothing here reaches resolved_series, a
    # model or a gate. Keys are the ids the named writers produce today.
    # Deliberately NOT mapped here: NFCI (oracle/prediction_context.py's
    # fetch_fci_regime reads a feature named chicago_fed_nfci by name, without
    # a model_eligible check, so registering it would change the oracle's FCI
    # label), and the series of writers that are not in this change (EIA v2
    # weekly/electricity, Treasury tenor buckets, S&P 500 breadth, buyback
    # blackout).
    # ingestion/altdata/credit_index_proxies.py (ICE BofA tier OAS)
    "credit_proxy:cat_42_cdx_itraxx:us_hy_ccc_oas": "us_hy_ccc_oas",
    "credit_proxy:cat_42_cdx_itraxx:us_hy_bb_oas": "us_hy_bb_oas",
    "credit_proxy:cat_42_cdx_itraxx:us_hy_b_oas": "us_hy_b_oas",
    "credit_proxy:cat_42_cdx_itraxx:us_bbb_oas": "us_bbb_oas",
    "credit_proxy:cat_13_euro_at1:euro_hy_oas": "euro_hy_oas",
    "credit_proxy:cat_7_china_hy:em_hy_oas": "em_hy_oas",
    # ingestion/physical/ofr.py FSI_COLUMNS (sub-indices; ofr_fsi is mapped above)
    "ofr_fsi_credit": "ofr_fsi_credit",
    "ofr_fsi_equity_valuation": "ofr_fsi_equity_valuation",
    "ofr_fsi_funding": "ofr_fsi_funding",
    "ofr_fsi_safe_assets": "ofr_fsi_safe_assets",
    "ofr_fsi_volatility": "ofr_fsi_volatility",
    # FRED ids: CFNAI is in ingestion/fred.py FRED_SERIES_LIST today; the other
    # nine are not pulled until the separate FRED-pull change lands, so for now
    # nothing writes them.
    "CFNAI": "chicago_fed_cfnai",
    "IORB": "fed_iorb_rate",
    "WRESBAL": "fed_reserve_balances_weekly",
    "WLCFLPCL": "fed_discount_window_primary",
    "RPONTSYD": "fed_standing_repo_ops",
    "CPN3M": "commercial_paper_3m_nonfin",
    "DTB3": "treasury_bill_3m",
    "GACDISA066MSFRBNY": "empire_mfg_index",
    "GACDFSA066MSFRBPHI": "philly_fed_mfg_index",
    "BACTSAMFRBDAL": "dallas_fed_mfg_index",
    # ingestion/nowcast_puller.py, altdata/refinery_cracks.py,
    # altdata/container_freight.py, altdata/indeed_hiring_puller.py,
    # altdata/pboc_omo_official.py, altdata/eia_puller.py (spot prices)
    "nowcast.gdpnow": "atlanta_fed_gdpnow",
    "refinery_cracks:crack_321": "refinery_crack_321",
    "refinery_cracks:diesel_spot_gulf": "gulf_diesel_spot",
    "refinery_cracks:gasoline_spot_gulf": "gulf_gasoline_spot",
    "freight:scfi_composite": "scfi_container_freight",
    "indeed:us:sector:software_development": "indeed_hiring_software_dev",
    "indeed:us:sector:retail": "indeed_hiring_retail",
    "pboc_omo_ann:reverse_repo_on_amount_cny_bn": "pboc_omo_on_inject_cny_bn",
    "eia.wti_spot": "eia_wti_spot_v2",
    "eia.brent_spot": "eia_brent_spot_v2",
    # ingestion/altdata/cftc_cot.py (legacy COT, keyed by market code)
    "cftc.13874A.net_speculative": "cftc_es_net_spec",
    "cftc.209742.net_speculative": "cftc_nq_net_spec",
    "cftc.1170E1.net_speculative": "cftc_vx_net_spec",
    "cftc.042601.net_speculative": "cftc_ust_2y_net_spec",
    "cftc.044601.net_speculative": "cftc_ust_5y_net_spec",
    "cftc.043602.net_speculative": "cftc_ust_10y_net_spec",
    "cftc.020601.net_speculative": "cftc_ust_30y_net_spec",
    "cftc.088691.net_speculative": "cftc_gold_net_spec",
    "cftc.084691.net_speculative": "cftc_silver_net_spec",
    "cftc.085692.net_speculative": "cftc_copper_net_spec",
    "cftc.067651.net_speculative": "cftc_wti_net_spec",
    "cftc.023651.net_speculative": "cftc_natgas_net_spec",
    # ingestion/altdata/cftc_tff.py (not scheduled in this change)
    "cftc_tff.042601.lev_money_net": "cftc_tff_ust_2y_lev_net",
    "cftc_tff.044601.lev_money_net": "cftc_tff_ust_5y_lev_net",
    "cftc_tff.043602.lev_money_net": "cftc_tff_ust_10y_lev_net",
    "cftc_tff.020601.lev_money_net": "cftc_tff_ust_30y_lev_net",
    "cftc_tff.13874A.lev_money_net": "cftc_tff_es_lev_net",
    "cftc_tff.209742.lev_money_net": "cftc_tff_nq_lev_net",
    "cftc_tff.1170E1.lev_money_net": "cftc_tff_vx_lev_net",
    # ingestion/options_rates_vol.py (not scheduled in this change)
    "options_rates_vol:tlt_iv_30d": "rates_vol_tlt_iv_30d",
    "options_rates_vol:ief_iv_30d": "rates_vol_ief_iv_30d",
    "options_rates_vol:tlt_iv_term_slope": "rates_vol_tlt_term_slope",
}


# ── Price basis policy for ``*_full`` features ─────────────────────────────

#: The raw price field that feeds an equity/ETF ``{ticker}_full`` feature.
FULL_PRICE_BASIS_FIELD = "adj_close"

#: ``_full`` features whose basis is the as-traded ``close`` instead: instruments
#: with no splits or dividends (indices, futures, crypto -- Yahoo's adj_close
#: equals close for them) and spy_full, pinned to the unadjusted SPY close by
#: price_close_contract.py. Everything else that ends in ``_full`` must be fed
#: by ``adj_close`` alone; ``price_basis_conflicts()`` enforces it.
RAW_CLOSE_FULL_FEATURES: frozenset[str] = frozenset({
    "spy_full",      # price_close_contract.SPY_CLOSE_FEATURE (receipted raw close)
    "sp500_full",    # YF:^GSPC:close -- index level
    "gold_full",     # YF:GC=F:close -- futures
    "btc_usd_full",  # crypto: no corporate actions
    "eth_usd_full",
    "sol_usd_full",
})

_YF_PRICE_FIELD_RE = re.compile(r"^YF:(?P<ticker>[^:]+):(?P<field>close|adj_close)$")


def price_basis_conflicts(mappings: dict[str, str] | None = None) -> dict[str, dict[str, str]]:
    """Features that would receive more than one price basis, or the wrong one.

    Returns ``{feature_name: {series_id: field, ...}}`` for every mapped
    feature that (a) is fed by both a ``close`` and an ``adj_close`` series,
    or (b) ends in ``_full``, is fed by a ``close`` series and is not in
    :data:`RAW_CLOSE_FULL_FEATURES`. An empty dict means the policy holds.

    Pure: reads ``mappings`` (default: the merged static SEED_MAPPINGS and
    NEW_MAPPINGS_V2) and touches no database. The resolver logs the result
    once per run; tests/test_full_panel_basis.py asserts it is empty.
    """
    if mappings is None:
        mappings = {**SEED_MAPPINGS, **NEW_MAPPINGS_V2}
    fields_by_feature: dict[str, dict[str, str]] = {}
    for sid, feature in mappings.items():
        m = _YF_PRICE_FIELD_RE.match(sid)
        if m is None:
            continue
        fields_by_feature.setdefault(feature, {})[sid] = m.group("field")
    conflicts: dict[str, dict[str, str]] = {}
    for feature, by_sid in fields_by_feature.items():
        fields = set(by_sid.values())
        mixed = len(fields) > 1
        wrong_full = (
            feature.endswith("_full")
            and "close" in fields
            and feature not in RAW_CLOSE_FULL_FEATURES
        )
        if mixed or wrong_full:
            conflicts[feature] = dict(sorted(by_sid.items()))
    return conflicts


# feature name -> sorted static series ids, over the merged static dicts; rebuilt
# whenever either dict changes size (load_v2_mappings merges V2 into SEED).
_STATIC_FEEDS_INDEX: dict[str, list[str]] = {}
_STATIC_FEEDS_INDEX_KEY: tuple[int, int] = (-1, -1)


def _static_feeds_index() -> dict[str, list[str]]:
    global _STATIC_FEEDS_INDEX, _STATIC_FEEDS_INDEX_KEY
    key = (len(SEED_MAPPINGS), len(NEW_MAPPINGS_V2))
    if key != _STATIC_FEEDS_INDEX_KEY:
        index: dict[str, list[str]] = {}
        for sid, name in {**SEED_MAPPINGS, **NEW_MAPPINGS_V2}.items():
            index.setdefault(name, []).append(sid)
        _STATIC_FEEDS_INDEX = {name: sorted(sids) for name, sids in index.items()}
        _STATIC_FEEDS_INDEX_KEY = key
    return _STATIC_FEEDS_INDEX


def static_feeds(feature: str, mappings: dict[str, str] | None = None) -> list[str]:
    """Series ids statically mapped onto ``feature`` (merged SEED + V2, sorted).

    Pure; touches no database. Used by the pattern fallback's collision guard
    (once per pattern-resolved series_id, the result is cached with it) and by
    scripts/repair_full_panel_vintages.py to decide a feature's scope.
    """
    if mappings is None:
        return list(_static_feeds_index().get(feature, []))
    return sorted(sid for sid, name in mappings.items() if name == feature)


def pattern_collision(series_id: str, feature: str, mappings: dict[str, str] | None = None) -> str | None:
    """The static feed that forbids ``series_id`` from pattern-resolving onto ``feature``.

    The ``YF:<ticker>:<field>`` fallback derives feature names from the ticker
    alone, so a ticker spelled like an unrelated feature collides with it:
    ``YF:GOLD:adj_close`` (Barrick Gold) derives ``gold_full``, which is the
    gold-futures feature fed by ``YF:GC=F:close`` (measured on griddb
    2026-11-08: Barrick closes had been resolving into ``gold_full`` since
    2025-12-02). A feature that already has a static feed from a different
    yfinance ticker, or from any non-yfinance source (``BINANCE:...``,
    ``CG:...``), is therefore off-limits to the pattern path.

    Returns the first offending static series id, or ``None`` when the
    feature has no static feed or every static feed is the same ticker.
    """
    m = _YF_SERIES_RE.match(series_id)
    if m is None:
        return None
    ticker = m.group("ticker")
    for sid in static_feeds(feature, mappings):
        fm = _YF_SERIES_RE.match(sid)
        if fm is None or fm.group("ticker") != ticker:
            return sid
    return None


# ── Dynamic pattern resolution for per-ticker yfinance OHLCV ──────────────
#
# The yfinance pullers emit one series per ticker *per field*:
#   YF:<TICKER>:<field>   field in {open, high, low, close, volume, adj_close}
#
# Enumerating those by hand costs ~6 dict lines per ticker (~5,000 lines for
# the current universe), which is why ~650k rows — 60%+ of all unmapped
# volume — sat unresolved.  Instead we derive candidate feature names from
# the conventions the static dicts already use (see the ``_full`` / ``_close``
# comprehensions at the end of NEW_MAPPINGS_V2) and accept a candidate ONLY
# if feature_registry actually has it.
#
# This is a FALLBACK: an exact static mapping always wins, so nothing that
# resolves today can change.  A derived name that is not registered is never
# returned — returning one would recreate the "ghost mapping" failure mode
# that migrations 0062/0063 had to clean up: a mapping that looks resolved
# while silently dropping every row.

# (series_id, feature_name) pairs already warned about as "Mapping exists but
# feature not in registry" in this process. Module-level because the resolver
# constructs a new EntityMap per cycle; see EntityMap.get_feature_id.
_WARNED_MAPPED_MISSES: set[tuple[str, str]] = set()

# (series_id, derived feature name) pairs already refused by the pattern
# fallback's collision guard (see pattern_collision). Module-level for the
# same reason as _WARNED_MAPPED_MISSES: one warning per process, not per cycle.
_WARNED_PATTERN_COLLISIONS: set[tuple[str, str]] = set()

# Sentinel for the pattern cache.  A cached *miss* is stored as None, so
# "absent from the cache" needs a value None cannot collide with.
_PATTERN_CACHE_MISS: object = object()

_YF_SERIES_RE = re.compile(
    r"^YF:(?P<ticker>[^:]+):(?P<field>open|high|low|close|volume|adj_close)$"
)

# Candidate name suffixes per field, most-canonical first.  Every suffix here
# is a convention already present in SEED_MAPPINGS / NEW_MAPPINGS_V2:
#   *_full          — tlt_full, nvda_full, the *_full comprehensions (adj_close basis)
#   *_close         — smh_close, icln_close, lit_close, cl_close, uup_etf_close (raw close)
#   *_total_volume  — btc_total_volume, eth_total_volume, sol_total_volume
# Price fields never list a volume suffix and vice versa, so a close can
# never land on a volume feature.  Since 2026-11-08 the two price fields
# also never share a suffix: ``adj_close`` is the only field that may reach
# a ``_full`` feature and ``close`` the only one that may reach a ``_close``
# feature (PRICE BASIS POLICY above).  Before that, ``close`` fell back onto
# ``_full`` too and the same feature received both bases.
_YF_FIELD_SUFFIXES: dict[str, tuple[str, ...]] = {
    "adj_close": ("_full", "_adj_close"),
    "close": ("_close",),
    "open": ("_open",),
    "high": ("_high",),
    "low": ("_low",),
    "volume": ("_volume", "_total_volume"),
}

# Hard ceiling on derived names tested for one series_id.  Keeps the list
# bounded and obvious; every candidate is a dict lookup, never a query.
_YF_MAX_CANDIDATES = 12


def yf_ticker_stems(ticker: str) -> list[str]:
    """Return the feature-name stems a yfinance ticker can map onto.

    Ordered most-literal first and de-duplicated.  The variants mirror
    conventions already present in the static dicts::

        AAPL    -> aapl                   (the *_full comprehensions)
        CL=F    -> cl=f, cl               (YF:CL=F:close -> cl_close)
        ^GSPC   -> ^gspc, gspc            (yfinance index prefix)
        BTC-USD -> btc-usd, btc_usd       (YF:BTC-USD:close -> btc_usd_full)

    Parameters:
        ticker: Raw ticker as it appears in the series_id (e.g. 'BRK-B').

    Returns:
        list[str]: Candidate stems, most-literal first, no duplicates.
    """
    stems: list[str] = []

    def _add(stem: str) -> None:
        if stem and stem not in stems:
            stems.append(stem)

    base = ticker.lower().strip()
    _add(base)
    # Strip yfinance syntax noise: '^' index prefix, '=F'/'=X' contract suffix.
    cleaned = base.lstrip("^")
    if cleaned.endswith("=f") or cleaned.endswith("=x"):
        cleaned = cleaned[:-2]
    _add(cleaned)
    # Hyphenated tickers are registered with underscores (btc-usd -> btc_usd).
    for stem in list(stems):
        _add(stem.replace("-", "_"))
    return stems


def yf_candidate_feature_names(series_id: str) -> list[str]:
    """Derive candidate feature names for a ``YF:<ticker>:<field>`` series_id.

    Returns an empty list for anything that is not a yfinance OHLCV
    series_id.  The names are candidates only — the caller MUST confirm each
    one exists in feature_registry before using it.

    Parameters:
        series_id: Raw series identifier (e.g. 'YF:AAPL:adj_close').

    Returns:
        list[str]: Ordered, de-duplicated candidate feature names, capped at
        ``_YF_MAX_CANDIDATES``.
    """
    match = _YF_SERIES_RE.match(series_id)
    if match is None:
        return []

    suffixes = _YF_FIELD_SUFFIXES.get(match.group("field"), ())
    candidates: list[str] = []
    for stem in yf_ticker_stems(match.group("ticker")):
        for suffix in suffixes:
            name = f"{stem}{suffix}"
            if name not in candidates:
                candidates.append(name)
    return candidates[:_YF_MAX_CANDIDATES]


class EntityMap:
    """Maps raw series identifiers to feature registry entries.

    Uses the hardcoded SEED_MAPPINGS as a base and resolves
    feature_registry IDs from the database.

    Exact static mappings always win.  Only on a static miss does the
    dynamic ``YF:<ticker>:<field>`` pattern fallback run, and it resolves
    only to feature names that are actually registered.

    Attributes:
        engine: SQLAlchemy engine for database lookups.
        _feature_cache: Cached mapping of feature name -> feature_registry.id.
        _pattern_cache: Memoised pattern-fallback results per series_id,
            including misses (None), so a repeated miss costs no lookup.
    """

    @classmethod
    def for_selected_bindings(cls, selections: list[dict], registry_rows: list[dict]) -> EntityMap:
        """An inert mapper over at most seven independently read registry rows.

        No constructor, database, static-map mutation, fuzzy fallback, registration
        or freshness query runs here. A caller expectation earns a mapping only
        when both its name and ID match an actual supplied registry row.
        """
        if type(selections) is not list or len(selections) > 7:
            raise ValueError("selected mapping exceeds seven selectors")
        if type(registry_rows) is not list or len(registry_rows) > 7:
            raise ValueError("selected registry exceeds seven rows")
        registry = {}
        names = set()
        for row in registry_rows:
            if (type(row) is not dict or type(row.get("id")) is not int or
                    row["id"] <= 0 or type(row.get("name")) is not str or
                    row["id"] in registry or row["name"] in names):
                raise ValueError("ambiguous selected registry")
            registry[row["id"]] = row["name"]
            names.add(row["name"])
        obj = cls.__new__(cls)
        obj._selected_bindings = {}
        for row in selections:
            sid = row.get("series_id")
            fid = row.get("feature_id")
            if sid is not None and fid is not None and registry.get(fid) == row.get("feature_name"):
                if sid in obj._selected_bindings and obj._selected_bindings[sid] != fid:
                    raise ValueError("one series cannot bind two features")
                obj._selected_bindings[sid] = fid
        return obj

    def __init__(self, db_engine: Engine) -> None:
        """Initialise the entity mapper.

        Parameters:
            db_engine: SQLAlchemy engine connected to the GRID database.
        """
        self.engine = db_engine
        self._feature_cache: dict[str, int] = {}
        self._feature_freshness: dict[str, Any] = {}
        # Names whose absence from feature_registry has already been
        # confirmed by a cache refresh. See get_feature_id for why this
        # negative cache exists; _load_feature_cache clears it.
        self._unregistered_features: set[str] = set()
        # series_ids already warned about, and how many lookups each one
        # swallowed. Reported in bulk by missing_feature_report().
        self._miss_counts: dict[str, int] = {}
        # series_id -> mapped feature name, for the misses whose static
        # mapping targets a name absent from feature_registry. Those are the
        # only misses that drop feature-channel rows; a series_id with no
        # mapping at all is, in the bulk, an entity-grained feed whose
        # consumers read raw_series directly (see missing_feature_report).
        self._mapped_misses: dict[str, str] = {}
        # series_id -> resolved id, or None for a confirmed miss.  Misses are
        # cached too: this path misses constantly by design.
        self._pattern_cache: dict[str, int | None] = {}
        self._load_feature_cache()
        self.load_v2_mappings()
        self._detect_duplicate_mappings()
        log.info(
            "EntityMap initialised — {n} features cached, {m} seed mappings",
            n=len(self._feature_cache),
            m=len(SEED_MAPPINGS),
        )

    def _load_feature_cache(self) -> None:
        """Load all feature_registry entries into an in-memory cache.

        Populates ``_feature_cache`` with {name: id} pairs.
        """
        with self.engine.connect() as conn:
            rows = conn.execute(
                text("SELECT id, name FROM feature_registry")
            ).fetchall()
        self._feature_cache = {row[1]: row[0] for row in rows}
        # The cache is authoritative again, so previously-confirmed misses
        # get one more chance against the rows we just read.
        self._unregistered_features = set()
        # Registry contents changed under us — previously-cached pattern
        # misses may now resolve (and vice versa).
        self._pattern_cache = {}
        log.debug("Feature cache loaded: {n} entries", n=len(self._feature_cache))

    def get_feature_id(self, series_id: str) -> int | None:
        """Resolve a raw series_id to a feature_registry.id.

        Resolution order:
            1. Exact static mapping (SEED_MAPPINGS, with V2 merged in).  This
               always wins — nothing that resolves today can change.
            2. On a static miss only, the ``YF:<ticker>:<field>`` pattern
               fallback, which resolves solely to registered feature names.

        A miss is bounded work. Before 2026-09-11 every miss re-ran
        ``_load_feature_cache()`` (a full ``feature_registry`` SELECT) and
        logged a warning, and the common miss is a mapping whose target was
        never added to the registry — permanent, and hit once per
        (series_id, obs_date) group. On griddb that was 547,038 of 569,400
        groups in a 2-day window: 54.6s of a 61.5s resolver run spent
        re-reading a table that had not changed, plus a warning per group.

        So a name is refreshed against the registry at most once per
        process: after one refresh confirms it absent it goes in
        ``_unregistered_features`` and later lookups return None from the
        cache alone. The warning is emitted once per series_id;
        ``missing_feature_report()`` carries the totals. A series_id the
        pattern fallback resolves is not a miss and is not counted.

        Parameters:
            series_id: Raw series identifier (e.g. 'T10Y2Y', 'YF:^GSPC:close').

        Returns:
            int: The feature_registry.id if a mapping exists, None otherwise.
        """
        if hasattr(self, "_selected_bindings"):
            return self._selected_bindings.get(series_id)
        feature_name = SEED_MAPPINGS.get(series_id)
        if feature_name is None:
            pattern_id = self._resolve_by_pattern(series_id)
            if pattern_id is not None:
                return pattern_id
            self._record_miss(series_id)
            log.debug("No mapping found for series_id={sid}", sid=series_id)
            return None

        feature_id = self._feature_cache.get(feature_name)
        if feature_id is None and feature_name not in self._unregistered_features:
            # Refresh once, in case the feature was registered after the
            # cache was built. _load_feature_cache() clears the negative
            # cache, so the name below is re-confirmed against fresh rows.
            self._load_feature_cache()
            feature_id = self._feature_cache.get(feature_name)
            if feature_id is None:
                self._unregistered_features.add(feature_name)

        if feature_id is None:
            self._mapped_misses[series_id] = feature_name
            if self._record_miss(series_id) == 1:
                # The resolver builds a fresh EntityMap every cycle, so a
                # per-instance "once" was once per cycle: 498 identical lines
                # a day on grid-hermes (2026-11-04) for 47 names that stay
                # unregistered until a migration lands. Warn once per process
                # per (series_id, name); the resolver's per-run summary still
                # names every missing feature, so nothing goes silent.
                key = (series_id, feature_name)
                if key in _WARNED_MAPPED_MISSES:
                    log.debug(
                        "Mapping exists ({sid} -> {fn}) but feature not in "
                        "registry (already warned this process)",
                        sid=series_id, fn=feature_name,
                    )
                else:
                    _WARNED_MAPPED_MISSES.add(key)
                    log.warning(
                        "Mapping exists ({sid} -> {fn}) but feature not in "
                        "registry — further misses for this series_id are "
                        "counted, not logged (once per process; the resolver "
                        "summary names it every run)",
                        sid=series_id,
                        fn=feature_name,
                    )
            return feature_id

        # Warn if the resolved feature has no recent data (cached check)
        self._check_feature_freshness(feature_name, feature_id)

        return feature_id

    def _record_miss(self, series_id: str) -> int:
        """Count a failed lookup. Returns the running count for this id."""
        count = self._miss_counts.get(series_id, 0) + 1
        self._miss_counts[series_id] = count
        return count

    def ensure_canonical_feature(
        self,
        series_id: str,
        *,
        family: str = "alternative",
        description: str | None = None,
        eligible_from_date: date | None = None,
        model_eligible: bool = True,
    ) -> int:
        """Look up or create the feature_registry row for a raw series_id,
        always under its canonical name.

        This is the guarded path for auto-registration: it never inserts
        the raw ``series_id`` as ``name`` directly, so a dotted raw id
        (``ephemeris.tithi_index``) can never mint a second,
        un-normalized feature_registry row alongside the canonical
        underscore id (``ephemeris_tithi_index``). Any ingestion/backfill
        code that currently does its own
        ``INSERT INTO feature_registry (name, ...) VALUES (:series_id, ...)``
        from a raw series_id should call this instead.

        Parameters:
            series_id: Raw series identifier as produced by a puller
                (may contain dots, e.g. ``ephemeris.tithi_index``).
            family: feature_registry.family for a newly-created row.
            description: feature_registry.description; defaults to the
                canonical name with underscores replaced by spaces.
            eligible_from_date: feature_registry.eligible_from_date;
                defaults to 2000-01-01.
            model_eligible: feature_registry.model_eligible for a new row.

        Returns:
            int: feature_registry.id for the canonical name (existing or
            newly created).
        """
        canonical_name = canonical_feature_name(series_id)

        feature_id = self._feature_cache.get(canonical_name)
        if feature_id is not None:
            return feature_id

        with self.engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO feature_registry "
                    "(name, family, description, transformation, "
                    "transformation_version, lag_days, normalization, "
                    "missing_data_policy, eligible_from_date, model_eligible) "
                    "VALUES (:name, :family, :description, 'RAW', 1, 0, "
                    "'ZSCORE', 'FORWARD_FILL', :eligible_from_date, "
                    ":model_eligible) "
                    "ON CONFLICT (name) DO NOTHING"
                ),
                {
                    "name": canonical_name,
                    "family": family,
                    "description": description or canonical_name.replace("_", " "),
                    "eligible_from_date": eligible_from_date or date(2000, 1, 1),
                    "model_eligible": model_eligible,
                },
            )
            row = conn.execute(
                text("SELECT id FROM feature_registry WHERE name = :name"),
                {"name": canonical_name},
            ).fetchone()

        feature_id = row[0]
        self._feature_cache[canonical_name] = feature_id
        return feature_id

    def missing_feature_report(self) -> dict[str, Any]:
        """Summarise every lookup this instance could not resolve.

        Callers that run a bulk pass (the resolver) log this once at the end
        instead of one warning per group.

        Two populations hide inside one count. A series_id whose static
        mapping targets a name absent from feature_registry is pulled and then
        dropped at resolution until the feature is registered. A series_id
        with no mapping at all is reported in two shapes: ids with a feed
        separator (``YF:<ticker>:<field>``, ``LEGISLATION:*``, ``edgar:8k:*``,
        ``EARNINGS:*`` ...), whose traced consumers read raw_series directly,
        which is not proof for untraced consumers or of freshness; and
        feature-shaped ids (``gdelt_opec_tone``), which are producer output
        with no mapping, so their resolution, consumers and materialization
        are unknown and need a mapping or registration decision. Absence of a
        mapping is not evidence of harmlessness. grid-hermes 2026-10-22/23
        logged "7211 unmapped series_id(s)" per cycle: 1
        mapped-but-unregistered, 7,210 without a mapping.

        Returns:
            dict with ``lookups_missed`` (total failed lookups),
            ``series_ids`` (how many distinct series_ids missed),
            ``unregistered_features`` (mapped names absent from
            feature_registry as of the last registry read), ``top_series``
            (the 10 worst offenders as ``[series_id, count]`` pairs),
            ``mapped_unregistered_count`` and ``mapped_unregistered_series``
            (``[series_id, feature_name, count]``, worst 10) for the mapped
            series whose target is still absent at that read, which is the
            population that drops rows and whose distinct targets are
            ``unregistered_features``; ``mapped_resolved_count`` and
            ``mapped_resolved_series`` for mapped series that missed earlier
            but whose target has since been registered (historical, not
            actionable; their earlier misses stay in the cumulative
            ``lookups_missed``, ``series_ids`` and ``top_series``); and
            ``no_mapping_series_ids`` with ``by_family`` (``[family,
            series_ids, lookups]``, 12 largest by lookups) for the rest, and
            ``no_mapping_feature_named`` (how many of those are feature-shaped
            ids, i.e. producer output without a mapping).
        """
        ranked = sorted(
            self._miss_counts.items(), key=lambda kv: kv[1], reverse=True
        )
        # _mapped_misses is history; whether a target is missing *now* is
        # judged against the last registry read (_feature_cache), so the
        # per-series rows and the deduplicated names share one snapshot. The
        # negative cache (_unregistered_features) is cleared on every refresh
        # and cannot be that snapshot on its own.
        current: list[list] = []
        resolved: list[list] = []
        for sid, name in self._mapped_misses.items():
            row = [sid, name, self._miss_counts.get(sid, 0)]
            (resolved if name in self._feature_cache else current).append(row)
        mapped = sorted(current, key=lambda row: (-row[2], row[0]))
        resolved.sort(key=lambda row: (-row[2], row[0]))
        unregistered = {name for _, name, _ in current} | (
            self._unregistered_features - self._feature_cache.keys()
        )
        families: dict[str, list[int]] = {}
        no_mapping = 0
        feature_named = 0
        for sid, count in self._miss_counts.items():
            if sid in self._mapped_misses:
                continue
            no_mapping += 1
            if is_feature_shaped(sid):
                feature_named += 1
            bucket = families.setdefault(series_family(sid), [0, 0])
            bucket[0] += 1
            bucket[1] += count
        by_family = sorted(
            ([family, ids, lookups] for family, (ids, lookups) in families.items()),
            key=lambda row: (-row[2], -row[1], row[0]),
        )
        return {
            "lookups_missed": sum(self._miss_counts.values()),
            "series_ids": len(self._miss_counts),
            "unregistered_features": sorted(unregistered),
            "top_series": [[sid, n] for sid, n in ranked[:10]],
            "mapped_unregistered_count": len(mapped),
            "mapped_unregistered_series": mapped[:10],
            "mapped_resolved_count": len(resolved),
            "mapped_resolved_series": resolved[:10],
            "no_mapping_series_ids": no_mapping,
            "no_mapping_feature_named": feature_named,
            "by_family": by_family[:12],
        }

    def _resolve_by_pattern(self, series_id: str) -> int | None:
        """Fallback resolution for per-ticker yfinance OHLCV series_ids.

        Runs only after an exact static mapping has missed.  Derives candidate
        feature names from the repo's existing naming conventions (see
        :func:`yf_candidate_feature_names`) and returns the first one present
        in ``_feature_cache``.  A candidate that is not registered is never
        returned — that would be a ghost mapping, which looks resolved but
        drops every row (see migrations 0062 / 0063).

        Results — hits and misses alike — are memoised per series_id, so a
        repeated miss costs one dict lookup rather than a candidate walk, and
        never a registry query.  The cache is cleared whenever
        ``_load_feature_cache`` reloads the registry.

        Parameters:
            series_id: Raw series identifier that no static mapping covers.

        Returns:
            int: The feature_registry.id of the first registered candidate,
            or None if this is not a yfinance OHLCV series_id or nothing
            registered matches.
        """
        cached = self._pattern_cache.get(series_id, _PATTERN_CACHE_MISS)
        if cached is not _PATTERN_CACHE_MISS:
            return cached  # type: ignore[return-value]

        candidates = yf_candidate_feature_names(series_id)
        feature_id: int | None = None
        resolved_name: str | None = None
        for name in candidates:
            fid = self._feature_cache.get(name)
            if fid is None:
                continue
            blocker = pattern_collision(series_id, name)
            if blocker is not None:
                # Same-named ticker, unrelated feature (Barrick GOLD vs the
                # gold-futures gold_full). Never resolve; warn once per pair.
                if (series_id, name) not in _WARNED_PATTERN_COLLISIONS:
                    _WARNED_PATTERN_COLLISIONS.add((series_id, name))
                    log.warning(
                        "Pattern fallback refused {sid} -> {fn}: the feature is "
                        "statically fed by {blocker} (different ticker/source); "
                        "rows of {sid} stay unresolved",
                        sid=series_id, fn=name, blocker=blocker,
                    )
                continue
            feature_id, resolved_name = fid, name
            break

        self._pattern_cache[series_id] = feature_id

        if feature_id is None or resolved_name is None:
            if candidates:
                # DEBUG, not warning: most tickers in the raw feed have no
                # registered feature and never will.  Warning here would bury
                # errors.jsonl under hundreds of thousands of non-events.
                log.debug(
                    "Pattern fallback found no registered feature for "
                    "{sid} (tried: {cands})",
                    sid=series_id,
                    cands=", ".join(candidates),
                )
            return None

        log.debug(
            "Pattern-resolved {sid} -> {fn} (id={fid})",
            sid=series_id, fn=resolved_name, fid=feature_id,
        )
        self._check_feature_freshness(resolved_name, feature_id)
        return feature_id

    def mixed_basis_features(self) -> dict[str, dict[str, str]]:
        """Static mappings that feed one feature from two price bases.

        See :func:`price_basis_conflicts`; evaluated over the merged
        SEED_MAPPINGS (V2 already loaded). Empty when the policy holds. The
        resolver logs a warning per run when it is not.
        """
        return price_basis_conflicts(SEED_MAPPINGS)

    def _detect_duplicate_mappings(self) -> None:
        """Log warnings for raw_ids that appear in both SEED and V2 with
        different target feature names.  Runs once at startup."""
        dupes_found = 0
        for raw_id, v2_target in NEW_MAPPINGS_V2.items():
            seed_target = SEED_MAPPINGS.get(raw_id)
            # After load_v2_mappings, SEED_MAPPINGS may already contain v2
            # entries.  Compare against the original seed value if it existed
            # before merge (seed_target != v2_target means conflict).
            if seed_target is not None and seed_target != v2_target:
                log.warning(
                    "SANITY duplicate mapping: raw_id={rid} -> "
                    "SEED={st} vs V2={vt}",
                    rid=raw_id, st=seed_target, vt=v2_target,
                )
                dupes_found += 1
        if dupes_found:
            log.warning(
                "SANITY: {n} duplicate SEED/V2 mappings detected",
                n=dupes_found,
            )

    def _check_feature_freshness(
        self, feature_name: str, feature_id: int
    ) -> None:
        """Log a warning if a feature has no data in the last 14 days.

        Uses a lightweight in-memory cache to avoid repeated DB queries.
        Cache is populated lazily and refreshed every 1000 lookups.
        """
        # Lazy-load freshness cache
        if not self._feature_freshness:
            self._load_freshness_cache()

        status = self._feature_freshness.get(feature_name)
        if status == "stale":
            log.debug(
                "SANITY freshness: feature {fn} (id={fid}) has no recent data",
                fn=feature_name, fid=feature_id,
            )

    def _load_freshness_cache(self) -> None:
        """Bulk-load freshness status for all features (stale if >14 days)."""
        from datetime import date as _date, timedelta as _td
        cutoff = _date.today() - _td(days=14)
        try:
            with self.engine.connect() as conn:
                rows = conn.execute(text(
                    "SELECT fr.name, MAX(rs.obs_date) as latest "
                    "FROM feature_registry fr "
                    "LEFT JOIN resolved_series rs ON rs.feature_id = fr.id "
                    "GROUP BY fr.name"
                )).fetchall()
                for row in rows:
                    name = row[0]
                    latest = row[1]
                    if latest is None or latest < cutoff:
                        self._feature_freshness[name] = "stale"
                    else:
                        self._feature_freshness[name] = "fresh"
        except Exception as exc:
            log.debug(
                "EntityMap freshness cache load failed: {e}", e=str(exc)
            )

    def get_all_mappings(self) -> dict[str, str]:
        """Return the full mapping dictionary.

        Returns:
            dict: Mapping of raw series_id -> feature name.
        """
        return dict(SEED_MAPPINGS)

    def load_v2_mappings(self) -> None:
        """Merge NEW_MAPPINGS_V2 into SEED_MAPPINGS and refresh feature cache.

        Safe to call multiple times — existing mappings are not overwritten.
        """
        merged_count = 0
        for raw_id, feature_name in NEW_MAPPINGS_V2.items():
            if raw_id not in SEED_MAPPINGS:
                SEED_MAPPINGS[raw_id] = feature_name
                merged_count += 1
        self._load_feature_cache()
        log.info(
            "V2 mappings loaded — {n} new mappings merged, {total} total",
            n=merged_count,
            total=len(SEED_MAPPINGS),
        )

    def suggest_mapping(self, series_id: str) -> list[str]:
        """Suggest possible feature names for an unmapped series_id.

        Uses ``difflib.SequenceMatcher`` to find the top 3 closest matches
        among registered feature names.

        Parameters:
            series_id: Raw series identifier to find matches for.

        Returns:
            list[str]: Up to 3 feature name suggestions, ordered by similarity.
        """
        all_names = list(self._feature_cache.keys())
        if not all_names:
            return []

        # Normalise the query for better matching
        query = series_id.lower().replace(":", "_").replace("^", "").replace("=", "")

        scored: list[tuple[float, str]] = []
        for name in all_names:
            ratio = difflib.SequenceMatcher(None, query, name.lower()).ratio()
            scored.append((ratio, name))

        scored.sort(key=lambda x: x[0], reverse=True)
        suggestions = [name for _, name in scored[:3]]

        log.debug(
            "Suggestions for '{sid}': {s}",
            sid=series_id,
            s=suggestions,
        )
        return suggestions


if __name__ == "__main__":
    from db import get_engine

    em = EntityMap(db_engine=get_engine())
    print("All mappings:")
    for sid, fname in em.get_all_mappings().items():
        fid = em.get_feature_id(sid)
        print(f"  {sid:25s} -> {fname:25s} (id={fid})")

    print("\nSuggestions for 'SP500':")
    for s in em.suggest_mapping("SP500"):
        print(f"  {s}")
