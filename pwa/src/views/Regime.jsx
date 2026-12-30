import React, { useRef, useState } from 'react';
import { api } from '../api.js';
import useStore from '../store.js';
import ConfidenceMeter from '../components/ConfidenceMeter.jsx';
import TransitionGauge from '../components/TransitionGauge.jsx';
import { shared, colors } from '../styles/shared.js';
import ViewHelp from '../components/ViewHelp.jsx';
import { interpretDriver, getFeatureLabel } from '../utils/interpret.js';
import { formatDateTime, formatShortDate } from '../utils/formatTime.js';
import { useAsyncData } from '../hooks/useAsyncData.js';
import LoadingSkeleton from '../components/LoadingSkeleton.jsx';
import ErrorState from '../components/ErrorState.jsx';

const stateColors = {
    'GROWTH': '#22C55E', 'NEUTRAL': '#3B82F6', 'FRAGILE': '#F59E0B', 'CRISIS': '#EF4444',
    'EQUITY_VALUE': '#10B981', 'BUYOUT_ARBITRAGE': '#8B5CF6',
    'DISTRESSED_TURNAROUND': '#F97316', 'CRYPTO_CORE': '#06B6D4', 'CRYPTO_AI': '#EC4899',
    'UNCALIBRATED': '#5A7080',
};

const regimeMeta = {
    'GROWTH':                  { posture: 'Aggressive',           icon: '\u25B2', desc: 'Broad expansion — risk-on equities, credit, commodities' },
    'NEUTRAL':                 { posture: 'Balanced',             icon: '\u25C6', desc: 'Mixed signals — diversify, no strong directional bias' },
    'FRAGILE':                 { posture: 'Defensive',            icon: '\u25BC', desc: 'Deteriorating — reduce risk, favor quality and duration' },
    'CRISIS':                  { posture: 'Capital Preservation', icon: '\u26A0', desc: 'Active stress — cash, treasuries, tail hedges' },
    'EQUITY_VALUE':            { posture: 'Value Tilt',           icon: '\u2193', desc: 'Deep value — cheap equities vs fundamentals' },
    'BUYOUT_ARBITRAGE':        { posture: 'Event-Driven',         icon: '\u21C4', desc: 'M&A spreads elevated — catalyst plays' },
    'DISTRESSED_TURNAROUND':   { posture: 'Contrarian',           icon: '\u21BB', desc: 'Distressed recovery — high risk/reward' },
    'CRYPTO_CORE':             { posture: 'Crypto Allocation',    icon: '\u20BF', desc: 'On-chain + macro favor BTC/ETH' },
    'CRYPTO_AI':               { posture: 'AI + Crypto',          icon: '\u2605', desc: 'AI/compute tokens outperforming' },
};

// actionGuide removed — strategies are now fetched from /api/v1/strategy/for-regime/:state

const s = {
    page: { padding: '16px', paddingTop: 'calc(env(safe-area-inset-top, 0px) + 16px)' },
    header: { display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '16px' },
    headerTitle: { fontFamily: "'JetBrains Mono', monospace", fontSize: '14px', color: '#5A7080', letterSpacing: '2px' },
};

function RegimeBar({ state, confidence, recommendation, isCurrent }) {
    const sc = stateColors[state] || '#5A7080';
    const meta = regimeMeta[state];
    // null means the backend reported no confidence; that is not 0%.
    const confidenceKnown = typeof confidence === 'number' && Number.isFinite(confidence);
    return (
        <div style={{
            ...shared.card, borderColor: isCurrent ? `${sc}88` : '#1A2840',
            background: isCurrent ? `${sc}0D` : '#0D1520',
        }}>
            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
                    <span style={{ fontSize: '14px', fontWeight: 700, color: sc,
                        fontFamily: "'JetBrains Mono', monospace" }}>
                        {meta?.icon || '\u25CF'} {state}
                    </span>
                    {isCurrent && (
                        <span style={{ fontSize: '9px', padding: '1px 6px', borderRadius: '4px',
                            background: sc, color: '#fff', fontWeight: 700 }}>NOW</span>
                    )}
                </div>
                <span style={{ fontSize: '18px', fontWeight: 700, color: sc,
                    fontFamily: "'JetBrains Mono', monospace" }}>
                    {confidenceKnown ? `${Math.round(confidence * 100)}%` : '--'}
                </span>
            </div>
            <div style={{ marginTop: '6px', height: '4px', borderRadius: '2px',
                background: '#1A2840', overflow: 'hidden' }}>
                <div style={{ height: '100%', width: confidenceKnown ? `${confidence * 100}%` : '0%',
                    background: sc, borderRadius: '2px', transition: 'width 0.6s ease' }} />
            </div>
            <div style={{ display: 'flex', justifyContent: 'space-between', marginTop: '6px' }}>
                <span style={{ fontSize: '11px', color: '#5A7080' }}>{meta?.posture}</span>
                {recommendation && (
                    <span style={{ fontSize: '10px', color: colors.textMuted,
                        fontFamily: "'JetBrains Mono', monospace" }}>{recommendation}</span>
                )}
            </div>
        </div>
    );
}

function MoverCard({ feature, family, change_pct, latest }) {
    const isUp = change_pct > 0;
    const color = isUp ? '#22C55E' : '#EF4444';
    const abs_pct = Math.abs(change_pct);
    return (
        <div style={{
            background: '#0D1520', borderRadius: '8px', padding: '10px',
            border: `1px solid ${abs_pct > 10 ? color + '44' : '#1A2840'}`,
        }}>
            <div style={{ fontSize: '11px', fontWeight: 600, color: colors.text,
                fontFamily: "'JetBrains Mono', monospace", overflow: 'hidden',
                textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                {feature}
            </div>
            <div style={{ fontSize: '9px', color: '#5A7080', marginTop: '2px' }}>{family}</div>
            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'baseline', marginTop: '4px' }}>
                <span style={{ fontSize: '13px', fontWeight: 700, color,
                    fontFamily: "'JetBrains Mono', monospace" }}>
                    {isUp ? '+' : ''}{change_pct.toFixed(1)}%
                </span>
                <span style={{ fontSize: '10px', color: '#5A7080',
                    fontFamily: "'JetBrains Mono', monospace" }}>
                    {latest?.toFixed(2)}
                </span>
            </div>
        </div>
    );
}

export default function Regime() {
    const { currentRegime, setCurrentRegime } = useStore();
    const regimeRef = useRef(currentRegime);
    regimeRef.current = currentRegime;
    const [regimeReadFailure, setRegimeReadFailure] = useState(null);
    // Mount and REFRESH reads can overlap. A result is applied only if it is the
    // newest read and the store still holds the regime it started from, so a
    // late older result never overwrites, clears or stale-marks newer state.
    const regimeGenRef = useRef(0);
    const [allRegimes, setAllRegimes] = useState(null);
    const [synthesis, setSynthesis] = useState(null);
    const [synthLoading, setSynthLoading] = useState(false);
    const [history, setHistory] = useState([]);
    const [transitions, setTransitions] = useState([]);
    // Which of this read's side requests failed. A failed one clears its panel
    // (never leaves the previous read under the new banner) and says so.
    const [panelDown, setPanelDown] = useState({ all: false, history: false, transitions: false });
    const [activeTab, setActiveTab] = useState('action');
    // The strategy is stored with the regime it was loaded for, and shown only
    // while that is still the regime on screen.
    const [strategyFor, setStrategyFor] = useState(null);

    const { data, loading, error, refetch: loadData } = useAsyncData(async () => {
        const token = { gen: ++regimeGenRef.current, before: regimeRef.current };
        const [current, all, hist, trans] = await Promise.all([
            api.getCurrent({ force: true }),
            api.getAllActiveRegimes(),
            api.getHistory(90),
            api.getTransitions(),
        ]);
        const newest = token.gen === regimeGenRef.current && regimeRef.current === token.before;
        if (!newest) return { current, all, hist, trans, superseded: true };
        // api._fetch resolves failures to {error: true}; never store that as the regime.
        // The store keeps the previous read, so record that this read failed.
        if (!(current && !current.error)) {
            setRegimeReadFailure({ regime: token.before, at: new Date() });
        }
        if (current && !current.error) {
            setRegimeReadFailure(null);
            setCurrentRegime(current);
        }
        // Apply this read's other panels together with the banner, before the
        // strategy request, so none of them shows the previous read under the
        // new regime while that request is in flight.
        const allOk = !!all && !all.error;
        const histOk = !!hist && !hist.error;
        const transOk = !!trans && !trans.error;
        setAllRegimes(allOk ? all : null);
        setHistory(histOk ? (hist.history || []) : []);
        setTransitions(transOk ? (trans.transitions || []) : []);
        setPanelDown({ all: !allOk, history: !histOk, transitions: !transOk });
        if (current && !current.error) {
            // Fetch the strategy for the current regime
            const strat = await api.getStrategyForRegime(current.state).catch(() => null);
            const stratOk = strat && !strat.error ? strat : null;
            // A newer read may have started while the strategy was loading; its
            // panels win, so this older read applies nothing further.
            if (token.gen !== regimeGenRef.current) return { current, all, hist, trans, superseded: true };
            // Bound to this read's regime; when it could not be loaded, none.
            setStrategyFor(stratOk ? { state: current.state, strategy: stratOk } : null);
        }
        return { current, all, hist, trans };
    }, { fallback: null });

    const loadSynthesis = async () => {
        setSynthLoading(true);
        const result = await api.getRegimeSynthesis().catch(() => null);
        setSynthesis(result);
        setSynthLoading(false);
    };

    // No verified read is not the backend's UNCALIBRATED reply: that one is a real
    // answer ("no regime row yet"); a cold 503/null is no answer at all.
    const regime = currentRegime || { state: 'UNAVAILABLE' };
    const activeStrategy = strategyFor && strategyFor.state === regime.state ? strategyFor.strategy : null;
    const regimeLastKnown = currentRegime != null && regimeReadFailure != null
        && regimeReadFailure.regime === currentRegime;
    const primaryColor = stateColors[regime.state] || '#5A7080';
    const meta = regimeMeta[regime.state];
    const tabs = ['action', 'macro', 'subtypes', 'analysis', 'movers', 'history'];

    const macroStates = ['GROWTH', 'NEUTRAL', 'FRAGILE', 'CRISIS'];

    return (
        <div style={s.page}>
            {/* Header */}
            <div style={s.header}>
                <span style={s.headerTitle}>REGIME</span>
                <div style={{ display: 'flex', gap: '8px', alignItems: 'center' }}>
                    <ViewHelp id="regime" />
                    <button onClick={loadData} style={{
                        ...shared.buttonSmall, background: 'transparent', border: `1px solid ${colors.border}`,
                        color: colors.textMuted, fontSize: '11px',
                    }}>REFRESH</button>
                </div>
            </div>

            {loading && !data ? (
                <LoadingSkeleton variant="card" count={4} />
            ) : error ? (
                <ErrorState error={error} onRetry={loadData} title="Regime data unavailable" />
            ) : (
            <>
            {/* Primary State Banner */}
            <div style={{
                ...shared.card, padding: '16px 20px',
                borderColor: `${primaryColor}44`, marginBottom: '14px',
                position: 'relative', overflow: 'hidden',
            }}>
                <div style={{ position: 'absolute', top: 0, left: 0, right: 0, height: '3px',
                    background: `linear-gradient(90deg, transparent, ${primaryColor}, transparent)` }} />
                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                    <div>
                        <div style={{ fontSize: '10px', color: '#5A7080', letterSpacing: '1px',
                            fontFamily: "'JetBrains Mono', monospace", marginBottom: '4px' }}
                            data-testid="regime-banner-label"
                            title={regimeLastKnown ? `Latest regime read failed at ${regimeReadFailure.at.toLocaleTimeString()}` : undefined}
                        >{regimeLastKnown ? 'LAST KNOWN · LATEST READ FAILED' : (currentRegime ? 'CURRENT' : 'NO VERIFIED READ')}</div>
                        <div style={{ fontFamily: "'JetBrains Mono', monospace", fontSize: '22px',
                            fontWeight: 700, color: primaryColor }}>
                            {meta?.icon || ''} {regime.state}
                        </div>
                    </div>
                    <div style={{ textAlign: 'right' }}>
                        <div style={{ fontSize: '24px', fontWeight: 700, color: primaryColor,
                            fontFamily: "'JetBrains Mono', monospace" }}>
                            {regime.confidence ? `${Math.round(regime.confidence * 100)}%` : '--'}
                        </div>
                        {meta && (
                            <span style={{ fontSize: '10px', padding: '2px 8px', borderRadius: '6px',
                                background: `${primaryColor}22`, color: primaryColor, fontWeight: 600 }}>
                                {meta.posture}
                            </span>
                        )}
                    </div>
                </div>
                {meta && (
                    <div style={{ fontSize: '12px', color: '#8AA0B8', marginTop: '8px' }}>{meta.desc}</div>
                )}
                {regime.as_of && regime.state !== 'UNCALIBRATED' && (
                    <div style={{ fontSize: '10px', color: '#5A7080', marginTop: '6px',
                        fontFamily: "'JetBrains Mono', monospace" }}>
                        as of {formatDateTime(regime.as_of)}
                    </div>
                )}
                {regime.data_as_of && regime.data_staleness_days != null && (
                    <div style={{ fontSize: '10px', color: '#5A7080', marginTop: '2px',
                        fontFamily: "'JetBrains Mono', monospace" }}>
                        inputs through {regime.data_as_of} · {regime.data_staleness_days} day{regime.data_staleness_days === 1 ? '' : 's'} old
                    </div>
                )}
            </div>

            {/* Strategy Guide — fetched from /api/v1/strategy */}
            {regime.state !== 'UNCALIBRATED' && activeStrategy && (
                <div style={{
                    ...shared.card, background: `${primaryColor}08`,
                    borderColor: `${primaryColor}22`,
                }}>
                    <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '8px' }}>
                        <div style={{ fontSize: '10px', color: primaryColor, letterSpacing: '1px',
                            fontFamily: "'JetBrains Mono', monospace" }}>
                            ACTIVE STRATEGY
                        </div>
                        {activeStrategy.source === 'default' && (
                            <span style={{ fontSize: '9px', padding: '1px 6px', borderRadius: '4px',
                                background: '#5A708022', color: '#5A7080' }}>DEFAULT</span>
                        )}
                    </div>
                    <div style={{ fontSize: '13px', color: '#8AA0B8', fontWeight: 600, marginBottom: '4px' }}>
                        {activeStrategy.name}
                    </div>
                    <div style={{ fontSize: '14px', color: '#C8D8E8', fontWeight: 600, marginBottom: '10px' }}>
                        {activeStrategy.action}
                    </div>
                    <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: '8px' }}>
                        <div style={{ background: '#0D152088', borderRadius: '8px', padding: '10px' }}>
                            <div style={{ fontSize: '9px', color: '#5A7080', letterSpacing: '0.5px', marginBottom: '4px' }}>
                                TARGET ALLOCATION
                            </div>
                            <div style={{ fontSize: '11px', color: '#8AA0B8', lineHeight: '1.5' }}>
                                {activeStrategy.allocation}
                            </div>
                        </div>
                        <div style={{ background: '#0D152088', borderRadius: '8px', padding: '10px' }}>
                            <div style={{ fontSize: '9px', color: '#5A7080', letterSpacing: '0.5px', marginBottom: '4px' }}>
                                RISK LEVEL
                            </div>
                            <div style={{ fontSize: '11px', color: '#8AA0B8', lineHeight: '1.5' }}>
                                {activeStrategy.risk_level}
                            </div>
                        </div>
                    </div>
                    {activeStrategy.rationale && (
                        <div style={{ fontSize: '11px', color: '#5A7080', marginTop: '8px', fontStyle: 'italic' }}>
                            {activeStrategy.rationale}
                        </div>
                    )}
                </div>
            )}

            {/* Transition risk */}
            <div style={{ marginBottom: '14px' }}>
                {/* UNCALIBRATED carries 0.0 placeholders from regime.py, not a measured 0 % risk. */}
                {regime.state !== 'UNCALIBRATED' && typeof regime.transition_probability === 'number'
                    ? <TransitionGauge probability={regime.transition_probability} horizon="shift risk" />
                    : (
                        <div data-testid="shift-risk-unavailable" style={{ fontSize: '12px', color: '#5A7080', padding: '10px 4px' }}>
                            Shift risk: no regime reading yet{regime.baseline_comparison ? ` — ${regime.baseline_comparison}` : ''}
                        </div>
                    )}
            </div>

            {/* Tabs */}
            <div style={{ display: 'flex', gap: '3px', marginBottom: '14px', overflowX: 'auto' }}>
                {tabs.map(t => (
                    <button key={t} onClick={() => {
                        setActiveTab(t);
                        if (t === 'analysis' && !synthesis) loadSynthesis();
                    }} style={{
                        padding: '7px 12px', borderRadius: '8px', fontSize: '11px', fontWeight: 600,
                        cursor: 'pointer', border: 'none', textTransform: 'uppercase', letterSpacing: '0.5px',
                        fontFamily: "'IBM Plex Sans', sans-serif",
                        background: activeTab === t ? colors.accent : shared.card,
                        color: activeTab === t ? '#fff' : colors.textMuted,
                    }}>
                        {t}
                    </button>
                ))}
            </div>

            {/* ═══ ACTION TAB ═══ */}
            {activeTab === 'action' && (
                <div>
                    <div style={shared.sectionTitle}>REGIME EXPLAINED</div>
                    <div style={{ ...shared.card, lineHeight: '1.7', fontSize: '13px', color: '#8AA0B8' }}>
                        <p style={{ marginBottom: '12px' }}>
                            GRID analyzes <strong style={{ color: '#C8D8E8' }}>37+ data sources</strong> across
                            economics, markets, sentiment, and alternative data to classify the current market
                            environment into one of 4 macro regimes.
                        </p>
                        <p style={{ marginBottom: '12px' }}>
                            The <strong style={{ color: primaryColor }}>{regime.state}</strong> regime means{' '}
                            {meta?.desc?.toLowerCase() || 'conditions are still being evaluated'}.
                            Confidence of <strong style={{ color: primaryColor }}>
                            {regime.confidence ? `${Math.round(regime.confidence * 100)}%` : '--'}</strong> indicates
                            how strongly the data supports this classification.
                        </p>
                        {regime.transition_probability > 0.3 && (
                            <p style={{ color: '#F59E0B' }}>
                                ⚠ Transition probability is elevated ({Math.round(regime.transition_probability * 100)}%)
                                — the regime may be shifting. Monitor closely.
                            </p>
                        )}
                    </div>

                    {regime.top_drivers?.length > 0 && (
                        <>
                            <div style={shared.sectionTitle}>KEY DRIVERS</div>
                            {regime.top_drivers.slice(0, 5).map((d, i) => (
                                <div key={i} style={{
                                    padding: '12px 14px', marginBottom: '6px', borderRadius: '8px',
                                    background: '#0D1520', border: '1px solid #1A2840',
                                    borderLeft: `3px solid ${d.direction === 'up' ? '#22C55E' : '#EF4444'}`,
                                }}>
                                    <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '4px' }}>
                                        <span style={{ fontSize: '12px', fontWeight: 600, fontFamily: "'JetBrains Mono', monospace", color: '#C8D8E8' }}>
                                            {getFeatureLabel(d.feature)}
                                        </span>
                                        <span style={{
                                            fontSize: '12px', fontWeight: 700,
                                            fontFamily: "'JetBrains Mono', monospace",
                                            color: d.direction === 'up' ? '#22C55E' : '#EF4444',
                                        }}>
                                            {d.direction === 'up' ? '▲' : '▼'} {d.magnitude?.toFixed(2)}σ
                                        </span>
                                    </div>
                                    <div style={{ fontSize: '11px', color: '#8AA0B8', lineHeight: '1.5' }}>
                                        {interpretDriver(d.feature, d.magnitude, d.direction)}
                                    </div>
                                </div>
                            ))}
                        </>
                    )}
                </div>
            )}

            {/* ═══ MACRO TAB ═══ */}
            {activeTab === 'macro' && (
                <div>
                    <div style={shared.sectionTitle}>MACRO REGIME READINGS</div>
                    <div style={{ fontSize: '12px', color: '#5A7080', marginBottom: '12px' }}>
                        How the economy is positioned across 4 macro states. Multiple can fire simultaneously
                        — contradictions reveal regime transitions in progress.
                    </div>
                    {panelDown.all && (
                        <div data-testid="regime-readings-unavailable" style={{ color: colors.yellow, fontSize: '12px', marginBottom: '10px' }}>
                            Regime readings unavailable: the request failed.
                        </div>
                    )}
                    {macroStates.map(state => {
                        const active = allRegimes?.macro?.find(r => r.state === state);
                        return (
                            <RegimeBar
                                key={state}
                                state={state}
                                confidence={active?.confidence ?? null}
                                recommendation={active?.recommendation}
                                isCurrent={regime.state === state}
                            />
                        );
                    })}

                    {/* Contradictions */}
                    {regime.contradiction_flags?.length > 0 && (
                        <>
                            <div style={shared.sectionTitle}>CONTRADICTIONS</div>
                            {regime.contradiction_flags.map((f, i) => (
                                <div key={i} style={{
                                    background: '#8B1F1F11', borderRadius: '8px', padding: '10px 14px',
                                    border: '1px solid #8B1F1F33', marginBottom: '6px',
                                    fontSize: '13px', color: '#C8D8E8',
                                }}>{f}</div>
                            ))}
                        </>
                    )}

                    {regime.top_drivers?.length > 0 && (
                        <>
                            <div style={shared.sectionTitle}>TOP DRIVERS</div>
                            {regime.top_drivers.map((d, i) => (
                                <div key={i} style={{
                                    padding: '10px 12px', marginBottom: '4px', borderRadius: '8px',
                                    background: '#0D1520', border: '1px solid #1A2840',
                                    borderLeft: `3px solid ${d.direction === 'up' ? '#22C55E' : '#EF4444'}`,
                                }}>
                                    <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '3px' }}>
                                        <span style={{ fontSize: '12px', fontWeight: 600, fontFamily: "'JetBrains Mono', monospace", color: '#C8D8E8' }}>
                                            {getFeatureLabel(d.feature)}
                                        </span>
                                        <span style={{ fontSize: '12px', color: d.direction === 'up' ? '#22C55E' : '#EF4444', fontFamily: "'JetBrains Mono', monospace" }}>
                                            {d.direction === 'up' ? '\u25B2' : '\u25BC'} {d.magnitude?.toFixed(2)}σ
                                        </span>
                                    </div>
                                    <div style={{ fontSize: '10px', color: '#6A8098', lineHeight: '1.4' }}>
                                        {interpretDriver(d.feature, d.magnitude, d.direction)}
                                    </div>
                                </div>
                            ))}
                        </>
                    )}
                </div>
            )}

            {/* ═══ SUBTYPES TAB ═══ */}
            {activeTab === 'subtypes' && (
                <div>
                    <div style={shared.sectionTitle}>REGIME SUBTYPES</div>
                    <div style={{ fontSize: '12px', color: '#5A7080', marginBottom: '12px' }}>
                        Granular regime subtypes detected by clustering. These show WHERE opportunities
                        concentrate beyond the four macro states.
                    </div>
                    {allRegimes?.strategy?.length > 0 ? (
                        allRegimes.strategy.map((r, i) => (
                            <RegimeBar
                                key={i}
                                state={r.state}
                                confidence={r.confidence}
                                recommendation={r.recommendation}
                                isCurrent={regime.state === r.state}
                            />
                        ))
                    ) : (
                        <div style={{ color: colors.textMuted, fontSize: '13px', textAlign: 'center', padding: '20px' }}>
                            {panelDown.all ? 'Regime subtypes unavailable: the request failed.' : 'No regime subtypes detected yet'}
                        </div>
                    )}
                </div>
            )}

            {/* ═══ ANALYSIS TAB ═══ */}
            {activeTab === 'analysis' && (
                <div>
                    <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                        <div style={shared.sectionTitle}>LLM SYNTHESIS</div>
                        <button onClick={loadSynthesis} style={{
                            ...shared.buttonSmall, fontSize: '10px',
                            background: synthLoading ? colors.border : colors.accent,
                        }} disabled={synthLoading}>
                            {synthLoading ? 'ANALYZING...' : 'REGENERATE'}
                        </button>
                    </div>
                    <div style={{ fontSize: '12px', color: '#5A7080', marginBottom: '12px' }}>
                        AI interprets combined regime signals, identifies drivers, momentum, and mispricings.
                    </div>

                    {synthLoading && (
                        <div style={{ ...shared.card, textAlign: 'center', padding: '40px' }}>
                            <div style={{ fontSize: '14px', color: colors.accent }}>Synthesizing regime signals...</div>
                            <div style={{ fontSize: '12px', color: '#5A7080', marginTop: '8px' }}>
                                Querying LLM with {allRegimes?.macro?.length || 0} macro + {allRegimes?.strategy?.length || 0} strategy readings
                            </div>
                        </div>
                    )}

                    {!synthLoading && synthesis?.synthesis && (
                        <div style={{
                            ...shared.card, whiteSpace: 'pre-wrap',
                            fontSize: '13px', color: '#C8D8E8', lineHeight: '1.7',
                            fontFamily: "'IBM Plex Sans', sans-serif",
                        }}>
                            {synthesis.synthesis}
                        </div>
                    )}

                    {!synthLoading && synthesis && !synthesis.synthesis && (
                        <div style={{ ...shared.card, textAlign: 'center', padding: '30px' }}>
                            <div style={{ fontSize: '13px', color: colors.textMuted }}>
                                {synthesis.error || 'LLM not available — start Ollama or llama.cpp to enable synthesis'}
                            </div>
                            {synthesis.regime_summary && (
                                <div style={{ marginTop: '12px', fontSize: '12px', color: '#5A7080',
                                    fontFamily: "'JetBrains Mono', monospace", whiteSpace: 'pre-wrap', textAlign: 'left' }}>
                                    Raw readings:\n{synthesis.regime_summary}
                                </div>
                            )}
                        </div>
                    )}

                    {!synthLoading && !synthesis && (
                        <div style={{ ...shared.card, textAlign: 'center', padding: '30px' }}>
                            <button onClick={loadSynthesis} style={shared.button}>
                                Generate Synthesis
                            </button>
                            <div style={{ fontSize: '12px', color: '#5A7080', marginTop: '10px' }}>
                                Uses LLM to interpret all regime signals as unified market intelligence
                            </div>
                        </div>
                    )}
                </div>
            )}

            {/* ═══ MOVERS TAB ═══ */}
            {activeTab === 'movers' && (
                <div>
                    <div style={shared.sectionTitle}>TOP MOVERS</div>
                    <div style={{ fontSize: '12px', color: '#5A7080', marginBottom: '12px' }}>
                        Features with the biggest recent changes — these are the forces pushing regime readings.
                    </div>
                    {allRegimes?.top_movers?.length > 0 ? (
                        <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: '8px' }}>
                            {allRegimes.top_movers.map((m, i) => (
                                <MoverCard key={i} {...m} />
                            ))}
                        </div>
                    ) : (
                        <div style={{ color: colors.textMuted, fontSize: '13px', textAlign: 'center', padding: '20px' }}>
                            {panelDown.all ? 'Movers unavailable: the request failed.' : 'No significant movers detected'}
                        </div>
                    )}

                    {/* Feature contributions */}
                    {allRegimes?.feature_contributions?.length > 0 && (
                        <>
                            <div style={shared.sectionTitle}>CLUSTERING FEATURE WEIGHTS</div>
                            {allRegimes.feature_contributions.map((f, i) => {
                                const maxImp = allRegimes.feature_contributions[0]?.importance || 1;
                                const pct = Math.abs(f.importance) / maxImp * 100;
                                const barColor = f.importance > 0 ? '#22C55E' : '#EF4444';
                                return (
                                    <div key={i} style={{
                                        display: 'flex', alignItems: 'center', gap: '10px',
                                        padding: '6px 0', borderBottom: '1px solid #1A284044',
                                    }}>
                                        <span title={f.feature} style={{ flex: '0 0 120px', fontSize: '11px',
                                            fontFamily: "'JetBrains Mono', monospace", color: colors.text,
                                            overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap', lineHeight: '1.3' }}>
                                            {f.feature}
                                        </span>
                                        <div style={{ flex: 1, height: '5px', borderRadius: '3px',
                                            background: '#1A2840', overflow: 'hidden' }}>
                                            <div style={{ height: '100%', width: `${pct}%`,
                                                background: barColor, borderRadius: '3px' }} />
                                        </div>
                                        <span style={{ fontSize: '10px', fontFamily: "'JetBrains Mono', monospace",
                                            color: barColor, minWidth: '45px', textAlign: 'right', whiteSpace: 'nowrap', flexShrink: 0 }}>
                                            {f.importance > 0 ? '+' : ''}{f.importance.toFixed(3)}
                                        </span>
                                    </div>
                                );
                            })}
                        </>
                    )}
                </div>
            )}

            {/* ═══ HISTORY TAB ═══ */}
            {activeTab === 'history' && (
                <div>
                    {panelDown.history && (
                        <div data-testid="regime-history-unavailable" style={{ color: colors.yellow, fontSize: '12px', marginBottom: '10px' }}>
                            History unavailable: the request failed.
                        </div>
                    )}
                    {history.length > 0 && (
                        <>
                            <div style={shared.sectionTitle}>90-DAY TIMELINE</div>
                            <div style={{
                                display: 'flex', height: '28px', borderRadius: '6px', overflow: 'hidden',
                                border: '1px solid #1A2840', marginBottom: '4px',
                            }}>
                                {history.map((h, i) => (
                                    <div key={i} style={{
                                        flex: 1, background: stateColors[h.state] || '#5A7080',
                                        opacity: 0.5 + h.confidence * 0.5,
                                    }} title={`${h.date}: ${h.state} (${Math.round(h.confidence * 100)}%)`} />
                                ))}
                            </div>
                            <div style={{ display: 'flex', justifyContent: 'space-between',
                                fontSize: '10px', color: '#5A7080', fontFamily: "'JetBrains Mono', monospace",
                                marginBottom: '16px' }}>
                                <span>{history[0]?.date}</span>
                                <span>{history[history.length - 1]?.date}</span>
                            </div>
                        </>
                    )}

                    <div style={shared.sectionTitle}>TRANSITIONS ({panelDown.transitions ? '-' : transitions.length})</div>
                    {transitions.length > 0 ? (
                        transitions.slice(-15).reverse().map((t, i) => (
                            <div key={i} style={{
                                display: 'flex', justifyContent: 'space-between', alignItems: 'center',
                                padding: '10px 12px', marginBottom: '6px', borderRadius: '8px',
                                background: '#0D1520', border: '1px solid #1A2840',
                            }}>
                                <span style={{ fontSize: '11px', color: '#5A7080',
                                    fontFamily: "'JetBrains Mono', monospace", minWidth: '75px' }}>
                                    {t.date ? formatShortDate(t.date) : ''}
                                </span>
                                <div style={{ display: 'flex', alignItems: 'center', gap: '4px' }}>
                                    <span style={{ fontSize: '11px', fontWeight: 600,
                                        color: stateColors[t.from_state] || '#5A7080',
                                        fontFamily: "'JetBrains Mono', monospace" }}>{t.from_state}</span>
                                    <span style={{ color: '#5A7080', fontSize: '10px' }}>{'\u2192'}</span>
                                    <span style={{ fontSize: '11px', fontWeight: 600,
                                        color: stateColors[t.to_state] || '#5A7080',
                                        fontFamily: "'JetBrains Mono', monospace" }}>{t.to_state}</span>
                                </div>
                                <span style={{ fontSize: '11px', color: '#5A7080',
                                    fontFamily: "'JetBrains Mono', monospace" }}>
                                    {Math.round(t.confidence * 100)}%
                                </span>
                            </div>
                        ))
                    ) : (
                        <div style={{ color: colors.textMuted, fontSize: '13px', textAlign: 'center', padding: '20px' }}>
                            {panelDown.transitions ? 'Transitions unavailable: the request failed.' : 'No transitions detected yet'}
                        </div>
                    )}
                </div>
            )}

            {/* Uncalibrated */}
            {regime.state === 'UNCALIBRATED' && (
                <div style={{
                    ...shared.card, background: '#1A284033', marginTop: '16px',
                    fontSize: '13px', color: '#5A7080', lineHeight: '1.6',
                }}>
                    Regime detection runs daily at 6:00 PM ET after data ingestion.
                    Check System Logs for ingestion status.
                </div>
            )}
            </>
            )}
        </div>
    );
}
