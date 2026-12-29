/**
 * DetailPanel -- Right-side intelligence panel for selected canvas nodes.
 * Slides in from right, 360px wide, full height.
 * Shows rich intelligence detail varying by node type: actor, ticker, signal, event.
 */
import React, { useState, useCallback } from 'react';
import { colors, tokens, shared, glassMorphism } from '../../styles/shared.js';
import { api } from '../../api.js';

const MONO = "'JetBrains Mono', monospace";
const SANS = "'IBM Plex Sans', -apple-system, sans-serif";

const TIER_COLORS = {
    sovereign: '#FFD700',
    regional: '#3B82F6',
    institutional: '#8B5CF6',
    individual: '#06B6D4',
    unknown: colors.textMuted,
};

const DIRECTION_COLORS = {
    bullish: colors.green,
    buy: colors.green,
    long: colors.green,
    bearish: colors.red,
    sell: colors.red,
    short: colors.red,
    neutral: colors.textMuted,
};

const CONFIDENCE_LABELS = {
    confirmed: { color: colors.green, label: 'CONFIRMED' },
    derived: { color: '#3B82F6', label: 'DERIVED' },
    estimated: { color: colors.yellow, label: 'ESTIMATED' },
    rumored: { color: '#F97316', label: 'RUMORED' },
    inferred: { color: '#8B5CF6', label: 'INFERRED' },
};

/* ── Styles ──────────────────────────────────────────────────── */

const S = {
    overlay: {
        position: 'absolute',
        top: 0, right: 0, bottom: 0,
        width: '360px',
        background: colors.card,
        borderLeft: `1px solid ${colors.border}`,
        zIndex: 100,
        display: 'flex',
        flexDirection: 'column',
        transition: 'transform 0.3s cubic-bezier(0.4, 0, 0.2, 1)',
        boxShadow: '-4px 0 24px rgba(0,0,0,0.4)',
        overflow: 'hidden',
    },
    header: {
        ...glassMorphism,
        padding: '16px',
        borderBottom: `1px solid ${colors.border}`,
        flexShrink: 0,
        position: 'relative',
    },
    headerRow: {
        display: 'flex',
        alignItems: 'flex-start',
        justifyContent: 'space-between',
        gap: '8px',
    },
    headerInfo: {
        flex: 1,
        minWidth: 0,
    },
    nodeName: {
        fontSize: '18px',
        fontWeight: 700,
        color: '#E8F0F8',
        fontFamily: SANS,
        marginBottom: '4px',
        wordBreak: 'break-word',
    },
    nodeTitle: {
        fontSize: '12px',
        color: colors.textDim,
        fontFamily: SANS,
        lineHeight: 1.4,
    },
    closeBtn: {
        background: 'none',
        border: 'none',
        color: colors.textMuted,
        cursor: 'pointer',
        fontSize: '18px',
        padding: '2px 6px',
        lineHeight: 1,
        flexShrink: 0,
        borderRadius: tokens.radius.sm,
        transition: `background ${tokens.transition.fast}`,
    },
    body: {
        flex: 1,
        overflowY: 'auto',
        padding: '12px 16px',
        display: 'flex',
        flexDirection: 'column',
        gap: '16px',
        WebkitOverflowScrolling: 'touch',
    },
    section: {
        display: 'flex',
        flexDirection: 'column',
        gap: '6px',
    },
    sectionTitle: {
        fontSize: '10px',
        fontWeight: 700,
        letterSpacing: '1.5px',
        color: colors.accent,
        fontFamily: MONO,
        textTransform: 'uppercase',
    },
    card: {
        background: colors.bg,
        border: `1px solid ${colors.borderSubtle}`,
        borderRadius: tokens.radius.sm,
        padding: '10px 12px',
    },
    row: {
        display: 'flex',
        justifyContent: 'space-between',
        alignItems: 'center',
        padding: '6px 0',
        borderBottom: `1px solid ${colors.borderSubtle}`,
    },
    rowLast: {
        display: 'flex',
        justifyContent: 'space-between',
        alignItems: 'center',
        padding: '6px 0',
    },
    label: {
        fontSize: '12px',
        color: colors.textMuted,
        fontFamily: SANS,
    },
    value: {
        fontSize: '13px',
        color: colors.text,
        fontFamily: MONO,
        fontWeight: 600,
        textAlign: 'right',
        overflowWrap: 'anywhere',
    },
    footer: {
        display: 'flex',
        gap: '6px',
        padding: '12px 16px',
        borderTop: `1px solid ${colors.border}`,
        flexShrink: 0,
        flexWrap: 'wrap',
    },
    actionBtn: {
        flex: '1 1 auto',
        minWidth: '70px',
        background: colors.bg,
        border: `1px solid ${colors.border}`,
        borderRadius: tokens.radius.sm,
        padding: '8px 10px',
        fontSize: '11px',
        fontWeight: 600,
        color: colors.textDim,
        cursor: 'pointer',
        fontFamily: SANS,
        textAlign: 'center',
        transition: `all ${tokens.transition.fast}`,
    },
    actionBtnPrimary: {
        background: colors.accent,
        border: `1px solid ${colors.accent}`,
        color: '#fff',
    },
    badge: (color) => ({
        display: 'inline-flex',
        alignItems: 'center',
        padding: '2px 8px',
        borderRadius: tokens.radius.sm,
        fontSize: '10px',
        fontWeight: 700,
        fontFamily: MONO,
        background: `${color}22`,
        color: color,
        letterSpacing: '0.5px',
        textTransform: 'uppercase',
    }),
    directionBadge: (dir) => {
        const c = DIRECTION_COLORS[dir?.toLowerCase()] || colors.textMuted;
        return {
            display: 'inline-flex',
            alignItems: 'center',
            padding: '2px 8px',
            borderRadius: tokens.radius.sm,
            fontSize: '10px',
            fontWeight: 700,
            fontFamily: MONO,
            background: `${c}22`,
            color: c,
            letterSpacing: '0.5px',
            textTransform: 'uppercase',
        };
    },
    gauge: {
        width: '100%',
        height: '6px',
        background: colors.border,
        borderRadius: '3px',
        overflow: 'hidden',
        marginTop: '4px',
    },
    gaugeFill: (pct, color) => ({
        width: `${Math.max(0, Math.min(100, pct))}%`,
        height: '100%',
        background: color,
        borderRadius: '3px',
        transition: `width ${tokens.transition.normal}`,
    }),
    strengthBar: {
        flex: 1,
        height: '4px',
        background: colors.border,
        borderRadius: '2px',
        overflow: 'hidden',
        maxWidth: '80px',
    },
    strengthFill: (pct) => ({
        width: `${pct}%`,
        height: '100%',
        background: colors.accent,
        borderRadius: '2px',
    }),
    signalItem: {
        display: 'flex',
        alignItems: 'center',
        gap: '8px',
        padding: '6px 8px',
        borderRadius: tokens.radius.sm,
        background: colors.bg,
        border: `1px solid ${colors.borderSubtle}`,
        fontSize: '12px',
        fontFamily: SANS,
    },
    priceRow: {
        display: 'flex',
        alignItems: 'baseline',
        gap: '10px',
    },
    priceLarge: {
        fontSize: '24px',
        fontWeight: 700,
        color: '#E8F0F8',
        fontFamily: MONO,
    },
    priceChange: (positive) => ({
        fontSize: '13px',
        fontWeight: 600,
        fontFamily: MONO,
        color: positive ? colors.green : colors.red,
    }),
    description: {
        fontSize: '13px',
        color: colors.textDim,
        fontFamily: SANS,
        lineHeight: 1.6,
    },
    countdown: {
        fontSize: '12px',
        fontFamily: MONO,
        color: colors.yellow,
        marginTop: '2px',
    },
    emptyText: {
        fontSize: '12px',
        color: colors.textMuted,
        fontFamily: SANS,
        fontStyle: 'italic',
        padding: '4px 0',
    },
};

/* ── Helpers ──────────────────────────────────────────────────── */

function trustColor(score) {
    if (score >= 0.8) return colors.green;
    if (score >= 0.6) return colors.yellow;
    return colors.red;
}

function formatMoney(amount) {
    if (!amount && amount !== 0) return '--';
    const abs = Math.abs(amount);
    if (abs >= 1e9) return `$${(amount / 1e9).toFixed(1)}B`;
    if (abs >= 1e6) return `$${(amount / 1e6).toFixed(1)}M`;
    if (abs >= 1e3) return `$${(amount / 1e3).toFixed(0)}K`;
    return `$${amount.toFixed(0)}`;
}

function timeAgo(dateStr) {
    if (!dateStr) return '';
    const d = new Date(dateStr);
    const now = new Date();
    const diff = now - d;
    const days = Math.floor(diff / 86400000);
    if (days === 0) return 'today';
    if (days === 1) return '1 day ago';
    if (days < 30) return `${days} days ago`;
    if (days < 365) return `${Math.floor(days / 30)}mo ago`;
    return `${Math.floor(days / 365)}y ago`;
}

function countdown(dateStr) {
    if (!dateStr) return null;
    const d = new Date(dateStr);
    const now = new Date();
    const diff = d - now;
    if (diff <= 0) return null;
    const days = Math.floor(diff / 86400000);
    if (days === 0) return 'today';
    if (days === 1) return 'tomorrow';
    return `in ${days} days`;
}

function ConfidenceLabel({ level }) {
    const info = CONFIDENCE_LABELS[level] || { color: colors.textMuted, label: level || 'UNKNOWN' };
    return <span style={S.badge(info.color)}>{info.label}</span>;
}

function titleizeField(key) {
    return String(key || '')
        .replace(/_/g, ' ')
        .replace(/([a-z])([A-Z])/g, '$1 $2')
        .replace(/\b\w/g, (c) => c.toUpperCase());
}

function isPlainValue(value) {
    return ['string', 'number', 'boolean'].includes(typeof value) || value == null;
}

function displayValue(value) {
    if (value == null || value === '') return '--';
    if (typeof value === 'boolean') return value ? 'yes' : 'no';
    if (typeof value === 'number') {
        if (Math.abs(value) <= 1 && value !== 0) return value.toFixed(2);
        return Number.isInteger(value) ? String(value) : value.toFixed(2);
    }
    return String(value);
}

function firstNonEmpty(...values) {
    return values.find((value) => value != null && value !== '');
}

function toList(value) {
    if (!value) return [];
    return Array.isArray(value) ? value : [value];
}

function compactFields(data) {
    const hidden = new Set([
        'id', 'label', 'name', 'nodeType', 'type', 'title', 'subtitle',
        'description', 'text', 'body', 'connections', 'related_actors',
        'relatedActors', 'recent_signals', 'recentSignals', 'evidence',
        'sources', 'links', 'url',
    ]);
    return Object.entries(data || {})
        .filter(([key, value]) => !hidden.has(key) && isPlainValue(value))
        .filter(([, value]) => value != null && value !== '')
        .slice(0, 10);
}

// A generic node's only measured 0-1 number is its trust score. The canvas
// API no longer emits a `confidence` number for signals or edges
// (docs/reference/CONFIDENCE_POLICY.md), so nothing is invented when this is
// null: the gauge is simply not rendered.
function trustValue(data) {
    const raw = firstNonEmpty(data.trust_score, data.trustScore, data.score);
    return typeof raw === 'number' ? Math.max(0, Math.min(1, raw)) : null;
}

function connectionBadge(item) {
    if (!item || typeof item !== 'object') return null;
    if (item.direction) return item.direction;
    if (item.type) return item.type;
    if (item.source_class) return String(item.source_class);
    return null;
}

/* ── Section Components ──────────────────────────────────────── */

function TrustGauge({ score }) {
    // An unscored actor has no trust score. Drawing an empty gauge labelled
    // "0%" would read as a measured worst-case
    // (docs/reference/CONFIDENCE_POLICY.md), so say "unrated" instead.
    if (typeof score !== 'number') {
        return (
            <div style={S.card}>
                <div style={S.rowLast}>
                    <span style={S.label}>Trust Score</span>
                    <span style={S.value}>unrated</span>
                </div>
            </div>
        );
    }
    const pct = score * 100;
    const color = trustColor(score);
    return (
        <div style={S.card}>
            <div style={S.row}>
                <span style={S.label}>Trust Score</span>
                <span style={{ ...S.value, color }}>{pct.toFixed(0)}%</span>
            </div>
            <div style={S.gauge}>
                <div style={S.gaugeFill(pct, color)} />
            </div>
        </div>
    );
}

function ActorDetail({ node }) {
    const data = node.data || {};
    const recentActions = data.recent_actions || data.recentActions || [];
    const wealthFlows = data.wealth_flows || data.wealthFlows || [];
    const connections = (data.connections || []).slice(0, 10);
    const boardSeats = data.board_seats || data.boardSeats || [];
    const positions = data.known_positions || data.knownPositions || [];
    const motivationModel = data.motivation_model || data.motivationModel || null;
    const influenceRank = data.influence_rank || data.influenceRank || null;
    const totalActors = data.total_actors || data.totalActors || null;

    return (
        <>
            <TrustGauge score={data.trust_score ?? data.trustScore ?? null} />

            {influenceRank && (
                <div style={S.card}>
                    <div style={S.rowLast}>
                        <span style={S.label}>Influence Rank</span>
                        <span style={S.value}>
                            #{influenceRank}{totalActors ? ` of ${totalActors}` : ''}
                        </span>
                    </div>
                </div>
            )}

            {/* Recent Actions */}
            <div style={S.section}>
                <div style={S.sectionTitle}>RECENT ACTIONS</div>
                {recentActions.length === 0 && <div style={S.emptyText}>No recent actions</div>}
                {recentActions.slice(0, 8).map((a, i) => (
                    <div key={i} style={S.signalItem}>
                        <span style={S.directionBadge(a.direction)}>{a.direction || '?'}</span>
                        <span style={{ fontSize: '12px', color: colors.text, fontFamily: MONO, fontWeight: 600 }}>
                            {a.ticker || a.target || '--'}
                        </span>
                        <span style={{ fontSize: '11px', color: colors.textMuted, fontFamily: SANS, flex: 1, textAlign: 'right' }}>
                            {a.type || ''}
                        </span>
                        <span style={{ fontSize: '10px', color: colors.textMuted, fontFamily: MONO }}>
                            {timeAgo(a.date)}
                        </span>
                    </div>
                ))}
            </div>

            {/* Wealth Flows */}
            <div style={S.section}>
                <div style={S.sectionTitle}>WEALTH FLOWS</div>
                {wealthFlows.length === 0 && <div style={S.emptyText}>No wealth flow data</div>}
                {wealthFlows.slice(0, 6).map((f, i) => (
                    <div key={i} style={S.card}>
                        <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                            <span style={{ fontSize: '12px', color: colors.text, fontFamily: SANS }}>
                                {f.direction === 'in' ? '\u2192' : '\u2190'} {f.counterparty || f.description || '--'}
                            </span>
                            <span style={{
                                fontSize: '13px', fontFamily: MONO, fontWeight: 600,
                                color: f.direction === 'in' ? colors.green : colors.red,
                            }}>
                                {formatMoney(f.amount)}
                            </span>
                        </div>
                        {f.source_class && f.source_class !== 'unknown' && (
                            <div style={{ marginTop: '4px' }}>
                                <ConfidenceLabel level={f.source_class} />
                            </div>
                        )}
                    </div>
                ))}
            </div>

            {/* Connections */}
            <div style={S.section}>
                <div style={S.sectionTitle}>CONNECTIONS</div>
                {connections.length === 0 && <div style={S.emptyText}>No connections loaded</div>}
                {connections.map((c, i) => (
                    <div key={i} style={{ display: 'flex', alignItems: 'center', gap: '8px', padding: '4px 0' }}>
                        <span style={{ fontSize: '12px', color: colors.text, fontFamily: SANS, flex: 1, minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                            {c.name || c.target || '--'}
                        </span>
                        <div style={S.strengthBar}>
                            <div style={S.strengthFill((c.strength || c.weight || 0) * 100)} />
                        </div>
                        <span style={{ fontSize: '10px', color: colors.textMuted, fontFamily: MONO, width: '28px', textAlign: 'right' }}>
                            {((c.strength || c.weight || 0) * 100).toFixed(0)}
                        </span>
                    </div>
                ))}
            </div>

            {/* Board Seats */}
            {boardSeats.length > 0 && (
                <div style={S.section}>
                    <div style={S.sectionTitle}>BOARD SEATS</div>
                    {boardSeats.map((b, i) => (
                        <div key={i} style={{ fontSize: '12px', color: colors.text, fontFamily: SANS, padding: '3px 0' }}>
                            {typeof b === 'string' ? b : b.company || b.name || '--'}
                        </div>
                    ))}
                </div>
            )}

            {/* Known Positions */}
            {positions.length > 0 && (
                <div style={S.section}>
                    <div style={S.sectionTitle}>KNOWN POSITIONS</div>
                    <div style={{ display: 'flex', flexWrap: 'wrap', gap: '4px' }}>
                        {positions.map((p, i) => (
                            <span key={i} style={S.directionBadge(p.direction || p.side)}>
                                {p.ticker || p.symbol || '--'} {p.direction || p.side || ''}
                            </span>
                        ))}
                    </div>
                </div>
            )}

            {/* Motivation */}
            {motivationModel && (
                <div style={S.section}>
                    <div style={S.sectionTitle}>MOTIVATION MODEL</div>
                    <span style={S.badge(colors.accent)}>
                        {typeof motivationModel === 'string' ? motivationModel : motivationModel.tag || 'classified'}
                    </span>
                </div>
            )}
        </>
    );
}

// ── Conviction card ──────────────────────────────────────────────────────
// Runs the full decision stack for a ticker on demand (oracle → red team →
// provenance with layer/evidence coverage → base rates → stress → Kelly
// ticket) and shows the verdict *and why*. This is the prediction engine's
// answer surfaced where the operator is looking (LEVER-PACKAGE.md §7,
// Sprint 2). The call is synchronous on the server and can take seconds,
// so it is never fired automatically.

const HORIZON_CHOICES = [7, 30, 90, 180];

export const VERDICT_COLORS = {
    high: colors.green,
    medium: colors.yellow,
    low: colors.text,
    no_trade: colors.red,
};

export function tickerFromNode(node) {
    const data = node?.data || {};
    const raw = data.ticker || node?.ticker || node?.label || node?.name || node?.id || '';
    return String(raw).replace(/^t:/, '').trim().toUpperCase();
}

export function summarizeDecision(decision) {
    if (!decision) return null;
    const prov = decision.provenance_report || null;
    const ticket = decision.trade_ticket || null;
    const verdict = decision.unified_verdict || prov?.verdict || 'no_trade';
    const layersPresent = prov?.layers_present;
    const layersTotal = prov?.layers_total;
    return {
        verdict,
        reason: prov?.verdict_reason || (decision.verdict_reasons || [])[0] || '',
        reasons: decision.verdict_reasons || [],
        confidence: prov?.confidence ?? decision.prediction?.confidence ?? null,
        aggregate: prov?.aggregate_conviction ?? null,
        layersPresent: layersPresent ?? null,
        layersTotal: layersTotal ?? null,
        evidenceCoverage: prov?.evidence_coverage ?? null,
        direction: prov?.direction || decision.prediction?.direction || '',
        evidence: (prov?.signal_evidence || [])
            .slice()
            .sort((a, b) => (b.shapley_weight || 0) - (a.shapley_weight || 0))
            .slice(0, 4),
        kellyPct: ticket?.kelly_size_pct ?? ticket?.kelly_fraction ?? null,
        stageErrors: Object.keys(decision.stage_errors || {}),
        horizonDays: decision.horizon_days ?? null,
        lean: decision.lean || null,
        ticketStatus: decision.ticket_status || null,
    };
}

const LEAN_LABELS = {
    up: { label: 'Leans up', color: colors.green },
    down: { label: 'Leans down', color: colors.red },
    unknown: { label: 'Lean unknown', color: colors.textMuted },
};

const LEAN_STATUS_LABELS = { partial: 'partial', no_known_gaps: 'no known gaps' };

// The server counts the directions of the heaviest votes only, up to ten, so
// the counts say which models they cover when that isn't all of them.
export function modelCounts({ up, down, neutral, total } = {}) {
    if (total == null) return 'unknown';
    const counted = up + down + neutral;
    return counted < total
        ? `${up} up, ${down} down of the ${counted} heaviest (${total} in all)`
        : `${up} up, ${down} down of ${total}`;
}

// Two answers the verdict folds into one: which way GRID leans, and whether
// it issued a ticket. Whatever the server sends as null reads "unknown".
export function LeanAndTicket({ lean, ticketStatus }) {
    if (!lean || !ticketStatus) return null;
    const { label, color } = LEAN_LABELS[lean.direction] || LEAN_LABELS.unknown;
    const support = lean.raw_signed_support;
    const gaps = [
        ['checks', lean.missing?.checks],
        ['layers', lean.missing?.layers],
        ['signed receipts for', lean.missing?.receipts],
    ].filter(([, names]) => names?.length);
    const allowed = ticketStatus.ticket_allowed === true;
    const rows = [
        ['Raw support (-1 to 1, not a probability)',
            support != null ? `${support > 0 ? '+' : ''}${support.toFixed(2)}` : 'unknown'],
        ['Models', modelCounts(lean.models || undefined)],
        ['Calibrated probability',
            lean.base_probability != null ? `${(lean.base_probability * 100).toFixed(0)}%` : 'unknown'],
        ['Input age', lean.input_age_hours != null ? `${lean.input_age_hours.toFixed(1)}h` : 'unknown'],
    ];
    return (
        <div data-testid="lean-and-ticket" style={{ marginBottom: '10px' }}>
            <div style={{ display: 'flex', gap: '8px', alignItems: 'center' }}>
                <span style={{ ...S.badge(color), fontWeight: 700 }}>{label}</span>
                {LEAN_STATUS_LABELS[lean.status] && (
                    <span style={S.badge(colors.textMuted)}>{LEAN_STATUS_LABELS[lean.status]}</span>
                )}
                <span style={{ ...S.badge(allowed ? colors.green : colors.red), fontWeight: 700 }}>
                    {allowed ? 'Ticket issued' : 'No ticket'}
                </span>
            </div>
            {!allowed && ticketStatus.reason && (
                <div style={{ fontSize: '12px', color: colors.text, fontFamily: SANS, marginTop: '6px' }}>
                    {ticketStatus.reason}
                </div>
            )}
            {rows.map(([name, value]) => (
                <div key={name} style={S.row}>
                    <span style={S.label}>{name}</span>
                    <span style={S.value}>{value}</span>
                </div>
            ))}
            {gaps.map(([name, names]) => (
                <div key={name} style={S.emptyText}>Missing {name}: {names.join(', ')}</div>
            ))}
        </div>
    );
}

export function ConvictionCard({ ticker, fetchDecision }) {
    const [horizon, setHorizon] = useState(30);
    const [state, setState] = useState({ status: 'idle', decision: null, error: null });
    const fetcher = fetchDecision || ((t, opts) => api.getConvictionDecision(t, opts));

    const run = useCallback(async () => {
        if (!ticker) return;
        setState({ status: 'loading', decision: null, error: null });
        try {
            const decision = await fetcher(ticker, { horizonDays: horizon });
            setState({ status: 'done', decision, error: null });
        } catch (err) {
            setState({ status: 'error', decision: null, error: err?.message || 'conviction stack failed' });
        }
    }, [ticker, horizon, fetcher]);

    const summary = summarizeDecision(state.decision);
    const verdictColor = summary ? (VERDICT_COLORS[summary.verdict] || colors.textMuted) : colors.textMuted;

    return (
        <div style={S.section} data-testid="conviction-card">
            <div style={S.sectionTitle}>CONVICTION</div>
            <div style={S.card}>
                <div style={{ display: 'flex', gap: '6px', alignItems: 'center', flexWrap: 'wrap' }}>
                    {HORIZON_CHOICES.map((h) => (
                        <button
                            key={h}
                            type="button"
                            onClick={() => setHorizon(h)}
                            aria-pressed={horizon === h}
                            style={{
                                ...S.badge(horizon === h ? colors.accent : colors.textMuted),
                                cursor: 'pointer',
                                border: 'none',
                            }}
                        >
                            {h}d
                        </button>
                    ))}
                    <button
                        type="button"
                        onClick={run}
                        disabled={state.status === 'loading' || !ticker}
                        style={{
                            ...S.badge(colors.accent),
                            marginLeft: 'auto',
                            cursor: state.status === 'loading' ? 'wait' : 'pointer',
                            border: 'none',
                        }}
                    >
                        {state.status === 'loading' ? 'Running…' : 'Run stack'}
                    </button>
                </div>

                {state.status === 'idle' && (
                    <div style={{ ...S.emptyText, marginTop: '8px' }}>
                        Runs the full decision stack for {ticker || 'this ticker'} at the chosen horizon.
                    </div>
                )}
                {state.status === 'error' && (
                    <div style={{ ...S.emptyText, marginTop: '8px', color: colors.red }}>{state.error}</div>
                )}
                {summary && (
                    <div style={{ marginTop: '10px' }} data-testid="conviction-result">
                        <LeanAndTicket lean={summary.lean} ticketStatus={summary.ticketStatus} />
                        <div style={{ display: 'flex', gap: '8px', alignItems: 'center' }}>
                            <span style={{ ...S.badge(verdictColor), fontWeight: 700 }}>
                                {String(summary.verdict).toUpperCase().replace('_', ' ')}
                            </span>
                            {summary.direction && <span style={S.directionBadge(summary.direction)}>{summary.direction}</span>}
                            {summary.horizonDays != null && (
                                <span style={{ fontSize: '10px', color: colors.textMuted, fontFamily: MONO }}>{summary.horizonDays}d</span>
                            )}
                        </div>
                        {summary.reason && (
                            <div style={{ fontSize: '12px', color: colors.text, fontFamily: SANS, marginTop: '6px' }}>
                                {summary.reason}
                            </div>
                        )}
                        <div style={S.row}>
                            <span style={S.label}>Confidence</span>
                            <span style={S.value}>{summary.confidence != null ? `${(summary.confidence * 100).toFixed(0)}%` : '--'}</span>
                        </div>
                        <div style={S.row}>
                            <span style={S.label}>Aggregate conviction</span>
                            <span style={S.value}>{summary.aggregate != null ? summary.aggregate.toFixed(2) : '--'}</span>
                        </div>
                        <div style={S.row}>
                            <span style={S.label}>Layers computed</span>
                            <span style={S.value}>
                                {summary.layersPresent != null && summary.layersTotal != null
                                    ? `${summary.layersPresent}/${summary.layersTotal}`
                                    : '--'}
                            </span>
                        </div>
                        <div style={summary.kellyPct != null ? S.row : S.rowLast}>
                            <span style={S.label}>Calibrated evidence</span>
                            <span style={S.value}>
                                {summary.evidenceCoverage != null ? `${(summary.evidenceCoverage * 100).toFixed(0)}%` : '--'}
                            </span>
                        </div>
                        {summary.kellyPct != null && (
                            <div style={S.rowLast}>
                                <span style={S.label}>Kelly size</span>
                                <span style={S.value}>{`${(Number(summary.kellyPct) * 100).toFixed(1)}%`}</span>
                            </div>
                        )}
                        {summary.evidence.length > 0 && (
                            <div style={{ marginTop: '8px' }}>
                                {summary.evidence.map((ev, i) => (
                                    <div key={i} style={S.signalItem}>
                                        <span style={{ fontSize: '12px', color: colors.text, fontFamily: SANS, flex: 1 }}>
                                            {ev.signal_source}
                                        </span>
                                        <span style={S.badge(colors.accent)}>{ev.classification}</span>
                                        <span style={{ fontSize: '10px', color: colors.textMuted, fontFamily: MONO }}>
                                            {ev.shapley_weight != null ? `${(ev.shapley_weight * 100).toFixed(0)}%` : ''}
                                        </span>
                                    </div>
                                ))}
                            </div>
                        )}
                        {summary.stageErrors.length > 0 && (
                            <div style={{ ...S.emptyText, marginTop: '6px' }}>
                                Partial: {summary.stageErrors.join(', ')} unavailable
                            </div>
                        )}
                    </div>
                )}
            </div>
        </div>
    );
}

function TickerDetail({ node }) {
    const data = node.data || {};
    const price = data.price || data.current_price || null;
    const change = data.change || data.pct_change || data.pct_1d || null;
    const sector = data.sector || null;
    const relatedActors = data.related_actors || data.relatedActors || [];
    const recentSignals = data.recent_signals || data.recentSignals || [];
    const options = data.options || {};
    const catalysts = data.catalysts || data.upcoming_events || [];

    return (
        <>
            {/* Price */}
            {price != null && (
                <div style={S.card}>
                    <div style={S.priceRow}>
                        <span style={S.priceLarge}>${typeof price === 'number' ? price.toFixed(2) : price}</span>
                        {change != null && (
                            <span style={S.priceChange(change >= 0)}>
                                {change >= 0 ? '+' : ''}{typeof change === 'number' ? change.toFixed(2) : change}%
                            </span>
                        )}
                    </div>
                    {sector && (
                        <div style={{ marginTop: '6px' }}>
                            <span style={S.badge(colors.accent)}>{sector}</span>
                        </div>
                    )}
                </div>
            )}

            {/* Conviction — the prediction engine's verdict for this ticker */}
            <ConvictionCard ticker={tickerFromNode(node)} />

            {/* Related Actors */}
            <div style={S.section}>
                <div style={S.sectionTitle}>RELATED ACTORS</div>
                {relatedActors.length === 0 && <div style={S.emptyText}>No related actors</div>}
                {relatedActors.slice(0, 8).map((a, i) => (
                    <div key={i} style={S.signalItem}>
                        <span style={{ fontSize: '12px', color: colors.text, fontFamily: SANS, flex: 1 }}>
                            {a.name || a.actor || '--'}
                        </span>
                        {a.signal_type && (
                            <span style={S.badge(colors.accent)}>{a.signal_type}</span>
                        )}
                    </div>
                ))}
            </div>

            {/* Recent Signals */}
            <div style={S.section}>
                <div style={S.sectionTitle}>RECENT SIGNALS</div>
                {recentSignals.length === 0 && <div style={S.emptyText}>No recent signals</div>}
                {recentSignals
                    // signal_data.confidence is the row's own provenance
                    // column (a label or a number). Unknown sorts last.
                    .sort((a, b) => (
                        (typeof b.confidence === 'number' ? b.confidence : -1)
                        - (typeof a.confidence === 'number' ? a.confidence : -1)
                    ))
                    .slice(0, 8)
                    .map((s, i) => (
                        <div key={i} style={S.signalItem}>
                            <span style={S.directionBadge(s.direction)}>{s.direction || '?'}</span>
                            <span style={{ fontSize: '12px', color: colors.text, fontFamily: SANS, flex: 1 }}>
                                {s.source || s.type || '--'}
                            </span>
                            <span style={{ fontSize: '10px', color: colors.textMuted, fontFamily: MONO }}>
                                {typeof s.confidence === 'number'
                                    ? `${(s.confidence * 100).toFixed(0)}%`
                                    : (s.confidence || '')}
                            </span>
                        </div>
                    ))}
            </div>

            {/* Options */}
            {(options.gamma != null || options.iv_percentile != null || options.put_call_ratio != null) && (
                <div style={S.section}>
                    <div style={S.sectionTitle}>OPTIONS</div>
                    <div style={S.card}>
                        {options.gamma != null && (
                            <div style={S.row}>
                                <span style={S.label}>GEX</span>
                                <span style={S.value}>{typeof options.gamma === 'number' ? options.gamma.toFixed(2) : options.gamma}</span>
                            </div>
                        )}
                        {options.iv_percentile != null && (
                            <div style={S.row}>
                                <span style={S.label}>IV Percentile</span>
                                <span style={S.value}>{typeof options.iv_percentile === 'number' ? `${options.iv_percentile.toFixed(0)}%` : options.iv_percentile}</span>
                            </div>
                        )}
                        {options.put_call_ratio != null && (
                            <div style={S.rowLast}>
                                <span style={S.label}>Put/Call Ratio</span>
                                <span style={S.value}>{typeof options.put_call_ratio === 'number' ? options.put_call_ratio.toFixed(2) : options.put_call_ratio}</span>
                            </div>
                        )}
                    </div>
                </div>
            )}

            {/* Catalysts */}
            <div style={S.section}>
                <div style={S.sectionTitle}>CATALYSTS</div>
                {catalysts.length === 0 && <div style={S.emptyText}>No upcoming catalysts</div>}
                {catalysts.slice(0, 6).map((c, i) => {
                    const cd = countdown(c.date);
                    return (
                        <div key={i} style={S.card}>
                            <div style={{ fontSize: '12px', color: colors.text, fontFamily: SANS, fontWeight: 600 }}>
                                {c.name || c.event || c.title || '--'}
                            </div>
                            <div style={{ display: 'flex', gap: '8px', marginTop: '4px', alignItems: 'center' }}>
                                <span style={{ fontSize: '10px', color: colors.textMuted, fontFamily: MONO }}>
                                    {c.date || ''}
                                </span>
                                {cd && <span style={S.countdown}>{cd}</span>}
                                {c.category && <span style={S.badge(colors.accent)}>{c.category}</span>}
                            </div>
                        </div>
                    );
                })}
            </div>
        </>
    );
}

function SignalDetail({ node }) {
    const data = node.data || {};
    const sourceClass = data.source_class || null;
    const sourceType = data.source_type || data.sourceType || data.source || '';
    const direction = data.direction || '';
    const actor = data.actor || data.actor_name || '';
    const date = data.date || data.signal_date || '';
    const description = data.description || data.text || '';
    const hitRate = data.source_accuracy || data.sourceAccuracy || data.hit_rate || null;

    return (
        <>
            {/* Provenance class of the underlying row (never a number) */}
            <div style={S.card}>
                <div style={S.rowLast}>
                    <span style={S.label}>Source class</span>
                    <span style={S.value}>{sourceClass || 'unknown'}</span>
                </div>
            </div>

            {/* Meta */}
            <div style={S.card}>
                {actor && (
                    <div style={S.row}>
                        <span style={S.label}>Actor</span>
                        <span style={S.value}>{actor}</span>
                    </div>
                )}
                <div style={S.row}>
                    <span style={S.label}>Date</span>
                    <span style={S.value}>{date || '--'}</span>
                </div>
                <div style={S.rowLast}>
                    <span style={S.label}>Age</span>
                    <span style={{ ...S.value, color: colors.textDim }}>{timeAgo(date) || '--'}</span>
                </div>
            </div>

            {/* Description */}
            {description && (
                <div style={S.section}>
                    <div style={S.sectionTitle}>DESCRIPTION</div>
                    <div style={S.description}>{description}</div>
                </div>
            )}

            {/* Source Accuracy */}
            {hitRate != null && (
                <div style={S.section}>
                    <div style={S.sectionTitle}>SOURCE ACCURACY</div>
                    <div style={S.card}>
                        <div style={S.row}>
                            <span style={S.label}>Historical Hit Rate</span>
                            <span style={{ ...S.value, color: trustColor(hitRate) }}>
                                {(hitRate * 100).toFixed(0)}%
                            </span>
                        </div>
                        <div style={S.gauge}>
                            <div style={S.gaugeFill(hitRate * 100, trustColor(hitRate))} />
                        </div>
                    </div>
                </div>
            )}
        </>
    );
}

function EventDetail({ node }) {
    const data = node.data || {};
    const category = data.category || data.type || '';
    const eventName = data.name || data.title || data.event || '';
    const date = data.date || data.event_date || '';
    const description = data.description || data.text || '';
    const relatedActors = data.related_actors || data.relatedActors || [];
    const impact = data.impact || data.impact_assessment || null;
    const cd = countdown(date);

    return (
        <>
            {/* Date + Countdown */}
            <div style={S.card}>
                <div style={S.row}>
                    <span style={S.label}>Date</span>
                    <span style={S.value}>{date || '--'}</span>
                </div>
                {cd && (
                    <div style={S.rowLast}>
                        <span style={S.label}>Countdown</span>
                        <span style={S.countdown}>{cd}</span>
                    </div>
                )}
                {!cd && date && (
                    <div style={S.rowLast}>
                        <span style={S.label}>Age</span>
                        <span style={{ ...S.value, color: colors.textDim }}>{timeAgo(date)}</span>
                    </div>
                )}
            </div>

            {/* Description */}
            {description && (
                <div style={S.section}>
                    <div style={S.sectionTitle}>DESCRIPTION</div>
                    <div style={S.description}>{description}</div>
                </div>
            )}

            {/* Related Actors */}
            <div style={S.section}>
                <div style={S.sectionTitle}>RELATED ACTORS</div>
                {relatedActors.length === 0 && <div style={S.emptyText}>No related actors</div>}
                {relatedActors.slice(0, 8).map((a, i) => (
                    <div key={i} style={S.signalItem}>
                        <span style={{ fontSize: '12px', color: colors.text, fontFamily: SANS }}>
                            {typeof a === 'string' ? a : a.name || a.actor || '--'}
                        </span>
                    </div>
                ))}
            </div>

            {/* Impact Assessment */}
            {impact && (
                <div style={S.section}>
                    <div style={S.sectionTitle}>IMPACT ASSESSMENT</div>
                    <div style={S.card}>
                        {typeof impact === 'string' ? (
                            <div style={S.description}>{impact}</div>
                        ) : (
                            <>
                                {impact.severity && (
                                    <div style={S.row}>
                                        <span style={S.label}>Severity</span>
                                        <span style={S.badge(
                                            impact.severity === 'high' ? colors.red :
                                            impact.severity === 'medium' ? colors.yellow : colors.accent
                                        )}>
                                            {impact.severity}
                                        </span>
                                    </div>
                                )}
                                {impact.description && (
                                    <div style={{ ...S.description, marginTop: '6px' }}>{impact.description}</div>
                                )}
                            </>
                        )}
                    </div>
                </div>
            )}
        </>
    );
}

function GenericIntelligenceDetail({ node }) {
    const data = node.data || {};
    const description = firstNonEmpty(
        data.description,
        data.text,
        data.body,
        data.summary,
        node.description,
    );
    const trust = trustValue(data);
    const date = firstNonEmpty(data.date, data.created_at, data.updated_at, data.signal_date, data.event_date);
    const ticker = firstNonEmpty(data.ticker, data.symbol);
    const source = firstNonEmpty(data.source_type, data.sourceType, data.source, data.provider);
    const fields = compactFields(data);
    const connections = [
        ...toList(data.connections),
        ...toList(data.related_actors || data.relatedActors),
        ...toList(data.recent_signals || data.recentSignals),
        ...toList(data.evidence),
        ...toList(data.sources),
    ].filter(Boolean).slice(0, 8);

    return (
        <>
            <div style={S.card}>
                <div style={S.row}>
                    <span style={S.label}>Node Type</span>
                    <span style={S.value}>{node.type || data.nodeType || 'node'}</span>
                </div>
                {ticker && (
                    <div style={S.row}>
                        <span style={S.label}>Ticker</span>
                        <span style={S.value}>{ticker}</span>
                    </div>
                )}
                {source && (
                    <div style={S.row}>
                        <span style={S.label}>Source</span>
                        <span style={S.value}>{source}</span>
                    </div>
                )}
                <div style={S.rowLast}>
                    <span style={S.label}>Record</span>
                    <span style={S.value}>{node.id || data.id || '--'}</span>
                </div>
            </div>

            {trust != null && (
                <div style={S.card}>
                    <div style={S.row}>
                        <span style={S.label}>Trust score</span>
                        <span style={{ ...S.value, color: trustColor(trust) }}>
                            {(trust * 100).toFixed(0)}%
                        </span>
                    </div>
                    <div style={S.gauge}>
                        <div style={S.gaugeFill(trust * 100, trustColor(trust))} />
                    </div>
                </div>
            )}

            {date && (
                <div style={S.card}>
                    <div style={S.row}>
                        <span style={S.label}>Timestamp</span>
                        <span style={S.value}>{date}</span>
                    </div>
                    <div style={S.rowLast}>
                        <span style={S.label}>Age</span>
                        <span style={{ ...S.value, color: colors.textDim }}>{timeAgo(date) || '--'}</span>
                    </div>
                </div>
            )}

            {description && (
                <div style={S.section}>
                    <div style={S.sectionTitle}>INTELLIGENCE</div>
                    <div style={S.description}>{description}</div>
                </div>
            )}

            <div style={S.section}>
                <div style={S.sectionTitle}>CONNECTED CONTEXT</div>
                {connections.length === 0 && <div style={S.emptyText}>Expand this node to load connected context</div>}
                {connections.map((item, i) => (
                    <div key={i} style={S.signalItem}>
                        <span style={{ fontSize: '12px', color: colors.text, fontFamily: SANS, flex: 1, minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                            {typeof item === 'string'
                                ? item
                                : item.name || item.label || item.actor || item.ticker || item.description || item.title || '--'}
                        </span>
                        {connectionBadge(item) && (
                            <span style={S.badge(colors.textMuted)}>
                                {connectionBadge(item)}
                            </span>
                        )}
                    </div>
                ))}
            </div>

            {fields.length > 0 && (
                <div style={S.section}>
                    <div style={S.sectionTitle}>KEY FIELDS</div>
                    <div style={S.card}>
                        {fields.map(([key, value], i) => (
                            <div key={key} style={i === fields.length - 1 ? S.rowLast : S.row}>
                                <span style={S.label}>{titleizeField(key)}</span>
                                <span style={S.value}>{displayValue(value)}</span>
                            </div>
                        ))}
                    </div>
                </div>
            )}
        </>
    );
}

/* ── Main Component ──────────────────────────────────────────── */

export default function DetailPanel({ node, onClose, onExpand, onInvestigate, onHide, onPin }) {
    if (!node) return null;

    const nodeType = node.type || node.nodeType || 'actor';
    const nodeName = node.label || node.name || node.id || 'Unknown';
    const nodeTitle = node.title || node.subtitle || '';
    const tier = node.tier || node.data?.tier || '';
    const tierColor = TIER_COLORS[tier] || TIER_COLORS.unknown;
    const sourceType = node.data?.source_type || node.data?.sourceType || nodeType;
    const direction = node.data?.direction || '';
    const category = node.data?.category || node.data?.type || '';
    const hasSpecializedDetail = ['actor', 'ticker', 'signal', 'event'].includes(nodeType);

    const handleBtnHover = useCallback((e, enter) => {
        if (enter) {
            e.currentTarget.style.borderColor = colors.accent;
            e.currentTarget.style.color = colors.text;
        } else {
            e.currentTarget.style.borderColor = colors.border;
            e.currentTarget.style.color = colors.textDim;
        }
    }, []);

    return (
        <div
            style={S.overlay}
            onClick={(e) => e.stopPropagation()}
        >
            {/* Header */}
            <div style={S.header}>
                <div style={S.headerRow}>
                    <div style={S.headerInfo}>
                        <div style={{ display: 'flex', gap: '6px', marginBottom: '6px', flexWrap: 'wrap' }}>
                            {/* Type badge */}
                            <span style={S.badge(
                                nodeType === 'actor' ? tierColor :
                                nodeType === 'ticker' ? colors.accent :
                                nodeType === 'signal' ? '#8B5CF6' :
                                nodeType === 'event' ? colors.yellow :
                                colors.textMuted
                            )}>
                                {nodeType === 'actor' ? (tier || 'actor') : nodeType}
                            </span>
                            {/* Direction badge for signals */}
                            {direction && <span style={S.directionBadge(direction)}>{direction}</span>}
                            {/* Source type badge for signals */}
                            {nodeType === 'signal' && sourceType && sourceType !== 'signal' && (
                                <span style={S.badge(colors.textMuted)}>{sourceType}</span>
                            )}
                            {/* Category badge */}
                            {category && (
                                <span style={S.badge(colors.yellow)}>{category}</span>
                            )}
                        </div>
                        <div style={S.nodeName}>{nodeName}</div>
                        {nodeTitle && <div style={S.nodeTitle}>{nodeTitle}</div>}
                    </div>
                    <button
                        style={S.closeBtn}
                        onClick={onClose}
                        onMouseEnter={(e) => { e.currentTarget.style.background = colors.cardHover; }}
                        onMouseLeave={(e) => { e.currentTarget.style.background = 'none'; }}
                        title="Close"
                    >
                        &times;
                    </button>
                </div>
            </div>

            {/* Body */}
            <div style={S.body}>
                {nodeType === 'actor' && <ActorDetail node={node} />}
                {nodeType === 'ticker' && <TickerDetail node={node} />}
                {nodeType === 'signal' && <SignalDetail node={node} />}
                {nodeType === 'event' && <EventDetail node={node} />}
                {!hasSpecializedDetail && <GenericIntelligenceDetail node={node} />}
            </div>

            {/* Footer Actions */}
            <div style={S.footer}>
                <button
                    style={{ ...S.actionBtn, ...S.actionBtnPrimary }}
                    onClick={() => onExpand?.(node)}
                    title="Add connected nodes to canvas"
                >
                    Expand
                </button>
                <button
                    style={S.actionBtn}
                    onClick={() => onInvestigate?.(node)}
                    onMouseEnter={(e) => handleBtnHover(e, true)}
                    onMouseLeave={(e) => handleBtnHover(e, false)}
                    title="Open investigation thread"
                >
                    Investigate
                </button>
                <button
                    style={S.actionBtn}
                    onClick={() => onHide?.(node)}
                    onMouseEnter={(e) => handleBtnHover(e, true)}
                    onMouseLeave={(e) => handleBtnHover(e, false)}
                    title="Remove from canvas"
                >
                    Hide
                </button>
                <button
                    style={S.actionBtn}
                    onClick={() => onPin?.(node)}
                    onMouseEnter={(e) => handleBtnHover(e, true)}
                    onMouseLeave={(e) => handleBtnHover(e, false)}
                    title="Lock position"
                >
                    Pin
                </button>
            </div>
        </div>
    );
}
