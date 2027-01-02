/**
 * ResearchCards — the D1 research cards, read-only (GRID #1131, item 7).
 *
 * Shows what GET /api/v1/research/cards serves from the hash-checked card record: each event's evidence, what must
 * hold, what contradicts it, and why it was withheld. A card is not a trade idea: nothing here ranks, scores or
 * recommends, and a value the record does not have is named as missing.
 */

import React, { useEffect, useState } from 'react';
import { api } from '../api.js';
import useStore from '../store.js';
import { useAsyncData } from '../hooks/useAsyncData.js';
import ErrorState from '../components/ErrorState.jsx';
import EmptyState from '../components/EmptyState.jsx';
import { colors, tokens, shared } from '../styles/shared.js';

const PAGE = 25;

const TABS = [
    { id: 'cards', label: 'Cards', query: { kind: 'CARD' } },
    { id: 'withheld', label: 'Withheld', query: { kind: 'ABSTENTION' } },
    { id: 'contradicted', label: 'Contradicted', query: { contradicted: true } },
    { id: 'all', label: 'All', query: {} },
];

const FAMILY = { 'D1-F1': 'Earnings release', 'D1-F2': 'Deal or material agreement', OTHER: 'Other 8-K' };

const REASON = {
    NO_VISIBLE_VERSION: 'No version of the filing was proven visible by the cutoff',
    REVISED_INPUT: 'More than one version of the filing was visible',
    NOT_AN_8K: 'Not an original 8-K',
    NOT_A_D1_FAMILY: 'Not an earnings, deal or agreement filing',
    NOT_DECIDED_BY_CUTOFF: 'Not decided yet when the cards were written',
    NO_SECURITY_AT_D: 'No single listed stock could be linked to the filer',
    NOT_READ_AT_D: 'Outside the stock universe, or an input was not proven in time',
    SECURITY_LINKS_DISAGREE: 'The links to a stock disagree',
    MOVE_NOT_REPRODUCED: 'The first-day move could not be reproduced',
};

const STEP = {
    FILING_VISIBLE: 'Filing was public in time',
    D1_FAMILY: 'Filing is of a kind this test covers',
    SECURITY_AT_D: 'Filing is linked to one listed stock',
    DAY0_MOVE_AT_D: 'First-day move is reproducible',
};

const AGAINST = {
    ...REASON,
    EVENT_TIME_LINKS_DISAGREE: 'The sources disagree on when the event happened',
    AN_8K_A_MAY_AMEND_IT: 'A later amendment (8-K/A) may change this filing',
};

const STATE = {
    CONFIRMED: ['confirmed', colors.green], BROKEN: ['broken', colors.red], PENDING: ['pending', colors.yellow],
    TRIGGERED: ['happened', colors.red], NOT_TRIGGERED: ['has not happened', colors.green],
    NOT_CHECKED: ['not checked', colors.yellow],
};

const say = (map, code) => map[code] || code || 'not stated';

function when(iso) {
    const t = iso ? new Date(iso) : null;
    if (!t || Number.isNaN(t.getTime())) return 'not stated';
    return `${t.toLocaleString('en-US', {
        timeZone: 'America/New_York', year: 'numeric', month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit',
    })} ET`;
}

function elapsed(us) {
    if (typeof us !== 'number' || !Number.isFinite(us)) return 'not measured';
    const s = us / 1e6;
    if (s < 90) return `${Math.round(s)} s`;
    if (s < 5400) return `${Math.round(s / 60)} min`;
    return `${(s / 3600).toFixed(1)} h`;
}

/** The first-day move, or why there is none. Never a zero in place of a missing value. */
export function moveText(moved) {
    const x = moved?.value === null || moved?.value === undefined || moved.value === '' ? NaN : Number(moved.value);
    if (moved?.state !== 'READ' || !Number.isFinite(x)) return 'not read';
    return `${x > 0 ? '+' : ''}${(x * 100).toFixed(2)}%`;
}

/** Only an https link to sec.gov is made clickable. */
export function filingUrl(url) {
    try {
        const u = new URL(url);
        return u.protocol === 'https:' && (u.hostname === 'sec.gov' || u.hostname.endsWith('.sec.gov')) ? u.href : null;
    } catch {
        return null;
    }
}

const dim = { fontSize: tokens.fontSize.sm, color: colors.textDim, lineHeight: 1.5 };
const wrap = { overflowWrap: 'anywhere' };

function Tag({ color = colors.textMuted, children }) {
    return (
        <span style={{
            fontSize: tokens.fontSize.xs, color, border: `1px solid ${color}`, borderRadius: tokens.radius.sm,
            padding: '1px 6px', whiteSpace: 'nowrap',
        }}>
            {children}
        </span>
    );
}

function StateTag({ state }) {
    const [label, color] = STATE[state] || [state || 'not stated', colors.textMuted];
    return <Tag color={color}>{label}</Tag>;
}

function Section({ title, children }) {
    return (
        <section style={{ marginTop: tokens.space.lg }}>
            <h3 style={{ fontSize: tokens.fontSize.sm, color: colors.text, margin: `0 0 ${tokens.space.xs}` }}>{title}</h3>
            {children}
        </section>
    );
}

function Lines({ items, none }) {
    if (!items.length) return <div style={dim}>{none}</div>;
    return (
        <ul style={{ listStyle: 'none', margin: 0, padding: 0 }}>
            {items.map(({ key, state, text, note }) => (
                <li key={key} style={{ ...dim, ...wrap, padding: '3px 0' }}>
                    {state && <><StateTag state={state} />{' '}</>}{text}
                    {note && <span style={{ color: colors.textMuted }}> ({note})</span>}
                </li>
            ))}
        </ul>
    );
}

function Detail({ cardId }) {
    const { data, loading, error, refetch } = useAsyncData(() => api.getResearchCard(cardId), { deps: [cardId] });
    if (error) return <ErrorState error={error} onRetry={refetch} title="This card could not be loaded" />;
    if (loading || !data) return <div role="status" style={dim}>Loading the evidence...</div>;
    const b = data.body;
    const against = b.mechanism.counterexamples || [];
    const late = b.freshness?.latency_us || {};
    return (
        <div style={{ borderTop: `1px solid ${colors.border}`, marginTop: tokens.space.md }}>
            <Section title="Contradictions">
                <Lines none="None known when this version was written." items={against.map((c, i) => ({
                    key: `${c.kind}-${i}`, text: say(AGAINST, c.kind),
                    note: (c.ids || []).join(', '),
                }))} />
            </Section>
            <Section title="What must hold">
                <Lines none="The record states no steps." items={b.mechanism.chain.map(c => ({
                    key: c.step, state: c.state, text: say(STEP, c.step), note: c.because?.map(r => say(REASON, r)).join('; '),
                }))} />
                <div style={{ ...dim, marginTop: tokens.space.xs }}>These steps do not show that the filing caused any move.</div>
            </Section>
            <Section title="What would rule it out">
                <Lines none="The record states no conditions." items={b.invalidation.map(c => ({
                    key: c.condition, state: c.state, text: c.condition, note: c.basis,
                }))} />
            </Section>
            <Section title="Other explanations">
                <Lines none="None are listed for this kind of filing." items={b.competing_explanations.map(c => ({
                    key: c.explanation, state: c.state, text: c.explanation,
                }))} />
            </Section>
            <Section title="Sources">
                <Lines none="No version of the filing was visible." items={b.observations.map(o => ({
                    key: o.version_id,
                    text: filingUrl(o.url)
                        ? <a href={filingUrl(o.url)} target="_blank" rel="noopener noreferrer" style={{ color: colors.accent }}>SEC filing</a>
                        : 'SEC filing, no link',
                    note: `public ${when(o.first_public)}, sha256 ${o.content_sha256?.slice(0, 12) || 'not stated'}`,
                }))} />
                <Lines none="" items={(b.inferred_links || []).map(l => ({
                    key: l.link_id, text: `Inferred link: ${String(l.kind || '').replaceAll('_', ' ').toLowerCase()}`,
                    note: `${(l.ids || []).join(', ') || l.effective?.value || 'no id'}, known ${when(l.known_at)}`,
                }))} />
            </Section>
            <Section title="Priced in">
                <div style={dim}>
                    {b.priced_in.value === 'UNKNOWN'
                        ? 'Unknown. There is no dated consensus or option-implied move to compare with.'
                        : `${b.priced_in.value} (${b.priced_in.basis})`}
                </div>
            </Section>
            <Section title="Timing">
                <div style={dim}>
                    Public to fetched: {elapsed(late.first_public_to_retrieved)}. Fetched to stored: {elapsed(late.retrieved_to_stored)}.
                    {' '}Stored to linked: {elapsed(late.stored_to_link)}.
                </div>
                <div style={dim}>
                    Holding periods: {b.horizons.map(h => h.label).join(' and ')} sessions. Outcome: {b.outcome.status.toLowerCase()}, not read here.
                </div>
            </Section>
            <Section title="Record">
                <div style={{ ...dim, ...wrap }}>
                    {data.versions.length} version{data.versions.length === 1 ? '' : 's'} in the files shown. This one:
                    {' '}{data.line.file}, line {data.line.seq}, sha256 {data.line.sha256.slice(0, 16)}.
                </div>
            </Section>
        </div>
    );
}

function CardRow({ row }) {
    const [open, setOpen] = useState(false);
    const withheld = row.kind !== 'CARD';
    const id = `card-${row.card_id}`;
    return (
        <article style={{ ...shared.card, minWidth: 0 }}>
            <button
                type="button" aria-expanded={open} aria-controls={id} onClick={() => setOpen(v => !v)}
                style={{
                    all: 'unset', cursor: 'pointer', display: 'block', width: '100%', minHeight: tokens.minTouch,
                    boxSizing: 'border-box',
                }}
                onFocus={e => { e.currentTarget.style.outline = `2px solid ${colors.accent}`; }}
                onBlur={e => { e.currentTarget.style.outline = 'none'; }}
            >
                <div style={{ display: 'flex', flexWrap: 'wrap', gap: tokens.space.sm, alignItems: 'center' }}>
                    <strong style={{ color: colors.text, fontSize: tokens.fontSize.md }}>
                        {row.filer_cik ? `SEC filer ${row.filer_cik}` : 'Filer not stated'}
                    </strong>
                    <span style={dim}>{say(FAMILY, row.family)}{row.items?.length ? `, items ${row.items.join(', ')}` : ''}</span>
                    {withheld ? <Tag color={colors.yellow}>withheld</Tag> : <Tag color={colors.accent}>card</Tag>}
                    {row.contradictions > 0 && <Tag color={colors.red}>{row.contradictions} contradiction{row.contradictions > 1 ? 's' : ''}</Tag>}
                </div>
                <div style={{ ...dim, marginTop: tokens.space.xs }}>
                    First trading day: {row.day0 || 'not decided'}. Move that day: {moveText(row.already_moved)}.
                    {' '}Public {when(row.first_public)}.
                </div>
                {withheld && (
                    <div style={{ ...dim, color: colors.text }}>
                        {row.reasons.length ? [...new Set(row.reasons)].map(r => say(REASON, r)).join('; ') : 'The record states no reason'}.
                    </div>
                )}
                {row.recorded_before_outcomes === false && (
                    <div style={{ ...dim, color: colors.yellow }}>This version was recorded after its outcome window opened.</div>
                )}
            </button>
            <div id={id}>{open && <Detail cardId={row.card_id} />}</div>
        </article>
    );
}

/** Admin only, like the API: another login is told so, and nothing is asked for. */
export default function ResearchCards() {
    const userRole = useStore(s => s.userRole);
    if (userRole !== 'admin') {
        return (
            <div style={{ ...shared.container, minWidth: 0 }}>
                <h1 style={shared.header}>Research cards</h1>
                <div role="status" style={dim}>Only an administrator can see the research cards.</div>
            </div>
        );
    }
    return <CardList />;
}

function CardList() {
    const [tab, setTab] = useState('cards');
    const [reason, setReason] = useState('');
    const [offset, setOffset] = useState(0);
    const query = { ...TABS.find(t => t.id === tab).query, ...(tab === 'withheld' && reason ? { reason } : {}) };
    // Each answer is kept with the filters it was asked for, and an answer to older filters is dropped: a slow reply
    // must never show under another tab. `known` is the last good answer, for the counts while the next one loads.
    const asked = JSON.stringify({ ...query, offset });
    const [answer, setAnswer] = useState({});
    const [known, setKnown] = useState(null);
    const [tries, setTries] = useState(0);
    const refetch = () => setTries(n => n + 1);
    useEffect(() => {
        let live = true;
        setAnswer({});
        const fail = err => { if (live) setAnswer({ asked, error: err }); };
        api.getResearchCards({ ...JSON.parse(asked), limit: PAGE }).then(got => {
            if (!got || got.error === true) return fail(got || new Error('Empty response'));
            if (live) { setAnswer({ asked, page: got }); setKnown(got); }
            return undefined;
        }, fail);
        return () => { live = false; };
    }, [asked, tries]);
    const page = answer.asked === asked ? answer.page : null;
    const error = answer.asked === asked ? answer.error : null;
    const pick = (next) => { setTab(next); setReason(''); setOffset(0); };

    return (
        <div style={{ ...shared.container, minWidth: 0 }}>
            <h1 style={shared.header}>Research cards</h1>
            <p style={dim}>
                Company filings GRID checked for the D1 test, with the evidence for and against each one. Research only:
                these are not ranked and are not trade ideas.
            </p>

            {known?.available && (
                <p style={dim} data-testid="as-of">
                    Read as of {when(known.as_of)}. {known.counts.by_kind.CARD || 0} cards and {known.counts.by_kind.ABSTENTION || 0} withheld,
                    from the last {known.files.count} day{known.files.count === 1 ? '' : 's'} of the record.
                </p>
            )}
            {known?.available && known.stale && (
                <div role="alert" style={{ ...shared.card, borderColor: colors.yellow, color: colors.yellow, fontSize: tokens.fontSize.md }}>
                    These cards are out of date. The run due {when(known.expected_since)} has not finished.
                </div>
            )}

            <div role="group" aria-label="Which cards to show" style={{ display: 'flex', flexWrap: 'wrap', gap: tokens.space.sm, margin: `${tokens.space.md} 0` }}>
                {TABS.map(t => (
                    <button
                        key={t.id} type="button" aria-pressed={tab === t.id} onClick={() => pick(t.id)}
                        style={{
                            ...shared.buttonSmall, minHeight: tokens.minTouch, color: tab === t.id ? '#fff' : colors.text,
                            background: tab === t.id ? colors.accent : colors.card, border: `1px solid ${colors.border}`,
                        }}
                    >
                        {t.label}
                    </button>
                ))}
            </div>
            {tab === 'withheld' && known?.available && (
                <label style={{ ...dim, display: 'block', marginBottom: tokens.space.md }}>
                    Why it was withheld{' '}
                    <select
                        value={reason} onChange={e => { setReason(e.target.value); setOffset(0); }}
                        style={{ minHeight: tokens.minTouch, maxWidth: '100%', background: colors.card, color: colors.text, border: `1px solid ${colors.border}` }}
                    >
                        <option value="">Any reason</option>
                        {Object.entries(known.counts.by_reason).map(([r, n]) => <option key={r} value={r}>{say(REASON, r)} ({n})</option>)}
                    </select>
                </label>
            )}

            {error && <ErrorState error={error} onRetry={refetch} title="The research cards could not be loaded" />}
            {!error && !page && <div role="status" style={dim}>Loading research cards...</div>}
            {!error && page && !page.available && (
                <div role={page.status === 'empty' ? 'status' : 'alert'}>
                    <EmptyState icon="--" message="No research cards can be shown" detail={`${page.reason}.`} actionLabel="Check again" onAction={refetch} />
                </div>
            )}
            {!error && page?.available && page.entries.length === 0 && (
                <div role="status">
                    <EmptyState icon="--" message="No cards match" detail="The record was read, and nothing in it fits this filter." />
                </div>
            )}
            {!error && page?.available && page.entries.map(row => <CardRow key={row.card_id} row={row} />)}
            {!error && page?.available && page.total > 0 && (
                <nav aria-label="Pages" style={{ display: 'flex', flexWrap: 'wrap', gap: tokens.space.sm, alignItems: 'center' }}>
                    <button type="button" style={{ ...shared.buttonSmall, minHeight: tokens.minTouch }} disabled={offset === 0} onClick={() => setOffset(Math.max(0, offset - PAGE))}>Newer</button>
                    <button type="button" style={{ ...shared.buttonSmall, minHeight: tokens.minTouch }} disabled={!page.has_more} onClick={() => setOffset(offset + PAGE)}>Older</button>
                    <span style={dim}>{page.offset + 1} to {page.offset + page.entries.length} of {page.total}</span>
                </nav>
            )}
        </div>
    );
}
