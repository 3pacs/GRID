import React from 'react';
import { act, render, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi, beforeAll, beforeEach } from 'vitest';
import SectorDive, { IntelligenceFeed, ticketKellyText, ticketConfidenceTier, finiteNumberOrNull, featureSnapshotNotice } from '../views/SectorDive.jsx';
import { SECTOR_DETAIL_POLL_MS, sectorDetailError, sectorDetailNotice } from '../hooks/useSectorDetailPoll.js';
import { api } from '../api.js';

vi.mock('../api.js', () => ({
    api: {
        getRecentTradeTickets: vi.fn(),
        getSectorDetail: vi.fn(),
        getSectorHealth: vi.fn(),
    },
}));

beforeAll(() => {
    if (typeof globalThis.ResizeObserver === 'undefined') {
        globalThis.ResizeObserver = class { observe() {} unobserve() {} disconnect() {} };
    }
    if (typeof SVGElement !== 'undefined' && !('transform' in SVGElement.prototype)) {
        Object.defineProperty(SVGElement.prototype, 'transform', {
            configurable: true,
            get() { return { baseVal: { consolidate: () => null } }; },
        });
    }
});

const DETAIL_NO_SIGNALS = {
    name: 'Technology', sector: 'Technology', etf: 'XLK',
    latest_price: null, price: null,
    sector_metrics: { relative_strength_1m: null },
    subsectors: {}, nodes: [], edges: [], clusters: [], lineage: [],
};

const HEALTH_UNAVAILABLE = {
    sector: 'Technology', score: null, trend_30d: null, components: {},
    narrative: 'Technology health unavailable: no underlying data for any component.',
    as_of: null, status: 'unavailable', reason: 'no underlying data for any component',
    data_coverage: { with_data: [], missing_neutral_filled: ['margin', 'chokepoints', 'capital_allocation', 'insider', 'congress', 'dark_pool'] },
};

describe('SectorDive truthfulness', () => {
    beforeEach(() => {
        api.getSectorDetail.mockReset();
        api.getSectorHealth.mockReset();
        api.getRecentTradeTickets.mockReset();
        api.getRecentTradeTickets.mockResolvedValue(null);
    });

    it('renders unavailable health and missing signals as -- rather than neutral/0', async () => {
        api.getSectorDetail.mockResolvedValue(DETAIL_NO_SIGNALS);
        api.getSectorHealth.mockResolvedValue(HEALTH_UNAVAILABLE);

        render(<SectorDive sector="Technology" onBack={vi.fn()} />);

        await waitFor(() => {
            expect(screen.getByText('unavailable')).toBeInTheDocument();
        });
        const text = document.body.textContent;
        expect(text).not.toMatch(/neutral/i);
        expect(text).not.toMatch(/stable/);
        // Insider / Congressional tiles are '--', not '0'
        expect(screen.getAllByText('--').length).toBeGreaterThanOrEqual(3);
    });

    it('renders a reported signal and real counts when the payload has them', async () => {
        api.getSectorDetail.mockResolvedValue({
            ...DETAIL_NO_SIGNALS,
            sector_metrics: {
                relative_strength_1m: 0.021,
                dark_pool_signal: 'accumulation',
                insider_activity: [{ ticker: 'NVDA' }, { ticker: 'AMD' }],
                congressional_activity: [],
            },
        });
        api.getSectorHealth.mockResolvedValue({ ...HEALTH_UNAVAILABLE, score: 61.2, trend_30d: 'improving', status: 'ok' });

        render(<SectorDive sector="Technology" onBack={vi.fn()} />);

        await waitFor(() => {
            expect(screen.getByText('accumulation')).toBeInTheDocument();
        });
        expect(screen.getByText('2')).toBeInTheDocument();
        expect(screen.getByText('0')).toBeInTheDocument(); // a real empty list is a real 0
        expect(screen.getByText('improving')).toBeInTheDocument();
    });

    // 2026-10-19 trace, case B: nine Technology tickers dated 2026-03-09 with
    // short_volume NULL were served as "accumulation". The API now sends no
    // signal plus the reason; the #865 provenance (stale, 224 d) is shown.
    it('shows -- plus the provenance status for a stale dark-pool table, never a signal', async () => {
        api.getSectorDetail.mockResolvedValue({
            ...DETAIL_NO_SIGNALS,
            sector_metrics: {
                relative_strength_1m: 0.02,
                dark_pool_signal: null,
                dark_pool_reason: 'stale',
                dark_pool_as_of: '2026-03-09',
            },
            provenance: {
                dark_pool_weekly: { unavailable: true, reason: 'stale', age_days: 224, stale_after_days: 35 },
                generated_at: '2026-10-19T21:00:00+00:00',
            },
        });
        api.getSectorHealth.mockResolvedValue(HEALTH_UNAVAILABLE);

        render(<SectorDive sector="Technology" onBack={vi.fn()} />);

        const note = await screen.findByTestId('note-Dark Pool Signal');
        expect(note.textContent).toContain('table stale 224d');
        expect(note.textContent).toContain('week too old for a signal');
        expect(note.textContent).toContain('week of 2026-03-09');
        const card = note.parentElement;
        expect(card.textContent).toContain('--');
        expect(document.body.textContent).not.toMatch(/accumulation|distribution/i);
        expect(document.body.textContent).not.toMatch(/Dark Pool: /);
    });

    it('explains a missing dark-pool signal when only short volume is absent', async () => {
        api.getSectorDetail.mockResolvedValue({
            ...DETAIL_NO_SIGNALS,
            sector_metrics: { dark_pool_signal: null, dark_pool_reason: 'no_short_volume', dark_pool_as_of: '2026-10-05' },
        });
        api.getSectorHealth.mockResolvedValue(HEALTH_UNAVAILABLE);

        render(<SectorDive sector="Technology" onBack={vi.fn()} />);

        const note = await screen.findByTestId('note-Dark Pool Signal');
        expect(note.textContent).toBe('no short volume reported · week of 2026-10-05');
    });

    // Case C: a future-dated disclosure was listed first and undated.
    it('shows disclosure dates for congressional rows and surfaces future-dated rows via provenance', async () => {
        api.getSectorDetail.mockResolvedValue({
            ...DETAIL_NO_SIGNALS,
            sector_metrics: {
                relative_strength_1m: 0.02,
                congressional_activity: [
                    { ticker: 'AAPL', date: '2026-09-22', representative: 'Nancy Example', type: 'BUY', amount: '$15,001' },
                ],
            },
            provenance: {
                congressional_trades: {
                    unavailable: true, reason: 'stale', age_days: 27, stale_after_days: 3, future_dated_rows: 8,
                },
                generated_at: '2026-10-19T21:00:00+00:00',
            },
        });
        api.getSectorHealth.mockResolvedValue(HEALTH_UNAVAILABLE);

        render(<SectorDive sector="Technology" onBack={vi.fn()} />);

        expect(await screen.findByText('2026-09-22')).toBeInTheDocument();
        const note = screen.getByTestId('note-Congressional (60d)');
        expect(note.textContent).toBe('table stale 27d · 8 future-dated not shown');
    });

    it('says the congressional feed is retired instead of calling the table stale', async () => {
        api.getSectorDetail.mockResolvedValue({
            ...DETAIL_NO_SIGNALS,
            sector_metrics: { relative_strength_1m: 0.02, congressional_activity: [] },
            provenance: {
                congressional_trades: {
                    unavailable: true, reason: 'retired', age_days: 30, stale_after_days: 3, future_dated_rows: 0,
                    feed: { status: 'retired', vendor: 'QuiverQuant', retired_on: '2026-12-06' },
                },
            },
        });
        api.getSectorHealth.mockResolvedValue(HEALTH_UNAVAILABLE);

        render(<SectorDive sector="Technology" onBack={vi.fn()} />);

        const note = await screen.findByTestId('note-Congressional (60d)');
        expect(note.textContent).toBe('feed retired 2026-12-06 (QuiverQuant cancelled); history only');
    });

    it('renders no provenance note when the tables are available', async () => {
        api.getSectorDetail.mockResolvedValue({
            ...DETAIL_NO_SIGNALS,
            sector_metrics: { dark_pool_signal: 'accumulation', dark_pool_as_of: '2026-10-05', congressional_activity: [] },
            provenance: {
                dark_pool_weekly: { unavailable: false, reason: null, age_days: 14 },
                congressional_trades: { unavailable: false, reason: null, future_dated_rows: 0 },
            },
        });
        api.getSectorHealth.mockResolvedValue(HEALTH_UNAVAILABLE);

        render(<SectorDive sector="Technology" onBack={vi.fn()} />);

        const note = await screen.findByTestId('note-Dark Pool Signal');
        expect(note.textContent).toBe('week of 2026-10-05');
        expect(screen.queryByTestId('note-Congressional (60d)')).toBeNull();
    });
});

describe('SectorDive intelligence feed defaults (#959, Codex hold)', () => {
    it('a ticket with no kelly size says so instead of 0.0%', () => {
        expect(ticketKellyText(undefined)).toBe('kelly not reported');
        expect(ticketKellyText(null)).toBe('kelly not reported');
        expect(ticketKellyText('')).toBe('kelly not reported');
        expect(ticketKellyText('abc')).toBe('kelly not reported');
        expect(ticketKellyText(0)).toBe('kelly 0.0%');         // a measured zero is a zero
        expect(ticketKellyText(0.05)).toBe('kelly 5.0%');
    });

    it('a ticket with no confidence is unknown, not inferred', () => {
        expect(ticketConfidenceTier(undefined)).toBe('unknown');
        expect(ticketConfidenceTier(null)).toBe('unknown');
        expect(ticketConfidenceTier('')).toBe('unknown');
        expect(ticketConfidenceTier(NaN)).toBe('unknown');
        expect(ticketConfidenceTier(0)).toBe('inferred');      // a stated 0 is a stated value
        expect(ticketConfidenceTier(0.59)).toBe('inferred');
        expect(ticketConfidenceTier(0.6)).toBe('derived');
    });

    it('feed rows without a stated tier read unknown, and a ticket without kelly says not reported', () => {
        const { container } = render(
            <IntelligenceFeed
                insider={[]} congress={[]}
                tradeTickets={[{ ticker: 'acme', shock_node: 'fab', direction: 'put', instrument: 'option', strike: 10, expiry: '2026-12-18', generated_at: '2026-11-25T12:00:00Z' }]}
                convergence={[{ ticker: 'ACME', source: 'x', message: 'aligned', date: '2026-11-25T11:00:00Z' }]}
                levers={[{ ticker: 'ACME', name: 'Fab', description: 'moved', date: '2026-11-25T10:00:00Z' }]}
                sectorTickers={new Set(['acme'])}
            />,
        );
        expect(container.textContent).toContain('kelly not reported');
        expect(container.textContent).not.toMatch(/kelly 0\.0%/);
        const titles = [...container.querySelectorAll('[title]')].map(e => e.title);
        expect(titles.filter(t => t === 'unknown').length).toBe(3);
        expect(titles).not.toContain('inferred');
        expect(titles).not.toContain('derived');
    });

    // Codex finding on #1485: Number('  '), Number(false) and Number([]) are all 0, so these shapes
    // still rendered as a measured zero. Only real numbers (or plain numeric strings) are values.
    const NOT_NUMBERS = [undefined, null, '', '   ', '\t\n', false, true, [], [0], [0.05], {}, { valueOf: () => 0 },
        'abc', '0x10', '1,5', 'NaN', 'Infinity', '-Infinity', '.', '+', '1e', NaN, Infinity, -Infinity, 10n];

    it.each(NOT_NUMBERS.map(v => [typeof v === 'bigint' ? '10n' : JSON.stringify(v) ?? String(v), v]))(
        'non-number %s is not a value for kelly or confidence', (_label, v) => {
            expect(finiteNumberOrNull(v)).toBeNull();
            expect(ticketKellyText(v)).toBe('kelly not reported');
            expect(ticketConfidenceTier(v)).toBe('unknown');
        },
    );

    it('real numbers and plain numeric strings are values, and a stated zero stays a zero', () => {
        expect(finiteNumberOrNull(0)).toBe(0);
        expect(finiteNumberOrNull('0')).toBe(0);
        expect(finiteNumberOrNull(' 0.05 ')).toBe(0.05);
        expect(finiteNumberOrNull('1e-2')).toBe(0.01);
        expect(finiteNumberOrNull('.5')).toBe(0.5);
        expect(finiteNumberOrNull(-0.2)).toBe(-0.2);
        expect(ticketKellyText(0)).toBe('kelly 0.0%');
        expect(ticketKellyText('0')).toBe('kelly 0.0%');
        expect(ticketKellyText(' 0.05 ')).toBe('kelly 5.0%');
        expect(ticketConfidenceTier(0)).toBe('inferred');
        expect(ticketConfidenceTier('0.7')).toBe('derived');
    });

    it('a rendered ticket with a non-numeric kelly or confidence shows neither a zero nor a tier', () => {
        const { container } = render(
            <IntelligenceFeed
                insider={[]} congress={[]} convergence={[]} levers={[]}
                tradeTickets={[{ ticker: 'acme', direction: 'put', instrument: 'option', strike: 10, expiry: '2026-12-18',
                    kelly_size: '   ', confidence: false, generated_at: '2026-11-25T12:00:00Z' }]}
                sectorTickers={new Set(['acme'])}
            />,
        );
        expect(container.textContent).toContain('kelly not reported');
        expect(container.textContent).not.toMatch(/kelly 0\.0%/);
        const titles = [...container.querySelectorAll('[title]')].map(e => e.title);
        expect(titles).toContain('unknown');
        expect(titles).not.toContain('inferred');
    });

    it('rows that state their own tier keep it', () => {
        const { container } = render(
            <IntelligenceFeed
                insider={[]} congress={[]} tradeTickets={[]}
                convergence={[{ ticker: 'ACME', message: 'm', confidence: 'confirmed', date: '2026-11-25T11:00:00Z' }]}
                levers={[{ ticker: 'ACME', name: 'Fab', confidence: 'estimated', date: '2026-11-25T10:00:00Z' }]}
                sectorTickers={new Set()}
            />,
        );
        const titles = [...container.querySelectorAll('[title]')].map(e => e.title);
        expect(titles).toEqual(expect.arrayContaining(['confirmed', 'estimated']));
    });
});


describe('Sector Dive says when the server-side z-scores are stale or still warming (#959, Codex hold on #1499)', () => {
    it('featureSnapshotNotice: fresh or absent says nothing; unavailable and stale say what they are', () => {
        expect(featureSnapshotNotice(undefined)).toBeNull();
        expect(featureSnapshotNotice(null)).toBeNull();
        expect(featureSnapshotNotice({ state: 'fresh', age_seconds: 12 })).toBeNull();
        expect(featureSnapshotNotice({ state: 'unavailable', age_seconds: null })).toMatch(/still warming up.*"--".*not zero/);
        expect(featureSnapshotNotice({ state: 'stale', age_seconds: 780 })).toMatch(/13 min old/);
        expect(featureSnapshotNotice({ state: 'stale', age_seconds: 5 })).toMatch(/1 min old/);
        expect(featureSnapshotNotice({ state: 'stale', age_seconds: 'x' })).toMatch(/older than usual/);
        expect(featureSnapshotNotice({ state: 'stale' })).toMatch(/older than usual/);
    });

    async function renderWith(snapshot) {
        api.getSectorDetail.mockResolvedValue({ ...DETAIL_NO_SIGNALS, ...(snapshot ? { feature_snapshot: snapshot } : {}) });
        api.getSectorHealth.mockResolvedValue(HEALTH_UNAVAILABLE);
        render(<SectorDive sector="Technology" onBack={() => {}} />);
        await waitFor(() => expect(screen.getByText('Technology')).toBeInTheDocument());
    }

    it('shows a notice on the page while the feature maps are unavailable', async () => {
        await renderWith({ state: 'unavailable', age_seconds: null });
        expect(screen.getByTestId('feature-snapshot-notice')).toHaveTextContent(/still warming up on the server/);
    });

    it('shows a notice with the age when they are stale, and none when fresh or absent', async () => {
        await renderWith({ state: 'stale', age_seconds: 1200 });
        expect(screen.getByTestId('feature-snapshot-notice')).toHaveTextContent('20 min old');
    });

    it('shows nothing for a fresh snapshot', async () => {
        await renderWith({ state: 'fresh', age_seconds: 3 });
        expect(screen.queryByTestId('feature-snapshot-notice')).toBeNull();
    });
});


describe('Sector Dive while the server computes the detail in the background (GR0305)', () => {
    const COMPUTING = {
        ...DETAIL_NO_SIGNALS, status: 'unavailable', reason: 'still being computed',
        detail_snapshot: { state: 'computing', age_seconds: null, computed_at: null },
    };
    const READY = {
        ...DETAIL_NO_SIGNALS, price: 240.5,
        detail_snapshot: { state: 'fresh', age_seconds: 2, computed_at: '2026-12-21T12:00:00+00:00' },
    };

    beforeEach(() => {
        api.getSectorDetail.mockReset();
        api.getRecentTradeTickets.mockResolvedValue(null);
        api.getSectorHealth.mockResolvedValue(HEALTH_UNAVAILABLE);
    });
    afterEach(() => { vi.useRealTimers(); });

    it('says so, shows no figures, and fills in by itself', async () => {
        vi.useFakeTimers();
        api.getSectorDetail.mockResolvedValueOnce(COMPUTING).mockResolvedValueOnce(COMPUTING).mockResolvedValue(READY);
        render(<SectorDive sector="Technology" onBack={vi.fn()} />);
        await act(async () => { await vi.advanceTimersByTimeAsync(0); });
        expect(screen.getByTestId('sector-detail-computing')).toHaveTextContent(/still being computed/);
        expect(document.body.textContent).not.toMatch(/%|--/);

        await act(async () => { await vi.advanceTimersByTimeAsync(SECTOR_DETAIL_POLL_MS); });
        expect(screen.getByTestId('sector-detail-computing')).toBeInTheDocument();
        await act(async () => { await vi.advanceTimersByTimeAsync(SECTOR_DETAIL_POLL_MS); });
        expect(screen.queryByTestId('sector-detail-computing')).toBeNull();
        expect(screen.getByText('$240.50')).toBeInTheDocument();

        await act(async () => { await vi.advanceTimersByTimeAsync(10 * SECTOR_DETAIL_POLL_MS); });
        expect(api.getSectorDetail).toHaveBeenCalledTimes(3);      // a finished detail is not polled
    });

    it('stops asking once the page is left', async () => {
        vi.useFakeTimers();
        api.getSectorDetail.mockResolvedValue(COMPUTING);
        const { unmount } = render(<SectorDive sector="Technology" onBack={vi.fn()} />);
        await act(async () => { await vi.advanceTimersByTimeAsync(0); });
        unmount();
        await vi.advanceTimersByTimeAsync(10 * SECTOR_DETAIL_POLL_MS);
        expect(api.getSectorDetail).toHaveBeenCalledTimes(1);
    });

    it('shows an error when the server could not compute it', async () => {
        api.getSectorDetail.mockResolvedValue({ ...COMPUTING, detail_snapshot: { state: 'failed', age_seconds: null } });
        render(<SectorDive sector="Technology" onBack={vi.fn()} />);
        expect(await screen.findByText(/could not compute this sector's detail/)).toBeInTheDocument();
    });

    it('shows the age of an older copy, and that a narrative is still coming', async () => {
        api.getSectorDetail.mockResolvedValue({
            ...READY,
            detail_snapshot: { state: 'stale', age_seconds: 1500 },
            intelligence: { narrative: '', narrative_state: 'pending', lever_pullers: [], convergence: [] },
        });
        render(<SectorDive sector="Technology" onBack={vi.fn()} />);
        expect(await screen.findByTestId('detail-snapshot-notice')).toHaveTextContent('25 min ago');
        expect(screen.getByText(/narrative is still being written/)).toBeInTheDocument();
        expect(screen.queryByText(/No intelligence signals available/)).toBeNull();
    });

    it('sectorDetailNotice and sectorDetailError speak only when there is something to say', () => {
        expect(sectorDetailNotice(undefined)).toBeNull();
        expect(sectorDetailNotice({ state: 'fresh', age_seconds: 10 })).toBeNull();
        expect(sectorDetailNotice({ state: 'stale', age_seconds: 7500 })).toMatch(/2 h 5 min ago/);
        expect(sectorDetailNotice({ state: 'stale' })).toMatch(/older than usual/);
        expect(sectorDetailError(READY)).toBeNull();
        expect(sectorDetailError(COMPUTING)).toBeNull();
        expect(sectorDetailError({ error: true, message: 'HTTP 503' })).toBe('HTTP 503');
        expect(sectorDetailError(null)).toBe('Failed to load sector');
    });
});
