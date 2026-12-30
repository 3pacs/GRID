/**
 * Tests for the stepdad.finance widget registry (pwa/src/components/home/widgets.jsx).
 * Only WidgetGrid is exported, so each card is exercised through it by
 * passing a single-widget layout and asserting on what renders.
 */
import React from 'react';
import { render, screen, waitFor } from '@testing-library/react';
import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { WidgetGrid } from '../components/home/widgets.jsx';
import { api } from '../api.js';

vi.mock('../api.js', () => ({
    api: {
        askStream: vi.fn(),
        getTickerQuote: vi.fn(),
        getWatchlist: vi.fn(),
        getCurrent: vi.fn(),
        getNewsMomentum: vi.fn(),
        getSectorFlows: vi.fn(),
    },
}));

beforeEach(() => {
    Object.values(api).forEach((fn) => fn.mockReset());
});

afterEach(() => {
    vi.clearAllMocks();
});

describe('WidgetGrid', () => {
    it('renders nothing for an empty or missing widget list', () => {
        const { container: empty } = render(<WidgetGrid widgets={[]} />);
        expect(empty.firstChild).toBeNull();
        const { container: missing } = render(<WidgetGrid widgets={null} />);
        expect(missing.firstChild).toBeNull();
    });

    it('renders one card per known registry id and silently ignores an unknown id', async () => {
        api.getWatchlist.mockResolvedValue({ items: [] });
        api.askStream.mockResolvedValue(undefined);
        render(
            <WidgetGrid
                widgets={[
                    { type: 'verdict', title: 'Verdict card', props: { question: '' } },
                    { type: 'watchlist', title: 'Watchlist card' },
                    { type: 'not_a_real_widget', title: 'Should not render' },
                ]}
            />
        );

        expect(screen.getByText('Verdict card')).toBeInTheDocument();
        await waitFor(() => expect(screen.getByText('Watchlist card')).toBeInTheDocument());
        expect(screen.queryByText('Should not render')).not.toBeInTheDocument();
    });
});

describe('VerdictCard (via WidgetGrid)', () => {
    it('streams tokens from askStream and renders the accumulated text', async () => {
        api.askStream.mockImplementation((question, { onDelta }) => {
            onDelta('Apple');
            onDelta('Apple looks steady this week.');
            return Promise.resolve();
        });

        render(<WidgetGrid widgets={[{ type: 'verdict', title: 'Your read', props: { question: 'How is Apple?' } }]} />);

        await waitFor(() => {
            expect(screen.getByText('Apple looks steady this week.')).toBeInTheDocument();
        });
        expect(api.askStream).toHaveBeenCalledWith('How is Apple?', expect.objectContaining({ history: [] }));
    });

    it('shows a calm error with a retry option when the stream fails', async () => {
        api.askStream.mockRejectedValue(new Error('down'));
        render(<WidgetGrid widgets={[{ type: 'verdict', props: { question: 'Anything happening?' } }]} />);

        await waitFor(() => {
            expect(screen.getByText(/couldn.t get an answer/)).toBeInTheDocument();
        });
        expect(screen.getByText('Try again')).toBeInTheDocument();
    });
});

describe('TickerPulseCard (via WidgetGrid)', () => {
    it('renders price, change and sentiment fields for a normal quote', async () => {
        api.getTickerQuote.mockResolvedValue({ price: 254.32, change_pct: 1.2, sentiment: 'bullish' });
        render(<WidgetGrid widgets={[{ type: 'ticker_pulse', props: { ticker: 'aapl' } }]} />);

        await waitFor(() => expect(screen.getByText('$254.32')).toBeInTheDocument());
        expect(screen.getByText('+1.2%')).toBeInTheDocument();
        expect(screen.getByText('Looking up')).toBeInTheDocument();
        expect(screen.getByText(/Apple is up today/)).toBeInTheDocument();
        expect(api.getTickerQuote).toHaveBeenCalledWith('AAPL');
    });

    it('labels an intraday SPY bar as delayed with its observation time', async () => {
        api.getTickerQuote.mockResolvedValue({
            price: 767.28,
            sentiment: 'neutral',
            price_tier: 'intraday_delayed',
            price_bar_end_at: '2026-09-24T19:55:00+00:00',
        });
        render(<WidgetGrid widgets={[{ type: 'ticker_pulse', props: { ticker: 'SPY' } }]} />);

        expect(await screen.findByText('Delayed intraday price · bar ended 19:55 UTC'))
            .toBeInTheDocument();
    });

    it('shows the "market may be closed" stale state when the quote has no numeric price', async () => {
        api.getTickerQuote.mockResolvedValue({ sentiment: 'neutral' });
        render(<WidgetGrid widgets={[{ type: 'ticker_pulse', props: { ticker: 'TSLA' } }]} />);

        await waitFor(() => {
            expect(screen.getByText(/Tesla.s price isn.t updating right now/)).toBeInTheDocument();
        });
    });

    it('shows the empty state when no ticker is given, without fetching a quote', async () => {
        render(<WidgetGrid widgets={[{ type: 'ticker_pulse', props: {} }]} />);
        expect(await screen.findByText('No stock picked.')).toBeInTheDocument();
        expect(api.getTickerQuote).not.toHaveBeenCalled();
    });

    it('never says "today" for a stale daily price and labels it stale with its real date', async () => {
        api.getTickerQuote.mockResolvedValue({
            price: 100.0,
            change_pct: 0.02,
            sentiment: 'bullish',
            price_tier: 'daily',
            source: 'grid',
            as_of: '2026-07-10',
            stale: true,
        });
        render(<WidgetGrid widgets={[{ type: 'ticker_pulse', props: { ticker: 'RXT' } }]} />);

        expect(await screen.findByText('Daily price · 2026-07-10 · stale')).toBeInTheDocument();
        expect(screen.getByText(/as of 2026-07-10/)).toBeInTheDocument();
        expect(screen.queryByText(/is up today/)).not.toBeInTheDocument();
        expect(screen.queryByText(/is down today/)).not.toBeInTheDocument();
        expect(screen.queryByText(/is steady today/)).not.toBeInTheDocument();
    });

    it('still says "today" for a fresh (non-stale) daily price', async () => {
        api.getTickerQuote.mockResolvedValue({
            price: 100.0,
            change_pct: 0.0,
            sentiment: 'neutral',
            price_tier: 'daily',
            source: 'grid',
            as_of: '2026-09-26',
            stale: false,
        });
        render(<WidgetGrid widgets={[{ type: 'ticker_pulse', props: { ticker: 'RXT' } }]} />);

        expect(await screen.findByText(/is steady today/)).toBeInTheDocument();
        expect(screen.getByText('Daily price · 2026-09-26')).toBeInTheDocument();
    });

    it('labels a live-fallback quote with its source and real observation date', async () => {
        api.getTickerQuote.mockResolvedValue({
            price: 42.0,
            change_pct: 0.01,
            sentiment: 'neutral',
            price_tier: 'live_fallback',
            source: 'live',
            as_of: '2026-09-25',
            stale: false,
        });
        render(<WidgetGrid widgets={[{ type: 'ticker_pulse', props: { ticker: 'ZZZ' } }]} />);

        expect(await screen.findByText('Live estimate (yfinance) · 2026-09-25')).toBeInTheDocument();
    });

    it('labels a live-fallback quote with no resolvable date as unconfirmed rather than fabricating one', async () => {
        api.getTickerQuote.mockResolvedValue({
            price: 42.0,
            sentiment: 'neutral',
            price_tier: 'live_fallback',
            source: 'live',
            as_of: null,
            stale: null,
        });
        render(<WidgetGrid widgets={[{ type: 'ticker_pulse', props: { ticker: 'ZZZ' } }]} />);

        expect(await screen.findByText('Live estimate (yfinance) · date unconfirmed')).toBeInTheDocument();
    });
});

describe('WatchlistCard (via WidgetGrid)', () => {
    it('renders saved tickers by their plain names', async () => {
        api.getWatchlist.mockResolvedValue({ items: [{ ticker: 'AAPL' }, { ticker: 'MSFT' }] });
        render(<WidgetGrid widgets={[{ type: 'watchlist' }]} />);

        await waitFor(() => expect(screen.getByText('Apple')).toBeInTheDocument());
        expect(screen.getByText('Microsoft')).toBeInTheDocument();
    });

    it('shows the empty state with no saved stocks', async () => {
        api.getWatchlist.mockResolvedValue({ items: [] });
        render(<WidgetGrid widgets={[{ type: 'watchlist' }]} />);

        await waitFor(() => expect(screen.getByText('No stocks saved yet.')).toBeInTheDocument());
    });
});

describe('MacroRegimeCard (via WidgetGrid)', () => {
    it('renders the plain-English regime sentence', async () => {
        api.getCurrent.mockResolvedValue({ regime: 'risk_off' });
        render(<WidgetGrid widgets={[{ type: 'macro_regime' }]} />);

        await waitFor(() => {
            expect(screen.getByText('Investors are nervous and playing it safe.')).toBeInTheDocument();
        });
    });

    it('shows the empty state when there is no regime read yet', async () => {
        api.getCurrent.mockResolvedValue({});
        render(<WidgetGrid widgets={[{ type: 'macro_regime' }]} />);

        await waitFor(() => {
            expect(screen.getByText(/market read isn.t ready yet/)).toBeInTheDocument();
        });
    });

    // /api/v1/regime/current returns `state`; `regime` is the older shape the
    // card was written against, so both have to render.
    it('reads the endpoint\'s own `state` field', async () => {
        api.getCurrent.mockResolvedValue({ state: 'GROWTH', data_staleness_days: 0 });
        render(<WidgetGrid widgets={[{ type: 'macro_regime' }]} />);

        await waitFor(() => {
            expect(screen.getByText('Investors are feeling confident.')).toBeInTheDocument();
        });
    });

    it('names the date the data is really from when the inputs are stale', async () => {
        api.getCurrent.mockResolvedValue({
            state: 'NEUTRAL',
            as_of_date: '2026-09-10',
            staleness_days: 0,
            data_as_of: '2026-04-03',
            data_staleness_days: 160,
        });
        render(<WidgetGrid widgets={[{ type: 'macro_regime' }]} />);

        await waitFor(() => {
            expect(screen.getByText(/Apr 3, 2026/)).toBeInTheDocument();
        });
        expect(screen.getByText(/160 days ago, not today/)).toBeInTheDocument();
    });

    it('says nothing about dates when the data is current', async () => {
        api.getCurrent.mockResolvedValue({
            state: 'NEUTRAL',
            data_as_of: '2026-09-10',
            data_staleness_days: 1,
        });
        render(<WidgetGrid widgets={[{ type: 'macro_regime' }]} />);

        await waitFor(() => {
            expect(screen.getByText(/calm and mixed/)).toBeInTheDocument();
        });
        expect(screen.queryByText(/not today/)).not.toBeInTheDocument();
    });

    it('still flags age when the data date itself is missing', async () => {
        api.getCurrent.mockResolvedValue({ state: 'NEUTRAL', data_staleness_days: 160 });
        render(<WidgetGrid widgets={[{ type: 'macro_regime' }]} />);

        await waitFor(() => {
            expect(screen.getByText(/160 days old/)).toBeInTheDocument();
        });
    });

    it('dates an old reading when the age of its inputs is unknown', async () => {
        api.getCurrent.mockResolvedValue({
            state: 'NEUTRAL',
            as_of_date: '2026-04-03',
            staleness_days: 160,
            data_as_of: '',
            data_staleness_days: null,
        });
        render(<WidgetGrid widgets={[{ type: 'macro_regime' }]} />);

        await waitFor(() => {
            expect(screen.getByText(/Apr 3, 2026 — 160 days ago, not today/)).toBeInTheDocument();
        });
    });
});

describe('NewsCard (via WidgetGrid)', () => {
    it('renders a mood badge and the summary', async () => {
        api.getNewsMomentum.mockResolvedValue({ direction: 'bullish', summary: 'Tech stocks rallying.' });
        render(<WidgetGrid widgets={[{ type: 'news' }]} />);

        await waitFor(() => expect(screen.getByText('Tech stocks rallying.')).toBeInTheDocument());
        expect(screen.getByText('Looking up')).toBeInTheDocument();
    });

    it('shows the quiet/empty state with no direction or summary', async () => {
        api.getNewsMomentum.mockResolvedValue({});
        render(<WidgetGrid widgets={[{ type: 'news' }]} />);

        await waitFor(() => {
            expect(screen.getByText(/It.s quiet — no big news right now\./)).toBeInTheDocument();
        });
    });
});

describe('MoneyFlowCard (via WidgetGrid)', () => {
    it('ranks sectors by absolute stress and labels the flow direction', async () => {
        api.getSectorFlows.mockResolvedValue({
            sectors: [
                { name: 'tech', sector_stress: 0.8 },
                { name: 'energy', sector_stress: -0.3 },
            ],
        });
        render(<WidgetGrid widgets={[{ type: 'money_flow' }]} />);

        await waitFor(() => expect(screen.getByText('tech')).toBeInTheDocument());
        expect(screen.getByText('energy')).toBeInTheDocument();
        expect(screen.getByText('▲ money coming in')).toBeInTheDocument();
        expect(screen.getByText('▼ money pulling out')).toBeInTheDocument();
    });

    it('shows the empty state when nothing is moving', async () => {
        api.getSectorFlows.mockResolvedValue({ sectors: [] });
        render(<WidgetGrid widgets={[{ type: 'money_flow' }]} />);

        await waitFor(() => {
            expect(screen.getByText('Nothing notable moving right now.')).toBeInTheDocument();
        });
    });
});

describe('a failed request is an error, never an empty answer (#959)', () => {
    // api._fetch resolves failures to this truthy object instead of rejecting.
    const failed = { error: true, status: 500, message: 'Internal Server Error' };

    it.each([
        ['watchlist', 'No stocks saved yet.', () => api.getWatchlist.mockResolvedValue(failed)],
        ['news', 'It’s quiet — no big news right now.', () => api.getNewsMomentum.mockResolvedValue(failed)],
        ['money_flow', 'Nothing notable moving right now.', () => api.getSectorFlows.mockResolvedValue(failed)],
        ['macro_regime', 'The market read isn’t ready yet — check back shortly.', () => api.getCurrent.mockResolvedValue(failed)],
    ])('%s shows the retry state, not "%s"', async (type, emptyText, arrange) => {
        arrange();
        render(<WidgetGrid widgets={[{ type }]} />);
        expect(await screen.findByText('Try again')).toBeInTheDocument();
        expect(screen.queryByText(emptyText)).not.toBeInTheDocument();
    });
});
