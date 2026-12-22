import React from 'react';
import { render, screen, fireEvent, waitFor } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import CrossReference from '../views/CrossReference.jsx';
import { api } from '../api.js';

vi.mock('../api.js', () => ({
    api: {
        getCrossReference: vi.fn(),
        getCrossRefHistory: vi.fn(),
        getCrossReferenceNarrative: vi.fn(),
    },
}));

const REAL_CHECK = {
    name: 'GDP vs Night Lights (China)',
    category: 'gdp',
    official_source: 'NBS GDP',
    official_value: 5.2,
    physical_source: 'VIIRS Night Lights',
    physical_value: 2.1,
    actual_divergence: 2.8,
    assessment: 'major',
    implication: 'Real growth likely below the headline figure.',
    confidence: 0.82,
    checked_at: '2026-09-10T00:00:00Z',
};

function deferred() {
    let resolve;
    const promise = new Promise((res) => { resolve = res; });
    return { promise, resolve };
}

describe('CrossReference view async data', () => {
    beforeEach(() => {
        api.getCrossReference.mockReset();
        api.getCrossRefHistory.mockReset();
        api.getCrossReferenceNarrative.mockReset();
        api.getCrossRefHistory.mockResolvedValue({ records: [] });
    });

    it('shows a loading skeleton while fetching', async () => {
        const gate = deferred();
        api.getCrossReference.mockImplementation(() => gate.promise);

        render(<CrossReference />);

        expect(screen.getAllByTestId('loading-skeleton').length).toBeGreaterThan(0);

        gate.resolve({ checks: [] });

        await waitFor(() => {
            expect(screen.queryByTestId('loading-skeleton')).not.toBeInTheDocument();
        });
    });

    it('shows an error state on a rejected fetch, renders no chart, and refetches on retry', async () => {
        api.getCrossReference.mockRejectedValueOnce(new Error('cross-reference feed unavailable'));

        render(<CrossReference />);

        expect(await screen.findByText('cross-reference feed unavailable')).toBeInTheDocument();
        expect(screen.queryByText('Divergence Matrix')).not.toBeInTheDocument();
        const retryBtn = screen.getByRole('button', { name: 'Retry' });

        api.getCrossReference.mockResolvedValueOnce({ checks: [REAL_CHECK] });
        fireEvent.click(retryBtn);

        await waitFor(() => {
            expect(api.getCrossReference).toHaveBeenCalledTimes(2);
        });
        await waitFor(() => {
            expect(screen.queryByText('cross-reference feed unavailable')).not.toBeInTheDocument();
        });
        expect(screen.getByText('Divergence Matrix')).toBeInTheDocument();
    });

    it('treats a resolved api.js error marker as a failure, not empty data (regression for #449)', async () => {
        // api.js never rejects on a real failure — it resolves
        // { error: true, status, message } instead. Without the explicit
        // check, that marker would sail into transformApiChecks() and
        // render as an honest-looking empty matrix instead of ErrorState.
        api.getCrossReference.mockResolvedValueOnce({ error: true, status: 503, message: 'cross-reference service unavailable' });

        render(<CrossReference />);

        expect(await screen.findByText('cross-reference service unavailable')).toBeInTheDocument();
        expect(screen.queryByText('Divergence Matrix')).not.toBeInTheDocument();
        expect(screen.queryByText('No live cross-reference checks available yet')).not.toBeInTheDocument();
    });

    it('renders an honest empty state with no synthetic series when the payload is empty', async () => {
        api.getCrossReference.mockResolvedValue({ checks: [] });

        render(<CrossReference />);

        await waitFor(() => {
            expect(screen.queryByTestId('loading-skeleton')).not.toBeInTheDocument();
        });

        expect(screen.getByText('NO DATA')).toBeInTheDocument();
        expect(screen.getByText('No live cross-reference checks available yet')).toBeInTheDocument();
        expect(screen.queryByText(/planned/i)).not.toBeInTheDocument();
        // "GAP" is drawn by d3 inside DivergenceMatrix's useEffect, i.e. in React's
        // post-commit passive-effect task, not in the commit that removed the
        // skeleton. waitFor above can resolve (MutationObserver on that commit)
        // before that task runs on a loaded runner (CI run 39387948933, 2026-10-20),
        // so wait for the effect's output instead of reading it synchronously.
        expect((await screen.findAllByText('GAP')).length).toBeGreaterThan(0);
    });

    it('renders the real payload as a chart and table, not a placeholder', async () => {
        api.getCrossReference.mockResolvedValue({ checks: [REAL_CHECK] });

        render(<CrossReference />);

        await waitFor(() => {
            expect(screen.queryByTestId('loading-skeleton')).not.toBeInTheDocument();
        });

        // Computed comparisons are labelled DERIVED; nothing here proves a real-time feed.
        expect(screen.getByText('DERIVED')).toBeInTheDocument();
        expect(screen.queryByText('LIVE')).not.toBeInTheDocument();
        expect(screen.getByText('Generation time unknown')).toBeInTheDocument();
        expect(screen.getByText('Divergence Matrix')).toBeInTheDocument();

        fireEvent.click(screen.getByText('Checks (1)'));
        expect(screen.getByText('GDP vs Night Lights (China)')).toBeInTheDocument();
        expect(screen.queryByText(/planned/i)).not.toBeInTheDocument();
    });

    it('opens the drill-down with both sources and the individual check', async () => {
        // jsdom has no scrollIntoView; the view calls it 100 ms after a click.
        window.HTMLElement.prototype.scrollIntoView = vi.fn();
        api.getCrossReference.mockResolvedValue({ checks: [REAL_CHECK] });

        const { container } = render(<CrossReference />);

        await screen.findByText('Divergence Matrix');
        fireEvent.click(container.querySelector('.crossref-flag-card'));

        const official = (await screen.findByText('OFFICIAL STORY')).parentElement;
        const physical = screen.getByText('PHYSICAL REALITY').parentElement;
        expect(official).toHaveTextContent('NBS GDP');
        expect(official).toHaveTextContent('5.20');
        expect(physical).toHaveTextContent('VIIRS Night Lights');
        expect(physical).toHaveTextContent('2.10');
        expect(screen.getByText('INDIVIDUAL CHECKS (1)')).toBeInTheDocument();
        // The payload carries single values, never a series, so no trend chart is drawn.
        expect(screen.queryByText('DIVERGENCE X-RAY')).not.toBeInTheDocument();
    });
});
