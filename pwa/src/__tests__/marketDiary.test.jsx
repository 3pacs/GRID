import React from 'react';
import { act, render, screen, fireEvent, waitFor } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import MarketDiary from '../views/MarketDiary.jsx';
import { api } from '../api.js';

vi.mock('../api.js', () => ({
    api: {
        getDiaryList: vi.fn(),
        getDiaryEntry: vi.fn(),
        searchDiary: vi.fn(),
        generateDiary: vi.fn(),
    },
}));

function deferred() {
    let resolve;
    const promise = new Promise((res) => { resolve = res; });
    return { promise, resolve };
}

describe('MarketDiary view async data', () => {
    beforeEach(() => {
        api.getDiaryList.mockReset();
        api.getDiaryEntry.mockReset();
        api.searchDiary.mockReset();
        api.generateDiary.mockReset();
        api.getDiaryEntry.mockResolvedValue({ error: 'no entry' });
    });

    it('shows a loading skeleton while fetching, then renders the entry list', async () => {
        const gate = deferred();
        api.getDiaryList.mockImplementation(() => gate.promise);

        render(<MarketDiary />);

        expect(screen.getAllByTestId('loading-skeleton').length).toBeGreaterThan(0);

        gate.resolve({ entries: [{ date: '2026-09-01', thesis_verdict: 'correct' }] });

        await waitFor(() => {
            expect(screen.queryByTestId('loading-skeleton')).not.toBeInTheDocument();
        });
        expect(api.getDiaryList).toHaveBeenCalledTimes(1);
    });

    it('shows an error state on failure and refetches on retry', async () => {
        api.getDiaryList.mockRejectedValueOnce(new Error('diary list unavailable'));

        render(<MarketDiary />);

        expect(await screen.findByText('diary list unavailable')).toBeInTheDocument();
        const retryBtn = screen.getByRole('button', { name: 'Retry' });

        api.getDiaryList.mockResolvedValueOnce({ entries: [] });
        fireEvent.click(retryBtn);

        await waitFor(() => {
            expect(api.getDiaryList).toHaveBeenCalledTimes(2);
        });
        expect(screen.queryByText('diary list unavailable')).not.toBeInTheDocument();
    });

    it('renders the missed verdict badge, calendar dot, and legend entry', async () => {
        const now = new Date();
        const entryDate = `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}-15`;
        api.getDiaryList.mockResolvedValueOnce({
            entries: [{ date: entryDate, verdict: 'missed' }],
        });
        api.getDiaryEntry.mockResolvedValueOnce({
            date: entryDate,
            content: 'Diary body.',
            generated_at: `${entryDate}T22:00:00Z`,
            thesis_accuracy: { verdict: 'missed', morning_thesis: 'NEUTRAL', sp500_return_pct: 1.85 },
        });

        render(<MarketDiary />);

        await waitFor(() => {
            expect(screen.getAllByText('MISSED').length).toBe(2);
        });
        expect(screen.queryByText('N/A')).not.toBeInTheDocument();
        const dayButton = screen.getByRole('button', { name: '15' });
        const dot = dayButton.querySelector('div');
        expect(dot).not.toBeNull();
        expect(dot.style.background).toMatch(/rgb\(249,\s*115,\s*22\)|#f97316/i);
    });

    // Two failure shapes reach this view: api.js's marker, and a backend body
    // that answers HTTP 200 with empty rows plus an `error` string.
    it.each([
        ['api.js marker', { error: true, status: 503, message: 'store down' }],
        ['backend error body', { entries: [], total: 0, error: 'store down' }],
    ])('shows an error, not an empty calendar, when the list fails (%s)', async (_, failure) => {
        api.getDiaryList.mockResolvedValueOnce(failure);

        render(<MarketDiary />);

        expect(await screen.findByText('Market diary unavailable')).toBeInTheDocument();
        expect(screen.getByText('store down')).toBeInTheDocument();
    });

    it('tells a failed entry read from a date that has no entry, and retries it', async () => {
        api.getDiaryList.mockResolvedValue({ entries: [{ date: '2026-09-01', verdict: 'correct' }] });
        api.getDiaryEntry.mockResolvedValueOnce({ error: 'store down' });

        render(<MarketDiary />);

        expect(await screen.findByText('Diary entry for 2026-09-01 unavailable')).toBeInTheDocument();
        expect(screen.queryByText('No diary entry for 2026-09-01')).not.toBeInTheDocument();

        api.getDiaryEntry.mockResolvedValueOnce({ error: 'No diary entry for this date', date: '2026-09-01' });
        fireEvent.click(screen.getByRole('button', { name: 'Retry' }));

        expect(await screen.findByText('No diary entry for 2026-09-01')).toBeInTheDocument();
        expect(screen.queryByText('Diary entry for 2026-09-01 unavailable')).not.toBeInTheDocument();
    });

    it('ignores a retry that finishes after another date was picked', async () => {
        const now = new Date();
        const month = `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}`;
        const [first, second] = [`${month}-15`, `${month}-14`];
        api.getDiaryList.mockResolvedValue({ entries: [{ date: first }, { date: second }] });
        api.getDiaryEntry.mockResolvedValueOnce({ error: 'store down' });

        render(<MarketDiary />);

        expect(await screen.findByText(`Diary entry for ${first} unavailable`)).toBeInTheDocument();
        const slowRetry = deferred();
        api.getDiaryEntry.mockImplementationOnce(() => slowRetry.promise);
        fireEvent.click(screen.getByRole('button', { name: 'Retry' }));

        api.getDiaryEntry.mockResolvedValueOnce({ date: second, content: 'The second day.' });
        fireEvent.click(screen.getByRole('button', { name: '14' }));
        expect(await screen.findByText('The second day.')).toBeInTheDocument();

        await act(async () => { slowRetry.resolve({ error: 'store down' }); });
        expect(screen.getByText('The second day.')).toBeInTheDocument();
        expect(screen.queryByText(/Diary entry for .* unavailable/)).not.toBeInTheDocument();
    });

    it('shows a failed search as a failure, not as 0 results', async () => {
        api.getDiaryList.mockResolvedValue({ entries: [] });
        api.searchDiary.mockResolvedValueOnce({ results: [], query: 'fed', error: 'store down' });

        render(<MarketDiary />);
        fireEvent.change(await screen.findByPlaceholderText('Search entries...'), { target: { value: 'fed' } });
        fireEvent.click(screen.getByRole('button', { name: 'SEARCH' }));

        expect(await screen.findByText('Diary search unavailable')).toBeInTheDocument();
        expect(screen.queryByText(/0 results/)).not.toBeInTheDocument();

        api.searchDiary.mockResolvedValueOnce({ results: [], query: 'fed' });
        fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
        expect(await screen.findByText(/0 results/)).toBeInTheDocument();
        expect(screen.queryByText('Diary search unavailable')).not.toBeInTheDocument();
    });

    it.each([
        ['api.js marker', { error: true, status: 503, message: 'store down' }],
        ['backend error body', { error: 'store down' }],
    ])('says a failed generate and keeps the entry on screen (%s)', async (_, failure) => {
        api.getDiaryList.mockResolvedValue({ entries: [{ date: '2026-09-01', verdict: 'correct' }] });
        api.getDiaryEntry.mockResolvedValue({ date: '2026-09-01', content: 'The kept entry.' });
        api.generateDiary.mockResolvedValueOnce(failure);

        render(<MarketDiary />);
        expect(await screen.findByText('The kept entry.')).toBeInTheDocument();
        fireEvent.click(screen.getByRole('button', { name: 'GENERATE TODAY' }));

        expect(await screen.findByText("Today's diary was not generated")).toBeInTheDocument();
        expect(screen.getByText('store down')).toBeInTheDocument();
        expect(screen.getByText('The kept entry.')).toBeInTheDocument();
        expect(await screen.findByRole('button', { name: 'GENERATE TODAY' })).not.toBeDisabled();
        expect(api.getDiaryList).toHaveBeenCalledTimes(1);

        api.generateDiary.mockResolvedValueOnce({ date: '2026-09-02', content: 'New.' });
        fireEvent.click(screen.getByRole('button', { name: 'GENERATE TODAY' }));
        await waitFor(() => expect(api.getDiaryList).toHaveBeenCalledTimes(2));
        expect(screen.queryByText("Today's diary was not generated")).not.toBeInTheDocument();
    });
});
