import React from 'react';
import { act, render, screen, fireEvent, waitFor } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import Vault from '../views/Vault.jsx';
import { api } from '../api.js';

vi.mock('../api.js', () => ({
    api: {
        vaultNotes: vi.fn(),
        vaultDashboard: vi.fn(),
        vaultSearch: vi.fn(),
        vaultChangeStatus: vi.fn(),
        vaultSync: vi.fn(),
        vaultActions: vi.fn(),
    },
}));

// api.js never rejects: a failed request resolves this marker. It must reach the
// error state, not read as an empty payload.
const FAILED = { error: true, status: 503, message: 'store down' };

function deferred() {
    let resolve;
    const promise = new Promise((res) => { resolve = res; });
    return { promise, resolve };
}

describe('Vault view async data', () => {
    beforeEach(() => {
        api.vaultNotes.mockReset();
        api.vaultDashboard.mockReset();
        api.vaultSearch.mockReset();
        api.vaultActions.mockReset();
        api.vaultChangeStatus.mockReset();
        api.vaultSync.mockReset();
        api.vaultDashboard.mockResolvedValue({ review_items: [] });
    });

    it('shows a loading skeleton while fetching, then renders the notes list', async () => {
        const gate = deferred();
        api.vaultNotes.mockImplementation(() => gate.promise);

        render(<Vault />);

        expect(screen.getAllByTestId('loading-skeleton').length).toBeGreaterThan(0);

        gate.resolve({ notes: [{ id: 'n1', title: 'Pipeline idea', domain: 'pipeline', status: 'inbox', vault_path: 'pipeline/n1.md' }], total: 1 });

        await waitFor(() => {
            expect(screen.queryByTestId('loading-skeleton')).not.toBeInTheDocument();
        });
        expect(screen.getByText('Pipeline idea')).toBeInTheDocument();
    });

    it('shows an error state on failure and refetches on retry', async () => {
        api.vaultNotes.mockRejectedValueOnce(new Error('vault notes unavailable'));

        render(<Vault />);

        expect(await screen.findByText('vault notes unavailable')).toBeInTheDocument();
        const retryBtn = screen.getByRole('button', { name: 'Retry' });

        api.vaultNotes.mockResolvedValueOnce({ notes: [], total: 0 });
        fireEvent.click(retryBtn);

        await waitFor(() => {
            expect(api.vaultNotes).toHaveBeenCalledTimes(2);
        });
        expect(screen.queryByText('vault notes unavailable')).not.toBeInTheDocument();
    });

    it('shows an error, not "0 notes", when the notes request resolves a failure marker', async () => {
        api.vaultNotes.mockResolvedValueOnce(FAILED);

        render(<Vault />);

        expect(await screen.findByText('Vault notes unavailable')).toBeInTheDocument();
        expect(screen.getByText('store down')).toBeInTheDocument();
        expect(screen.queryByText('0 notes')).not.toBeInTheDocument();
        expect(screen.queryByText('No notes found')).not.toBeInTheDocument();

        api.vaultNotes.mockResolvedValueOnce({ notes: [], total: 0 });
        fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
        expect(await screen.findByText('No notes found')).toBeInTheDocument();
        expect(screen.queryByText('Vault notes unavailable')).not.toBeInTheDocument();
    });

    it('says the review queue failed instead of hiding it', async () => {
        api.vaultNotes.mockResolvedValue({ notes: [], total: 0 });
        api.vaultDashboard.mockResolvedValue(FAILED);

        render(<Vault />);

        expect(await screen.findByText('Review queue unavailable')).toBeInTheDocument();
        expect(screen.getByText('0 notes')).toBeInTheDocument();
    });

    it('shows a failed search as a failure with a retry, not as 0 results', async () => {
        api.vaultNotes.mockResolvedValue({ notes: [], total: 0 });
        api.vaultSearch.mockResolvedValueOnce(FAILED);

        render(<Vault />);
        await screen.findByText('No notes found');
        const input = screen.getByPlaceholderText('Search vault...');
        fireEvent.change(input, { target: { value: 'gamma' } });
        fireEvent.keyDown(input, { key: 'Enter' });

        expect(await screen.findByText('Vault search unavailable')).toBeInTheDocument();
        expect(screen.queryByText('0 search results')).not.toBeInTheDocument();

        api.vaultSearch.mockResolvedValueOnce({ results: [] });
        fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
        expect(await screen.findByText('0 search results')).toBeInTheDocument();
        expect(screen.queryByText('Vault search unavailable')).not.toBeInTheDocument();
    });

    it('ignores an activity log that arrives after another note was picked', async () => {
        const note = (id, title) => ({ id, title, domain: 'pipeline', status: 'inbox', vault_path: `pipeline/${id}.md` });
        api.vaultNotes.mockResolvedValue({ notes: [note('n1', 'First idea'), note('n2', 'Second idea')], total: 2 });
        let finishFirst;
        api.vaultActions.mockImplementation((id) => (
            id === 'n1' ? new Promise((resolve) => { finishFirst = resolve; }) : Promise.resolve({ actions: [] })
        ));

        render(<Vault />);
        fireEvent.click(await screen.findByText('First idea'));
        fireEvent.click(screen.getByText('Second idea'));
        await act(async () => { finishFirst(FAILED); });

        expect(screen.queryByText('Activity log unavailable')).not.toBeInTheDocument();
    });

    it('says the activity log failed for the selected note', async () => {
        api.vaultNotes.mockResolvedValue({
            notes: [{ id: 'n1', title: 'Pipeline idea', domain: 'pipeline', status: 'inbox', vault_path: 'pipeline/n1.md' }], total: 1,
        });
        api.vaultActions.mockResolvedValue(FAILED);

        render(<Vault />);
        fireEvent.click(await screen.findByText('Pipeline idea'));

        expect(await screen.findByText('Activity log unavailable')).toBeInTheDocument();
    });

    it('keeps a review item and says so when Approve fails, then clears the message on success', async () => {
        api.vaultNotes.mockResolvedValue({ notes: [], total: 0 });
        api.vaultDashboard.mockResolvedValue({
            review_items: [{ id: 'r1', title: 'Gamma idea', domain: 'alpha', priority: 'high' }],
        });
        api.vaultChangeStatus.mockResolvedValueOnce(FAILED);

        render(<Vault />);
        fireEvent.click(await screen.findByRole('button', { name: 'Approve' }));

        expect(await screen.findByText('Could not mark "Gamma idea" as approved')).toBeInTheDocument();
        expect(screen.getByText('store down')).toBeInTheDocument();
        expect(screen.getByText('Gamma idea')).toBeInTheDocument();
        expect(api.vaultChangeStatus).toHaveBeenCalledWith('r1', 'approved');
        expect(api.vaultNotes).toHaveBeenCalledTimes(1);
        expect(api.vaultDashboard).toHaveBeenCalledTimes(1);

        api.vaultChangeStatus.mockResolvedValueOnce({ id: 'r1', status: 'approved', updated: true });
        fireEvent.click(screen.getByRole('button', { name: 'Approve' }));
        await waitFor(() => expect(api.vaultDashboard).toHaveBeenCalledTimes(2));
        expect(screen.queryByText(/Could not mark/)).not.toBeInTheDocument();
    });

    it('says a failed Archive in the open note, and drops the message when another note is opened', async () => {
        const note = (id, title) => ({ id, title, domain: 'pipeline', status: 'inbox', vault_path: `pipeline/${id}.md` });
        api.vaultNotes.mockResolvedValue({ notes: [note('n1', 'First idea'), note('n2', 'Second idea')], total: 2 });
        api.vaultActions.mockResolvedValue({ actions: [] });
        api.vaultChangeStatus.mockResolvedValueOnce(FAILED);

        render(<Vault />);
        fireEvent.click(await screen.findByText('First idea'));
        fireEvent.click(await screen.findByRole('button', { name: 'Archive' }));

        expect(await screen.findByText('Could not mark "First idea" as archived')).toBeInTheDocument();
        expect(api.vaultNotes).toHaveBeenCalledTimes(1);

        fireEvent.click(screen.getByText('Second idea'));
        await waitFor(() => expect(screen.queryByText(/Could not mark/)).not.toBeInTheDocument());
    });

    it('says a failed sync, reloads nothing and frees the button', async () => {
        api.vaultNotes.mockResolvedValue({ notes: [], total: 0 });
        api.vaultSync.mockResolvedValueOnce(FAILED);

        render(<Vault />);
        await screen.findByText('No notes found');
        fireEvent.click(screen.getByRole('button', { name: 'Sync Now' }));

        expect(await screen.findByText('Vault sync failed')).toBeInTheDocument();
        expect(screen.getByText('store down')).toBeInTheDocument();
        expect(screen.getByRole('button', { name: 'Sync Now' })).not.toBeDisabled();
        expect(api.vaultNotes).toHaveBeenCalledTimes(1);

        api.vaultSync.mockResolvedValueOnce({ triggered: true, result: {} });
        fireEvent.click(screen.getByRole('button', { name: 'Sync Now' }));
        await waitFor(() => expect(api.vaultNotes).toHaveBeenCalledTimes(2));
        expect(await screen.findByRole('button', { name: 'Sync Now' })).not.toBeDisabled();
        expect(screen.queryByText('Vault sync failed')).not.toBeInTheDocument();
    });
});
