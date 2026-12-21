import React from 'react';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import Snapshots from '../views/Snapshots.jsx';
import { api } from '../api.js';

// Regression tests for Snapshots.jsx's list handling.
//
// api/routers/snapshots.py::get_latest_snapshots (:29-48) and
// ::get_snapshot_history (:51-63) both return a BARE array (list[dict]) —
// never `{snapshots: [...]}`. api.js's request helper never throws on
// network/HTTP/parse failure; it resolves an `{ error: true, status,
// message }` marker instead. The old code did
// `historyRes?.snapshots || historyRes || []` and
// `latestRes?.snapshots?.[0] || latestRes || null`, which:
//   - for the real bare-array contract, `res?.snapshots` is always
//     undefined, so history silently fell through to the raw array (this
//     one happened to work) while LATEST fell through to the *whole array*
//     instead of its first element (rendering a dash where a real date
//     belongs);
//   - for the error marker, the truthy non-array object flowed straight
//     into state and got treated as if it were snapshot data.

vi.mock('../api.js', () => ({
    api: {
        getSnapshotCategories: vi.fn(),
        getSnapshotLatest: vi.fn(),
        getSnapshotHistory: vi.fn(),
        compareSnapshots: vi.fn(),
    },
}));

const SNAP_A = {
    id: 1,
    created_at: '2026-09-10T12:00:00',
    payload: { silhouette_score: 0.42, n_clusters: 5 },
};
const SNAP_B = {
    id: 2,
    created_at: '2026-09-11T12:00:00',
    payload: { silhouette_score: 0.48, n_clusters: 5 },
};

const categoryList = (...names) => ({
    entries: names.map(category => ({ category, snapshot_count: 1, latest_snapshot_date: '2026-09-11' })),
    total: names.length, limit: 500, offset: 0, has_more: false,
});

describe('Snapshots list handling per the real API contract', () => {
    beforeEach(() => {
        api.getSnapshotCategories.mockReset();
        api.getSnapshotCategories.mockResolvedValue(categoryList('clustering', 'orthogonality'));
        api.getSnapshotLatest.mockReset();
        api.getSnapshotHistory.mockReset();
        api.compareSnapshots.mockReset();
    });

    it('takes the first element of a bare array for LATEST and renders its date (not a dash)', async () => {
        api.getSnapshotLatest.mockResolvedValue([SNAP_B]);
        api.getSnapshotHistory.mockResolvedValue([SNAP_A, SNAP_B]);

        render(<Snapshots />);

        await waitFor(() => {
            expect(screen.getByText('LATEST SNAPSHOT')).toBeInTheDocument();
        });

        // The real snapshot date must render, not the "-" fallback that
        // shows when `latest` ends up holding the whole array (which has no
        // `.created_at`/`.snapshot_date` of its own). It appears twice here
        // (LATEST card + its HISTORY row).
        expect(screen.getAllByText('2026-09-11 12:00:00').length).toBe(2);
        expect(screen.queryByText('-')).not.toBeInTheDocument();
    });

    it('renders a bare array of two history entries directly (no unwrapping needed)', async () => {
        api.getSnapshotLatest.mockResolvedValue([SNAP_B]);
        api.getSnapshotHistory.mockResolvedValue([SNAP_A, SNAP_B]);

        render(<Snapshots />);

        await waitFor(() => {
            expect(screen.getByText('2026-09-10 12:00:00')).toBeInTheDocument();
        });
        // SNAP_B's date appears twice: once in the LATEST card, once in HISTORY.
        expect(screen.getAllByText('2026-09-11 12:00:00').length).toBe(2);
        expect(screen.queryByText(/No snapshots found/)).not.toBeInTheDocument();
    });

    it('shows "No snapshots found for <category>" for a genuinely empty array', async () => {
        api.getSnapshotLatest.mockResolvedValue([]);
        api.getSnapshotHistory.mockResolvedValue([]);

        render(<Snapshots />);

        await waitFor(() => {
            expect(screen.getByText(/No snapshots found for clustering/)).toBeInTheDocument();
        });
        expect(screen.queryByText(/Snapshots unavailable/)).not.toBeInTheDocument();
        expect(screen.queryByText('Unexpected response')).not.toBeInTheDocument();
    });

    // api.js builds `message` from `parsed.detail || parsed.message || body`
    // — the server's own response text. That must never reach the user
    // verbatim; the marker's `status` alone drives category-only wording.
    it('shows category-only wording for the api.js error marker, never the backend message text', async () => {
        api.getSnapshotLatest.mockResolvedValue({
            error: true, status: 500, message: 'psycopg2.OperationalError: connection pool exhausted at 10.0.4.2',
        });
        api.getSnapshotHistory.mockResolvedValue({
            error: true, status: 500, message: 'psycopg2.OperationalError: connection pool exhausted at 10.0.4.2',
        });

        render(<Snapshots />);

        await waitFor(() => {
            expect(screen.getAllByText('Snapshots unavailable: the server answered with status 500.').length).toBeGreaterThan(0);
        });
        expect(screen.queryByText(/No snapshots found/)).not.toBeInTheDocument();
        expect(screen.queryByText(/psycopg2|connection pool exhausted|10\.0\.4\.2/)).not.toBeInTheDocument();
    });

    it('shows an explicit "Unexpected response" state for a malformed, non-array, non-error value', async () => {
        api.getSnapshotLatest.mockResolvedValue({ weird: 'shape' });
        api.getSnapshotHistory.mockResolvedValue({ weird: 'shape' });

        render(<Snapshots />);

        await waitFor(() => {
            expect(screen.getAllByText('Unexpected response from the snapshots service.').length).toBeGreaterThan(0);
        });
        expect(screen.queryByText(/No snapshots found/)).not.toBeInTheDocument();
    });

    it('shows category-only wording for the compare 404, not the store\'s own detail text', async () => {
        api.getSnapshotLatest.mockResolvedValue([]);
        api.getSnapshotHistory.mockResolvedValue([]);
        api.compareSnapshots.mockResolvedValue({
            error: true,
            status: 404,
            message: 'No snapshot found for category "clustering" on 2026-01-01',
        });

        render(<Snapshots />);
        await waitFor(() => {
            expect(screen.getByText(/No snapshots found for clustering/)).toBeInTheDocument();
        });

        // Only the toggle button reads "Compare" before compare mode is on.
        fireEvent.click(screen.getByText('Compare'));

        const dateInputs = await waitFor(() => {
            const inputs = document.querySelectorAll('input[type="date"]');
            expect(inputs.length).toBe(2);
            return inputs;
        });
        fireEvent.change(dateInputs[0], { target: { value: '2026-01-01' } });
        fireEvent.change(dateInputs[1], { target: { value: '2026-01-08' } });

        // Now the submit button ("Compare") is enabled alongside the toggle
        // ("Compare: ON") — pick the actual button element that isn't disabled.
        const runButton = screen.getAllByText('Compare').find(el => el.tagName === 'BUTTON' && !el.disabled);
        fireEvent.click(runButton);

        await waitFor(() => {
            expect(screen.getByText('Comparison failed: the comparison dates could not both be found.')).toBeInTheDocument();
        });
        expect(screen.queryByText(/No snapshot found for category/)).not.toBeInTheDocument();
    });

    // unavailableReason (Snapshots.jsx:32-40) classifies by res.status rather
    // than surfacing the backend's own message text. Each branch below needs
    // its own coverage: status 0 (network unreachable), 401/403 (auth), and
    // api.js's own 'Invalid JSON response' sentinel (a local constant api.js
    // produces itself, not backend text, so it's checked before status).

    it('shows "the server could not be reached" for a status:0 network failure, without crashing', async () => {
        api.getSnapshotLatest.mockResolvedValue({ error: true, status: 0, message: 'Failed to fetch' });
        api.getSnapshotHistory.mockResolvedValue({ error: true, status: 0, message: 'Failed to fetch' });

        expect(() => render(<Snapshots />)).not.toThrow();

        await waitFor(() => {
            expect(screen.getAllByText('Snapshots unavailable: the server could not be reached.').length).toBeGreaterThan(0);
        });
        expect(screen.queryByText(/Failed to fetch/)).not.toBeInTheDocument();
    });

    it('shows "not authorised" for a status:401 response, without crashing', async () => {
        api.getSnapshotLatest.mockResolvedValue({ error: true, status: 401, message: 'Not authenticated' });
        api.getSnapshotHistory.mockResolvedValue({ error: true, status: 401, message: 'Not authenticated' });

        expect(() => render(<Snapshots />)).not.toThrow();

        await waitFor(() => {
            expect(screen.getAllByText('Snapshots unavailable: not authorised.').length).toBeGreaterThan(0);
        });
        expect(screen.queryByText(/Not authenticated/)).not.toBeInTheDocument();
    });

    it('shows "not authorised" for a status:403 response, without crashing', async () => {
        api.getSnapshotLatest.mockResolvedValue({ error: true, status: 403, message: 'Forbidden' });
        api.getSnapshotHistory.mockResolvedValue({ error: true, status: 403, message: 'Forbidden' });

        expect(() => render(<Snapshots />)).not.toThrow();

        await waitFor(() => {
            expect(screen.getAllByText('Snapshots unavailable: not authorised.').length).toBeGreaterThan(0);
        });
        expect(screen.queryByText(/^Forbidden$/)).not.toBeInTheDocument();
    });

    it('shows "the server sent an unreadable response" for api.js\'s Invalid JSON response sentinel, without crashing', async () => {
        api.getSnapshotLatest.mockResolvedValue({ error: true, status: 200, message: 'Invalid JSON response' });
        api.getSnapshotHistory.mockResolvedValue({ error: true, status: 200, message: 'Invalid JSON response' });

        expect(() => render(<Snapshots />)).not.toThrow();

        await waitFor(() => {
            expect(screen.getAllByText('Snapshots unavailable: the server sent an unreadable response.').length).toBeGreaterThan(0);
        });
        expect(screen.queryByText('Snapshots unavailable: the server answered with status 200.')).not.toBeInTheDocument();
    });
});

// The view used to hardcode eight categories, so every other one written to
// analytical_snapshots could not be opened.
describe('Snapshots categories come from GET /snapshots/categories', () => {
    beforeEach(() => {
        api.getSnapshotCategories.mockReset();
        api.getSnapshotLatest.mockReset();
        api.getSnapshotHistory.mockReset();
        api.getSnapshotLatest.mockResolvedValue([]);
        api.getSnapshotHistory.mockResolvedValue([]);
    });

    it('offers the categories the server reports and opens one of them', async () => {
        api.getSnapshotCategories.mockResolvedValue(categoryList('alpha101', 'clustering', 'sector_flows'));

        render(<Snapshots />);

        fireEvent.click(await screen.findByRole('button', { name: 'sector flows' }));

        expect(await screen.findByText('No snapshots found for sector flows')).toBeInTheDocument();
        expect(api.getSnapshotHistory).toHaveBeenLastCalledWith('sector_flows');
        expect(screen.getByRole('button', { name: 'alpha101' })).toBeInTheDocument();
        expect(screen.queryByRole('button', { name: 'options scan' })).not.toBeInTheDocument();
    });

    it('opens the first reported category when the default has no snapshots, ignoring the late first load', async () => {
        let resolveFirst;
        api.getSnapshotCategories.mockResolvedValue(categoryList('alpha101'));
        api.getSnapshotLatest.mockImplementation((category) => (category === 'clustering'
            ? new Promise((resolve) => { resolveFirst = resolve; }) : Promise.resolve([SNAP_B])));
        api.getSnapshotHistory.mockImplementation((category) => Promise.resolve(category === 'clustering' ? [SNAP_A] : [SNAP_B]));

        render(<Snapshots />);

        expect((await screen.findAllByText('2026-09-11 12:00:00')).length).toBe(2);
        resolveFirst([SNAP_A]);
        await new Promise((resolve) => { setTimeout(resolve, 0); });
        expect(screen.queryByText('2026-09-10 12:00:00')).not.toBeInTheDocument();
    });

    it('says the list failed, keeps the core categories usable, and retries', async () => {
        api.getSnapshotCategories.mockResolvedValueOnce({ error: true, status: 503, message: 'snapshot_store_unavailable' });

        render(<Snapshots />);

        expect(await screen.findByText('Category list unavailable')).toBeInTheDocument();
        expect(screen.getByText('Only the core pipeline categories are shown: the server answered with status 503.')).toBeInTheDocument();
        expect(screen.queryByText(/snapshot_store_unavailable/)).not.toBeInTheDocument();
        expect(screen.getByRole('button', { name: 'options scan' })).toBeInTheDocument();

        api.getSnapshotCategories.mockResolvedValueOnce(categoryList('clustering', 'sector_flows'));
        fireEvent.click(screen.getByRole('button', { name: 'Retry' }));

        expect(await screen.findByRole('button', { name: 'sector flows' })).toBeInTheDocument();
        expect(screen.queryByText('Category list unavailable')).not.toBeInTheDocument();
        expect(screen.queryByRole('button', { name: 'options scan' })).not.toBeInTheDocument();
    });

    it('reports a body with no entries list as unreadable, not as an empty list', async () => {
        api.getSnapshotCategories.mockResolvedValue({ weird: 'shape' });

        render(<Snapshots />);

        expect(await screen.findByText('Only the core pipeline categories are shown: the server sent an unreadable response.')).toBeInTheDocument();
        expect(screen.queryByText('No snapshot categories recorded yet')).not.toBeInTheDocument();
    });

    it('says so when the server has no categories yet', async () => {
        api.getSnapshotCategories.mockResolvedValue(categoryList());

        render(<Snapshots />);

        expect(await screen.findByText('No snapshot categories recorded yet')).toBeInTheDocument();
        expect(screen.queryByText('Category list unavailable')).not.toBeInTheDocument();
    });
});
