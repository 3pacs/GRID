import React from 'react';
import { render, screen, fireEvent, waitFor } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import Models from '../views/Models.jsx';
import { api } from '../api.js';

const storeState = {
    allModels: [],
    productionModels: {},
    setAllModels: vi.fn((m) => { storeState.allModels = m; }),
    setProductionModels: vi.fn((m) => { storeState.productionModels = m; }),
    addNotification: vi.fn(),
};

vi.mock('../api.js', () => ({
    api: {
        getModels: vi.fn(),
        getProductionModels: vi.fn(),
        transitionModel: vi.fn(),
    },
}));

// The real switch asks for the model name first; only its onKill call matters here.
vi.mock('../components/KillSwitch.jsx', () => ({
    default: ({ modelId, onKill }) => <button onClick={() => onKill(modelId)}>Kill for test</button>,
}));

vi.mock('../store.js', () => ({
    default: vi.fn(() => storeState),
}));

function deferred() {
    let resolve;
    const promise = new Promise((res) => { resolve = res; });
    return { promise, resolve };
}

describe('Models view async data', () => {
    beforeEach(() => {
        storeState.allModels = [];
        storeState.productionModels = {};
        storeState.setAllModels.mockClear();
        storeState.setProductionModels.mockClear();
        storeState.addNotification.mockClear();
        api.transitionModel.mockReset();
        api.getModels.mockReset();
        api.getProductionModels.mockReset();
        api.getProductionModels.mockResolvedValue({ models: {} });
    });

    it('shows a loading skeleton while fetching, then renders the registered models', async () => {
        const gate = deferred();
        api.getModels.mockImplementation(() => gate.promise);

        render(<Models />);

        expect(screen.getAllByTestId('loading-skeleton').length).toBeGreaterThan(0);

        gate.resolve({ models: [{ id: 'm1', name: 'alpha-v2', version: 3, state: 'STAGING', layer: 'TACTICAL' }] });

        await waitFor(() => {
            expect(screen.queryByTestId('loading-skeleton')).not.toBeInTheDocument();
        });
        expect(storeState.setAllModels).toHaveBeenCalledWith([
            { id: 'm1', name: 'alpha-v2', version: 3, state: 'STAGING', layer: 'TACTICAL' },
        ]);
    });

    it('shows an error state on failure and refetches on retry', async () => {
        api.getModels.mockRejectedValueOnce(new Error('model registry unavailable'));

        render(<Models />);

        expect(await screen.findByText('model registry unavailable')).toBeInTheDocument();
        const retryBtn = screen.getByRole('button', { name: 'Retry' });

        api.getModels.mockResolvedValueOnce({ models: [] });
        fireEvent.click(retryBtn);

        await waitFor(() => {
            expect(api.getModels).toHaveBeenCalledTimes(2);
        });
        expect(screen.queryByText('model registry unavailable')).not.toBeInTheDocument();
    });

    // Item #19 (Wave 3 triage report): a PRODUCTION row created from a
    // PASSED hypothesis (hypothesis_id set) is autoresearch lineage, not an
    // actively maintained model — the view must say so, with the row's own
    // date, rather than presenting it as current.
    it('shows an autoresearch-lineage banner when a PRODUCTION model has a hypothesis_id', async () => {
        storeState.productionModels = {
            REGIME: {
                id: 42, name: 'regime-autoresearch-v1', version: '1',
                hypothesis_id: 7, created_at: '2026-03-25T00:00:00Z',
            },
        };
        api.getModels.mockResolvedValue({ models: [] });
        api.getProductionModels.mockResolvedValue({ models: storeState.productionModels });

        render(<Models />);

        await waitFor(() => expect(screen.queryByTestId('loading-skeleton')).not.toBeInTheDocument());

        const banner = screen.getByTestId('models-autoresearch-banner');
        expect(banner.textContent).toContain('regime-autoresearch-v1');
        expect(banner.textContent).toContain('2026-03-25');
        expect(banner.textContent).toContain('not an actively');
    });

    it('does not show the autoresearch banner when no PRODUCTION model has a hypothesis_id', async () => {
        storeState.productionModels = {
            REGIME: { id: 9, name: 'regime-maintained', version: '2', hypothesis_id: null, created_at: '2026-09-01T00:00:00Z' },
        };
        api.getModels.mockResolvedValue({ models: [] });
        api.getProductionModels.mockResolvedValue({ models: storeState.productionModels });

        render(<Models />);

        await waitFor(() => expect(screen.queryByTestId('loading-skeleton')).not.toBeInTheDocument());

        expect(screen.queryByTestId('models-autoresearch-banner')).not.toBeInTheDocument();
    });

    // api.js never rejects: a failed request resolves this marker. Either half
    // failing would otherwise read as "no models" or a production slot of "None".
    it.each([
        ['registry', () => api.getModels.mockResolvedValueOnce({ error: true, status: 503, message: 'store down' })],
        ['production', () => {
            api.getModels.mockResolvedValueOnce({ models: [] });
            api.getProductionModels.mockResolvedValueOnce({ error: true, status: 503, message: 'store down' });
        }],
    ])('shows an error, not empty slots, when the %s request resolves a failure marker', async (_, arrange) => {
        api.getModels.mockResolvedValue({ models: [] });
        arrange();

        render(<Models />);

        expect(await screen.findByText('Model registry unavailable')).toBeInTheDocument();
        expect(screen.getByText('store down')).toBeInTheDocument();
        expect(screen.queryByText('None')).not.toBeInTheDocument();
        expect(storeState.setAllModels).not.toHaveBeenCalled();
        expect(storeState.setProductionModels).not.toHaveBeenCalled();

        fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
        await waitFor(() => expect(storeState.setAllModels).toHaveBeenCalledWith([]));
        expect(screen.queryByText('Model registry unavailable')).not.toBeInTheDocument();
    });

    // Every way to change a model's state, and what the operator is told.
    const WRITES = [
        ['Promote to Staging', 'SHADOW', ['Promote to Staging'], 'STAGING',
            'Transition to STAGING failed: store down', 'Model transitioned to STAGING'],
        ['Retire', 'SHADOW', ['Retire', 'CONFIRM'], 'RETIRED',
            'Transition to RETIRED failed: store down', 'Model transitioned to RETIRED'],
        ['the kill switch', 'PRODUCTION', ['Kill for test'], 'RETIRED',
            'Model was not retired: store down', 'Model retired'],
    ];

    async function pressThrough(state, buttons) {
        api.getModels.mockResolvedValue({ models: [{ id: 'm1', name: 'alpha-v2', version: 3, state, layer: 'TACTICAL' }] });
        render(<Models />);
        fireEvent.click(await screen.findByText('alpha-v2'));
        for (const name of buttons) fireEvent.click(await screen.findByRole('button', { name }));
    }

    it.each(WRITES)('reports a failed request from %s as a failure and reloads nothing', async (_, state, buttons, target, failed) => {
        api.transitionModel.mockResolvedValueOnce({ error: true, status: 503, message: 'store down' });

        await pressThrough(state, buttons);

        await waitFor(() => expect(storeState.addNotification).toHaveBeenCalledTimes(1));
        expect(storeState.addNotification).toHaveBeenCalledWith('error', failed);
        expect(api.transitionModel).toHaveBeenCalledWith('m1', expect.objectContaining({ new_state: target }));
        expect(api.getModels).toHaveBeenCalledTimes(1);
        await waitFor(() => expect(screen.queryByRole('button', { name: 'CONFIRM' })).not.toBeInTheDocument());
    });

    it.each(WRITES)('reports success from %s only when the request worked', async (_, state, buttons, target, _failed, done) => {
        api.transitionModel.mockResolvedValueOnce({ status: 'transitioned', model_id: 'm1', new_state: target });

        await pressThrough(state, buttons);

        await waitFor(() => expect(storeState.addNotification).toHaveBeenCalledTimes(1));
        expect(storeState.addNotification).toHaveBeenCalledWith('success', done);
        await waitFor(() => expect(api.getModels).toHaveBeenCalledTimes(2));
    });

    // A click that reaches the row closes it, and the name prompt with it.
    it('keeps the model open when the kill switch is clicked', async () => {
        api.transitionModel.mockResolvedValueOnce({ error: true, status: 503, message: 'store down' });

        await pressThrough('PRODUCTION', ['Kill for test']);

        await waitFor(() => expect(storeState.addNotification).toHaveBeenCalledTimes(1));
        expect(screen.getByRole('button', { name: 'Kill for test' })).toBeInTheDocument();
    });
});
