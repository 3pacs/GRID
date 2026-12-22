import React from 'react';
import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import Graph from 'graphology';

const mocks = vi.hoisted(() => ({
    api: {
        getCanvasGraph: vi.fn(), getNodeDetail: vi.fn(), createBoard: vi.fn(),
        saveBoard: vi.fn(), expandNode: vi.fn(), expandCanvasNode: vi.fn(),
    },
}));
vi.mock('../api.js', () => ({ api: mocks.api }));
vi.mock('../hooks/useEventStream.js', () => ({ useEventStream: vi.fn() }));
vi.mock('../canvas/hooks/useKeyboardShortcuts.js', () => ({ useKeyboardShortcuts: vi.fn() }));
vi.mock('../canvas/hooks/useCommunities.js', () => ({
    useCommunities: () => ({ communities: new Map(), communityColors: {}, communityLabels: {} }),
}));
vi.mock('../canvas/SigmaGraph.jsx', () => ({ default: () => <div>Graph overview</div> }));
vi.mock('../canvas/LayerControls.jsx', () => ({ default: () => null }));
vi.mock('../canvas/TemporalScrubber.jsx', () => ({ default: () => null }));
vi.mock('../canvas/ContextMenu.jsx', () => ({ default: () => null }));
vi.mock('../canvas/panels/DetailPanel.jsx', () => ({
    default: ({ onExpand }) => <button onClick={onExpand}>Expand selected</button>,
}));
vi.mock('../canvas/panels/SweepPanel.jsx', () => ({ default: () => null }));

import useCanvasStore from '../canvas/CanvasStore.js';
import GothamCanvas from '../canvas/GothamCanvas.jsx';

// api.js never rejects: a failed request resolves this marker.
const FAILED = { error: true, status: 503, message: 'store down' };
const SAVE_FAILED = 'Save failed. Your canvas changes were not persisted: store down';

async function mountCanvas(state = {}) {
    useCanvasStore.setState(state);
    render(<GothamCanvas />);
    await waitFor(() => expect(useCanvasStore.getState().graph.hasNode('a:root')).toBe(true));
}

const save = () => fireEvent.click(screen.getByRole('button', { name: 'Save' }));

describe('Canvas writes', () => {
    beforeEach(() => {
        Object.values(mocks.api).forEach((fn) => fn.mockReset());
        sessionStorage.clear();
        window.history.replaceState(null, '', '#/canvas');
        window.innerWidth = 1200;
        useCanvasStore.setState({
            graph: new Graph(), selectedNode: null, detailPanelOpen: false, detailData: null, loading: false,
            contextMenu: { visible: false }, activeLayers: new Set(['financial', 'insider']), boardId: null,
            boardName: 'Untitled Investigation', searchQuery: '', sweep: null, verdictsByTicker: {},
        });
        mocks.api.getCanvasGraph.mockResolvedValue({
            nodes: [{ id: 'a:root', type: 'actor', label: 'Root', x: 12, y: 34 }], edges: [],
        });
        mocks.api.getNodeDetail.mockResolvedValue({ error: true });
    });
    afterEach(cleanup);

    it('says a failed save of an existing board, and clears the message once a save works', async () => {
        mocks.api.saveBoard.mockResolvedValueOnce(FAILED);
        await mountCanvas({ boardId: 'board-1' });
        save();

        expect(await screen.findByText(SAVE_FAILED)).toBeInTheDocument();
        expect(useCanvasStore.getState().graph.hasNode('a:root')).toBe(true);

        mocks.api.saveBoard.mockResolvedValueOnce({ id: 'board-1', status: 'updated' });
        save();
        await waitFor(() => expect(screen.queryByText(SAVE_FAILED)).not.toBeInTheDocument());
        expect(mocks.api.createBoard).not.toHaveBeenCalled();
    });

    it('says a new board could not be created and saves nothing', async () => {
        mocks.api.createBoard.mockResolvedValueOnce(FAILED);
        await mountCanvas();
        save();

        expect(await screen.findByText(SAVE_FAILED)).toBeInTheDocument();
        expect(mocks.api.saveBoard).not.toHaveBeenCalled();
        expect(useCanvasStore.getState().boardId).toBeNull();
    });

    it('saves again to the board it created when only the first save failed', async () => {
        mocks.api.createBoard.mockResolvedValueOnce({ id: 'board-2', name: 'Untitled Investigation' });
        mocks.api.saveBoard.mockResolvedValueOnce(FAILED).mockResolvedValueOnce({ id: 'board-2', status: 'updated' });
        await mountCanvas();
        save();
        expect(await screen.findByText(SAVE_FAILED)).toBeInTheDocument();

        save();
        await waitFor(() => expect(screen.queryByText(SAVE_FAILED)).not.toBeInTheDocument());
        expect(mocks.api.createBoard).toHaveBeenCalledTimes(1);
        expect(mocks.api.saveBoard.mock.calls.map(([id]) => id)).toEqual(['board-2', 'board-2']);
    });

    it('runs one Save at a time: a second click while a new board is being created does nothing', async () => {
        let resolveCreate;
        mocks.api.createBoard.mockReturnValueOnce(new Promise((resolve) => { resolveCreate = resolve; }));
        mocks.api.saveBoard.mockResolvedValue({ id: 'board-1', status: 'updated' });
        await mountCanvas();
        const button = screen.getByRole('button', { name: 'Save' });
        fireEvent.click(button);
        fireEvent.click(button);

        expect(mocks.api.createBoard).toHaveBeenCalledTimes(1);
        expect(button).toBeDisabled();
        expect(button).toHaveTextContent('Saving…');

        await act(async () => resolveCreate({ id: 'board-1', name: 'Untitled Investigation' }));
        await waitFor(() => expect(button).not.toBeDisabled());
        expect(button).toHaveTextContent('Save');
        expect(mocks.api.saveBoard.mock.calls.map(([id]) => id)).toEqual(['board-1']);

        save();
        await waitFor(() => expect(mocks.api.saveBoard).toHaveBeenCalledTimes(2));
        expect(mocks.api.createBoard).toHaveBeenCalledTimes(1);
        expect(mocks.api.saveBoard.mock.calls.map(([id]) => id)).toEqual(['board-1', 'board-1']);
    });

    it('frees the Save button after a failed save, and the retry reuses the board it created', async () => {
        mocks.api.createBoard.mockResolvedValueOnce({ id: 'board-3', name: 'Untitled Investigation' });
        mocks.api.saveBoard.mockResolvedValueOnce(FAILED).mockResolvedValueOnce({ id: 'board-3', status: 'updated' });
        await mountCanvas();
        save();
        expect(await screen.findByText(SAVE_FAILED)).toBeInTheDocument();
        const button = screen.getByRole('button', { name: 'Save' });
        expect(button).not.toBeDisabled();

        fireEvent.click(button);
        await waitFor(() => expect(screen.queryByText(SAVE_FAILED)).not.toBeInTheDocument());
        expect(mocks.api.createBoard).toHaveBeenCalledTimes(1);
        expect(mocks.api.saveBoard.mock.calls.map(([id]) => id)).toEqual(['board-3', 'board-3']);
    });

    it('says a node could not be expanded, and clears that once an expansion works', async () => {
        mocks.api.expandCanvasNode.mockResolvedValue(FAILED);
        mocks.api.expandNode.mockResolvedValueOnce(FAILED);
        await mountCanvas({ boardId: 'board-1' });
        act(() => useCanvasStore.getState().selectNode('a:root', 'actor'));
        fireEvent.click(await screen.findByRole('button', { name: 'Expand selected' }));

        expect(await screen.findByText('The node could not be expanded: store down')).toBeInTheDocument();
        expect(useCanvasStore.getState().graph.order).toBe(1);

        mocks.api.expandNode.mockResolvedValueOnce({
            new_nodes: [{ id: 'a:next', type: 'actor', name: 'Next' }], new_edges: [],
        });
        fireEvent.click(screen.getByRole('button', { name: 'Expand selected' }));
        await waitFor(() => expect(useCanvasStore.getState().graph.hasNode('a:next')).toBe(true));
        await waitFor(() => expect(screen.queryByText(/could not be expanded/)).not.toBeInTheDocument());
    });
});
