import React from 'react';
import { act, render, screen, waitFor } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { api } from '../api.js';

// Actor markers on the Geo Flows map: round under the 45-degree pitch, sized by
// influence in pixels, and the tooltip reads influence on a 0-100% scale even
// for actors stored as percents.

vi.mock('../api.js', () => ({
    api: {
        get: vi.fn(),
    },
}));

vi.mock('maplibre-gl', () => ({
    Map: class {
        on() { return this; }
        jumpTo() {}
        remove() {}
    },
    getWorkerUrl: () => '',
    setWorkerUrl: () => {},
}));

vi.mock('@deck.gl/react', () => ({
    default: () => null,
}));

// Record what each deck.gl layer was built with.
const layerState = vi.hoisted(() => ({ scatter: [] }));
vi.mock('@deck.gl/layers', () => ({
    ArcLayer: class { constructor(props) { this.props = props; } },
    ScatterplotLayer: class {
        constructor(props) {
            this.props = props;
            layerState.scatter.push(props);
        }
    },
}));
vi.mock('@deck.gl/aggregation-layers', () => ({
    HeatmapLayer: class { constructor(props) { this.props = props; } },
}));

if (typeof globalThis.ResizeObserver === 'undefined') {
    globalThis.ResizeObserver = class {
        observe() {}
        unobserve() {}
        disconnect() {}
    };
}
HTMLCanvasElement.prototype.getContext = vi.fn(() => ({}));
if (typeof window.URL.createObjectURL !== 'function') {
    window.URL.createObjectURL = vi.fn(() => 'blob:mock');
}

const {
    default: GeoFlows,
    influence01,
    formatInfluence,
    actorRadiusPx,
    ACTOR_RADIUS_MIN_PX,
    ACTOR_RADIUS_MAX_PX,
} = await import('../views/GeoFlows.jsx');

describe('influence01 / formatInfluence', () => {
    it('keeps a 0-1 value as it is', () => {
        expect(influence01(0.5)).toBe(0.5);
        expect(influence01(1)).toBe(1);
        expect(formatInfluence(0.95)).toBe('95%');
    });

    it('reads a value above 1 as a percent, not a fraction (no "5500%")', () => {
        expect(influence01(55)).toBeCloseTo(0.55);
        expect(formatInfluence(55)).toBe('55%');
        expect(formatInfluence(95)).toBe('95%');
    });

    it('clamps and treats missing or unreadable values as 0', () => {
        expect(influence01(250)).toBe(1);
        expect(influence01(-0.2)).toBe(0);
        expect(influence01(null)).toBe(0);
        expect(influence01(undefined)).toBe(0);
        expect(influence01('n/a')).toBe(0);
        expect(formatInfluence(undefined)).toBe('0%');
    });
});

describe('actorRadiusPx', () => {
    it('runs from the minimum to the maximum pixel radius with influence', () => {
        expect(actorRadiusPx(0)).toBe(ACTOR_RADIUS_MIN_PX);
        expect(actorRadiusPx(1)).toBe(ACTOR_RADIUS_MAX_PX);
        expect(actorRadiusPx(0.5)).toBeGreaterThan(ACTOR_RADIUS_MIN_PX);
        expect(actorRadiusPx(0.5)).toBeLessThan(ACTOR_RADIUS_MAX_PX);
    });

    it('sizes a percent-stored actor the same as its 0-1 twin', () => {
        expect(actorRadiusPx(55)).toBeCloseTo(actorRadiusPx(0.55));
    });

    it('tells actors apart: a stronger actor gets a larger marker', () => {
        expect(actorRadiusPx(0.9)).toBeGreaterThan(actorRadiusPx(0.3));
    });
});

describe('GeoFlows actor layer', () => {
    beforeEach(() => {
        api.get.mockReset();
        layerState.scatter.length = 0;
        api.get.mockImplementation((path) => {
            if (path.includes('/geo/flows')) return Promise.resolve({ flows: [] });
            if (path.includes('/geo/actors')) {
                return Promise.resolve({
                    actors: [
                        { id: 1, name: 'Percent Actor', lat: 24.7, lng: 46.7, category: 'billionaire', influence: 55 },
                        { id: 2, name: 'Fraction Actor', lat: 40.7, lng: -74.0, category: 'institutional', influence: 0.3 },
                    ],
                });
            }
            return Promise.resolve({ density: [] });
        });
    });

    async function latestScatterProps() {
        render(<GeoFlows />);
        await waitFor(() => {
            expect(layerState.scatter.some(p => (p.data || []).length === 2)).toBe(true);
        });
        return [...layerState.scatter].reverse().find(p => (p.data || []).length === 2);
    }

    it('draws markers facing the camera, sized in pixels, so they stay round under the pitch', async () => {
        const props = await latestScatterProps();
        expect(props.billboard).toBe(true);
        expect(props.radiusUnits).toBe('pixels');
        expect(props.radiusMaxPixels).toBe(ACTOR_RADIUS_MAX_PX);
        const [pct, frac] = props.data;
        expect(props.getRadius(pct)).toBeCloseTo(actorRadiusPx(0.55));
        expect(props.getRadius(frac)).toBeCloseTo(actorRadiusPx(0.3));
        expect(props.getRadius(pct)).toBeLessThanOrEqual(ACTOR_RADIUS_MAX_PX);
    });

    it('shows a percent-stored actor as 55% in the tooltip, not 5500%', async () => {
        const props = await latestScatterProps();
        act(() => {
            props.onHover({ object: props.data[0], x: 100, y: 100 });
        });
        expect(await screen.findByText('Influence: 55%')).toBeInTheDocument();
        expect(screen.queryByText(/5500%/)).toBeNull();
    });
});
