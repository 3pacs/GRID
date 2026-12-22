import React from 'react';
import { render, screen } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import { DetailPanel, StatsBar } from '../views/AppArchitecture.jsx';

vi.mock('../api.js', () => ({ api: { getArchitecture: vi.fn() } }));

describe('AppArchitecture shows unknown as unknown (GR0088)', () => {
    it('a count the API could not read is --, never 0', () => {
        render(<StatsBar stats={{
            total_modules: 20, total_pullers: null, total_features: null, total_resolved: null,
            total_raw: null, api_endpoints: null, frontend_views: 90, tests: 1200,
        }} />);
        expect(screen.getAllByText('--')).toHaveLength(5);
        expect(screen.queryByText('0')).toBeNull();
    });

    it('real counts are shown, a real zero included', () => {
        render(<StatsBar stats={{
            total_modules: 20, total_pullers: 48, total_features: 1234, total_resolved: 56000,
            total_raw: 0, api_endpoints: 900, frontend_views: 90, tests: 1200,
        }} />);
        expect(screen.getByText('48')).toBeInTheDocument();
        expect(screen.getByText('56K')).toBeInTheDocument();
        expect(screen.getByText('0.0M')).toBeInTheDocument();
        expect(screen.queryByText('--')).toBeNull();
    });

    it('a module nothing checks says why its status is unknown', () => {
        render(<DetailPanel
            node={{ id: 'sleuth', label: 'Sleuth', type: 'engine', status: 'unknown', status_reason: 'no health check runs for this module' }}
            flows={[]} onClose={() => {}}
        />);
        expect(screen.getByText('unknown')).toBeInTheDocument();
        expect(screen.getByText('no health check runs for this module')).toBeInTheDocument();
    });
});
