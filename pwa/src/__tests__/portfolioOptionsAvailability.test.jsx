import React from 'react';
import { render, screen } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import Portfolio, { optionsWinRate } from '../views/Portfolio.jsx';
import { api } from '../api.js';

vi.mock('../api.js', () => ({ api: { getPortfolio: vi.fn() } }));
vi.mock('../hooks/useDevice.js', () => ({ useDevice: () => ({ isMobile: false }) }));

const basePortfolio = {
    total_value: 0,
    total_pnl_1d: 0,
    total_pnl_1d_pct: 0,
    total_pnl_1m: 0,
    positions: [],
    allocation: { by_sector: {}, by_asset_type: {} },
    risk_metrics: {
        concentration_top3: 0,
        beta_weighted: 0,
        sector_diversification_score: 0,
    },
};

describe('portfolio options availability', () => {
    beforeEach(() => api.getPortfolio.mockReset());

    it('shows unavailable instead of fabricated options metrics after query failure', async () => {
        api.getPortfolio.mockResolvedValue({
            ...basePortfolio,
            options_pnl: {
                status: 'unavailable', total_recommendations: null,
                wins: null, losses: null, open: null, total_return: null,
            },
        });
        render(<Portfolio />);
        expect(await screen.findByText('Options recommendations are currently unavailable.')).toBeInTheDocument();
        expect(screen.queryByText('No options recommendations tracked yet.')).not.toBeInTheDocument();
        expect(screen.queryByText('nullW / nullL')).not.toBeInTheDocument();
    });

    it('keeps a checked empty aggregate distinct from unavailable', async () => {
        api.getPortfolio.mockResolvedValue({
            ...basePortfolio,
            options_pnl: {
                status: 'available', total_recommendations: 0,
                wins: 0, losses: 0, open: 0, total_return: 0,
            },
        });
        render(<Portfolio />);
        expect(await screen.findByText('No options recommendations tracked yet.')).toBeInTheDocument();
        expect(screen.queryByText('Options recommendations are currently unavailable.')).not.toBeInTheDocument();
    });

    it('shows no win rate, with a reason, when nothing is scored (#1583: never NaN%)', async () => {
        api.getPortfolio.mockResolvedValue({
            ...basePortfolio,
            options_pnl: {
                status: 'available', total_recommendations: 3,
                wins: 0, losses: 0, open: 2, awaiting_settlement: 1, total_return: null,
            },
        });
        render(<Portfolio />);
        expect(await screen.findByText('no recommendation scored yet')).toBeInTheDocument();
        expect(screen.queryByText(/NaN/)).not.toBeInTheDocument();
        expect(screen.getByText('no scored return yet')).toBeInTheDocument();
        expect(screen.getByText('active · 1 awaiting settlement')).toBeInTheDocument();
    });

    it('rounds the total return only at display, as a percent (#1583)', async () => {
        api.getPortfolio.mockResolvedValue({
            ...basePortfolio,
            options_pnl: {
                status: 'available', total_recommendations: 2,
                wins: 1, losses: 1, open: 0, awaiting_settlement: 0, total_return: 0.0037,
            },
        });
        render(<Portfolio />);
        expect(await screen.findByText('+0.37%')).toBeInTheDocument();
        expect(screen.getByText('50.0%')).toBeInTheDocument();
        expect(screen.getByText('1W / 1L')).toBeInTheDocument();
    });

    it('optionsWinRate is null for 0/0 and for missing counts', () => {
        expect(optionsWinRate(0, 0)).toBeNull();
        expect(optionsWinRate(null, null)).toBeNull();
        expect(optionsWinRate(undefined, 2)).toBeNull();
        expect(optionsWinRate(-1, 2)).toBeNull();
        expect(optionsWinRate(3, 1)).toBe(0.75);
        expect(optionsWinRate(0, 4)).toBe(0);
    });
});
