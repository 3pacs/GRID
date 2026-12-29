import React from 'react';
import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import {
    ConvictionCard, VERDICT_COLORS, modelCounts, summarizeDecision, tickerFromNode,
} from '../canvas/panels/DetailPanel.jsx';
import { colors } from '../styles/shared.js';

vi.mock('../api.js', () => ({
    api: { getConvictionDecision: vi.fn() },
}));

const DECISION = {
    ticker: 'NVDA',
    horizon_days: 90,
    unified_verdict: 'low',
    verdict_reasons: ['only 40% of signal weight has a calibrated scorecard (floor 50%)'],
    provenance_report: {
        verdict: 'low',
        verdict_reason: 'only 40% of signal weight has a calibrated scorecard (floor 50%)',
        confidence: 0.71,
        aggregate_conviction: 1.0,
        direction: 'bullish',
        layers_present: 11,
        layers_total: 16,
        evidence_coverage: 0.4,
        signal_evidence: [
            { signal_source: 'flow_momentum', shapley_weight: 0.6, classification: 'no_history' },
            { signal_source: 'regime_contrarian', shapley_weight: 0.4, classification: 'strong' },
        ],
    },
    trade_ticket: { kelly_size_pct: 0.02 },
    stage_errors: { red_team: 'llm unavailable' },
};

const LEAN = {
    direction: 'up',
    status: 'partial',
    raw_signed_support: 0.84,
    models: { up: 3, down: 0, neutral: 0, total: 3 },
    base_probability: null,
    input_age_hours: null,
    missing: { checks: [], layers: [], receipts: ['credit'] },
};
const NO_TICKET = {
    ticket_allowed: false,
    reason: 'No eligible evidence: 1 of 1 inputs have no signed receipt of what they said when GRID read them.',
};

describe('tickerFromNode', () => {
    it('prefers data.ticker and strips the canvas prefix', () => {
        expect(tickerFromNode({ id: 't:nvda', data: {} })).toBe('NVDA');
        expect(tickerFromNode({ id: 'x', data: { ticker: 'amd' } })).toBe('AMD');
        expect(tickerFromNode(null)).toBe('');
    });
});

describe('summarizeDecision', () => {
    it('surfaces the verdict, its reason, coverage and the top evidence', () => {
        const s = summarizeDecision(DECISION);
        expect(s.verdict).toBe('low');
        expect(s.reason).toMatch(/calibrated scorecard/);
        expect(s.layersPresent).toBe(11);
        expect(s.layersTotal).toBe(16);
        expect(s.evidenceCoverage).toBeCloseTo(0.4);
        expect(s.evidence[0].signal_source).toBe('flow_momentum');
        expect(s.kellyPct).toBe(0.02);
        expect(s.stageErrors).toEqual(['red_team']);
        expect(summarizeDecision(null)).toBeNull();
    });
});

describe('modelCounts', () => {
    it('says which models the counts cover when they are not all of them', () => {
        expect(modelCounts({ up: 6, down: 3, neutral: 1, total: 14 })).toBe('6 up, 3 down of the 10 heaviest (14 in all)');
        expect(modelCounts({ up: 6, down: 3, neutral: 1, total: 10 })).toBe('6 up, 3 down of 10');
        expect(modelCounts({ up: 0, down: 0, neutral: 0, total: 0 })).toBe('0 up, 0 down of 0');
        expect(modelCounts({ up: 0, down: 0, neutral: 0, total: null })).toBe('unknown');
        expect(modelCounts(undefined)).toBe('unknown');
    });
});

describe('ConvictionCard', () => {
    it('runs the stack on demand at the chosen horizon and renders the verdict and why', async () => {
        const fetchDecision = vi.fn().mockResolvedValue(DECISION);
        render(<ConvictionCard ticker="NVDA" fetchDecision={fetchDecision} />);

        expect(screen.getByText(/Runs the full decision stack for NVDA/)).toBeTruthy();
        fireEvent.click(screen.getByText('90d'));
        fireEvent.click(screen.getByText('Run stack'));

        await waitFor(() => expect(screen.getByTestId('conviction-result')).toBeTruthy());
        expect(fetchDecision).toHaveBeenCalledWith('NVDA', { horizonDays: 90 });
        expect(screen.getByText('LOW')).toBeTruthy();
        expect(screen.getByText(/only 40% of signal weight/)).toBeTruthy();
        expect(screen.getByText('11/16')).toBeTruthy();
        // Coverage row plus the flow_momentum evidence weight both read 40%.
        expect(screen.getAllByText('40%').length).toBeGreaterThanOrEqual(1);
        expect(screen.getByText('2.0%')).toBeTruthy();
        expect(screen.getByText(/Partial: red_team unavailable/)).toBeTruthy();
    });

    it('shows the error when the stack fails', async () => {
        const fetchDecision = vi.fn().mockRejectedValue(new Error('stack down'));
        render(<ConvictionCard ticker="NVDA" fetchDecision={fetchDecision} />);
        fireEvent.click(screen.getByText('Run stack'));
        await waitFor(() => expect(screen.getByText('stack down')).toBeTruthy());
        expect(screen.getByText('stack down')).toHaveStyle({ color: colors.red });
    });

    it.each([
        ['high', 'HIGH'], ['medium', 'MEDIUM'], ['low', 'LOW'], ['no_trade', 'NO TRADE'],
    ])('gives the %s verdict a colour of its own', async (verdict, label) => {
        await runCard({ unified_verdict: verdict });
        expect(VERDICT_COLORS[verdict]).toMatch(/^#[0-9A-F]{6}$/i);
        expect(screen.getByText(label)).toHaveStyle({ color: VERDICT_COLORS[verdict] });
    });

    const runCard = async (extra) => {
        render(<ConvictionCard ticker="NVDA" fetchDecision={vi.fn().mockResolvedValue({ ...DECISION, ...extra })} />);
        fireEvent.click(screen.getByText('Run stack'));
        await waitFor(() => expect(screen.getByTestId('conviction-result')).toBeTruthy());
    };

    it('shows a bullish lean and the refused ticket as two separate answers', async () => {
        await runCard({ trade_ticket: null, lean: LEAN, ticket_status: NO_TICKET });
        const block = within(screen.getByTestId('lean-and-ticket'));
        expect(block.getByText('Leans up')).toBeTruthy();
        expect(block.getByText('partial')).toBeTruthy();
        expect(block.getByText('No ticket')).toBeTruthy();
        expect(block.getByText(NO_TICKET.reason)).toBeTruthy();
        expect(block.getByText('+0.84')).toBeTruthy();
        expect(block.getByText('3 up, 0 down of 3')).toBeTruthy();
        expect(block.getByText('Missing signed receipts for: credit')).toBeTruthy();
        // Calibrated probability and input age; the 71% confidence is never put in their place.
        expect(block.getAllByText('unknown')).toHaveLength(2);
        expect(block.queryByText('71%')).toBeNull();
        // The verdict block is still there, unchanged.
        expect(screen.getByText('LOW')).toBeTruthy();
    });

    it('reads unknown with no ticket when there is no usable direction', async () => {
        await runCard({
            trade_ticket: null,
            lean: {
                ...LEAN, direction: 'unknown', status: 'unknown', raw_signed_support: null,
                models: { up: 0, down: 0, neutral: 0, total: null },
                missing: { checks: ['prediction'], layers: null, receipts: null },
            },
            ticket_status: { ticket_allowed: false, reason: 'GRID has no usable direction for this ticker.' },
        });
        const block = within(screen.getByTestId('lean-and-ticket'));
        expect(block.getByText('Lean unknown')).toBeTruthy();
        expect(block.getByText('No ticket')).toBeTruthy();
        expect(block.queryByText('partial')).toBeNull();
        expect(block.getAllByText('unknown')).toHaveLength(4);
        expect(block.getByText('Missing checks: prediction')).toBeTruthy();
    });

    it('says a ticket was issued only when the server says so', async () => {
        await runCard({ lean: LEAN, ticket_status: { ticket_allowed: true, reason: null } });
        const block = within(screen.getByTestId('lean-and-ticket'));
        expect(block.getByText('Ticket issued')).toBeTruthy();
        expect(block.queryByText('No ticket')).toBeNull();
    });

    it('shows no lean block for a server that does not send one', async () => {
        await runCard({});
        expect(screen.queryByTestId('lean-and-ticket')).toBeNull();
    });
});
