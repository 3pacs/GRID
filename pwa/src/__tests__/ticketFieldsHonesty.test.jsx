import React from 'react';
import { render } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import {
    finiteNumberOrNull, fractionOrNull, priceOrNull, strikeText, ivBasisText, MAX_DISPLAY_PRICE,
    isSubCentPrice, subCentTicketFields, subCentNote,
} from '../utils/numbers.js';
import { TicketCard, ticketMoney, ticketKellyConfText } from '../views/canvas_lenses/CapitalLens.jsx';
import { IntelligenceFeed, ticketKellyText, ticketConfidenceTier } from '../views/SectorDive.jsx';

vi.mock('../api.js', () => ({ api: { getRecentTradeTickets: vi.fn(), getActorCapitalFlows: vi.fn() } }));

// #959: ticket confidence and kelly size are measured values or not reported. Number(x) || 0 turned a
// missing value into a 0 (Kelly 0.0%, conf 0%, $0.00 or $NaN) on the Capital lens.
describe('ticket fields are values or not reported', () => {
    it('finiteNumberOrNull shares one strict reading', () => {
        for (const v of [undefined, null, '', '  ', false, true, [], [0], {}, 'abc', '0x10', 'NaN', NaN, Infinity]) {
            expect(finiteNumberOrNull(v)).toBeNull();
        }
        expect(finiteNumberOrNull(0)).toBe(0);
        expect(finiteNumberOrNull('0.05')).toBe(0.05);
    });

    it('Capital lens money is n/a for anything that is not a number, never $0.00 or $NaN', () => {
        expect(ticketMoney(undefined)).toBe('n/a');
        expect(ticketMoney(null)).toBe('n/a');
        expect(ticketMoney('')).toBe('n/a');
        expect(ticketMoney(NaN)).toBe('n/a');
        // #1583: 0 is not a ticket price (the pricing helper's "cannot price" value; the producer and
        // the API now refuse it), so it reads n/a like any other non-price.
        expect(ticketMoney(0)).toBe('n/a');
        expect(ticketMoney(1.234)).toBe('$1.23');
    });

    it('Capital lens kelly and confidence say not reported, and flag a default-sized kelly', () => {
        expect(ticketKellyConfText(undefined, undefined)).toBe('Kelly not reported · conf not reported');
        expect(ticketKellyConfText(NaN, 'x')).toBe('Kelly not reported · conf not reported');
        expect(ticketKellyConfText(0, 0)).toBe('Kelly 0.0% · conf 0%');
        expect(ticketKellyConfText(0.05, 0.62)).toBe('Kelly 5.0% · conf 62%');
        // No measured accuracy: the API sends confidence null and a default-basis kelly.
        expect(ticketKellyConfText(0.05, null, 'default_no_history'))
            .toBe('Kelly 5.0% (default, no history) · conf not reported');
    });

    it('a rendered Capital lens ticket with missing fields shows no zero or NaN', () => {
        const { container } = render(<TicketCard ticket={{ ticker: 'acme', direction: 'short', instrument: 'put', expiry: '2026-12-18', thesis: '' }} />);
        const text = container.textContent;
        expect(text).toContain('Kelly not reported');
        expect(text).toContain('conf not reported');
        expect(text).not.toMatch(/Kelly 0\.0%|conf 0%|NaN|\$0\.00/);
        // four prices plus the header's missing strike (#1583: it used to read "$undefined").
        expect(text.match(/n\/a/g).length).toBe(5);
        expect(text).not.toContain('undefined');
    });

    it('a rendered ticket with a no-history default says so', () => {
        const { container } = render(<TicketCard ticket={{
            ticker: 'acme', direction: 'short', instrument: 'put', expiry: '2026-12-18', thesis: '',
            entry_premium: 1.5, target_premium: 3, stop_premium: 0.75, invalidation_price: 99,
            kelly_size: 0.05, confidence: null, kelly_basis: 'default_no_history',
        }} />);
        expect(container.textContent).toContain('Kelly 5.0% (default, no history) · conf not reported');
        expect(container.textContent).toContain('$1.50');
    });

    it('Sector Dive feed marks a default-sized kelly and keeps confidence unknown', () => {
        expect(ticketKellyText(0.05, 'default_no_history')).toBe('kelly 5.0% (default, no history)');
        expect(ticketKellyText(0.05, 'backtest_accuracy')).toBe('kelly 5.0%');
        expect(ticketKellyText(0.05)).toBe('kelly 5.0%');
        expect(ticketKellyText(undefined, 'default_no_history')).toBe('kelly not reported');
        expect(ticketConfidenceTier(null)).toBe('unknown');
    });
});

// #1583: the boundary cases from the #1485 review. The API bounds these fields too
// (api/routers/trade_tickets.py), but the page does not rely on it.
describe('ticket fields out of range read as not reported', () => {
    it('a string that underflows to zero is not a stated zero', () => {
        expect(finiteNumberOrNull('1e-999')).toBeNull();
        expect(finiteNumberOrNull('-0.5e-400')).toBeNull();
        expect(finiteNumberOrNull('0e-999')).toBe(0);
        expect(finiteNumberOrNull('0.000')).toBe(0);
        expect(finiteNumberOrNull('1e999')).toBeNull();
        expect(finiteNumberOrNull('5e-3')).toBe(0.005);
    });

    it('fractionOrNull keeps [0, 1] and refuses the rest', () => {
        for (const v of [1e308, -0.01, 1.01, '1e-999', NaN, null, 'x']) expect(fractionOrNull(v)).toBeNull();
        expect(fractionOrNull(0)).toBe(0);
        expect(fractionOrNull(1)).toBe(1);
        expect(fractionOrNull('0.05')).toBe(0.05);
    });

    it('priceOrNull keeps (0, 1e9] and refuses the rest', () => {
        for (const v of [0, -1, 1e308, MAX_DISPLAY_PRICE * 2, '1e-999', NaN, null]) expect(priceOrNull(v)).toBeNull();
        expect(priceOrNull(180)).toBe(180);
        expect(priceOrNull(MAX_DISPLAY_PRICE)).toBe(MAX_DISPLAY_PRICE);
    });

    it('Sector Dive feed never shows Infinity% or an underflowed 0.0%', () => {
        expect(ticketKellyText(1e308)).toBe('kelly not reported');
        expect(ticketKellyText('1e-999')).toBe('kelly not reported');
        expect(ticketKellyText(1.5)).toBe('kelly not reported');
        expect(ticketKellyText(0)).toBe('kelly 0.0%');
        expect(ticketConfidenceTier(1e308)).toBe('unknown');
        expect(ticketConfidenceTier(-0.2)).toBe('unknown');
        expect(ticketConfidenceTier('1e-999')).toBe('unknown');
        expect(ticketConfidenceTier(0.7)).toBe('derived');
        expect(strikeText(180)).toBe('$180');
        expect(strikeText(1e308)).toBe('strike n/a');
        expect(strikeText(null)).toBe('strike n/a');
    });

    it('Capital lens text and card never show Infinity, exponent prices or a made-up zero', () => {
        expect(ticketKellyConfText(1e308, 1e308)).toBe('Kelly not reported · conf not reported');
        expect(ticketKellyConfText('1e-999', '1e-999')).toBe('Kelly not reported · conf not reported');
        expect(ticketMoney(1e308)).toBe('n/a');
        expect(ticketMoney(0)).toBe('n/a');
        const { container } = render(<TicketCard ticket={{
            ticker: 'acme', direction: 'short', instrument: 'put', expiry: '2026-12-18', thesis: '',
            strike: 1e308, entry_premium: 1e308, target_premium: '1e-999', stop_premium: -1,
            invalidation_price: 99, kelly_size: 1e308, confidence: 1e308,
        }} />);
        const text = container.textContent;
        expect(text).not.toMatch(/Infinity|e\+|NaN|\$0\.00/);
        expect(text).toContain('strike n/a');
        expect(text).toContain('Kelly not reported · conf not reported');
        expect(text).toContain('$99.00');
    });
});

// #1583 decision 2: a ticket priced on the default IV still issues and says so on the page.
describe('a ticket priced on the default IV is flagged', () => {
    const base = {
        ticker: 'acme', direction: 'short', instrument: 'put', expiry: '2026-12-18', thesis: '',
        strike: 98, entry_premium: 1.5, target_premium: 3, stop_premium: 0.75, invalidation_price: 99,
        kelly_size: 0.05, confidence: 0.6, kelly_basis: 'backtest_accuracy',
    };

    it('ivBasisText names the default and never calls an unstated basis measured', () => {
        expect(ivBasisText('default_0.30')).toBe('IV default 0.30 (no measured IV)');
        expect(ivBasisText('measured')).toBe('IV measured');
        for (const v of [undefined, null, '', 'guessed', 0.3]) expect(ivBasisText(v)).toBe('IV basis unknown');
    });

    it('the Capital lens card shows the default IV on a default ticket', () => {
        const { getByTestId } = render(<TicketCard ticket={{ ...base, iv_atm: 0.3, iv_basis: 'default_0.30' }} />);
        expect(getByTestId('ticket-iv-basis').textContent).toBe('IV default 0.30 (no measured IV)');
    });

    it('the Capital lens card shows no flag on a measured ticket', () => {
        const { queryByTestId, container } = render(<TicketCard ticket={{ ...base, iv_atm: 0.45, iv_basis: 'measured' }} />);
        expect(queryByTestId('ticket-iv-basis')).toBeNull();
        expect(container.textContent).not.toContain('IV default');
    });

    it('the Capital lens card says unknown when the basis is missing', () => {
        const { getByTestId } = render(<TicketCard ticket={base} />);
        expect(getByTestId('ticket-iv-basis').textContent).toBe('IV basis unknown');
    });

    it('the Sector Dive feed row flags the default IV and not a measured one', () => {
        const feed = (tickets) => render(
            <IntelligenceFeed insider={[]} congress={[]} convergence={[]} levers={[]}
                tradeTickets={tickets} sectorTickers={new Set(['acme', 'bolt'])} />,
        ).container.textContent;
        const text = feed([
            { ...base, iv_basis: 'default_0.30', generated_at: '2026-12-11T12:00:00Z' },
            { ...base, ticker: 'bolt', iv_basis: 'measured', generated_at: '2026-12-11T11:00:00Z' },
        ]);
        expect(text).toContain('kelly 5.0% · IV default 0.30 (no measured IV)');
        expect(text.match(/IV default 0\.30/g).length).toBe(1);
        expect(text).not.toContain('IV measured');
    });

    // #1583 item 6: a tiny price is bad data. It reads "<$0.01" and is flagged, never "$1e-7" or "$0.00".
    it('formats sub-cent prices and never as exponent text or $0.00', () => {
        expect(ticketMoney(1e-7)).toBe('<$0.01');
        expect(ticketMoney(0.001)).toBe('<$0.01');
        expect(ticketMoney(0.01)).toBe('$0.01');
        expect(strikeText(1e-7)).toBe('<$0.01');
        expect(strikeText(182.5)).toBe('$182.5');
        expect(strikeText(180)).toBe('$180');
        expect(strikeText(0.123456)).toBe('$0.12');
        expect(isSubCentPrice(0.009)).toBe(true);
        expect(isSubCentPrice(0.01)).toBe(false);
        expect(isSubCentPrice(0)).toBe(false);          // 0 is not a price at all (n/a), not sub-cent
    });

    it('names the sub-cent fields of a ticket', () => {
        expect(subCentTicketFields({ strike: 180, entry_premium: 1e-7, stop_premium: 0.001, target_premium: 2 }))
            .toEqual(['entry', 'stop']);
        expect(subCentTicketFields(null)).toEqual([]);
        expect(subCentNote([])).toBeNull();
        expect(subCentNote(['entry'])).toBe('Sub-cent price (data issue): entry');
    });

    it('the Capital lens card flags a sub-cent premium and shows it', () => {
        const { getByTestId, container } = render(
            <TicketCard ticket={{ ...base, iv_basis: 'measured', entry_premium: 1e-7, stop_premium: 0.001 }} />);
        expect(getByTestId('ticket-sub-cent').textContent).toBe('Sub-cent price (data issue): entry, stop');
        expect(container.textContent).toContain('<$0.01');
        expect(container.textContent).not.toMatch(/e-7|\$0\.00/);
    });

    it('the Capital lens card shows no sub-cent flag on clean prices', () => {
        const { queryByTestId } = render(<TicketCard ticket={{ ...base, iv_basis: 'measured' }} />);
        expect(queryByTestId('ticket-sub-cent')).toBeNull();
    });

    it('the Sector Dive feed row flags a sub-cent strike', () => {
        const text = render(
            <IntelligenceFeed insider={[]} congress={[]} convergence={[]} levers={[]}
                tradeTickets={[{ ...base, iv_basis: 'measured', strike: 1e-7, generated_at: '2026-12-11T12:00:00Z' }]}
                sectorTickers={new Set(['acme'])} />,
        ).container.textContent;
        expect(text).toContain('<$0.01');
        expect(text).toContain('Sub-cent price (data issue): strike');
        expect(text).not.toContain('e-7');
    });
});
