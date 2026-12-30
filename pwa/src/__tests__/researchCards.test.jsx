import fs from 'node:fs';
import path from 'node:path';
import React from 'react';
import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import ResearchCards, { filingUrl, moveText } from '../views/ResearchCards.jsx';
import { api } from '../api.js';

const storeState = { userRole: 'admin' };
vi.mock('../store.js', () => ({ default: vi.fn(selector => (selector ? selector(storeState) : storeState)) }));
vi.mock('../api.js', () => ({ api: { getResearchCards: vi.fn(), getResearchCard: vi.fn() } }));

const URL_OK = 'https://www.sec.gov/Archives/edgar/data/920760/000162828026079770/x-index-headers.html';
const row = (over = {}) => ({
    card_id: 'd1-card:0001628280-26-079770', version_id: 'a'.repeat(64), kind: 'CARD', family: 'D1-F1', items: ['2.02', '9.01'],
    day0: '2026-12-17', first_public: '2026-12-16T21:34:25.000000Z', filer_cik: '920760', source_url: URL_OK,
    instrument_ids: ['tiingo-perma:X'], already_moved: { state: 'READ', value: '-0.0549', basis: 'B' }, reasons: [],
    chain: [], contradictions: 0, recorded_before_outcomes: true, ...over,
});
const list = (entries, over = {}) => ({
    status: 'ok', available: true, reason: null, as_of: '2026-12-18T01:16:47.586408Z', stale: false,
    expected_since: '2026-12-18T01:15:00+00:00', files: { first: 'a', last: 'b', count: 2 }, research_only: true,
    counts: { cards: 942, by_kind: { CARD: 12, ABSTENTION: 930 }, by_family: {}, by_reason: { NOT_A_D1_FAMILY: 727 }, contradicted: 1 },
    entries, total: entries.length, limit: 25, offset: 0, has_more: false, ...over,
});
const none = (status, reason) => list([], { status, reason, available: false, as_of: null, stale: null, files: null, counts: null, total: null });
const detail = {
    card: row(), versions: [{ version_id: 'a' }], line: { file: 'runs-2026-12-17.jsonl', seq: 1717, sha256: 'c'.repeat(64) },
    body: {
        mechanism: {
            chain: [{ step: 'SECURITY_AT_D', state: 'BROKEN', because: ['NOT_READ_AT_D'] }],
            counterexamples: [{ kind: 'AN_8K_A_MAY_AMEND_IT', ids: ['sec-8k:0001376139-26-000058'] }],
        },
        invalidation: [{ condition: 'an 8-K/A amends it', state: 'NOT_CHECKED' }],
        competing_explanations: [{ explanation: 'a market-wide move on day 0', state: 'NOT_CHECKED' }],
        observations: [{ version_id: 'v', url: URL_OK, first_public: '2026-12-16T21:34:25Z', content_sha256: 'd'.repeat(64) }],
        inferred_links: [], priced_in: { value: 'UNKNOWN', basis: 'NONE' },
        freshness: { latency_us: { first_public_to_retrieved: 512139872, retrieved_to_stored: null, stored_to_link: 99954618388 } },
        horizons: [{ label: '+5' }, { label: '+20' }], outcome: { status: 'PENDING' },
    },
};

describe('Research cards', () => {
    beforeEach(() => { storeState.userRole = 'admin'; api.getResearchCards.mockReset(); api.getResearchCard.mockReset(); });

    it('lists cards first, says how fresh they are and that they are not trade ideas', async () => {
        api.getResearchCards.mockResolvedValue(list([row()]));
        render(<ResearchCards />);
        expect(screen.getByRole('status')).toHaveTextContent('Loading');
        expect(await screen.findByText('SEC filer 920760')).toBeInTheDocument();
        expect(api.getResearchCards).toHaveBeenCalledWith({ kind: 'CARD', offset: 0, limit: 25 });
        expect(screen.getByText(/Move that day: -5.49%/)).toBeInTheDocument();
        expect(screen.getByTestId('as-of')).toHaveTextContent('Dec 17, 2026, 08:16 PM ET. 12 cards and 930 withheld');
        expect(screen.getByText(/not ranked and are not trade ideas/)).toBeInTheDocument();
        expect(screen.queryByRole('alert')).toBeNull();
        expect(document.body.textContent).not.toMatch(/\b(buy|sell|long|short|target)\b/i);
    });

    it.each(['contributor', null])('asks for nothing when the login is %s', role => {
        storeState.userRole = role;
        render(<ResearchCards />);
        expect(screen.getByRole('status')).toHaveTextContent('Only an administrator can see the research cards.');
        expect(api.getResearchCards).not.toHaveBeenCalled();
    });

    it('opens the evidence, with contradictions first and gaps named', async () => {
        api.getResearchCards.mockResolvedValue(list([row()]));
        api.getResearchCard.mockResolvedValue(detail);
        render(<ResearchCards />);
        fireEvent.click(await screen.findByRole('button', { name: /SEC filer 920760/ }));
        expect(await screen.findByText(/A later amendment \(8-K\/A\) may change this filing/)).toBeInTheDocument();
        expect(api.getResearchCard).toHaveBeenCalledWith('d1-card:0001628280-26-079770');
        expect(screen.getAllByRole('heading', { level: 3 })[0]).toHaveTextContent('Contradictions');
        expect(screen.getByText('broken')).toBeInTheDocument();
        expect(screen.getByRole('link', { name: 'SEC filing' })).toHaveAttribute('href', URL_OK);
        expect(screen.getByText(/Unknown. There is no dated consensus/)).toBeInTheDocument();
        expect(screen.getByText(/Public to fetched: 9 min. Fetched to stored: not measured. Stored to linked: 27.8 h/)).toBeInTheDocument();
        expect(screen.getByText(/do not show that the filing caused any move/)).toBeInTheDocument();
    });

    it('renders every card of the committed live sample', async () => {
        const dir = path.resolve(process.cwd(), '../docs/research/d1-live-sample');
        const file = fs.readdirSync(dir).find(f => f.endsWith('.sample.jsonl'));
        const cards = fs.readFileSync(path.join(dir, file), 'utf8').trim().split('\n').map(l => JSON.parse(l)).filter(l => l.kind === 'card');
        expect(cards.length).toBeGreaterThan(0);
        for (const c of cards) {
            api.getResearchCards.mockResolvedValue(list([row({ card_id: c.card_id, kind: c.card_kind })]));
            api.getResearchCard.mockResolvedValue({ ...detail, body: c.body });
            const { unmount } = render(<ResearchCards />);
            fireEvent.click(await screen.findByRole('button', { name: /SEC filer 920760/ }));
            expect(await screen.findByText('What must hold')).toBeInTheDocument();
            expect(document.body.textContent).not.toMatch(/undefined|NaN|\[object/);
            unmount();
        }
    });

    it('says why a filing was withheld and shows no move for it', async () => {
        api.getResearchCards.mockResolvedValue(list([row({
            kind: 'ABSTENTION', reasons: ['NOT_READ_AT_D'], day0: null, already_moved: { state: 'NOT_READ', value: null },
            contradictions: 1, recorded_before_outcomes: false,
        })]));
        render(<ResearchCards />);
        expect(await screen.findByText(/Outside the stock universe/)).toBeInTheDocument();
        expect(screen.getByText(/First trading day: not decided. Move that day: not read/)).toBeInTheDocument();
        expect(screen.getByText('1 contradiction')).toBeInTheDocument();
        expect(screen.getByText(/recorded after its outcome window opened/)).toBeInTheDocument();
    });

    it('warns when the record is out of date', async () => {
        api.getResearchCards.mockResolvedValue(list([row()], { stale: true }));
        render(<ResearchCards />);
        expect(await screen.findByRole('alert')).toHaveTextContent('out of date. The run due Dec 17, 2026, 08:15 PM ET');
    });

    it.each([
        ['record_broken', 'the card record does not verify', 'alert'],
        ['not_initialized', 'no card record on this host', 'alert'],
        ['empty', 'no card run has finished yet', 'status'],
    ])('shows no card when the record is %s', async (status, reason, role) => {
        api.getResearchCards.mockResolvedValue(none(status, reason));
        render(<ResearchCards />);
        expect(await screen.findByText(`${reason}.`)).toBeInTheDocument();
        expect(screen.getByRole(role)).toHaveTextContent('No research cards can be shown');
        expect(screen.queryByTestId('as-of')).toBeNull();
        expect(screen.queryByText(/0 cards/)).toBeNull();
    });

    it('tells an empty filter from an empty record', async () => {
        api.getResearchCards.mockResolvedValue(list([]));
        render(<ResearchCards />);
        expect(await screen.findByText('No cards match')).toBeInTheDocument();
    });

    it('shows a failed request as an error, and retries', async () => {
        api.getResearchCards.mockResolvedValueOnce({ error: true, status: 500, message: 'Server error' }).mockResolvedValue(list([row()]));
        render(<ResearchCards />);
        expect(await screen.findByText('The research cards could not be loaded')).toBeInTheDocument();
        fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
        expect(await screen.findByText('SEC filer 920760')).toBeInTheDocument();
    });

    it('never shows a slow reply under another tab', async () => {
        let slow;
        api.getResearchCards.mockReturnValueOnce(new Promise(done => { slow = done; }))
            .mockResolvedValue(list([row({ filer_cik: '2', kind: 'ABSTENTION', reasons: ['NOT_AN_8K'] })]));
        render(<ResearchCards />);
        fireEvent.click(screen.getByRole('button', { name: 'Withheld' }));
        expect(await screen.findByText('SEC filer 2')).toBeInTheDocument();
        slow(list([row({ filer_cik: '1' })]));
        await waitFor(() => expect(screen.queryByText('SEC filer 1')).toBeNull());
        expect(screen.getByText('SEC filer 2')).toBeInTheDocument();
    });

    it('filters withheld filings by reason and pages through them', async () => {
        api.getResearchCards.mockResolvedValue(list([row()], { total: 60, has_more: true }));
        render(<ResearchCards />);
        await screen.findByText('SEC filer 920760');
        fireEvent.click(screen.getByRole('button', { name: 'Withheld' }));
        fireEvent.change(await screen.findByRole('combobox'), { target: { value: 'NOT_A_D1_FAMILY' } });
        const pages = await screen.findByRole('navigation', { name: 'Pages' });
        fireEvent.click(within(pages).getByRole('button', { name: 'Older' }));
        await waitFor(() => expect(api.getResearchCards).toHaveBeenLastCalledWith(
            { kind: 'ABSTENTION', reason: 'NOT_A_D1_FAMILY', offset: 25, limit: 25 }));
    });

    it('makes no number and no link out of a missing or odd value', () => {
        for (const moved of [null, {}, { state: 'READ', value: null }, { state: 'READ', value: 'x' }, { state: 'NOT_READ', value: '0.1' }]) {
            expect(moveText(moved)).toBe('not read');
        }
        expect(moveText({ state: 'READ', value: '0.0123' })).toBe('+1.23%');
        for (const url of [null, 'javascript:alert(1)', 'http://www.sec.gov/x', 'https://sec.gov.evil.example/x']) {
            expect(filingUrl(url)).toBeNull();
        }
    });
});
