import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
const source = readFileSync(new URL('../../astrogrid_web/lib/contract.js', import.meta.url), 'utf8');
const { normalizeAstrogridSectorDetail } = await import(`data:text/javascript;base64,${Buffer.from(source).toString('base64')}`);
test('a sector detail that is still being computed is no overlay, not an empty sector', () => {
    assert.equal(normalizeAstrogridSectorDetail({
        sector: 'Technology', etf: 'XLK', price: null, subsectors: {}, status: 'unavailable',
        detail_snapshot: { state: 'computing' },
    }), null);
});
test('a computed sector detail is normalized as before', () => {
    const detail = normalizeAstrogridSectorDetail({
        sector: 'Technology', etf: 'XLK', price: 240.5, subsectors: { Semis: { weight: 1, actors: [{ ticker: 'NVDA' }] } },
        detail_snapshot: { state: 'fresh', age_seconds: 3 },
    });
    assert.equal(detail.price, 240.5);
    assert.equal(detail.subsectors[0].topActor.ticker, 'NVDA');
});
