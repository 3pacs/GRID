import { afterEach, describe, expect, it, vi } from 'vitest';
import { api } from '../api.js';

describe('research cards API client', () => {
    afterEach(() => vi.restoreAllMocks());

    it('keeps no answer, in the browser or in the app, for the next login to see', async () => {
        const fetched = vi.spyOn(api, '_fetch').mockResolvedValue({});
        await api.getResearchCards({ kind: 'CARD' });
        await api.getResearchCard('d1-card:0001628280-26-079770');
        expect(fetched).toHaveBeenCalledTimes(2);
        for (const [path, options] of fetched.mock.calls) {
            expect(options).toEqual({ cache: 'no-store' });
            expect(api._isCacheableGet(path)).toBe(false);
        }
    });
});
