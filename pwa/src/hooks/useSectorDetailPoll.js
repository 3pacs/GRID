import { useEffect } from 'react';
import { api } from '../api.js';

/**
 * GET /flows/sectors/{name}/detail never computes in the request. The first
 * request for a sector gets `detail_snapshot.state: "computing"` and no
 * figures; the server computes them in the background.
 */
export const SECTOR_DETAIL_POLL_MS = 5000;

export const sectorDetailPending = (d) => d?.detail_snapshot?.state === 'computing';

// The message to show instead of the page, or null when there is something to show.
export function sectorDetailError(d) {
    if (!d || d.error) return d?.message || 'Failed to load sector';
    if (d.detail_snapshot?.state === 'failed') {
        return 'The server could not compute this sector\'s detail. It tries again on the next request; reload in a minute.';
    }
    return null;
}

// Says how old a copy past its refresh age is; null for a fresh one.
export function sectorDetailNotice(snapshot) {
    if (snapshot?.state !== 'stale') return null;
    const minutes = Math.max(1, Math.round(snapshot.age_seconds / 60));
    if (!Number.isFinite(minutes)) return 'These figures are older than usual; a newer copy is being computed.';
    const age = minutes < 60 ? `${minutes} min` : `${Math.floor(minutes / 60)} h ${minutes % 60} min`;
    return `These figures were computed ${age} ago; a newer copy is being computed.`;
}

/** While the detail is still being computed, ask again every few seconds; `onResult` gets the first other answer. */
export default function useSectorDetailPoll(data, sectorName, onResult) {
    const pending = sectorDetailPending(data);
    useEffect(() => {
        if (!sectorName || !pending) return undefined;
        let timer;
        let stopped = false;
        const ask = async () => {
            let d;
            try {
                d = await api.getSectorDetail(sectorName);
            } catch (err) {
                d = { error: true, message: err.message };
            }
            if (stopped) return;
            if (sectorDetailPending(d)) timer = setTimeout(ask, SECTOR_DETAIL_POLL_MS);
            else onResult(d);
        };
        timer = setTimeout(ask, SECTOR_DETAIL_POLL_MS);
        return () => { stopped = true; clearTimeout(timer); };
        // onResult is a new closure each render; the wait must not restart for it.
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, [pending, sectorName]);
}
