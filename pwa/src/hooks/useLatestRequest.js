/**
 * useLatestRequest: let only the newest of several overlapping requests set state.
 *
 * A retry, a quick second click or a new selection can start a request while an
 * older one is still running, and the older answer may arrive last. Call the
 * returned function when a request starts; it returns a check that stays true
 * until another request starts or the component unmounts.
 *
 *   const startRequest = useLatestRequest();
 *   const load = async (id) => {
 *       const isLatest = startRequest();
 *       const data = await api.get(id);
 *       if (isLatest()) setData(data);
 *   };
 */
import { useCallback, useEffect, useRef } from 'react';

export function useLatestRequest() {
    const latest = useRef(0);
    const startRequest = useCallback(() => {
        latest.current += 1;
        const mine = latest.current;
        return () => latest.current === mine;
    }, []);
    useEffect(() => () => { startRequest(); }, [startRequest]);
    return startRequest;
}
