/**
 * GRID API client module.
 * All fetch calls go through here.
 */
import { clearAuthSession, getStoredToken } from './authSession.js';
import useRealtimeStore from './stores/realtimeStore.js';
import { httpErrorMessage } from './utils/httpError.js';

const DEFAULT_GET_CACHE_TTL_MS = 60_000;
const PRELOAD_CONCURRENCY = 4;
const SURFACER_TIMEOUT_MS = 30_000;

// Transport snapshot only: selector/date/freshness policy validation remains
// owned by the stored-only backend. Never infer a source binding or a cutoff.
export function snapshotStoredRequest(request) {
    const fail = () => { throw new Error('stored_request_invalid'); };
    const copy = (value) => {
        if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
        if (typeof value === 'number' && Number.isFinite(value)) return value;
        if (Array.isArray(value)) return value.map(copy);
        if (!value || typeof value !== 'object' || Object.getPrototypeOf(value) !== Object.prototype) return fail();
        const result = {};
        for (const key of Object.keys(value).sort()) {
            const descriptor = Object.getOwnPropertyDescriptor(value, key);
            if (!descriptor || !('value' in descriptor) || key === '__proto__') return fail();
            result[key] = copy(descriptor.value);
        }
        return result;
    };
    if (request == null) throw new Error('stored_request_missing');
    let value;
    try { value = copy(request); } catch { return fail(); }
    if (!value || Array.isArray(value) || typeof value !== 'object'
        || Object.keys(value).some(key => !['selections', 'as_of', 'start_date', 'vintage_policy'].includes(key))
        || !Object.hasOwn(value, 'selections') || (value.selections !== null && !Array.isArray(value.selections))
        || typeof value.as_of !== 'string' || typeof value.start_date !== 'string'
        || typeof value.vintage_policy !== 'string') return fail();
    const json = JSON.stringify(value);
    if (new TextEncoder().encode(json).byteLength > 16 * 1024) throw new Error('stored_request_too_large');
    return { json, value };
}

// Compare an echoed normalized binding, not data freshness or eligibility.
// Date normalisation is solely instant equality; retain all six microsecond digits.
function storedInstantKey(value) {
    const match = typeof value === 'string' && value.match(/^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,6}))?(Z|[+-]\d{2}:\d{2})$/);
    if (!match) return null;
    const seconds = Date.parse(`${match[1]}${match[3]}`);
    return Number.isFinite(seconds) ? `${new Date(seconds).toISOString().slice(0, 19)}.${(match[2] || '').padEnd(6, '0')}` : null;
}

export function storedAnalysisMatchesRequest(result, ticker, period, request) {
    const snapshot = result?.market_features?.stored_source_evidence;
    const binding = snapshot?.request_binding;
    if (result?.ticker !== ticker || result?.period !== period || snapshot?.ticker !== ticker
        || !binding || binding.ticker !== ticker || !storedInstantKey(request.as_of)
        || storedInstantKey(binding.as_of) !== storedInstantKey(request.as_of)
        || binding.start_date !== request.start_date || binding.vintage_policy !== request.vintage_policy
        || !Array.isArray(binding.selections) || binding.selections.length > 7) return false;
    const supplied = request.selections ?? [];
    if (supplied.length > 7 || supplied.some(item => !item || typeof item !== 'object')) return false;
    const fields = ['source_key', 'scope', 'ticker_or_cusip', 'series_id', 'expected_source_name', 'feature_name', 'feature_id'];
    const seen = new Set();
    for (const actual of binding.selections) {
        if (!actual || typeof actual.source_key !== 'string' || seen.has(actual.source_key)) return false;
        seen.add(actual.source_key);
        const expected = supplied.find(item => item.source_key === actual.source_key) ?? { source_key: actual.source_key };
        if (fields.some(key => (actual[key] ?? null) !== (expected[key] ?? null))
            || JSON.stringify(actual.freshness_policy ?? null) !== JSON.stringify(expected.freshness_policy ?? null)) return false;
    }
    return supplied.every(item => seen.has(item.source_key));
}

class GRIDApiError extends Error {
    constructor(status, message, detail) {
        super(message);
        this.status = status;
        this.detail = detail;
    }
}

class GRIDApi {
    constructor() {
        this.baseUrl = (typeof window !== 'undefined' && window.GRID_API_BASE) || window.location.origin;
        this._ws = null;
        this._wsReconnectDelay = 1000;
        this._wsMaxDelay = 30000;
        this._wsReconnectTimer = null;
        this._wsGeneration = 0;
        this._wsShouldReconnect = false;
        this._cache = new Map();
        // A GET may only write the cache if no clear happened since it started and
        // no later-started GET already wrote the key: a slow older response must
        // never overwrite or outlive newer data.
        this._cacheGen = 0;
        this._fetchSeq = 0;
        this._inflight = new Map();
    }

    get token() {
        return getStoredToken();
    }

    set token(val) {
        this.clearCache();
        if (val) {
            localStorage.setItem('grid_token', val);
        } else {
            clearAuthSession();
        }
    }

    /** Public GET helper — delegates to _fetch. */
    async get(path, options) {
        return this._fetch(path, options);
    }

    /** Public POST helper — delegates to _fetch. */
    async post(path, body = {}) {
        return this._fetch(path, { method: 'POST', body: JSON.stringify(body) });
    }

    _cacheKey(path) {
        return path;
    }

    _isCacheableGet(path) {
        if (typeof path !== 'string') return false;
        if (!path.startsWith('/api/v1/')) return false;
        if (
            path.startsWith('/api/v1/auth/')
            || path.startsWith('/api/v1/gamma-watch/')
            || path.startsWith('/api/v1/schwab/private/')
            || path.startsWith('/api/v1/research/cards')
            || path.startsWith('/api/v1/realtime/')
            || path.startsWith('/api/v1/chat/')
            || path.startsWith('/api/v1/alerts')
            || path.startsWith('/api/v1/system/logs')
            || path.includes('/stream')
            || path.includes('live=true')
            || path.includes('refresh=true')
            || path.includes('refresh=1')
            || path.includes('refresh_finviz=true')
        ) {
            return false;
        }
        return true;
    }

    clearCache({ prefix = null } = {}) {
        this._cacheGen = (this._cacheGen || 0) + 1;
        if (!prefix) {
            this._cache?.clear();
            this._inflight?.clear();
            return;
        }
        for (const key of this._cache.keys()) {
            if (key.startsWith(prefix)) this._cache.delete(key);
        }
        for (const key of this._inflight.keys()) {
            if (key.startsWith(prefix)) this._inflight.delete(key);
        }
    }

    invalidate(prefix = null) {
        this.clearCache({ prefix });
    }

    async preload(paths = [], { ttlMs = DEFAULT_GET_CACHE_TTL_MS, concurrency = PRELOAD_CONCURRENCY, force = false, onProgress = null } = {}) {
        const queue = [...new Set(paths.filter(Boolean))];
        let completed = 0;
        let index = 0;

        const worker = async () => {
            while (index < queue.length) {
                const path = queue[index];
                index += 1;
                await this._fetch(path, {
                    gridTtlMs: ttlMs,
                    gridForce: force,
                    gridPreload: true,
                }).catch(() => null);
                completed += 1;
                onProgress?.({ completed, total: queue.length, path });
            }
        };

        const workers = Array.from(
            { length: Math.min(concurrency, queue.length) },
            () => worker(),
        );
        await Promise.all(workers);
        return { completed, total: queue.length };
    }

    async _fetch(path, options = {}) {
        const gammaState = path === '/api/v1/gamma-watch/state';
        const callerAborted = () => options.signal?.aborted;
        const cancelled = () => ({ error: true, status: 0, code: 'request_aborted' });
        const {
            gridTtlMs = DEFAULT_GET_CACHE_TTL_MS,
            gridForce = false,
            gridPreload = false,
            ...fetchOptions
        } = options;
        const method = String(fetchOptions.method || 'GET').toUpperCase();
        const cacheable = method === 'GET' && this._isCacheableGet(path);
        const cacheKey = this._cacheKey(path);
        const now = Date.now();
        const startGen = this._cacheGen;
        const startSeq = ++this._fetchSeq;

        if (cacheable && !gridForce) {
            const cached = this._cache.get(cacheKey);
            if (cached && cached.expiresAt > now) {
                return cached.value;
            }
            const inflight = this._inflight.get(cacheKey);
            if (inflight) {
                return inflight;
            }
        }

        const headers = { 'Content-Type': 'application/json', ...fetchOptions.headers };
        if (this.token) {
            headers['Authorization'] = `Bearer ${this.token}`;
        }

        // Apply to every candidates caller, including preloads, so a shared
        // in-flight request cannot leave Surfacer waiting indefinitely.
        const bounded = method === 'GET' && path.split('?')[0] === '/api/v1/surfacer/candidates';
        const controller = bounded ? new AbortController() : null;
        const callerSignal = fetchOptions.signal;
        const forwardAbort = () => controller.abort(callerSignal.reason);
        if (controller && callerSignal) {
            if (callerSignal.aborted) forwardAbort();
            else callerSignal.addEventListener('abort', forwardAbort, { once: true });
        }
        let timedOut = false;
        let timer;
        const work = (async () => {
            let response;
            try {
                response = await fetch(`${this.baseUrl}${path}`, {
                    ...fetchOptions,
                    headers,
                    ...(controller ? { signal: controller.signal } : {}),
                });
            } catch (networkErr) {
                // Network error (offline, CORS, DNS) — return error object, don't throw
                return { error: true, status: 0, message: networkErr.message || 'Network error' };
            }

            if (gammaState && callerAborted()) return cancelled();

            if (!response.ok) {
                const body = await response.text().catch(() => '');
                if (gammaState && callerAborted()) return cancelled();
                let message = response.statusText;
                let collectorUnavailable = false;
                try {
                    const parsed = JSON.parse(body);
                    message = parsed.detail || parsed.message || message;
                    collectorUnavailable = gammaState && response.status === 503
                        && parsed.status === 'unavailable' && parsed.data === null;
                } catch (_) {
                    message = httpErrorMessage(
                        response.status, response.statusText, body, response.headers?.get?.('content-type'),
                    );
                }

                // Only treat 401 as session expiry for non-auth endpoints
                if (!timedOut && response.status === 401 && !path.startsWith('/api/v1/auth/login') && !path.startsWith('/api/v1/auth/register')) {
                    this.token = null;
                    if (typeof window.dispatchEvent === 'function') {
                        window.dispatchEvent(new Event('grid:auth-expired'));
                    }
                    window.location.hash = '#/login';
                }

                return { error: true, status: response.status, message,
                    ...(collectorUnavailable ? { code: 'collector_unavailable' } : {}) };
            }

            try {
                const data = await response.json();
                if (gammaState && callerAborted()) return cancelled();
                if (method !== 'GET') {
                    this.clearCache();
                } else if (cacheable && !timedOut && !data?.error
                    // A 200 that says the source is unavailable is an answer for now,
                    // not something to serve from cache for the TTL after it recovers.
                    && data?.status !== 'unavailable' && data?.availability !== 'unavailable'
                    && startGen === this._cacheGen
                    && startSeq > (this._cache.get(cacheKey)?.seq ?? 0)) {
                    this._cache.set(cacheKey, {
                        value: data,
                        expiresAt: Date.now() + gridTtlMs,
                        seq: startSeq,
                    });
                }
                return data;
            } catch (parseErr) {
                return { error: true, status: response.status, message: 'Invalid JSON response' };
            }
        })();

        // Race the entire operation, including text/json consumption. An
        // aborted transport may settle late; it must never populate the cache.
        const request = bounded ? Promise.race([
            work,
            new Promise(resolve => {
                timer = setTimeout(() => {
                    timedOut = true;
                    resolve({ error: true, status: 0, code: 'request_timeout', message: 'Surfacer took too long to load. Please retry.' });
                    controller.abort();
                }, SURFACER_TIMEOUT_MS);
            }),
        ]) : work;

        if (cacheable && !gridForce && (!gridPreload || bounded)) {
            this._inflight.set(cacheKey, request);
        }

        try {
            return await request;
        } finally {
            clearTimeout(timer);
            callerSignal?.removeEventListener('abort', forwardAbort);
            if (cacheable && this._inflight.get(cacheKey) === request) {
                this._inflight.delete(cacheKey);
            }
        }
    }

    // Auth
    async login(password, username = null) {
        const body = username
            ? { password, username }
            : { password };
        const data = await this._fetch('/api/v1/auth/login', {
            method: 'POST',
            body: JSON.stringify(body),
        });
        this.token = data.token;
        return data;
    }

    async register(username, password) {
        const data = await this._fetch('/api/v1/auth/register', {
            method: 'POST',
            body: JSON.stringify({ username, password }),
        });
        this.token = data.token;
        return data;
    }

    async logout() {
        await this._fetch('/api/v1/auth/logout', { method: 'POST' });
        this.token = null;
    }

    async verify() {
        return this._fetch('/api/v1/auth/verify');
    }

    // User management (admin only)
    async listUsers() {
        return this._fetch('/api/v1/auth/users');
    }

    async createUser(username, password, role = 'contributor') {
        return this._fetch('/api/v1/auth/users', {
            method: 'POST',
            body: JSON.stringify({ username, password, role }),
        });
    }

    async deleteUser(username) {
        return this._fetch(`/api/v1/auth/users/${encodeURIComponent(username)}`, {
            method: 'DELETE',
        });
    }

    // System
    async getStatus() { return this._fetch('/api/v1/system/status'); }
    async getLogs(source = 'api', lines = 50) {
        return this._fetch(`/api/v1/system/logs?source=${source}&lines=${lines}`);
    }
    async restartHyperspace() {
        return this._fetch('/api/v1/system/restart-hyperspace', { method: 'POST' });
    }
    async getRecentRealtimeEvents({ since = null, before = null, limit = 100 } = {}) {
        const params = new URLSearchParams();
        if (since) params.set('since', since);
        if (before) params.set('before', before);
        if (limit != null) params.set('limit', String(limit));
        const suffix = params.toString();
        return this._fetch(`/api/v1/realtime/recent${suffix ? `?${suffix}` : ''}`);
    }

    // Regime
    /**
     * Current regime. `force: true` skips the 60 s GET cache and any in-flight
     * request, so the reply is a fresh network observation. Callers that use a
     * read to clear a "last known" mark, or that act on an explicit refresh,
     * must force it; a cached success is not a new observation.
     */
    async getCurrent({ force = false } = {}) {
        return this._fetch('/api/v1/regime/current', force ? { gridForce: true } : {});
    }
    async getHistory(days = 90) { return this._fetch(`/api/v1/regime/history?days=${days}`); }
    async getTransitions() { return this._fetch('/api/v1/regime/transitions'); }
    async getAllActiveRegimes() { return this._fetch('/api/v1/regime/all-active'); }
    async getRegimeSynthesis() { return this._fetch('/api/v1/regime/synthesis'); }
    async getRegimeWeights() { return this._fetch('/api/v1/regime/weights'); }
    async updateRegimeWeights(weights) { return this._fetch('/api/v1/regime/weights', { method: 'PUT', body: JSON.stringify({ weights }) }); }
    async simulateRegimeWeights(weights) { return this._fetch('/api/v1/regime/simulate', { method: 'POST', body: JSON.stringify({ weights }) }); }

    // Strategy
    async getActiveStrategies() { return this._fetch('/api/v1/strategy/active'); }
    async getStrategyForRegime(state) { return this._fetch(`/api/v1/strategy/for-regime/${encodeURIComponent(state)}`); }
    async assignStrategy(data) {
        return this._fetch('/api/v1/strategy/assign', {
            method: 'POST', body: JSON.stringify(data),
        });
    }

    // Schwab private quotes (admin role + server flag; private data, never cached here)
    async getSchwabPrivateStatus() {
        return this._fetch('/api/v1/schwab/private/status', { gridForce: true, gridTtlMs: 0 });
    }

    async getSchwabPrivateQuotes(symbols = ['SPY']) {
        const list = (Array.isArray(symbols) ? symbols : [symbols])
            .map(s => String(s ?? '').trim().toUpperCase())
            .filter(Boolean);
        const params = new URLSearchParams({ symbols: list.join(',') });
        return this._fetch(`/api/v1/schwab/private/quotes?${params.toString()}`, { gridForce: true, gridTtlMs: 0 });
    }

    // Ten-year portfolio query
    async getTenYearPortfolio({ capital = 1000000, years = 10, profile = null } = {}) {
        const params = new URLSearchParams({
            capital: String(capital),
            years: String(years),
        });
        if (profile) params.set('profile', profile);
        return this._fetch(`/api/v1/ten-year-portfolio/weekly?${params.toString()}`);
    }

    async uploadTenYearWorkbook(file, { capital = 1000000, years = 10 } = {}) {
        const params = new URLSearchParams({ capital: String(capital), years: String(years) });
        const form = new FormData();
        form.append('file', file);
        return this._fetchForm(`/api/v1/ten-year-portfolio/workbook/analyze?${params.toString()}`, form);
    }

    async exportTenYearWorkbook(file, { capital = 1000000, years = 10 } = {}) {
        const params = new URLSearchParams({ capital: String(capital), years: String(years) });
        const form = new FormData();
        form.append('file', file);
        return this._download(`/api/v1/ten-year-portfolio/workbook/export.xlsx?${params.toString()}`, {
            method: 'POST',
            body: form,
        });
    }

    async exportTenYearModel({ capital = 1000000, years = 10 } = {}) {
        const params = new URLSearchParams({ capital: String(capital), years: String(years) });
        return this._download(`/api/v1/ten-year-portfolio/export.xlsx?${params.toString()}`);
    }

    async getDadTickerGold(ticker, { refreshFinviz = false } = {}) {
        const qs = refreshFinviz ? '?refresh_finviz=true' : '';
        return this._fetch(`/api/v1/dad/ticker/${encodeURIComponent(ticker)}/gold${qs}`, {
            gridForce: refreshFinviz,
        });
    }

    async getDadTickerEvidence(ticker, { limit = 50, offset = 0 } = {}) {
        const params = new URLSearchParams({
            limit: String(limit),
            offset: String(offset),
        });
        return this._fetch(`/api/v1/dad/ticker/${encodeURIComponent(ticker)}/evidence?${params.toString()}`);
    }

    async getDadTickerChart(ticker, { range = '1Y', points = 220 } = {}) {
        const params = new URLSearchParams({
            range,
            points: String(points),
        });
        return this._fetch(`/api/v1/dad/ticker/${encodeURIComponent(ticker)}/chart?${params.toString()}`);
    }

    async getDadTickerFinviz(ticker, { refreshFinviz = false } = {}) {
        const qs = refreshFinviz ? '?refresh_finviz=true' : '';
        return this._fetch(`/api/v1/dad/ticker/${encodeURIComponent(ticker)}/finviz${qs}`, {
            gridForce: refreshFinviz,
        });
    }

    async getDadTickerOptions(ticker, { days = 90, limit = 90 } = {}) {
        const params = new URLSearchParams({
            days: String(days),
            limit: String(limit),
        });
        return this._fetch(`/api/v1/dad/ticker/${encodeURIComponent(ticker)}/options?${params.toString()}`);
    }

    /**
     * Exchange the Bearer session for a short-lived, single-use stream ticket.
     * EventSource cannot send headers, and the session JWT must never travel in
     * a URL (it lands in proxy/access logs). Returns the ticket or null.
     */
    async createStreamTicket(path) {
        const token = this.token;
        if (!token) return null;
        try {
            const response = await fetch(`${this.baseUrl}/api/v1/auth/stream-ticket`, {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json',
                    Authorization: `Bearer ${token}`,
                },
                body: JSON.stringify({ path }),
            });
            if (!response.ok) return null;
            const data = await response.json();
            return typeof data?.ticket === 'string' ? data.ticket : null;
        } catch (_) {
            return null;
        }
    }

    /**
     * Open a ticket-authenticated EventSource. Returns a handle with close()
     * synchronously; the EventSource opens once the ticket arrives. If no
     * ticket can be obtained, onTicketError fires and nothing is opened.
     */
    openTicketedEventSource(path, params = null, { onOpen = null, onTicketError = null, relative = false } = {}) {
        let closed = false;
        let source = null;
        const handle = {
            get source() { return source; },
            close() {
                closed = true;
                source?.close();
            },
        };
        this.createStreamTicket(path).then(ticket => {
            if (closed) return;
            if (!ticket) {
                onTicketError?.({ type: 'ticket', message: 'Stream authorization failed' });
                return;
            }
            const query = new URLSearchParams(params || undefined);
            query.set('ticket', ticket);
            const base = relative ? '' : this.baseUrl;
            source = new EventSource(`${base}${path}?${query.toString()}`);
            onOpen?.(source);
        });
        return handle;
    }

    streamDadTickerGold(ticker, {
        refreshFinviz = false,
        onEvent = null,
        onError = null,
        onDone = null,
    } = {}) {
        const params = new URLSearchParams();
        if (refreshFinviz) params.set('refresh_finviz', 'true');
        const path = `/api/v1/dad/ticker/${encodeURIComponent(ticker)}/gold/stream`;
        const eventNames = ['start', 'compact', 'evidence', 'chart', 'finviz', 'options', 'done'];
        return this.openTicketedEventSource(path, params, {
            onTicketError: event => onError?.(event),
            onOpen: source => {
                const handleNamedEvent = (name, event) => {
                    let payload = {};
                    try {
                        payload = event?.data ? JSON.parse(event.data) : {};
                    } catch (_) {
                        payload = { raw: event?.data || '' };
                    }
                    onEvent?.(name, payload);
                    if (name === 'done') {
                        onDone?.(payload);
                        source.close();
                    }
                };

                eventNames.forEach(name => {
                    source.addEventListener(name, event => handleNamedEvent(name, event));
                });
                source.addEventListener('error', event => {
                    if (event?.data) {
                        handleNamedEvent('error', event);
                    } else {
                        onError?.(event);
                    }
                });
            },
        });
    }

    async _fetchForm(path, form) {
        const headers = {};
        if (this.token) {
            headers['Authorization'] = `Bearer ${this.token}`;
        }
        try {
            const response = await fetch(`${this.baseUrl}${path}`, {
                method: 'POST',
                body: form,
                headers,
            });
            if (!response.ok) {
                const body = await response.text().catch(() => '');
                let message = response.statusText;
                try {
                    const parsed = JSON.parse(body);
                    message = parsed.detail || parsed.message || message;
                } catch (_) {
                    message = httpErrorMessage(
                        response.status, response.statusText, body, response.headers?.get?.('content-type'),
                    );
                }
                return { error: true, status: response.status, message };
            }
            return await response.json();
        } catch (networkErr) {
            return { error: true, status: 0, message: networkErr.message || 'Network error' };
        }
    }

    async _download(path, options = {}) {
        const headers = { ...(options.headers || {}) };
        if (this.token) {
            headers['Authorization'] = `Bearer ${this.token}`;
        }
        const response = await fetch(`${this.baseUrl}${path}`, { ...options, headers });
        if (!response.ok) {
            const message = await response.text().catch(() => response.statusText);
            throw new GRIDApiError(response.status, message || response.statusText);
        }
        const blob = await response.blob();
        const disposition = response.headers.get('content-disposition') || '';
        const match = disposition.match(/filename="([^"]+)"/);
        return { blob, filename: match?.[1] || 'grid-export.xlsx' };
    }

    // Journal
    async getJournal(params = {}) {
        const qs = new URLSearchParams(params).toString();
        return this._fetch(`/api/v1/journal?${qs}`);
    }
    async getJournalEntry(id) { return this._fetch(`/api/v1/journal/${id}`); }
    async createJournalEntry(data) {
        return this._fetch('/api/v1/journal', { method: 'POST', body: JSON.stringify(data) });
    }
    async recordOutcome(id, data) {
        return this._fetch(`/api/v1/journal/${id}/outcome`, {
            method: 'PUT',
            body: JSON.stringify(data),
        });
    }
    async getJournalStats() { return this._fetch('/api/v1/journal/stats'); }

    // Models
    async getModels(params = {}) {
        const qs = new URLSearchParams(params).toString();
        return this._fetch(`/api/v1/models?${qs}`);
    }
    async getModel(id) { return this._fetch(`/api/v1/models/${id}`); }
    async transitionModel(id, data) {
        return this._fetch(`/api/v1/models/${id}/transition`, {
            method: 'POST',
            body: JSON.stringify(data),
        });
    }
    async rollbackModel(id) {
        return this._fetch(`/api/v1/models/${id}/rollback`, { method: 'POST' });
    }
    async getProductionModels() { return this._fetch('/api/v1/models/production'); }

    // Discovery
    async triggerOrthogonality() {
        return this._fetch('/api/v1/discovery/orthogonality', { method: 'POST' });
    }
    async triggerClustering(n = 3) {
        return this._fetch(`/api/v1/discovery/clustering?n_components=${n}`, { method: 'POST' });
    }
    async getDiscoveryCorrelationMatrix(period = 90, regime = 'all') {
        return this._fetch(`/api/v1/discovery/correlation-matrix?period=${period}&regime=${encodeURIComponent(regime)}`);
    }
    async getJobs() { return this._fetch('/api/v1/discovery/jobs'); }
    async getResults(type) { return this._fetch(`/api/v1/discovery/results/${type}`); }
    async getHypotheses(params = {}) {
        const qs = new URLSearchParams(params).toString();
        return this._fetch(`/api/v1/discovery/hypotheses?${qs}`);
    }

    // Config
    async getConfig() { return this._fetch('/api/v1/config'); }
    async getSources() { return this._fetch('/api/v1/config/sources'); }
    async updateSource(id, data) {
        return this._fetch(`/api/v1/config/sources/${id}`, {
            method: 'PUT',
            body: JSON.stringify(data),
        });
    }

    // Agents
    async getAgentStatus() { return this._fetch('/api/v1/agents/status'); }
    async triggerAgentRun(data) {
        return this._fetch('/api/v1/agents/run', {
            method: 'POST',
            body: JSON.stringify(data),
        });
    }
    async getAgentRuns(limit = 20) {
        return this._fetch(`/api/v1/agents/runs?limit=${limit}`);
    }
    async getAgentRun(id) { return this._fetch(`/api/v1/agents/runs/${id}`); }
    async runAgentBacktest(data = {}) {
        return this._fetch('/api/v1/agents/backtest', {
            method: 'POST',
            body: JSON.stringify(data),
        });
    }
    async getBacktestSummary(days = 90) {
        return this._fetch(`/api/v1/agents/backtest/summary?days_back=${days}`);
    }
    async getAgentSchedule() { return this._fetch('/api/v1/agents/schedule'); }
    async startAgentSchedule() {
        return this._fetch('/api/v1/agents/schedule/start', { method: 'POST' });
    }
    async stopAgentSchedule() {
        return this._fetch('/api/v1/agents/schedule/stop', { method: 'POST' });
    }

    // Watchlist
    async getWatchlist(params = {}) {
        const qs = new URLSearchParams(params).toString();
        return this._fetch(`/api/v1/watchlist/?${qs}`);
    }
    async addToWatchlist(data) {
        return this._fetch('/api/v1/watchlist/', {
            method: 'POST', body: JSON.stringify(data),
        });
    }
    async removeFromWatchlist(ticker) {
        return this._fetch(`/api/v1/watchlist/${encodeURIComponent(ticker)}`, {
            method: 'DELETE',
        });
    }
    async getTickerAnalysis(ticker, period = '3M', options) {
        if (options !== undefined) {
            if (!options || options.storedOnly !== true) throw new Error('stored_mode_invalid');
            const snapshot = snapshotStoredRequest(options.storedRequest);
            const query = new URLSearchParams({ period, stored_only: 'true', stored_request: snapshot.json });
            return this._fetch(`/api/v1/watchlist/${encodeURIComponent(ticker)}/analysis?${query}`);
        }
        const qs = period && period !== '3M' ? `?period=${encodeURIComponent(period)}` : '';
        return this._fetch(`/api/v1/watchlist/${encodeURIComponent(ticker)}/analysis${qs}`);
    }
    async getWatchlistEnriched(limit = 20) {
        return this._fetch(`/api/v1/watchlist/enriched?limit=${limit}`);
    }
    async searchWatchlistTickers(query) {
        return this._fetch(`/api/v1/watchlist/search?q=${encodeURIComponent(query)}`);
    }
    async getTickerOverview(ticker) {
        return this._fetch(`/api/v1/watchlist/${encodeURIComponent(ticker)}/overview`);
    }
    /** Fast, LLM-free price/options snapshot — powers the stepdad.finance pulse tile. */
    async getTickerQuote(ticker) {
        return this._fetch(`/api/v1/watchlist/${encodeURIComponent(ticker)}/quote`);
    }
    async refreshWatchlistPrices() {
        return this._fetch('/api/v1/watchlist/refresh-prices', { method: 'POST' });
    }
    async getWatchlistPrices() {
        return this._fetch('/api/v1/watchlist/prices');
    }
    async getPortfolio() {
        return this._fetch('/api/v1/watchlist/portfolio');
    }
    async preloadWatchlist() {
        return this._fetch('/api/v1/watchlist/preload');
    }
    async getTickerEdge(ticker) {
        return this._fetch(`/api/v1/watchlist/${encodeURIComponent(ticker)}/edge`);
    }
    async getFeatureTimeframes(feature, periods = '5d,5w,3m,1y,5y') {
        return this._fetch(`/api/v1/signals/timeframes?feature=${encodeURIComponent(feature)}&periods=${encodeURIComponent(periods)}`);
    }
    async promoteHypothesis(hypothesisId) {
        return this._fetch(`/api/v1/discovery/hypotheses/${hypothesisId}/promote`, { method: 'POST' });
    }
    async getHypothesisResults(params = {}) {
        const qs = new URLSearchParams(params).toString();
        return this._fetch(`/api/v1/discovery/hypotheses/results?${qs}`);
    }

    // Settings
    async getSettings() { return this._fetch('/api/v1/system/settings'); }
    async updateSettings(data) {
        return this._fetch('/api/v1/system/settings', { method: 'POST', body: JSON.stringify(data) });
    }
    async getApiKeys() { return this._fetch('/api/v1/system/api-keys'); }
    async getServices() { return this._fetch('/api/v1/system/services'); }
    async getHermesStatus(limit = 20) { return this._fetch(`/api/v1/system/hermes-status?limit=${limit}`); }
    async getFreshness() { return this._fetch('/api/v1/system/freshness'); }
    async getHealth() { return this._fetch('/api/v1/system/health'); }
    async getPipelineHealth() { return this._fetch('/api/v1/system/pipeline-health'); }

    // God view (G8): read-only, point-in-time pillar summary. asOf is an ISO
    // date or an offset-qualified ISO datetime; omitted means server now.
    async getGodViewLatest({ asOf = null } = {}) {
        const params = new URLSearchParams();
        if (asOf) params.set('as_of', asOf);
        const qs = params.toString();
        return this._fetch(`/api/v1/godview/latest${qs ? `?${qs}` : ''}`);
    }
    async getArchitecture() { return this._fetch('/api/v1/system/architecture'); }

    // Signals
    async getSignals() { return this._fetch('/api/v1/signals'); }
    async getSignalSnapshot() { return this._fetch('/api/v1/signals/snapshot'); }
    async getCelestialSignals() { return this._fetch('/api/v1/signals/celestial'); }
    async getCrucixSignals() { return this._fetch('/api/v1/signals/crucix'); }
    async getConvictionScores(minScore = 20) { return this._fetch(`/api/v1/signals/conviction?min_score=${minScore}`); }
    async getConvictionTicker(ticker) { return this._fetch(`/api/v1/signals/conviction/${encodeURIComponent(ticker)}`); }
    /**
     * Full decision stack for one ticker (oracle → red team → provenance with
     * coverage → base rates → stress → Kelly ticket). Synchronous on the server
     * and can take several seconds; callers should show progress.
     */
    async getConvictionDecision(ticker, { horizonDays = 30, accountSizeUsd = 100000 } = {}) {
        const params = new URLSearchParams({
            horizon_days: String(horizonDays),
            account_size_usd: String(accountSizeUsd),
        });
        return this._fetch(`/api/v1/conviction/ticker/${encodeURIComponent(ticker)}?${params.toString()}`);
    }
    /**
     * Latest persisted universe sweep (the Sunday 90 d long-horizon job writes
     * these). Cheap: a single row read, no decision-stack run. 404 when the
     * job has not run yet at that horizon.
     */
    async getLatestSweep({ horizonDays = null, universe = null } = {}) {
        const params = new URLSearchParams();
        if (horizonDays) params.set('horizon_days', String(horizonDays));
        if (universe) params.set('universe', universe);
        const qs = params.toString();
        return this._fetch(`/api/v1/conviction/sweeps/latest${qs ? `?${qs}` : ''}`);
    }
    async listSweeps({ limit = 20, offset = 0, horizonDays = null } = {}) {
        const params = new URLSearchParams({ limit: String(limit), offset: String(offset) });
        if (horizonDays) params.set('horizon_days', String(horizonDays));
        return this._fetch(`/api/v1/conviction/sweeps?${params.toString()}`);
    }

    // Options
    async getOptionsSignals(ticker = '', limit = 50) {
        const qs = new URLSearchParams({ ...(ticker && { ticker }), limit: String(limit) }).toString();
        return this._fetch(`/api/v1/options/signals?${qs}`);
    }
    async scanMispricing(minScore = 5.0) {
        return this._fetch(`/api/v1/options/scan?min_score=${minScore}`);
    }
    async get100xOpportunities() { return this._fetch('/api/v1/options/100x'); }
    async getGEXProfile(ticker) {
        return this._fetch(`/api/v1/derivatives/gex/${encodeURIComponent(ticker)}`);
    }
    async getVannaCharm(ticker) {
        return this._fetch(`/api/v1/derivatives/vanna-charm/${encodeURIComponent(ticker)}`);
    }
    async getFlowTimeline(ticker, days = 90) {
        return this._fetch(`/api/v1/derivatives/flow-timeline/${encodeURIComponent(ticker)}?days=${days}`);
    }

    // Options Recommendations
    async getOptionsRecommendations(ticker = '') {
        const qs = ticker ? `?ticker=${encodeURIComponent(ticker)}` : '';
        return this._fetch(`/api/v1/options/recommendations${qs}`);
    }
    async refreshOptionsRecommendations() {
        return this._fetch('/api/v1/options/recommendations/refresh', { method: 'POST' });
    }
    async getOptionsRecommendationHistory(params = {}) {
        const qs = new URLSearchParams(params).toString();
        return this._fetch(`/api/v1/options/recommendations/history?${qs}`);
    }

    async getOptionsHistory(ticker = '', days = 30, only100x = false, limit = 50) {
        const params = new URLSearchParams({ days: String(days), limit: String(limit) });
        if (ticker) params.set('ticker', ticker);
        if (only100x) params.set('only_100x', 'true');
        return this._fetch(`/api/v1/options/history?${params}`);
    }

    // Physics — news momentum
    async getNewsMomentum(lookbackDays = 63) {
        return this._fetch(`/api/v1/physics/momentum?lookback_days=${lookbackDays}`);
    }

    // Features
    async getFeatures() { return this._fetch('/api/v1/config/features'); }
    async updateFeature(id, data) {
        return this._fetch(`/api/v1/config/features/${id}`, {
            method: 'PUT', body: JSON.stringify(data),
        });
    }

    // Workflows
    async getWorkflows() { return this._fetch('/api/v1/workflows'); }
    async getEnabledWorkflows() { return this._fetch('/api/v1/workflows/enabled'); }
    async enableWorkflow(name) {
        return this._fetch(`/api/v1/workflows/${name}/enable`, { method: 'POST' });
    }
    async disableWorkflow(name) {
        return this._fetch(`/api/v1/workflows/${name}/disable`, { method: 'POST' });
    }
    async runWorkflow(name) {
        return this._fetch(`/api/v1/workflows/${name}/run`, { method: 'POST' });
    }
    async runOrthogonality() {
        return this._fetch('/api/v1/discovery/orthogonality', { method: 'POST' });
    }
    async getSectorFlows() { return this._fetch('/api/v1/flows/sectors'); }
    async getSankeyData(asOf = null) {
        const qs = asOf ? `?as_of=${asOf}` : '';
        return this._fetch(`/api/v1/flows/sankey${qs}`);
    }
    async getSectorDetail(sectorName) { return this._fetch(`/api/v1/flows/sectors/${encodeURIComponent(sectorName)}/detail`); }
    async getSectorHealth(sectorName) { return this._fetch(`/api/v1/sectors/${encodeURIComponent(sectorName)}/health`); }
    async getActorProfileDetail(actorId, sector = null) {
        const qs = sector ? `?sector=${encodeURIComponent(sector)}` : '';
        return this._fetch(`/api/v1/actors/${encodeURIComponent(actorId)}/detail${qs}`);
    }
    async getActorSupplyChain(actorId, direction = 'both', depth = 2) {
        return this._fetch(`/api/v1/actors/${encodeURIComponent(actorId)}/supply_chain?direction=${direction}&depth=${depth}`);
    }
    async getActorCapitalFlow(actorId, periods = 4, periodType = 'annual') {
        return this._fetch(`/api/v1/actors/${encodeURIComponent(actorId)}/capital_flow?periods=${periods}&period_type=${periodType}`);
    }
    async getRecentTradeTickets(sinceHours = 24) {
        return this._fetch(`/api/v1/trade-tickets/recent?since_hours=${sinceHours}`);
    }
    async getTicketsForPrediction(predictionId) {
        return this._fetch(`/api/v1/contagion/${encodeURIComponent(predictionId)}/tickets`);
    }
    async getActorNews(actorId, limit = 20) {
        return this._fetch(`/api/v1/actors/${encodeURIComponent(actorId)}/news?limit=${limit}`);
    }
    async getActorTrustCog(actorId) {
        return this._fetch(`/api/v1/actors/${encodeURIComponent(actorId)}/trust-cog`);
    }
    async getOraclePredictLive(ticker, horizon = 7) {
        return this._fetch(`/api/v1/oracle/predict-live/${encodeURIComponent(ticker)}?horizon=${horizon}`);
    }
    async getActorExplain(actorId, date = null, windowDays = 5) {
        const params = new URLSearchParams();
        if (date) params.set('date', date);
        params.set('window_days', String(windowDays));
        return this._fetch(`/api/v1/actors/${encodeURIComponent(actorId)}/explain?${params}`);
    }
    async getMoneyMap() { return this._fetch('/api/v1/flows/money-map'); }
    async getCompanyDrill(ticker) { return this._fetch(`/api/v1/flows/company/${encodeURIComponent(ticker)}`); }
    async getAggregatedFlows(sector = null, period = 'weekly', days = 30) {
        const params = new URLSearchParams({ period, days });
        if (sector) params.set('sector', sector);
        return this._fetch(`/api/v1/flows/aggregated?${params}`);
    }
    async getFlowMomentum(ticker) {
        return this._fetch(`/api/v1/flows/momentum/${encodeURIComponent(ticker)}`);
    }

    // Flow Engine v2
    async getFlowMapV2() { return this._fetch('/api/v1/flows/flow-map-v2'); }
    async getJunctionPoints() { return this._fetch('/api/v1/flows/junction-points'); }
    async getFlowLayers() { return this._fetch('/api/v1/flows/layers'); }
    async getFlowLayerDetail(layerId) { return this._fetch(`/api/v1/flows/layers/${encodeURIComponent(layerId)}`); }
    async getFlowWaterfall(source = 'fed') { return this._fetch(`/api/v1/flows/waterfall?source=${encodeURIComponent(source)}`); }
    async getFlowOrthogonality() { return this._fetch('/api/v1/flows/orthogonality'); }
    /** Paid call (Imagen) — POST only, gated server-side behind GRID_ALLOW_PAID_LLM. */
    async generateFlowImage(type, style = 'dark') {
        return this._fetch(`/api/v1/flows/generate-image/${encodeURIComponent(type)}?style=${style}`, { method: 'POST' });
    }
    async getCdsDashboard() { return this._fetch('/api/v1/flows/cds'); }
    async getCdsHistory(seriesKey, days = 365) {
        return this._fetch(`/api/v1/flows/cds/history/${encodeURIComponent(seriesKey)}?days=${days}`);
    }

    // Audio Briefing (flow-engine powered, OpenAI TTS)
    /** Latest saved briefing, read-only: {status: 'SUCCESS'|'not_generated', briefing}. */
    async getFlowBriefing() {
        return this._fetch('/api/v1/flows/briefing');
    }
    /** Explicitly generate a new briefing (LLM script + optional TTS). */
    async generateFlowBriefing(audio = true) {
        return this._fetch(`/api/v1/flows/briefing?audio=${audio ? 'true' : 'false'}`, { method: 'POST' });
    }
    /**
     * Fetch a briefing MP3 with the Authorization header and return an object
     * URL for <audio src>. The session token never goes in the URL. Callers
     * own the returned URL and should URL.revokeObjectURL it when done.
     */
    async loadFlowBriefingAudio(filename = null) {
        const path = filename
            ? `/api/v1/flows/briefing/audio/${encodeURIComponent(filename)}`
            : '/api/v1/flows/briefing/audio';
        const headers = this.token ? { Authorization: `Bearer ${this.token}` } : {};
        try {
            const response = await fetch(`${this.baseUrl}${path}`, { headers });
            if (!response.ok) return null;
            const type = response.headers?.get?.('content-type') || '';
            if (!type.startsWith('audio/')) return null;
            const blob = await response.blob();
            return URL.createObjectURL(blob);
        } catch (_) {
            return null;
        }
    }
    async listFlowBriefings() {
        return this._fetch('/api/v1/flows/briefing/list');
    }
    async getFlowBriefingDetail(filename) {
        return this._fetch(`/api/v1/flows/briefing/detail/${encodeURIComponent(filename)}`);
    }

    // Deep Dives
    async getDeepDives(days = 90) {
        return this._fetch(`/api/v1/intelligence/deep-dives?days=${days}`);
    }
    async getDeepDive(id) {
        return this._fetch(`/api/v1/intelligence/deep-dives/${id}`);
    }
    async triggerDeepDive() {
        return this._fetch('/api/v1/intelligence/deep-dives/generate', { method: 'POST' });
    }

    // Research Archive
    async getResearchArchive(days = 365) {
        return this._fetch(`/api/v1/intelligence/archive?days=${days}`);
    }

    async validateWorkflow(name) {
        return this._fetch(`/api/v1/workflows/${name}/validate`);
    }
    async getWorkflowWaves() { return this._fetch('/api/v1/workflows/waves'); }
    async getWorkflowSchedule() { return this._fetch('/api/v1/workflows/schedule'); }

    // Physics
    async runPhysicsVerification(asOf) {
        const qs = asOf ? `?as_of=${asOf}` : '';
        return this._fetch(`/api/v1/physics/verify${qs}`);
    }
    async getConventions() { return this._fetch('/api/v1/physics/conventions'); }
    async getConvention(domain) { return this._fetch(`/api/v1/physics/conventions/${domain}`); }
    async getOUParams(feature, window = 252) {
        return this._fetch(`/api/v1/physics/ou/${feature}?window=${window}`);
    }
    async getHurst(feature) { return this._fetch(`/api/v1/physics/hurst/${feature}`); }
    async getEnergy(feature) { return this._fetch(`/api/v1/physics/energy/${feature}`); }
    async getNewsEnergy(lookbackDays = 30, asOf) {
        const params = new URLSearchParams({ lookback_days: lookbackDays });
        if (asOf) params.set('as_of', asOf);
        return this._fetch(`/api/v1/physics/news-energy?${params}`);
    }
    async getPhysicsDashboard(asOf) {
        const qs = asOf ? `?as_of=${asOf}` : '';
        return this._fetch(`/api/v1/physics/dashboard${qs}`);
    }

    // Ollama
    async getOllamaStatus() { return this._fetch('/api/v1/ollama/status'); }
    async generateBriefing(type = 'hourly') {
        return this._fetch('/api/v1/ollama/briefing', {
            method: 'POST', body: JSON.stringify({ briefing_type: type }),
        });
    }
    async getLatestBriefing(type = 'hourly') {
        return this._fetch(`/api/v1/ollama/briefing/latest?briefing_type=${type}`);
    }
    async listBriefings(type = '', limit = 20) {
        return this._fetch(`/api/v1/ollama/briefings?briefing_type=${type}&limit=${limit}`);
    }
    async readBriefing(filename) {
        return this._fetch(`/api/v1/ollama/briefings/${filename}`);
    }
    async askOllama(question, context = '') {
        return this._fetch('/api/v1/ollama/ask', {
            method: 'POST', body: JSON.stringify({ question, context }),
        });
    }
    async explainRelationship(featureA, featureB, pattern) {
        return this._fetch('/api/v1/ollama/explain', {
            method: 'POST',
            body: JSON.stringify({ feature_a: featureA, feature_b: featureB, observed_pattern: pattern }),
        });
    }
    async generateHypotheses(pattern, n = 3) {
        return this._fetch('/api/v1/ollama/hypotheses', {
            method: 'POST', body: JSON.stringify({ pattern_description: pattern, n_candidates: n }),
        });
    }
    async analyzeRegimeTransition(fromRegime, toRegime, changes = {}) {
        return this._fetch('/api/v1/ollama/regime-analysis', {
            method: 'POST',
            body: JSON.stringify({ from_regime: fromRegime, to_regime: toRegime, feature_changes: changes }),
        });
    }
    async getCapitalFlowResearch(sectors = null, asOf = null, force = false) {
        return this._fetch('/api/v1/ollama/capital-flows', {
            method: 'POST',
            body: JSON.stringify({ sectors, as_of: asOf, force }),
        });
    }

    // Ask GRID (Chat)
    async askGRID(question, contextTicker = null, history = [], timeframe = null) {
        return this._fetch('/api/v1/chat/ask', {
            method: 'POST',
            body: JSON.stringify({
                question,
                context_ticker: contextTicker,
                timeframe,
                history,
            }),
        });
    }

    /** stepdad.finance composer: NL request -> dashboard layout (widgets + allocation). */
    async compose(question, history = []) {
        return this._fetch('/api/v1/chat/compose', {
            method: 'POST',
            body: JSON.stringify({ question, history }),
        });
    }

    /** Record whether dad wants a ping when a not-yet-built request ships. */
    async setCapabilityPing(requestId, wants) {
        return this._fetch(`/api/v1/chat/capability/${encodeURIComponent(requestId)}/ping`, {
            method: 'POST',
            body: JSON.stringify({ wants: !!wants }),
        });
    }

    /** Price alerts: text me when a stock crosses a price. */
    async createAlert(ticker, direction, threshold, note = null) {
        return this._fetch('/api/v1/alerts', {
            method: 'POST',
            body: JSON.stringify({ ticker, direction, threshold, note }),
        });
    }

    /** List the current user's active + recently triggered price alerts. */
    async listAlerts() {
        return this._fetch('/api/v1/alerts');
    }

    /** Cancel (deactivate) a price alert. */
    async cancelAlert(alertId) {
        return this._fetch(`/api/v1/alerts/${encodeURIComponent(alertId)}`, {
            method: 'DELETE',
        });
    }

    /**
     * Streaming verdict (SSE). onDelta(fullTextSoFar) fires per chunk so the UI
     * can render the answer as it's written. Returns the final text. Pass an
     * AbortSignal to cancel (e.g. on unmount).
     */
    async askStream(question, { history = [], onDelta, signal } = {}) {
        const res = await fetch(`${this.baseUrl}/api/v1/chat/ask/stream`, {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
                ...(this.token ? { Authorization: `Bearer ${this.token}` } : {}),
            },
            body: JSON.stringify({ question, history }),
            signal,
        });
        if (!res.ok || !res.body) throw new Error(`HTTP ${res.status}`);
        const reader = res.body.getReader();
        const decoder = new TextDecoder();
        let buf = '';
        let full = '';
        for (;;) {
            const { done, value } = await reader.read();
            if (done) break;
            buf += decoder.decode(value, { stream: true });
            const events = buf.split('\n\n');
            buf = events.pop() || '';
            for (const evt of events) {
                const line = evt.trim();
                if (!line.startsWith('data:')) continue;
                let obj;
                try { obj = JSON.parse(line.slice(5).trim()); } catch { continue; }
                if (obj.error) throw new Error(obj.message || 'stream error');
                if (obj.delta) { full += obj.delta; if (onDelta) onDelta(full); }
            }
        }
        return full;
    }

    // Actor Network
    /** Overview graph; params {limit, groups, sector, community} (none -> the preloaded default URL). */
    async getActorNetwork(params = {}) {
        const qs = new URLSearchParams(
            Object.entries(params || {}).filter(([, v]) => v !== undefined && v !== null && v !== ''),
        ).toString();
        return this._fetch(`/api/v1/intelligence/actor-network${qs ? `?${qs}` : ''}`);
    }
    /** Bounded k-hop neighbourhood of one actor (expand on node click). */
    async getActorUniverseEgo(actorId, { depth = 1, fanout = 25, maxNodes = 150 } = {}) {
        return this._fetch(`/api/v1/intelligence/actor-universe/ego/${encodeURIComponent(actorId)}?depth=${depth}&fanout=${fanout}&max_nodes=${maxNodes}`);
    }
    async getPowerMap(sectorName) { return this._fetch(`/api/v1/intelligence/power-map/${encodeURIComponent(sectorName)}`); }
    async getEgoGraphSearch(q) { return this._fetch(`/api/v1/intelligence/ego-graph/search?q=${encodeURIComponent(q)}`); }
    async getEgoGraph(actorId, depth = 2, maxNodes = 80) { return this._fetch(`/api/v1/intelligence/ego-graph/${encodeURIComponent(actorId)}?depth=${depth}&max_nodes=${maxNodes}`); }
    /** Cross-domain expansion for a ticker: supplier → causation → committee → member trades. */
    async getIntelExpand(ticker) { return this._fetch(`/api/v1/intelligence/intel-expand/${encodeURIComponent(ticker)}`); }
    async getGrandPowerMap(limit = 50) { return this._fetch(`/api/v1/intelligence/grand-power-map?limit=${limit}`); }
    async getActorDetail(id) { return this._fetch(`/api/v1/intelligence/actor/${encodeURIComponent(id)}`); }
    async getActorNeighborhood(id, depth = 3, maxNodes = 2000) {
        return this._fetch(`/api/v1/intelligence/actor/${encodeURIComponent(id)}/neighborhood?depth=${depth}&max_nodes=${maxNodes}`);
    }
    async getActorPath(fromId, toId) {
        return this._fetch(`/api/v1/intelligence/actor/${encodeURIComponent(fromId)}/path/${encodeURIComponent(toId)}`);
    }
    async getActorConnections(id) {
        return this._fetch(`/api/v1/intelligence/actor/${encodeURIComponent(id)}/connections`);
    }
    async getSpiderStats() {
        return this._fetch('/api/v1/intelligence/spider/stats');
    }

    // Intelligence Dashboard (unified)
    async getIntelDashboard() { return this._fetch('/api/v1/intelligence/dashboard'); }

    /**
     * Async post-mortem lessons (LLM synthesis of recent failures).
     *
     * Dropped from the cold dashboard payload on 2026-05-16 (saved 8.5s).
     * Backend endpoint (task #63) is 3-tier cached: cold ~30s, in-proc 27ms,
     * DB-backed 37ms. Pass `refresh=true` to force regeneration (~30s).
     *
     * @param {number} n   max number of lessons to return (default 5)
     * @param {number} days lookback window in days (default 30)
     * @param {boolean} refresh force regeneration (bypasses cache)
     * @returns {Promise<{lessons: string[], generated_at: string} | {error: true, status: number, message: string}>}
     */
    async getPostmortemLessons(n = 5, days = 30, refresh = false) {
        const params = new URLSearchParams({ n: String(n), days: String(days) });
        if (refresh) params.set('refresh', '1');
        return this._fetch(`/api/v1/postmortem-lessons?${params.toString()}`);
    }

    async getTrustScores() {
        const data = await this._fetch('/api/v1/intelligence/dashboard');
        if (data?.error) return data;
        return { sources: data?.trust?.top_sources ?? [] };
    }

    async getConvergenceAlerts() {
        const data = await this._fetch('/api/v1/intelligence/dashboard');
        if (data?.error) return data;
        return { alerts: data?.trust?.convergence_events ?? [] };
    }

    // Cross-Reference (Lie Detector)
    async getCrossReference() { return this._fetch('/api/v1/intelligence/cross-reference'); }
    async getCrossReferenceNarrative() { return this._fetch('/api/v1/intelligence/cross-reference/narrative'); }
    async getCrossRefHistory() { return this._fetch('/api/v1/intelligence/cross-reference/history'); }

    // Regime Analog Engine
    async getRegimeAnalog() { return this._fetch('/api/v1/intelligence/regime'); }
    async getRegimeAnalogs(n = 20) { return this._fetch(`/api/v1/intelligence/regime/analogs?n=${n}&include_timesfm=true`); }
    async getRegimeHistory(days = 365) { return this._fetch(`/api/v1/intelligence/regime/history?days=${days}`); }

    // Globe
    async getGlobeData() { return this._fetch('/api/v1/intelligence/globe'); }

    // Risk Map
    async getRiskMap() { return this._fetch('/api/v1/intelligence/risk-map'); }

    // Unified Thesis
    async getThesis() { return this._fetch('/api/v1/intelligence/thesis'); }

    // Earnings Calendar
    async getEarningsCalendar(daysAhead = 30) {
        return this._fetch(`/api/v1/earnings/calendar?days_ahead=${daysAhead}`);
    }
    async getRecentEarnings(daysBack = 30) {
        return this._fetch(`/api/v1/earnings/recent?days_back=${daysBack}`);
    }
    async getEarningsSurprise(ticker) {
        return this._fetch(`/api/v1/earnings/surprise/${encodeURIComponent(ticker)}`);
    }
    async predictEarnings(ticker) {
        return this._fetch(`/api/v1/earnings/predict/${encodeURIComponent(ticker)}`, { method: 'POST' });
    }
    async getEarningsScorecard() {
        return this._fetch('/api/v1/earnings/scorecard');
    }
    async getEarningsHistory(ticker, limit = 20) {
        return this._fetch(`/api/v1/earnings/history/${encodeURIComponent(ticker)}?limit=${limit}`);
    }
    async runEarningsCycle() {
        return this._fetch('/api/v1/earnings/cycle', { method: 'POST' });
    }

    // Trend Tracker
    async getTrends(days = 90) { return this._fetch(`/api/v1/intelligence/trends?days=${days}`); }

    // Associations
    async getCorrelationMatrix(days = 252) {
        return this._fetch(`/api/v1/associations/correlation-matrix?days=${days}`);
    }
    async getSmartHeatmap(family = null, orthogonalOnly = true) {
        let url = `/api/v1/discovery/smart-heatmap?orthogonal_only=${orthogonalOnly}`;
        if (family) url += `&family=${encodeURIComponent(family)}`;
        return this._fetch(url);
    }
    async getTimeseries(featureNames, days = 30) {
        return this._fetch(`/api/v1/signals/timeseries?features=${encodeURIComponent(featureNames.join(','))}&days=${days}`);
    }
    async getLagAnalysis(featureA, featureB, maxLag = 10) {
        return this._fetch(
            `/api/v1/associations/lag-analysis?feature_a=${encodeURIComponent(featureA)}&feature_b=${encodeURIComponent(featureB)}&max_lag=${maxLag}`
        );
    }
    async getAssociationClusters() {
        return this._fetch('/api/v1/associations/clusters');
    }
    async getRegimeFeatures(days = 504) {
        return this._fetch(`/api/v1/associations/regime-features?days=${days}`);
    }
    async getAnomalies(sigma = 2.5) {
        return this._fetch(`/api/v1/associations/anomalies?sigma_threshold=${sigma}`);
    }

    // Snapshots
    async getSnapshotCategories(limit = 500) {
        return this._fetch(`/api/v1/snapshots/categories?limit=${limit}`);
    }
    async getSnapshotLatest(category, n = 1) {
        return this._fetch(`/api/v1/snapshots/latest/${encodeURIComponent(category)}?n=${n}`);
    }
    async getSnapshotHistory(category, startDate = null, endDate = null) {
        const params = new URLSearchParams();
        if (startDate) params.set('start_date', startDate);
        if (endDate) params.set('end_date', endDate);
        const qs = params.toString();
        return this._fetch(`/api/v1/snapshots/history/${encodeURIComponent(category)}${qs ? '?' + qs : ''}`);
    }
    async compareSnapshots(category, dateA, dateB) {
        return this._fetch(
            `/api/v1/snapshots/compare/${encodeURIComponent(category)}?date_a=${encodeURIComponent(dateA)}&date_b=${encodeURIComponent(dateB)}`
        );
    }
    async getOperatorIssues(daysBack = 30, category = null, severity = null) {
        const params = new URLSearchParams({ days_back: String(daysBack) });
        if (category) params.set('category', category);
        if (severity) params.set('severity', severity);
        return this._fetch(`/api/v1/snapshots/issues?${params}`);
    }

    // Backtest
    async runBacktest(startDate = '2015-01-01', capital = 100000, costBps = 10) {
        return this._fetch('/api/v1/backtest/run', {
            method: 'POST',
            body: JSON.stringify({ start_date: startDate, initial_capital: capital, cost_bps: costBps }),
        });
    }
    async getBacktestResults() { return this._fetch('/api/v1/backtest/results'); }
    async getBacktestSummaryPitch() { return this._fetch('/api/v1/backtest/summary'); }
    async generateCharts() {
        return this._fetch('/api/v1/backtest/charts', { method: 'POST' });
    }
    getChartUrl(name) { return `${this.baseUrl}/api/v1/backtest/charts/${name}`; }

    // Paper Trading Strategies
    async getPaperStrategies() { return this._fetch('/api/v1/trading/strategies'); }
    async getStrategyHistory(strategyId) {
        return this._fetch(`/api/v1/trading/strategies/${encodeURIComponent(strategyId)}/history`);
    }
    async promoteToStrategy(data) {
        return this._fetch('/api/v1/trading/strategies/promote', {
            method: 'POST', body: JSON.stringify(data),
        });
    }
    async killStrategy(strategyId) {
        return this._fetch(`/api/v1/trading/strategies/${encodeURIComponent(strategyId)}/kill`, { method: 'POST' });
    }
    async getBacktestWinners(params = {}) {
        const qs = new URLSearchParams(params).toString();
        return this._fetch(`/api/v1/discovery/backtest-results?${qs}`);
    }
    async getTradingDashboard() { return this._fetch('/api/v1/trading/dashboard'); }

    // Paper Trades
    async createPaperTrade() {
        return this._fetch('/api/v1/backtest/paper-trade', { method: 'POST' });
    }
    async listPaperTrades() { return this._fetch('/api/v1/backtest/paper-trades'); }
    async getPaperTrade(filename) {
        return this._fetch(`/api/v1/backtest/paper-trades/${filename}`);
    }
    async scorePredictions() {
        return this._fetch('/api/v1/backtest/paper-trade/score', { method: 'POST' });
    }

    // Push Notifications
    async getVapidKey() { return this._fetch('/api/v1/notifications/vapid-key'); }
    async subscribePush(subscription, userAgent = '') {
        const sub = subscription.toJSON();
        return this._fetch('/api/v1/notifications/subscribe', {
            method: 'POST',
            body: JSON.stringify({
                endpoint: sub.endpoint,
                keys: sub.keys,
                user_agent: userAgent,
            }),
        });
    }
    async unsubscribePush(endpoint) {
        return this._fetch('/api/v1/notifications/unsubscribe', {
            method: 'DELETE',
            body: JSON.stringify({ endpoint }),
        });
    }
    async getNotificationPreferences(endpoint) {
        return this._fetch(`/api/v1/notifications/preferences?endpoint=${encodeURIComponent(endpoint)}`);
    }
    async updateNotificationPreferences(endpoint, prefs) {
        return this._fetch('/api/v1/notifications/preferences', {
            method: 'PUT',
            body: JSON.stringify({ endpoint, ...prefs }),
        });
    }
    async testPush(subscription) {
        const sub = subscription.toJSON();
        return this._fetch('/api/v1/notifications/test', {
            method: 'POST',
            body: JSON.stringify({
                endpoint: sub.endpoint,
                keys: sub.keys,
            }),
        });
    }

    // Intelligence — Event Timeline
    async getEventTimeline(ticker, days = 90) {
        return this._fetch(`/api/v1/intelligence/events?ticker=${encodeURIComponent(ticker)}&days=${days}&include_lead_times=true`);
    }
    async getRecurringPatterns(minOccurrences = 3) {
        return this._fetch(`/api/v1/intelligence/patterns?min_occurrences=${minOccurrences}`);
    }

    // Intelligence — Forensics ("Why did this move?")
    async getForensicReports(ticker, days = 90) {
        return this._fetch(`/api/v1/intelligence/forensics/${encodeURIComponent(ticker)}?days=${days}`);
    }
    async analyzeForensicMove(ticker, date) {
        return this._fetch(`/api/v1/intelligence/forensics/${encodeURIComponent(ticker)}/analyze?date=${encodeURIComponent(date)}`, { method: 'POST' });
    }

    // Intelligence — Causation
    async getCausalLinks(ticker) {
        return this._fetch(`/api/v1/intelligence/causation?ticker=${encodeURIComponent(ticker)}`);
    }

    // Oracle
    async getOracleScoreboard() { return this._fetch('/api/v1/oracle/scoreboard'); }
    async getOracleEvidence() { return this._fetch('/api/v1/oracle/evidence'); }
    // D1 research cards (analysis/d1_card_screen.py): admin only, read-only, never a recommendation.
    async getResearchCards({ kind, reason, contradicted = false, limit = 50, offset = 0 } = {}) {
        const params = new URLSearchParams({ limit, offset });
        if (kind) params.set('kind', kind);
        if (reason) params.set('reason', reason);
        if (contradicted) params.set('contradicted', 'true');
        return this._fetch(`/api/v1/research/cards?${params}`, { cache: 'no-store' });
    }
    async getResearchCard(cardId) { return this._fetch(`/api/v1/research/cards/${encodeURIComponent(cardId)}`, { cache: 'no-store' }); }

    async getOracleForwardHealth() { return this._fetch('/api/v1/oracle/forward-health'); }
    getSpyBandFlags(signal, sessionDate) {
        const query = sessionDate ? '?session_date=' + encodeURIComponent(sessionDate) : '';
        return this._fetch('/api/v1/gamma-watch/spy-band-flags' + query, { signal, cache: 'no-store' });
    }

    getGammaSessionMap(symbol, signal, sessionDate) {
        const query = sessionDate ? '?session_date=' + encodeURIComponent(sessionDate) : '';
        return this._fetch(`/api/v1/gamma-watch/time-map/${encodeURIComponent(symbol)}` + query, { signal, cache: 'no-store' });
    }

    setGammaSessionTracking(symbol, enabled) {
        return this._fetch(`/api/v1/gamma-watch/time-map/${encodeURIComponent(symbol)}/tracking`, {
            method: 'POST', cache: 'no-store', body: JSON.stringify({ enabled }),
        });
    }

    getGammaBoardIntraday(symbol, signal) {
        return this._fetch(`/api/v1/gamma-watch/intraday/${encodeURIComponent(symbol)}`, { signal, cache: 'no-store' });
    }

    getGammaBoardInstrument(symbol, signal) {
        return this._fetch(`/api/v1/gamma-watch/board/${encodeURIComponent(symbol)}`, { signal, cache: 'no-store' });
    }

    async getOraclePredictions(params = {}) {
        const qs = new URLSearchParams(params).toString();
        return this._fetch(`/api/v1/oracle/predictions?${qs}`);
    }
    async getOracleLatest() { return this._fetch('/api/v1/oracle/latest'); }
    async publishOraclePrediction(data) {
        return this._fetch('/api/v1/oracle/publish', {
            method: 'POST', body: JSON.stringify(data),
        });
    }

    // Signal Registry & Ensemble
    async getSignalRegistry(params = {}) {
        const qs = new URLSearchParams(params).toString();
        return this._fetch(`/api/v1/signals/registry${qs ? '?' + qs : ''}`);
    }
    async getSignalRegistryStats() { return this._fetch('/api/v1/signals/registry/stats'); }
    async getSignalRegistryForTicker(ticker) {
        return this._fetch(`/api/v1/signals/registry/ticker/${encodeURIComponent(ticker)}`);
    }
    async refreshSignalRegistry() {
        return this._fetch('/api/v1/signals/registry/refresh', { method: 'POST' });
    }
    async getModelFactory() { return this._fetch('/api/v1/oracle/factory'); }
    async getModelFactoryEntry(modelName) {
        return this._fetch(`/api/v1/oracle/factory/${encodeURIComponent(modelName)}`);
    }
    async ensemblePredict(ticker, regime) {
        return this._fetch('/api/v1/ensemble/predict', {
            method: 'POST',
            body: JSON.stringify({ ticker, regime }),
        });
    }

    // Universal search
    async searchEverything(query) {
        return this._fetch(`/api/v1/search?q=${encodeURIComponent(query)}`);
    }

    // ── Vault ────────────────────────────────────────────────────
    async vaultNotes(params = {}) {
        const qs = new URLSearchParams(params).toString();
        return this._fetch(`/api/v1/vault/notes?${qs}`);
    }

    async vaultNote(id) {
        return this._fetch(`/api/v1/vault/notes/${id}`);
    }

    async vaultSearch(q, domain = '') {
        const qs = new URLSearchParams({ q, ...(domain && { domain }) }).toString();
        return this._fetch(`/api/v1/vault/search?${qs}`);
    }

    async vaultDashboard() {
        return this._fetch('/api/v1/vault/dashboard');
    }

    async vaultChangeStatus(id, status) {
        return this._fetch(`/api/v1/vault/notes/${id}/status`, {
            method: 'PATCH',
            body: JSON.stringify({ status }),
        });
    }

    async vaultCreateNote(data) {
        return this._fetch('/api/v1/vault/notes', {
            method: 'POST',
            body: JSON.stringify(data),
        });
    }

    async vaultSync() {
        return this._fetch('/api/v1/vault/sync', { method: 'POST' });
    }

    async vaultActions(noteId = null, limit = 50) {
        const qs = new URLSearchParams({ limit, ...(noteId && { note_id: noteId }) }).toString();
        return this._fetch(`/api/v1/vault/actions?${qs}`);
    }

    // WebSocket (first-message auth pattern)
    connectWebSocket(onMessage) {
        this._wsShouldReconnect = true;
        if (this._wsReconnectTimer) {
            clearTimeout(this._wsReconnectTimer);
            this._wsReconnectTimer = null;
        }

        const generation = ++this._wsGeneration;

        if (this._ws) {
            try {
                this._ws.close();
            } catch (_) {
                // ignore stale socket close failures
            }
            this._ws = null;
        }

        const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
        const url = `${protocol}//${window.location.host}/ws`;

        const socket = new WebSocket(url);
        this._ws = socket;
        this._wsMaxDelay = 30000;

        socket.onopen = () => {
            if (this._wsGeneration !== generation) {
                return;
            }
            // Send auth token as first message instead of query param
            socket.send(JSON.stringify({ type: 'auth', token: this.token }));
            console.log('WebSocket connected, auth sent');
            this._wsReconnectDelay = 1000;
        };

        socket.onmessage = (event) => {
            if (this._wsGeneration !== generation) {
                return;
            }
            try {
                const data = JSON.parse(event.data);
                onMessage(data);
            } catch (e) {
                console.error('WS parse error:', e);
            }
        };

        socket.onclose = () => {
            useRealtimeStore.getState().setWsConnected(false);
            if (this._ws === socket) {
                this._ws = null;
            }
            if (this._wsGeneration !== generation || !this._wsShouldReconnect) {
                return;
            }

            const delay = this._wsReconnectDelay;
            // Jitter: ±25% to prevent thundering herd
            const jitter = delay * (0.75 + Math.random() * 0.5);
            this._wsReconnectDelay = Math.min(delay * 2, this._wsMaxDelay);
            console.log(`WebSocket disconnected, reconnecting in ${Math.round(jitter)}ms...`);
            this._wsReconnectTimer = setTimeout(() => {
                if (this._wsShouldReconnect && this._wsGeneration === generation && this.token) {
                    this.connectWebSocket(onMessage);
                }
            }, jitter);
        };

        socket.onerror = () => {
            // onclose fires after onerror — reconnect handled there
        };
    }

    disconnectWebSocket() {
        this._wsShouldReconnect = false;
        this._wsGeneration += 1;
        this._wsReconnectDelay = 1000;
        useRealtimeStore.getState().setWsConnected(false);
        if (this._wsReconnectTimer) {
            clearTimeout(this._wsReconnectTimer);
            this._wsReconnectTimer = null;
        }
        if (this._ws) {
            const socket = this._ws;
            this._ws = null;
            try {
                socket.close();
            } catch (_) {
                // ignore stale socket close failures
            }
        }
    }

    // ── Trial Gem Hunter ────────────────────────────────────────────────────
    async getTrialGems() { return this._fetch('/api/v1/trials/gems'); }
    async getTrialSignals(limit = 50, signalType = null) {
        let url = `/api/v1/trials/signals?limit=${limit}`;
        if (signalType) url += `&signal_type=${signalType}`;
        return this._fetch(url);
    }
    async getTrialCatalysts() { return this._fetch('/api/v1/trials/catalysts'); }
    async getTrialSponsors(limit = 20) { return this._fetch(`/api/v1/trials/sponsors?limit=${limit}`); }
    async getTrialStats() { return this._fetch('/api/v1/trials/stats'); }

    // ── Knowledge Base ──────────────────────────────────────────────────────
    async getKnowledgeSummary() { return this._fetch('/api/v1/knowledge/summary'); }
    async getKnowledge(params = '') { return this._fetch(`/api/v1/knowledge?${params}`); }
    async getKnowledgeItem(id) { return this._fetch(`/api/v1/knowledge/${id}`); }

    // ── Lever Map ───────────────────────────────────────────────────────────
    async getLevers() { return this._fetch('/api/v1/intelligence/levers'); }
    async getMarketEdges(limit = 10) { return this._fetch(`/api/v1/intelligence/edges?limit=${limit}`); }
    async getLeverChain(event) { return this._fetch(`/api/v1/intelligence/levers/chain/${encodeURIComponent(event)}`); }
    async getLeverReport() { return this._fetch('/api/v1/intelligence/levers/report'); }

    // ── Market Diary ────────────────────────────────────────────────────────
    async getDiaryList(limit = 365) { return this._fetch(`/api/v1/intelligence/diary/list?limit=${limit}`); }
    async getDiaryEntry(date) { return this._fetch(`/api/v1/intelligence/diary?date=${date}`); }
    async searchDiary(q) { return this._fetch(`/api/v1/intelligence/diary/search?q=${encodeURIComponent(q)}`); }
    async generateDiary() { return this._fetch('/api/v1/intelligence/diary/generate', { method: 'POST' }); }

    // ── Milestones ──────────────────────────────────────────────────────────
    async getMilestoneScorecard() { return this._fetch('/api/v1/intelligence/milestones/scorecard'); }
    async getTickerMilestones(ticker) { return this._fetch(`/api/v1/intelligence/milestones/${encodeURIComponent(ticker)}`); }
    async getCatalystTimeline(ticker, monthsForward = 12, monthsBack = 6) {
        return this._fetch(`/api/v1/valuation/catalyst-timeline/${encodeURIComponent(ticker)}?months_forward=${monthsForward}&months_back=${monthsBack}`);
    }

    // ── Canvas ─────────────────────────────────────────────────────────────
    async getCanvasBoards() { return this.get('/api/v1/canvas/boards'); }
    async createCanvasBoard(name, description = '') { return this.post('/api/v1/canvas/boards', { name, description }); }
    async getCanvasBoard(boardId) { return this.get(`/api/v1/canvas/boards/${boardId}`); }
    async updateCanvasBoard(boardId, updates) { return this._fetch(`/api/v1/canvas/boards/${boardId}`, { method: 'PUT', body: JSON.stringify(updates) }); }
    async deleteCanvasBoard(boardId) { return this._fetch(`/api/v1/canvas/boards/${boardId}`, { method: 'DELETE' }); }
    async addCanvasNode(boardId, node) { return this.post(`/api/v1/canvas/boards/${boardId}/nodes`, node); }
    async updateCanvasNode(boardId, nodeId, updates) { return this._fetch(`/api/v1/canvas/boards/${boardId}/nodes/${nodeId}`, { method: 'PUT', body: JSON.stringify(updates) }); }
    async deleteCanvasNode(boardId, nodeId) { return this._fetch(`/api/v1/canvas/boards/${boardId}/nodes/${nodeId}`, { method: 'DELETE' }); }
    async addCanvasEdge(boardId, edge) { return this.post(`/api/v1/canvas/boards/${boardId}/edges`, edge); }
    async deleteCanvasEdge(boardId, edgeId) { return this._fetch(`/api/v1/canvas/boards/${boardId}/edges/${edgeId}`, { method: 'DELETE' }); }
    async saveCanvasGraph(boardId, graph) { return this._fetch(`/api/v1/canvas/boards/${boardId}/graph`, { method: 'PUT', body: JSON.stringify(graph) }); }

    // ── Canvas Expansion ──────────────────────────────────────────────────
    async expandCanvasNode(boardId, nodeId, depth = 1) {
        return this.post(`/api/v1/canvas/boards/${encodeURIComponent(boardId)}/expand/${encodeURIComponent(nodeId)}?depth=${depth}`);
    }
    async suggestCanvasConnections(boardId) { return this.post(`/api/v1/canvas/boards/${boardId}/suggest-connections`); }
    async findCanvasPath(boardId, sourceId, targetId) { return this.post(`/api/v1/canvas/boards/${boardId}/path`, { source_node_id: sourceId, target_node_id: targetId }); }

    // ── Canvas LLM ───────────────────────────────────────────────────────
    async explainCanvasConnection(boardId, sourceNodeId, targetNodeId) {
        return this.post('/api/v1/canvas/explain', {
            source_node_id: sourceNodeId,
            target_node_id: targetNodeId,
            board_id: boardId,
        });
    }

    // ── Canvas Prediction ─────────────────────────────────────────────
    async createCanvasPrediction(payload) {
        return this.post('/api/v1/canvas/predict', payload);
    }

    // ── Canvas Data Helpers ──────────────────────────────────────────────
    /** Fetch price history for a ticker, normalized to {date, close} for ChartNode. */
    async getCanvasChartPrices(ticker, period = '3M') {
        const qs = period ? `?period=${encodeURIComponent(period)}` : '';
        const res = await this._fetch(`/api/v1/watchlist/${encodeURIComponent(ticker)}/analysis${qs}`);
        const history = res.price_history || [];
        return history.map(p => ({ date: p.date, close: p.value ?? p.close ?? 0 }));
    }

    // ── Canvas API ──

    async getCanvasGraph(center, depth = 2, layers = 'all', since = null, limit = 500) {
        let url = `/api/v1/canvas/graph?center=${encodeURIComponent(center)}&depth=${depth}&layers=${encodeURIComponent(layers)}&limit=${limit}`;
        if (since) url += `&since=${encodeURIComponent(since)}`;
        return this._fetch(url);
    }

    async getNodeDetail(nodeType, nodeId) {
        return this._fetch(`/api/v1/canvas/node/${encodeURIComponent(nodeType)}/${encodeURIComponent(nodeId)}`);
    }

    async expandNode(nodeType, nodeId, depth = 1, existingIds = []) {
        let url = `/api/v1/canvas/expand/${encodeURIComponent(nodeType)}/${encodeURIComponent(nodeId)}?depth=${depth}`;
        if (existingIds.length) url += `&existing_ids=${encodeURIComponent(existingIds.join(','))}`;
        return this._fetch(url);
    }

    async getCanvasDots(center) {
        return this._fetch(`/api/v1/canvas/dots?center=${encodeURIComponent(center)}`);
    }

    async listBoards() { return this._fetch('/api/v1/canvas/boards'); }
    async getBoard(id) { return this._fetch(`/api/v1/canvas/boards/${encodeURIComponent(id)}`); }
    async saveBoard(id, data) {
        return this._fetch(`/api/v1/canvas/boards/${encodeURIComponent(id)}`, {
            method: 'PUT', body: JSON.stringify(data),
        });
    }
    async createBoard(name) {
        return this._fetch('/api/v1/canvas/boards', {
            method: 'POST', body: JSON.stringify({ name }),
        });
    }
    async deleteBoard(id) {
        return this._fetch(`/api/v1/canvas/boards/${encodeURIComponent(id)}`, { method: 'DELETE' });
    }
    async forkBoard(id) {
        return this._fetch(`/api/v1/canvas/boards/${encodeURIComponent(id)}/fork`, { method: 'POST' });
    }

    // ── User-contributed intel (cooperative "tentacles") ──────────────

    /** Submit new intel about an actor. Requires auth. */
    async submitIntel(actorId, { intel_type, note, source_url, confidence }) {
        return this._fetch(`/api/v1/actors/${encodeURIComponent(actorId)}/intel`, {
            method: 'POST',
            body: JSON.stringify({ intel_type, note, source_url, confidence }),
        });
    }

    /** List intel for an actor, sorted by score (upvotes - downvotes) DESC. */
    async getActorIntel(actorId, limit = 50) {
        return this._fetch(
            `/api/v1/actors/${encodeURIComponent(actorId)}/intel?limit=${limit}`
        );
    }

    /** Vote on a piece of intel. +1 upvote, -1 downvote. */
    async voteIntel(intelId, vote) {
        return this._fetch(`/api/v1/intel/${intelId}/vote`, {
            method: 'POST',
            body: JSON.stringify({ vote }),
        });
    }

    /** Flag intel as inappropriate / spam. */
    async flagIntel(intelId) {
        return this._fetch(`/api/v1/intel/${intelId}/flag`, { method: 'POST' });
    }

    /** Admin: verify or reject intel. */
    async verifyIntel(intelId, action) {
        return this._fetch(`/api/v1/intel/${intelId}/verify`, {
            method: 'POST',
            body: JSON.stringify({ action }),
        });
    }

    /** Admin: list pending intel for moderation. */
    async listPendingIntel(limit = 100) {
        return this._fetch(`/api/v1/intel/pending?limit=${limit}`);
    }

    /** Fetch intelligence events for a ticker, normalized for TimelineNode. */
    async getCanvasTimelineEvents(ticker, days = 90) {
        const res = await this.getEventTimeline(ticker, days);
        const events = res.events || res || [];
        return events.map(e => ({
            date: e.event_date || e.date,
            type: e.event_type || e.type || 'default',
            description: e.description || e.title || '',
        }));
    }
}

export const api = new GRIDApi();
export { GRIDApiError };
