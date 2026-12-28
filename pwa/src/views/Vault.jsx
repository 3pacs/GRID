import React, { useState } from 'react';
import { api } from '../api.js';
import {
    Search, CheckCircle, XCircle, Archive,
    RefreshCw, FileText, Activity
} from 'lucide-react';
import { useAsyncData } from '../hooks/useAsyncData.js';
import { useLatestRequest } from '../hooks/useLatestRequest.js';
import LoadingSkeleton from '../components/LoadingSkeleton.jsx';
import ErrorState from '../components/ErrorState.jsx';
import { apiErrorMessage, isApiError, optionalApi, requireApi } from '../utils/apiResult.js';

const DOMAINS = ['pipeline', 'tools', 'alpha', 'intel', 'grid'];
const STATUSES = ['inbox', 'evaluating', 'approved', 'rejected', 'active'];

const PRIORITY_COLORS = {
    urgent: '#ef4444',
    high: '#f59e0b',
    medium: '#6b7280',
    low: '#374151',
};

const STATUS_ICONS = {
    inbox: FileText,
    evaluating: Activity,
    approved: CheckCircle,
    rejected: XCircle,
    active: CheckCircle,
};

export default function Vault() {
    const [domain, setDomain] = useState('');
    const [status, setStatus] = useState('');
    const [searchQuery, setSearchQuery] = useState('');
    const [searchResults, setSearchResults] = useState(null);
    const [searchError, setSearchError] = useState(null);
    const [selectedNote, setSelectedNote] = useState(null);
    const [actions, setActions] = useState([]);
    const [actionsError, setActionsError] = useState(null);
    const [syncing, setSyncing] = useState(false);
    const [syncError, setSyncError] = useState(null);
    // Which list the failed Approve/Reject/Archive was pressed in, so the message shows there.
    const [statusError, setStatusError] = useState(null);

    const { data: notesData, loading, error, refetch: loadNotes } = useAsyncData(async () => {
        const params = {};
        if (domain) params.domain = domain;
        if (status) params.status = status;
        const data = await requireApi(api.vaultNotes(params), { label: 'Vault notes' });
        return { notes: data.notes || [], total: data.total || 0 };
    }, { fallback: { notes: [], total: 0 }, deps: [domain, status] });
    const notes = notesData.notes;
    const total = notesData.total;

    const { data: dashboard, error: dashboardError, refetch: loadDashboard } = useAsyncData(
        () => requireApi(api.vaultDashboard(), { label: 'Vault review queue' }),
        { fallback: null, deps: [domain, status] }
    );

    const startSearch = useLatestRequest();
    const handleSearch = async () => {
        const isLatest = startSearch();
        setSearchError(null);
        if (!searchQuery.trim()) { setSearchResults(null); return; }
        try {
            const data = await requireApi(api.vaultSearch(searchQuery, domain), { label: 'Vault search' });
            if (isLatest()) setSearchResults(data.results || []);
        } catch (err) {
            if (!isLatest()) return;
            setSearchResults(null);
            setSearchError(err);
        }
    };

    const clearSearch = () => { startSearch(); setSearchResults(null); setSearchError(null); };

    const handleStatusChange = async (note, newStatus, from) => {
        setStatusError(null);
        try {
            const result = await api.vaultChangeStatus(note.id, newStatus);
            if (isApiError(result)) throw new Error(apiErrorMessage(result));
        } catch (err) {
            setStatusError({ from, error: err, title: `Could not mark "${note.title}" as ${newStatus}` });
            return;
        }
        loadNotes();
        loadDashboard();
    };

    const handleSync = async () => {
        setSyncing(true);
        setSyncError(null);
        try {
            const result = await api.vaultSync();
            if (isApiError(result)) throw new Error(apiErrorMessage(result));
            await loadNotes();
            await loadDashboard();
        } catch (err) {
            setSyncError(err);
        } finally {
            setSyncing(false);
        }
    };

    const startActionsRequest = useLatestRequest();
    const selectNote = async (note) => {
        const isLatest = startActionsRequest();
        setSelectedNote(note);
        setStatusError(prev => (prev?.from === 'detail' ? null : prev));
        const { value, error: loadError } = await optionalApi(api.vaultActions(note.id), { label: 'Activity log' });
        if (!isLatest()) return;
        setActions(value?.actions || []);
        setActionsError(loadError);
    };

    const displayNotes = searchResults || notes;

    return (
        <div style={{ padding: 24, maxWidth: 1400, margin: '0 auto' }}>
            {/* Header */}
            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 24 }}>
                <h1 style={{ fontSize: 24, fontWeight: 700, margin: 0 }}>Intelligence Vault</h1>
                <button
                    onClick={handleSync}
                    disabled={syncing}
                    style={{
                        display: 'flex', alignItems: 'center', gap: 8, padding: '8px 16px',
                        background: '#1a1a2e', border: '1px solid #333', borderRadius: 8,
                        color: '#e0e0e0', cursor: syncing ? 'wait' : 'pointer', fontSize: 13,
                    }}
                >
                    <RefreshCw size={16} style={syncing ? { animation: 'spin 1s linear infinite' } : {}} />
                    {syncing ? 'Syncing...' : 'Sync Now'}
                </button>
            </div>

            {syncError && <ErrorState error={syncError} title="Vault sync failed" />}

            {/* Review items */}
            {dashboardError && (
                <ErrorState error={dashboardError} onRetry={loadDashboard} title="Review queue unavailable" />
            )}
            {dashboard?.review_items?.length > 0 && (
                <div style={{
                    background: '#1a1a2e', border: '1px solid #333', borderRadius: 12,
                    padding: 16, marginBottom: 24,
                }}>
                    <h3 style={{ fontSize: 13, color: '#888', marginBottom: 12, marginTop: 0, textTransform: 'uppercase', letterSpacing: 1 }}>Needs Your Review</h3>
                    {statusError?.from === 'review' && (
                        <ErrorState error={statusError.error} title={statusError.title} />
                    )}
                    {dashboard.review_items.map((item, i) => (
                        <div key={i} style={{
                            display: 'flex', justifyContent: 'space-between', alignItems: 'center',
                            padding: '8px 0', borderBottom: i < dashboard.review_items.length - 1 ? '1px solid #222' : 'none',
                        }}>
                            <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
                                <span style={{
                                    fontSize: 10, fontWeight: 700, padding: '2px 6px', borderRadius: 4,
                                    background: (PRIORITY_COLORS[item.priority] || '#6b7280') + '22',
                                    color: PRIORITY_COLORS[item.priority] || '#6b7280',
                                    textTransform: 'uppercase',
                                }}>
                                    {item.priority}
                                </span>
                                <span style={{ color: '#666', fontSize: 12 }}>{item.domain}</span>
                                <span style={{ color: '#e0e0e0' }}>{item.title}</span>
                            </div>
                            <div style={{ display: 'flex', gap: 6 }}>
                                <button onClick={() => handleStatusChange(item, 'approved', 'review')}
                                    style={{ background: '#16a34a22', border: '1px solid #16a34a', borderRadius: 6, padding: '4px 12px', color: '#16a34a', cursor: 'pointer', fontSize: 12 }}>
                                    Approve
                                </button>
                                <button onClick={() => handleStatusChange(item, 'rejected', 'review')}
                                    style={{ background: '#ef444422', border: '1px solid #ef4444', borderRadius: 6, padding: '4px 12px', color: '#ef4444', cursor: 'pointer', fontSize: 12 }}>
                                    Reject
                                </button>
                            </div>
                        </div>
                    ))}
                </div>
            )}

            {/* Search + Filters */}
            <div style={{ display: 'flex', gap: 12, marginBottom: 16, flexWrap: 'wrap' }}>
                <div style={{ display: 'flex', flex: 1, minWidth: 200 }}>
                    <input
                        type="text" placeholder="Search vault..."
                        value={searchQuery}
                        onChange={e => setSearchQuery(e.target.value)}
                        onKeyDown={e => e.key === 'Enter' && handleSearch()}
                        style={{
                            flex: 1, padding: '8px 12px', background: '#111', border: '1px solid #333',
                            borderRadius: '8px 0 0 8px', color: '#e0e0e0', outline: 'none', fontSize: 13,
                        }}
                    />
                    <button onClick={handleSearch} style={{
                        padding: '8px 12px', background: '#1a1a2e', border: '1px solid #333',
                        borderLeft: 'none', borderRadius: '0 8px 8px 0', color: '#e0e0e0', cursor: 'pointer',
                    }}>
                        <Search size={16} />
                    </button>
                </div>
                <select value={domain} onChange={e => { setDomain(e.target.value); clearSearch(); }}
                    style={{ padding: '8px 12px', background: '#111', border: '1px solid #333', borderRadius: 8, color: '#e0e0e0', fontSize: 13 }}>
                    <option value="">All Domains</option>
                    {DOMAINS.map(d => <option key={d} value={d}>{d}</option>)}
                </select>
                <select value={status} onChange={e => { setStatus(e.target.value); clearSearch(); }}
                    style={{ padding: '8px 12px', background: '#111', border: '1px solid #333', borderRadius: 8, color: '#e0e0e0', fontSize: 13 }}>
                    <option value="">All Statuses</option>
                    {STATUSES.map(s => <option key={s} value={s}>{s}</option>)}
                </select>
            </div>

            {/* Notes list + Detail panel */}
            <div style={{ display: 'grid', gridTemplateColumns: selectedNote ? '1fr 1fr' : '1fr', gap: 16 }}>
                <div>
                {searchError ? (
                    <ErrorState error={searchError} onRetry={handleSearch} title="Vault search unavailable" />
                ) : loading && !searchResults && notes.length === 0 ? (
                    <LoadingSkeleton variant="text" count={5} />
                ) : error && !searchResults ? (
                    <ErrorState error={error} onRetry={loadNotes} title="Vault notes unavailable" />
                ) : (
                <>
                    <div style={{ fontSize: 12, color: '#666', marginBottom: 8 }}>
                        {searchResults ? `${searchResults.length} search results` : `${total} notes`}
                    </div>
                    {displayNotes.map(note => {
                        const Icon = STATUS_ICONS[note.status] || FileText;
                        const isSelected = selectedNote?.id === note.id;
                        return (
                            <div key={note.id} onClick={() => selectNote(note)}
                                style={{
                                    padding: 12, background: isSelected ? '#1a1a3e' : '#111',
                                    border: `1px solid ${isSelected ? '#444' : '#222'}`, borderRadius: 8,
                                    marginBottom: 8, cursor: 'pointer', transition: 'background 0.15s',
                                }}>
                                <div style={{ display: 'flex', alignItems: 'center', gap: 8, marginBottom: 4 }}>
                                    <Icon size={14} style={{ color: note.status === 'approved' ? '#16a34a' : note.status === 'rejected' ? '#ef4444' : '#6b7280' }} />
                                    <span style={{ fontWeight: 600, color: '#e0e0e0' }}>{note.title}</span>
                                    <span style={{ fontSize: 11, color: '#555', marginLeft: 'auto' }}>{note.domain}</span>
                                </div>
                                <div style={{ fontSize: 12, color: '#555' }}>
                                    {note.vault_path} &middot; {note.status}
                                </div>
                            </div>
                        );
                    })}
                    {displayNotes.length === 0 && !loading && (
                        <div style={{ color: '#555', fontSize: 13, padding: 24, textAlign: 'center' }}>No notes found</div>
                    )}
                </>
                )}
                </div>

                {selectedNote && (
                    <div style={{ background: '#111', border: '1px solid #222', borderRadius: 12, padding: 20, maxHeight: '80vh', overflow: 'auto' }}>
                        <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 16 }}>
                            <h2 style={{ fontSize: 18, fontWeight: 700, margin: 0, color: '#e0e0e0' }}>{selectedNote.title}</h2>
                            <div style={{ display: 'flex', gap: 6 }}>
                                {selectedNote.status !== 'approved' && (
                                    <button onClick={() => handleStatusChange(selectedNote, 'approved', 'detail')}
                                        style={{ background: '#16a34a22', border: '1px solid #16a34a', borderRadius: 6, padding: '4px 12px', color: '#16a34a', cursor: 'pointer', fontSize: 12 }}>Approve</button>
                                )}
                                {selectedNote.status !== 'rejected' && (
                                    <button onClick={() => handleStatusChange(selectedNote, 'rejected', 'detail')}
                                        style={{ background: '#ef444422', border: '1px solid #ef4444', borderRadius: 6, padding: '4px 12px', color: '#ef4444', cursor: 'pointer', fontSize: 12 }}>Reject</button>
                                )}
                                <button onClick={() => handleStatusChange(selectedNote, 'archived', 'detail')}
                                    style={{ background: '#22222266', border: '1px solid #333', borderRadius: 6, padding: '4px 12px', color: '#888', cursor: 'pointer', fontSize: 12 }}>Archive</button>
                            </div>
                        </div>
                        {statusError?.from === 'detail' && (
                            <ErrorState error={statusError.error} title={statusError.title} />
                        )}

                        <div style={{ fontSize: 12, color: '#555', marginBottom: 16, display: 'flex', gap: 16 }}>
                            <span style={{ background: '#1a1a2e', padding: '2px 8px', borderRadius: 4 }}>{selectedNote.domain}</span>
                            <span style={{ background: '#1a1a2e', padding: '2px 8px', borderRadius: 4 }}>{selectedNote.status}</span>
                            <span style={{ color: '#444' }}>{selectedNote.vault_path}</span>
                        </div>

                        <pre style={{ whiteSpace: 'pre-wrap', fontFamily: 'inherit', fontSize: 14, color: '#ccc', lineHeight: 1.7, margin: 0 }}>
                            {selectedNote.body}
                        </pre>

                        {actionsError && (
                            <div style={{ marginTop: 24 }}>
                                <ErrorState error={actionsError} onRetry={() => selectNote(selectedNote)} title="Activity log unavailable" />
                            </div>
                        )}
                        {actions.length > 0 && (
                            <div style={{ marginTop: 24, borderTop: '1px solid #222', paddingTop: 16 }}>
                                <h3 style={{ fontSize: 13, color: '#666', marginBottom: 8, marginTop: 0, textTransform: 'uppercase', letterSpacing: 1 }}>Activity Log</h3>
                                {actions.map((a, i) => (
                                    <div key={i} style={{ fontSize: 12, color: '#555', padding: '4px 0', display: 'flex', gap: 8 }}>
                                        <span style={{ color: '#888', minWidth: 50 }}>{a.actor}</span>
                                        <span style={{ color: '#aaa' }}>{a.action}</span>
                                        {a.detail?.reason && <span style={{ color: '#666' }}>— {a.detail.reason}</span>}
                                        <span style={{ marginLeft: 'auto', color: '#333', fontSize: 11 }}>{new Date(a.created_at).toLocaleString()}</span>
                                    </div>
                                ))}
                            </div>
                        )}
                    </div>
                )}
            </div>
        </div>
    );
}
