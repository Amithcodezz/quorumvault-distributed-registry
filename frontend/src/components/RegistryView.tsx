import React, { useMemo, useState } from 'react';
import {
  AlertCircle,
  CheckCircle2,
  Database,
  Edit3,
  Eye,
  Filter,
  Plus,
  Search,
  Trash2,
  X,
} from 'lucide-react';
import type { ClusterOverview, NodeId, RegistryEntry } from '../types';
import { api, ApiError } from '../api';
import { formatUtcTime } from './StatusBadges';

interface RegistryViewProps {
  overview: ClusterOverview;
  entries: RegistryEntry[];
  onOperationComplete: (msg: string, isError?: boolean) => void;
}

const NODE_SHORT: Record<string, string> = {
  'node-a': 'A',
  'node-b': 'B',
  'node-c': 'C',
};

export const RegistryView: React.FC<RegistryViewProps> = ({
  overview,
  entries,
  onOperationComplete,
}) => {
  const [search, setSearch] = useState('');
  const [statusFilter, setStatusFilter] = useState<string>('all');

  // Create/Edit Modal state
  const [modalMode, setModalMode] = useState<'create' | 'edit' | null>(null);
  const [formKey, setFormKey] = useState('');
  const [formValue, setFormValue] = useState('');
  const [editingEntry, setEditingEntry] = useState<RegistryEntry | null>(null);
  const [targetNode, setTargetNode] = useState<NodeId | ''>('');
  const [expectedTerm, setExpectedTerm] = useState<string>('');
  const [idempotencyKey, setIdempotencyKey] = useState<string>('');
  const [submitting, setSubmitting] = useState(false);
  const [modalError, setModalError] = useState<string | null>(null);
  const [linearReadResult, setLinearReadResult] = useState<string | null>(null);

  // Inspect Drawer state (derived live from entries so WebSocket updates stay current)
  const [inspectKey, setInspectKey] = useState<string | null>(null);
  const inspectEntry = useMemo(
    () => (inspectKey ? entries.find((e) => e.key === inspectKey) ?? null : null),
    [entries, inspectKey]
  );

  // Delete Confirmation Modal state
  const [deleteTarget, setDeleteTarget] = useState<RegistryEntry | null>(null);
  const [deleteError, setDeleteError] = useState<string | null>(null);

  const filteredEntries = useMemo(() => {
    const q = search.trim().toLowerCase();
    return entries.filter((entry) => {
      const matchesSearch =
        !q || entry.key.toLowerCase().includes(q) || entry.value.toLowerCase().includes(q);
      const matchesFilter =
        statusFilter === 'all' || entry.replication_status === statusFilter;
      return matchesSearch && matchesFilter;
    });
  }, [entries, search, statusFilter]);

  const openCreateModal = () => {
    setModalMode('create');
    setEditingEntry(null);
    setFormKey('');
    setFormValue('');
    setTargetNode('');
    setExpectedTerm('');
    setIdempotencyKey('');
    setModalError(null);
  };

  const openEditModal = (entry: RegistryEntry) => {
    setModalMode('edit');
    setEditingEntry(entry);
    setFormKey(entry.key);
    setFormValue(entry.value);
    setTargetNode('');
    setExpectedTerm('');
    setIdempotencyKey('');
    setModalError(null);
  };

  const handleSubmitForm = async (e: React.FormEvent) => {
    e.preventDefault();
    setSubmitting(true);
    setModalError(null);

    const parsedTerm = expectedTerm.trim() !== '' ? Number(expectedTerm) : undefined;
    const chosenNode = targetNode !== '' ? targetNode : undefined;
    const idem = idempotencyKey.trim() !== '' ? idempotencyKey.trim() : undefined;

    try {
      if (modalMode === 'create') {
        const res = await api.createKey({
          key: formKey.trim(),
          value: formValue,
          target_node_id: chosenNode,
          expected_term: parsedTerm,
          idempotency_key: idem,
        });
        onOperationComplete(res.message);
        setModalMode(null);
      } else if (modalMode === 'edit' && editingEntry) {
        const res = await api.updateKey(editingEntry.key, {
          value: formValue,
          expected_version: editingEntry.version,
          target_node_id: chosenNode,
          expected_term: parsedTerm,
          idempotency_key: idem,
        });
        onOperationComplete(res.message);
        setModalMode(null);
      }
    } catch (err) {
      const msg = err instanceof ApiError ? err.message : 'Write operation failed';
      setModalError(msg);
      onOperationComplete(msg, true);
    } finally {
      setSubmitting(false);
    }
  };

  const handleConfirmDelete = async () => {
    if (!deleteTarget) return;
    setSubmitting(true);
    setDeleteError(null);
    try {
      const res = await api.deleteKey(deleteTarget.key);
      onOperationComplete(res.message);
      if (inspectKey === deleteTarget.key) {
        setInspectKey(null);
      }
      setDeleteTarget(null);
    } catch (err) {
      const msg = err instanceof ApiError ? err.message : 'Delete operation failed';
      setDeleteError(msg);
      onOperationComplete(msg, true);
    } finally {
      setSubmitting(false);
    }
  };

  const renderReplicationBadge = (entry: RegistryEntry) => {
    if (entry.replication_status === 'fully_replicated') {
      return (
        <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-md text-[11px] font-medium bg-emerald-500/10 text-emerald-400 border border-emerald-500/30">
          <CheckCircle2 className="w-3 h-3" />
          3/3 Synced
        </span>
      );
    }
    if (entry.replication_status === 'quorum_committed') {
      return (
        <span
          title="Committed by majority quorum; at least one node is offline or partitioned"
          className="inline-flex items-center gap-1 px-2 py-0.5 rounded-md text-[11px] font-medium bg-amber-500/10 text-amber-300 border border-amber-500/30"
        >
          {entry.replicated_nodes.length}/3 Quorum
        </span>
      );
    }
    return (
      <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-md text-[11px] font-medium bg-rose-500/10 text-rose-300 border border-rose-500/30">
        Lagging ({entry.replicated_nodes.length}/3)
      </span>
    );
  };

  return (
    <div className="space-y-4">
      <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-5 shadow-xl shadow-black/30">
        {/* Header & Controls */}
        <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-4 mb-5">
          <div>
            <h2 className="text-base font-semibold text-slate-100 flex items-center gap-2">
              <Database className="w-4 h-4 text-indigo-400" />
              Replicated Configuration Registry
            </h2>
            <p className="text-xs text-slate-400 mt-0.5">
              Authoritative committed key-value store · Commit Index #{overview.committed_index} ·{' '}
              {entries.length} active keys
            </p>
          </div>
          <button
            onClick={openCreateModal}
            className="inline-flex items-center justify-center gap-1.5 px-3.5 py-2 rounded-lg bg-indigo-600 hover:bg-indigo-500 text-white text-xs font-semibold shadow-lg shadow-indigo-950/50 transition cursor-pointer"
          >
            <Plus className="w-4 h-4" />
            New Registry Key
          </button>
        </div>

        {/* Search & Filter bar */}
        <div className="flex flex-col sm:flex-row gap-3 mb-4">
          <div className="relative flex-1">
            <Search className="w-4 h-4 text-slate-500 absolute left-3 top-1/2 -translate-y-1/2" />
            <input
              type="text"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="Search keys or values (e.g., service.auth, rate_limit)..."
              className="w-full pl-9 pr-3 py-2 rounded-lg bg-[#080d19] border border-slate-800 text-xs text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-indigo-500"
            />
          </div>
          <div className="relative flex items-center">
            <Filter className="w-3.5 h-3.5 text-slate-500 absolute left-3 pointer-events-none" />
            <select
              value={statusFilter}
              onChange={(e) => setStatusFilter(e.target.value)}
              aria-label="Filter by replication status"
              className="pl-8 pr-8 py-2 rounded-lg bg-[#080d19] border border-slate-800 text-xs text-slate-200 focus:outline-none focus:border-indigo-500"
            >
              <option value="all">All Replication States</option>
              <option value="fully_replicated">Fully Replicated (3/3)</option>
              <option value="quorum_committed">Quorum Committed (2/3)</option>
              <option value="lagging">Lagging</option>
            </select>
          </div>
        </div>

        {/* Data Table */}
        <div className="overflow-x-auto border border-slate-800/80 rounded-xl">
          <table className="w-full text-left border-collapse">
            <thead>
              <tr className="bg-[#080d19] border-b border-slate-800 text-[11px] uppercase tracking-wider text-slate-400">
                <th className="py-3 px-4 font-semibold">Key</th>
                <th className="py-3 px-4 font-semibold">Value</th>
                <th className="py-3 px-4 font-semibold">Version</th>
                <th className="py-3 px-4 font-semibold">Commit</th>
                <th className="py-3 px-4 font-semibold">Replication</th>
                <th className="py-3 px-4 font-semibold">Updated</th>
                <th className="py-3 px-4 font-semibold text-right">Actions</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70 text-xs">
              {filteredEntries.length === 0 ? (
                <tr>
                  <td colSpan={7} className="py-10 text-center text-slate-500">
                    {entries.length === 0
                      ? 'Registry is empty. Create a key to replicate it across the cluster.'
                      : 'No registry keys match your current search or filter.'}
                  </td>
                </tr>
              ) : (
                filteredEntries.map((entry) => (
                  <tr
                    key={entry.key}
                    className="hover:bg-slate-800/30 transition-colors group"
                  >
                    <td className="py-3 px-4 font-mono font-medium text-indigo-300 whitespace-nowrap">
                      <div className="flex items-center gap-2">
                        <span>{entry.key}</span>
                        {entry.is_demo && (
                          <span className="px-1.5 py-0.5 rounded text-[9px] font-sans uppercase tracking-wider bg-slate-800 text-slate-400 border border-slate-700">
                            Demo
                          </span>
                        )}
                      </div>
                    </td>
                    <td className="py-3 px-4 font-mono text-slate-200 max-w-[260px] truncate">
                      {entry.value}
                    </td>
                    <td className="py-3 px-4 font-mono text-slate-300">v{entry.version}</td>
                    <td className="py-3 px-4 font-mono text-slate-300">
                      #{entry.commit_index}{' '}
                      <span className="text-slate-500 text-[10px]">T{entry.term}</span>
                    </td>
                    <td className="py-3 px-4">
                      <div className="flex items-center gap-2">
                        {renderReplicationBadge(entry)}
                        <div className="hidden md:flex items-center gap-1">
                          {(['node-a', 'node-b', 'node-c'] as NodeId[]).map((nid) => {
                            const has = entry.replicated_nodes.includes(nid);
                            return (
                              <span
                                key={nid}
                                title={`${nid}: ${has ? 'Synced' : 'Missing'}`}
                                className={`w-4 h-4 rounded text-[9px] font-mono font-bold flex items-center justify-center border ${
                                  has
                                    ? 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40'
                                    : 'bg-slate-800 text-slate-500 border-slate-700'
                                }`}
                              >
                                {NODE_SHORT[nid]}
                              </span>
                            );
                          })}
                        </div>
                      </div>
                    </td>
                    <td className="py-3 px-4 font-mono text-slate-400 whitespace-nowrap">
                      {formatUtcTime(entry.updated_at)}
                    </td>
                    <td className="py-3 px-4 text-right whitespace-nowrap">
                      <div className="inline-flex items-center gap-1">
                        <button
                          onClick={() => setInspectKey(entry.key)}
                          title="Inspect replication details"
                          className="p-1.5 rounded-lg text-slate-400 hover:text-slate-100 hover:bg-slate-800 cursor-pointer"
                        >
                          <Eye className="w-3.5 h-3.5" />
                        </button>
                        <button
                          onClick={() => openEditModal(entry)}
                          title="Update value"
                          className="p-1.5 rounded-lg text-slate-400 hover:text-indigo-300 hover:bg-indigo-500/10 cursor-pointer"
                        >
                          <Edit3 className="w-3.5 h-3.5" />
                        </button>
                        <button
                          onClick={() => {
                            setDeleteTarget(entry);
                            setDeleteError(null);
                          }}
                          title="Delete key"
                          className="p-1.5 rounded-lg text-slate-400 hover:text-rose-400 hover:bg-rose-500/10 cursor-pointer"
                        >
                          <Trash2 className="w-3.5 h-3.5" />
                        </button>
                      </div>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </div>

      {/* Entry Detail Panel */}
      {inspectEntry && (
        <div className="bg-[#0d1322] border border-indigo-500/30 rounded-xl p-5 shadow-xl">
          <div className="flex items-start justify-between gap-3 mb-4">
            <div>
              <div className="text-[11px] uppercase tracking-wider text-indigo-400 font-semibold">
                Registry Entry Inspection
              </div>
              <h3 className="text-base font-mono font-semibold text-slate-100 mt-0.5">
                {inspectEntry.key}
              </h3>
            </div>
            <button
              onClick={() => setInspectKey(null)}
              className="p-1.5 rounded-lg text-slate-400 hover:text-slate-200 hover:bg-slate-800 cursor-pointer"
            >
              <X className="w-4 h-4" />
            </button>
          </div>
          <div className="grid grid-cols-1 md:grid-cols-2 gap-4 text-xs">
            <div className="p-3.5 rounded-lg bg-[#080d19] border border-slate-800 space-y-2">
              <div>
                <span className="text-slate-500">Committed Value:</span>
                <pre className="mt-1 p-2 rounded bg-slate-900/80 text-slate-100 font-mono whitespace-pre-wrap break-all">
                  {inspectEntry.value}
                </pre>
              </div>
              <div className="flex justify-between">
                <span className="text-slate-500">Version / Commit Index</span>
                <span className="font-mono text-slate-200">
                  v{inspectEntry.version} · #{inspectEntry.commit_index} (Term {inspectEntry.term})
                </span>
              </div>
              <div className="flex justify-between">
                <span className="text-slate-500">Committed By</span>
                <span className="font-mono text-slate-200">{inspectEntry.updated_by_node}</span>
              </div>
              <div className="pt-2 border-t border-slate-800 flex items-center gap-2">
                <button
                  type="button"
                  onClick={async () => {
                    try {
                      const r = await api.getRegistryKey(inspectEntry.key, 'linearizable');
                      setLinearReadResult(`Linearizable leader read OK: v${r.version} @ #${r.commit_index}`);
                    } catch (err) {
                      setLinearReadResult(
                        `Read failed: ${err instanceof ApiError ? err.message : 'unavailable'}`
                      );
                    }
                  }}
                  className="px-2.5 py-1 rounded bg-indigo-500/15 hover:bg-indigo-500/25 text-indigo-300 border border-indigo-500/30 text-[11px] font-medium cursor-pointer"
                >
                  Verify Linearizable Read
                </button>
                {linearReadResult && (
                  <span className="text-[11px] font-mono text-slate-300">{linearReadResult}</span>
                )}
              </div>
            </div>
            <div className="p-3.5 rounded-lg bg-[#080d19] border border-slate-800">
              <div className="text-slate-400 font-medium mb-2.5">Per-Node Replication State</div>
              <div className="space-y-2">
                {overview.nodes.map((n) => {
                  const localItem = n.local_registry[inspectEntry.key];
                  const upToDate =
                    localItem && localItem.version === inspectEntry.version;
                  return (
                    <div
                      key={n.node_id}
                      className="flex items-center justify-between p-2 rounded-lg bg-slate-900/60 border border-slate-800/80"
                    >
                      <span className="font-medium text-slate-200">{n.label}</span>
                      {upToDate ? (
                        <span className="text-emerald-400 font-mono">
                          Synced (v{localItem.version})
                        </span>
                      ) : localItem ? (
                        <span className="text-amber-400 font-mono">
                          Stale (v{localItem.version})
                        </span>
                      ) : (
                        <span className="text-rose-400 font-mono">Not Replicated</span>
                      )}
                    </div>
                  );
                })}
              </div>
            </div>
          </div>
        </div>
      )}

      {/* Create / Edit Modal */}
      {modalMode && (
        <div className="fixed inset-0 z-50 bg-black/70 backdrop-blur-xs flex items-center justify-center p-4">
          <div className="w-full max-w-lg bg-[#0f172a] border border-slate-700/80 rounded-2xl p-6 shadow-2xl">
            <div className="flex items-center justify-between mb-4">
              <h3 className="text-base font-semibold text-slate-100">
                {modalMode === 'create' ? 'Create Registry Key' : `Update '${editingEntry?.key}'`}
              </h3>
              <button
                onClick={() => setModalMode(null)}
                className="p-1.5 rounded-lg text-slate-400 hover:text-slate-200 hover:bg-slate-800 cursor-pointer"
              >
                <X className="w-4 h-4" />
              </button>
            </div>

            {modalError && (
              <div className="mb-4 p-3 rounded-lg bg-rose-500/15 border border-rose-500/40 text-xs text-rose-300 flex items-start gap-2">
                <AlertCircle className="w-4 h-4 shrink-0 mt-0.5 text-rose-400" />
                <span>{modalError}</span>
              </div>
            )}

            <form onSubmit={handleSubmitForm} className="space-y-4">
              <div>
                <label className="block text-xs font-medium text-slate-300 mb-1.5">
                  Configuration Key
                </label>
                <input
                  type="text"
                  required
                  disabled={modalMode === 'edit'}
                  value={formKey}
                  onChange={(e) => setFormKey(e.target.value)}
                  placeholder="e.g. service.billing.timeout_ms"
                  className="w-full px-3 py-2 rounded-lg bg-[#080d19] border border-slate-700 text-xs font-mono text-slate-100 disabled:opacity-60 focus:outline-none focus:border-indigo-500"
                />
              </div>

              <div>
                <label className="block text-xs font-medium text-slate-300 mb-1.5">Value</label>
                <textarea
                  rows={3}
                  required
                  value={formValue}
                  onChange={(e) => setFormValue(e.target.value)}
                  placeholder="Enter configuration value..."
                  className="w-full px-3 py-2 rounded-lg bg-[#080d19] border border-slate-700 text-xs font-mono text-slate-100 focus:outline-none focus:border-indigo-500"
                />
              </div>

              {/* Optional Consensus Target Testing Controls */}
              <div className="p-3 rounded-xl bg-[#080d19] border border-slate-800 space-y-3">
                <div className="text-[11px] font-medium text-slate-400">
                  Optional Consensus Routing (for testing stale leader / follower rejection)
                </div>
                <div className="grid grid-cols-2 gap-3">
                  <div>
                    <label className="block text-[11px] text-slate-500 mb-1">Target Node</label>
                    <select
                      value={targetNode}
                      onChange={(e) => setTargetNode(e.target.value as NodeId | '')}
                      className="w-full px-2.5 py-1.5 rounded-lg bg-[#0f172a] border border-slate-700 text-xs text-slate-200"
                    >
                      <option value="">Auto (Active Leader)</option>
                      <option value="node-a">Node A</option>
                      <option value="node-b">Node B</option>
                      <option value="node-c">Node C</option>
                    </select>
                  </div>
                  <div>
                    <label className="block text-[11px] text-slate-500 mb-1">
                      Expected Term (optional)
                    </label>
                    <input
                      type="number"
                      min={0}
                      value={expectedTerm}
                      onChange={(e) => setExpectedTerm(e.target.value)}
                      placeholder={`Current: ${overview.current_term}`}
                      className="w-full px-2.5 py-1.5 rounded-lg bg-[#0f172a] border border-slate-700 text-xs font-mono text-slate-200"
                    />
                  </div>
                </div>
                <div>
                  <label className="block text-[11px] text-slate-500 mb-1">
                    Idempotency Key (optional, prevents duplicate writes on retry)
                  </label>
                  <input
                    type="text"
                    value={idempotencyKey}
                    onChange={(e) => setIdempotencyKey(e.target.value)}
                    placeholder="e.g. req-uuid-1234"
                    className="w-full px-2.5 py-1.5 rounded-lg bg-[#0f172a] border border-slate-700 text-xs font-mono text-slate-200"
                  />
                </div>
              </div>

              <div className="flex items-center justify-end gap-2 pt-2">
                <button
                  type="button"
                  onClick={() => setModalMode(null)}
                  className="px-4 py-2 rounded-lg border border-slate-700 text-xs font-medium text-slate-300 hover:bg-slate-800 cursor-pointer"
                >
                  Cancel
                </button>
                <button
                  type="submit"
                  disabled={submitting}
                  className="px-4 py-2 rounded-lg bg-indigo-600 hover:bg-indigo-500 text-xs font-semibold text-white disabled:opacity-50 cursor-pointer"
                >
                  {submitting
                    ? 'Replicating...'
                    : modalMode === 'create'
                    ? 'Commit Write'
                    : 'Commit Update'}
                </button>
              </div>
            </form>
          </div>
        </div>
      )}

      {/* Delete Confirmation Modal */}
      {deleteTarget && (
        <div className="fixed inset-0 z-50 bg-black/70 backdrop-blur-xs flex items-center justify-center p-4">
          <div className="w-full max-w-md bg-[#0f172a] border border-rose-500/40 rounded-2xl p-6 shadow-2xl">
            <h3 className="text-base font-semibold text-slate-100">Confirm Key Deletion</h3>
            <p className="text-xs text-slate-400 mt-2">
              This will replicate a <span className="font-mono text-rose-300">DELETE</span> entry
              across a quorum of nodes and remove{' '}
              <span className="font-mono text-slate-100">{deleteTarget.key}</span> from the
              authoritative registry.
            </p>
            {deleteError && (
              <div className="mt-3 p-2.5 rounded-lg bg-rose-500/15 border border-rose-500/40 text-xs text-rose-300">
                {deleteError}
              </div>
            )}
            <div className="flex justify-end gap-2 mt-5">
              <button
                onClick={() => setDeleteTarget(null)}
                className="px-4 py-2 rounded-lg border border-slate-700 text-xs font-medium text-slate-300 hover:bg-slate-800 cursor-pointer"
              >
                Cancel
              </button>
              <button
                onClick={handleConfirmDelete}
                disabled={submitting}
                className="px-4 py-2 rounded-lg bg-rose-600 hover:bg-rose-500 text-xs font-semibold text-white disabled:opacity-50 cursor-pointer"
              >
                {submitting ? 'Deleting...' : 'Delete Key'}
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
};
