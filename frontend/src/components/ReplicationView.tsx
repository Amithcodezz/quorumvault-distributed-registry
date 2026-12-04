import React from 'react';
import {
  Bar,
  BarChart,
  CartesianGrid,
  Legend,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import { CheckCircle2, Clock, GitCommitHorizontal, Layers, AlertTriangle } from 'lucide-react';
import type { NodeState, ObservabilityMetrics, ReplicationStatusResponse } from '../types';
import { formatUtcTime } from './StatusBadges';

interface ReplicationViewProps {
  replication: ReplicationStatusResponse;
  nodes?: NodeState[];
  metrics?: ObservabilityMetrics | null;
}

const NODE_NAMES: Record<string, string> = {
  'node-a': 'Node A',
  'node-b': 'Node B',
  'node-c': 'Node C',
};

export const ReplicationView: React.FC<ReplicationViewProps> = ({
  replication,
  nodes = [],
  metrics = null,
}) => {
  const chartData = replication.nodes.map((n) => ({
    name: n.label,
    'Commit Index': n.commit_index,
    'Replication Index': n.replication_index,
    Lag: n.lag,
  }));

  return (
    <div className="space-y-5">
      {/* Top Replication KPIs */}
      <div className="grid grid-cols-2 lg:grid-cols-5 gap-4">
        <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-4">
          <div className="text-xs text-slate-400">Active Leader &amp; Term</div>
          <div className="text-lg font-mono font-bold text-indigo-300 mt-1.5 truncate">
            {replication.current_leader ? NODE_NAMES[replication.current_leader] : 'None'}
          </div>
          <div className="text-[11px] font-mono text-slate-400 mt-1">
            Term #{replication.current_term}
          </div>
        </div>
        <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-4">
          <div className="text-xs text-slate-400">Authoritative Commit Index</div>
          <div className="text-2xl font-mono font-bold text-slate-100 mt-1">
            #{replication.committed_index}
          </div>
          <div className="text-[11px] text-emerald-400 mt-1">Applied to KV registry</div>
        </div>
        <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-4">
          <div className="text-xs text-slate-400">Latest Log Slot</div>
          <div className="text-2xl font-mono font-bold text-slate-100 mt-1">
            #{replication.latest_log_index}
          </div>
          <div className="text-[11px] text-slate-400 mt-1">Includes uncommitted/rolled-back</div>
        </div>
        <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-4">
          <div className="text-xs text-slate-400">Majority Quorum</div>
          <div className="text-2xl font-mono font-bold text-slate-100 mt-1">
            {replication.quorum_size} / 3
          </div>
          <div
            className={`text-[11px] mt-1 ${
              replication.has_quorum ? 'text-emerald-400' : 'text-rose-400'
            }`}
          >
            {replication.has_quorum ? 'Quorum Active' : 'Quorum Lost'}
          </div>
        </div>
        <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-4">
          <div className="text-xs text-slate-400">Pending Uncommitted</div>
          <div
            className={`text-2xl font-mono font-bold mt-1 ${
              replication.uncommitted_entries.length > 0 ? 'text-amber-400' : 'text-slate-100'
            }`}
          >
            {replication.uncommitted_entries.length}
          </div>
          <div className="text-[11px] text-slate-400 mt-1">Blocked from registry reads</div>
        </div>
      </div>

      {/* Chart + Per-Node Lag Table */}
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-5">
        <div className="lg:col-span-6 bg-[#0d1322] border border-slate-800/90 rounded-xl p-5">
          <h3 className="text-sm font-semibold text-slate-100 flex items-center gap-2 mb-4">
            <Layers className="w-4 h-4 text-indigo-400" />
            Node Index & Lag Comparison
          </h3>
          <div className="h-[240px] w-full">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={chartData} margin={{ top: 10, right: 16, left: -10, bottom: 0 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                <XAxis dataKey="name" stroke="#94a3b8" fontSize={12} />
                <YAxis stroke="#94a3b8" fontSize={12} allowDecimals={false} />
                <Tooltip
                  contentStyle={{
                    backgroundColor: '#0f172a',
                    border: '1px solid #334155',
                    borderRadius: '8px',
                    fontSize: '12px',
                    color: '#e2e8f0',
                  }}
                />
                <Legend wrapperStyle={{ fontSize: '12px' }} />
                <Bar dataKey="Commit Index" fill="#6366f1" radius={[4, 4, 0, 0]} />
                <Bar dataKey="Replication Index" fill="#10b981" radius={[4, 4, 0, 0]} />
                <Bar dataKey="Lag" fill="#f59e0b" radius={[4, 4, 0, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>

        <div className="lg:col-span-6 bg-[#0d1322] border border-slate-800/90 rounded-xl p-5">
          <h3 className="text-sm font-semibold text-slate-100 mb-4">Node Replication Progress</h3>
          <div className="space-y-3">
            {replication.nodes.map((node) => {
              const pct =
                replication.committed_index === 0
                  ? 100
                  : Math.min(100, Math.round((node.commit_index / replication.committed_index) * 100));
              return (
                <div
                  key={node.node_id}
                  className="p-3.5 rounded-xl bg-[#080d19] border border-slate-800/80"
                >
                  <div className="flex items-center justify-between text-xs mb-2">
                    <div className="flex items-center gap-2">
                      <span className="font-semibold text-slate-100">{node.label}</span>
                      <span className="px-1.5 py-0.5 rounded bg-slate-800 text-slate-300 font-mono text-[10px] uppercase">
                        {node.role} · T{node.term}
                      </span>
                      {node.status === 'offline' && (
                        <span className="text-rose-400 font-mono text-[10px]">OFFLINE</span>
                      )}
                    </div>
                    <div className="font-mono text-slate-300">
                      Commit #{node.commit_index} · Lag {node.lag}
                    </div>
                  </div>
                  <div className="w-full h-2 rounded-full bg-slate-800 overflow-hidden">
                    <div
                      className={`h-full transition-all duration-300 ${
                        node.synced
                          ? 'bg-emerald-500'
                          : node.status === 'offline'
                          ? 'bg-slate-600'
                          : 'bg-amber-500'
                      }`}
                      style={{ width: `${pct}%` }}
                    />
                  </div>
                  {node.uncommitted_entries > 0 && (
                    <div className="mt-2 text-[11px] text-amber-400 flex items-center gap-1">
                      <AlertTriangle className="w-3 h-3" />
                      {node.uncommitted_entries} uncommitted entry awaiting quorum/reconciliation
                    </div>
                  )}
                </div>
              );
            })}
          </div>
        </div>
      </div>

      {/* Consensus & Observability Metrics Table */}
      {nodes.length > 0 && (
        <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-5">
          <div className="flex flex-wrap items-center justify-between gap-2 mb-3">
            <h3 className="text-sm font-semibold text-slate-100">
              Raft Consensus &amp; Node Observability Diagnostics
            </h3>
            {metrics && (
              <div className="text-[11px] font-mono text-slate-400">
                Gateway Requests: {metrics.gateway.total_requests} · Errors:{' '}
                {metrics.gateway.failed_requests} · Avg Latency:{' '}
                {metrics.gateway.avg_latency_ms}ms
              </div>
            )}
          </div>
          <div className="overflow-x-auto border border-slate-800/80 rounded-xl">
            <table className="w-full text-left border-collapse text-xs">
              <thead>
                <tr className="bg-[#080d19] border-b border-slate-800 text-[11px] uppercase tracking-wider text-slate-400">
                  <th className="py-2.5 px-4">Node</th>
                  <th className="py-2.5 px-4">Role / Term</th>
                  <th className="py-2.5 px-4">Voted For</th>
                  <th className="py-2.5 px-4">Commit / Applied</th>
                  <th className="py-2.5 px-4">Snapshot</th>
                  <th className="py-2.5 px-4">Elections</th>
                  <th className="py-2.5 px-4">RPC Failed / Total</th>
                  <th className="py-2.5 px-4">Avg RPC Latency</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70 font-mono">
                {nodes.map((n) => (
                  <tr key={n.node_id} className="hover:bg-slate-800/25">
                    <td className="py-2.5 px-4 font-sans font-semibold text-slate-100">{n.label}</td>
                    <td className="py-2.5 px-4 text-slate-300">
                      {n.status === 'offline' ? 'offline' : n.role} · T{n.term}
                    </td>
                    <td className="py-2.5 px-4 text-slate-400">{n.voted_for ?? '—'}</td>
                    <td className="py-2.5 px-4 text-slate-200">
                      #{n.commit_index} / #{n.last_applied}
                    </td>
                    <td className="py-2.5 px-4 text-slate-300">
                      #{n.snapshot_index} (T{n.snapshot_term})
                    </td>
                    <td className="py-2.5 px-4 text-slate-300">{n.election_count}</td>
                    <td className="py-2.5 px-4 text-slate-300">
                      <span className={n.failed_rpcs > 0 ? 'text-rose-400' : 'text-emerald-400'}>
                        {n.failed_rpcs}
                      </span>{' '}
                      / {n.total_rpcs}
                    </td>
                    <td className="py-2.5 px-4 text-slate-300">{n.avg_rpc_latency_ms}ms</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* Replication Log Table */}
      <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-5">
        <h3 className="text-sm font-semibold text-slate-100 flex items-center gap-2 mb-4">
          <GitCommitHorizontal className="w-4 h-4 text-indigo-400" />
          Distributed Write Log (Committed vs Uncommitted)
        </h3>
        <div className="overflow-x-auto border border-slate-800/80 rounded-xl">
          <table className="w-full text-left border-collapse text-xs">
            <thead>
              <tr className="bg-[#080d19] border-b border-slate-800 text-[11px] uppercase tracking-wider text-slate-400">
                <th className="py-2.5 px-4">Index</th>
                <th className="py-2.5 px-4">Term</th>
                <th className="py-2.5 px-4">Op</th>
                <th className="py-2.5 px-4">Key</th>
                <th className="py-2.5 px-4">Value</th>
                <th className="py-2.5 px-4">Status</th>
                <th className="py-2.5 px-4">ACKs</th>
                <th className="py-2.5 px-4">Timestamp</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70">
              {replication.log_entries.length === 0 ? (
                <tr>
                  <td colSpan={8} className="py-8 text-center text-slate-500">
                    No replication log entries yet.
                  </td>
                </tr>
              ) : (
                replication.log_entries.map((entry) => (
                  <tr key={entry.index} className="hover:bg-slate-800/25">
                    <td className="py-2.5 px-4 font-mono text-slate-200">#{entry.index}</td>
                    <td className="py-2.5 px-4 font-mono text-slate-400">T{entry.term}</td>
                    <td className="py-2.5 px-4">
                      <span
                        className={`px-1.5 py-0.5 rounded font-mono text-[10px] font-semibold ${
                          entry.operation === 'CREATE'
                            ? 'bg-emerald-500/15 text-emerald-300'
                            : entry.operation === 'UPDATE'
                            ? 'bg-indigo-500/15 text-indigo-300'
                            : 'bg-rose-500/15 text-rose-300'
                        }`}
                      >
                        {entry.operation}
                      </span>
                    </td>
                    <td className="py-2.5 px-4 font-mono text-indigo-300">{entry.key}</td>
                    <td className="py-2.5 px-4 font-mono text-slate-300 max-w-[200px] truncate">
                      {entry.value ?? '—'}
                    </td>
                    <td className="py-2.5 px-4">
                      {entry.status === 'committed' ? (
                        <span className="inline-flex items-center gap-1 text-emerald-400 font-medium">
                          <CheckCircle2 className="w-3.5 h-3.5" /> Committed
                        </span>
                      ) : entry.status === 'uncommitted' ? (
                        <span className="inline-flex items-center gap-1 text-amber-400 font-medium">
                          <Clock className="w-3.5 h-3.5" /> Uncommitted
                        </span>
                      ) : (
                        <span className="inline-flex items-center gap-1 text-rose-400 font-medium">
                          Rolled Back
                        </span>
                      )}
                    </td>
                    <td className="py-2.5 px-4 font-mono text-slate-300">
                      {entry.acks.map((a) => NODE_NAMES[a] ?? a).join(', ')}
                    </td>
                    <td className="py-2.5 px-4 font-mono text-slate-400">
                      {formatUtcTime(entry.timestamp)}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
};
