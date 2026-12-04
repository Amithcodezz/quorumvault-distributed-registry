import React, { useMemo, useState } from 'react';
import { Activity, CheckCircle2, Filter, XCircle } from 'lucide-react';
import type { ClusterEvent } from '../types';
import { formatUtcTime } from './StatusBadges';

interface ActivityTimelineProps {
  events: ClusterEvent[];
  compact?: boolean;
}

const CATEGORY_COLORS: Record<string, string> = {
  cluster_initialized: 'bg-slate-700/60 text-slate-200 border-slate-600',
  leader_elected: 'bg-indigo-500/15 text-indigo-300 border-indigo-500/35',
  leader_changed: 'bg-indigo-500/20 text-indigo-200 border-indigo-400/40',
  node_stopped: 'bg-rose-500/15 text-rose-300 border-rose-500/35',
  node_restarted: 'bg-emerald-500/15 text-emerald-300 border-emerald-500/35',
  write_requested: 'bg-sky-500/10 text-sky-300 border-sky-500/30',
  write_committed: 'bg-emerald-500/15 text-emerald-300 border-emerald-500/35',
  write_rejected: 'bg-rose-500/20 text-rose-300 border-rose-500/40',
  replication_acknowledged: 'bg-teal-500/10 text-teal-300 border-teal-500/30',
  partition_created: 'bg-amber-500/15 text-amber-300 border-amber-500/35',
  partition_healed: 'bg-emerald-500/15 text-emerald-300 border-emerald-500/35',
  sync_started: 'bg-amber-500/10 text-amber-300 border-amber-500/30',
  sync_completed: 'bg-emerald-500/15 text-emerald-300 border-emerald-500/35',
};

export const ActivityTimeline: React.FC<ActivityTimelineProps> = ({
  events,
  compact = false,
}) => {
  const [categoryFilter, setCategoryFilter] = useState('all');
  const [nodeFilter, setNodeFilter] = useState('all');

  const categories = useMemo(() => {
    const set = new Set(events.map((e) => e.category));
    return ['all', ...Array.from(set).sort()];
  }, [events]);

  const filtered = useMemo(() => {
    const list = events.filter((ev) => {
      if (categoryFilter !== 'all' && ev.category !== categoryFilter) return false;
      if (nodeFilter !== 'all' && ev.node_id !== nodeFilter) return false;
      return true;
    });
    return compact ? list.slice(0, 12) : list;
  }, [events, categoryFilter, nodeFilter, compact]);

  return (
    <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-5 shadow-xl shadow-black/30">
      <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-3 mb-4">
        <div>
          <h3 className="text-sm font-semibold text-slate-100 flex items-center gap-2">
            <Activity className="w-4 h-4 text-indigo-400" />
            {compact ? 'Recent Cluster Events' : 'Backend Audit & Event Timeline'}
          </h3>
          <p className="text-xs text-slate-400 mt-0.5">
            Real-time stream of elections, replication ACKs, partitions, rejections, and syncs.
          </p>
        </div>

        {!compact && (
          <div className="flex flex-wrap gap-2">
            <div className="relative flex items-center">
              <Filter className="w-3.5 h-3.5 text-slate-500 absolute left-2.5 pointer-events-none" />
              <select
                value={categoryFilter}
                onChange={(e) => setCategoryFilter(e.target.value)}
                aria-label="Filter by event category"
                className="pl-8 pr-3 py-1.5 rounded-lg bg-[#080d19] border border-slate-800 text-xs text-slate-200"
              >
                {categories.map((c) => (
                  <option key={c} value={c}>
                    {c === 'all' ? 'All Categories' : c}
                  </option>
                ))}
              </select>
            </div>
            <select
              value={nodeFilter}
              onChange={(e) => setNodeFilter(e.target.value)}
              aria-label="Filter by node"
              className="px-3 py-1.5 rounded-lg bg-[#080d19] border border-slate-800 text-xs text-slate-200"
            >
              <option value="all">All Nodes</option>
              <option value="node-a">Node A</option>
              <option value="node-b">Node B</option>
              <option value="node-c">Node C</option>
            </select>
          </div>
        )}
      </div>

      <div className={`space-y-2 overflow-y-auto pr-1 ${compact ? 'max-h-[340px]' : 'max-h-[600px]'}`}>
        {filtered.length === 0 ? (
          <div className="text-xs text-slate-500 py-8 text-center">
            No matching cluster events recorded.
          </div>
        ) : (
          filtered.map((ev) => {
            const catClass =
              CATEGORY_COLORS[ev.category] ?? 'bg-slate-800 text-slate-300 border-slate-700';
            return (
              <div
                key={ev.id}
                className="flex items-start gap-3 p-3 rounded-lg bg-[#080d19] border border-slate-800/80 text-xs"
              >
                <div className="mt-0.5 shrink-0">
                  {ev.success ? (
                    <CheckCircle2 className="w-4 h-4 text-emerald-400" />
                  ) : (
                    <XCircle className="w-4 h-4 text-rose-400" />
                  )}
                </div>
                <div className="flex-1 min-w-0">
                  <div className="flex flex-wrap items-center gap-2 mb-1">
                    <span className={`px-2 py-0.5 rounded border font-mono text-[10px] ${catClass}`}>
                      {ev.category}
                    </span>
                    {ev.node_id && (
                      <span className="px-1.5 py-0.5 rounded bg-slate-800 text-slate-300 font-mono text-[10px]">
                        {ev.node_id}
                      </span>
                    )}
                    {ev.term !== null && (
                      <span className="font-mono text-[10px] text-slate-500">T{ev.term}</span>
                    )}
                    {ev.index !== null && (
                      <span className="font-mono text-[10px] text-slate-500">Idx #{ev.index}</span>
                    )}
                    <span className="ml-auto font-mono text-[11px] text-slate-500">
                      {formatUtcTime(ev.timestamp)}
                    </span>
                  </div>
                  <p className="text-slate-200 leading-relaxed">{ev.description}</p>
                </div>
              </div>
            );
          })
        )}
      </div>
    </div>
  );
};
