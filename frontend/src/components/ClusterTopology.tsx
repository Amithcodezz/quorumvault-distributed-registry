import React, { useState } from 'react';
import {
  AlertOctagon,
  ArrowRightLeft,
  CheckCircle2,
  Crown,
  Database,
  Play,
  Power,
  RefreshCw,
  Server,
  ShieldAlert,
  Unplug,
  X,
} from 'lucide-react';
import type { ClusterOverview, NetworkLink, NodeId, NodeState } from '../types';
import { NodeRoleBadge, formatRelativeTime, formatUtcTime } from './StatusBadges';

interface ClusterTopologyProps {
  overview: ClusterOverview;
  selectedNodeId: NodeId | null;
  onSelectNode: (id: NodeId | null) => void;
  onStopNode: (id: NodeId) => Promise<void>;
  onRestartNode: (id: NodeId) => Promise<void>;
  onIsolateNode: (id: NodeId) => Promise<void>;
  onHealPartitions: () => Promise<void>;
  onElectNode: (id: NodeId) => Promise<void>;
  onSnapshotNode?: (id: NodeId) => Promise<void>;
  busyAction: string | null;
}

const NODE_POSITIONS: Record<NodeId, { x: number; y: number }> = {
  'node-a': { x: 300, y: 72 },
  'node-b': { x: 118, y: 278 },
  'node-c': { x: 482, y: 278 },
};

const NODE_NAMES: Record<string, string> = {
  'node-a': 'Node A',
  'node-b': 'Node B',
  'node-c': 'Node C',
};

export const ClusterTopology: React.FC<ClusterTopologyProps> = ({
  overview,
  selectedNodeId,
  onSelectNode,
  onStopNode,
  onRestartNode,
  onIsolateNode,
  onHealPartitions,
  onElectNode,
  onSnapshotNode,
  busyAction,
}) => {
  const [drawerTab, setDrawerTab] = useState<'state' | 'registry'>('state');

  const nodeMap = Object.fromEntries(overview.nodes.map((n) => [n.node_id, n])) as Record<
    NodeId,
    NodeState
  >;
  const selectedNode = selectedNodeId ? nodeMap[selectedNodeId] : null;

  const renderLink = (link: NetworkLink) => {
    const p1 = NODE_POSITIONS[link.source as NodeId];
    const p2 = NODE_POSITIONS[link.target as NodeId];
    if (!p1 || !p2) return null;

    const n1 = nodeMap[link.source as NodeId];
    const n2 = nodeMap[link.target as NodeId];
    const bothOnline = n1?.status === 'online' && n2?.status === 'online';
    const isPartitioned = !link.connected;

    // Direction of replication if one is the active leader
    let from = p1;
    let to = p2;
    let hasReplicationDir = false;
    if (link.connected && bothOnline && overview.current_leader) {
      if (overview.current_leader === link.source) {
        from = p1;
        to = p2;
        hasReplicationDir = true;
      } else if (overview.current_leader === link.target) {
        from = p2;
        to = p1;
        hasReplicationDir = true;
      }
    }

    const midX = (p1.x + p2.x) / 2;
    const midY = (p1.y + p2.y) / 2;

    return (
      <g key={`${link.source}-${link.target}`}>
        {isPartitioned ? (
          <>
            <line
              x1={p1.x}
              y1={p1.y}
              x2={p2.x}
              y2={p2.y}
              stroke="#f43f5e"
              strokeWidth="2.5"
              strokeDasharray="6 6"
              strokeOpacity="0.7"
            />
            <g transform={`translate(${midX}, ${midY})`}>
              <rect
                x="-36"
                y="-11"
                width="72"
                height="22"
                rx="11"
                fill="#1f1018"
                stroke="#f43f5e"
                strokeOpacity="0.65"
                strokeWidth="1"
              />
              <text
                x="0"
                y="4"
                textAnchor="middle"
                className="fill-rose-300 text-[10px] font-mono font-semibold"
              >
                SEVERED
              </text>
            </g>
          </>
        ) : !bothOnline ? (
          <line
            x1={p1.x}
            y1={p1.y}
            x2={p2.x}
            y2={p2.y}
            stroke="#334155"
            strokeWidth="2"
            strokeDasharray="4 4"
            strokeOpacity="0.5"
          />
        ) : (
          <>
            <line
              x1={from.x}
              y1={from.y}
              x2={to.x}
              y2={to.y}
              stroke={hasReplicationDir ? '#6366f1' : '#10b981'}
              strokeWidth="2.5"
              strokeOpacity="0.35"
            />
            {hasReplicationDir && (
              <line
                x1={from.x}
                y1={from.y}
                x2={to.x}
                y2={to.y}
                stroke={link.active_traffic ? '#34d399' : '#818cf8'}
                strokeWidth="2.5"
                strokeDasharray="5 9"
                className="animate-dash-flow"
                markerEnd="url(#arrow-rep)"
              />
            )}
          </>
        )}
      </g>
    );
  };

  return (
    <div className="grid grid-cols-1 xl:grid-cols-12 gap-5">
      {/* Interactive SVG Topology Canvas */}
      <div
        className={`${
          selectedNode ? 'xl:col-span-7' : 'xl:col-span-12'
        } bg-[#0d1322] border border-slate-800/90 rounded-xl p-5 shadow-xl shadow-black/30`}
      >
        <div className="flex flex-wrap items-center justify-between gap-3 mb-4">
          <div>
            <h2 className="text-base font-semibold text-slate-100 flex items-center gap-2">
              <ArrowRightLeft className="w-4 h-4 text-indigo-400" />
              Live Cluster Mesh Topology
            </h2>
            <p className="text-xs text-slate-400 mt-0.5">
              Click any node to inspect its local registry, commit index, term, and connectivity.
            </p>
          </div>
          <div className="flex items-center gap-3 text-[11px] text-slate-400">
            <span className="inline-flex items-center gap-1.5">
              <span className="w-2.5 h-2.5 rounded-full bg-indigo-400 inline-block" />
              Replication Flow
            </span>
            <span className="inline-flex items-center gap-1.5">
              <span className="w-2.5 h-2.5 rounded-full bg-rose-500 inline-block" />
              Partitioned Link
            </span>
            {overview.partition_active && (
              <button
                onClick={onHealPartitions}
                disabled={busyAction !== null}
                className="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-lg bg-emerald-500/15 text-emerald-300 border border-emerald-500/40 hover:bg-emerald-500/25 text-xs font-medium transition cursor-pointer disabled:opacity-50"
              >
                <RefreshCw className="w-3.5 h-3.5" />
                Heal Network
              </button>
            )}
          </div>
        </div>

        {/* SVG Graph */}
        <div className="relative bg-[#080d19] border border-slate-800/70 rounded-xl overflow-hidden">
          <svg
            viewBox="0 0 600 360"
            className="w-full h-[330px] sm:h-[360px] select-none"
            role="img"
            aria-label="Three node distributed cluster topology"
          >
            <defs>
              <radialGradient id="leader-glow" cx="50%" cy="50%" r="50%">
                <stop offset="0%" stopColor="#6366f1" stopOpacity="0.28" />
                <stop offset="100%" stopColor="#6366f1" stopOpacity="0" />
              </radialGradient>
              <marker
                id="arrow-rep"
                viewBox="0 0 10 10"
                refX="26"
                refY="5"
                markerWidth="6"
                markerHeight="6"
                orient="auto-start-reverse"
              >
                <path d="M 0 1 L 10 5 L 0 9 z" fill="#818cf8" />
              </marker>
            </defs>

            {/* Subtle grid dots */}
            <pattern id="grid" width="24" height="24" patternUnits="userSpaceOnUse">
              <circle cx="1" cy="1" r="1" fill="#1e293b" opacity="0.45" />
            </pattern>
            <rect width="600" height="360" fill="url(#grid)" />

            {/* Quorum status badge in center */}
            <g transform="translate(300, 198)">
              <rect
                x="-68"
                y="-14"
                width="136"
                height="28"
                rx="14"
                fill="#0f172a"
                stroke={overview.has_quorum ? '#10b981' : '#f43f5e'}
                strokeOpacity="0.45"
                strokeWidth="1"
              />
              <text
                x="0"
                y="4"
                textAnchor="middle"
                className={`text-[11px] font-mono font-medium ${
                  overview.has_quorum ? 'fill-emerald-300' : 'fill-rose-300'
                }`}
              >
                {overview.has_quorum
                  ? `QUORUM ${overview.healthy_nodes}/${overview.total_nodes} (T${overview.current_term})`
                  : 'NO QUORUM (<2)'}
              </text>
            </g>

            {/* Network Links */}
            {overview.links.map(renderLink)}

            {/* Node Circles / Cards */}
            {overview.nodes.map((node) => {
              const pos = NODE_POSITIONS[node.node_id];
              const isSelected = selectedNodeId === node.node_id;
              const isOnline = node.status === 'online';
              const isLeader = isOnline && node.role === 'leader' && !node.is_stale_leader;
              const isStale = node.is_stale_leader;

              const strokeColor = !isOnline
                ? '#475569'
                : isStale
                ? '#f43f5e'
                : isLeader
                ? '#818cf8'
                : '#10b981';

              return (
                <g
                  key={node.node_id}
                  transform={`translate(${pos.x}, ${pos.y})`}
                  onClick={() => onSelectNode(isSelected ? null : node.node_id)}
                  className="cursor-pointer group"
                >
                  {isLeader && <circle r="56" fill="url(#leader-glow)" />}
                  {isSelected && (
                    <circle
                      r="46"
                      fill="none"
                      stroke="#38bdf8"
                      strokeWidth="2"
                      strokeDasharray="4 3"
                    />
                  )}
                  <circle
                    r="38"
                    fill={!isOnline ? '#0f172a' : isStale ? '#1f1018' : '#0f172a'}
                    stroke={strokeColor}
                    strokeWidth={isLeader || isSelected ? '3' : '2'}
                    className="transition-all duration-200 group-hover:brightness-125"
                  />

                  {/* Status dot */}
                  <circle
                    cx="26"
                    cy="-26"
                    r="6"
                    fill={!isOnline ? '#64748b' : isStale ? '#f43f5e' : '#10b981'}
                    stroke="#080d19"
                    strokeWidth="2"
                  />

                  <text
                    x="0"
                    y="-7"
                    textAnchor="middle"
                    className={`text-xs font-bold ${
                      isOnline ? 'fill-slate-100' : 'fill-slate-500'
                    }`}
                  >
                    {node.label}
                  </text>
                  <text
                    x="0"
                    y="8"
                    textAnchor="middle"
                    className={`text-[10px] font-mono font-semibold ${
                      !isOnline
                        ? 'fill-slate-500'
                        : isStale
                        ? 'fill-rose-400'
                        : isLeader
                        ? 'fill-indigo-300'
                        : 'fill-emerald-400'
                    }`}
                  >
                    {!isOnline
                      ? 'OFFLINE'
                      : isStale
                      ? 'STALE LDR'
                      : isLeader
                      ? 'LEADER'
                      : 'FOLLOWER'}
                  </text>
                  <text
                    x="0"
                    y="22"
                    textAnchor="middle"
                    className="text-[10px] font-mono fill-slate-400"
                  >
                    T{node.term} · Idx {node.commit_index}
                  </text>
                </g>
              );
            })}
          </svg>
        </div>

        {/* 3 Compact Node Summary Cards below SVG */}
        <div className="grid grid-cols-1 sm:grid-cols-3 gap-3 mt-4">
          {overview.nodes.map((node) => {
            const isSelected = selectedNodeId === node.node_id;
            return (
              <button
                key={node.node_id}
                type="button"
                onClick={() => onSelectNode(isSelected ? null : node.node_id)}
                className={`text-left p-3.5 rounded-xl border transition cursor-pointer ${
                  isSelected
                    ? 'bg-indigo-500/10 border-indigo-400/50'
                    : 'bg-[#080d19] border-slate-800/80 hover:border-slate-700'
                }`}
              >
                <div className="flex items-center justify-between gap-2 mb-2">
                  <span className="font-semibold text-sm text-slate-100 flex items-center gap-1.5">
                    <Server className="w-3.5 h-3.5 text-slate-400" />
                    {node.label}
                  </span>
                  <NodeRoleBadge node={node} />
                </div>
                <div className="grid grid-cols-3 gap-2 text-[11px] font-mono">
                  <div>
                    <div className="text-slate-500">Term</div>
                    <div className="text-slate-200 font-semibold">{node.term}</div>
                  </div>
                  <div>
                    <div className="text-slate-500">Commit</div>
                    <div className="text-slate-200 font-semibold">#{node.commit_index}</div>
                  </div>
                  <div>
                    <div className="text-slate-500">Lag</div>
                    <div
                      className={`font-semibold ${
                        node.lag > 0 ? 'text-amber-400' : 'text-emerald-400'
                      }`}
                    >
                      {node.lag}
                    </div>
                  </div>
                </div>
              </button>
            );
          })}
        </div>
      </div>

      {/* Node Inspector Panel */}
      {selectedNode && (
        <div className="xl:col-span-5 bg-[#0d1322] border border-slate-800/90 rounded-xl p-5 shadow-xl shadow-black/30 flex flex-col">
          <div className="flex items-start justify-between gap-3 pb-4 border-b border-slate-800">
            <div>
              <div className="flex items-center gap-2">
                <h3 className="text-base font-semibold text-slate-100">{selectedNode.label}</h3>
                <NodeRoleBadge node={selectedNode} />
              </div>
              <p className="text-xs font-mono text-slate-400 mt-1">
                ID: {selectedNode.node_id} · Heartbeat: {formatRelativeTime(selectedNode.last_heartbeat)}
              </p>
            </div>
            <button
              onClick={() => onSelectNode(null)}
              className="p-1.5 rounded-lg text-slate-400 hover:text-slate-200 hover:bg-slate-800 cursor-pointer"
              aria-label="Close node inspector"
            >
              <X className="w-4 h-4" />
            </button>
          </div>

          {selectedNode.is_stale_leader && (
            <div className="mt-3 p-3 rounded-lg bg-rose-500/10 border border-rose-500/30 text-xs text-rose-300 flex items-start gap-2">
              <ShieldAlert className="w-4 h-4 shrink-0 mt-0.5 text-rose-400" />
              <span>
                Split-brain guard active: {selectedNode.label} is an isolated stale leader in Term{' '}
                {selectedNode.term}. All write attempts to this node are rejected.
              </span>
            </div>
          )}

          {/* Quick Node Actions */}
          <div className="grid grid-cols-2 gap-2 mt-4">
            {selectedNode.status === 'online' ? (
              <button
                onClick={() => onStopNode(selectedNode.node_id)}
                disabled={busyAction !== null}
                className="flex items-center justify-center gap-1.5 px-3 py-2 rounded-lg bg-rose-500/15 hover:bg-rose-500/25 text-rose-300 border border-rose-500/30 text-xs font-medium transition cursor-pointer disabled:opacity-50"
              >
                <Power className="w-3.5 h-3.5" />
                {busyAction === `stop-${selectedNode.node_id}` ? 'Stopping...' : 'Stop Node'}
              </button>
            ) : (
              <button
                onClick={() => onRestartNode(selectedNode.node_id)}
                disabled={busyAction !== null}
                className="flex items-center justify-center gap-1.5 px-3 py-2 rounded-lg bg-emerald-500/15 hover:bg-emerald-500/25 text-emerald-300 border border-emerald-500/30 text-xs font-medium transition cursor-pointer disabled:opacity-50"
              >
                {busyAction === `restart-${selectedNode.node_id}` ? (
                  <>
                    <RefreshCw className="w-3.5 h-3.5 animate-spin" />
                    Restarting &amp; Syncing...
                  </>
                ) : (
                  <>
                    <Play className="w-3.5 h-3.5" />
                    Restart &amp; Sync
                  </>
                )}
              </button>
            )}
            {(() => {
              const alreadyIsolated =
                selectedNode.status === 'online' &&
                Object.values(selectedNode.connectivity).every((up) => !up);
              return (
                <button
                  onClick={() => onIsolateNode(selectedNode.node_id)}
                  disabled={busyAction !== null || selectedNode.status === 'offline' || alreadyIsolated}
                  className="flex items-center justify-center gap-1.5 px-3 py-2 rounded-lg bg-amber-500/15 hover:bg-amber-500/25 text-amber-300 border border-amber-500/30 text-xs font-medium transition cursor-pointer disabled:opacity-40"
                >
                  <Unplug className="w-3.5 h-3.5" />
                  {alreadyIsolated ? 'Already Isolated' : 'Isolate Node'}
                </button>
              );
            })()}
            <button
              onClick={() => onElectNode(selectedNode.node_id)}
              disabled={busyAction !== null || selectedNode.status === 'offline'}
              className="col-span-2 flex items-center justify-center gap-1.5 px-3 py-2 rounded-lg bg-indigo-500/15 hover:bg-indigo-500/25 text-indigo-300 border border-indigo-500/30 text-xs font-medium transition cursor-pointer disabled:opacity-40"
            >
              <Crown className="w-3.5 h-3.5" />
              Nominate {selectedNode.label} in Election
            </button>
            {onSnapshotNode && (
              <button
                onClick={() => onSnapshotNode(selectedNode.node_id)}
                disabled={busyAction !== null || selectedNode.status === 'offline'}
                className="col-span-2 flex items-center justify-center gap-1.5 px-3 py-1.5 rounded-lg bg-slate-800/80 hover:bg-slate-800 text-slate-200 border border-slate-700 text-[11px] font-medium transition cursor-pointer disabled:opacity-40"
              >
                <Database className="w-3.5 h-3.5 text-indigo-400" />
                Compact Log &amp; Create Snapshot
              </button>
            )}
          </div>

          {/* Inspector Sub-tabs */}
          <div className="flex gap-2 mt-4 border-b border-slate-800 pb-2">
            <button
              onClick={() => setDrawerTab('state')}
              className={`px-3 py-1.5 rounded-lg text-xs font-medium cursor-pointer transition ${
                drawerTab === 'state'
                  ? 'bg-slate-800 text-slate-100'
                  : 'text-slate-400 hover:text-slate-200'
              }`}
            >
              Node Telemetry
            </button>
            <button
              onClick={() => setDrawerTab('registry')}
              className={`px-3 py-1.5 rounded-lg text-xs font-medium cursor-pointer transition flex items-center gap-1.5 ${
                drawerTab === 'registry'
                  ? 'bg-slate-800 text-slate-100'
                  : 'text-slate-400 hover:text-slate-200'
              }`}
            >
              <Database className="w-3.5 h-3.5" />
              Local Store ({Object.keys(selectedNode.local_registry).length})
            </button>
          </div>

          {drawerTab === 'state' ? (
            <div className="mt-4 space-y-3 text-xs">
              <div className="grid grid-cols-2 gap-2.5">
                <div className="p-3 rounded-lg bg-[#080d19] border border-slate-800/80">
                  <div className="text-slate-500">Replication Index</div>
                  <div className="text-sm font-mono font-semibold text-slate-100 mt-0.5">
                    #{selectedNode.replication_index}
                  </div>
                </div>
                <div className="p-3 rounded-lg bg-[#080d19] border border-slate-800/80">
                  <div className="text-slate-500">Commit Index</div>
                  <div className="text-sm font-mono font-semibold text-slate-100 mt-0.5">
                    #{selectedNode.commit_index}
                  </div>
                </div>
                <div className="p-3 rounded-lg bg-[#080d19] border border-slate-800/80">
                  <div className="text-slate-500">Uncommitted Entries</div>
                  <div
                    className={`text-sm font-mono font-semibold mt-0.5 ${
                      selectedNode.uncommitted_count > 0 ? 'text-amber-400' : 'text-slate-200'
                    }`}
                  >
                    {selectedNode.uncommitted_count}
                  </div>
                </div>
                <div className="p-3 rounded-lg bg-[#080d19] border border-slate-800/80">
                  <div className="text-slate-500">Quorum Reachable</div>
                  <div
                    className={`text-sm font-mono font-semibold mt-0.5 ${
                      selectedNode.has_quorum ? 'text-emerald-400' : 'text-rose-400'
                    }`}
                  >
                    {selectedNode.reachable_nodes.length}/3 ({selectedNode.has_quorum ? 'YES' : 'NO'})
                  </div>
                </div>
                <div className="p-3 rounded-lg bg-[#080d19] border border-slate-800/80">
                  <div className="text-slate-500">Voted For / Applied</div>
                  <div className="text-xs font-mono font-semibold text-slate-200 mt-1">
                    {selectedNode.voted_for ?? 'None'} · #{selectedNode.last_applied}
                  </div>
                </div>
                <div className="p-3 rounded-lg bg-[#080d19] border border-slate-800/80">
                  <div className="text-slate-500">Snapshot Anchor</div>
                  <div className="text-xs font-mono font-semibold text-slate-200 mt-1">
                    #{selectedNode.snapshot_index} (T{selectedNode.snapshot_term})
                  </div>
                </div>
                <div className="p-3 rounded-lg bg-[#080d19] border border-slate-800/80">
                  <div className="text-slate-500">RPCs (Failed / Total)</div>
                  <div className="text-xs font-mono font-semibold text-slate-200 mt-1">
                    {selectedNode.failed_rpcs} / {selectedNode.total_rpcs}
                  </div>
                </div>
                <div className="p-3 rounded-lg bg-[#080d19] border border-slate-800/80">
                  <div className="text-slate-500">Elections / Latency</div>
                  <div className="text-xs font-mono font-semibold text-slate-200 mt-1">
                    {selectedNode.election_count} · {selectedNode.avg_rpc_latency_ms}ms
                  </div>
                </div>
              </div>

              {selectedNode.role === 'leader' && Object.keys(selectedNode.next_index).length > 0 && (
                <div className="p-3 rounded-lg bg-[#080d19] border border-slate-800/80">
                  <div className="text-slate-400 font-medium mb-1.5">Leader Replication Pointers</div>
                  <div className="grid grid-cols-2 gap-2 font-mono text-[11px]">
                    {Object.keys(selectedNode.next_index).map((peer) => (
                      <div key={peer} className="flex justify-between px-2 py-1 rounded bg-slate-900/60">
                        <span className="text-slate-400">{NODE_NAMES[peer] ?? peer}</span>
                        <span className="text-slate-200">
                          next #{selectedNode.next_index[peer]} · match #{selectedNode.match_index[peer] ?? 0}
                        </span>
                      </div>
                    ))}
                  </div>
                </div>
              )}

              <div className="p-3 rounded-lg bg-[#080d19] border border-slate-800/80">
                <div className="text-slate-400 font-medium mb-2">Peer Link Connectivity</div>
                <div className="space-y-1.5">
                  {Object.entries(selectedNode.connectivity).map(([peerId, up]) => (
                    <div key={peerId} className="flex items-center justify-between">
                      <span className="font-mono text-slate-300">
                        {selectedNode.label} ↔ {NODE_NAMES[peerId] ?? peerId}
                      </span>
                      {up ? (
                        <span className="inline-flex items-center gap-1 text-emerald-400 font-medium">
                          <CheckCircle2 className="w-3.5 h-3.5" /> Connected
                        </span>
                      ) : (
                        <span className="inline-flex items-center gap-1 text-rose-400 font-medium">
                          <AlertOctagon className="w-3.5 h-3.5" /> Unreachable
                        </span>
                      )}
                    </div>
                  ))}
                </div>
              </div>

              <div className="text-[11px] text-slate-500 font-mono">
                Last Heartbeat UTC: {formatUtcTime(selectedNode.last_heartbeat)}
              </div>
            </div>
          ) : (
            <div className="mt-4 overflow-y-auto max-h-[300px] space-y-2 pr-1">
              {Object.keys(selectedNode.local_registry).length === 0 ? (
                <div className="text-xs text-slate-500 py-8 text-center">
                  No committed entries in {selectedNode.label}&apos;s local store.
                </div>
              ) : (
                Object.values(selectedNode.local_registry)
                  .sort((a, b) => a.key.localeCompare(b.key))
                  .map((item) => (
                    <div
                      key={item.key}
                      className="p-2.5 rounded-lg bg-[#080d19] border border-slate-800/80 text-xs"
                    >
                      <div className="flex items-center justify-between gap-2">
                        <span className="font-mono font-medium text-indigo-300 truncate">
                          {item.key}
                        </span>
                        <span className="font-mono text-[10px] text-slate-400 shrink-0">
                          v{item.version} · #{item.commit_index}
                        </span>
                      </div>
                      <div className="font-mono text-slate-200 mt-1 break-all">{item.value}</div>
                    </div>
                  ))
              )}
            </div>
          )}
        </div>
      )}
    </div>
  );
};
