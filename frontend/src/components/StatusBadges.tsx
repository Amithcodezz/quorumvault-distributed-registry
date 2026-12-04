import React from 'react';
import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  Crown,
  RefreshCw,
  ShieldAlert,
  WifiOff,
  XCircle,
} from 'lucide-react';
import type { ClusterOverview, NodeState } from '../types';

export function formatUtcTime(iso: string | null | undefined): string {
  if (!iso) return '—';
  try {
    const d = new Date(iso);
    return d.toLocaleTimeString([], {
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hour12: false,
    });
  } catch {
    return iso;
  }
}

export function formatRelativeTime(iso: string | null | undefined): string {
  if (!iso) return 'Offline';
  const diffSec = Math.max(0, Math.floor((Date.now() - new Date(iso).getTime()) / 1000));
  if (diffSec < 3) return 'Just now';
  if (diffSec < 60) return `${diffSec}s ago`;
  const diffMin = Math.floor(diffSec / 60);
  if (diffMin < 60) return `${diffMin}m ago`;
  return formatUtcTime(iso);
}

export const ClusterHealthBadge: React.FC<{ health: ClusterOverview['cluster_health'] }> = ({
  health,
}) => {
  const styles: Record<ClusterOverview['cluster_health'], { bg: string; icon: React.ReactNode; label: string }> = {
    healthy: {
      bg: 'bg-emerald-500/10 text-emerald-400 border-emerald-500/30',
      icon: <CheckCircle2 className="w-3.5 h-3.5" />,
      label: 'Cluster Healthy',
    },
    recovering: {
      bg: 'bg-sky-500/10 text-sky-300 border-sky-500/30',
      icon: <RefreshCw className="w-3.5 h-3.5 animate-spin" />,
      label: 'Recovering — Syncing',
    },
    degraded: {
      bg: 'bg-amber-500/10 text-amber-400 border-amber-500/30',
      icon: <AlertTriangle className="w-3.5 h-3.5" />,
      label: 'Degraded (Quorum OK)',
    },
    no_quorum: {
      bg: 'bg-rose-500/15 text-rose-400 border-rose-500/40',
      icon: <ShieldAlert className="w-3.5 h-3.5" />,
      label: 'No Quorum — Read Only',
    },
    critical: {
      bg: 'bg-rose-500/20 text-rose-300 border-rose-500/50',
      icon: <XCircle className="w-3.5 h-3.5" />,
      label: 'Critical — Cluster Down',
    },
  };

  const cfg = styles[health];
  return (
    <span
      className={`inline-flex items-center gap-1.5 px-2.5 py-1 rounded-full text-xs font-medium border ${cfg.bg}`}
    >
      {cfg.icon}
      {cfg.label}
    </span>
  );
};

export const ReplicationHealthBadge: React.FC<{
  health: ClusterOverview['replication_health'];
}> = ({ health }) => {
  const map: Record<ClusterOverview['replication_health'], { cls: string; text: string }> = {
    synced: {
      cls: 'bg-emerald-500/10 text-emerald-400 border-emerald-500/30',
      text: 'All Replicas Synced',
    },
    lagging: {
      cls: 'bg-amber-500/10 text-amber-400 border-amber-500/30',
      text: 'Replica Lagging',
    },
    degraded: {
      cls: 'bg-amber-500/10 text-amber-300 border-amber-500/30',
      text: 'Quorum Partial (Degraded)',
    },
    unavailable: {
      cls: 'bg-rose-500/10 text-rose-400 border-rose-500/30',
      text: 'Quorum Unavailable',
    },
  };
  const cfg = map[health];
  return (
    <span className={`inline-flex items-center gap-1.5 px-2 py-0.5 rounded-md text-xs font-medium border ${cfg.cls}`}>
      <Activity className="w-3 h-3" />
      {cfg.text}
    </span>
  );
};

export const NodeRoleBadge: React.FC<{ node: NodeState }> = ({ node }) => {
  if (node.status === 'offline') {
    return (
      <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-md text-[11px] font-medium bg-slate-800 text-slate-400 border border-slate-700">
        <WifiOff className="w-3 h-3" />
        Offline
      </span>
    );
  }
  if (node.is_stale_leader) {
    return (
      <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-md text-[11px] font-semibold bg-rose-500/15 text-rose-300 border border-rose-500/40">
        <ShieldAlert className="w-3 h-3" />
        Stale Leader (Isolated)
      </span>
    );
  }
  if (node.role === 'leader') {
    return (
      <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-md text-[11px] font-semibold bg-indigo-500/20 text-indigo-300 border border-indigo-400/40">
        <Crown className="w-3 h-3 text-amber-400" />
        {node.has_quorum ? 'Active Leader' : 'Leader (No Quorum)'}
      </span>
    );
  }
  if (node.role === 'candidate') {
    return (
      <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-md text-[11px] font-semibold bg-amber-500/15 text-amber-300 border border-amber-500/40">
        Candidate (T{node.term})
      </span>
    );
  }
  return (
    <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-md text-[11px] font-medium bg-slate-800/90 text-slate-300 border border-slate-700">
      Follower
    </span>
  );
};
