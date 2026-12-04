import React, { useEffect, useState } from 'react';
import {
  AlertTriangle,
  CheckCircle2,
  Crown,
  FlaskConical,
  Play,
  Power,
  RefreshCw,
  ShieldAlert,
  Unplug,
} from 'lucide-react';
import type { ClusterOverview, NodeId } from '../types';
import { api, ApiError } from '../api';
import { NodeRoleBadge } from './StatusBadges';

interface FailureSimulatorViewProps {
  overview: ClusterOverview;
  onStopNode: (id: NodeId) => Promise<void>;
  onRestartNode: (id: NodeId) => Promise<void>;
  onIsolateNode: (id: NodeId) => Promise<void>;
  onHealPartitions: () => Promise<void>;
  onTriggerElection: (candidate?: NodeId) => Promise<void>;
  onActionFeedback: (msg: string, isError?: boolean) => void;
  busyAction: string | null;
}

const LINK_LABELS: Record<string, string> = {
  'node-a:node-b': 'Node A ↔ Node B',
  'node-a:node-c': 'Node A ↔ Node C',
  'node-b:node-c': 'Node B ↔ Node C',
};

export const FailureSimulatorView: React.FC<FailureSimulatorViewProps> = ({
  overview,
  onStopNode,
  onRestartNode,
  onIsolateNode,
  onHealPartitions,
  onTriggerElection,
  onActionFeedback,
  busyAction,
}) => {
  // Custom link disconnection state synced with backend links
  const [blockedMap, setBlockedMap] = useState<Record<string, boolean>>({});
  const [confirmStopNode, setConfirmStopNode] = useState<NodeId | null>(null);

  // Network latency & packet loss injection
  const [faultTarget, setFaultTarget] = useState<NodeId | 'all'>('all');
  const [delayMs, setDelayMs] = useState<string>('0');
  const [packetLossPct, setPacketLossPct] = useState<string>('0');

  // Split-brain / Stale leader write probe
  const [probeOp, setProbeOp] = useState<'CREATE' | 'UPDATE'>('CREATE');
  const [probeNode, setProbeNode] = useState<NodeId>('node-a');
  const [probeKey, setProbeKey] = useState('split_brain.probe');
  const [probeValue, setProbeValue] = useState('test_value');
  const [probeTerm, setProbeTerm] = useState('');
  const [probeResult, setProbeResult] = useState<{ ok: boolean; text: string } | null>(null);
  const [probing, setProbing] = useState(false);

  useEffect(() => {
    const next: Record<string, boolean> = {};
    for (const l of overview.links) {
      next[`${l.source}:${l.target}`] = !l.connected;
    }
    setBlockedMap(next);
  }, [overview.links]);

  const handleApplyCustomPartition = async () => {
    const blockedLinks: [NodeId, NodeId][] = [];
    for (const l of overview.links) {
      if (blockedMap[`${l.source}:${l.target}`]) {
        blockedLinks.push([l.source as NodeId, l.target as NodeId]);
      }
    }
    if (blockedLinks.length === 0) {
      await onHealPartitions();
      return;
    }
    try {
      const res = await api.createPartition({ blocked_links: blockedLinks });
      onActionFeedback(res.message);
    } catch (err) {
      onActionFeedback(
        err instanceof ApiError ? err.message : 'Failed to apply custom partition',
        true
      );
    }
  };

  const handleStopWithGuard = (nodeId: NodeId) => {
    const node = overview.nodes.find((n) => n.node_id === nodeId);
    const onlineCount = overview.healthy_nodes;
    if (node?.role === 'leader' || onlineCount <= 2) {
      setConfirmStopNode(nodeId);
    } else {
      void onStopNode(nodeId);
    }
  };

  const handleRunWriteProbe = async (e: React.FormEvent) => {
    e.preventDefault();
    setProbing(true);
    setProbeResult(null);
    try {
      const parsedTerm = probeTerm.trim() !== '' ? Number(probeTerm) : undefined;
      const res =
        probeOp === 'CREATE'
          ? await api.createKey({
              key: probeKey.trim(),
              value: probeValue,
              target_node_id: probeNode,
              expected_term: parsedTerm,
            })
          : await api.updateKey(probeKey.trim(), {
              value: probeValue,
              target_node_id: probeNode,
              expected_term: parsedTerm,
            });
      setProbeResult({ ok: true, text: `COMMITTED: ${res.message}` });
      onActionFeedback(res.message);
    } catch (err) {
      const msg = err instanceof ApiError ? err.message : 'Write probe failed';
      setProbeResult({ ok: false, text: `REJECTED: ${msg}` });
      onActionFeedback(msg, true);
    } finally {
      setProbing(false);
    }
  };

  return (
    <div className="space-y-5">
      {/* Node Failure Controls */}
      <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-5">
        <div className="mb-4">
          <h2 className="text-base font-semibold text-slate-100 flex items-center gap-2">
            <Power className="w-4 h-4 text-rose-400" />
            Node Crash & Recovery Controls
          </h2>
          <p className="text-xs text-slate-400 mt-0.5">
            Stop any node to simulate process crash. Stopping the leader triggers automatic election;
            restarting recovers and synchronizes missed commits.
          </p>
        </div>

        <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
          {overview.nodes.map((node) => (
            <div
              key={node.node_id}
              className="p-4 rounded-xl bg-[#080d19] border border-slate-800/90 flex flex-col justify-between gap-4"
            >
              <div>
                <div className="flex items-center justify-between gap-2 mb-2">
                  <span className="font-semibold text-sm text-slate-100">{node.label}</span>
                  <NodeRoleBadge node={node} />
                </div>
                <div className="text-xs font-mono text-slate-400 space-y-1">
                  <div>
                    Term: <span className="text-slate-200">{node.term}</span> · Commit:{' '}
                    <span className="text-slate-200">#{node.commit_index}</span>
                  </div>
                  <div>
                    Reachable:{' '}
                    <span className="text-slate-200">{node.reachable_nodes.length}/3</span> ·
                    Quorum:{' '}
                    <span className={node.has_quorum ? 'text-emerald-400' : 'text-rose-400'}>
                      {node.has_quorum ? 'YES' : 'NO'}
                    </span>
                  </div>
                </div>
              </div>

              <div className="flex gap-2">
                {node.status === 'online' ? (
                  <button
                    onClick={() => handleStopWithGuard(node.node_id)}
                    disabled={busyAction !== null}
                    className="flex-1 inline-flex items-center justify-center gap-1.5 px-3 py-2 rounded-lg bg-rose-500/15 hover:bg-rose-500/25 text-rose-300 border border-rose-500/35 text-xs font-medium cursor-pointer disabled:opacity-50"
                  >
                    <Power className="w-3.5 h-3.5" />
                    {busyAction === `stop-${node.node_id}` ? 'Stopping...' : `Stop ${node.label}`}
                  </button>
                ) : (
                  <button
                    onClick={() => onRestartNode(node.node_id)}
                    disabled={busyAction !== null}
                    className="flex-1 inline-flex items-center justify-center gap-1.5 px-3 py-2 rounded-lg bg-emerald-500/15 hover:bg-emerald-500/25 text-emerald-300 border border-emerald-500/35 text-xs font-medium cursor-pointer disabled:opacity-50"
                  >
                    {busyAction === `restart-${node.node_id}` ? (
                      <>
                        <RefreshCw className="w-3.5 h-3.5 animate-spin" />
                        Restarting &amp; Syncing...
                      </>
                    ) : (
                      <>
                        <Play className="w-3.5 h-3.5" />
                        Restart {node.label}
                      </>
                    )}
                  </button>
                )}
              </div>
            </div>
          ))}
        </div>
      </div>

      {/* Network Partitions & Elections */}
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-5">
        <div className="lg:col-span-7 bg-[#0d1322] border border-slate-800/90 rounded-xl p-5">
          <div className="flex flex-wrap items-center justify-between gap-3 mb-4">
            <div>
              <h3 className="text-sm font-semibold text-slate-100 flex items-center gap-2">
                <Unplug className="w-4 h-4 text-amber-400" />
                Network Partition Simulator
              </h3>
              <p className="text-xs text-slate-400 mt-0.5">
                Isolate a node into a minority partition or sever custom mesh links.
              </p>
            </div>
            <button
              onClick={onHealPartitions}
              disabled={busyAction !== null}
              className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg bg-emerald-600 hover:bg-emerald-500 text-white text-xs font-semibold cursor-pointer disabled:opacity-50"
            >
              <RefreshCw className="w-3.5 h-3.5" />
              Heal All Partitions
            </button>
          </div>

          <div className="grid grid-cols-3 gap-2.5 mb-5">
            {(['node-a', 'node-b', 'node-c'] as NodeId[]).map((nid) => {
              const nodeObj = overview.nodes.find((n) => n.node_id === nid);
              const isolated =
                nodeObj?.status === 'online' &&
                Object.values(nodeObj.connectivity).every((up) => !up);
              const offline = nodeObj?.status === 'offline';
              return (
                <button
                  key={nid}
                  onClick={() => onIsolateNode(nid)}
                  disabled={busyAction !== null || isolated || offline}
                  className="px-3 py-2 rounded-lg bg-amber-500/10 hover:bg-amber-500/20 text-amber-300 border border-amber-500/30 text-xs font-medium cursor-pointer disabled:opacity-40"
                >
                  {isolated
                    ? `${nid === 'node-a' ? 'Node A' : nid === 'node-b' ? 'Node B' : 'Node C'} Isolated`
                    : `Isolate ${nid === 'node-a' ? 'Node A' : nid === 'node-b' ? 'Node B' : 'Node C'}`}
                </button>
              );
            })}
          </div>

          <div className="p-4 rounded-xl bg-[#080d19] border border-slate-800">
            <div className="text-xs font-medium text-slate-300 mb-3">
              Custom Link Matrix (toggle links to sever)
            </div>
            <div className="space-y-2.5">
              {overview.links.map((l) => {
                const k = `${l.source}:${l.target}`;
                const isSevered = !!blockedMap[k];
                return (
                  <label
                    key={k}
                    className="flex items-center justify-between p-2.5 rounded-lg bg-slate-900/60 border border-slate-800 cursor-pointer hover:border-slate-700"
                  >
                    <span className="font-mono text-xs text-slate-200">{LINK_LABELS[k] ?? k}</span>
                    <div className="flex items-center gap-2.5">
                      <span
                        className={`text-[11px] font-mono ${
                          isSevered ? 'text-rose-400' : 'text-emerald-400'
                        }`}
                      >
                        {isSevered ? 'SEVERED' : 'CONNECTED'}
                      </span>
                      <input
                        type="checkbox"
                        checked={isSevered}
                        onChange={(e) =>
                          setBlockedMap((prev) => ({ ...prev, [k]: e.target.checked }))
                        }
                        className="accent-rose-500 w-4 h-4 cursor-pointer"
                      />
                    </div>
                  </label>
                );
              })}
            </div>
            <button
              onClick={handleApplyCustomPartition}
              disabled={busyAction !== null}
              className="mt-4 w-full py-2 rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-100 border border-slate-700 text-xs font-semibold cursor-pointer disabled:opacity-50"
            >
              Apply Custom Link Configuration
            </button>
          </div>
        </div>

        {/* Election & Split-Brain Write Probe */}
        <div className="lg:col-span-5 space-y-5">
          <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-5">
            <h3 className="text-sm font-semibold text-slate-100 flex items-center gap-2 mb-3">
              <Crown className="w-4 h-4 text-indigo-400" />
              Leader Election Controls
            </h3>
            <button
              onClick={() => onTriggerElection()}
              disabled={busyAction !== null}
              className="w-full py-2 rounded-lg bg-indigo-600 hover:bg-indigo-500 text-white text-xs font-semibold mb-3 cursor-pointer disabled:opacity-50"
            >
              Trigger Cluster Election (Auto)
            </button>
            <div className="grid grid-cols-3 gap-2">
              {overview.nodes.map((n) => (
                <button
                  key={n.node_id}
                  onClick={() => onTriggerElection(n.node_id)}
                  disabled={busyAction !== null || n.status === 'offline'}
                  className="py-1.5 px-2 rounded-lg bg-[#080d19] hover:bg-slate-800 border border-slate-800 text-[11px] font-medium text-slate-300 cursor-pointer disabled:opacity-40"
                >
                  Elect {n.label.replace('Node ', '')}
                </button>
              ))}
            </div>
          </div>

          <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-5">
            <h3 className="text-sm font-semibold text-slate-100 flex items-center gap-2 mb-1">
              <FlaskConical className="w-4 h-4 text-indigo-400" />
              Split-Brain & Stale Leader Probe
            </h3>
            <p className="text-[11px] text-slate-400 mb-3">
              Send a real write directly to any node (e.g., an isolated stale leader or follower)
              to verify backend rejection.
            </p>
            <form onSubmit={handleRunWriteProbe} className="space-y-2.5 text-xs">
              <div className="grid grid-cols-3 gap-2">
                <select
                  value={probeOp}
                  onChange={(e) => setProbeOp(e.target.value as 'CREATE' | 'UPDATE')}
                  aria-label="Probe operation"
                  className="px-2.5 py-2 rounded-lg bg-[#080d19] border border-slate-800 text-slate-200"
                >
                  <option value="CREATE">CREATE</option>
                  <option value="UPDATE">UPDATE</option>
                </select>
                <select
                  value={probeNode}
                  onChange={(e) => setProbeNode(e.target.value as NodeId)}
                  aria-label="Probe target node"
                  className="px-2.5 py-2 rounded-lg bg-[#080d19] border border-slate-800 text-slate-200"
                >
                  <option value="node-a">Node A</option>
                  <option value="node-b">Node B</option>
                  <option value="node-c">Node C</option>
                </select>
                <input
                  type="number"
                  min={0}
                  value={probeTerm}
                  onChange={(e) => setProbeTerm(e.target.value)}
                  placeholder="Term"
                  className="px-2.5 py-2 rounded-lg bg-[#080d19] border border-slate-800 font-mono text-slate-200"
                />
              </div>
              <div className="grid grid-cols-2 gap-2">
                <input
                  type="text"
                  required
                  value={probeKey}
                  onChange={(e) => setProbeKey(e.target.value)}
                  placeholder="Key"
                  className="px-2.5 py-2 rounded-lg bg-[#080d19] border border-slate-800 font-mono text-slate-200"
                />
                <input
                  type="text"
                  required
                  value={probeValue}
                  onChange={(e) => setProbeValue(e.target.value)}
                  placeholder="Value"
                  className="px-2.5 py-2 rounded-lg bg-[#080d19] border border-slate-800 font-mono text-slate-200"
                />
              </div>
              <button
                type="submit"
                disabled={probing}
                className="w-full py-2 rounded-lg bg-slate-800 hover:bg-slate-700 border border-slate-700 text-slate-100 font-semibold cursor-pointer disabled:opacity-50"
              >
                {probing ? 'Sending Write...' : 'Execute Direct Node Write'}
              </button>
            </form>

            {probeResult && (
              <div
                className={`mt-3 p-2.5 rounded-lg border text-xs flex items-start gap-2 ${
                  probeResult.ok
                    ? 'bg-emerald-500/10 border-emerald-500/30 text-emerald-300'
                    : 'bg-rose-500/15 border-rose-500/40 text-rose-300'
                }`}
              >
                {probeResult.ok ? (
                  <CheckCircle2 className="w-4 h-4 shrink-0 mt-0.5" />
                ) : (
                  <ShieldAlert className="w-4 h-4 shrink-0 mt-0.5" />
                )}
                <span>{probeResult.text}</span>
              </div>
            )}
          </div>

          <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-5">
            <h3 className="text-sm font-semibold text-slate-100 mb-1">
              Network Delay &amp; Packet Loss Injection
            </h3>
            <p className="text-[11px] text-slate-400 mb-3">
              Inject real inter-node RPC latency or packet drops on running Raft nodes.
            </p>
            <div className="grid grid-cols-3 gap-2 text-xs mb-3">
              <select
                value={faultTarget}
                onChange={(e) => setFaultTarget(e.target.value as NodeId | 'all')}
                aria-label="Fault target node"
                className="px-2.5 py-2 rounded-lg bg-[#080d19] border border-slate-800 text-slate-200"
              >
                <option value="all">All Nodes</option>
                <option value="node-a">Node A</option>
                <option value="node-b">Node B</option>
                <option value="node-c">Node C</option>
              </select>
              <input
                type="number"
                min={0}
                max={5000}
                value={delayMs}
                onChange={(e) => setDelayMs(e.target.value)}
                placeholder="Delay ms"
                aria-label="RPC delay in milliseconds"
                className="px-2.5 py-2 rounded-lg bg-[#080d19] border border-slate-800 font-mono text-slate-200"
              />
              <input
                type="number"
                min={0}
                max={100}
                step={5}
                value={packetLossPct}
                onChange={(e) => setPacketLossPct(e.target.value)}
                placeholder="Loss %"
                aria-label="Packet loss percentage"
                className="px-2.5 py-2 rounded-lg bg-[#080d19] border border-slate-800 font-mono text-slate-200"
              />
            </div>
            <div className="flex gap-2 text-xs">
              <button
                type="button"
                onClick={async () => {
                  try {
                    await api.configureFaults({
                      node_id: faultTarget === 'all' ? undefined : faultTarget,
                      delay_ms: Number(delayMs) || 0,
                      packet_loss_pct: Number(packetLossPct) || 0,
                    });
                    onActionFeedback(
                      `Applied RPC delay=${Number(delayMs) || 0}ms, loss=${Number(packetLossPct) || 0}% on ${faultTarget}.`
                    );
                  } catch (err) {
                    onActionFeedback(
                      err instanceof ApiError ? err.message : 'Failed to apply network faults',
                      true
                    );
                  }
                }}
                className="flex-1 py-2 rounded-lg bg-amber-500/15 hover:bg-amber-500/25 text-amber-300 border border-amber-500/30 font-semibold cursor-pointer"
              >
                Apply RPC Faults
              </button>
              <button
                type="button"
                onClick={async () => {
                  setDelayMs('0');
                  setPacketLossPct('0');
                  await onHealPartitions();
                }}
                className="px-3 py-2 rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-200 border border-slate-700 font-medium cursor-pointer"
              >
                Reset
              </button>
            </div>
          </div>
        </div>
      </div>

      {/* Confirmation Modal for stopping Leader or breaking Quorum */}
      {confirmStopNode && (
        <div className="fixed inset-0 z-50 bg-black/70 backdrop-blur-xs flex items-center justify-center p-4">
          <div className="w-full max-w-md bg-[#0f172a] border border-amber-500/40 rounded-2xl p-6 shadow-2xl">
            <div className="flex items-center gap-2 text-amber-400 mb-2">
              <AlertTriangle className="w-5 h-5" />
              <h3 className="text-base font-semibold text-slate-100">Confirm Node Shutdown</h3>
            </div>
            <p className="text-xs text-slate-300 leading-relaxed">
              Stopping <span className="font-mono font-semibold">{confirmStopNode}</span> will
              {overview.current_leader === confirmStopNode
                ? ' force a new leader election across surviving nodes'
                : ' drop online nodes below majority quorum (2), halting new writes'}
              . Proceed?
            </p>
            <div className="flex justify-end gap-2 mt-5">
              <button
                onClick={() => setConfirmStopNode(null)}
                className="px-4 py-2 rounded-lg border border-slate-700 text-xs font-medium text-slate-300 hover:bg-slate-800 cursor-pointer"
              >
                Cancel
              </button>
              <button
                onClick={() => {
                  const target = confirmStopNode;
                  setConfirmStopNode(null);
                  void onStopNode(target);
                }}
                className="px-4 py-2 rounded-lg bg-rose-600 hover:bg-rose-500 text-xs font-semibold text-white cursor-pointer"
              >
                Stop Node
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
};
