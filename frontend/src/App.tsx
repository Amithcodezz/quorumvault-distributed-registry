import React, { useState } from 'react';
import {
  Activity,
  AlertCircle,
  CheckCircle2,
  Crown,
  Database,
  GitFork,
  Layers,
  LayoutDashboard,
  Menu,
  Radio,
  RefreshCw,
  Server,
  ShieldAlert,
  ShieldCheck,
  X,
} from 'lucide-react';
import { api, ApiError } from './api';
import { ActivityTimeline } from './components/ActivityTimeline';
import { ClusterTopology } from './components/ClusterTopology';
import { FailureSimulatorView } from './components/FailureSimulatorView';
import { RegistryView } from './components/RegistryView';
import { ReplicationView } from './components/ReplicationView';
import { ClusterHealthBadge, ReplicationHealthBadge } from './components/StatusBadges';
import { useClusterSocket } from './hooks/useClusterSocket';
import type { NodeId } from './types';

type NavSection =
  | 'overview'
  | 'topology'
  | 'registry'
  | 'replication'
  | 'simulator'
  | 'events';

interface NavItem {
  id: NavSection;
  label: string;
  icon: React.ReactNode;
}

const NAV_ITEMS: NavItem[] = [
  { id: 'overview', label: 'Overview', icon: <LayoutDashboard className="w-4 h-4" /> },
  { id: 'topology', label: 'Cluster Topology', icon: <GitFork className="w-4 h-4" /> },
  { id: 'registry', label: 'Registry', icon: <Database className="w-4 h-4" /> },
  { id: 'replication', label: 'Replication', icon: <Layers className="w-4 h-4" /> },
  { id: 'simulator', label: 'Failure Simulation', icon: <ShieldAlert className="w-4 h-4" /> },
  { id: 'events', label: 'Event History', icon: <Activity className="w-4 h-4" /> },
];

export function App() {
  const {
    overview,
    registry,
    replication,
    events,
    connectionState,
    error: socketError,
    refreshNow,
  } = useClusterSocket();

  const [activeNav, setActiveNav] = useState<NavSection>('overview');
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);
  const [selectedNodeId, setSelectedNodeId] = useState<NodeId | null>(null);
  const [busyAction, setBusyAction] = useState<string | null>(null);
  const [banner, setBanner] = useState<{ text: string; isError: boolean } | null>(null);

  const showFeedback = (text: string, isError = false) => {
    setBanner({ text, isError });
  };

  const runClusterAction = async (label: string, fn: () => Promise<{ message: string }>) => {
    setBusyAction(label);
    try {
      const res = await fn();
      showFeedback(res.message, false);
    } catch (err) {
      const msg = err instanceof ApiError ? err.message : `${label} failed`;
      showFeedback(msg, true);
    } finally {
      setBusyAction(null);
    }
  };

  const handleStopNode = (id: NodeId) =>
    runClusterAction(`stop-${id}`, () => api.stopNode(id));

  const handleRestartNode = (id: NodeId) =>
    runClusterAction(`restart-${id}`, () => api.restartNode(id));

  const handleIsolateNode = (id: NodeId) =>
    runClusterAction(`isolate-${id}`, () => api.createPartition({ isolate_node_id: id }));

  const handleHealPartitions = () =>
    runClusterAction('heal', () => api.healPartitions());

  const handleTriggerElection = (candidate?: NodeId) =>
    runClusterAction('election', () => api.triggerElection(candidate));

  const connectionBadge = () => {
    if (connectionState === 'connected') {
      return (
        <span className="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-full text-xs font-medium bg-emerald-500/10 text-emerald-400 border border-emerald-500/30">
          <span className="w-2 h-2 rounded-full bg-emerald-400 animate-pulse" />
          Live WS
        </span>
      );
    }
    if (connectionState === 'connecting' || connectionState === 'reconnecting') {
      return (
        <span className="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-full text-xs font-medium bg-amber-500/10 text-amber-300 border border-amber-500/30">
          <Radio className="w-3.5 h-3.5 animate-spin" />
          {connectionState === 'connecting' ? 'Connecting' : 'Reconnecting'}
        </span>
      );
    }
    return (
      <span className="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-full text-xs font-medium bg-rose-500/15 text-rose-300 border border-rose-500/40">
        Disconnected
      </span>
    );
  };

  return (
    <div className="min-h-screen bg-[#070b14] text-slate-100 flex flex-col">
      {/* Top Navigation */}
      <header className="sticky top-0 z-30 h-16 bg-[#0a0f1d]/95 backdrop-blur-md border-b border-slate-800/80 px-4 lg:px-6 flex items-center justify-between gap-3">
        <div className="flex items-center gap-3">
          <button
            onClick={() => setMobileMenuOpen((v) => !v)}
            className="lg:hidden p-2 rounded-lg text-slate-400 hover:text-slate-100 hover:bg-slate-800 cursor-pointer"
            aria-label="Toggle navigation menu"
          >
            {mobileMenuOpen ? <X className="w-5 h-5" /> : <Menu className="w-5 h-5" />}
          </button>

          <div className="flex items-center gap-2.5">
            <div className="w-9 h-9 rounded-xl bg-gradient-to-br from-indigo-500 to-cyan-500 flex items-center justify-center shadow-lg shadow-indigo-950/60">
              <ShieldCheck className="w-5 h-5 text-white" />
            </div>
            <div>
              <div className="text-sm font-bold tracking-tight text-slate-100 leading-none">
                QuorumVault
              </div>
              <div className="text-[11px] text-slate-400 mt-0.5 hidden sm:block">
                Distributed Config &amp; Registry Console
              </div>
            </div>
          </div>
        </div>

        {/* Live Telemetry Header Pills */}
        <div className="flex flex-wrap items-center gap-2 sm:gap-3">
          {overview && (
            <>
              <div className="hidden md:block">
                <ClusterHealthBadge health={overview.cluster_health} />
              </div>
              <div className="px-2.5 py-1 rounded-lg bg-[#0f172a] border border-slate-800 text-xs flex items-center gap-1.5">
                <Crown className="w-3.5 h-3.5 text-amber-400" />
                <span className="text-slate-400 hidden sm:inline">Leader:</span>
                <span
                  className={`font-mono font-semibold ${
                    overview.current_leader_label ? 'text-slate-100' : 'text-rose-400'
                  }`}
                >
                  {overview.current_leader_label ?? 'No Quorum'}
                </span>
              </div>
              <div className="px-2.5 py-1 rounded-lg bg-[#0f172a] border border-slate-800 text-xs font-mono">
                <span className="text-slate-400">Term </span>
                <span className="font-semibold text-indigo-300">#{overview.current_term}</span>
              </div>
            </>
          )}
          {connectionBadge()}
        </div>
      </header>

      <div className="flex flex-1 relative">
        {/* Sidebar (Desktop + Mobile Drawer) */}
        <aside
          className={`${
            mobileMenuOpen ? 'translate-x-0' : '-translate-x-full lg:translate-x-0'
          } fixed lg:sticky top-16 left-0 z-20 w-60 h-[calc(100vh-4rem)] bg-[#090e1a] border-r border-slate-800/80 p-3.5 flex flex-col justify-between transition-transform duration-200`}
        >
          <nav className="space-y-1">
            {NAV_ITEMS.map((item) => {
              const active = activeNav === item.id;
              return (
                <button
                  key={item.id}
                  onClick={() => {
                    setActiveNav(item.id);
                    setMobileMenuOpen(false);
                  }}
                  className={`w-full flex items-center gap-3 px-3 py-2.5 rounded-xl text-xs font-medium transition cursor-pointer ${
                    active
                      ? 'bg-indigo-600/15 text-indigo-300 border border-indigo-500/30 shadow-sm'
                      : 'text-slate-400 hover:text-slate-100 hover:bg-slate-800/50 border border-transparent'
                  }`}
                >
                  {item.icon}
                  <span>{item.label}</span>
                  {item.id === 'registry' && (
                    <span className="ml-auto font-mono text-[10px] px-1.5 py-0.5 rounded bg-slate-800 text-slate-300">
                      {registry.length}
                    </span>
                  )}
                  {item.id === 'simulator' && overview?.partition_active && (
                    <span className="ml-auto w-2 h-2 rounded-full bg-rose-500 animate-pulse" />
                  )}
                </button>
              );
            })}
          </nav>

          {/* Bottom Cluster Quorum Summary Card */}
          {overview && (
            <div className="p-3.5 rounded-xl bg-[#0d1322] border border-slate-800/90 text-xs space-y-2">
              <div className="flex items-center justify-between text-slate-400">
                <span>Consensus Quorum</span>
                <span className="font-mono text-slate-200">
                  {overview.healthy_nodes}/{overview.total_nodes}
                </span>
              </div>
              <div className="flex items-center justify-between text-slate-400">
                <span>Commit Index</span>
                <span className="font-mono text-indigo-300">#{overview.committed_index}</span>
              </div>
              <button
                onClick={() => void refreshNow()}
                className="w-full mt-1 py-1.5 rounded-lg bg-slate-800/80 hover:bg-slate-800 text-slate-300 text-[11px] font-medium flex items-center justify-center gap-1.5 cursor-pointer"
              >
                <RefreshCw className="w-3 h-3" />
                Sync Snapshot
              </button>
            </div>
          )}
        </aside>

        {/* Main Workspace */}
        <main className="flex-1 min-w-0 p-4 lg:p-6 space-y-5">
          {/* Action Result / Backend Error Banner */}
          {(banner || socketError) && (
            <div
              className={`p-3.5 rounded-xl border text-xs flex items-center justify-between gap-3 ${
                banner?.isError || socketError
                  ? 'bg-rose-500/15 border-rose-500/40 text-rose-200'
                  : 'bg-emerald-500/10 border-emerald-500/35 text-emerald-200'
              }`}
            >
              <div className="flex items-center gap-2.5">
                {banner?.isError || socketError ? (
                  <AlertCircle className="w-4 h-4 shrink-0 text-rose-400" />
                ) : (
                  <CheckCircle2 className="w-4 h-4 shrink-0 text-emerald-400" />
                )}
                <span>{banner?.text ?? socketError}</span>
              </div>
              {banner && (
                <button
                  onClick={() => setBanner(null)}
                  className="p-1 rounded hover:bg-white/10 cursor-pointer"
                  aria-label="Dismiss notification"
                >
                  <X className="w-3.5 h-3.5" />
                </button>
              )}
            </div>
          )}

          {!overview || !replication ? (
            <div className="bg-[#0d1322] border border-slate-800 rounded-xl p-12 text-center">
              <RefreshCw className="w-6 h-6 text-indigo-400 animate-spin mx-auto mb-3" />
              <div className="text-sm font-medium text-slate-200">
                Connecting to Distributed Registry Backend...
              </div>
              <div className="text-xs text-slate-400 mt-1">
                Fetching authoritative cluster state over REST &amp; WebSocket.
              </div>
            </div>
          ) : (
            <>
              {/* OVERVIEW TAB */}
              {activeNav === 'overview' && (
                <div className="space-y-5">
                  {/* Dynamic Overview Metrics Grid */}
                  <div className="grid grid-cols-2 md:grid-cols-4 xl:grid-cols-7 gap-3">
                    <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-3.5">
                      <div className="text-[11px] text-slate-400 flex items-center gap-1.5">
                        <Server className="w-3.5 h-3.5 text-slate-400" /> Total Nodes
                      </div>
                      <div className="text-xl font-mono font-bold text-slate-100 mt-1.5">
                        {overview.total_nodes}
                      </div>
                    </div>
                    <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-3.5">
                      <div className="text-[11px] text-slate-400">Healthy Nodes</div>
                      <div className="text-xl font-mono font-bold text-emerald-400 mt-1.5">
                        {overview.healthy_nodes}
                      </div>
                    </div>
                    <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-3.5">
                      <div className="text-[11px] text-slate-400">Failed Nodes</div>
                      <div
                        className={`text-xl font-mono font-bold mt-1.5 ${
                          overview.failed_nodes > 0 ? 'text-rose-400' : 'text-slate-300'
                        }`}
                      >
                        {overview.failed_nodes}
                      </div>
                    </div>
                    <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-3.5">
                      <div className="text-[11px] text-slate-400">Current Leader</div>
                      <div
                        className={`text-base font-mono font-bold mt-2 truncate ${
                          overview.current_leader_label ? 'text-indigo-300' : 'text-rose-400'
                        }`}
                      >
                        {overview.current_leader_label ?? 'No Quorum'}
                      </div>
                    </div>
                    <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-3.5">
                      <div className="text-[11px] text-slate-400">Committed Index</div>
                      <div className="text-xl font-mono font-bold text-slate-100 mt-1.5">
                        #{overview.committed_index}
                      </div>
                    </div>
                    <div className="bg-[#0d1322] border border-slate-800/90 rounded-xl p-3.5 col-span-2 md:col-span-2 xl:col-span-2 flex flex-col justify-between">
                      <div className="text-[11px] text-slate-400">Cluster &amp; Replication Health</div>
                      <div className="flex flex-wrap items-center gap-2 mt-1.5">
                        <ClusterHealthBadge health={overview.cluster_health} />
                        <ReplicationHealthBadge health={overview.replication_health} />
                      </div>
                    </div>
                  </div>

                  {/* Interactive Topology */}
                  <ClusterTopology
                    overview={overview}
                    selectedNodeId={selectedNodeId}
                    onSelectNode={setSelectedNodeId}
                    onStopNode={handleStopNode}
                    onRestartNode={handleRestartNode}
                    onIsolateNode={handleIsolateNode}
                    onHealPartitions={handleHealPartitions}
                    onElectNode={handleTriggerElection}
                    busyAction={busyAction}
                  />

                  {/* Bottom Split: Quick Registry + Recent Events */}
                  <div className="grid grid-cols-1 xl:grid-cols-12 gap-5">
                    <div className="xl:col-span-7">
                      <RegistryView
                        overview={overview}
                        entries={registry}
                        onOperationComplete={showFeedback}
                      />
                    </div>
                    <div className="xl:col-span-5">
                      <ActivityTimeline events={events} compact />
                    </div>
                  </div>
                </div>
              )}

              {/* TOPOLOGY TAB */}
              {activeNav === 'topology' && (
                <ClusterTopology
                  overview={overview}
                  selectedNodeId={selectedNodeId}
                  onSelectNode={setSelectedNodeId}
                  onStopNode={handleStopNode}
                  onRestartNode={handleRestartNode}
                  onIsolateNode={handleIsolateNode}
                  onHealPartitions={handleHealPartitions}
                  onElectNode={handleTriggerElection}
                  busyAction={busyAction}
                />
              )}

              {/* REGISTRY TAB */}
              {activeNav === 'registry' && (
                <RegistryView
                  overview={overview}
                  entries={registry}
                  onOperationComplete={showFeedback}
                />
              )}

              {/* REPLICATION TAB */}
              {activeNav === 'replication' && <ReplicationView replication={replication} />}

              {/* FAILURE SIMULATOR TAB */}
              {activeNav === 'simulator' && (
                <FailureSimulatorView
                  overview={overview}
                  onStopNode={handleStopNode}
                  onRestartNode={handleRestartNode}
                  onIsolateNode={handleIsolateNode}
                  onHealPartitions={handleHealPartitions}
                  onTriggerElection={handleTriggerElection}
                  onActionFeedback={showFeedback}
                  busyAction={busyAction}
                />
              )}

              {/* EVENT HISTORY TAB */}
              {activeNav === 'events' && <ActivityTimeline events={events} />}
            </>
          )}
        </main>
      </div>
    </div>
  );
}

export default App;
