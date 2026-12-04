export type NodeId = 'node-a' | 'node-b' | 'node-c';
export type NodeStatus = 'online' | 'offline';
export type NodeRole = 'leader' | 'follower' | 'candidate';
export type OperationType = 'CREATE' | 'UPDATE' | 'DELETE';

export interface LocalRegistryItem {
  key: string;
  value: string;
  version: number;
  commit_index: number;
  term: number;
  updated_at: string;
  updated_by_node: string;
  is_demo: boolean;
}

export interface NetworkLink {
  source: string;
  target: string;
  connected: boolean;
  active_traffic: boolean;
}

export interface NodeState {
  node_id: NodeId;
  label: string;
  status: NodeStatus;
  role: NodeRole;
  term: number;
  voted_for: string | null;
  last_heartbeat: string | null;
  replication_index: number;
  commit_index: number;
  last_applied: number;
  snapshot_index: number;
  snapshot_term: number;
  has_quorum: boolean;
  is_stale_leader: boolean;
  reachable_nodes: string[];
  connectivity: Record<string, boolean>;
  local_registry: Record<string, LocalRegistryItem>;
  uncommitted_count: number;
  lag: number;
  election_count: number;
  total_rpcs: number;
  failed_rpcs: number;
  avg_rpc_latency_ms: number;
  network_delay_ms: number;
  packet_loss_pct: number;
  next_index: Record<string, number>;
  match_index: Record<string, number>;
}

export interface ClusterOverview {
  cluster_health: 'healthy' | 'recovering' | 'degraded' | 'critical' | 'no_quorum';
  replication_health: 'synced' | 'lagging' | 'degraded' | 'unavailable';
  total_nodes: number;
  healthy_nodes: number;
  failed_nodes: number;
  quorum_size: number;
  has_quorum: boolean;
  current_leader: NodeId | null;
  current_leader_label: string | null;
  current_term: number;
  committed_index: number;
  latest_log_index: number;
  total_keys: number;
  partition_active: boolean;
  links: NetworkLink[];
  nodes: NodeState[];
}

export interface RegistryEntry {
  key: string;
  value: string;
  version: number;
  commit_index: number;
  term: number;
  updated_at: string;
  updated_by_node: string;
  replicated_nodes: string[];
  replication_status: 'fully_replicated' | 'quorum_committed' | 'lagging';
  is_demo: boolean;
}

export interface RegistryListResponse {
  entries: RegistryEntry[];
  total: number;
  committed_index: number;
}

export interface WriteOperationResult {
  success: boolean;
  operation: OperationType;
  key: string;
  value: string | null;
  version: number | null;
  commit_index: number | null;
  log_index: number | null;
  term: number;
  leader_id: string;
  acks: string[];
  quorum_required: number;
  idempotent_replay?: boolean;
  message: string;
  entry: RegistryEntry | null;
}

export interface ObservabilityMetrics {
  cluster_health: string;
  has_quorum: boolean;
  current_leader: NodeId | null;
  current_term: number;
  committed_index: number;
  gateway: {
    total_requests: number;
    failed_requests: number;
    avg_latency_ms: number;
  };
  nodes: Record<
    string,
    {
      online: boolean;
      role?: NodeRole;
      term?: number;
      commit_index?: number;
      last_applied?: number;
      snapshot_index?: number;
      election_count?: number;
      total_rpcs?: number;
      failed_rpcs?: number;
      avg_rpc_latency_ms?: number;
    }
  >;
}

export interface SecurityWhoAmI {
  auth_enabled: boolean;
  auth_require_for_reads: boolean;
  role: 'admin' | 'operator' | 'viewer' | 'anonymous';
  mode: string;
}

export interface AiStatusResponse {
  configured: boolean;
  model: string;
  embedding_model: string;
  indexed_docs: string[];
  indexed_chunks: number;
  rate_limit_rpm: number;
}

export interface AiCitation {
  chunk_id: string;
  source: string;
  section: string;
  score: number;
}

export interface AiChatMessage {
  id: string;
  role: 'user' | 'assistant';
  content: string;
  toolsUsed?: string[];
  citations?: AiCitation[];
  error?: string;
  streaming?: boolean;
}

export interface LogEntry {
  index: number;
  term: number;
  operation: OperationType;
  key: string;
  value: string | null;
  version: number;
  status: 'committed' | 'uncommitted' | 'rolled_back';
  acks: string[];
  leader_id: string;
  timestamp: string;
}

export interface NodeReplicationStatus {
  node_id: NodeId;
  label: string;
  status: NodeStatus;
  role: NodeRole;
  term: number;
  replication_index: number;
  commit_index: number;
  lag: number;
  uncommitted_entries: number;
  synced: boolean;
}

export interface ReplicationStatusResponse {
  committed_index: number;
  latest_log_index: number;
  quorum_size: number;
  has_quorum: boolean;
  current_leader: NodeId | null;
  current_term: number;
  nodes: NodeReplicationStatus[];
  log_entries: LogEntry[];
  uncommitted_entries: LogEntry[];
}

export interface ElectionResult {
  success: boolean;
  elected_leader: NodeId | null;
  elected_leader_label: string | null;
  term: number;
  voters: string[];
  message: string;
}

export interface NodeActionResult {
  success: boolean;
  node_id: NodeId;
  status: NodeStatus;
  role: NodeRole;
  term: number;
  current_leader: NodeId | null;
  synced_entries: number;
  message: string;
}

export interface PartitionResult {
  success: boolean;
  partition_active: boolean;
  links: NetworkLink[];
  current_leader: NodeId | null;
  current_term: number;
  has_quorum: boolean;
  message: string;
}

export interface ClusterEvent {
  id: number;
  timestamp: string;
  category: string;
  node_id: string | null;
  description: string;
  operation: string | null;
  index: number | null;
  term: number | null;
  success: boolean;
}

export interface EventListResponse {
  events: ClusterEvent[];
  total: number;
}

export interface FullClusterPayload {
  type: 'snapshot' | 'state_update' | 'heartbeat';
  overview: ClusterOverview;
  registry: RegistryListResponse;
  replication: ReplicationStatusResponse;
  events: EventListResponse;
}
