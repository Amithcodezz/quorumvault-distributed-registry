import type {
  ClusterOverview,
  ElectionResult,
  EventListResponse,
  NodeActionResult,
  NodeId,
  NodeState,
  PartitionResult,
  RegistryEntry,
  RegistryListResponse,
  ReplicationStatusResponse,
  WriteOperationResult,
} from './types';

const API_BASE = (import.meta.env.VITE_API_BASE_URL ?? '').replace(/\/$/, '');

export class ApiError extends Error {
  status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
    this.name = 'ApiError';
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${API_BASE}${path}`, {
    headers: {
      'Content-Type': 'application/json',
      ...(init?.headers ?? {}),
    },
    ...init,
  });

  if (!res.ok) {
    let detail = `Request failed with HTTP ${res.status}`;
    try {
      const data = await res.json();
      if (typeof data?.detail === 'string') {
        detail = data.detail;
      } else if (Array.isArray(data?.detail)) {
        detail = data.detail.map((d: { msg?: string }) => d.msg ?? JSON.stringify(d)).join('; ');
      }
    } catch {
      // keep fallback message
    }
    throw new ApiError(res.status, detail);
  }

  return (await res.json()) as T;
}

export const api = {
  getOverview: () => request<ClusterOverview>('/api/cluster/overview'),
  getNodes: () => request<NodeState[]>('/api/nodes'),
  getNode: (nodeId: NodeId) => request<NodeState>(`/api/nodes/${nodeId}`),

  stopNode: (nodeId: NodeId) =>
    request<NodeActionResult>(`/api/nodes/${nodeId}/stop`, { method: 'POST' }),
  restartNode: (nodeId: NodeId) =>
    request<NodeActionResult>(`/api/nodes/${nodeId}/restart`, { method: 'POST' }),

  triggerElection: (candidateNodeId?: NodeId) =>
    request<ElectionResult>('/api/cluster/election', {
      method: 'POST',
      body: JSON.stringify(candidateNodeId ? { candidate_node_id: candidateNodeId } : {}),
    }),

  createPartition: (payload: { isolate_node_id?: NodeId; blocked_links?: [NodeId, NodeId][] }) =>
    request<PartitionResult>('/api/cluster/partition', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),

  healPartitions: () =>
    request<PartitionResult>('/api/cluster/heal', { method: 'POST' }),

  listRegistry: (search?: string, status?: string) => {
    const params = new URLSearchParams();
    if (search) params.set('search', search);
    if (status && status !== 'all') params.set('status', status);
    const qs = params.toString();
    return request<RegistryListResponse>(`/api/registry${qs ? `?${qs}` : ''}`);
  },

  getRegistryKey: (key: string) =>
    request<RegistryEntry>(`/api/registry/${encodeURIComponent(key)}`),

  createKey: (payload: {
    key: string;
    value: string;
    target_node_id?: NodeId;
    expected_term?: number;
  }) =>
    request<WriteOperationResult>('/api/registry', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),

  updateKey: (
    key: string,
    payload: {
      value: string;
      expected_version?: number;
      target_node_id?: NodeId;
      expected_term?: number;
    }
  ) =>
    request<WriteOperationResult>(`/api/registry/${encodeURIComponent(key)}`, {
      method: 'PUT',
      body: JSON.stringify(payload),
    }),

  deleteKey: (
    key: string,
    options?: { target_node_id?: NodeId; expected_term?: number }
  ) => {
    const params = new URLSearchParams();
    if (options?.target_node_id) params.set('target_node_id', options.target_node_id);
    if (options?.expected_term !== undefined) {
      params.set('expected_term', String(options.expected_term));
    }
    const qs = params.toString();
    return request<WriteOperationResult>(
      `/api/registry/${encodeURIComponent(key)}${qs ? `?${qs}` : ''}`,
      { method: 'DELETE' }
    );
  },

  getReplication: () => request<ReplicationStatusResponse>('/api/replication'),
  getEvents: (limit = 100, category?: string, nodeId?: string) => {
    const params = new URLSearchParams({ limit: String(limit) });
    if (category && category !== 'all') params.set('category', category);
    if (nodeId && nodeId !== 'all') params.set('node_id', nodeId);
    return request<EventListResponse>(`/api/events?${params.toString()}`);
  },
};

export function getWebSocketUrl(): string {
  const envWs = import.meta.env.VITE_WS_URL;
  if (envWs) return envWs;
  if (API_BASE) {
    return `${API_BASE.replace(/^http/, 'ws')}/ws`;
  }
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  return `${protocol}//${window.location.host}/ws`;
}
