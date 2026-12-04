import type {
  AiStatusResponse,
  ClusterOverview,
  ElectionResult,
  EventListResponse,
  NodeActionResult,
  NodeId,
  NodeState,
  ObservabilityMetrics,
  PartitionResult,
  RegistryEntry,
  RegistryListResponse,
  ReplicationStatusResponse,
  SecurityWhoAmI,
  WriteOperationResult,
} from './types';

const API_BASE = (import.meta.env.VITE_API_BASE_URL ?? '').replace(/\/$/, '');

let currentApiKey: string =
  (typeof window !== 'undefined' && window.sessionStorage.getItem('qv_api_key')) ||
  'qv-admin-dev-key';

export function getStoredApiKey(): string {
  return currentApiKey;
}

export function setStoredApiKey(key: string): void {
  currentApiKey = key;
  if (typeof window !== 'undefined') {
    window.sessionStorage.setItem('qv_api_key', key);
  }
}

export class ApiError extends Error {
  status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
    this.name = 'ApiError';
  }
}

async function request<T>(
  path: string,
  init?: RequestInit,
  timeoutMs = 12000
): Promise<T> {
  const authHeaders: Record<string, string> = {};
  if (currentApiKey.trim()) {
    authHeaders['X-API-Key'] = currentApiKey.trim();
  }
  const controller = new AbortController();
  const timer = window.setTimeout(() => controller.abort(), timeoutMs);
  let res: Response;
  try {
    res = await fetch(`${API_BASE}${path}`, {
      headers: {
        'Content-Type': 'application/json',
        ...authHeaders,
        ...(init?.headers ?? {}),
      },
      signal: init?.signal ?? controller.signal,
      ...init,
    });
  } catch (err) {
    if ((err as Error)?.name === 'AbortError') {
      throw new ApiError(504, `Request timed out after ${Math.round(timeoutMs / 1000)}s`);
    }
    throw err;
  } finally {
    window.clearTimeout(timer);
  }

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
    request<NodeActionResult>(`/api/nodes/${nodeId}/stop`, { method: 'POST' }, 20000),
  restartNode: (nodeId: NodeId) =>
    request<NodeActionResult>(`/api/nodes/${nodeId}/restart`, { method: 'POST' }, 30000),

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

  configureFaults: (payload: {
    node_id?: NodeId;
    delay_ms?: number;
    packet_loss_pct?: number;
    clear_all?: boolean;
  }) =>
    request<{ updated?: unknown[] }>('/api/cluster/faults', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),

  triggerSnapshot: (nodeId: NodeId) =>
    request<{ created: boolean; snapshot_index: number; snapshot_term: number }>(
      `/api/nodes/${nodeId}/snapshot`,
      { method: 'POST' }
    ),

  getMetrics: () => request<ObservabilityMetrics>('/api/metrics'),
  whoami: () => request<SecurityWhoAmI>('/api/security/whoami'),
  getAiStatus: () => request<AiStatusResponse>('/api/ai/status'),

  streamAiChat: async (
    message: string,
    history: Array<{ role: 'user' | 'assistant'; content: string }>,
    signal?: AbortSignal
  ): Promise<Response> => {
    const authHeaders: Record<string, string> = {
      'Content-Type': 'application/json',
    };
    if (currentApiKey.trim()) {
      authHeaders['X-API-Key'] = currentApiKey.trim();
    }
    const res = await fetch(`${API_BASE}/api/ai/chat`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ message, history }),
      signal,
    });
    if (!res.ok) {
      let detail = `AI request failed with HTTP ${res.status}`;
      try {
        const data = await res.json();
        if (typeof data?.detail === 'string') {
          detail = data.detail;
        }
      } catch {
        // fallback message
      }
      throw new ApiError(res.status, detail);
    }
    return res;
  },

  listRegistry: (search?: string, status?: string) => {
    const params = new URLSearchParams();
    if (search) params.set('search', search);
    if (status && status !== 'all') params.set('status', status);
    const qs = params.toString();
    return request<RegistryListResponse>(`/api/registry${qs ? `?${qs}` : ''}`);
  },

  getRegistryKey: (
    key: string,
    consistency: 'linearizable' | 'local' = 'linearizable',
    nodeId?: NodeId
  ) => {
    const params = new URLSearchParams({ consistency });
    if (nodeId) params.set('node_id', nodeId);
    return request<RegistryEntry>(`/api/registry/${encodeURIComponent(key)}?${params.toString()}`);
  },

  createKey: (payload: {
    key: string;
    value: string;
    target_node_id?: NodeId;
    expected_term?: number;
    idempotency_key?: string;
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
      idempotency_key?: string;
    }
  ) =>
    request<WriteOperationResult>(`/api/registry/${encodeURIComponent(key)}`, {
      method: 'PUT',
      body: JSON.stringify(payload),
    }),

  deleteKey: (
    key: string,
    options?: { target_node_id?: NodeId; expected_term?: number; idempotency_key?: string }
  ) => {
    const params = new URLSearchParams();
    if (options?.target_node_id) params.set('target_node_id', options.target_node_id);
    if (options?.expected_term !== undefined) {
      params.set('expected_term', String(options.expected_term));
    }
    if (options?.idempotency_key) {
      params.set('idempotency_key', options.idempotency_key);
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
