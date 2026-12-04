# API Contract — QuorumVault Distributed Registry Simulator

Base URL (local development): `http://localhost:8000`  
WebSocket URL (local development): `ws://localhost:8000/ws`

All JSON error responses use standard FastAPI structure:

```json
{
  "detail": "Human-readable explanation of the error or consensus rejection",
  "status_code": 409
}
```

HTTP Status Codes used:
- `200 OK` — Successful read, update, delete, election, node action, or partition action
- `201 Created` — Successful registry key creation committed across quorum
- `400 Bad Request` — Invalid link pair or malformed partition parameters
- `401 Unauthorized` — Missing/invalid `X-API-Key` or `Bearer` token, or expired/missing Raft HMAC header
- `403 Forbidden` — Insufficient RBAC role (`viewer` / `operator` / `admin`) or invalid Raft HMAC signature
- `404 Not Found` — Unknown node ID or non-existent registry key
- `409 Conflict` — Consensus/validation rejection (stale leader, stale term, follower write attempt, duplicate key, version mismatch, already stopped/online node, invalid election candidate)
- `422 Unprocessable Entity` — Pydantic request schema validation error
- `429 Too Many Requests` — Rate limit exceeded (`Retry-After` header included)
- `501 Not Implemented` — Process stop/restart requested on externally orchestrated Docker nodes
- `503 Service Unavailable` — Quorum unavailable (fewer than 2 reachable online nodes) or target node offline

## Authentication & RBAC Headers
- Client mutations require `X-API-Key: <token>` or `Authorization: Bearer <token>` when `AUTH_ENABLED=true`:
  - `viewer`: read endpoints (`GET`)
  - `operator`: Registry CRUD (`POST`/`PUT`/`DELETE /api/registry`) + elections
  - `admin`: Node stop/restart, partitions, healing, fault injection, snapshots
- Inter-node Raft RPCs (`/internal/raft/*` and `/node/client/*`) require `X-Raft-Node`, `X-Raft-Timestamp`, and `X-Raft-Signature` (HMAC-SHA256).

---

## 1. Health Endpoint

### `GET /api/health`
Returns service and cluster quorum summary.

**Response `200 OK`:**
```json
{
  "status": "ok",
  "service": "QuorumVault Registry Simulator",
  "cluster_health": "healthy",
  "has_quorum": true,
  "current_leader": "node-a",
  "current_term": 1
}
```

---

## 2. Cluster & Node Management

### `GET /api/cluster/overview`
Returns full cluster health, active leader, term, committed index, mesh link states, and all 3 node states.

**Response `200 OK`:**
```json
{
  "cluster_health": "healthy",
  "replication_health": "synced",
  "total_nodes": 3,
  "healthy_nodes": 3,
  "failed_nodes": 0,
  "quorum_size": 2,
  "has_quorum": true,
  "current_leader": "node-a",
  "current_leader_label": "Node A",
  "current_term": 1,
  "committed_index": 5,
  "latest_log_index": 5,
  "total_keys": 5,
  "partition_active": false,
  "links": [
    { "source": "node-a", "target": "node-b", "connected": true, "active_traffic": false },
    { "source": "node-a", "target": "node-c", "connected": true, "active_traffic": false },
    { "source": "node-b", "target": "node-c", "connected": true, "active_traffic": false }
  ],
  "nodes": [
    {
      "node_id": "node-a",
      "label": "Node A",
      "status": "online",
      "role": "leader",
      "term": 1,
      "last_heartbeat": "2026-12-04T09:00:00+00:00",
      "replication_index": 5,
      "commit_index": 5,
      "has_quorum": true,
      "is_stale_leader": false,
      "reachable_nodes": ["node-a", "node-b", "node-c"],
      "connectivity": { "node-b": true, "node-c": true },
      "local_registry": {},
      "uncommitted_count": 0,
      "lag": 0
    }
  ]
}
```

### `GET /api/nodes`
Returns an array of all 3 `NodeState` objects.

### `GET /api/nodes/{node_id}`
Returns detailed `NodeState` for `node-a`, `node-b`, or `node-c` (including its `local_registry`).  
**Errors:** `404` if `node_id` is invalid.

### `POST /api/nodes/{node_id}/stop`
Simulates crash/shutdown of `node_id`. Marks node `offline`, clears heartbeat, and triggers leader election if the stopped node was the active leader.

**Response `200 OK`:**
```json
{
  "success": true,
  "node_id": "node-a",
  "status": "offline",
  "role": "follower",
  "term": 1,
  "current_leader": "node-b",
  "synced_entries": 0,
  "message": "Node A stopped. Node B elected leader for Term 2..."
}
```
**Errors:** `404` unknown node; `409` node already offline.

### `POST /api/nodes/{node_id}/restart`
Restarts an offline node. The recovered node rejoins as a `follower` (never automatically steals leadership) and synchronizes missing committed entries if connected to a quorum leader.

**Response `200 OK`:**
```json
{
  "success": true,
  "node_id": "node-a",
  "status": "online",
  "role": "follower",
  "term": 2,
  "current_leader": "node-b",
  "synced_entries": 1,
  "message": "Node A restarted. Synchronized 1 committed entries from Node B."
}
```
**Errors:** `404` unknown node; `409` node already online.

---

## 3. Leader Election & Network Partitions

### `POST /api/cluster/election`
Triggers a cluster election (automatic or nominating a specific candidate).

**Request Body (optional):**
```json
{
  "candidate_node_id": "node-b"
}
```

**Response `200 OK`:**
```json
{
  "success": true,
  "elected_leader": "node-b",
  "elected_leader_label": "Node B",
  "term": 2,
  "voters": ["node-b", "node-c"],
  "message": "Node B elected leader for Term 2..."
}
```
**Errors:** `409` if candidate is offline, lacks quorum (`< 2` reachable online nodes), or lags behind reachable peers' commit index.

### `POST /api/cluster/partition`
Creates a network partition by isolating a node or severing specific node pairs. If the current leader loses quorum, surviving majority partitions automatically hold an election.

**Request Body:**
```json
{
  "isolate_node_id": "node-a",
  "blocked_links": [["node-a", "node-b"], ["node-a", "node-c"]]
}
```
*(Provide either `isolate_node_id` or `blocked_links`.)*

**Response `200 OK`:**
```json
{
  "success": true,
  "partition_active": true,
  "links": [...],
  "current_leader": "node-b",
  "current_term": 2,
  "has_quorum": true,
  "message": "Partition applied (isolated Node A)..."
}
```

### `POST /api/cluster/heal`
Restores all network links, rolls back any uncommitted minority entries, and synchronizes all lagging nodes to the authoritative committed index.

**Response `200 OK`:** `PartitionResult` JSON.

---

## 4. Replicated Key-Value Registry CRUD

### `GET /api/registry`
Lists committed registry entries. Supports optional query params:
- `search` — Case-insensitive substring match on `key` or `value`
- `status` — `all` | `fully_replicated` | `quorum_committed` | `lagging`

**Response `200 OK`:**
```json
{
  "entries": [
    {
      "key": "service.auth.url",
      "value": "https://auth.internal.cloud:8443/v2",
      "version": 1,
      "commit_index": 1,
      "term": 1,
      "updated_at": "2026-12-04T09:00:00+00:00",
      "updated_by_node": "node-a",
      "replicated_nodes": ["node-a", "node-b", "node-c"],
      "replication_status": "fully_replicated",
      "is_demo": true
    }
  ],
  "total": 5,
  "committed_index": 5
}
```

### `GET /api/health/live`
Liveness probe (`{"status": "alive", "mode": "distributed"}`).

### `GET /api/health/ready`
Readiness probe (`{"status": "ready" | "degraded", "has_quorum": true, "healthy_nodes": 3, "current_leader": "node-a"}`).

### `GET /api/metrics`
Returns gateway request latency/error counts and per-node Raft metrics (`term`, `role`, `commit_index`, `last_applied`, `snapshot_index`, `election_count`, `total_rpcs`, `failed_rpcs`, `avg_rpc_latency_ms`).

### `GET /api/ai/status`
Returns Gemini AI Operations Assistant readiness (`configured`, `model`, `embedding_model`, `indexed_docs`, `indexed_chunks`, `rate_limit_rpm`). Never exposes `GEMINI_API_KEY`.

### `POST /api/ai/chat` *(Viewer+)*
Streams real-time Server-Sent Events (`text/event-stream`) from Gemini (`gemini-2.5-flash`) using read-only live cluster tools and RAG documentation retrieval (`README.md`, `ARCHITECTURE.md`, `CONSENSUS.md`, `SECURITY.md`, `DEPLOYMENT.md`, `FAILURE_SCENARIOS.md`, `API_CONTRACT.md`).

**Request Body:**
```json
{
  "message": "Why is node-b currently the leader?",
  "history": [{ "role": "user", "content": "..." }, { "role": "assistant", "content": "..." }]
}
```

**SSE Event Frames:**
- `data: {"type": "tool_call", "tool": "get_cluster_overview", "args": {}}`
- `data: {"type": "citations", "sources": [{"chunk_id": "...", "source": "CONSENSUS.md", "section": "...", "score": 0.91}]}`
- `data: {"type": "delta", "text": "..."}`
- `data: {"type": "done", "tools_used": [...], "citations": [...]}`
- `data: {"type": "error", "detail": "..."}`

**Errors:** `401` (unauthenticated), `429` (AI rate limit exceeded), `503` (`GEMINI_API_KEY` not configured on backend).

### `GET /api/security/whoami`
Returns resolved RBAC role (`admin | operator | viewer | anonymous`) and auth enforcement flags without revealing keys.

### `POST /api/nodes/{node_id}/snapshot` *(Admin)*
Triggers immediate Raft log compaction & atomic snapshot creation on `node_id`.

### `POST /api/cluster/faults` *(Admin)*
Injects real inter-node RPC delay (`delay_ms`) and packet loss (`packet_loss_pct`) across target `node_id` (or all nodes), or clears faults with `clear_all: true`.

### `GET /api/registry/{key}`
Returns a single committed `RegistryEntryResponse` or `404` if absent.
**Query Params:** `consistency=linearizable|local` (default `linearizable`), `node_id` (optional target for `local` read).

### `POST /api/registry` *(Operator)*
Creates a new key via the leader and replicates across quorum (`>= 2` ACKs). Supports optional `idempotency_key`, `target_node_id`, and `expected_term`.

**Request Body:**
```json
{
  "key": "routing.canary.weight",
  "value": "25%",
  "target_node_id": "node-a",
  "expected_term": 1
}
```
*(Both `target_node_id` and `expected_term` are optional and allow testing stale-leader/follower rejection.)*

**Response `201 Created`:**
```json
{
  "success": true,
  "operation": "CREATE",
  "key": "routing.canary.weight",
  "value": "25%",
  "version": 1,
  "commit_index": 6,
  "log_index": 6,
  "term": 1,
  "leader_id": "node-a",
  "acks": ["node-a", "node-b", "node-c"],
  "quorum_required": 2,
  "message": "CREATE 'routing.canary.weight' committed at index 6 with 3/3 ACKs.",
  "entry": { ... }
}
```
**Errors:** `409` (duplicate key, follower target, stale leader, stale term), `503` (node offline, no quorum).

### `PUT /api/registry/{key}`
Updates an existing key via the leader with optional optimistic `expected_version`.

**Request Body:**
```json
{
  "value": "50%",
  "expected_version": 1,
  "target_node_id": null,
  "expected_term": null
}
```
**Response `200 OK`:** `WriteOperationResult`.  
**Errors:** `404` (missing key), `409` (version conflict, follower, stale leader/term), `503` (no quorum).

### `DELETE /api/registry/{key}`
Deletes an existing key via the leader and commits deletion across quorum.

**Query Params (optional):** `target_node_id`, `expected_term`  
**Response `200 OK`:** `WriteOperationResult` (`value: null`).

---

## 5. Replication & Event History

### `GET /api/replication`
Returns per-node replication index, commit index, lag, `current_term`, uncommitted entries, and the distributed write log (up to latest 100 entries).

### `GET /api/events`
Returns backend audit events in reverse chronological order.
**Query Params:**
- `limit` (default `100`, range `1..500`)
- `category` (optional event category filter)
- `node_id` (optional node ID filter)

---

## 6. WebSocket Protocol (`/ws`)

Connect to `ws://<host>/ws`.

- **Server -> Client on connect:**
  ```json
  {
    "type": "snapshot",
    "overview": { ... },
    "registry": { ... },
    "replication": { ... },
    "events": { ... }
  }
  ```
- **Server -> Client on every cluster state mutation:** `"type": "state_update"` with the same full payload.
- **Server -> Client on periodic heartbeat:** `"type": "heartbeat"` with the same full payload.
- **Client -> Server keepalive:** Send text `"ping"` -> Server replies `{"type": "pong"}`.

---

## 7. Environment Variables

### Backend (`backend/.env`)
| Variable | Default | Description |
| --- | --- | --- |
| `APP_NAME` | `QuorumVault Distributed Configuration Registry` | API title |
| `APP_ENV` | `development` | Environment label (`production` enforces non-default secrets) |
| `CLUSTER_MODE` | `distributed` | `distributed` (3 independent Raft HTTP nodes) or `embedded` |
| `SUPERVISE_LOCAL_NODES` | `true` | Auto-spawn local node subprocesses (`false` for Docker Compose) |
| `NODE_URLS` | `node-a=http://127.0.0.1:8001,...` | Comma-separated node base URLs |
| `DATA_DIR` | `./data` | Root directory for per-node `raft.wal`, snapshots, and `node_state.db` |
| `ELECTION_TIMEOUT_MIN_MS` | `1400` | Minimum randomized Raft election timeout |
| `ELECTION_TIMEOUT_MAX_MS` | `2400` | Maximum randomized Raft election timeout |
| `RAFT_HEARTBEAT_INTERVAL_MS` | `350` | Leader AppendEntries heartbeat cadence |
| `SNAPSHOT_THRESHOLD` | `40` | Log entries threshold triggering automatic compaction |
| `AUTH_ENABLED` | `true` | Enable RBAC API key enforcement |
| `ADMIN_API_KEY` | `qv-admin-dev-key` | Admin role key (override in production) |
| `OPERATOR_API_KEY` | `qv-operator-dev-key` | Operator role key (override in production) |
| `VIEWER_API_KEY` | `qv-viewer-dev-key` | Viewer role key (override in production) |
| `CLUSTER_INTERNAL_SECRET` | `qv-internal-raft-dev-secret` | HMAC-SHA256 secret signing inter-node Raft RPCs |
| `RATE_LIMIT_RPM` | `600` | Sliding-window requests per minute limit per IP |
| `GEMINI_API_KEY` | `""` | Google Gemini API key (backend-only; enables AI Operations Assistant) |
| `GEMINI_MODEL` | `gemini-2.5-flash` | Gemini model used for streaming chat & tool calling |
| `GEMINI_EMBEDDING_MODEL` | `gemini-embedding-001` | Gemini embedding model used for documentation RAG |
| `AI_TIMEOUT_SECONDS` | `45.0` | Timeout per AI chat request |
| `AI_RATE_LIMIT_RPM` | `30` | Sliding-window RPM limit for `/api/ai/chat` |
| `CORS_ORIGINS` | `http://localhost:5173,http://127.0.0.1:5173` | Comma-separated allowed origins |
| `SEED_DEMO_DATA` | `true` | Seeds 5 sample config keys on fresh cluster |

### Frontend (`frontend/.env`)
| Variable | Default | Description |
| --- | --- | --- |
| `VITE_API_BASE_URL` | `""` (uses Vite proxy in dev) | Backend HTTP base URL in production |
| `VITE_WS_URL` | auto-derived from `VITE_API_BASE_URL` or host | Backend WebSocket URL |
