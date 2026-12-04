# QuorumVault — Fault-Tolerant Distributed Configuration & Registry Service

A full-stack distributed key-value configuration registry simulator built with **Python + FastAPI + WebSockets + SQLite** and **React + TypeScript + Vite + Tailwind CSS + Recharts**. Every metric, topology link, term, commit index, and audit event on the dashboard originates directly from authoritative backend cluster state.

---

## Problem Statement

Modern cloud platforms, telecom core networks, and banking microservices rely on a central configuration and service-discovery registry to track active servers, feature flags, and routing rules. Every dependent service requires consistent, up-to-date state even when individual server nodes crash or network links fail.

### Why This Problem Matters
During hardware crashes or network partitions, naive clusters either become completely unavailable—taking down dependent services—or allow split-brain conditions where disconnected nodes accept conflicting updates and corrupt critical routing tables. Engineers also need real-time visibility into leadership transitions, quorum decisions, uncommitted entries, and recovery synchronization when nodes rejoin.

---

## Key Features

- **3-Node Cluster Engine (`node-a`, `node-b`, `node-c`)**: Independent online/offline status, leader/follower role, term/epoch, heartbeat timestamp, replication index, commit index, link connectivity matrix, local write log, and per-node local KV store.
- **Deterministic Leader Election**: Majority quorum (`2 of 3` nodes) required to elect a leader and commit writes. Outdated candidates lagging behind peers cannot win elections, and recovered nodes rejoin strictly as followers.
- **Quorum-Based Replication & Rollback**: Writes enter via a valid active leader, append as `uncommitted`, replicate to connected followers, and commit only when `>= 2` ACKs are received. Uncommitted entries are isolated from registry reads and rolled back upon reconciliation.
- **Split-Brain & Stale Leader Rejection**: Isolating the active leader triggers a new election (`Term + 1`) in the surviving majority partition while rejecting any writes routed to the isolated stale leader (`409` / `503`).
- **Crash & Network Partition Simulation**: Stop/restart nodes, isolate individual nodes, or sever custom link pairs (`A ↔ B`, `A ↔ C`, `B ↔ C`), then heal partitions to trigger automatic reconciliation and follower synchronization.
- **SQLite Persistence**: Cluster metadata, per-node logs, per-node KV stores, link matrix, and event history persist across backend restarts.
- **Live SRE Control Plane**: WebSocket state streaming, interactive SVG topology with Node Inspector, searchable/filterable Registry CRUD with optimistic version checks, Recharts replication index/lag chart, Failure Simulation console, and Event History timeline.

---

## System Architecture

```mermaid
flowchart LR
    Client["React + TypeScript UI<br/>(Dashboard, Topology, Registry, Chaos)"]
    API["FastAPI REST API<br/>(/api/cluster, /api/nodes, /api/registry, /api/events)"]
    WS["WebSocketHub<br/>(/ws snapshot, state_update, heartbeat)"]
    CM["ClusterManager (RLock)<br/>Election · Replication · Partitions · Sync"]
    DB[("SQLite WAL<br/>cluster_meta, nodes, links,<br/>log_entries, node_logs, node_registry, events")]

    subgraph Cluster["3-Node Simulated Cluster (Quorum = 2)"]
        NA["Node A<br/>(Leader / Follower)<br/>Local Log + Local KV"]
        NB["Node B<br/>(Follower / Leader)<br/>Local Log + Local KV"]
        NC["Node C<br/>(Follower / Leader)<br/>Local Log + Local KV"]
        NA <-->|"Link A-B"| NB
        NA <-->|"Link A-C"| NC
        NB <-->|"Link B-C"| NC
    end

    Client -->|"REST Requests"| API
    WS -->|"Live JSON Push"| Client
    API --> CM
    CM -->|"Broadcast on Mutation"| WS
    CM <-->|"Transactional Persistence"| DB
    CM --- Cluster
```

### Distributed Cluster Model
All three nodes (`node-a`, `node-b`, `node-c`) maintain isolated `local_log` and `local_registry` state inside `ClusterManager` (`backend/app/cluster.py`). Communication between any two nodes `(u, v)` is strictly gated by both nodes being `online` and their undirected link in `network_links` being `connected`.

### Leader Election & Quorum
- **Quorum Size**: Fixed majority `QUORUM_SIZE = 2` for 3 nodes.
- **Election Eligibility**: A candidate must be `online`, reach at least 2 online connected nodes (itself + >= 1 peer), and have a `commit_index` at least as high as every reachable peer.
- **Split-Brain & Stale Leader Guard**: `_get_active_quorum_leader()` validates that a leader is online, holds quorum, matches `current_term`, and is not behind any reachable peer's `commit_index`. Writes sent to a follower, offline node, wrong `expected_term`, or isolated stale leader are rejected with `409 Conflict` or `503 Service Unavailable`.
- **Recovery Rule**: Stopped nodes always restart as `follower` and synchronize missing committed entries before participating normally.

### Write & Commit Workflow

```mermaid
flowchart TD
    Req["Write Request (CREATE / UPDATE / DELETE)"] --> Target{"Target Node Online & Leader?"}
    Target -- No --> RejRole["Reject 409 / 503 + Log write_rejected"]
    Target -- Yes --> TermCheck{"Term Matches & Not Stale Leader?"}
    TermCheck -- No --> RejStale["Reject 409 + Log write_rejected"]
    TermCheck -- Yes --> Append["Append UNCOMMITTED entry to Leader Log"]
    Append --> Replicate["Replicate AppendEntries to Reachable Online Followers"]
    Replicate --> PeerTerm{"Peer Has Higher Term?"}
    PeerTerm -- Yes --> StepDown["Leader Steps Down, Roll Back, Reject 409"]
    PeerTerm -- No --> Quorum{"ACKs >= 2 (Majority Quorum)?"}
    Quorum -- No --> Uncommitted["Keep UNCOMMITTED (Not Applied to KV), Reject 503"]
    Quorum -- Yes --> Commit["Mark COMMITTED, Advance commit_index, Apply to Local KV Stores"]
    Commit --> Persist["Persist to SQLite + Broadcast WebSocket state_update"]
```

### Failure Recovery & Partition Healing
- **Follower Crash**: Surviving leader + follower (`2/3`) continue committing writes. Lagging node shows `lag > 0` and `degraded` replication health. On restart, `_sync_follower_with_leader()` replays missed committed entries in index order.
- **Leader Crash**: Surviving connected followers detect leader loss and elect a new leader in `Term + 1`.
- **Network Partition & Healing**: Isolating a node severs its mesh links; if quorum remains elsewhere, a new leader is elected. On `POST /api/cluster/heal`, any stale lower-term/lower-commit leader is demoted to `follower`, uncommitted minority entries are marked `rolled_back`, and all followers sync to the authoritative committed log.

### SQLite Persistence
`ClusterStorage` (`backend/app/storage.py`) persists 7 tables using SQLite WAL mode: `cluster_meta`, `nodes`, `network_links`, `log_entries`, `node_logs`, `node_registry`, and `events`. Lightweight periodic heartbeats update only `nodes` via `update_heartbeats()`, while state mutations persist transactionally.

### WebSocket Architecture
`WebSocketHub` (`backend/app/main.py`) pushes an initial `snapshot` on connect, `state_update` immediately after every cluster mutation, and periodic `heartbeat` updates when clients are connected. `useClusterSocket` (`frontend/src/hooks/useClusterSocket.ts`) handles automatic exponential-backoff reconnection and keepalive pings.

---

## Technology Stack

- **Backend**: Python 3.12, FastAPI, Pydantic v2, Uvicorn, WebSockets, SQLite (`WAL`), Pytest, HTTPX
- **Frontend**: React 18, TypeScript, Vite 6, Tailwind CSS v4, Lucide React, Recharts

---

## Project Structure

```text
.
├── API_CONTRACT.md                  # Complete REST & WebSocket contract
├── README.md
├── backend/
│   ├── .env.example
│   ├── Dockerfile
│   ├── pytest.ini
│   ├── requirements.txt
│   ├── app/
│   │   ├── __init__.py
│   │   ├── cluster.py               # ClusterManager: election, replication, partitions, sync
│   │   ├── config.py                # Pydantic Settings
│   │   ├── main.py                  # FastAPI routes, lifespan heartbeats, WebSocketHub
│   │   ├── models.py                # Request/response schemas
│   │   └── storage.py               # SQLite WAL persistence layer
│   └── tests/
│       └── test_cluster.py          # 13 automated distributed-systems tests
└── frontend/
    ├── .env.example
    ├── index.html
    ├── package.json
    ├── tsconfig.json
    ├── vercel.json
    ├── vite.config.ts
    └── src/
        ├── App.tsx                  # Shell, navigation, overview metrics, action feedback
        ├── api.ts                   # Typed REST client & WS URL builder
        ├── index.css
        ├── main.tsx
        ├── types.ts
        ├── hooks/
        │   └── useClusterSocket.ts  # Live WS stream + reconnect + REST fallback
        └── components/
            ├── ActivityTimeline.tsx
            ├── ClusterTopology.tsx
            ├── FailureSimulatorView.tsx
            ├── RegistryView.tsx
            ├── ReplicationView.tsx
            └── StatusBadges.tsx
```

---

## Evaluator Verification Matrix

| Problem Requirement | Implemented Feature | How to Verify |
| --- | --- | --- |
| Replicated KV Registry | Leader-coordinated CRUD across 3 node stores | **Registry** tab -> Create/Edit/Delete a key; inspect per-node sync badges or open **Cluster Topology** -> click each node -> **Local Store** |
| Leader Election & Term Tracking | Deterministic quorum election with term increment | **Failure Simulation** -> **Stop Node A** (current leader); observe header & **Event History** elect Node B/C at Term 2 |
| Quorum Write Decisions | Majority quorum (`2/3`) enforced before commit | **Failure Simulation** -> Stop 2 nodes (or sever all links); attempt write in **Registry** -> rejected with `503` quorum error |
| Split-Brain & Stale Leader Guard | Stale term / isolated leader write rejection | **Failure Simulation** -> **Isolate Node A** -> use **Split-Brain & Stale Leader Probe** targeting `Node A` -> rejected `409` and logged |
| Crash Recovery & Reconciliation | Follower restart & partition heal sync | **Failure Simulation** -> **Restart** stopped node or **Heal All Partitions**; verify `lag = 0` in **Replication** and `sync_completed` in **Event History** |
| Uncommitted vs Committed Isolation | Uncommitted writes blocked from KV reads & rolled back | Attempt write without quorum -> **Replication** shows `Pending Uncommitted = 1` while **Registry** does not expose the key |

---

## Installation & Run Instructions

### Backend Setup

```powershell
cd backend
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
copy .env.example .env
.\.venv\Scripts\python.exe -m uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
```

Swagger UI: `http://127.0.0.1:8000/docs`

### Frontend Setup

```powershell
cd frontend
npm install
copy .env.example .env
npm run dev
```

Open `http://127.0.0.1:5173` in your browser (Vite proxies `/api` and `/ws` to `http://127.0.0.1:8000`).

---

## Environment Variables

### Backend (`backend/.env`)
- `APP_NAME` (default `QuorumVault Registry Simulator`)
- `APP_ENV` (default `development`)
- `HOST` (default `0.0.0.0`)
- `PORT` (default `8000`)
- `DB_PATH` (default `./data/registry.db`)
- `CORS_ORIGINS` (default `http://localhost:5173,http://127.0.0.1:5173`)
- `HEARTBEAT_INTERVAL_SECONDS` (default `2.0`)
- `SEED_DEMO_DATA` (default `true` — seeds 5 demonstration keys on an empty database through the real write path)

### Frontend (`frontend/.env`)
- `VITE_API_BASE_URL` (default empty for Vite dev proxy; set to backend URL in production)
- `VITE_WS_URL` (optional explicit `wss://...` endpoint; otherwise derived from `VITE_API_BASE_URL` or window host)

---

## API Endpoint Documentation

See [API_CONTRACT.md](./API_CONTRACT.md) for full request/response schemas, HTTP error codes, and WebSocket message formats. Summary:

- `GET /api/health` — Service & cluster quorum health
- `GET /api/cluster/overview` — Full cluster status, links, and node telemetry
- `GET /api/nodes`, `GET /api/nodes/{node_id}` — Node states and local KV stores
- `POST /api/nodes/{node_id}/stop`, `POST /api/nodes/{node_id}/restart` — Crash & recovery simulation
- `POST /api/cluster/election` — Trigger automatic or nominated election
- `POST /api/cluster/partition`, `POST /api/cluster/heal` — Isolate nodes/links and heal mesh
- `GET /api/registry`, `GET /api/registry/{key}`, `POST /api/registry`, `PUT /api/registry/{key}`, `DELETE /api/registry/{key}` — Replicated KV CRUD
- `GET /api/replication` — Per-node replication index, lag, and log entries
- `GET /api/events` — Reverse-chronological audit events
- `WS /ws` — Live cluster snapshot, mutation broadcasts, and heartbeats

---

## Testing & Build Verification

### Backend Automated Tests
```powershell
cd backend
.\.venv\Scripts\python.exe -m pytest -v
```
Latest verified result: **13 passed, 0 failed** (`test_cluster_initialization_and_single_leader`, `test_registry_crud_and_replication`, `test_leader_failure_triggers_election_and_recovery_stays_follower`, `test_follower_failure_allows_quorum_writes_and_syncs_on_recovery`, `test_leader_without_quorum_rejects_writes_and_keeps_uncommitted_out_of_registry`, `test_partition_stale_leader_and_split_brain_prevention`, `test_all_nodes_partitioned_no_conflicting_commits_and_reconciliation`, `test_persistence_across_backend_restart`, `test_websocket_snapshot_and_live_updates`, `test_partition_health_status_accuracy_and_no_duplicate_spam`, `test_stale_lower_commit_leader_cannot_overwrite_newer_commits_on_heal`, `test_concurrent_writes_are_serialized_safely`, `test_repeated_leader_failures_preserve_committed_data`).

### Frontend Type-Check & Build
```powershell
cd frontend
npm run build
```

---

## Screenshots

No screenshots are committed yet because automated browser capture was not run in this environment; start the backend and frontend locally to view the live Overview, Cluster Topology, Registry, Replication, Failure Simulation, and Event History screens.

---

## Deployment Instructions

### Frontend (Vercel)
1. Set **Root Directory** to `frontend` (uses [`frontend/vercel.json`](frontend/vercel.json) for SPA routing).
2. Build Command: `npm run build` · Output Directory: `dist`.
3. Configure `VITE_API_BASE_URL` and `VITE_WS_URL` pointing to your persistent backend host.

### Backend (Docker / Persistent Host)
> Do **not** deploy the SQLite + WebSocket backend to ephemeral serverless functions (such as Vercel Serverless), as local SQLite files do not persist across serverless invocations and long-lived WebSockets are unsupported.

Deploy `backend/` with [`backend/Dockerfile`](backend/Dockerfile) on Render, Railway, Fly.io, or Docker with a persistent volume mounted at `/app/data` and `CORS_ORIGINS` set to your frontend origin.

---

## Known Limitations

1. **Single-Process Simulator**: All three nodes execute inside one FastAPI process serialized by `threading.RLock` rather than three independent OS processes communicating over TCP sockets.
2. **Simplified Raft Semantics**: Elections and partitions are triggered deterministically from topology/crash operations rather than randomized election timeout threads, so this should not be described as full production Raft (e.g., etcd/Consul).
3. **Production Chunk Size**: The Vite build bundles Recharts into a single ~624 kB JS chunk (builds cleanly without errors, could be code-split further).
