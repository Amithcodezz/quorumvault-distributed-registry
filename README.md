# QuorumVault — Fault-Tolerant Distributed Configuration & Registry Service

A distributed, Raft-consensus configuration and service-discovery registry composed of **three independent Raft node processes** (`node-a`, `node-b`, `node-c`) communicating over authenticated HTTP/JSON RPCs, backed by per-node durable Write-Ahead Logs (`raft.wal`), atomic snapshots, SQLite WAL state machines, a FastAPI control-plane gateway, live WebSockets, and a React + TypeScript operational console.

---

## Problem Statement

Modern cloud platforms, telecom core networks, and banking microservices rely on a central configuration and service-discovery registry to track active servers, feature flags, and routing rules. Every dependent service requires consistent, up-to-date state even when individual server nodes crash or network links fail.

### Why This Problem Matters
During hardware crashes or network partitions, naive clusters either become completely unavailable—taking down dependent services—or allow split-brain conditions where disconnected nodes accept conflicting updates and corrupt critical routing tables. Engineers also need live visibility into leadership transitions, quorum decisions, uncommitted entries, and recovery synchronization when nodes rejoin.

---

## Key Features

- **3 Independent Raft Node Processes**: Each node (`node-a:8001`, `node-b:8002`, `node-c:8003`) runs in its own process with independent persistent storage (`raft.wal`, `snapshot.json`, `node_state.db`) and communicates over real HTTP RPCs (`RequestVote`, `AppendEntries`, `InstallSnapshot`).
- **Genuine Raft Consensus**: Persistent `currentTerm` and `votedFor`, randomized election timeouts, leader heartbeats, §5.4.1 log up-to-date restriction, §5.3 log matching & uncommitted suffix truncation, §5.4.2 current-term majority commitment (`2/3`), log compaction + `InstallSnapshot`, and linearizable reads (`ReadIndex`).
- **Durable Storage & Corruption Detection**: Fsynced SHA-256 checksummed Write-Ahead Log, atomic temp-write + rename snapshots, SQLite `WAL` + `SYNCHRONOUS=FULL`, and startup integrity verification (`StorageCorruptionError`).
- **Replicated Key-Value Registry**: `CREATE`, `READ` (`linearizable` or `local`), `UPDATE` (optimistic `expected_version`), `DELETE`, search, `expected_term` validation, and `idempotency_key` deduplication.
- **Real Failure & Chaos Injection**: OS process termination/restart, network-layer link severing, RPC delay (`ms`), and packet loss (`%`).
- **Gemini AI Operations Assistant**: Streaming SSE copilot built on the `google-genai` SDK (`gemini-2.5-flash` + `gemini-embedding-001`) with RAG retrieval across all 7 markdown docs, source citations, and read-only live cluster function calling (never exposing secrets or raw config values).
- **Production-Oriented Security & Observability**: RBAC API keys (`admin`, `operator`, `viewer`), HMAC-SHA256 signed inter-node RPCs, sliding-window rate limiting (`429`), structured JSON logging with secret redaction, `/api/health/live`, `/api/health/ready`, and `/api/metrics`.

---

## System Architecture

```mermaid
flowchart LR
    UI["React + Vite Console<br/>(Topology, Registry, Replication, Chaos)"]
    GW["FastAPI Control-Plane Gateway (:8000)<br/>RBAC · Rate Limiter · Metrics · WebSocketHub"]

    subgraph RaftNet["HMAC-Signed Inter-Node Raft RPC Network"]
        NA["Node A (:8001)<br/>raft.wal + snapshot + SQLite"]
        NB["Node B (:8002)<br/>raft.wal + snapshot + SQLite"]
        NC["Node C (:8003)<br/>raft.wal + snapshot + SQLite"]
        NA <-->|"RequestVote / AppendEntries / InstallSnapshot"| NB
        NA <-->|"RequestVote / AppendEntries / InstallSnapshot"| NC
        NB <-->|"RequestVote / AppendEntries / InstallSnapshot"| NC
    end

    UI -->|"REST + X-API-Key"| GW
    GW -->|"WS /ws"| UI
    GW -->|"Signed HTTP"| NA
    GW -->|"Signed HTTP"| NB
    GW -->|"Signed HTTP"| NC
```

### Raft Election & Write Flowcharts

See [CONSENSUS.md](./CONSENSUS.md) for the complete Raft leader election flowchart, log replication diagram, and partition recovery sequence diagram.

```mermaid
flowchart TD
    Req["Write Request + optional idempotency_key & expected_term"] --> LeaderCheck{"Is Node Raft Leader & Term Valid?"}
    LeaderCheck -- No --> Rej409["Reject 409 Conflict (leader_hint)"]
    LeaderCheck -- Yes --> Append["Append to Leader Log & fsync raft.wal"]
    Append --> RPC["Replicate via AppendEntries / InstallSnapshot RPCs"]
    RPC --> Quorum{"Majority (2/3) Match in Current Term?"}
    Quorum -- No --> Err503["Remain Uncommitted -> Reject 503"]
    Quorum -- Yes --> Commit["Advance commitIndex, Apply to KV, Compact Snapshot if >= Threshold"]
```

---

## Documentation Index

| Document | Contents |
| --- | --- |
| [ARCHITECTURE.md](./ARCHITECTURE.md) | Multi-process topology, storage layout, gateway supervision |
| [CONSENSUS.md](./CONSENSUS.md) | Raft election, log matching, snapshots, linearizable reads, scope boundaries |
| [SECURITY.md](./SECURITY.md) | RBAC roles, HMAC-SHA256 RPC signing, rate limiting, TLS readiness, limitations |
| [DEPLOYMENT.md](./DEPLOYMENT.md) | Docker Compose orchestration, split Vercel + persistent backend hosting, runbook |
| [TESTING.md](./TESTING.md) | Unit, Raft, storage, security, and 3-process integration test coverage |
| [FAILURE_SCENARIOS.md](./FAILURE_SCENARIOS.md) | Reproducible leader crash, partition, snapshot, and chaos drills |
| [API_CONTRACT.md](./API_CONTRACT.md) | Full REST, RBAC, WebSocket, and environment variable reference |

---

## Evaluator Verification Matrix

| Problem Requirement | Implemented Feature | How to Verify |
| --- | --- | --- |
| 3 Independent Processes & Storage | Separate `node_server` OS processes (`:8001..:8003`) & `data/node-*` dirs | Check `backend/data/node-a`, `node-b`, `node-c` or run `backend/tests/test_multiprocess.py` |
| Leader Election & Majority Quorum | Randomized Raft timeouts + `RequestVote` §5.4.1 log check | **Failure Simulation** -> **Stop** current leader -> watch surviving pair elect new leader |
| Replicated KV Registry & Idempotency | Leader-committed CRUD + `expected_version` + `idempotency_key` | **Registry** -> Create/Update/Delete keys + test **Verify Linearizable Read** |
| Split-Brain & Stale Leader Rejection | Network-layer link drops + higher-term step-down | **Failure Simulation** -> **Isolate Node A** -> probe direct write to `Node A` -> `409`/`503` rejected |
| Durable Crash Recovery & Snapshots | `raft.wal` fsync + SHA-256 integrity + `InstallSnapshot` | **Cluster Topology** -> click node -> **Compact Log & Create Snapshot**; restart stopped node |
| Security & Observability | RBAC (`Admin`/`Operator`/`Viewer`), HMAC RPCs, `/api/metrics` | Switch **Role** in top bar to `Viewer` -> attempt write -> `403 Forbidden` |

---

## Quick Start

### Option A: Local Development (Auto-Supervised 3-Process Cluster)

```powershell
# Terminal 1 — Gateway (:8000) + Node A (:8001), Node B (:8002), Node C (:8003)
cd backend
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
copy .env.example .env
.\.venv\Scripts\python.exe -m uvicorn app.main:app --host 127.0.0.1 --port 8000

# Terminal 2 — Frontend (:5173)
cd frontend
npm install
copy .env.example .env
npm run dev
```

### Option B: Docker Compose (5 Isolated Containers)

```bash
docker compose up --build -d
```

Open `http://127.0.0.1:5173`. Default development RBAC session in the UI uses `qv-admin-dev-key` (switchable via the **Role** selector in the header).

### Optional: Enable Gemini AI Operations Assistant
Add your Gemini API key in `backend/.env` (backend-only — never placed in `frontend/.env`):
```env
GEMINI_API_KEY=your-gemini-api-key-here
GEMINI_MODEL=gemini-2.5-flash
GEMINI_EMBEDDING_MODEL=gemini-embedding-001
```
Then click **AI Ops Assistant** in the bottom-right corner of the dashboard to stream grounded answers using live read-only cluster tools and RAG citations.

---

## Testing Commands & Actual Results

```powershell
# Backend unit, Raft protocol, storage integrity, security & multi-process tests
cd backend
.\.venv\Scripts\python.exe -m pytest -v

# Frontend TypeScript check & production build
cd frontend
npm run build
```

- **Backend `pytest -v`**: **21 passed, 0 failed** (`38.04s`).
- **Frontend `npm run build`**: **`tsc -b && vite build` passed with 0 errors**.

---

## Known Limitations

1. **Docker Runtime Not Present on Build Host**: `docker-compose.yml` and Dockerfiles are authored and validated structurally, though `docker compose up` was not executed because Docker Engine is not installed on this Windows host; multi-process execution was verified via native OS `uvicorn` subprocesses in `test_multiprocess.py`.
2. **Fixed 3-Node Membership**: Dynamic cluster membership changes (`AddServer`/`RemoveServer`) are outside current scope.
3. **Static Role Keys**: Client auth uses environment-configured role keys rather than OIDC/JWT identity federation (see [SECURITY.md](./SECURITY.md)).
