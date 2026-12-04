# QuorumVault — System Architecture

QuorumVault is a distributed configuration and service-discovery registry composed of **three independent Raft consensus node processes** (`node-a`, `node-b`, `node-c`), a **FastAPI control-plane gateway**, **live WebSocket telemetry**, and a **React + TypeScript console**.

## High-Level Component Diagram

```mermaid
flowchart LR
    UI["React + Vite Console<br/>(Overview, Topology, Registry, Chaos)"]
    GW["Control-Plane Gateway (FastAPI :8000)<br/>RBAC · Rate Limiter · Observability · WebSocketHub"]

    subgraph InternalNet["Authenticated Internal Raft Network (HMAC-SHA256 / TLS-Ready)"]
        NA["Node A Process (:8001)<br/>RaftNode + HTTP RPC Server"]
        NB["Node B Process (:8002)<br/>RaftNode + HTTP RPC Server"]
        NC["Node C Process (:8003)<br/>RaftNode + HTTP RPC Server"]
        NA <-->|"RequestVote / AppendEntries / InstallSnapshot"| NB
        NA <-->|"RequestVote / AppendEntries / InstallSnapshot"| NC
        NB <-->|"RequestVote / AppendEntries / InstallSnapshot"| NC
    end

    VA[("Volume: data/node-a/<br/>raft.wal + snapshot.json + node_state.db")]
    VB[("Volume: data/node-b/<br/>raft.wal + snapshot.json + node_state.db")]
    VC[("Volume: data/node-c/<br/>raft.wal + snapshot.json + node_state.db")]

    UI -->|"REST (/api/*) + X-API-Key"| GW
    GW -->|"WS /ws (snapshot, state_update, heartbeat)"| UI
    GW -->|"Signed HTTP (/node/client/*, /internal/raft/*)"| NA
    GW -->|"Signed HTTP (/node/client/*, /internal/raft/*)"| NB
    GW -->|"Signed HTTP (/node/client/*, /internal/raft/*)"| NC
    NA <--> VA
    NB <--> VB
    NC <--> VC
```

## Process & Storage Isolation

1. **Independent Processes (`backend/app/node_server.py`)**:
   - Each node runs as its own OS process (or Docker container) with its own HTTP server, async Raft event loop, election timer, and peer HTTP client.
2. **Independent Durable Storage (`backend/app/node_storage.py`)**:
   - `raft.wal`: Append-only newline-delimited JSON write-ahead log with SHA-256 per-frame integrity checksums and `os.fsync()`.
   - `snapshot.json`: Atomic temp-write + `os.replace()` compacted state-machine snapshot with SHA-256 checksum.
   - `node_state.db`: SQLite database in `WAL` + `SYNCHRONOUS=FULL` mode storing `raft_meta` (`current_term`, `voted_for`, `commit_index`, `last_applied`, `snapshot_index`, `snapshot_term`), `raft_log`, `kv_state`, `idempotency_cache`, and `node_events`.
3. **Control-Plane Gateway (`backend/app/gateway.py`, `backend/app/main.py`)**:
   - Aggregates `/node/status` telemetry from all 3 nodes over HTTP.
   - Routes client writes to the active leader (or a user-specified node for stale-leader/follower rejection tests).
   - Supervises local node subprocesses in `SUPERVISE_LOCAL_NODES=true` mode, or connects to external containers in Docker Compose (`SUPERVISE_LOCAL_NODES=false`).
   - Preserves `CLUSTER_MODE=embedded` (`backend/app/cluster.py`) for fast single-process deterministic tests.
