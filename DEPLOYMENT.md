# Deployment Guide — QuorumVault

## 1. Local Development (3 Supervised Node Processes + Gateway)

```powershell
# Terminal 1 — Gateway + auto-supervised Node A (:8001), Node B (:8002), Node C (:8003)
cd backend
.\.venv\Scripts\python.exe -m uvicorn app.main:app --host 127.0.0.1 --port 8000

# Terminal 2 — Frontend
cd frontend
npm run dev
```

*(Or start each node manually in separate terminals with `SUPERVISE_LOCAL_NODES=false` on the gateway.)*

## 2. Docker Compose Deployment (Recommended Multi-Container Topology)

[`docker-compose.yml`](docker-compose.yml) runs five isolated services:
- `node-a`, `node-b`, `node-c` on internal bridge network `raft_internal` (ports `8001`, `8002`, `8003` are **never** exposed externally).
- Each node mounts its own persistent volume (`node_a_data`, `node_b_data`, `node_c_data` at `/app/data`).
- `gateway` (`:8000`) bridges `raft_internal` and `public_net`.
- `frontend` (`:5173`) serves the production Vite build via Nginx.

```bash
export APP_ENV=production
export ADMIN_API_KEY="replace-with-strong-admin-key"
export OPERATOR_API_KEY="replace-with-strong-operator-key"
export VIEWER_API_KEY="replace-with-strong-viewer-key"
export CLUSTER_INTERNAL_SECRET="replace-with-strong-cluster-secret"
docker compose up --build -d
```

## 3. Split Production Hosting (Vercel Frontend + Persistent Backend)

- **Frontend (Vercel)**:
  - Root Directory: `frontend` (`frontend/vercel.json` handles SPA routing).
  - Set `VITE_API_BASE_URL` and `VITE_WS_URL` (`wss://...`).
- **Backend & Raft Nodes (Render / Fly.io / VM / Kubernetes)**:
  - Deploy `node-a`, `node-b`, `node-c`, and `gateway` on hosts supporting **persistent block volumes** and **long-lived WebSockets** (do not deploy the stateful backend on ephemeral serverless functions).
  - Put TLS termination in front of inter-node links (`https://node-a...`) and set `TLS_VERIFY=true`.

## 4. Health Checks & Recovery Runbook

- **Liveness**: `GET /api/health/live` (gateway) · `GET /health/live` (each node)
- **Readiness**: `GET /api/health/ready` (returns `ready` when quorum >= 2)
- **Recovering a Crashed Node Container**: `docker compose restart node-a` — the node verifies WAL/snapshot checksums on boot and catches up automatically via `AppendEntries` or `InstallSnapshot`.
