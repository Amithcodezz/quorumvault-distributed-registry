# Testing & Validation Guide

## Test Suites

| Suite | File | Scope |
| --- | --- | --- |
| Baseline Cluster & API | `backend/tests/test_cluster.py` | 13 tests: initialization, CRUD, failover, quorum rejection, stale leader, persistence, WebSockets, concurrency |
| Raft Consensus Protocol | `backend/tests/test_raft.py` | 2 tests: multi-node ASGI HTTP RPCs, §5.3 uncommitted truncation, idempotency, linearizable reads, auto-snapshot + `InstallSnapshot` |
| Durable Storage & Integrity | `backend/tests/test_storage.py` | 2 tests: fsync WAL, atomic snapshot compaction, reload recovery, SHA-256 corruption detection (`StorageCorruptionError`) |
| Security & Rate Limiting | `backend/tests/test_security.py` | 3 tests: RBAC (`401`/`403` across viewer/operator/admin), sliding-window `429` rate limit, HMAC-SHA256 RPC auth & replay expiry |
| Multi-Process Cluster | `backend/tests/test_multiprocess.py` | 1 end-to-end test: spawns 3 real OS `uvicorn` processes on TCP ports, concurrent writes, leader process kill, restart recovery, network partition, full 3-node restart |

## Running Tests

```powershell
cd backend
.\.venv\Scripts\python.exe -m pytest -v
```

Latest verified run: **21 passed, 0 failed** (`38.04s`).

## Frontend Type-Check & Build

```powershell
cd frontend
npm run build
```

Latest verified run: **`tsc -b && vite build` passed with 0 errors**.
