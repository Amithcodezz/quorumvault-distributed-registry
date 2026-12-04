# Security Architecture & Baseline

## 1. Security Controls Implemented

1. **Client Authentication & RBAC (`backend/app/security.py`)**:
   - Supports `X-API-Key` and `Authorization: Bearer <token>` headers using constant-time `hmac.compare_digest`.
   - Three hierarchical roles:
     - `viewer`: Read-only access to cluster overview, registry, replication, events, and metrics.
     - `operator`: Registry CRUD (`POST`/`PUT`/`DELETE /api/registry`) and manual election triggers.
     - `admin`: Node process stop/restart, network partition creation/healing, fault injection, and snapshot compaction.
   - Missing credentials return `401 Unauthorized`; insufficient role returns `403 Forbidden`.
2. **Inter-Node RPC Authentication (`sign_internal_request` / `verify_internal_request`)**:
   - Every `/internal/raft/*` and `/node/client/*` request is signed with **HMAC-SHA256** over `sender_node_id:timestamp:method:path:sha256(body)` using `CLUSTER_INTERNAL_SECRET`.
   - Enforces a 60-second replay timestamp window and constant-time digest verification.
3. **Rate Limiting (`RateLimitMiddleware`)**:
   - Sliding-window per-client-IP rate limiter (`RATE_LIMIT_RPM`, default `600` RPM) returning `429 Too Many Requests` with `Retry-After`.
4. **TLS-Ready Inter-Node & Gateway Communication**:
   - Node URLs (`NODE_URLS`, `PEERS`) accept `https://` endpoints and `TLS_VERIFY` controls certificate verification on `httpx.AsyncClient`.
   - Docker Compose isolates `node-a`, `node-b`, and `node-c` on an `internal: true` bridge network (`raft_internal`), never publishing node ports to the host.
5. **Secret Hygiene & Safe Error Responses**:
   - Structured JSON logger (`StructuredJsonFormatter`) automatically redacts keys matching `secret`, `token`, `password`, or `api_key`.
   - Startup validation (`validate_production_secrets()`) refuses to boot with `APP_ENV=production` if development keys or internal secrets are unchanged.
   - Error handlers return sanitized JSON messages without stack traces or internal credentials.

## 2. Documented Security Limitations

- **Static Pre-Shared API Keys**: Client authentication uses static environment-configured keys per role rather than short-lived OIDC/JWT tokens or per-user accounts.
- **Read Endpoints in Default Dev Mode**: `AUTH_REQUIRE_FOR_READS` defaults to `false` so monitoring dashboards load immediately; set `AUTH_REQUIRE_FOR_READS=true` in production to require `viewer` credentials on reads and WebSockets.
- **In-Memory Rate Limiter**: Rate limiting tracks per-process client IP buckets; horizontally scaled gateways should place rate limiting at an edge ingress/reverse proxy.
