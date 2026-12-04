"""FastAPI control-plane gateway, WebSocket hub, RBAC security, and observability server."""

from __future__ import annotations

import asyncio
import time
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Literal, Optional, Set

from fastapi import FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse

from .ai_assistant import GeminiOperationsAssistant, ReadOnlyClusterToolkit
from .cluster import ClusterManager, ClusterOperationError
from .config import Settings, get_settings
from .gateway import DistributedGateway
from .models import (
    AiChatRequest,
    ClusterOverview,
    ElectionRequest,
    ElectionResult,
    EventListResponse,
    NetworkFaultRequest,
    NodeActionResult,
    NodeState,
    PartitionRequest,
    PartitionResult,
    RegistryDeleteRequest,
    RegistryEntryResponse,
    RegistryListResponse,
    RegistryUpdateRequest,
    RegistryWriteRequest,
    ReplicationStatusResponse,
    WriteOperationResult,
)
from .rag import DocKnowledgeBase
from .security import (
    ROLE_NAMES,
    RateLimitMiddleware,
    Role,
    configure_structured_logging,
    require_role,
    resolve_client_role,
)
from .storage import ClusterStorage


class WebSocketHub:
    """Manages active WebSocket clients and thread-safe async broadcasts."""

    def __init__(self) -> None:
        self.connections: Set[WebSocket] = set()
        self.loop: Optional[asyncio.AbstractEventLoop] = None

    def set_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self.connections.add(ws)

    def disconnect(self, ws: WebSocket) -> None:
        self.connections.discard(ws)

    async def broadcast_json(self, payload: Dict[str, Any]) -> None:
        if not self.connections:
            return
        dead: List[WebSocket] = []
        for ws in list(self.connections):
            try:
                await ws.send_json(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.connections.discard(ws)


def create_app(custom_settings: Optional[Settings] = None) -> FastAPI:
    settings = custom_settings or get_settings()
    settings.validate_production_secrets()
    logger = configure_structured_logging("quorumvault.api")
    hub = WebSocketHub()

    is_distributed = settings.cluster_mode.lower() == "distributed"
    gateway: Optional[DistributedGateway] = DistributedGateway(settings) if is_distributed else None
    embedded_cluster: Optional[ClusterManager] = None

    async def build_full_payload_async(event_type: str = "state_update") -> Dict[str, Any]:
        if gateway is not None:
            bundle = await gateway.get_dashboard_bundle(event_limit=100)
            return {"type": event_type, **bundle}
        assert embedded_cluster is not None
        return {
            "type": event_type,
            "overview": embedded_cluster.get_overview().model_dump(),
            "registry": embedded_cluster.list_registry().model_dump(),
            "replication": embedded_cluster.get_replication_status().model_dump(),
            "events": embedded_cluster.get_events(limit=100).model_dump(),
        }

    def schedule_embedded_broadcast() -> None:
        if hub.loop and hub.loop.is_running() and embedded_cluster is not None:
            payload = {
                "type": "state_update",
                "overview": embedded_cluster.get_overview().model_dump(),
                "registry": embedded_cluster.list_registry().model_dump(),
                "replication": embedded_cluster.get_replication_status().model_dump(),
                "events": embedded_cluster.get_events(limit=100).model_dump(),
            }
            asyncio.run_coroutine_threadsafe(hub.broadcast_json(payload), hub.loop)

    async def broadcast_now() -> None:
        if hub.connections:
            await hub.broadcast_json(await build_full_payload_async("state_update"))

    if not is_distributed:
        storage = ClusterStorage(settings.resolved_db_path)
        embedded_cluster = ClusterManager(
            storage=storage,
            seed_demo_data=settings.seed_demo_data,
            on_state_change=schedule_embedded_broadcast,
        )

    knowledge_base = DocKnowledgeBase(
        docs_dir=settings.resolved_docs_dir,
        cache_path=settings.resolved_data_dir / "rag_embeddings_cache.json",
        embedding_model=settings.gemini_embedding_model,
    )
    ai_toolkit = ReadOnlyClusterToolkit(
        gateway=gateway,
        embedded_cluster=embedded_cluster,
        knowledge_base=knowledge_base,
    )
    assistant = GeminiOperationsAssistant(settings=settings, toolkit=ai_toolkit)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        hub.set_loop(asyncio.get_running_loop())
        if gateway is not None:
            await gateway.start()

        stop_event = asyncio.Event()

        async def heartbeat_worker() -> None:
            while not stop_event.is_set():
                try:
                    await asyncio.wait_for(
                        stop_event.wait(), timeout=settings.heartbeat_interval_seconds
                    )
                except asyncio.TimeoutError:
                    if embedded_cluster is not None:
                        embedded_cluster.pulse_heartbeats()
                    if hub.connections:
                        await hub.broadcast_json(await build_full_payload_async("heartbeat"))

        task = asyncio.create_task(heartbeat_worker())
        app.state.gateway = gateway
        app.state.cluster = embedded_cluster
        app.state.hub = hub
        logger.info(
            "QuorumVault API started",
            extra={"extra_fields": {"cluster_mode": settings.cluster_mode, "auth_enabled": settings.auth_enabled}},
        )
        try:
            yield
        finally:
            stop_event.set()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            if gateway is not None:
                await gateway.stop()

    app = FastAPI(
        title=settings.app_name,
        version="2.0.0",
        description="Fault-Tolerant Distributed Configuration & Registry Service (Raft Consensus)",
        lifespan=lifespan,
    )
    app.state.gateway = gateway
    app.state.cluster = embedded_cluster
    app.state.hub = hub
    app.state.assistant = assistant

    app.add_middleware(RateLimitMiddleware, rpm_limit=settings.rate_limit_rpm)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origin_list,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.middleware("http")
    async def observability_middleware(request: Request, call_next):
        start_t = time.perf_counter()
        response = await call_next(request)
        elapsed_ms = (time.perf_counter() - start_t) * 1000.0
        if gateway is not None:
            gateway.record_http_metric(elapsed_ms, response.status_code)
        response.headers["X-Response-Time-Ms"] = f"{elapsed_ms:.2f}"
        return response

    @app.exception_handler(ClusterOperationError)
    async def cluster_error_handler(_request: Request, exc: ClusterOperationError):
        return JSONResponse(
            status_code=exc.status_code,
            content={"detail": exc.message, "status_code": exc.status_code},
        )

    def _guard(request: Request, role: Role, is_read: bool = False) -> None:
        if is_read and not settings.auth_require_for_reads:
            return
        require_role(role, settings, request)

    # ------------------------------------------------------------------
    # Health, Liveness, Readiness, Observability & Security Info
    # ------------------------------------------------------------------
    @app.get("/api/health")
    async def health_check() -> Dict[str, Any]:
        ov = await (gateway.get_overview() if gateway else asyncio.to_thread(embedded_cluster.get_overview))  # type: ignore[union-attr]
        return {
            "status": "ok",
            "service": settings.app_name,
            "mode": settings.cluster_mode,
            "cluster_health": ov.cluster_health,
            "has_quorum": ov.has_quorum,
            "current_leader": ov.current_leader,
            "current_term": ov.current_term,
        }

    @app.get("/api/health/live")
    def liveness() -> Dict[str, Any]:
        return {"status": "alive", "mode": settings.cluster_mode}

    @app.get("/api/health/ready")
    async def readiness() -> Dict[str, Any]:
        ov = await (gateway.get_overview() if gateway else asyncio.to_thread(embedded_cluster.get_overview))  # type: ignore[union-attr]
        return {
            "status": "ready" if ov.has_quorum else "degraded",
            "has_quorum": ov.has_quorum,
            "healthy_nodes": ov.healthy_nodes,
            "current_leader": ov.current_leader,
        }

    @app.get("/api/metrics")
    async def get_metrics(request: Request) -> Dict[str, Any]:
        _guard(request, Role.VIEWER, is_read=True)
        if gateway is not None:
            return await gateway.get_observability_metrics()
        assert embedded_cluster is not None
        ov = embedded_cluster.get_overview()
        return {
            "cluster_health": ov.cluster_health,
            "has_quorum": ov.has_quorum,
            "current_leader": ov.current_leader,
            "current_term": ov.current_term,
            "committed_index": ov.committed_index,
            "gateway": {"total_requests": 0, "failed_requests": 0, "avg_latency_ms": 0.0},
            "nodes": {
                n.node_id: {
                    "online": n.status == "online",
                    "role": n.role,
                    "term": n.term,
                    "commit_index": n.commit_index,
                    "lag": n.lag,
                }
                for n in ov.nodes
            },
        }

    @app.get("/api/security/whoami")
    def whoami(request: Request) -> Dict[str, Any]:
        role = resolve_client_role(request, settings)
        return {
            "auth_enabled": settings.auth_enabled,
            "auth_require_for_reads": settings.auth_require_for_reads,
            "role": ROLE_NAMES[role] if role is not None else "anonymous",
            "mode": settings.cluster_mode,
        }

    # ------------------------------------------------------------------
    # Cluster & Node Endpoints
    # ------------------------------------------------------------------
    @app.get("/api/cluster/overview", response_model=ClusterOverview)
    async def get_cluster_overview(request: Request) -> ClusterOverview:
        _guard(request, Role.VIEWER, is_read=True)
        if gateway is not None:
            return await gateway.get_overview()
        assert embedded_cluster is not None
        return embedded_cluster.get_overview()

    @app.get("/api/nodes", response_model=List[NodeState])
    async def list_nodes(request: Request) -> List[NodeState]:
        _guard(request, Role.VIEWER, is_read=True)
        if gateway is not None:
            return (await gateway.get_overview()).nodes
        assert embedded_cluster is not None
        return embedded_cluster.get_overview().nodes

    @app.get("/api/nodes/{node_id}", response_model=NodeState)
    async def get_node_detail(node_id: str, request: Request) -> NodeState:
        _guard(request, Role.VIEWER, is_read=True)
        if gateway is not None:
            return await gateway.get_node_detail(node_id)
        assert embedded_cluster is not None
        return embedded_cluster.get_node_detail(node_id)

    @app.post("/api/nodes/{node_id}/stop", response_model=NodeActionResult)
    async def stop_node(node_id: str, request: Request) -> NodeActionResult:
        _guard(request, Role.ADMIN)
        if gateway is not None:
            res = await gateway.stop_node(node_id)
            await broadcast_now()
            return res
        assert embedded_cluster is not None
        return embedded_cluster.stop_node(node_id)

    @app.post("/api/nodes/{node_id}/restart", response_model=NodeActionResult)
    async def restart_node(node_id: str, request: Request) -> NodeActionResult:
        _guard(request, Role.ADMIN)
        if gateway is not None:
            res = await gateway.restart_node(node_id)
            await broadcast_now()
            return res
        assert embedded_cluster is not None
        return embedded_cluster.restart_node(node_id)

    @app.post("/api/nodes/{node_id}/snapshot")
    async def trigger_node_snapshot(node_id: str, request: Request) -> Dict[str, Any]:
        _guard(request, Role.ADMIN)
        if gateway is not None:
            res = await gateway.trigger_node_snapshot(node_id)
            await broadcast_now()
            return res
        raise ClusterOperationError(501, "Snapshots are supported in distributed Raft mode.")

    @app.post("/api/cluster/election", response_model=ElectionResult)
    async def trigger_election(request: Request, body: Optional[ElectionRequest] = None) -> ElectionResult:
        _guard(request, Role.OPERATOR)
        candidate = body.candidate_node_id if body else None
        if gateway is not None:
            res = await gateway.trigger_election(candidate_node_id=candidate)
            await broadcast_now()
            return res
        assert embedded_cluster is not None
        return embedded_cluster.trigger_election(candidate_node_id=candidate)

    @app.post("/api/cluster/partition", response_model=PartitionResult)
    async def create_partition(request: Request, body: PartitionRequest) -> PartitionResult:
        _guard(request, Role.ADMIN)
        if gateway is not None:
            res = await gateway.create_partition(
                isolate_node_id=body.isolate_node_id,
                blocked_links=body.blocked_links,
            )
            await broadcast_now()
            return res
        assert embedded_cluster is not None
        return embedded_cluster.create_partition(
            isolate_node_id=body.isolate_node_id,
            blocked_links=body.blocked_links,
        )

    @app.post("/api/cluster/heal", response_model=PartitionResult)
    async def heal_partitions(request: Request) -> PartitionResult:
        _guard(request, Role.ADMIN)
        if gateway is not None:
            res = await gateway.heal_partitions()
            await broadcast_now()
            return res
        assert embedded_cluster is not None
        return embedded_cluster.heal_partitions()

    @app.post("/api/cluster/faults")
    async def configure_network_faults(request: Request, body: NetworkFaultRequest) -> Dict[str, Any]:
        _guard(request, Role.ADMIN)
        if gateway is not None:
            res = await gateway.configure_network_faults(
                node_id=body.node_id,
                delay_ms=body.delay_ms,
                packet_loss_pct=body.packet_loss_pct,
                clear_all=body.clear_all,
            )
            await broadcast_now()
            return res
        raise ClusterOperationError(501, "Network latency/drop fault injection requires distributed mode.")

    # ------------------------------------------------------------------
    # Registry CRUD Endpoints
    # ------------------------------------------------------------------
    @app.get("/api/registry", response_model=RegistryListResponse)
    async def list_registry(
        request: Request,
        search: Optional[str] = Query(default=None),
        status: Optional[str] = Query(default=None),
    ) -> RegistryListResponse:
        _guard(request, Role.VIEWER, is_read=True)
        if gateway is not None:
            return await gateway.list_registry(search=search, status_filter=status)
        assert embedded_cluster is not None
        return embedded_cluster.list_registry(search=search, status_filter=status)

    @app.get("/api/registry/{key:path}", response_model=RegistryEntryResponse)
    async def get_registry_key(
        key: str,
        request: Request,
        consistency: Literal["linearizable", "local"] = Query(default="linearizable"),
        node_id: Optional[str] = Query(default=None),
    ) -> RegistryEntryResponse:
        _guard(request, Role.VIEWER, is_read=True)
        if gateway is not None:
            return await gateway.get_registry_key(key, consistency=consistency, node_id=node_id)
        assert embedded_cluster is not None
        return embedded_cluster.get_registry_key(key)

    @app.post("/api/registry", response_model=WriteOperationResult, status_code=201)
    async def create_registry_key(request: Request, body: RegistryWriteRequest) -> WriteOperationResult:
        _guard(request, Role.OPERATOR)
        if gateway is not None:
            res = await gateway.write_key(
                command_type="CREATE",
                key=body.key,
                value=body.value,
                target_node_id=body.target_node_id,
                expected_term=body.expected_term,
                idempotency_key=body.idempotency_key,
            )
            await broadcast_now()
            return res
        assert embedded_cluster is not None
        return embedded_cluster.create_key(
            key=body.key,
            value=body.value,
            target_node_id=body.target_node_id,
            expected_term=body.expected_term,
        )

    @app.put("/api/registry/{key:path}", response_model=WriteOperationResult)
    async def update_registry_key(
        key: str, request: Request, body: RegistryUpdateRequest
    ) -> WriteOperationResult:
        _guard(request, Role.OPERATOR)
        if gateway is not None:
            res = await gateway.write_key(
                command_type="UPDATE",
                key=key,
                value=body.value,
                expected_version=body.expected_version,
                target_node_id=body.target_node_id,
                expected_term=body.expected_term,
                idempotency_key=body.idempotency_key,
            )
            await broadcast_now()
            return res
        assert embedded_cluster is not None
        return embedded_cluster.update_key(
            key=key,
            value=body.value,
            expected_version=body.expected_version,
            target_node_id=body.target_node_id,
            expected_term=body.expected_term,
        )

    @app.delete("/api/registry/{key:path}", response_model=WriteOperationResult)
    async def delete_registry_key(
        key: str,
        request: Request,
        target_node_id: Optional[str] = Query(default=None),
        expected_term: Optional[int] = Query(default=None),
        idempotency_key: Optional[str] = Query(default=None),
        body: Optional[RegistryDeleteRequest] = None,
    ) -> WriteOperationResult:
        _guard(request, Role.OPERATOR)
        resolved_node = target_node_id or (body.target_node_id if body else None)
        resolved_term = expected_term if expected_term is not None else (body.expected_term if body else None)
        resolved_idem = idempotency_key or (body.idempotency_key if body else None)
        if resolved_node and resolved_node not in ("node-a", "node-b", "node-c"):
            raise HTTPException(status_code=422, detail="Invalid target_node_id")
        if gateway is not None:
            res = await gateway.write_key(
                command_type="DELETE",
                key=key,
                target_node_id=resolved_node,
                expected_term=resolved_term,
                idempotency_key=resolved_idem,
            )
            await broadcast_now()
            return res
        assert embedded_cluster is not None
        return embedded_cluster.delete_key(
            key=key,
            target_node_id=resolved_node,
            expected_term=resolved_term,
        )

    # ------------------------------------------------------------------
    # Replication & Event History Endpoints
    # ------------------------------------------------------------------
    @app.get("/api/replication", response_model=ReplicationStatusResponse)
    async def get_replication_status(request: Request) -> ReplicationStatusResponse:
        _guard(request, Role.VIEWER, is_read=True)
        if gateway is not None:
            return await gateway.get_replication_status()
        assert embedded_cluster is not None
        return embedded_cluster.get_replication_status()

    @app.get("/api/events", response_model=EventListResponse)
    async def get_events(
        request: Request,
        limit: int = Query(default=100, ge=1, le=500),
        category: Optional[str] = Query(default=None),
        node_id: Optional[str] = Query(default=None),
    ) -> EventListResponse:
        _guard(request, Role.VIEWER, is_read=True)
        if gateway is not None:
            return await gateway.get_events(limit=limit, category=category, node_id=node_id)
        assert embedded_cluster is not None
        return embedded_cluster.get_events(limit=limit, category=category, node_id=node_id)

    # ------------------------------------------------------------------
    # AI Operations Assistant Endpoints (Gemini + RAG + Read-Only Tools)
    # ------------------------------------------------------------------
    @app.get("/api/ai/status")
    def get_ai_status(request: Request) -> Dict[str, Any]:
        _guard(request, Role.VIEWER, is_read=True)
        return assistant.status_info()

    @app.post("/api/ai/chat")
    async def ai_chat_stream(request: Request, body: AiChatRequest):
        _guard(request, Role.VIEWER)

        client_ip = request.client.host if request.client else "unknown"
        retry_after = assistant.rate_limiter.check_and_consume(client_ip)
        if retry_after is not None:
            return JSONResponse(
                status_code=429,
                headers={"Retry-After": str(retry_after)},
                content={
                    "detail": "AI assistant rate limit exceeded. Please wait before sending another query.",
                    "status_code": 429,
                },
            )

        if not assistant.is_configured():
            return JSONResponse(
                status_code=503,
                content={
                    "detail": (
                        "GEMINI_API_KEY is not configured on the backend server. "
                        "Add GEMINI_API_KEY to backend/.env to enable the AI Operations Assistant."
                    ),
                    "status_code": 503,
                },
            )

        history_dicts = [{"role": t.role, "content": t.content} for t in body.history]
        return StreamingResponse(
            assistant.stream_chat(message=body.message, history=history_dicts),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    # ------------------------------------------------------------------
    # WebSocket Live Stream
    # ------------------------------------------------------------------
    @app.websocket("/ws")
    async def websocket_endpoint(ws: WebSocket) -> None:
        await hub.connect(ws)
        try:
            await ws.send_json(await build_full_payload_async("snapshot"))
            while True:
                msg = await ws.receive_text()
                if msg == "ping":
                    await ws.send_json({"type": "pong"})
        except WebSocketDisconnect:
            hub.disconnect(ws)
        except Exception:
            hub.disconnect(ws)

    return app


app = create_app()
