"""FastAPI application and WebSocket server for the Distributed Registry Simulator."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional, Set

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from .cluster import ClusterManager, ClusterOperationError
from .config import Settings, get_settings
from .models import (
    ClusterOverview,
    ElectionRequest,
    ElectionResult,
    EventListResponse,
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
    storage = ClusterStorage(settings.resolved_db_path)
    hub = WebSocketHub()

    def build_full_payload(event_type: str = "state_update") -> Dict[str, Any]:
        return {
            "type": event_type,
            "overview": cluster.get_overview().model_dump(),
            "registry": cluster.list_registry().model_dump(),
            "replication": cluster.get_replication_status().model_dump(),
            "events": cluster.get_events(limit=100).model_dump(),
        }

    def schedule_broadcast() -> None:
        if hub.loop and hub.loop.is_running():
            payload = build_full_payload("state_update")
            asyncio.run_coroutine_threadsafe(hub.broadcast_json(payload), hub.loop)

    cluster = ClusterManager(
        storage=storage,
        seed_demo_data=settings.seed_demo_data,
        on_state_change=schedule_broadcast,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        hub.set_loop(asyncio.get_running_loop())
        stop_event = asyncio.Event()

        async def heartbeat_worker() -> None:
            while not stop_event.is_set():
                try:
                    await asyncio.wait_for(
                        stop_event.wait(), timeout=settings.heartbeat_interval_seconds
                    )
                except asyncio.TimeoutError:
                    cluster.pulse_heartbeats()
                    if hub.connections:
                        await hub.broadcast_json(build_full_payload("heartbeat"))

        task = asyncio.create_task(heartbeat_worker())
        app.state.cluster = cluster
        app.state.hub = hub
        try:
            yield
        finally:
            stop_event.set()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    app = FastAPI(
        title=settings.app_name,
        version="1.0.0",
        description="Fault-Tolerant Distributed Configuration & Registry Service Simulator",
        lifespan=lifespan,
    )
    app.state.cluster = cluster
    app.state.hub = hub

    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origin_list,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.exception_handler(ClusterOperationError)
    async def cluster_error_handler(_request, exc: ClusterOperationError):
        return JSONResponse(
            status_code=exc.status_code,
            content={"detail": exc.message, "status_code": exc.status_code},
        )

    # ------------------------------------------------------------------
    # Health
    # ------------------------------------------------------------------
    @app.get("/api/health")
    def health_check() -> Dict[str, Any]:
        overview = cluster.get_overview()
        return {
            "status": "ok",
            "service": settings.app_name,
            "cluster_health": overview.cluster_health,
            "has_quorum": overview.has_quorum,
            "current_leader": overview.current_leader,
            "current_term": overview.current_term,
        }

    # ------------------------------------------------------------------
    # Cluster & Node Endpoints
    # ------------------------------------------------------------------
    @app.get("/api/cluster/overview", response_model=ClusterOverview)
    def get_cluster_overview() -> ClusterOverview:
        return cluster.get_overview()

    @app.get("/api/nodes", response_model=List[NodeState])
    def list_nodes() -> List[NodeState]:
        return cluster.get_overview().nodes

    @app.get("/api/nodes/{node_id}", response_model=NodeState)
    def get_node_detail(node_id: str) -> NodeState:
        return cluster.get_node_detail(node_id)

    @app.post("/api/nodes/{node_id}/stop", response_model=NodeActionResult)
    def stop_node(node_id: str) -> NodeActionResult:
        return cluster.stop_node(node_id)

    @app.post("/api/nodes/{node_id}/restart", response_model=NodeActionResult)
    def restart_node(node_id: str) -> NodeActionResult:
        return cluster.restart_node(node_id)

    @app.post("/api/cluster/election", response_model=ElectionResult)
    def trigger_election(body: Optional[ElectionRequest] = None) -> ElectionResult:
        candidate = body.candidate_node_id if body else None
        return cluster.trigger_election(candidate_node_id=candidate)

    @app.post("/api/cluster/partition", response_model=PartitionResult)
    def create_partition(body: PartitionRequest) -> PartitionResult:
        return cluster.create_partition(
            isolate_node_id=body.isolate_node_id,
            blocked_links=body.blocked_links,
        )

    @app.post("/api/cluster/heal", response_model=PartitionResult)
    def heal_partitions() -> PartitionResult:
        return cluster.heal_partitions()

    # ------------------------------------------------------------------
    # Registry CRUD Endpoints
    # ------------------------------------------------------------------
    @app.get("/api/registry", response_model=RegistryListResponse)
    def list_registry(
        search: Optional[str] = Query(default=None),
        status: Optional[str] = Query(default=None),
    ) -> RegistryListResponse:
        return cluster.list_registry(search=search, status_filter=status)

    @app.get("/api/registry/{key:path}", response_model=RegistryEntryResponse)
    def get_registry_key(key: str) -> RegistryEntryResponse:
        return cluster.get_registry_key(key)

    @app.post("/api/registry", response_model=WriteOperationResult, status_code=201)
    def create_registry_key(body: RegistryWriteRequest) -> WriteOperationResult:
        return cluster.create_key(
            key=body.key,
            value=body.value,
            target_node_id=body.target_node_id,
            expected_term=body.expected_term,
        )

    @app.put("/api/registry/{key:path}", response_model=WriteOperationResult)
    def update_registry_key(key: str, body: RegistryUpdateRequest) -> WriteOperationResult:
        return cluster.update_key(
            key=key,
            value=body.value,
            expected_version=body.expected_version,
            target_node_id=body.target_node_id,
            expected_term=body.expected_term,
        )

    @app.delete("/api/registry/{key:path}", response_model=WriteOperationResult)
    def delete_registry_key(
        key: str,
        target_node_id: Optional[str] = Query(default=None),
        expected_term: Optional[int] = Query(default=None),
        body: Optional[RegistryDeleteRequest] = None,
    ) -> WriteOperationResult:
        resolved_node = target_node_id or (body.target_node_id if body else None)
        resolved_term = expected_term if expected_term is not None else (body.expected_term if body else None)
        if resolved_node and resolved_node not in ("node-a", "node-b", "node-c"):
            raise HTTPException(status_code=422, detail="Invalid target_node_id")
        return cluster.delete_key(
            key=key,
            target_node_id=resolved_node,
            expected_term=resolved_term,
        )

    # ------------------------------------------------------------------
    # Replication & Event History Endpoints
    # ------------------------------------------------------------------
    @app.get("/api/replication", response_model=ReplicationStatusResponse)
    def get_replication_status() -> ReplicationStatusResponse:
        return cluster.get_replication_status()

    @app.get("/api/events", response_model=EventListResponse)
    def get_events(
        limit: int = Query(default=100, ge=1, le=500),
        category: Optional[str] = Query(default=None),
        node_id: Optional[str] = Query(default=None),
    ) -> EventListResponse:
        return cluster.get_events(limit=limit, category=category, node_id=node_id)

    # ------------------------------------------------------------------
    # WebSocket Live Stream
    # ------------------------------------------------------------------
    @app.websocket("/ws")
    async def websocket_endpoint(ws: WebSocket) -> None:
        await hub.connect(ws)
        try:
            await ws.send_json(build_full_payload("snapshot"))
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
