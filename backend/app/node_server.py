"""Independent Raft node HTTP server (run one process per cluster node: node-a, node-b, node-c)."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any, Dict, List, Literal, Optional

import httpx
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from .config import Settings, get_settings
from .node_storage import DurableNodeStorage
from .raft import RaftError, RaftNode
from .security import configure_structured_logging, verify_internal_request


class RequestVotePayload(BaseModel):
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int


class AppendEntriesPayload(BaseModel):
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: List[Dict[str, Any]] = Field(default_factory=list)
    leader_commit: int


class InstallSnapshotPayload(BaseModel):
    term: int
    leader_id: str
    last_included_index: int
    last_included_term: int
    snapshot_doc: Dict[str, Any]


class NodeFaultPayload(BaseModel):
    blocked_peers: Optional[List[str]] = None
    delay_ms: Optional[int] = None
    packet_loss_pct: Optional[float] = None
    clear_all: bool = False


class NodeWritePayload(BaseModel):
    command_type: Literal["CREATE", "UPDATE", "DELETE"]
    key: str
    value: Optional[str] = None
    expected_version: Optional[int] = None
    expected_term: Optional[int] = None
    idempotency_key: Optional[str] = None
    is_demo: bool = False


def create_node_app(
    custom_settings: Optional[Settings] = None,
    transport: Optional[httpx.AsyncBaseTransport] = None,
) -> FastAPI:
    settings = custom_settings or get_settings()
    settings.validate_production_secrets()
    logger = configure_structured_logging(f"node_server.{settings.node_id}")

    storage = DurableNodeStorage(settings.node_id, settings.resolved_data_dir)
    raft = RaftNode(
        node_id=settings.node_id,
        peers=settings.parse_peers(),
        storage=storage,
        settings=settings,
        transport=transport,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await raft.start()
        app.state.raft = raft
        logger.info(
            "Raft node started",
            extra={"extra_fields": {"node_id": settings.node_id, "port": settings.node_port}},
        )
        try:
            yield
        finally:
            await raft.stop()
            logger.info("Raft node stopped", extra={"extra_fields": {"node_id": settings.node_id}})

    app = FastAPI(
        title=f"QuorumVault Raft Node ({settings.node_id})",
        version="2.0.0",
        lifespan=lifespan,
    )
    app.state.raft = raft

    @app.exception_handler(RaftError)
    async def raft_error_handler(_req: Request, exc: RaftError):
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "detail": exc.message,
                "status_code": exc.status_code,
                "leader_hint": exc.leader_hint,
            },
        )

    async def _verify_rpc(request: Request) -> bytes:
        body_bytes = await request.body()
        verify_internal_request(
            secret=settings.cluster_internal_secret,
            headers=dict(request.headers),
            method=request.method,
            path=request.url.path,
            body_bytes=body_bytes,
        )
        return body_bytes

    # ------------------------------------------------------------------
    # Liveness, Readiness & Node Telemetry
    # ------------------------------------------------------------------
    @app.get("/health/live")
    def liveness() -> Dict[str, Any]:
        return {"status": "alive", "node_id": settings.node_id}

    @app.get("/health/ready")
    async def readiness() -> Dict[str, Any]:
        st = await raft.get_status()
        return {
            "status": "ready",
            "node_id": settings.node_id,
            "role": st["role"],
            "term": st["term"],
            "has_quorum": st["has_quorum"],
        }

    @app.get("/metrics")
    async def metrics() -> Dict[str, Any]:
        st = await raft.get_status()
        return {
            "node_id": settings.node_id,
            "term": st["term"],
            "role": st["role"],
            "commit_index": st["commit_index"],
            "last_applied": st["last_applied"],
            "last_log_index": st["last_log_index"],
            "snapshot_index": st["snapshot_index"],
            "election_count": st["election_count"],
            "total_rpcs": st["total_rpcs"],
            "failed_rpcs": st["failed_rpcs"],
            "avg_rpc_latency_ms": st["avg_rpc_latency_ms"],
        }

    @app.get("/node/status")
    async def get_status() -> Dict[str, Any]:
        return await raft.get_status()

    # ------------------------------------------------------------------
    # Authenticated Inter-Node Raft RPC Endpoints
    # ------------------------------------------------------------------
    @app.post("/internal/raft/request-vote")
    async def rpc_request_vote(request: Request) -> Dict[str, Any]:
        raw = await _verify_rpc(request)
        payload = RequestVotePayload.model_validate_json(raw)
        return await raft.handle_request_vote(
            term=payload.term,
            candidate_id=payload.candidate_id,
            last_log_index=payload.last_log_index,
            last_log_term=payload.last_log_term,
        )

    @app.post("/internal/raft/append-entries")
    async def rpc_append_entries(request: Request) -> Dict[str, Any]:
        raw = await _verify_rpc(request)
        payload = AppendEntriesPayload.model_validate_json(raw)
        return await raft.handle_append_entries(
            term=payload.term,
            leader_id=payload.leader_id,
            prev_log_index=payload.prev_log_index,
            prev_log_term=payload.prev_log_term,
            entries=payload.entries,
            leader_commit=payload.leader_commit,
        )

    @app.post("/internal/raft/install-snapshot")
    async def rpc_install_snapshot(request: Request) -> Dict[str, Any]:
        raw = await _verify_rpc(request)
        payload = InstallSnapshotPayload.model_validate_json(raw)
        return await raft.handle_install_snapshot(
            term=payload.term,
            leader_id=payload.leader_id,
            last_included_index=payload.last_included_index,
            last_included_term=payload.last_included_term,
            snapshot_doc=payload.snapshot_doc,
        )

    @app.post("/internal/raft/faults")
    async def rpc_configure_faults(request: Request) -> Dict[str, Any]:
        raw = await _verify_rpc(request)
        payload = NodeFaultPayload.model_validate_json(raw)
        return await raft.configure_faults(
            blocked_peers=payload.blocked_peers,
            delay_ms=payload.delay_ms,
            packet_loss_pct=payload.packet_loss_pct,
            clear_all=payload.clear_all,
        )

    @app.post("/internal/raft/election")
    async def rpc_trigger_election(request: Request) -> Dict[str, Any]:
        await _verify_rpc(request)
        return await raft.start_election(reason="Manual election requested via gateway")

    @app.post("/internal/raft/snapshot")
    async def rpc_trigger_snapshot(request: Request) -> Dict[str, Any]:
        await _verify_rpc(request)
        snap = await raft.trigger_snapshot()
        return {
            "created": snap is not None,
            "snapshot_index": raft.snapshot_index,
            "snapshot_term": raft.snapshot_term,
        }

    # ------------------------------------------------------------------
    # Client Read/Write Endpoints (Authenticated from Gateway/Client)
    # ------------------------------------------------------------------
    @app.post("/node/client/write")
    async def client_write(request: Request) -> Dict[str, Any]:
        raw = await _verify_rpc(request)
        payload = NodeWritePayload.model_validate_json(raw)
        return await raft.propose_write(
            command_type=payload.command_type,
            key=payload.key,
            value=payload.value,
            expected_version=payload.expected_version,
            expected_term=payload.expected_term,
            idempotency_key=payload.idempotency_key,
            is_demo=payload.is_demo,
        )

    @app.get("/node/client/read")
    async def client_read(
        request: Request,
        key: Optional[str] = Query(default=None),
        consistency: Literal["linearizable", "local"] = Query(default="linearizable"),
    ) -> Dict[str, Any]:
        await _verify_rpc(request)
        return await raft.linearizable_read(key=key, consistency=consistency)

    return app


app = create_node_app()
