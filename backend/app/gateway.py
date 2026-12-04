"""Distributed Control-Plane Gateway coordinating and monitoring 3 independent Raft HTTP nodes."""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import IO, Any, Dict, List, Literal, Optional, Tuple
from urllib.parse import urlparse

import httpx

from .cluster import ClusterOperationError, DEMO_ENTRIES, LINK_PAIRS, NODE_IDS, NODE_LABELS
from .config import Settings
from .models import (
    ClusterEventResponse,
    ClusterOverview,
    ElectionResult,
    EventListResponse,
    LocalRegistryItem,
    LogEntryResponse,
    NetworkLink,
    NodeActionResult,
    NodeReplicationStatus,
    NodeState,
    PartitionResult,
    RegistryEntryResponse,
    RegistryListResponse,
    ReplicationStatusResponse,
    WriteOperationResult,
)
from .security import configure_structured_logging, sign_internal_request


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _link_key(u: str, v: str) -> Tuple[str, str]:
    return (u, v) if u < v else (v, u)


def _is_port_listening(host: str, port: int, timeout: float = 0.15) -> bool:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        return sock.connect_ex((host, port)) == 0
    except OSError:
        return False
    finally:
        sock.close()


def _can_bind_port(host: str, port: int) -> bool:
    """Return True if (host, port) can be bound by a new server process."""
    if _is_port_listening(host, port):
        return False
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        if sys.platform == "win32" and hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        sock.bind((host, port))
        return True
    except OSError:
        return False
    finally:
        sock.close()


class DistributedGateway:
    """HTTP-based control plane communicating with independent Raft node processes."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.node_urls = settings.parse_node_urls()
        self.logger = configure_structured_logging("quorumvault.gateway")
        self._client: Optional[httpx.AsyncClient] = None
        self._status_client: Optional[httpx.AsyncClient] = None
        self._procs: Dict[str, subprocess.Popen[Any]] = {}
        self._proc_logs: Dict[str, IO[str]] = {}
        self._lifecycle_locks: Dict[str, asyncio.Lock] = {nid: asyncio.Lock() for nid in NODE_IDS}
        self._links: Dict[Tuple[str, str], bool] = {pair: True for pair in LINK_PAIRS}
        self._last_known_nodes: Dict[str, Dict[str, Any]] = {}
        self._gateway_events: List[Dict[str, Any]] = []
        self._event_seq = 100000
        self._request_latencies_ms: List[float] = []
        self._failed_requests = 0
        self._total_requests = 0
        self._seeded = False

    def _record_gateway_event(
        self,
        category: str,
        description: str,
        node_id: Optional[str] = None,
        term: Optional[int] = None,
        index: Optional[int] = None,
        success: bool = True,
    ) -> None:
        self._event_seq += 1
        self._gateway_events.append(
            {
                "id": self._event_seq,
                "timestamp": _utc_now(),
                "category": category,
                "node_id": node_id,
                "description": description,
                "operation": None,
                "index": index,
                "term": term,
                "success": success,
            }
        )
        if len(self._gateway_events) > 200:
            self._gateway_events = self._gateway_events[-200:]

    def record_http_metric(self, latency_ms: float, status_code: int) -> None:
        self._total_requests += 1
        if status_code >= 400:
            self._failed_requests += 1
        self._request_latencies_ms.append(round(latency_ms, 2))
        if len(self._request_latencies_ms) > 200:
            self._request_latencies_ms = self._request_latencies_ms[-200:]

    # ------------------------------------------------------------------
    # Lifecycle & Subprocess Node Supervision
    # ------------------------------------------------------------------
    async def start(self) -> None:
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(connect=0.8, read=2.5, write=1.5, pool=1.5),
            verify=self.settings.tls_verify,
        )
        self._status_client = httpx.AsyncClient(
            timeout=httpx.Timeout(connect=0.45, read=1.5, write=0.5, pool=0.5),
            verify=self.settings.tls_verify,
        )
        if self.settings.supervise_local_nodes:
            for nid in NODE_IDS:
                if nid in self.node_urls:
                    self._spawn_node_process(nid)

        await self._wait_for_initial_cluster()

        if self.settings.seed_demo_data and not self._seeded:
            await self._seed_demo_entries_if_empty()

    async def stop(self) -> None:
        if self.settings.supervise_local_nodes:
            for nid in list(self._procs.keys()):
                self._terminate_node_process(nid)
        if self._client:
            await self._client.aclose()
            self._client = None
        if self._status_client:
            await self._status_client.aclose()
            self._status_client = None

    def _node_host_port(self, node_id: str) -> Tuple[str, int]:
        url = self.node_urls[node_id]
        parsed = urlparse(url)
        return (parsed.hostname or "127.0.0.1"), int(parsed.port or 8001)

    def _node_log_path(self, node_id: str) -> Path:
        node_dir = self.settings.resolved_data_dir / node_id
        node_dir.mkdir(parents=True, exist_ok=True)
        return node_dir / "node_process.log"

    def _read_log_tail(self, node_id: str, max_lines: int = 12) -> str:
        log_path = self._node_log_path(node_id)
        if not log_path.exists():
            return ""
        try:
            lines = log_path.read_text(encoding="utf-8", errors="replace").splitlines()
            return " | ".join(lines[-max_lines:]).strip()
        except Exception:
            return ""

    def _spawn_node_process(self, node_id: str) -> None:
        existing = self._procs.get(node_id)
        if existing is not None:
            if existing.poll() is None:
                return
            self._cleanup_process_handle(node_id)

        host, port = self._node_host_port(node_id)
        if not _can_bind_port(host, port):
            raise ClusterOperationError(
                409,
                f"Port {port} for {NODE_LABELS[node_id]} is already in use by another process.",
            )

        peers_str = ",".join(f"{k}={v}" for k, v in self.node_urls.items() if k != node_id)

        env = os.environ.copy()
        env["NODE_ID"] = node_id
        env["NODE_PORT"] = str(port)
        env["PEERS"] = peers_str
        env["DATA_DIR"] = str(self.settings.resolved_data_dir)
        env["APP_ENV"] = self.settings.app_env
        env["CLUSTER_INTERNAL_SECRET"] = self.settings.cluster_internal_secret
        env["ELECTION_TIMEOUT_MIN_MS"] = str(self.settings.election_timeout_min_ms)
        env["ELECTION_TIMEOUT_MAX_MS"] = str(self.settings.election_timeout_max_ms)
        env["RAFT_HEARTBEAT_INTERVAL_MS"] = str(self.settings.raft_heartbeat_interval_ms)
        env["RPC_TIMEOUT_MS"] = str(self.settings.rpc_timeout_ms)
        env["SNAPSHOT_THRESHOLD"] = str(self.settings.snapshot_threshold)

        log_file = self._node_log_path(node_id).open("a", encoding="utf-8")
        self._proc_logs[node_id] = log_file

        backend_root = Path(__file__).resolve().parent.parent
        proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "app.node_server:app",
                "--host",
                host,
                "--port",
                str(port),
                "--log-level",
                "warning",
            ],
            cwd=str(backend_root),
            env=env,
            stdout=log_file,
            stderr=log_file,
        )
        self._procs[node_id] = proc
        self.logger.info(
            "Spawned independent Raft node process",
            extra={"extra_fields": {"node_id": node_id, "pid": proc.pid, "port": port}},
        )

    def _cleanup_process_handle(self, node_id: str) -> None:
        self._procs.pop(node_id, None)
        fh = self._proc_logs.pop(node_id, None)
        if fh is not None:
            try:
                fh.close()
            except Exception:
                pass

    def _terminate_node_process(self, node_id: str) -> None:
        proc = self._procs.get(node_id)
        if proc is not None:
            pid = proc.pid
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    try:
                        proc.wait(timeout=1.5)
                    except subprocess.TimeoutExpired:
                        pass
            # On Windows, venv python.exe is a shim launching a grandchild python.exe;
            # taskkill /T guarantees the entire process tree releases the TCP port.
            if sys.platform == "win32":
                try:
                    subprocess.run(
                        ["taskkill", "/PID", str(pid), "/T", "/F"],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        timeout=3.0,
                    )
                except Exception:
                    pass
            self._cleanup_process_handle(node_id)

        if node_id in self.node_urls:
            host, port = self._node_host_port(node_id)
            deadline = time.monotonic() + 4.0
            while time.monotonic() < deadline and _is_port_listening(host, port):
                time.sleep(0.1)

    async def _wait_for_initial_cluster(self) -> None:
        deadline = time.monotonic() + 18.0
        while time.monotonic() < deadline:
            statuses = await self._fetch_all_node_statuses()
            online = [s for s in statuses.values() if s is not None]
            leaders = [s for s in online if s.get("role") == "leader"]
            if len(online) >= 2 and len(leaders) >= 1:
                return
            await asyncio.sleep(0.25)

    async def _seed_demo_entries_if_empty(self) -> None:
        statuses = await self._fetch_all_node_statuses()
        leader_id = self._pick_active_leader_id(statuses)
        if not leader_id:
            return
        leader_st = statuses[leader_id]
        if leader_st and (leader_st["commit_index"] > 0 or len(leader_st["kv_state"]) > 0):
            self._seeded = True
            return

        for key, value in DEMO_ENTRIES:
            try:
                await self._call_node_write(
                    node_id=leader_id,
                    command_type="CREATE",
                    key=key,
                    value=value,
                    is_demo=True,
                )
            except ClusterOperationError:
                break
        self._seeded = True

    # ------------------------------------------------------------------
    # Signed HTTP Calls to Raft Nodes
    # ------------------------------------------------------------------
    async def _signed_node_request(
        self,
        node_id: str,
        method: str,
        path: str,
        json_body: Optional[Dict[str, Any]] = None,
        query: Optional[Dict[str, str]] = None,
    ) -> httpx.Response:
        if not self._client:
            raise ClusterOperationError(503, "Gateway HTTP client not initialized.")
        base = self.node_urls.get(node_id)
        if not base:
            raise ClusterOperationError(404, f"Unknown node '{node_id}'.")

        raw_bytes = (
            json.dumps(json_body, separators=(",", ":")).encode("utf-8")
            if json_body is not None
            else b""
        )
        headers = sign_internal_request(
            secret=self.settings.cluster_internal_secret,
            sender_node_id="gateway",
            method=method,
            path=path,
            body_bytes=raw_bytes,
        )
        if json_body is not None:
            headers["Content-Type"] = "application/json"

        try:
            return await self._client.request(
                method=method,
                url=f"{base}{path}",
                content=raw_bytes if json_body is not None else None,
                params=query,
                headers=headers,
            )
        except httpx.RequestError as exc:
            raise ClusterOperationError(
                503, f"{NODE_LABELS.get(node_id, node_id)} is unreachable: {exc}"
            ) from exc

    async def _fetch_node_status(self, node_id: str) -> Optional[Dict[str, Any]]:
        client = self._status_client or self._client
        if not client:
            return None
        base = self.node_urls.get(node_id)
        if not base:
            return None
        try:
            resp = await client.get(f"{base}/node/status")
            if resp.status_code == 200:
                data = resp.json()
                self._last_known_nodes[node_id] = data
                return data
        except Exception:
            return None
        return None

    async def _fetch_all_node_statuses(self) -> Dict[str, Optional[Dict[str, Any]]]:
        results = await asyncio.gather(*(self._fetch_node_status(nid) for nid in NODE_IDS))
        return dict(zip(NODE_IDS, results))

    def _pick_active_leader_id(self, statuses: Dict[str, Optional[Dict[str, Any]]]) -> Optional[str]:
        online = [s for s in statuses.values() if s is not None]
        if not online:
            return None
        max_term = max(int(s["term"]) for s in online)
        leaders = [
            s
            for s in online
            if s.get("role") == "leader"
            and int(s.get("term", 0)) >= max_term
            and s.get("has_quorum", False)
        ]
        if not leaders:
            return None
        leaders.sort(key=lambda s: (-int(s["term"]), -int(s["commit_index"]), NODE_IDS.index(s["node_id"])))
        return str(leaders[0]["node_id"])

    # ------------------------------------------------------------------
    # Aggregated Overview, Nodes, Replication & Events
    # ------------------------------------------------------------------
    async def get_overview(self) -> ClusterOverview:
        statuses = await self._fetch_all_node_statuses()
        return self._overview_from_statuses(statuses)

    def _overview_from_statuses(
        self, statuses: Dict[str, Optional[Dict[str, Any]]]
    ) -> ClusterOverview:
        active_leader = self._pick_active_leader_id(statuses)

        online_list = [s for s in statuses.values() if s is not None]
        max_term = max((int(s["term"]) for s in online_list), default=1)
        committed_index = max((int(s["commit_index"]) for s in online_list), default=0)
        latest_log_index = max((int(s["last_log_index"]) for s in online_list), default=0)

        node_states: List[NodeState] = []
        for nid in NODE_IDS:
            st = statuses[nid]
            if st is None:
                cached = self._last_known_nodes.get(nid, {})
                c_idx = int(cached.get("commit_index", 0))
                node_states.append(
                    NodeState(
                        node_id=nid,
                        label=NODE_LABELS[nid],
                        status="offline",
                        role="follower",
                        term=int(cached.get("term", max_term)),
                        voted_for=cached.get("voted_for"),
                        last_heartbeat=None,
                        replication_index=int(cached.get("last_log_index", c_idx)),
                        commit_index=c_idx,
                        last_applied=int(cached.get("last_applied", c_idx)),
                        snapshot_index=int(cached.get("snapshot_index", 0)),
                        snapshot_term=int(cached.get("snapshot_term", 0)),
                        has_quorum=False,
                        is_stale_leader=False,
                        reachable_nodes=[],
                        connectivity={p: False for p in NODE_IDS if p != nid},
                        local_registry={
                            k: LocalRegistryItem(**v)
                            for k, v in cached.get("kv_state", {}).items()
                        },
                        uncommitted_count=0,
                        lag=max(0, committed_index - c_idx),
                    )
                )
            else:
                c_idx = int(st["commit_index"])
                is_stale = (
                    st["role"] == "leader"
                    and (not st["has_quorum"] or (active_leader is not None and active_leader != nid))
                )
                node_states.append(
                    NodeState(
                        node_id=nid,
                        label=NODE_LABELS[nid],
                        status="online",
                        role=st["role"],
                        term=int(st["term"]),
                        voted_for=st.get("voted_for"),
                        last_heartbeat=st.get("last_heartbeat"),
                        replication_index=int(st["last_log_index"]),
                        commit_index=c_idx,
                        last_applied=int(st.get("last_applied", c_idx)),
                        snapshot_index=int(st.get("snapshot_index", 0)),
                        snapshot_term=int(st.get("snapshot_term", 0)),
                        has_quorum=bool(st["has_quorum"]),
                        is_stale_leader=is_stale,
                        reachable_nodes=st["reachable_nodes"],
                        connectivity=st["connectivity"],
                        local_registry={
                            k: LocalRegistryItem(**v) for k, v in st.get("kv_state", {}).items()
                        },
                        uncommitted_count=int(st.get("uncommitted_count", 0)),
                        lag=max(0, committed_index - c_idx),
                        election_count=int(st.get("election_count", 0)),
                        total_rpcs=int(st.get("total_rpcs", 0)),
                        failed_rpcs=int(st.get("failed_rpcs", 0)),
                        avg_rpc_latency_ms=float(st.get("avg_rpc_latency_ms", 0.0)),
                        network_delay_ms=int(st.get("network_delay_ms", 0)),
                        packet_loss_pct=float(st.get("packet_loss_pct", 0.0)),
                        next_index=st.get("next_index", {}),
                        match_index=st.get("match_index", {}),
                    )
                )

        healthy_nodes = sum(1 for n in node_states if n.status == "online")
        failed_nodes = len(node_states) - healthy_nodes
        has_quorum = active_leader is not None
        partition_active = any(not v for v in self._links.values())
        any_lag = any(n.lag > 0 or n.uncommitted_count > 0 for n in node_states)

        if not has_quorum:
            cluster_health = "no_quorum" if healthy_nodes > 0 else "critical"
        elif failed_nodes > 0 or partition_active:
            cluster_health = "degraded"
        elif any_lag:
            cluster_health = "recovering"
        else:
            cluster_health = "healthy"

        if not has_quorum:
            replication_health = "unavailable"
        elif any(n.status == "online" and (n.lag > 0 or n.uncommitted_count > 0) for n in node_states):
            replication_health = "lagging"
        elif failed_nodes > 0 or partition_active:
            replication_health = "degraded"
        else:
            replication_health = "synced"

        authoritative_kv = self._pick_authoritative_kv(statuses, active_leader)
        links = [
            NetworkLink(
                source=u,
                target=v,
                connected=self._links[(u, v)],
                active_traffic=(
                    self._links[(u, v)]
                    and statuses.get(u) is not None
                    and statuses.get(v) is not None
                    and active_leader in (u, v)
                ),
            )
            for (u, v) in LINK_PAIRS
        ]

        return ClusterOverview(
            cluster_health=cluster_health,  # type: ignore[arg-type]
            replication_health=replication_health,  # type: ignore[arg-type]
            total_nodes=len(NODE_IDS),
            healthy_nodes=healthy_nodes,
            failed_nodes=failed_nodes,
            quorum_size=2,
            has_quorum=has_quorum,
            current_leader=active_leader,
            current_leader_label=NODE_LABELS[active_leader] if active_leader else None,
            current_term=max_term,
            committed_index=committed_index,
            latest_log_index=latest_log_index,
            total_keys=len(authoritative_kv),
            partition_active=partition_active,
            links=links,
            nodes=node_states,
        )

    def _pick_authoritative_kv(
        self,
        statuses: Dict[str, Optional[Dict[str, Any]]],
        active_leader: Optional[str],
    ) -> Dict[str, Dict[str, Any]]:
        if active_leader and statuses.get(active_leader):
            return dict(statuses[active_leader]["kv_state"])
        online = [s for s in statuses.values() if s is not None]
        if online:
            best = max(online, key=lambda s: (int(s["commit_index"]), int(s["term"])))
            return dict(best["kv_state"])
        if self._last_known_nodes:
            best_cached = max(
                self._last_known_nodes.values(),
                key=lambda s: (int(s.get("commit_index", 0)), int(s.get("term", 0))),
            )
            return dict(best_cached.get("kv_state", {}))
        return {}

    async def get_node_detail(self, node_id: str) -> NodeState:
        if node_id not in NODE_IDS:
            raise ClusterOperationError(404, f"Unknown node '{node_id}'.")
        ov = await self.get_overview()
        for n in ov.nodes:
            if n.node_id == node_id:
                return n
        raise ClusterOperationError(404, f"Unknown node '{node_id}'.")

    # ------------------------------------------------------------------
    # Registry CRUD via Raft Consensus
    # ------------------------------------------------------------------
    async def list_registry(
        self,
        search: Optional[str] = None,
        status_filter: Optional[str] = None,
    ) -> RegistryListResponse:
        statuses = await self._fetch_all_node_statuses()
        return self._registry_from_statuses(statuses, search=search, status_filter=status_filter)

    def _registry_from_statuses(
        self,
        statuses: Dict[str, Optional[Dict[str, Any]]],
        search: Optional[str] = None,
        status_filter: Optional[str] = None,
    ) -> RegistryListResponse:
        active_leader = self._pick_active_leader_id(statuses)
        kv = self._pick_authoritative_kv(statuses, active_leader)
        committed_index = max(
            (int(s["commit_index"]) for s in statuses.values() if s is not None),
            default=0,
        )
        all_online_and_connected = (
            all(statuses.get(nid) is not None for nid in NODE_IDS)
            and not any(not v for v in self._links.values())
        )

        entries: List[RegistryEntryResponse] = []
        for item in kv.values():
            key = item["key"]
            replicated_nodes = []
            for nid in NODE_IDS:
                st = statuses.get(nid) or self._last_known_nodes.get(nid)
                if not st:
                    continue
                n_kv = st.get("kv_state", {})
                if (
                    key in n_kv
                    and int(n_kv[key]["commit_index"]) >= int(item["commit_index"])
                    and int(n_kv[key]["version"]) == int(item["version"])
                ):
                    replicated_nodes.append(nid)

            if len(replicated_nodes) == len(NODE_IDS) and all_online_and_connected:
                rep_status = "fully_replicated"
            elif len(replicated_nodes) >= 2:
                rep_status = "quorum_committed"
            else:
                rep_status = "lagging"

            entries.append(
                RegistryEntryResponse(
                    key=item["key"],
                    value=item["value"],
                    version=int(item["version"]),
                    commit_index=int(item["commit_index"]),
                    term=int(item["term"]),
                    updated_at=item["updated_at"],
                    updated_by_node=item["updated_by_node"],
                    replicated_nodes=replicated_nodes,
                    replication_status=rep_status,  # type: ignore[arg-type]
                    is_demo=bool(item.get("is_demo", False)),
                )
            )

        if search:
            q = search.strip().lower()
            entries = [e for e in entries if q in e.key.lower() or q in e.value.lower()]
        if status_filter and status_filter != "all":
            entries = [e for e in entries if e.replication_status == status_filter]
        entries.sort(key=lambda e: e.key)

        return RegistryListResponse(
            entries=entries,
            total=len(entries),
            committed_index=committed_index,
        )

    async def get_registry_key(
        self,
        key: str,
        consistency: Literal["linearizable", "local"] = "linearizable",
        node_id: Optional[str] = None,
    ) -> RegistryEntryResponse:
        statuses = await self._fetch_all_node_statuses()
        target = node_id or self._pick_active_leader_id(statuses)
        if consistency == "linearizable":
            if not target:
                raise ClusterOperationError(503, "Quorum unavailable for linearizable read.")
            resp = await self._signed_node_request(
                target,
                "GET",
                "/node/client/read",
                query={"key": key, "consistency": "linearizable"},
            )
            if resp.status_code != 200:
                detail = resp.json().get("detail", "Read failed")
                raise ClusterOperationError(resp.status_code, detail)

        reg = await self.list_registry()
        for e in reg.entries:
            if e.key == key:
                return e
        raise ClusterOperationError(404, f"Registry key '{key}' not found.")

    async def _call_node_write(
        self,
        node_id: str,
        command_type: Literal["CREATE", "UPDATE", "DELETE"],
        key: str,
        value: Optional[str] = None,
        expected_version: Optional[int] = None,
        expected_term: Optional[int] = None,
        idempotency_key: Optional[str] = None,
        is_demo: bool = False,
    ) -> WriteOperationResult:
        resp = await self._signed_node_request(
            node_id,
            "POST",
            "/node/client/write",
            json_body={
                "command_type": command_type,
                "key": key,
                "value": value,
                "expected_version": expected_version,
                "expected_term": expected_term,
                "idempotency_key": idempotency_key,
                "is_demo": is_demo,
            },
        )
        data = resp.json()
        if resp.status_code != 200:
            raise ClusterOperationError(resp.status_code, data.get("detail", "Write rejected"))

        entry_resp = None
        if command_type != "DELETE":
            try:
                reg = await self.list_registry()
                entry_resp = next((e for e in reg.entries if e.key == key), None)
            except Exception:
                pass

        return WriteOperationResult(**data, entry=entry_resp)

    async def write_key(
        self,
        command_type: Literal["CREATE", "UPDATE", "DELETE"],
        key: str,
        value: Optional[str] = None,
        expected_version: Optional[int] = None,
        target_node_id: Optional[str] = None,
        expected_term: Optional[int] = None,
        idempotency_key: Optional[str] = None,
    ) -> WriteOperationResult:
        statuses = await self._fetch_all_node_statuses()
        chosen = target_node_id or self._pick_active_leader_id(statuses)
        if not chosen:
            online_leaders = [
                nid for nid, st in statuses.items() if st is not None and st.get("role") == "leader"
            ]
            chosen = online_leaders[0] if online_leaders else None
        if not chosen:
            self._record_gateway_event(
                category="write_rejected",
                description=f"{command_type} '{key}' rejected: no online leader available.",
                success=False,
            )
            raise ClusterOperationError(503, "Write rejected: no active Raft leader available.")

        if statuses.get(chosen) is None:
            msg = f"Write rejected: target {NODE_LABELS[chosen]} is offline."
            self._record_gateway_event("write_rejected", msg, node_id=chosen, success=False)
            raise ClusterOperationError(503, msg)

        return await self._call_node_write(
            node_id=chosen,
            command_type=command_type,
            key=key,
            value=value,
            expected_version=expected_version,
            expected_term=expected_term,
            idempotency_key=idempotency_key,
        )

    # ------------------------------------------------------------------
    # Real Process Control, Elections & Partitions
    # ------------------------------------------------------------------
    async def stop_node(self, node_id: str) -> NodeActionResult:
        if node_id not in NODE_IDS:
            raise ClusterOperationError(404, f"Unknown node '{node_id}'.")
        if not self.settings.supervise_local_nodes:
            raise ClusterOperationError(
                501,
                "Nodes run in external containers; use 'docker compose stop <node>' or /api/cluster/partition.",
            )

        async with self._lifecycle_locks[node_id]:
            st = await self._fetch_node_status(node_id)
            if st is None:
                # Ensure any dead/orphaned handle is cleaned up too
                self._terminate_node_process(node_id)
                raise ClusterOperationError(409, f"{NODE_LABELS[node_id]} is already offline.")

            self._terminate_node_process(node_id)
            self._record_gateway_event(
                category="node_stopped",
                node_id=node_id,
                description=f"Terminated OS process for {NODE_LABELS[node_id]}.",
                term=int(st["term"]),
            )
            # Allow surviving nodes time to detect heartbeat timeout & elect new leader if needed
            if st.get("role") == "leader":
                deadline = time.monotonic() + 4.0
                while time.monotonic() < deadline:
                    statuses = await self._fetch_all_node_statuses()
                    if self._pick_active_leader_id(statuses) is not None:
                        break
                    await asyncio.sleep(0.2)

            ov = await self.get_overview()
            return NodeActionResult(
                success=True,
                node_id=node_id,
                status="offline",
                role="follower",
                term=ov.current_term,
                current_leader=ov.current_leader,
                message=(
                    f"{NODE_LABELS[node_id]} process terminated. "
                    + (
                        f"Active leader: {ov.current_leader_label} (Term {ov.current_term})."
                        if ov.current_leader
                        else "No quorum."
                    )
                ),
            )

    async def _check_node_ready(self, node_id: str) -> Optional[Dict[str, Any]]:
        client = self._status_client or self._client
        if not client or node_id not in self.node_urls:
            return None
        base = self.node_urls[node_id]
        try:
            ready = await client.get(f"{base}/health/ready")
            if ready.status_code != 200:
                return None
            st = await client.get(f"{base}/node/status")
            if st.status_code == 200:
                data = st.json()
                self._last_known_nodes[node_id] = data
                return data
        except Exception:
            return None
        return None

    async def restart_node(self, node_id: str) -> NodeActionResult:
        if node_id not in NODE_IDS:
            raise ClusterOperationError(404, f"Unknown node '{node_id}'.")
        if not self.settings.supervise_local_nodes:
            raise ClusterOperationError(
                501,
                "Nodes run in external containers; use 'docker compose start <node>'.",
            )

        async with self._lifecycle_locks[node_id]:
            existing_status = await self._fetch_node_status(node_id)
            if existing_status is not None:
                raise ClusterOperationError(409, f"{NODE_LABELS[node_id]} is already online.")

            # Clean up any stale process handle before checking port and spawning
            if node_id in self._procs:
                self._terminate_node_process(node_id)

            before_commit = int(self._last_known_nodes.get(node_id, {}).get("commit_index", 0))
            self._spawn_node_process(node_id)

            # Wait up to 15s for the child OS process to bind and pass /health/ready + /node/status
            deadline = time.monotonic() + 15.0
            recovered: Optional[Dict[str, Any]] = None
            proc = self._procs.get(node_id)
            while time.monotonic() < deadline:
                if proc is not None and proc.poll() is not None:
                    exit_code = proc.returncode
                    log_tail = self._read_log_tail(node_id)
                    self._cleanup_process_handle(node_id)
                    msg = (
                        f"{NODE_LABELS[node_id]} crashed during startup (exit code {exit_code})."
                        + (f" Log: {log_tail}" if log_tail else "")
                    )
                    self._record_gateway_event("node_restart_failed", msg, node_id=node_id, success=False)
                    raise ClusterOperationError(500, msg)

                recovered = await self._check_node_ready(node_id)
                if recovered is not None:
                    break
                await asyncio.sleep(0.2)

            if recovered is None:
                log_tail = self._read_log_tail(node_id)
                self._terminate_node_process(node_id)
                msg = (
                    f"{NODE_LABELS[node_id]} timed out waiting to become ready after 15s."
                    + (f" Log: {log_tail}" if log_tail else "")
                )
                self._record_gateway_event("node_restart_failed", msg, node_id=node_id, success=False)
                raise ClusterOperationError(504, msg)

            # Re-apply current gateway link faults to the restarted node if any partitions exist
            blocked_for_node = [
                peer for peer in NODE_IDS if peer != node_id and not self._links[_link_key(node_id, peer)]
            ]
            if blocked_for_node:
                await self._signed_node_request(
                    node_id,
                    "POST",
                    "/internal/raft/faults",
                    json_body={"blocked_peers": blocked_for_node},
                )

            # Wait for Raft heartbeats & log replication catch-up with the active leader
            sync_deadline = time.monotonic() + 6.0
            while time.monotonic() < sync_deadline:
                statuses = await self._fetch_all_node_statuses()
                active_leader = self._pick_active_leader_id(statuses)
                node_st = statuses.get(node_id)
                if node_st is not None:
                    recovered = node_st
                    if active_leader is None:
                        break
                    leader_st = statuses.get(active_leader)
                    link_to_leader_up = self._links.get(_link_key(node_id, active_leader), True)
                    if not link_to_leader_up:
                        break
                    if (
                        leader_st is not None
                        and int(node_st["commit_index"]) >= int(leader_st["commit_index"])
                        and node_st["role"] == "follower"
                    ):
                        break
                await asyncio.sleep(0.2)

            ov = await self.get_overview()
            synced = max(0, int(recovered["commit_index"]) - before_commit)

            self._record_gateway_event(
                category="node_restarted",
                node_id=node_id,
                description=(
                    f"{NODE_LABELS[node_id]} restarted and synced to commit #{recovered['commit_index']} "
                    f"(Term {recovered['term']}, role={recovered['role']})."
                ),
                term=int(recovered["term"]),
                index=int(recovered["commit_index"]),
            )
            return NodeActionResult(
                success=True,
                node_id=node_id,
                status="online",
                role=recovered["role"],
                term=int(recovered["term"]),
                current_leader=ov.current_leader,
                synced_entries=synced,
                message=(
                    f"{NODE_LABELS[node_id]} restarted as {recovered['role']} "
                    f"(commit #{recovered['commit_index']}, Term {recovered['term']})."
                ),
            )

    async def trigger_election(self, candidate_node_id: Optional[str] = None) -> ElectionResult:
        statuses = await self._fetch_all_node_statuses()
        target = candidate_node_id
        if target is None:
            online = [nid for nid, st in statuses.items() if st is not None]
            if not online:
                raise ClusterOperationError(503, "No online nodes available for election.")
            # Prefer a node that is currently a follower or has highest commit_index
            online.sort(key=lambda nid: (-int(statuses[nid]["commit_index"]), NODE_IDS.index(nid)))
            target = online[0]
        elif statuses.get(target) is None:
            raise ClusterOperationError(409, f"{NODE_LABELS[target]} is offline.")

        resp = await self._signed_node_request(target, "POST", "/internal/raft/election")
        data = resp.json()
        await asyncio.sleep(0.3)
        ov = await self.get_overview()
        return ElectionResult(
            success=bool(data.get("won")) or ov.current_leader is not None,
            elected_leader=ov.current_leader,
            elected_leader_label=ov.current_leader_label,
            term=ov.current_term,
            voters=data.get("voters", []),
            message=(
                f"{ov.current_leader_label} leads Term {ov.current_term}."
                if ov.current_leader
                else "Election did not achieve majority quorum."
            ),
        )

    async def create_partition(
        self,
        isolate_node_id: Optional[str] = None,
        blocked_links: Optional[List[List[str]]] = None,
    ) -> PartitionResult:
        if isolate_node_id is None and not blocked_links:
            raise ClusterOperationError(400, "Provide either isolate_node_id or blocked_links.")

        pairs_to_sever: List[Tuple[str, str]] = []
        if isolate_node_id is not None:
            if isolate_node_id not in NODE_IDS:
                raise ClusterOperationError(404, f"Unknown node '{isolate_node_id}'.")
            pairs_to_sever.extend(pair for pair in LINK_PAIRS if isolate_node_id in pair)

        if blocked_links:
            for pair_list in blocked_links:
                if len(pair_list) != 2 or pair_list[0] == pair_list[1]:
                    raise ClusterOperationError(400, f"Invalid link pair: {pair_list}")
                u, v = pair_list[0], pair_list[1]
                if u not in NODE_IDS or v not in NODE_IDS:
                    raise ClusterOperationError(404, f"Unknown node in link pair: {pair_list}")
                p = _link_key(u, v)
                if p not in pairs_to_sever:
                    pairs_to_sever.append(p)

        changed = sum(1 for p in pairs_to_sever if self._links.get(p, False))
        if changed == 0:
            raise ClusterOperationError(409, "Requested network partition is already active.")

        for p in pairs_to_sever:
            self._links[p] = False

        await self._sync_fault_matrix_to_nodes()
        self._record_gateway_event(
            category="partition_created",
            node_id=isolate_node_id,
            description=f"Network partition applied across {len(pairs_to_sever)} link(s).",
        )

        # Wait for Raft election timeout if the leader was isolated
        await asyncio.sleep(min(2.6, (self.settings.election_timeout_max_ms / 1000.0) + 0.35))
        ov = await self.get_overview()
        return PartitionResult(
            success=True,
            partition_active=ov.partition_active,
            links=ov.links,
            current_leader=ov.current_leader,
            current_term=ov.current_term,
            has_quorum=ov.has_quorum,
            message=(
                f"Partition enforced on {len(pairs_to_sever)} link(s). "
                + (f"Active leader: {ov.current_leader_label} (Term {ov.current_term})." if ov.current_leader else "No quorum.")
            ),
        )

    async def heal_partitions(self) -> PartitionResult:
        for pair in LINK_PAIRS:
            self._links[pair] = True
        statuses = await self._fetch_all_node_statuses()
        for nid in NODE_IDS:
            if statuses.get(nid) is not None:
                await self._signed_node_request(
                    nid,
                    "POST",
                    "/internal/raft/faults",
                    json_body={"clear_all": True},
                )
        self._record_gateway_event(
            category="partition_healed",
            description="Cleared all network partitions and fault rules across live nodes.",
        )
        await asyncio.sleep(0.8)
        ov = await self.get_overview()
        return PartitionResult(
            success=True,
            partition_active=False,
            links=ov.links,
            current_leader=ov.current_leader,
            current_term=ov.current_term,
            has_quorum=ov.has_quorum,
            message=f"All partitions healed. Active leader: {ov.current_leader_label or 'None'} (Term {ov.current_term}).",
        )

    async def configure_network_faults(
        self,
        node_id: Optional[str] = None,
        delay_ms: Optional[int] = None,
        packet_loss_pct: Optional[float] = None,
        clear_all: bool = False,
    ) -> Dict[str, Any]:
        if clear_all:
            return (await self.heal_partitions()).model_dump()

        targets = [node_id] if node_id else NODE_IDS
        statuses = await self._fetch_all_node_statuses()
        updated = []
        for nid in targets:
            if statuses.get(nid) is not None:
                resp = await self._signed_node_request(
                    nid,
                    "POST",
                    "/internal/raft/faults",
                    json_body={"delay_ms": delay_ms, "packet_loss_pct": packet_loss_pct},
                )
                updated.append(resp.json())
        self._record_gateway_event(
            category="network_fault_configured",
            node_id=node_id,
            description=f"Network fault rules applied (delay={delay_ms}ms, loss={packet_loss_pct}%).",
        )
        return {"updated": updated}

    async def trigger_node_snapshot(self, node_id: str) -> Dict[str, Any]:
        if node_id not in NODE_IDS:
            raise ClusterOperationError(404, f"Unknown node '{node_id}'.")
        resp = await self._signed_node_request(node_id, "POST", "/internal/raft/snapshot")
        return resp.json()

    async def _sync_fault_matrix_to_nodes(self) -> None:
        statuses = await self._fetch_all_node_statuses()
        for nid in NODE_IDS:
            if statuses.get(nid) is None:
                continue
            blocked = [p for p in NODE_IDS if p != nid and not self._links[_link_key(nid, p)]]
            await self._signed_node_request(
                nid,
                "POST",
                "/internal/raft/faults",
                json_body={"blocked_peers": blocked},
            )

    # ------------------------------------------------------------------
    # Replication, Events & Metrics
    # ------------------------------------------------------------------
    async def get_replication_status(self) -> ReplicationStatusResponse:
        statuses = await self._fetch_all_node_statuses()
        return self._replication_from_statuses(statuses)

    def _replication_from_statuses(
        self, statuses: Dict[str, Optional[Dict[str, Any]]]
    ) -> ReplicationStatusResponse:
        active_leader = self._pick_active_leader_id(statuses)
        online = [s for s in statuses.values() if s is not None]
        committed_index = max((int(s["commit_index"]) for s in online), default=0)
        latest_log_index = max((int(s["last_log_index"]) for s in online), default=0)
        current_term = max((int(s["term"]) for s in online), default=1)

        nodes_rep: List[NodeReplicationStatus] = []
        for nid in NODE_IDS:
            st = statuses[nid]
            if st is None:
                cached = self._last_known_nodes.get(nid, {})
                c_idx = int(cached.get("commit_index", 0))
                lag = max(0, committed_index - c_idx)
                nodes_rep.append(
                    NodeReplicationStatus(
                        node_id=nid,
                        label=NODE_LABELS[nid],
                        status="offline",
                        role="follower",
                        term=int(cached.get("term", current_term)),
                        replication_index=int(cached.get("last_log_index", c_idx)),
                        commit_index=c_idx,
                        lag=lag,
                        uncommitted_entries=0,
                        synced=False,
                    )
                )
            else:
                c_idx = int(st["commit_index"])
                uncomm = int(st.get("uncommitted_count", 0))
                lag = max(0, committed_index - c_idx)
                nodes_rep.append(
                    NodeReplicationStatus(
                        node_id=nid,
                        label=NODE_LABELS[nid],
                        status="online",
                        role=st["role"],
                        term=int(st["term"]),
                        replication_index=int(st["last_log_index"]),
                        commit_index=c_idx,
                        lag=lag,
                        uncommitted_entries=uncomm,
                        synced=(lag == 0 and uncomm == 0),
                    )
                )

        # Build log_entries from authoritative leader or highest-log node
        log_source = statuses.get(active_leader) if active_leader else (
            max(online, key=lambda s: int(s["last_log_index"])) if online else None
        )
        raw_logs = log_source.get("log_entries", []) if log_source else []
        log_responses: List[LogEntryResponse] = []
        uncommitted_responses: List[LogEntryResponse] = []
        for e in reversed(raw_logs):
            idx = int(e["index"])
            is_comm = idx <= committed_index
            acks = [
                nid
                for nid in NODE_IDS
                if statuses.get(nid) is not None and int(statuses[nid]["last_log_index"]) >= idx
            ]
            item = LogEntryResponse(
                index=idx,
                term=int(e["term"]),
                operation=e["command_type"],
                key=e["key"],
                value=e.get("value"),
                version=int(e["version"]),
                status="committed" if is_comm else "uncommitted",
                acks=acks,
                leader_id=active_leader or str(log_source["node_id"]),
                timestamp=e["timestamp"],
            )
            log_responses.append(item)
            if not is_comm:
                uncommitted_responses.append(item)

        return ReplicationStatusResponse(
            committed_index=committed_index,
            latest_log_index=latest_log_index,
            quorum_size=2,
            has_quorum=active_leader is not None,
            current_leader=active_leader,
            current_term=current_term,
            nodes=nodes_rep,
            log_entries=log_responses,
            uncommitted_entries=uncommitted_responses,
        )

    async def get_events(
        self,
        limit: int = 100,
        category: Optional[str] = None,
        node_id: Optional[str] = None,
    ) -> EventListResponse:
        statuses = await self._fetch_all_node_statuses()
        return self._events_from_statuses(statuses, limit=limit, category=category, node_id=node_id)

    def _events_from_statuses(
        self,
        statuses: Dict[str, Optional[Dict[str, Any]]],
        limit: int = 100,
        category: Optional[str] = None,
        node_id: Optional[str] = None,
    ) -> EventListResponse:
        merged: List[Dict[str, Any]] = list(self._gateway_events)
        for nid in NODE_IDS:
            st = statuses.get(nid) or self._last_known_nodes.get(nid)
            if st:
                for ev in st.get("events", []):
                    merged.append(
                        {
                            "id": int(ev["id"]) + (NODE_IDS.index(nid) + 1) * 1000000,
                            "timestamp": ev["timestamp"],
                            "category": ev["category"],
                            "node_id": nid,
                            "description": ev["description"],
                            "operation": None,
                            "index": ev.get("index"),
                            "term": ev.get("term"),
                            "success": bool(ev.get("success", True)),
                        }
                    )

        if category and category != "all":
            merged = [e for e in merged if e["category"] == category]
        if node_id and node_id != "all":
            merged = [e for e in merged if e["node_id"] == node_id]

        merged.sort(key=lambda e: e["timestamp"], reverse=True)
        sliced = merged[:limit]
        return EventListResponse(
            events=[ClusterEventResponse(**e) for e in sliced],
            total=len(merged),
        )

    async def get_dashboard_bundle(self, event_limit: int = 100) -> Dict[str, Any]:
        """Fetch all node statuses once and build a consistent snapshot for WebSockets."""
        statuses = await self._fetch_all_node_statuses()
        return {
            "overview": self._overview_from_statuses(statuses).model_dump(),
            "registry": self._registry_from_statuses(statuses).model_dump(),
            "replication": self._replication_from_statuses(statuses).model_dump(),
            "events": self._events_from_statuses(statuses, limit=event_limit).model_dump(),
        }

    async def get_observability_metrics(self) -> Dict[str, Any]:
        statuses = await self._fetch_all_node_statuses()
        ov = self._overview_from_statuses(statuses)
        avg_gw_lat = (
            round(sum(self._request_latencies_ms) / len(self._request_latencies_ms), 2)
            if self._request_latencies_ms
            else 0.0
        )
        return {
            "cluster_health": ov.cluster_health,
            "has_quorum": ov.has_quorum,
            "current_leader": ov.current_leader,
            "current_term": ov.current_term,
            "committed_index": ov.committed_index,
            "gateway": {
                "total_requests": self._total_requests,
                "failed_requests": self._failed_requests,
                "avg_latency_ms": avg_gw_lat,
            },
            "nodes": {
                nid: (
                    {
                        "online": True,
                        "role": statuses[nid]["role"],
                        "term": statuses[nid]["term"],
                        "commit_index": statuses[nid]["commit_index"],
                        "last_applied": statuses[nid]["last_applied"],
                        "snapshot_index": statuses[nid]["snapshot_index"],
                        "election_count": statuses[nid]["election_count"],
                        "total_rpcs": statuses[nid]["total_rpcs"],
                        "failed_rpcs": statuses[nid]["failed_rpcs"],
                        "avg_rpc_latency_ms": statuses[nid]["avg_rpc_latency_ms"],
                    }
                    if statuses.get(nid) is not None
                    else {"online": False}
                )
                for nid in NODE_IDS
            },
        }
