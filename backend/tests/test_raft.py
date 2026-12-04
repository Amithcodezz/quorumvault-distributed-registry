"""Raft consensus protocol tests over real ASGI HTTP RPCs between 3 independent RaftNode instances."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Dict

import httpx
import pytest

from app.config import Settings
from app.node_server import create_node_app
from app.raft import RaftError


class MultiNodeRouterTransport(httpx.AsyncBaseTransport):
    """Routes HTTP RPC requests by host/port to the matching peer's FastAPI ASGI app."""

    def __init__(self, port_to_transport: Dict[int, httpx.ASGITransport]) -> None:
        self.port_to_transport = port_to_transport

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        port = request.url.port or 80
        target = self.port_to_transport[port]
        return await target.handle_async_request(request)


async def _boot_three_nodes(tmp_path: Path, snapshot_threshold: int = 50):
    peers_map = {
        "node-a": "http://127.0.0.1:19101",
        "node-b": "http://127.0.0.1:19102",
        "node-c": "http://127.0.0.1:19103",
    }
    port_to_transport: Dict[int, httpx.ASGITransport] = {}
    router = MultiNodeRouterTransport(port_to_transport)

    apps = {}
    for nid, port in (("node-a", 19101), ("node-b", 19102), ("node-c", 19103)):
        peers_str = ",".join(f"{k}={v}" for k, v in peers_map.items() if k != nid)
        s = Settings(
            node_id=nid,
            node_port=port,
            peers=peers_str,
            data_dir=str(tmp_path),
            election_timeout_min_ms=350,
            election_timeout_max_ms=650,
            raft_heartbeat_interval_ms=100,
            rpc_timeout_ms=400,
            snapshot_threshold=snapshot_threshold,
            cluster_internal_secret="test-raft-secret",
        )
        app = create_node_app(s, transport=router)
        port_to_transport[port] = httpx.ASGITransport(app=app)
        apps[nid] = app

    for nid in ("node-a", "node-b", "node-c"):
        await apps[nid].state.raft.start()

    return apps


async def _wait_for_leader(apps):
    for _ in range(40):
        leaders = [a.state.raft for a in apps.values() if a.state.raft.role == "leader"]
        if len(leaders) == 1:
            return leaders[0]
        await asyncio.sleep(0.1)
    raise AssertionError("Cluster did not elect a leader in time")


def test_raft_election_log_matching_and_uncommitted_truncation(tmp_path: Path):
    async def run():
        apps = await _boot_three_nodes(tmp_path)
        try:
            leader = await _wait_for_leader(apps)
            res = await leader.propose_write("CREATE", "raft.key", "committed_v1", idempotency_key="id-1")
            assert res["commit_index"] == 1

            # Idempotent retry returns same commit_index without duplicating log entry
            replay = await leader.propose_write("CREATE", "raft.key", "committed_v1", idempotency_key="id-1")
            assert replay["idempotent_replay"] is True
            assert replay["commit_index"] == 1

            # Linearizable read works on leader
            r_ok = await leader.linearizable_read("raft.key", consistency="linearizable")
            assert r_ok["entry"]["value"] == "committed_v1"

            # Isolate current leader from both peers -> peers elect new leader in higher term
            old_leader_id = leader.node_id
            others = [nid for nid in apps if nid != old_leader_id]
            await leader.configure_faults(blocked_peers=others)
            for oid in others:
                await apps[oid].state.raft.configure_faults(blocked_peers=[old_leader_id])

            # Old leader cannot commit writes (minority partition -> 503)
            with pytest.raises(RaftError) as exc_info:
                await leader.propose_write("UPDATE", "raft.key", "uncommitted_conflict")
            assert exc_info.value.status_code == 503
            # Old leader has uncommitted index 2 in its local log
            assert leader.last_log_index() == 2
            assert leader.commit_index == 1

            # Wait for majority {others} to elect a new leader
            new_leader = None
            for _ in range(40):
                cands = [
                    apps[oid].state.raft
                    for oid in others
                    if apps[oid].state.raft.role == "leader"
                ]
                if len(cands) == 1 and cands[0].current_term > leader.current_term:
                    new_leader = cands[0]
                    break
                await asyncio.sleep(0.1)
            assert new_leader is not None

            # Majority commits a conflicting value at index 2 in the higher term
            w2 = await new_leader.propose_write("UPDATE", "raft.key", "authoritative_v2")
            assert w2["commit_index"] == 2

            # Heal partition -> old leader steps down, truncates uncommitted index 2, and adopts authoritative_v2!
            for nid in apps:
                await apps[nid].state.raft.configure_faults(clear_all=True)

            for _ in range(30):
                if (
                    leader.role == "follower"
                    and leader.commit_index == 2
                    and leader.kv_state["raft.key"]["value"] == "authoritative_v2"
                ):
                    break
                await asyncio.sleep(0.1)

            assert leader.role == "follower"
            assert leader.commit_index == 2
            assert leader.kv_state["raft.key"]["value"] == "authoritative_v2"
        finally:
            for a in apps.values():
                await a.state.raft.stop()

    asyncio.run(run())


def test_raft_snapshot_compaction_and_install_snapshot_catchup(tmp_path: Path):
    async def run():
        apps = await _boot_three_nodes(tmp_path, snapshot_threshold=4)
        try:
            leader = await _wait_for_leader(apps)
            followers = [a.state.raft for a in apps.values() if a.state.raft.node_id != leader.node_id]
            lagging = followers[0]

            # Partition lagging follower completely
            await leader.configure_faults(blocked_peers=[lagging.node_id])
            await lagging.configure_faults(blocked_peers=[leader.node_id])
            other = followers[1]
            await other.configure_faults(blocked_peers=[lagging.node_id])
            await lagging.configure_faults(blocked_peers=[leader.node_id, other.node_id])

            # Commit 6 entries on majority -> triggers auto-snapshot compaction (> threshold=4)
            for i in range(1, 7):
                await leader.propose_write("CREATE", f"snap.k{i}", f"val{i}")

            assert leader.snapshot_index >= 4
            assert lagging.commit_index == 0

            # Heal lagging follower -> leader sees next_index <= snapshot_index and sends InstallSnapshot RPC!
            for a in apps.values():
                await a.state.raft.configure_faults(clear_all=True)

            for _ in range(35):
                if lagging.commit_index == 6 and len(lagging.kv_state) == 6:
                    break
                await asyncio.sleep(0.1)

            assert lagging.commit_index == 6
            assert lagging.snapshot_index >= 4
            assert lagging.kv_state["snap.k6"]["value"] == "val6"
        finally:
            for a in apps.values():
                await a.state.raft.stop()

    asyncio.run(run())
