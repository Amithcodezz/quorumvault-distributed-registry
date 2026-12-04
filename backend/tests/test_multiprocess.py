"""Real multi-process distributed cluster integration tests (3 independent OS processes + gateway)."""

from __future__ import annotations

import socket
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app


def _make_mp_settings(data_dir: Path, base_port: int) -> Settings:
    return Settings(
        cluster_mode="distributed",
        supervise_local_nodes=True,
        node_urls=(
            f"node-a=http://127.0.0.1:{base_port + 1},"
            f"node-b=http://127.0.0.1:{base_port + 2},"
            f"node-c=http://127.0.0.1:{base_port + 3}"
        ),
        data_dir=str(data_dir),
        seed_demo_data=False,
        auth_enabled=True,
        auth_require_for_reads=False,
        admin_api_key="mp-admin",
        operator_api_key="mp-operator",
        viewer_api_key="mp-viewer",
        cluster_internal_secret="mp-internal-secret",
        election_timeout_min_ms=600,
        election_timeout_max_ms=1000,
        raft_heartbeat_interval_ms=150,
        rpc_timeout_ms=400,
        heartbeat_interval_seconds=60.0,
    )


def test_real_three_process_cluster_failover_partition_and_full_restart(tmp_path: Path):
    data_dir = tmp_path / "cluster_data"
    settings = _make_mp_settings(data_dir, 18100)
    adm_headers = {"X-API-Key": "mp-admin"}

    # Phase 1: Boot 3 real OS processes and verify election + concurrent writes + leader crash + recovery
    with TestClient(create_app(settings)) as client:
        ov = client.get("/api/cluster/overview").json()
        assert ov["total_nodes"] == 3
        assert ov["healthy_nodes"] == 3
        assert ov["has_quorum"] is True
        leader1 = ov["current_leader"]
        assert leader1 in ("node-a", "node-b", "node-c")

        # Concurrent writes across real TCP/HTTP Raft processes
        def create_item(i: int):
            return client.post(
                "/api/registry",
                json={"key": f"mp.k{i}", "value": f"v{i}"},
                headers=adm_headers,
            )

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(create_item, range(6)))
        assert all(r.status_code == 201 for r in results)

        # Terminate the actual leader OS process
        stop_res = client.post(f"/api/nodes/{leader1}/stop", headers=adm_headers)
        assert stop_res.status_code == 200
        stop_data = stop_res.json()
        leader2 = stop_data["current_leader"]
        assert leader2 is not None and leader2 != leader1

        # Majority (2 processes) continues accepting writes while leader1 process is dead
        w_during = client.put(
            "/api/registry/mp.k0",
            json={"value": "updated_under_leader2"},
            headers=adm_headers,
        )
        assert w_during.status_code == 200

        # Restart killed old-leader process -> recovers WAL/SQLite from disk, stays follower, catches up
        restart_res = client.post(f"/api/nodes/{leader1}/restart", headers=adm_headers)
        assert restart_res.status_code == 200
        rdata = restart_res.json()
        assert rdata["status"] == "online"
        assert rdata["role"] == "follower"
        rejoined = client.get(f"/api/nodes/{leader1}").json()
        assert rejoined["status"] == "online"
        assert rejoined["role"] == "follower"
        assert rejoined["local_registry"]["mp.k0"]["value"] == "updated_under_leader2"

        # Isolate leader2 via real network fault matrix -> minority cannot commit, majority elects new leader
        part = client.post(
            "/api/cluster/partition",
            json={"isolate_node_id": leader2},
            headers=adm_headers,
        )
        assert part.status_code == 200

        stale_try = client.post(
            "/api/registry",
            json={"key": "mp.rejected", "value": "no", "target_node_id": leader2},
            headers=adm_headers,
        )
        assert stale_try.status_code in (409, 503)

        assert client.post("/api/cluster/heal", headers=adm_headers).status_code == 200

    # Phase 2: Full cluster restart (all 3 processes stopped & rebooted from persisted data_dir)
    with TestClient(create_app(settings)) as client2:
        ov2 = client2.get("/api/cluster/overview").json()
        assert ov2["has_quorum"] is True
        assert ov2["total_keys"] == 6
        entry = client2.get("/api/registry/mp.k0").json()
        assert entry["value"] == "updated_under_leader2"


def test_follower_restart_sync_websocket_port_conflict_and_startup_crash(tmp_path: Path):
    data_dir = tmp_path / "restart_edge_data"
    base_port = 18200
    settings = _make_mp_settings(data_dir, base_port)
    adm_headers = {"X-API-Key": "mp-admin"}

    with TestClient(create_app(settings)) as client:
        ov = client.get("/api/cluster/overview").json()
        leader_id = ov["current_leader"]
        follower_id = next(nid for nid in ("node-a", "node-b", "node-c") if nid != leader_id)
        follower_port = base_port + {"node-a": 1, "node-b": 2, "node-c": 3}[follower_id]

        # Invalid node ID -> 404
        assert client.post("/api/nodes/node-z/restart", headers=adm_headers).status_code == 404

        # Create initial key before stopping follower
        assert (
            client.post(
                "/api/registry",
                json={"key": "cfg.before", "value": "one"},
                headers=adm_headers,
            ).status_code
            == 201
        )

        # Allow the 3rd follower 1 heartbeat cycle to receive leaderCommit=1
        time.sleep(0.35)

        # Open WebSocket to verify live state_update on stop & restart
        with client.websocket_connect("/ws") as ws:
            snap = ws.receive_json()
            assert snap["type"] == "snapshot"
            assert snap["overview"]["cluster_health"] == "healthy"

            # Stop follower
            stop_res = client.post(f"/api/nodes/{follower_id}/stop", headers=adm_headers)
            assert stop_res.status_code == 200
            ws_stopped = ws.receive_json()
            assert ws_stopped["type"] == "state_update"
            stopped_node = next(n for n in ws_stopped["overview"]["nodes"] if n["node_id"] == follower_id)
            assert stopped_node["status"] == "offline"
            assert ws_stopped["overview"]["cluster_health"] == "degraded"

            # Commit two new entries while follower is offline
            assert (
                client.post(
                    "/api/registry",
                    json={"key": "cfg.missed1", "value": "two"},
                    headers=adm_headers,
                ).status_code
                == 201
            )
            ws.receive_json()
            assert (
                client.post(
                    "/api/registry",
                    json={"key": "cfg.missed2", "value": "three"},
                    headers=adm_headers,
                ).status_code
                == 201
            )
            ws.receive_json()

            # Port conflict check: occupy follower's port and verify restart fails cleanly with 409
            blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            blocker.bind(("127.0.0.1", follower_port))
            blocker.listen(1)
            try:
                conflict_res = client.post(f"/api/nodes/{follower_id}/restart", headers=adm_headers)
                assert conflict_res.status_code == 409
                assert "already in use" in conflict_res.json()["detail"].lower()
            finally:
                blocker.close()

            # Now restart follower cleanly -> catches up all missed entries and restores healthy cluster
            restart_res = client.post(f"/api/nodes/{follower_id}/restart", headers=adm_headers)
            assert restart_res.status_code == 200
            rdata = restart_res.json()
            assert rdata["status"] == "online"
            assert rdata["role"] == "follower"
            assert rdata["synced_entries"] >= 2

            ws_recovered = ws.receive_json()
            assert ws_recovered["type"] == "state_update"
            assert ws_recovered["overview"]["cluster_health"] == "healthy"
            assert ws_recovered["overview"]["replication_health"] == "synced"

        # Verify all 3 nodes agree on committed state
        nodes = client.get("/api/nodes").json()
        for n in nodes:
            assert n["status"] == "online"
            assert n["commit_index"] == 3
            assert n["local_registry"]["cfg.missed1"]["value"] == "two"
            assert n["local_registry"]["cfg.missed2"]["value"] == "three"

        # Startup crash detection: stop follower, corrupt its WAL, and verify fast 500 error with log details
        assert client.post(f"/api/nodes/{follower_id}/stop", headers=adm_headers).status_code == 200
        wal_path = data_dir / follower_id / "raft.wal"
        wal_path.write_text(wal_path.read_text(encoding="utf-8") + '{"bad":"corrupt"}\n', encoding="utf-8")

        crash_res = client.post(f"/api/nodes/{follower_id}/restart", headers=adm_headers)
        assert crash_res.status_code == 500
        assert "crashed during startup" in crash_res.json()["detail"].lower()
        assert client.get(f"/api/nodes/{follower_id}").json()["status"] == "offline"
