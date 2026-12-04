"""Comprehensive automated test suite for the Fault-Tolerant Distributed Registry Simulator."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app


@pytest.fixture
def make_client(tmp_path: Path):
    db_file = tmp_path / "test_registry.db"

    def _factory(seed_demo_data: bool = False) -> TestClient:
        settings = Settings(
            db_path=str(db_file),
            seed_demo_data=seed_demo_data,
            heartbeat_interval_seconds=60.0,
            cluster_mode="embedded",
            auth_enabled=False,
        )
        app = create_app(settings)
        return TestClient(app)

    return _factory


def test_cluster_initialization_and_single_leader(make_client):
    with make_client(seed_demo_data=True) as client:
        res = client.get("/api/cluster/overview")
        assert res.status_code == 200
        data = res.json()

        assert data["total_nodes"] == 3
        assert data["healthy_nodes"] == 3
        assert data["failed_nodes"] == 0
        assert data["quorum_size"] == 2
        assert data["has_quorum"] is True
        assert data["cluster_health"] == "healthy"
        assert data["current_term"] == 1

        leaders = [n for n in data["nodes"] if n["role"] == "leader"]
        assert len(leaders) == 1
        assert leaders[0]["node_id"] == data["current_leader"]

        # Seeded demo entries exist and are replicated across all 3 nodes
        reg = client.get("/api/registry").json()
        assert reg["total"] == 5
        for entry in reg["entries"]:
            assert entry["replication_status"] == "fully_replicated"
            assert len(entry["replicated_nodes"]) == 3


def test_registry_crud_and_replication(make_client):
    with make_client(seed_demo_data=False) as client:
        # CREATE
        create_res = client.post(
            "/api/registry",
            json={"key": "routing.canary.weight", "value": "15%"},
        )
        assert create_res.status_code == 201
        created = create_res.json()
        assert created["success"] is True
        assert created["version"] == 1
        assert created["commit_index"] == 1
        assert sorted(created["acks"]) == ["node-a", "node-b", "node-c"]

        # READ
        get_res = client.get("/api/registry/routing.canary.weight")
        assert get_res.status_code == 200
        assert get_res.json()["value"] == "15%"
        assert get_res.json()["replication_status"] == "fully_replicated"

        # UPDATE
        upd_res = client.put(
            "/api/registry/routing.canary.weight",
            json={"value": "50%", "expected_version": 1},
        )
        assert upd_res.status_code == 200
        assert upd_res.json()["version"] == 2
        assert upd_res.json()["commit_index"] == 2

        # Version conflict check
        conflict_res = client.put(
            "/api/registry/routing.canary.weight",
            json={"value": "75%", "expected_version": 1},
        )
        assert conflict_res.status_code == 409

        # Verify all 3 nodes have identical local state
        nodes = client.get("/api/nodes").json()
        for node in nodes:
            assert node["commit_index"] == 2
            assert node["local_registry"]["routing.canary.weight"]["value"] == "50%"
            assert node["local_registry"]["routing.canary.weight"]["version"] == 2

        # DELETE
        del_res = client.delete("/api/registry/routing.canary.weight")
        assert del_res.status_code == 200
        assert del_res.json()["commit_index"] == 3

        assert client.get("/api/registry/routing.canary.weight").status_code == 404
        for node in client.get("/api/nodes").json():
            assert node["commit_index"] == 3
            assert "routing.canary.weight" not in node["local_registry"]


def test_leader_failure_triggers_election_and_recovery_stays_follower(make_client):
    with make_client(seed_demo_data=False) as client:
        overview = client.get("/api/cluster/overview").json()
        old_leader = overview["current_leader"]
        assert old_leader == "node-a"

        # Stop leader Node A
        stop_res = client.post(f"/api/nodes/{old_leader}/stop")
        assert stop_res.status_code == 200
        stop_data = stop_res.json()
        assert stop_data["status"] == "offline"
        assert stop_data["current_leader"] in ("node-b", "node-c")
        new_leader = stop_data["current_leader"]

        # New term > 1 and exactly one new leader
        after_stop = client.get("/api/cluster/overview").json()
        assert after_stop["current_term"] == 2
        assert after_stop["has_quorum"] is True
        assert after_stop["healthy_nodes"] == 2
        assert after_stop["failed_nodes"] == 1

        # Commit a write under new leader while old leader is offline
        write_res = client.post(
            "/api/registry",
            json={"key": "feature.failover", "value": "enabled"},
        )
        assert write_res.status_code == 201
        assert write_res.json()["leader_id"] == new_leader
        assert sorted(write_res.json()["acks"]) == ["node-b", "node-c"]

        # Restart old leader Node A -> MUST stay follower and sync missed write
        restart_res = client.post(f"/api/nodes/{old_leader}/restart")
        assert restart_res.status_code == 200
        restart_data = restart_res.json()
        assert restart_data["role"] == "follower"
        assert restart_data["current_leader"] == new_leader
        assert restart_data["synced_entries"] == 1

        node_a = client.get(f"/api/nodes/{old_leader}").json()
        assert node_a["role"] == "follower"
        assert node_a["term"] == 2
        assert node_a["commit_index"] == 1
        assert node_a["local_registry"]["feature.failover"]["value"] == "enabled"


def test_follower_failure_allows_quorum_writes_and_syncs_on_recovery(make_client):
    with make_client(seed_demo_data=False) as client:
        # Stop follower Node C
        assert client.post("/api/nodes/node-c/stop").status_code == 200

        # Leader Node A + Follower Node B satisfy quorum=2
        w1 = client.post("/api/registry", json={"key": "db.pool", "value": "64"})
        assert w1.status_code == 201
        w2 = client.put("/api/registry/db.pool", json={"value": "128"})
        assert w2.status_code == 200

        rep = client.get("/api/replication").json()
        node_c_rep = next(n for n in rep["nodes"] if n["node_id"] == "node-c")
        assert node_c_rep["lag"] == 2
        assert node_c_rep["commit_index"] == 0

        # Restart Node C -> syncs both entries
        restart_c = client.post("/api/nodes/node-c/restart").json()
        assert restart_c["synced_entries"] == 2

        node_c = client.get("/api/nodes/node-c").json()
        assert node_c["commit_index"] == 2
        assert node_c["local_registry"]["db.pool"]["value"] == "128"


def test_leader_without_quorum_rejects_writes_and_keeps_uncommitted_out_of_registry(make_client):
    with make_client(seed_demo_data=False) as client:
        # Stop both followers (Node B and Node C) -> Node A has no quorum
        assert client.post("/api/nodes/node-b/stop").status_code == 200
        assert client.post("/api/nodes/node-c/stop").status_code == 200

        overview = client.get("/api/cluster/overview").json()
        assert overview["has_quorum"] is False
        assert overview["cluster_health"] == "no_quorum"

        # Write must be rejected (503)
        fail_res = client.post(
            "/api/registry",
            json={"key": "uncommitted.key", "value": "should_not_commit"},
        )
        assert fail_res.status_code == 503
        assert "quorum" in fail_res.json()["detail"].lower()

        # Verify entry does NOT appear in committed registry
        reg = client.get("/api/registry").json()
        assert reg["total"] == 0

        # Verify replication view distinguishes uncommitted entry
        rep = client.get("/api/replication").json()
        assert rep["committed_index"] == 0
        assert len(rep["uncommitted_entries"]) == 1
        assert rep["uncommitted_entries"][0]["key"] == "uncommitted.key"

        # Restart Node B -> quorum restored, uncommitted entry cleaned on sync/election
        assert client.post("/api/nodes/node-b/restart").status_code == 200
        assert client.get("/api/registry").json()["total"] == 0


def test_partition_stale_leader_and_split_brain_prevention(make_client):
    with make_client(seed_demo_data=False) as client:
        # Initial healthy write committed at index 1
        assert client.post("/api/registry", json={"key": "route.api", "value": "v1"}).status_code == 201

        # Partition: Isolate Node A (Term 1 leader). Node B & C form majority and elect Term 2 leader!
        part_res = client.post("/api/cluster/partition", json={"isolate_node_id": "node-a"})
        assert part_res.status_code == 200
        part_data = part_res.json()
        assert part_data["partition_active"] is True
        assert part_data["has_quorum"] is True
        assert part_data["current_leader"] in ("node-b", "node-c")
        assert part_data["current_term"] == 2
        majority_leader = part_data["current_leader"]

        # Inspect isolated Node A: sees itself as stale leader in Term 1 without quorum
        node_a = client.get("/api/nodes/node-a").json()
        assert node_a["is_stale_leader"] is True
        assert node_a["has_quorum"] is False
        assert node_a["term"] == 1

        # Attempt conflicting write directly to stale isolated Node A -> REJECTED!
        stale_write = client.put(
            "/api/registry/route.api",
            json={"value": "conflicting_split_brain", "target_node_id": "node-a"},
        )
        assert stale_write.status_code in (409, 503)

        # Also attempt write to majority leader with stale expected_term=1 -> REJECTED!
        stale_term_write = client.put(
            "/api/registry/route.api",
            json={"value": "old_term_write", "target_node_id": majority_leader, "expected_term": 1},
        )
        assert stale_term_write.status_code == 409

        # Attempt write to a follower -> REJECTED!
        follower_id = "node-c" if majority_leader == "node-b" else "node-b"
        follower_write = client.put(
            "/api/registry/route.api",
            json={"value": "via_follower", "target_node_id": follower_id},
        )
        assert follower_write.status_code == 409

        # Valid write through majority leader succeeds!
        valid_write = client.put(
            "/api/registry/route.api",
            json={"value": "v2_authoritative"},
        )
        assert valid_write.status_code == 200
        assert valid_write.json()["leader_id"] == majority_leader

        # Heal partition -> Node A steps down to follower, syncs v2_authoritative, no split-brain!
        heal_res = client.post("/api/cluster/heal")
        assert heal_res.status_code == 200
        assert heal_res.json()["partition_active"] is False

        nodes = client.get("/api/nodes").json()
        for n in nodes:
            assert n["term"] == 2
            assert n["is_stale_leader"] is False
            assert n["local_registry"]["route.api"]["value"] == "v2_authoritative"
            assert n["local_registry"]["route.api"]["version"] == 2

        assert sum(1 for n in nodes if n["role"] == "leader") == 1


def test_all_nodes_partitioned_no_conflicting_commits_and_reconciliation(make_client):
    with make_client(seed_demo_data=False) as client:
        assert client.post("/api/registry", json={"key": "lock.owner", "value": "init"}).status_code == 201

        # Custom partition severing ALL links
        p_res = client.post(
            "/api/cluster/partition",
            json={
                "blocked_links": [
                    ["node-a", "node-b"],
                    ["node-a", "node-c"],
                    ["node-b", "node-c"],
                ]
            },
        )
        assert p_res.status_code == 200
        assert p_res.json()["has_quorum"] is False

        # Writing to Node A fails (1/2 acks -> uncommitted, never applied)
        r_a = client.put(
            "/api/registry/lock.owner",
            json={"value": "node-a-conflict", "target_node_id": "node-a"},
        )
        assert r_a.status_code == 503

        # Registry still has "init"
        assert client.get("/api/registry/lock.owner").json()["value"] == "init"

        # Heal -> uncommitted entry rolled back, all nodes agree on "init"
        heal = client.post("/api/cluster/heal")
        assert heal.status_code == 200
        assert heal.json()["has_quorum"] is True

        for n in client.get("/api/nodes").json():
            assert n["local_registry"]["lock.owner"]["value"] == "init"
            assert n["uncommitted_count"] == 0


def test_persistence_across_backend_restart(make_client):
    # First instance: mutate state & stop Node C
    with make_client(seed_demo_data=False) as client1:
        assert client1.post("/api/registry", json={"key": "persist.key", "value": "alpha"}).status_code == 201
        assert client1.post("/api/nodes/node-c/stop").status_code == 200
        assert client1.put("/api/registry/persist.key", json={"value": "beta"}).status_code == 200

    # Second instance (simulated backend restart reading same SQLite DB)
    with make_client(seed_demo_data=False) as client2:
        overview = client2.get("/api/cluster/overview").json()
        assert overview["committed_index"] == 2
        assert overview["failed_nodes"] == 1
        assert overview["current_leader"] == "node-a"

        entry = client2.get("/api/registry/persist.key").json()
        assert entry["value"] == "beta"
        assert entry["version"] == 2

        # Node C is still offline after restart and at commit_index 1
        node_c = client2.get("/api/nodes/node-c").json()
        assert node_c["status"] == "offline"
        assert node_c["commit_index"] == 1

        # Restart Node C -> syncs missed entry from persisted log
        res = client2.post("/api/nodes/node-c/restart").json()
        assert res["synced_entries"] == 1
        assert client2.get("/api/nodes/node-c").json()["local_registry"]["persist.key"]["value"] == "beta"

        # Events persisted across restart
        events = client2.get("/api/events").json()
        assert events["total"] > 0


def test_websocket_snapshot_and_live_updates(make_client):
    with make_client(seed_demo_data=False) as client:
        with client.websocket_connect("/ws") as ws:
            snapshot = ws.receive_json()
            assert snapshot["type"] == "snapshot"
            assert snapshot["overview"]["total_nodes"] == 3
            assert snapshot["registry"]["total"] == 0

            # Trigger mutation via REST and verify WebSocket receives state_update
            res = client.post("/api/registry", json={"key": "ws.live", "value": "connected"})
            assert res.status_code == 201

            update = ws.receive_json()
            assert update["type"] == "state_update"
            assert update["registry"]["total"] == 1
            assert update["registry"]["entries"][0]["key"] == "ws.live"


def test_partition_health_status_accuracy_and_no_duplicate_spam(make_client):
    with make_client(seed_demo_data=True) as client:
        # Isolate Node A -> cluster_health and replication_health must be degraded, NOT synced
        p1 = client.post("/api/cluster/partition", json={"isolate_node_id": "node-a"})
        assert p1.status_code == 200

        ov = client.get("/api/cluster/overview").json()
        assert ov["cluster_health"] == "degraded"
        assert ov["replication_health"] == "degraded"
        assert ov["current_leader"] == "node-b"
        assert ov["current_term"] == 2

        # Entries must not claim fully_replicated while Node A is partitioned
        reg = client.get("/api/registry").json()
        for entry in reg["entries"]:
            assert entry["replication_status"] == "quorum_committed"

        # Repeating identical partition call must return 409 without spamming failed elections
        events_before = client.get("/api/events").json()["total"]
        p2 = client.post("/api/cluster/partition", json={"isolate_node_id": "node-a"})
        assert p2.status_code == 409
        events_after = client.get("/api/events").json()["total"]
        assert events_after == events_before

        # Heal restores healthy + synced + fully_replicated
        assert client.post("/api/cluster/heal").status_code == 200
        ov_healed = client.get("/api/cluster/overview").json()
        assert ov_healed["cluster_health"] == "healthy"
        assert ov_healed["replication_health"] == "synced"
        for entry in client.get("/api/registry").json()["entries"]:
            assert entry["replication_status"] == "fully_replicated"


def test_stale_lower_commit_leader_cannot_overwrite_newer_commits_on_heal(make_client):
    with make_client(seed_demo_data=False) as client:
        # Commit index 1 across all 3 nodes under Node A (Term 1)
        assert client.post("/api/registry", json={"key": "cfg.mode", "value": "v1"}).status_code == 201

        # Isolate Node A -> Node B elected leader in Term 2, commits index 2
        assert client.post("/api/cluster/partition", json={"isolate_node_id": "node-a"}).status_code == 200
        assert client.put("/api/registry/cfg.mode", json={"value": "v2"}).status_code == 200

        # Crash Term 2 leader Node B -> Node C (Term 2, commit 2) remains online, Node A (Term 1, commit 1) is stale
        assert client.post("/api/nodes/node-b/stop").status_code == 200

        # Heal partitions: Node A must step down and sync v2 from Node C (elected Term 3), NEVER overwrite Node C!
        heal = client.post("/api/cluster/heal")
        assert heal.status_code == 200
        heal_data = heal.json()
        assert heal_data["current_leader"] == "node-c"
        assert heal_data["current_term"] >= 3

        assert client.get("/api/registry/cfg.mode").json()["value"] == "v2"
        node_a = client.get("/api/nodes/node-a").json()
        assert node_a["role"] == "follower"
        assert node_a["commit_index"] == 2
        assert node_a["local_registry"]["cfg.mode"]["value"] == "v2"


def test_concurrent_writes_are_serialized_safely(make_client):
    with make_client(seed_demo_data=False) as client:
        def write_one(idx: int):
            return client.post(
                "/api/registry",
                json={"key": f"concurrent.k{idx}", "value": f"val-{idx}"},
            )

        with ThreadPoolExecutor(max_workers=6) as pool:
            responses = list(pool.map(write_one, range(10)))

        assert all(r.status_code == 201 for r in responses)
        commit_indexes = sorted(r.json()["commit_index"] for r in responses)
        assert commit_indexes == list(range(1, 11))

        reg = client.get("/api/registry").json()
        assert reg["total"] == 10
        assert reg["committed_index"] == 10
        for node in client.get("/api/nodes").json():
            assert node["commit_index"] == 10
            assert len(node["local_registry"]) == 10


def test_repeated_leader_failures_preserve_committed_data(make_client):
    with make_client(seed_demo_data=False) as client:
        assert client.post("/api/registry", json={"key": "failover.chain", "value": "step1"}).status_code == 201

        # Crash Leader 1 (Node A) -> Node B elected Term 2
        stop1 = client.post("/api/nodes/node-a/stop").json()
        assert stop1["current_leader"] == "node-b"
        assert client.put("/api/registry/failover.chain", json={"value": "step2"}).status_code == 200

        # Crash Leader 2 (Node B) -> only Node C online (no quorum)
        stop2 = client.post("/api/nodes/node-b/stop").json()
        assert stop2["current_leader"] is None

        # Writes rejected while only 1 node is online
        assert client.put("/api/registry/failover.chain", json={"value": "step3"}).status_code == 503

        # Restart Node A -> quorum restored; Node C has highest commit_index (2 vs 1), so Node C wins Term 3!
        restart_a = client.post("/api/nodes/node-a/restart").json()
        assert restart_a["current_leader"] == "node-c"
        assert client.get("/api/registry/failover.chain").json()["value"] == "step2"
        assert client.get("/api/nodes/node-a").json()["local_registry"]["failover.chain"]["value"] == "step2"
