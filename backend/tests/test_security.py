"""Security tests: RBAC enforcement, HMAC inter-node verification, rate limiting, and secret safety."""

from __future__ import annotations

import time
from pathlib import Path

from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.node_server import create_node_app
from app.security import sign_internal_request


def test_rbac_enforcement_across_roles(tmp_path: Path):
    settings = Settings(
        db_path=str(tmp_path / "sec.db"),
        cluster_mode="embedded",
        seed_demo_data=False,
        heartbeat_interval_seconds=60.0,
        auth_enabled=True,
        auth_require_for_reads=False,
        admin_api_key="adm-secret",
        operator_api_key="op-secret",
        viewer_api_key="view-secret",
    )
    with TestClient(create_app(settings)) as client:
        # Unauthenticated write -> 401
        r_unauth = client.post("/api/registry", json={"key": "k1", "value": "v1"})
        assert r_unauth.status_code == 401

        # Viewer can read, cannot write -> 403
        r_view_read = client.get("/api/registry", headers={"X-API-Key": "view-secret"})
        assert r_view_read.status_code == 200
        r_view_write = client.post(
            "/api/registry",
            json={"key": "k1", "value": "v1"},
            headers={"X-API-Key": "view-secret"},
        )
        assert r_view_write.status_code == 403

        # Operator can write, cannot stop node -> 403
        r_op_write = client.post(
            "/api/registry",
            json={"key": "k1", "value": "v1"},
            headers={"X-API-Key": "op-secret"},
        )
        assert r_op_write.status_code == 201
        r_op_stop = client.post(
            "/api/nodes/node-c/stop",
            headers={"X-API-Key": "op-secret"},
        )
        assert r_op_stop.status_code == 403

        # Admin can stop node -> 200
        r_adm_stop = client.post(
            "/api/nodes/node-c/stop",
            headers={"X-API-Key": "adm-secret"},
        )
        assert r_adm_stop.status_code == 200

        # whoami never leaks secret strings
        who = client.get("/api/security/whoami", headers={"X-API-Key": "adm-secret"}).json()
        assert who["role"] == "admin"
        assert "adm-secret" not in str(who)


def test_rate_limiting_returns_429(tmp_path: Path):
    settings = Settings(
        db_path=str(tmp_path / "rl.db"),
        cluster_mode="embedded",
        seed_demo_data=False,
        heartbeat_interval_seconds=60.0,
        auth_enabled=False,
        rate_limit_rpm=5,
    )
    with TestClient(create_app(settings)) as client:
        statuses = [client.get("/api/cluster/overview").status_code for _ in range(7)]
        assert statuses[:5] == [200] * 5
        assert 429 in statuses[5:]


def test_inter_node_hmac_authentication_rejects_forged_and_expired_rpcs(tmp_path: Path):
    node_settings = Settings(
        node_id="node-a",
        data_dir=str(tmp_path),
        peers="node-b=http://127.0.0.1:19002,node-c=http://127.0.0.1:19003",
        cluster_internal_secret="super-internal-secret",
        election_timeout_min_ms=5000,
        election_timeout_max_ms=6000,
    )
    node_app = create_node_app(node_settings)
    with TestClient(node_app) as client:
        payload = b'{"term":2,"candidate_id":"node-b","last_log_index":0,"last_log_term":0}'

        # Missing auth headers -> 401
        r1 = client.post("/internal/raft/request-vote", content=payload)
        assert r1.status_code == 401

        # Wrong HMAC signature -> 403
        bad_headers = sign_internal_request(
            "wrong-secret", "node-b", "POST", "/internal/raft/request-vote", payload
        )
        bad_headers["Content-Type"] = "application/json"
        r2 = client.post("/internal/raft/request-vote", content=payload, headers=bad_headers)
        assert r2.status_code == 403

        # Expired timestamp -> 401
        old_headers = sign_internal_request(
            "super-internal-secret",
            "node-b",
            "POST",
            "/internal/raft/request-vote",
            payload,
            timestamp=int(time.time()) - 300,
        )
        old_headers["Content-Type"] = "application/json"
        r3 = client.post("/internal/raft/request-vote", content=payload, headers=old_headers)
        assert r3.status_code == 401

        # Valid HMAC -> 200
        good_headers = sign_internal_request(
            "super-internal-secret", "node-b", "POST", "/internal/raft/request-vote", payload
        )
        good_headers["Content-Type"] = "application/json"
        r4 = client.post("/internal/raft/request-vote", content=payload, headers=good_headers)
        assert r4.status_code == 200
        assert r4.json()["vote_granted"] is True
