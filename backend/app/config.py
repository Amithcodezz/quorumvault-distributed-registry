"""Application and distributed Raft node configuration loaded from environment variables."""

from functools import lru_cache
from pathlib import Path
from typing import Dict, List

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    app_name: str = "QuorumVault Distributed Configuration Registry"
    app_env: str = "development"
    host: str = "0.0.0.0"
    port: int = 8000
    db_path: str = "./data/registry.db"
    data_dir: str = "./data"
    cors_origins: str = "http://localhost:5173,http://127.0.0.1:5173"
    heartbeat_interval_seconds: float = 2.0
    seed_demo_data: bool = True

    # Cluster orchestration mode: "distributed" (3 independent Raft HTTP nodes) or "embedded"
    cluster_mode: str = "distributed"
    supervise_local_nodes: bool = True
    node_urls: str = "node-a=http://127.0.0.1:8001,node-b=http://127.0.0.1:8002,node-c=http://127.0.0.1:8003"

    # Individual Raft node settings (used by node_server.py)
    node_id: str = "node-a"
    node_port: int = 8001
    peers: str = "node-b=http://127.0.0.1:8002,node-c=http://127.0.0.1:8003"
    election_timeout_min_ms: int = 1400
    election_timeout_max_ms: int = 2400
    raft_heartbeat_interval_ms: int = 350
    rpc_timeout_ms: int = 600
    snapshot_threshold: int = 40

    # Security & Rate Limiting
    auth_enabled: bool = True
    auth_require_for_reads: bool = False
    admin_api_key: str = "qv-admin-dev-key"
    operator_api_key: str = "qv-operator-dev-key"
    viewer_api_key: str = "qv-viewer-dev-key"
    cluster_internal_secret: str = "qv-internal-raft-dev-secret"
    rate_limit_rpm: int = 600
    tls_verify: bool = True

    # Gemini AI Operations Assistant (backend-only; NEVER exposed to frontend)
    gemini_api_key: str = ""
    gemini_model: str = "gemini-2.5-flash"
    gemini_embedding_model: str = "gemini-embedding-001"
    ai_timeout_seconds: float = 45.0
    ai_rate_limit_rpm: int = 30
    docs_dir: str = ""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    @property
    def cors_origin_list(self) -> List[str]:
        return [origin.strip() for origin in self.cors_origins.split(",") if origin.strip()]

    @property
    def resolved_db_path(self) -> Path:
        path = Path(self.db_path)
        if not path.is_absolute():
            base = Path(__file__).resolve().parent.parent
            path = base / path
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    @property
    def resolved_data_dir(self) -> Path:
        path = Path(self.data_dir)
        if not path.is_absolute():
            base = Path(__file__).resolve().parent.parent
            path = base / path
        path.mkdir(parents=True, exist_ok=True)
        return path

    @property
    def resolved_docs_dir(self) -> Path:
        if self.docs_dir:
            p = Path(self.docs_dir)
            if p.exists():
                return p
        # Check repo root (../.. from backend/app/config.py) then backend root
        backend_root = Path(__file__).resolve().parent.parent
        repo_root = backend_root.parent
        if (repo_root / "README.md").exists():
            return repo_root
        return backend_root

    def parse_node_urls(self) -> Dict[str, str]:
        return _parse_kv_urls(self.node_urls)

    def parse_peers(self) -> Dict[str, str]:
        return _parse_kv_urls(self.peers)

    def validate_production_secrets(self) -> None:
        if self.app_env.lower() == "production":
            dev_defaults = {
                "qv-admin-dev-key",
                "qv-operator-dev-key",
                "qv-viewer-dev-key",
                "qv-internal-raft-dev-secret",
            }
            if (
                self.admin_api_key in dev_defaults
                or self.cluster_internal_secret in dev_defaults
                or not self.admin_api_key
                or not self.cluster_internal_secret
            ):
                raise RuntimeError(
                    "Production environment requires non-default ADMIN_API_KEY and CLUSTER_INTERNAL_SECRET."
                )


def _parse_kv_urls(raw: str) -> Dict[str, str]:
    result: Dict[str, str] = {}
    for item in raw.split(","):
        item = item.strip()
        if not item or "=" not in item:
            continue
        k, v = item.split("=", 1)
        result[k.strip()] = v.strip().rstrip("/")
    return result


@lru_cache
def get_settings() -> Settings:
    return Settings()
