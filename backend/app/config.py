"""Application configuration loaded safely from environment variables."""

from functools import lru_cache
from pathlib import Path
from typing import List

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    app_name: str = "QuorumVault Registry Simulator"
    app_env: str = "development"
    host: str = "0.0.0.0"
    port: int = 8000
    db_path: str = "./data/registry.db"
    cors_origins: str = "http://localhost:5173,http://127.0.0.1:5173"
    heartbeat_interval_seconds: float = 2.0
    seed_demo_data: bool = True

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


@lru_cache
def get_settings() -> Settings:
    return Settings()
