"""Centralized configuration for Rodalies Pulse."""

from __future__ import annotations

from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


def _default_repo_root() -> Path:
    candidate = Path(__file__).resolve().parents[2]
    if (candidate / "pyproject.toml").exists():
        return candidate
    cwd = Path.cwd().resolve()
    if (cwd / "pyproject.toml").exists():
        return cwd
    if (cwd.parent / "pyproject.toml").exists():
        return cwd.parent
    return Path("/app")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    repo_root: Path = Field(default_factory=_default_repo_root)
    ingestion_mode: str = "replay"
    nucleo_filter: str = "51"

    kafka_bootstrap_servers: str = "127.0.0.1:19092"
    schema_registry_url: str = "http://127.0.0.1:18082"
    kafka_topic_trip_updates: str = "rodalies.raw.trip_updates"
    kafka_topic_alerts: str = "rodalies.raw.service_alerts"
    kafka_topic_weather: str = "rodalies.raw.weather"
    kafka_topic_dlq: str = "rodalies.dlq.events"

    use_rest_catalog: bool = False
    iceberg_rest_uri: str = "http://127.0.0.1:18181"
    iceberg_warehouse: str = ""
    s3_endpoint: str = "http://127.0.0.1:19090"
    s3_bucket: str = "rodalies-lakehouse"
    s3_region: str = "eu-central-1"
    aws_access_key_id: str = "rodalies-local-key"
    aws_secret_access_key: str = "rodalies-local-secret"

    duckdb_path: str = ""
    local_warehouse_dir: str = ""
    otel_service_name: str = "rodalies-pulse"
    otel_exporter_otlp_endpoint: str = ""

    @property
    def warehouse_dir(self) -> Path:
        d = (
            Path(self.local_warehouse_dir)
            if self.local_warehouse_dir
            else (self.repo_root / "warehouse")
        )
        d.mkdir(parents=True, exist_ok=True)
        return d

    @property
    def resolved_duckdb_path(self) -> Path:
        if self.duckdb_path:
            p = Path(self.duckdb_path)
            if not p.is_absolute():
                p = self.repo_root / p
            p.parent.mkdir(parents=True, exist_ok=True)
            return p
        return self.warehouse_dir / "rodalies_gold.duckdb"

    @property
    def resolved_iceberg_warehouse(self) -> str:
        if self.use_rest_catalog and self.iceberg_warehouse:
            return self.iceberg_warehouse
        local_wh = self.warehouse_dir / "iceberg"
        local_wh.mkdir(parents=True, exist_ok=True)
        return local_wh.as_uri()


def get_settings() -> Settings:
    return Settings()
