"""Settings from environment variables (see the repository's .env.example)."""

from __future__ import annotations

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(extra="ignore")

    # store database
    oltp_host: str = "sqlserver"
    oltp_port: int = 1433
    oltp_database: str = "ecom_oltp"
    mssql_sa_password: str = ""  # DBA-only work: init-db, seed, CDC on/off
    oltp_storefront_password: str = ""
    oltp_debezium_password: str = ""
    oltp_etl_read_password: str = ""
    oltp_reverse_etl_password: str = ""

    # streaming
    kafka_bootstrap: str = "kafka:9092"
    schema_registry_url: str = "http://schema-registry:8081"
    web_events_topic: str = "events.web.v1"
    control_topic: str = "control.simulator.v1"
    schema_dir: str = "/app/schemas"

    # simulation
    orders_per_minute: float = 6.0
    time_scale: float = 120.0  # simulated seconds per real second for lifecycle delays
    sessions_per_order: float = 8.0
    data_dir: str = "/data"
    random_seed: int = 7
    log_level: str = "INFO"


@lru_cache
def get_settings() -> Settings:
    return Settings()
