from __future__ import annotations

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    kafka_bootstrap_servers: str = "localhost:9092"
    redis_url: str | None = None
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    service_name: str = "api-gateway"


@lru_cache
def get_settings() -> Settings:
    return Settings()
