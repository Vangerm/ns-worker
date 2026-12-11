"""Настройки воркера: всё, что меняется между окружениями."""

from __future__ import annotations

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="WORKER_", env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    nats_url: str = Field(default="nats://localhost:4222")
    stream: str = Field(default="WORKER")
    consumer_durable: str = Field(default="worker")
    subject_requests: str = Field(default="jobs.requests")
    subject_results: str = Field(default="jobs.results")
    subject_dead_letter: str = Field(default="jobs.dead")

    # Параллельный опрос площадок: сколько HTTP-запросов держим одновременно.
    probe_concurrency: int = Field(default=5, ge=1, le=50)
    probe_timeout_seconds: float = Field(default=2.0, gt=0, le=60)
    # Раз в сколько секунд опрашивать площадки и собирать отчёт.
    probe_interval_seconds: float = Field(default=60.0, gt=0)
    report_interval_seconds: float = Field(default=3600.0, gt=0)
    # Разброс запуска, чтобы несколько экземпляров воркера не били одновременно.
    jitter_ratio: float = Field(default=0.1, ge=0, le=1)
    # Площадки для периодической проверки: {"имя": "url"}.
    # В окружении задаётся JSON-строкой: WORKER_ENDPOINTS={"eu-1": "https://..."}
    endpoints: dict[str, str] = Field(default_factory=dict)
    log_level: str = Field(default="INFO")
