"""Application configuration, loaded from environment variables (and .env if present)."""

from __future__ import annotations

from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class KafkaSettings(BaseSettings):
    """Kafka connection settings, from KAFKA_* env vars (shared by API and worker)."""

    model_config = SettingsConfigDict(env_prefix="KAFKA_", env_file=".env", extra="ignore")

    bootstrap_servers: str = "localhost:19092"
    topic: str = "payment-events"
    consumer_group: str = "payment-workers"
    # Max time the API waits for the broker to acknowledge a publish before giving up
    # (and returning 503). Must stay well below the provider's webhook timeout.
    publish_timeout_seconds: float = Field(default=5.0, gt=0)


LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR"]


class ApiSettings(BaseSettings):
    """Settings for the webhook API process."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Required: the app refuses to start without it. SecretStr hides it in repr/logs.
    webhook_secret: SecretStr = Field(min_length=16)
    log_level: LogLevel = "INFO"
    kafka: KafkaSettings = Field(default_factory=KafkaSettings)


class WorkerSettings(BaseSettings):
    """Settings for the event-processing worker process."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    log_level: LogLevel = "INFO"
    kafka: KafkaSettings = Field(default_factory=KafkaSettings)
