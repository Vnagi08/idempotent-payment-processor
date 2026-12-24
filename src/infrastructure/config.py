"""Application configuration, loaded from environment variables (and .env if present)."""

from __future__ import annotations

from typing import Literal

from pydantic import Field, SecretStr, model_validator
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


class DatabaseSettings(BaseSettings):
    """PostgreSQL connection, from DATABASE_URL (SQLAlchemy URL, asyncpg driver)."""

    model_config = SettingsConfigDict(env_prefix="DATABASE_", env_file=".env", extra="ignore")

    url: str = "postgresql+asyncpg://payments:payments@localhost:5432/payments"
    pool_size: int = Field(default=5, gt=0)
    echo_sql: bool = False
    # Fail fast instead of hanging when Postgres is down or unresponsive: the error is
    # then classified as transient and retried with backoff.
    connect_timeout_seconds: float = Field(default=5.0, gt=0)
    command_timeout_seconds: float = Field(default=10.0, gt=0)


class RedisSettings(BaseSettings):
    """Redis connection, from REDIS_URL."""

    model_config = SettingsConfigDict(env_prefix="REDIS_", env_file=".env", extra="ignore")

    url: str = "redis://localhost:6379/0"
    # Same idea: a Redis call that hangs is reported as a (transient) failure.
    socket_timeout_seconds: float = Field(default=2.0, gt=0)


class IdempotencySettings(BaseSettings):
    """Idempotency key lifetimes, from IDEMPOTENCY_* env vars."""

    model_config = SettingsConfigDict(env_prefix="IDEMPOTENCY_", env_file=".env", extra="ignore")

    # Lease: how long a worker may hold "processing" before others may take over.
    # Must exceed the slowest normal processing time. Capped well below Kafka's
    # max_poll_interval (300 s), because a worker may wait out a lease while it
    # keeps the message in hand.
    lease_ttl_seconds: int = Field(default=30, gt=0, le=240)
    # Done marker: how long duplicates are recognised. Must exceed the provider's
    # retry window (typically up to a few days).
    done_ttl_seconds: int = Field(default=7 * 24 * 3600, gt=0)
    # How often a worker that found someone else's lease checks again.
    lease_poll_seconds: float = Field(default=1.0, gt=0)

    @model_validator(mode="after")
    def _lease_shorter_than_done(self) -> IdempotencySettings:
        if self.lease_ttl_seconds >= self.done_ttl_seconds:
            raise ValueError("lease_ttl_seconds must be shorter than done_ttl_seconds")
        return self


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
    redis: RedisSettings = Field(default_factory=RedisSettings)
    idempotency: IdempotencySettings = Field(default_factory=IdempotencySettings)
    database: DatabaseSettings = Field(default_factory=DatabaseSettings)
