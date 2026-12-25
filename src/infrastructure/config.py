"""Application configuration, loaded from environment variables (and .env if present)."""

from __future__ import annotations

from typing import Literal

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from application.retry import RetryPolicy
from infrastructure.logging_config import LogFormat


class KafkaSettings(BaseSettings):
    """Kafka connection settings, from KAFKA_* env vars (shared by API and worker)."""

    model_config = SettingsConfigDict(env_prefix="KAFKA_", env_file=".env", extra="ignore")

    bootstrap_servers: str = "localhost:19092"
    topic: str = "payment-events"
    # Where the worker parks messages it can never process (original bytes + headers).
    dlq_topic: str = "payment-events-dlq"
    consumer_group: str = "payment-workers"
    # Max time the API waits for the broker to acknowledge a publish before giving up
    # (and returning 503). Must stay well below the provider's webhook timeout.
    publish_timeout_seconds: float = Field(default=5.0, gt=0)


class DatabaseSettings(BaseSettings):
    """PostgreSQL connection, from DATABASE_URL (SQLAlchemy URL, asyncpg driver)."""

    model_config = SettingsConfigDict(env_prefix="DATABASE_", env_file=".env", extra="ignore")

    url: str = "postgresql+asyncpg://payments:payments@localhost:55432/payments"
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
    # Crash-loop guard: how long a delivery count (deliveries:{event_id}) is kept.
    delivery_count_ttl_seconds: int = Field(default=24 * 3600, gt=0)

    @model_validator(mode="after")
    def _lease_shorter_than_done(self) -> IdempotencySettings:
        if self.lease_ttl_seconds >= self.done_ttl_seconds:
            raise ValueError("lease_ttl_seconds must be shorter than done_ttl_seconds")
        return self


# Retrying one message keeps it "in hand", so the total backoff must stay well below
# Kafka's max.poll.interval (300 s), or the worker is evicted from its group.
MAX_TOTAL_BACKOFF_SECONDS = 240


class RetrySettings(BaseSettings):
    """Backoff for transient failures, from RETRY_* env vars."""

    model_config = SettingsConfigDict(env_prefix="RETRY_", env_file=".env", extra="ignore")

    # Total attempts per message, including the first.
    max_attempts: int = Field(default=8, ge=1, le=20)
    base_delay_seconds: float = Field(default=0.5, gt=0)
    max_delay_seconds: float = Field(default=15.0, gt=0)

    @model_validator(mode="after")
    def _bounded(self) -> RetrySettings:
        if self.base_delay_seconds > self.max_delay_seconds:
            raise ValueError("base_delay_seconds must not exceed max_delay_seconds")
        worst = self.policy().worst_case_total_delay()
        if worst > MAX_TOTAL_BACKOFF_SECONDS:
            raise ValueError(
                f"worst-case total backoff {worst:.0f}s exceeds {MAX_TOTAL_BACKOFF_SECONDS}s"
            )
        return self

    def policy(self) -> RetryPolicy:
        return RetryPolicy(self.max_attempts, self.base_delay_seconds, self.max_delay_seconds)


LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR"]


class ApiSettings(BaseSettings):
    """Settings for the webhook API process."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Required: the app refuses to start without it. SecretStr hides it in repr/logs.
    webhook_secret: SecretStr = Field(min_length=16)
    log_level: LogLevel = "INFO"
    log_format: LogFormat = "json"
    kafka: KafkaSettings = Field(default_factory=KafkaSettings)
    # For GET /stats (row counts).
    database: DatabaseSettings = Field(default_factory=DatabaseSettings)


class WorkerSettings(BaseSettings):
    """Settings for the event-processing worker process."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    log_level: LogLevel = "INFO"
    log_format: LogFormat = "json"
    # Prometheus scrapes the worker here (GET :9100/metrics).
    metrics_port: int = Field(default=9100, gt=0, lt=65536)
    # Crash-loop guard: an event whose deliveries crashed the worker this many times
    # is dead-lettered (error_type=CrashLoop) on the next delivery.
    max_deliveries: int = Field(default=5, ge=1)
    kafka: KafkaSettings = Field(default_factory=KafkaSettings)
    redis: RedisSettings = Field(default_factory=RedisSettings)
    idempotency: IdempotencySettings = Field(default_factory=IdempotencySettings)
    database: DatabaseSettings = Field(default_factory=DatabaseSettings)
    retry: RetrySettings = Field(default_factory=RetrySettings)
