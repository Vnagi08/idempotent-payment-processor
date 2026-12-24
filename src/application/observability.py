"""Observability seams the application can use without knowing about any backend.

Log context (correlation fields) — built on contextvars:

    with log_context(partition=0, offset=41):     # interfaces layer, per message/request
        ...
        annotate(event_id="evt_1")                 # deeper layers add what they learn
        annotate(attempt=2)
        logger.warning("retrying")                 # -> carries partition, offset, event_id, attempt

A ContextVar is per asyncio task (and copied into tasks created inside it), so
concurrent requests never see each other's fields. `annotate` updates the innermost
context in place, so fields added deep in the call stack are still there when the
outer layer writes the one outcome line.

Metrics — the `Metrics` port; the Prometheus adapter lives in infrastructure.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Literal, Protocol

_fields: ContextVar[dict[str, object] | None] = ContextVar("log_fields", default=None)


@contextmanager
def log_context(**fields: object) -> Iterator[None]:
    """Open a (nested) context: these fields are attached to every log line inside."""
    parent = _fields.get() or {}
    token = _fields.set({**parent, **fields})
    try:
        yield
    finally:
        _fields.reset(token)


def annotate(**fields: object) -> None:
    """Add fields to the innermost open context (no-op outside any context)."""
    current = _fields.get()
    if current is not None:
        current.update(fields)


def current_log_fields() -> dict[str, object]:
    return dict(_fields.get() or {})


# ----------------------------------------------------------------- metrics

DuplicateLayer = Literal["redis", "db"]


class Metrics(Protocol):
    """What the system counts. Names follow the Prometheus series they become."""

    def event_received(self, result: str) -> None:
        """events_received_total{result}: webhooks by API verdict (accepted, ...)."""

    def event_processed(self) -> None:
        """events_processed_total: effects committed."""

    def duplicate_skipped(self, layer: DuplicateLayer) -> None:
        """duplicates_skipped_total{layer}: stopped by Redis (fast path) or the DB."""

    def retried(self, operation: str) -> None:
        """retries_total{operation}: transient failures that were retried."""

    def dead_lettered(self, error_type: str) -> None:
        """dlq_total{error_type}: messages parked in the DLQ."""

    def observe_processing(self, seconds: float, outcome: str) -> None:
        """processing_seconds{outcome}: time to a final outcome for one message."""

    def worker_crashed(self) -> None:
        """worker_crashes_total: consume loop died and was restarted."""

    def redis_unavailable(self, operation: str) -> None:
        """redis_unavailable_total{operation}: degraded-mode fallbacks."""


class NullMetrics:
    """Default: counts nothing (tests, or when no backend is configured)."""

    def event_received(self, result: str) -> None:
        pass

    def event_processed(self) -> None:
        pass

    def duplicate_skipped(self, layer: DuplicateLayer) -> None:
        pass

    def retried(self, operation: str) -> None:
        pass

    def dead_lettered(self, error_type: str) -> None:
        pass

    def observe_processing(self, seconds: float, outcome: str) -> None:
        pass

    def worker_crashed(self) -> None:
        pass

    def redis_unavailable(self, operation: str) -> None:
        pass
