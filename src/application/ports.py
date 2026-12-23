"""Ports: abstract interfaces the application needs from the outside world.

Infrastructure provides adapters that implement them (e.g. KafkaQueue implements
EventQueue). The application depends only on these abstractions.
"""

from __future__ import annotations

from typing import Literal, Protocol

from domain.entities import PaymentEvent

IdempotencyStatus = Literal["processing", "done"]


class EventPublishError(Exception):
    """The event could not be durably handed to the queue. Safe for the caller to retry."""


class EventQueue(Protocol):
    """A durable queue that accepts payment events for asynchronous processing."""

    async def publish(self, event: PaymentEvent) -> None:
        """Durably enqueue `event`, or raise EventPublishError.

        Returning normally means the queue has accepted responsibility for the event.
        """
        ...


class IdempotencyStoreError(Exception):
    """The idempotency store could not be reached or answered unexpectedly."""


class IdempotencyStore(Protocol):
    """Tracks which events are being processed or are already done, by event_id."""

    async def try_acquire(self, event_id: str) -> bool:
        """Atomically claim `event_id` for processing (a time-limited lease).

        Returns True for exactly one caller while no lease or done-marker exists;
        False if the event is already being processed or is done.
        """
        ...

    async def mark_done(self, event_id: str) -> None:
        """Record that `event_id` has been fully processed (replaces the lease)."""
        ...

    async def get_status(self, event_id: str) -> IdempotencyStatus | None:
        """'processing' (lease held), 'done', or None (never seen / lease expired)."""
        ...
