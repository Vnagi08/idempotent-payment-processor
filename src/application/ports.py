"""Ports: abstract interfaces the application needs from the outside world.

Infrastructure provides adapters that implement them (e.g. KafkaQueue implements
EventQueue). The application depends only on these abstractions.
"""

from __future__ import annotations

from typing import Protocol

from domain.entities import PaymentEvent


class EventPublishError(Exception):
    """The event could not be durably handed to the queue. Safe for the caller to retry."""


class EventQueue(Protocol):
    """A durable queue that accepts payment events for asynchronous processing."""

    async def publish(self, event: PaymentEvent) -> None:
        """Durably enqueue `event`, or raise EventPublishError.

        Returning normally means the queue has accepted responsibility for the event.
        """
        ...
