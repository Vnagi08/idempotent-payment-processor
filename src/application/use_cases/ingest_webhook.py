"""IngestWebhook: accept a validated payment event for asynchronous processing."""

from __future__ import annotations

import logging

from application.ports import EventQueue
from domain.entities import PaymentEvent

logger = logging.getLogger("payment_events.ingest")


class IngestWebhook:
    """Hands a validated event to the durable queue.

    Raises EventPublishError if the queue cannot accept it; the caller (HTTP route)
    must then tell the provider to retry. Duplicate deliveries are NOT filtered here —
    the queue may carry the same event_id more than once; processing must be idempotent.
    """

    def __init__(self, queue: EventQueue) -> None:
        self._queue = queue

    async def execute(self, event: PaymentEvent) -> None:
        await self._queue.publish(event)
        logger.debug("event ingested event_id=%s type=%s", event.event_id, event.type)
