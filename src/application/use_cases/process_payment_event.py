"""ProcessPaymentEvent: apply a payment event's effect at most once per event_id."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from enum import StrEnum

from application.ports import IdempotencyStore
from domain.entities import PaymentEvent

logger = logging.getLogger("payment_events.process")

ApplyEvent = Callable[[PaymentEvent], Awaitable[None]]


class ProcessingOutcome(StrEnum):
    PROCESSED = "processed"  # we held the lease, applied the effect, marked done
    DUPLICATE = "duplicate"  # already done earlier: skipped
    IN_PROGRESS = "in_progress"  # another worker holds the lease: skipped for now


async def log_payment(event: PaymentEvent) -> None:
    """Day 3 placeholder for the real effect (database writes arrive on Day 4)."""
    logger.info(
        "processing payment event_id=%s type=%s order_ref=%s amount=%s",
        event.event_id,
        event.type,
        event.order_ref,
        event.amount,
    )


class ProcessPaymentEvent:
    """Idempotency gate around the event's effect.

    1. try_acquire (atomic SET NX) — exactly one caller wins the lease.
    2. Lost? Ask why: 'done' -> DUPLICATE, otherwise -> IN_PROGRESS.
    3. Won: apply the effect, then mark_done. If apply raises, the event is NOT
       marked done; the lease expires after its TTL so a redelivery can retry.
    """

    def __init__(self, store: IdempotencyStore, apply: ApplyEvent = log_payment) -> None:
        self._store = store
        self._apply = apply

    async def execute(self, event: PaymentEvent) -> ProcessingOutcome:
        if not await self._store.try_acquire(event.event_id):
            status = await self._store.get_status(event.event_id)
            if status == "done":
                return ProcessingOutcome.DUPLICATE
            # 'processing' (someone else's lease) — or None if that lease expired in
            # the instant between our two calls; either way, try again later.
            return ProcessingOutcome.IN_PROGRESS

        await self._apply(event)
        await self._store.mark_done(event.event_id)
        return ProcessingOutcome.PROCESSED
