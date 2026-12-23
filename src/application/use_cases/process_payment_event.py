"""ProcessPaymentEvent: apply a payment event's effect exactly once per event_id.

Order of operations (the worker commits the Kafka offset after this returns):

    1. Redis  try_acquire   fast path: almost every duplicate stops here, no DB work
    2. DB     transaction   INSERT processed_events + business effect, ONE commit
    3. Redis  mark_done     remember the result so later copies stop at step 1
    (4. Kafka offset commit — in the worker)

The database's UNIQUE(event_id) is the source of truth; Redis only saves work.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from enum import StrEnum

from application.ports import (
    DuplicateEventError,
    IdempotencyStore,
    UnitOfWork,
    UnitOfWorkFactory,
)
from application.use_cases.apply_payment_event import apply_payment_event
from domain.entities import PaymentEvent
from domain.errors import DomainError

logger = logging.getLogger("payment_events.process")

ApplyEvent = Callable[[UnitOfWork, PaymentEvent], Awaitable[None]]


class ProcessingOutcome(StrEnum):
    PROCESSED = "processed"  # effect + processed_events row committed by us
    DUPLICATE = "duplicate"  # already done (Redis said so, or the DB's UNIQUE did)
    IN_PROGRESS = "in_progress"  # another worker holds the lease: try again later
    REJECTED = "rejected"  # breaks a business rule: nothing written


class ProcessPaymentEvent:
    def __init__(
        self,
        store: IdempotencyStore,
        uow_factory: UnitOfWorkFactory,
        apply: ApplyEvent = apply_payment_event,
    ) -> None:
        self._store = store
        self._uow_factory = uow_factory
        self._apply = apply

    async def execute(self, event: PaymentEvent) -> ProcessingOutcome:
        # 1) Fast path. Only the atomic acquire is trustworthy under concurrency.
        if not await self._store.try_acquire(event.event_id):
            status = await self._store.get_status(event.event_id)
            if status == "done":
                return ProcessingOutcome.DUPLICATE
            # 'processing' (someone else's lease) — or None if that lease expired in
            # the instant between our two calls; either way, try again later.
            return ProcessingOutcome.IN_PROGRESS

        # 2) Source of truth. If this raises (DB down, crash...), we do NOT mark done:
        #    the lease expires and a redelivery retries; the DB rejects a repeat.
        outcome = await self._commit_effect(event)

        # 3) Remember it — also when the DB says DUPLICATE (e.g. we crashed after the
        #    commit last time): the event IS done, later copies can stop at step 1.
        if outcome in (ProcessingOutcome.PROCESSED, ProcessingOutcome.DUPLICATE):
            await self._store.mark_done(event.event_id)
        return outcome

    async def _commit_effect(self, event: PaymentEvent) -> ProcessingOutcome:
        async with self._uow_factory() as uow:
            try:
                # First, so a duplicate fails before any business write is attempted.
                await uow.processed_events.add(event)
            except DuplicateEventError:
                await uow.rollback()
                logger.info(
                    "duplicate detected by database (processed_events) event_id=%s",
                    event.event_id,
                )
                return ProcessingOutcome.DUPLICATE

            try:
                await self._apply(uow, event)
            except DomainError as exc:
                await uow.rollback()  # the processed_events row goes too
                logger.warning(
                    "event rejected by business rules event_id=%s type=%s reason=%s: %s",
                    event.event_id,
                    event.type,
                    type(exc).__name__,
                    exc,
                )
                return ProcessingOutcome.REJECTED

            # Effect and processed_events row become visible together — or not at all.
            await uow.commit()
            logger.info(
                "processing payment committed event_id=%s type=%s order_ref=%s amount=%s",
                event.event_id,
                event.type,
                event.order_ref,
                event.amount,
            )
            return ProcessingOutcome.PROCESSED
