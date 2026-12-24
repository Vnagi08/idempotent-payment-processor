"""ProcessPaymentEvent: apply a payment event's effect exactly once per event_id.

Order of operations (the worker commits the Kafka offset after this returns):

    1. Redis  try_acquire   fast path: almost every duplicate stops here, no DB work
    2. DB     transaction   INSERT processed_events + business effect, ONE commit
    3. Redis  mark_done     remember the result so later copies stop at step 1
    (4. Kafka offset commit — in the worker)

The database's UNIQUE(event_id) is the source of truth; Redis only saves work.

Failures (see application/errors.py):
    TransientError  -> release our lease (so a retry can re-acquire immediately
                       instead of waiting out the TTL), then re-raise for the retrier
    DomainError     -> rolled back, raised as BusinessRuleViolationError (permanent);
                       the lease is kept until the caller has dead-lettered the event
    anything else   -> re-raised; the lease expires on its own
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from enum import StrEnum

from application.errors import BusinessRuleViolationError, TransientError
from application.observability import DuplicateLayer, Metrics, NullMetrics, annotate
from application.ports import (
    DuplicateEventError,
    IdempotencyStore,
    IdempotencyStoreError,
    Lease,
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
    DEAD = "dead"  # dead-lettered earlier (Redis says so): skip
    IN_PROGRESS = "in_progress"  # another worker holds the lease: try again later


class ProcessPaymentEvent:
    def __init__(
        self,
        store: IdempotencyStore,
        uow_factory: UnitOfWorkFactory,
        apply: ApplyEvent = apply_payment_event,
        metrics: Metrics | None = None,
    ) -> None:
        self._store = store
        self._uow_factory = uow_factory
        self._apply = apply
        self._metrics: Metrics = metrics or NullMetrics()

    async def execute(self, event: PaymentEvent) -> ProcessingOutcome:
        # 1) Fast path. Only the atomic acquire is trustworthy under concurrency.
        lease = await self._store.try_acquire(event.event_id)
        if lease is None:
            status = await self._store.get_status(event.event_id)
            if status == "done":
                self._skipped("redis")
                return ProcessingOutcome.DUPLICATE
            if status == "dead":
                self._skipped("redis")  # a repeat of an event already dead-lettered
                return ProcessingOutcome.DEAD
            # 'processing' (someone else's lease) — or None if that lease expired in
            # the instant between our two calls; either way, try again later.
            return ProcessingOutcome.IN_PROGRESS

        try:
            # 2) Source of truth. If this fails we do NOT mark done; the DB rejects a
            #    repeat of anything that did commit.
            outcome = await self._commit_effect(event)
            # 3) Remember it — also when the DB says DUPLICATE (e.g. we crashed after
            #    the commit last time): the event IS done, later copies stop at step 1.
            await self._store.mark_done(event.event_id)
        except TransientError:
            # Our retry (or a redelivery) would otherwise find our own stale lease and
            # wait up to a full TTL. Give it back — but only if it is still ours.
            await self._release(lease)
            raise
        return outcome

    def _skipped(self, layer: DuplicateLayer) -> None:
        annotate(duplicate_layer=layer)
        self._metrics.duplicate_skipped(layer)

    async def _release(self, lease: Lease) -> None:
        try:
            released = await self._store.release(lease)
        except IdempotencyStoreError as exc:
            # Redis is the thing that's down: nothing to do, the TTL frees the lease.
            logger.warning("could not release lease (expires by TTL): %r", exc)
            return
        logger.debug("lease released event_id=%s released=%s", lease.event_id, released)

    async def _commit_effect(self, event: PaymentEvent) -> ProcessingOutcome:
        async with self._uow_factory() as uow:
            try:
                # First, so a duplicate fails before any business write is attempted.
                await uow.processed_events.add(event)
            except DuplicateEventError:
                await uow.rollback()
                self._skipped("db")
                logger.debug("duplicate detected by database (processed_events)")
                return ProcessingOutcome.DUPLICATE

            try:
                await self._apply(uow, event)
            except DomainError as exc:
                await uow.rollback()  # the processed_events row goes too
                # Domain -> application classification: retrying cannot change the
                # outcome of a broken business rule. (Infrastructure errors are mapped
                # in the adapters; this one belongs to the use case.)
                raise BusinessRuleViolationError(f"{type(exc).__name__}: {exc}") from exc

            # Effect and processed_events row become visible together — or not at all.
            await uow.commit()
            logger.debug(
                "effect committed event_id=%s type=%s order_ref=%s amount=%s",
                event.event_id,
                event.type,
                event.order_ref,
                event.amount,
            )
            return ProcessingOutcome.PROCESSED
