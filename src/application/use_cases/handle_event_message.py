"""HandleEventMessage: one consumed message -> a final outcome, or an exception.

    decode ──── PermanentError ─────────────────────────────► dead-letter ──► return
      │
      ▼
    count this delivery ── > max_deliveries ── CrashLoop ──► dead-letter ──► mark dead ──► return
      │                    (earlier deliveries crashed the worker: a poison pill)
      ▼
    ProcessPaymentEvent, retried with backoff on TransientError
      │  PROCESSED / DUPLICATE / DEAD ─────────────────────────────────────► return
      │  IN_PROGRESS ── wait, ask again (another worker's lease; not an attempt)
      │  PermanentError ────────────────────► dead-letter ──► mark dead ───► return
      │  RetriesExhaustedError / unclassified exception ───────────────────► raise
      ▼
    Return  = the caller MAY commit the offset (the event is done, or safely parked).
    Raise   = the caller must NOT commit: the message must be redelivered.

Order on the dead-letter path: DLQ publish -> mark dead -> (caller) offset commit.
"Dead" may only be claimed once the DLQ durably has the message; if the publish
fails we raise, nothing is marked, and a redelivery dead-letters it again.

Crash-loop guard: the delivery count lives in Redis (the worker's memory dies with
the crash). A final outcome resets it; RetriesExhaustedError takes the delivery back
(an outage is not the event's fault); an unclassified exception leaves it counted.
If Redis is down the guard is skipped (degraded mode), never the message.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from enum import StrEnum

from application.errors import CrashLoopError, PermanentError, RetriesExhaustedError, error_type_of
from application.observability import Metrics, NullMetrics, annotate
from application.ports import (
    DeadLetter,
    DeadLetterQueue,
    DeliveryCounter,
    IdempotencyStore,
    IdempotencyStoreError,
    MessageSource,
)
from application.retry import Retrier
from application.use_cases.process_payment_event import ProcessingOutcome, ProcessPaymentEvent
from domain.entities import PaymentEvent

logger = logging.getLogger("payment_events.handler")

Decode = Callable[[bytes], PaymentEvent]  # raises PermanentError for bad payloads
Clock = Callable[[], datetime]
Sleep = Callable[[float], Awaitable[None]]


def _utc_now() -> datetime:
    return datetime.now(UTC)


class MessageOutcome(StrEnum):
    PROCESSED = "processed"  # effect committed now
    DUPLICATE = "duplicate"  # effect was committed before
    ALREADY_DEAD = "already_dead"  # dead-lettered before: skip
    DEAD_LETTERED = "dead_lettered"  # can never succeed: parked in the DLQ now


_FINAL = {
    ProcessingOutcome.PROCESSED: MessageOutcome.PROCESSED,
    ProcessingOutcome.DUPLICATE: MessageOutcome.DUPLICATE,
    ProcessingOutcome.DEAD: MessageOutcome.ALREADY_DEAD,
}


class HandleEventMessage:
    def __init__(
        self,
        *,
        decode: Decode,
        process: ProcessPaymentEvent,
        dead_letters: DeadLetterQueue,
        store: IdempotencyStore,
        retrier: Retrier,
        lease_poll_seconds: float,
        sleep: Sleep = asyncio.sleep,
        clock: Clock = _utc_now,
        metrics: Metrics | None = None,
        deliveries: DeliveryCounter | None = None,
        max_deliveries: int = 5,
    ) -> None:
        self._metrics: Metrics = metrics or NullMetrics()
        self._deliveries = deliveries
        self._max_deliveries = max_deliveries
        self._decode = decode
        self._process = process
        self._dead_letters = dead_letters
        self._store = store
        self._retrier = retrier
        self._poll = lease_poll_seconds
        self._sleep = sleep
        self._clock = clock

    async def __call__(self, payload: bytes, source: MessageSource) -> MessageOutcome:
        started = time.perf_counter()
        outcome_label = "failed"  # unless we reach a final outcome below
        try:
            outcome = await self._handle(payload, source)
            outcome_label = outcome.value
            if outcome is MessageOutcome.PROCESSED:
                self._metrics.event_processed()
            return outcome
        finally:
            elapsed = time.perf_counter() - started
            annotate(duration_ms=round(elapsed * 1000, 2))
            self._metrics.observe_processing(elapsed, outcome_label)

    async def _handle(self, payload: bytes, source: MessageSource) -> MessageOutcome:
        try:
            event = self._decode(payload)
        except PermanentError as exc:
            # No event_id to remember it by: dead-letter and move on.
            await self._dead_letter(payload, source, exc, attempts=1, event_id=None)
            return MessageOutcome.DEAD_LETTERED

        annotate(event_id=event.event_id)
        delivery = await self._count_delivery(event.event_id)
        try:
            if delivery is not None and delivery > self._max_deliveries:
                crash_loop = CrashLoopError(delivery)
                await self._dead_letter(payload, source, crash_loop, delivery - 1, event.event_id)
                await self._mark_dead(event.event_id)
                outcome = MessageOutcome.DEAD_LETTERED
            else:
                outcome = await self._process_event(event, payload, source)
        except RetriesExhaustedError:
            # A dependency stayed down: not the event's fault, don't count it.
            await self._counter_call("forgive", event.event_id)
            raise
        # (Any other exception: the delivery stays counted. That is the guard.)
        await self._counter_call("reset", event.event_id)
        return outcome

    async def _count_delivery(self, event_id: str) -> int | None:
        if self._deliveries is None:
            return None
        try:
            delivery = await self._deliveries.increment(event_id)
        except IdempotencyStoreError as exc:
            logger.warning(
                "redis unavailable, crash-loop guard skipped for this delivery",
                extra={"redis_operation": "count_delivery", "error": repr(exc), "degraded": True},
            )
            self._metrics.redis_unavailable("count_delivery")
            return None
        annotate(delivery=delivery)
        return delivery

    async def _counter_call(self, operation: str, event_id: str) -> None:
        if self._deliveries is None:
            return
        try:
            if operation == "reset":
                await self._deliveries.reset(event_id)
            else:
                await self._deliveries.forgive(event_id)
        except IdempotencyStoreError as exc:
            # Harmless: the count's TTL clears it; at worst a later crash-loop verdict
            # comes one delivery early.
            logger.warning("could not %s delivery count: %r", operation, exc)
            self._metrics.redis_unavailable(f"{operation}_deliveries")

    async def _process_event(
        self, event: PaymentEvent, payload: bytes, source: MessageSource
    ) -> MessageOutcome:
        attempts = 0

        async def attempt(number: int) -> ProcessingOutcome:
            nonlocal attempts
            attempts = number
            annotate(attempt=number)
            return await self._until_final(event, source)

        try:
            outcome = await self._retrier.run(attempt, what=f"event_id={event.event_id}")
        except PermanentError as exc:
            await self._dead_letter(payload, source, exc, attempts, event.event_id)
            await self._mark_dead(event.event_id)
            return MessageOutcome.DEAD_LETTERED
        return _FINAL[outcome]

    async def _until_final(self, event: PaymentEvent, source: MessageSource) -> ProcessingOutcome:
        """Run the use case, waiting while another worker holds the lease.

        Committing an IN_PROGRESS message could lose the event if that worker has
        crashed, so we wait: either it finishes (-> DUPLICATE) or its lease
        expires and we acquire it (-> PROCESSED). Waiting is not a failed attempt.
        """
        waited = False
        while True:
            outcome = await self._process.execute(event)
            if outcome is not ProcessingOutcome.IN_PROGRESS:
                return outcome
            # Log once at INFO, then quietly poll.
            logger.log(logging.DEBUG if waited else logging.INFO, "lease held elsewhere, waiting")
            waited = True
            await self._sleep(self._poll)

    async def _dead_letter(
        self,
        payload: bytes,
        source: MessageSource,
        error: PermanentError,
        attempts: int,
        event_id: str | None,
    ) -> None:
        letter = DeadLetter(
            payload=payload,
            source=source,
            error_type=error_type_of(error),
            error_message=str(error),
            attempts=attempts,
            failed_at=self._clock(),
            event_id=event_id,
        )

        async def publish(_attempt: int) -> None:
            await self._dead_letters.publish(letter)

        # DeadLetterPublishError is transient: retried. If it never succeeds,
        # RetriesExhaustedError propagates and the offset is NOT committed.
        await self._retrier.run(
            publish,
            what=f"dead-letter {source.topic}/{source.partition}@{source.offset}",
            kind="dead_letter",
        )
        self._metrics.dead_lettered(letter.error_type)
        # Carried by the outcome line the worker writes for this message.
        annotate(
            error_type=letter.error_type, error_message=letter.error_message, attempts=attempts
        )

    async def _mark_dead(self, event_id: str) -> None:
        try:
            await self._store.mark_dead(event_id)
        except IdempotencyStoreError as exc:
            # The DLQ already has the message — that is what matters. Without the
            # marker a later copy is simply dead-lettered once more.
            logger.warning("could not mark event dead: %r", exc)
