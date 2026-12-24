"""Ports: abstract interfaces the application needs from the outside world.

Infrastructure provides adapters that implement them (e.g. KafkaQueue implements
EventQueue). The application depends only on these abstractions.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from types import TracebackType
from typing import Literal, Protocol, Self

from application.errors import TransientError
from domain.entities import Order, PaymentEvent, Refund

IdempotencyStatus = Literal["processing", "done", "dead"]


class EventPublishError(TransientError):
    """The event could not be durably handed to the queue. Safe for the caller to retry."""


class EventQueue(Protocol):
    """A durable queue that accepts payment events for asynchronous processing."""

    async def publish(self, event: PaymentEvent) -> None:
        """Durably enqueue `event`, or raise EventPublishError.

        Returning normally means the queue has accepted responsibility for the event.
        """
        ...


class IdempotencyStoreError(TransientError):
    """The idempotency store could not be reached or answered unexpectedly."""


@dataclass(frozen=True)
class Lease:
    """Proof that this worker holds the processing lease for `event_id`.

    `token` is unique per acquisition, so a worker can later delete the lease only
    if it is still its own (not one another worker took after ours expired).
    """

    event_id: str
    token: str


class IdempotencyStore(Protocol):
    """Tracks which events are being processed, done, or dead-lettered, by event_id."""

    async def try_acquire(self, event_id: str) -> Lease | None:
        """Atomically claim `event_id` for processing (a time-limited lease).

        Returns a Lease for exactly one caller while no lease or marker exists;
        None if the event is being processed elsewhere, done, or dead.
        """
        ...

    async def release(self, lease: Lease) -> bool:
        """Give the lease up early, so a retry need not wait for its TTL.

        Deletes the key only if it still holds this lease's token (compare-and-delete).
        Returns False if the lease had already expired or now belongs to someone else.
        """
        ...

    async def mark_done(self, event_id: str) -> None:
        """Record that `event_id` has been fully processed (replaces the lease)."""
        ...

    async def mark_dead(self, event_id: str) -> None:
        """Record that `event_id` was dead-lettered, so redeliveries skip it."""
        ...

    async def get_status(self, event_id: str) -> IdempotencyStatus | None:
        """'processing' (lease held), 'done', 'dead', or None (never seen / expired)."""
        ...


class DeliveryCounter(Protocol):
    """Counts how often each event has been delivered to a worker (crash-loop guard).

    An event that crashes the worker is never committed, so Kafka redelivers it
    forever. Counting deliveries (outside the worker's memory, which dies with it)
    lets us notice and park it. Failures raise IdempotencyStoreError.
    """

    async def increment(self, event_id: str) -> int:
        """Count one more delivery of `event_id`; return the new total (first = 1)."""
        ...

    async def forgive(self, event_id: str) -> None:
        """Take back one delivery: it failed for a reason that is not the event's fault."""
        ...

    async def reset(self, event_id: str) -> None:
        """Forget the count: the event reached a final outcome."""
        ...


# ----------------------------------------------------------------- dead letters


@dataclass(frozen=True)
class MessageSource:
    """Where a message was read from (for Kafka: topic, partition, offset)."""

    topic: str
    partition: int
    offset: int


@dataclass(frozen=True)
class DeadLetter:
    """A message we gave up on, with everything needed to investigate or replay it."""

    payload: bytes  # the original message value, byte for byte (replayable as is)
    source: MessageSource
    error_type: str  # e.g. "BusinessRuleViolationError"
    error_message: str
    attempts: int  # processing attempts made before giving up
    failed_at: datetime
    event_id: str | None  # None if the payload could not even be decoded


class DeadLetterPublishError(TransientError):
    """The dead-letter queue did not durably accept the message."""


class DeadLetterQueue(Protocol):
    async def publish(self, letter: DeadLetter) -> None:
        """Durably store `letter`, or raise DeadLetterPublishError.

        Returning normally means the DLQ has it: only then may the original
        message's offset be committed.
        """
        ...


# ----------------------------------------------------------------- persistence


class DuplicateEventError(Exception):
    """processed_events already contains this event_id: its effect was committed before."""


class PersistenceUnavailableError(TransientError):
    """The database could not be reached or timed out; the transaction was rolled back."""


class OrderRepository(Protocol):
    async def get(self, order_ref: str) -> Order | None: ...

    async def add(self, order: Order) -> None: ...

    async def update(self, order: Order) -> None: ...


class RefundRepository(Protocol):
    async def add(self, refund: Refund) -> None: ...


class ProcessedEventRepository(Protocol):
    async def add(self, event: PaymentEvent) -> None:
        """Record that `event`'s effect is part of this transaction.

        Raises DuplicateEventError if the event_id was already recorded (the
        database's UNIQUE constraint is the source of truth).
        """
        ...


class UnitOfWork(Protocol):
    """One database transaction spanning several repositories.

    async with uow_factory() as uow:
        ...writes via uow.orders / uow.refunds / uow.processed_events...
        await uow.commit()          # all writes become visible together
    # leaving the block without commit() (or with an exception) rolls everything back
    """

    @property
    def orders(self) -> OrderRepository: ...

    @property
    def refunds(self) -> RefundRepository: ...

    @property
    def processed_events(self) -> ProcessedEventRepository: ...

    async def __aenter__(self) -> Self: ...

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None: ...

    async def commit(self) -> None: ...

    async def rollback(self) -> None: ...


UnitOfWorkFactory = Callable[[], UnitOfWork]


# ----------------------------------------------------------------- stats


class StatsUnavailableError(TransientError):
    """A dependency needed for the stats (database, broker) cannot be reached."""


@dataclass(frozen=True, slots=True)
class TableCounts:
    orders: int
    refunds: int
    processed_events: int


class TableCounter(Protocol):
    async def counts(self) -> TableCounts:
        """Row counts, read together (one statement, one snapshot)."""
        ...


class DeadLetterCount(Protocol):
    async def total(self) -> int:
        """How many messages the dead-letter queue holds (0 if it doesn't exist yet)."""
        ...
