"""Ports: abstract interfaces the application needs from the outside world.

Infrastructure provides adapters that implement them (e.g. KafkaQueue implements
EventQueue). The application depends only on these abstractions.
"""

from __future__ import annotations

from collections.abc import Callable
from types import TracebackType
from typing import Literal, Protocol, Self

from application.errors import TransientError
from domain.entities import Order, PaymentEvent, Refund

IdempotencyStatus = Literal["processing", "done"]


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
