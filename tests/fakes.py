"""In-memory test doubles for application ports."""

from __future__ import annotations

import copy
from collections.abc import AsyncIterator
from dataclasses import dataclass
from types import TracebackType
from typing import Self

from aiokafka import TopicPartition
from aiokafka.errors import CommitFailedError

from application.ports import DuplicateEventError, EventPublishError, IdempotencyStatus
from domain.entities import Order, PaymentEvent, Refund

# ----------------------------------------------------------------- kafka consumer


@dataclass
class FakeRecord:
    topic: str
    partition: int
    offset: int
    value: bytes


class FakeConsumer:
    """Stands in for AIOKafkaConsumer: yields the given records; records commits.

    Can reject the first N commits with CommitFailedError (a rebalance).
    """

    def __init__(self, records: list[FakeRecord], reject_first_commits: int = 0) -> None:
        self._records = records
        self._reject = reject_first_commits
        self.committed: list[dict[TopicPartition, int]] = []

    def __aiter__(self) -> AsyncIterator[FakeRecord]:
        return self._iterate()

    async def _iterate(self) -> AsyncIterator[FakeRecord]:
        for record in self._records:
            yield record

    async def commit(self, offsets: dict[TopicPartition, int]) -> None:
        if self._reject > 0:
            self._reject -= 1
            raise CommitFailedError("group rebalanced (simulated)")
        self.committed.append(offsets)


class InMemoryEventQueue:
    """Fake EventQueue: records published events; can be told to fail."""

    def __init__(self) -> None:
        self.published: list[PaymentEvent] = []
        self.fail_with: Exception | None = None

    async def publish(self, event: PaymentEvent) -> None:
        if self.fail_with is not None:
            raise self.fail_with
        self.published.append(event)

    def make_unavailable(self) -> None:
        self.fail_with = EventPublishError("broker down (simulated)")


class InMemoryIdempotencyStore:
    """Fake IdempotencyStore. TTLs are not modelled; use `expire()` to simulate one.

    try_acquire has no `await` between its check and its write, so under asyncio
    (one thread) it is atomic — the same guarantee Redis gives a single SET NX.
    """

    def __init__(self, journal: list[str] | None = None) -> None:
        self.status: dict[str, IdempotencyStatus] = {}
        self.mark_done_calls: list[str] = []
        self.journal = journal if journal is not None else []

    async def try_acquire(self, event_id: str) -> bool:
        self.journal.append("try_acquire")
        if event_id in self.status:
            return False
        self.status[event_id] = "processing"
        return True

    async def mark_done(self, event_id: str) -> None:
        self.journal.append("mark_done")
        self.mark_done_calls.append(event_id)
        self.status[event_id] = "done"

    async def get_status(self, event_id: str) -> IdempotencyStatus | None:
        return self.status.get(event_id)

    def expire(self, event_id: str) -> None:
        """Simulate the key's TTL running out."""
        self.status.pop(event_id, None)


# ----------------------------------------------------------------- database


class FakeDatabase:
    """Committed state shared by all FakeUnitOfWork instances.

    processed_events uniqueness approximates Postgres: an event_id is rejected if it
    is committed OR inserted by another still-open transaction (Postgres would make
    the second INSERT wait, then fail it once the first commits).
    """

    def __init__(self, journal: list[str] | None = None) -> None:
        self.orders: dict[str, Order] = {}
        self.refunds: dict[str, Refund] = {}
        self.processed_event_ids: list[str] = []
        self.pending_event_ids: set[str] = set()
        self.commits = 0
        self.rollbacks = 0
        self.journal = journal if journal is not None else []
        self.fail_on_order_add: Exception | None = None

    def uow(self) -> FakeUnitOfWork:
        return FakeUnitOfWork(self)


class _FakeOrders:
    def __init__(self, uow: FakeUnitOfWork) -> None:
        self._uow = uow

    async def get(self, order_ref: str) -> Order | None:
        order = self._uow.staged_orders.get(order_ref)
        return copy.deepcopy(order)

    async def add(self, order: Order) -> None:
        if self._uow.db.fail_on_order_add is not None:
            raise self._uow.db.fail_on_order_add
        self._uow.staged_orders[order.order_ref] = copy.deepcopy(order)

    async def update(self, order: Order) -> None:
        self._uow.staged_orders[order.order_ref] = copy.deepcopy(order)


class _FakeRefunds:
    def __init__(self, uow: FakeUnitOfWork) -> None:
        self._uow = uow

    async def add(self, refund: Refund) -> None:
        self._uow.staged_refunds[refund.refund_id] = refund


class _FakeProcessedEvents:
    def __init__(self, uow: FakeUnitOfWork) -> None:
        self._uow = uow

    async def add(self, event: PaymentEvent) -> None:
        db = self._uow.db
        if event.event_id in db.processed_event_ids or event.event_id in db.pending_event_ids:
            raise DuplicateEventError(event.event_id)
        db.pending_event_ids.add(event.event_id)
        self._uow.staged_event_ids.append(event.event_id)


class FakeUnitOfWork:
    """Writes go to a private copy; commit() publishes them to the FakeDatabase."""

    def __init__(self, db: FakeDatabase) -> None:
        self.db = db
        self.staged_orders: dict[str, Order] = {}
        self.staged_refunds: dict[str, Refund] = {}
        self.staged_event_ids: list[str] = []
        self.orders = _FakeOrders(self)
        self.refunds = _FakeRefunds(self)
        self.processed_events = _FakeProcessedEvents(self)

    async def __aenter__(self) -> Self:
        self.staged_orders = copy.deepcopy(self.db.orders)
        self.staged_refunds = dict(self.db.refunds)
        self.staged_event_ids = []
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.rollback()  # no-op after commit, like the real one

    async def commit(self) -> None:
        self.db.journal.append("db_commit")
        self.db.commits += 1
        self.db.orders = self.staged_orders
        self.db.refunds = self.staged_refunds
        self.db.processed_event_ids.extend(self.staged_event_ids)
        self.db.pending_event_ids.difference_update(self.staged_event_ids)
        self.staged_event_ids = []
        self.staged_orders = copy.deepcopy(self.db.orders)
        self.staged_refunds = dict(self.db.refunds)

    async def rollback(self) -> None:
        if self.staged_event_ids:
            self.db.journal.append("db_rollback")
            self.db.rollbacks += 1
        self.db.pending_event_ids.difference_update(self.staged_event_ids)
        self.staged_event_ids = []
        self.staged_orders = copy.deepcopy(self.db.orders)
        self.staged_refunds = dict(self.db.refunds)
