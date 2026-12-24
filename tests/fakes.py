"""In-memory test doubles for application ports."""

from __future__ import annotations

import copy
from collections.abc import AsyncIterator
from dataclasses import dataclass
from types import TracebackType
from typing import Self

from aiokafka import TopicPartition
from aiokafka.errors import CommitFailedError

from application.ports import (
    DeadLetter,
    DuplicateEventError,
    EventPublishError,
    IdempotencyStatus,
    Lease,
)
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


class InMemoryDeadLetterQueue:
    """Fake DeadLetterQueue: records letters; can fail the next N publishes."""

    def __init__(self, journal: list[str] | None = None) -> None:
        self.letters: list[DeadLetter] = []
        self.failures: list[Exception] = []
        self.journal = journal if journal is not None else []

    def fail_next(self, error: Exception, times: int = 1) -> None:
        self.failures.extend([error] * times)

    async def publish(self, letter: DeadLetter) -> None:
        if self.failures:
            self.journal.append("dlq_publish_failed")
            raise self.failures.pop(0)
        self.journal.append("dlq_publish")
        self.letters.append(letter)


class InMemoryIdempotencyStore:
    """Fake IdempotencyStore. TTLs are not modelled; use `expire()` to simulate one.

    try_acquire has no `await` between its check and its write, so under asyncio
    (one thread) it is atomic — the same guarantee Redis gives a single SET NX.
    Tests may set `status[id] = "processing"` directly: that is *another* worker's
    lease (no token of ours), which release() must therefore leave alone.
    """

    def __init__(self, journal: list[str] | None = None) -> None:
        self.status: dict[str, IdempotencyStatus] = {}
        self.tokens: dict[str, str] = {}
        self.mark_done_calls: list[str] = []
        self.mark_dead_calls: list[str] = []
        self.journal = journal if journal is not None else []
        self._failures: dict[str, list[Exception]] = {}
        self._issued = 0

    def fail_next(self, method: str, error: Exception, times: int = 1) -> None:
        """Make the next `times` calls of `method` raise `error` (e.g. Redis down)."""
        self._failures.setdefault(method, []).extend([error] * times)

    def _maybe_fail(self, method: str) -> None:
        pending = self._failures.get(method)
        if pending:
            raise pending.pop(0)

    async def try_acquire(self, event_id: str) -> Lease | None:
        self.journal.append("try_acquire")
        self._maybe_fail("try_acquire")
        if event_id in self.status:
            return None
        self._issued += 1
        token = f"tok{self._issued}"
        self.status[event_id] = "processing"
        self.tokens[event_id] = token
        return Lease(event_id, token)

    async def release(self, lease: Lease) -> bool:
        self.journal.append("release")
        self._maybe_fail("release")
        if self.status.get(lease.event_id) == "processing" and (
            self.tokens.get(lease.event_id) == lease.token
        ):
            del self.status[lease.event_id]
            del self.tokens[lease.event_id]
            return True
        return False

    async def mark_done(self, event_id: str) -> None:
        self.journal.append("mark_done")
        self._maybe_fail("mark_done")
        self.mark_done_calls.append(event_id)
        self.status[event_id] = "done"
        self.tokens.pop(event_id, None)

    async def mark_dead(self, event_id: str) -> None:
        self.journal.append("mark_dead")
        self._maybe_fail("mark_dead")
        self.mark_dead_calls.append(event_id)
        self.status[event_id] = "dead"
        self.tokens.pop(event_id, None)

    async def get_status(self, event_id: str) -> IdempotencyStatus | None:
        self._maybe_fail("get_status")
        return self.status.get(event_id)

    def expire(self, event_id: str) -> None:
        """Simulate the key's TTL running out."""
        self.status.pop(event_id, None)
        self.tokens.pop(event_id, None)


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
        # Each commit() pops one of these and raises it instead of committing
        # (the database "dies" at commit time; nothing becomes visible).
        self.fail_next_commits: list[Exception] = []
        # Each transaction start pops one of these and raises it (no connection).
        self.fail_next_begins: list[Exception] = []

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
        if self.db.fail_next_begins:
            raise self.db.fail_next_begins.pop(0)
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
        if self.db.fail_next_commits:
            self.db.journal.append("db_commit_failed")
            raise self.db.fail_next_commits.pop(0)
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


class InMemoryDeliveryCounter:
    """DeliveryCounter in a dict. `fail_next(error, times)` makes calls raise."""

    def __init__(self) -> None:
        self.counts: dict[str, int] = {}
        self._failures: list[Exception] = []

    def fail_next(self, error: Exception, times: int = 1) -> None:
        self._failures.extend([error] * times)

    def _maybe_fail(self) -> None:
        if self._failures:
            raise self._failures.pop(0)

    async def increment(self, event_id: str) -> int:
        self._maybe_fail()
        self.counts[event_id] = self.counts.get(event_id, 0) + 1
        return self.counts[event_id]

    async def forgive(self, event_id: str) -> None:
        self._maybe_fail()
        if self.counts.get(event_id, 0) > 0:
            self.counts[event_id] -= 1

    async def reset(self, event_id: str) -> None:
        self._maybe_fail()
        self.counts.pop(event_id, None)
