"""Race demo: why the idempotency check must be ONE atomic operation.

50 concurrent deliveries of the same event, two stores with identical latency:
  * NaiveGetThenSetStore: GET (round trip) ... then SET (round trip)
  * AtomicSetNxStore:     one round trip; the server checks-and-sets in one step
Since Day 4 a (fake) database with UNIQUE(event_id) sits behind Redis, so we count
both how many deliveries reached the database and how often the effect ran.
`await asyncio.sleep(0)` stands for a network round trip: it lets every other task
run before this one continues, exactly like waiting for Redis would.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime

from application.ports import IdempotencyStatus, Lease, UnitOfWork
from application.use_cases.process_payment_event import ProcessingOutcome, ProcessPaymentEvent
from domain.entities import EventType, PaymentEvent
from domain.money import Money
from fakes import FakeDatabase, FakeUnitOfWork

CONCURRENT_DELIVERIES = 50

EVENT = PaymentEvent(
    event_id="evt_race",
    type=EventType.PAYMENT_SUCCEEDED,
    amount=Money(1999, "USD"),
    order_ref="ord_42",
    created_at=datetime(2026, 12, 23, tzinfo=UTC),
)


async def round_trip() -> None:
    await asyncio.sleep(0)


class NaiveGetThenSetStore:
    """WRONG: check and write are two separate commands with a gap in between."""

    def __init__(self) -> None:
        self._data: dict[str, IdempotencyStatus] = {}

    async def try_acquire(self, event_id: str) -> Lease | None:
        await round_trip()  # GET idem:{id}
        if event_id in self._data:
            return None
        # <-- gap: every other task can GET here and also see "absent"
        await round_trip()  # SET idem:{id} processing
        self._data[event_id] = "processing"
        return Lease(event_id, "naive")

    async def mark_done(self, event_id: str) -> None:
        await round_trip()
        self._data[event_id] = "done"

    async def get_status(self, event_id: str) -> IdempotencyStatus | None:
        await round_trip()
        return self._data.get(event_id)


class AtomicSetNxStore(NaiveGetThenSetStore):
    """RIGHT: SET NX — one command; Redis checks and writes with no gap."""

    async def try_acquire(self, event_id: str) -> Lease | None:
        await round_trip()  # SET idem:{id} processing NX EX ...
        # Server side, single-threaded: no other command runs between these lines.
        if event_id in self._data:
            return None
        self._data[event_id] = "processing"
        return Lease(event_id, "atomic")


@dataclass
class RaceResult:
    transactions_opened: int  # deliveries that got past Redis and hit the database
    times_applied: int  # how often the business effect actually ran
    outcomes: Counter[ProcessingOutcome]


async def _race(store: NaiveGetThenSetStore) -> RaceResult:
    applied: list[str] = []
    db = FakeDatabase()
    opened = 0

    def uow_factory() -> FakeUnitOfWork:
        nonlocal opened
        opened += 1
        return db.uow()

    async def apply(uow: UnitOfWork, event: PaymentEvent) -> None:
        await round_trip()  # the effect takes time too
        applied.append(event.event_id)

    use_case = ProcessPaymentEvent(store, uow_factory, apply)
    outcomes = await asyncio.gather(
        *(use_case.execute(EVENT) for _ in range(CONCURRENT_DELIVERIES))
    )
    return RaceResult(opened, len(applied), Counter(outcomes))


async def test_naive_get_then_set_lets_every_delivery_reach_the_database() -> None:
    result = await _race(NaiveGetThenSetStore())

    print(
        f"\nnaive GET-then-SET: {result.transactions_opened} DB transactions, "
        f"effect applied {result.times_applied}x; {dict(result.outcomes)}"
    )
    # Day 3's bug: the Redis check lets all 50 through...
    assert result.transactions_opened == CONCURRENT_DELIVERIES
    # ...Day 4's safety net: UNIQUE(event_id) still allows only one effect.
    assert result.times_applied == 1
    assert result.outcomes[ProcessingOutcome.PROCESSED] == 1
    assert result.outcomes[ProcessingOutcome.DUPLICATE] == CONCURRENT_DELIVERIES - 1


async def test_set_nx_lets_exactly_one_through() -> None:
    result = await _race(AtomicSetNxStore())

    print(
        f"\nSET NX: {result.transactions_opened} DB transaction, "
        f"effect applied {result.times_applied}x; {dict(result.outcomes)}"
    )
    assert result.transactions_opened == 1  # Redis stopped the other 49: no DB work
    assert result.times_applied == 1
    assert result.outcomes[ProcessingOutcome.PROCESSED] == 1
    # Everyone else was told "in progress" (lease held) or "duplicate" (already done).
    assert result.outcomes[ProcessingOutcome.IN_PROGRESS] + result.outcomes[
        ProcessingOutcome.DUPLICATE
    ] == (CONCURRENT_DELIVERIES - 1)
