"""Race demo: why the idempotency check must be ONE atomic operation.

50 concurrent deliveries of the same event, two stores with identical latency:
  * NaiveGetThenSetStore: GET (round trip) ... then SET (round trip)
  * AtomicSetNxStore:     one round trip; the server checks-and-sets in one step
`await asyncio.sleep(0)` stands for a network round trip: it lets every other task
run before this one continues, exactly like waiting for Redis would.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from datetime import UTC, datetime

from application.ports import IdempotencyStatus
from application.use_cases.process_payment_event import ProcessingOutcome, ProcessPaymentEvent
from domain.entities import EventType, PaymentEvent
from domain.money import Money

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

    async def try_acquire(self, event_id: str) -> bool:
        await round_trip()  # GET idem:{id}
        if event_id in self._data:
            return False
        # <-- gap: every other task can GET here and also see "absent"
        await round_trip()  # SET idem:{id} processing
        self._data[event_id] = "processing"
        return True

    async def mark_done(self, event_id: str) -> None:
        await round_trip()
        self._data[event_id] = "done"

    async def get_status(self, event_id: str) -> IdempotencyStatus | None:
        await round_trip()
        return self._data.get(event_id)


class AtomicSetNxStore(NaiveGetThenSetStore):
    """RIGHT: SET NX — one command; Redis checks and writes with no gap."""

    async def try_acquire(self, event_id: str) -> bool:
        await round_trip()  # SET idem:{id} processing NX EX ...
        # Server side, single-threaded: no other command runs between these lines.
        if event_id in self._data:
            return False
        self._data[event_id] = "processing"
        return True


async def _race(store: NaiveGetThenSetStore) -> tuple[int, Counter[ProcessingOutcome]]:
    applied: list[str] = []

    async def apply(event: PaymentEvent) -> None:
        await round_trip()  # the effect takes time too
        applied.append(event.event_id)

    use_case = ProcessPaymentEvent(store, apply)
    outcomes = await asyncio.gather(
        *(use_case.execute(EVENT) for _ in range(CONCURRENT_DELIVERIES))
    )
    return len(applied), Counter(outcomes)


async def test_naive_get_then_set_double_processes_under_concurrency() -> None:
    times_applied, outcomes = await _race(NaiveGetThenSetStore())

    print(f"\nnaive GET-then-SET: effect applied {times_applied}x; {dict(outcomes)}")
    assert times_applied > 1  # the bug: one payment, many effects
    assert outcomes[ProcessingOutcome.PROCESSED] == times_applied


async def test_set_nx_lets_exactly_one_through() -> None:
    times_applied, outcomes = await _race(AtomicSetNxStore())

    print(f"\nSET NX: effect applied {times_applied}x; {dict(outcomes)}")
    assert times_applied == 1
    assert outcomes[ProcessingOutcome.PROCESSED] == 1
    # Everyone else was told "in progress" (lease held) or "duplicate" (already done).
    assert outcomes[ProcessingOutcome.IN_PROGRESS] + outcomes[ProcessingOutcome.DUPLICATE] == (
        CONCURRENT_DELIVERIES - 1
    )
