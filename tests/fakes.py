"""In-memory test doubles for application ports."""

from __future__ import annotations

from application.ports import EventPublishError, IdempotencyStatus
from domain.entities import PaymentEvent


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

    def __init__(self) -> None:
        self.status: dict[str, IdempotencyStatus] = {}
        self.mark_done_calls: list[str] = []

    async def try_acquire(self, event_id: str) -> bool:
        if event_id in self.status:
            return False
        self.status[event_id] = "processing"
        return True

    async def mark_done(self, event_id: str) -> None:
        self.mark_done_calls.append(event_id)
        self.status[event_id] = "done"

    async def get_status(self, event_id: str) -> IdempotencyStatus | None:
        return self.status.get(event_id)

    def expire(self, event_id: str) -> None:
        """Simulate the key's TTL running out."""
        self.status.pop(event_id, None)
