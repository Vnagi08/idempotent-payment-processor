"""In-memory test doubles for application ports."""

from __future__ import annotations

from application.ports import EventPublishError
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
