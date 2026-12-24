"""Pydantic v2 schemas for the HTTP boundary."""

from __future__ import annotations

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from domain.entities import EventType, PaymentEvent
from domain.money import Money


class PaymentWebhook(BaseModel):
    """Payload sent by the payment provider."""

    # extra="ignore": providers add fields over time; unknown fields must not break us.
    model_config = ConfigDict(frozen=True, extra="ignore")

    event_id: str = Field(min_length=1, max_length=255, pattern=r"^[A-Za-z0-9_.:\-]+$")
    type: EventType
    # strict: reject 19.99, "1999", true — only a real JSON integer in minor units.
    amount: int = Field(gt=0, strict=True)
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    order_ref: str = Field(min_length=1, max_length=255)
    created_at: AwareDatetime  # must include a timezone offset, e.g. "Z" or "+05:30"

    def to_domain(self) -> PaymentEvent:
        return PaymentEvent(
            event_id=self.event_id,
            type=self.type,
            amount=Money(self.amount, self.currency),
            order_ref=self.order_ref,
            created_at=self.created_at,
        )


class AcceptedResponse(BaseModel):
    status: str = "accepted"
    event_id: str


class StatsResponse(BaseModel):
    orders: int
    refunds: int
    processed_events: int
    dead_letters: int
