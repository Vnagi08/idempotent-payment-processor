"""JSON wire format for PaymentEvent messages on Kafka.

Example message value:
    {"event_id": "evt_1", "type": "payment.succeeded", "amount_minor": 1999,
     "currency": "USD", "order_ref": "ord_42", "created_at": "2026-12-19T10:00:00+00:00"}
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

from domain.entities import EventType, PaymentEvent
from domain.errors import DomainError
from domain.money import Money


class EventDecodeError(Exception):
    """Message bytes are not a valid PaymentEvent (a 'poison' message)."""


def encode_event(event: PaymentEvent) -> bytes:
    payload = {
        "event_id": event.event_id,
        "type": event.type.value,
        "amount_minor": event.amount.amount_minor,
        "currency": event.amount.currency,
        "order_ref": event.order_ref,
        "created_at": event.created_at.isoformat(),
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def decode_event(data: bytes) -> PaymentEvent:
    try:
        raw: Any = json.loads(data)
        return PaymentEvent(
            event_id=str(raw["event_id"]),
            type=EventType(raw["type"]),
            amount=Money(raw["amount_minor"], raw["currency"]),
            order_ref=str(raw["order_ref"]),
            created_at=datetime.fromisoformat(raw["created_at"]),
        )
    except (ValueError, KeyError, TypeError, DomainError) as exc:
        # ValueError covers json.JSONDecodeError, bad enum values and bad ISO dates;
        # DomainError covers invalid Money.
        raise EventDecodeError(f"cannot decode event: {exc}") from exc
