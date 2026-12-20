from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from domain.entities import EventType, PaymentEvent
from domain.money import Money
from interfaces.api.schemas import PaymentWebhook


def test_valid_payload_maps_to_domain(valid_payload: dict[str, Any]) -> None:
    event = PaymentWebhook.model_validate(valid_payload).to_domain()
    assert isinstance(event, PaymentEvent)
    assert event.type is EventType.PAYMENT_SUCCEEDED
    assert event.amount == Money(1999, "USD")
    assert event.created_at.tzinfo is not None


def test_unknown_extra_fields_are_ignored(valid_payload: dict[str, Any]) -> None:
    PaymentWebhook.model_validate({**valid_payload, "livemode": True})


@pytest.mark.parametrize(
    "missing", ["event_id", "type", "amount", "currency", "order_ref", "created_at"]
)
def test_missing_required_field(valid_payload: dict[str, Any], missing: str) -> None:
    del valid_payload[missing]
    with pytest.raises(ValidationError):
        PaymentWebhook.model_validate(valid_payload)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("event_id", ""),
        ("event_id", "evt with spaces"),
        ("type", "payment.exploded"),
        ("amount", 0),
        ("amount", -5),
        ("amount", 19.99),
        ("amount", "1999"),
        ("currency", "usd"),
        ("currency", "DOLLARS"),
        ("order_ref", ""),
        ("created_at", "2026-12-19T10:00:00"),  # naive: no timezone
        ("created_at", "not-a-date"),
    ],
)
def test_invalid_field_values(valid_payload: dict[str, Any], field: str, value: Any) -> None:
    valid_payload[field] = value
    with pytest.raises(ValidationError):
        PaymentWebhook.model_validate(valid_payload)
