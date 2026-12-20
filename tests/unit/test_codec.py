from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from domain.entities import EventType, PaymentEvent
from domain.money import Money
from infrastructure.messaging.codec import EventDecodeError, decode_event, encode_event

EVENT = PaymentEvent(
    event_id="evt_1",
    type=EventType.REFUND_CREATED,
    amount=Money(500, "EUR"),
    order_ref="ord_7",
    created_at=datetime(2026, 12, 20, 9, 30, tzinfo=UTC),
)


def test_round_trip() -> None:
    assert decode_event(encode_event(EVENT)) == EVENT


def test_encoded_form_is_compact_json() -> None:
    raw = json.loads(encode_event(EVENT))
    assert raw == {
        "event_id": "evt_1",
        "type": "refund.created",
        "amount_minor": 500,
        "currency": "EUR",
        "order_ref": "ord_7",
        "created_at": "2026-12-20T09:30:00+00:00",
    }


def _encoded(**overrides: object) -> bytes:
    raw = json.loads(encode_event(EVENT))
    raw.update(overrides)
    return json.dumps(raw).encode()


@pytest.mark.parametrize(
    "data",
    [
        b"not json",
        b"[]",
        b'{"event_id": "evt_1"}',
        _encoded(type="payment.exploded"),
        _encoded(amount_minor=-1),
        _encoded(currency="usd"),
        _encoded(created_at="yesterday"),
        _encoded(created_at="2026-12-20T09:30:00"),  # naive
    ],
)
def test_invalid_messages_raise_decode_error(data: bytes) -> None:
    with pytest.raises(EventDecodeError):
        decode_event(data)
