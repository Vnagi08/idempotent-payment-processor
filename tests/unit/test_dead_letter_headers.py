from __future__ import annotations

from datetime import UTC, datetime

from application.ports import DeadLetter, MessageSource
from infrastructure.messaging.kafka_dead_letter import (
    HEADERS,
    MAX_ERROR_MESSAGE_CHARS,
    dead_letter_headers,
)


def _letter(event_id: str | None = "evt_1", message: str = "boom") -> DeadLetter:
    return DeadLetter(
        payload=b'{"event_id":"evt_1"}',
        source=MessageSource("payment-events", 2, 41),
        error_type="BusinessRuleViolationError",
        error_message=message,
        attempts=1,
        failed_at=datetime(2026, 12, 24, 9, 30, tzinfo=UTC),
        event_id=event_id,
    )


def test_headers_carry_error_and_original_position() -> None:
    headers = dict(dead_letter_headers(_letter()))

    assert list(headers) == list(HEADERS)
    assert headers == {
        "error_type": b"BusinessRuleViolationError",
        "error_message": b"boom",
        "attempts": b"1",
        "original_topic": b"payment-events",
        "original_partition": b"2",
        "original_offset": b"41",
        "failed_at": b"2026-12-24T09:30:00+00:00",
        "event_id": b"evt_1",
    }


def test_undecodable_payload_has_empty_event_id() -> None:
    assert dict(dead_letter_headers(_letter(event_id=None)))["event_id"] == b""


def test_long_error_messages_are_truncated() -> None:
    headers = dict(dead_letter_headers(_letter(message="x" * 10_000)))

    assert len(headers["error_message"]) == MAX_ERROR_MESSAGE_CHARS


def test_non_ascii_error_messages_are_utf8() -> None:
    headers = dict(dead_letter_headers(_letter(message="Währung € ungültig")))

    assert headers["error_message"].decode("utf-8") == "Währung € ungültig"
