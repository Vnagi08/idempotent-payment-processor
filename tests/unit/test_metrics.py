"""Prometheus metrics: each outcome moves exactly the counter it should.

Every test uses a private CollectorRegistry, so values start at zero and the tests
can read them back with registry.get_sample_value(name, labels).
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry

from application.ports import MessageSource, PersistenceUnavailableError
from application.retry import Retrier, RetryPolicy
from application.use_cases.handle_event_message import HandleEventMessage
from application.use_cases.process_payment_event import ProcessPaymentEvent
from domain.entities import EventType, PaymentEvent
from domain.money import Money
from fakes import FakeDatabase, InMemoryDeadLetterQueue, InMemoryIdempotencyStore
from infrastructure.messaging.codec import decode_event, encode_event
from infrastructure.metrics import PrometheusMetrics
from interfaces.api.signature import SIGNATURE_HEADER, compute_signature

SOURCE = MessageSource("payment-events", partition=0, offset=7)


def _event(event_id: str, order_ref: str = "ord_1") -> PaymentEvent:
    return PaymentEvent(
        event_id=event_id,
        type=EventType.PAYMENT_SUCCEEDED,
        amount=Money(1999, "USD"),
        order_ref=order_ref,
        created_at=datetime(2026, 12, 24, 8, 0, tzinfo=UTC),
    )


class Rig:
    def __init__(self) -> None:
        self.registry = CollectorRegistry()
        self.metrics = PrometheusMetrics(self.registry)
        self.store = InMemoryIdempotencyStore()
        self.db = FakeDatabase()
        self.dlq = InMemoryDeadLetterQueue()

        async def no_sleep(_: float) -> None:
            return None

        self.handler = HandleEventMessage(
            decode=decode_event,
            process=ProcessPaymentEvent(self.store, self.db.uow, metrics=self.metrics),
            dead_letters=self.dlq,
            store=self.store,
            retrier=Retrier(
                RetryPolicy(4, base_delay=0.1, max_delay=1.0),
                sleep=no_sleep,
                random=lambda: 0.5,
                metrics=self.metrics,
            ),
            lease_poll_seconds=0.01,
            sleep=no_sleep,
            metrics=self.metrics,
        )

    def value(self, name: str, **labels: str) -> float:
        return self.registry.get_sample_value(name, labels) or 0.0


@pytest.fixture
def rig() -> Rig:
    return Rig()


async def test_processed_event_counts_once_and_is_timed(rig: Rig) -> None:
    await rig.handler(encode_event(_event("evt_1")), SOURCE)

    assert rig.value("events_processed_total") == 1
    assert rig.value("processing_seconds_count", outcome="processed") == 1


async def test_duplicate_caught_by_redis_is_labelled_redis(rig: Rig) -> None:
    payload = encode_event(_event("evt_1"))
    await rig.handler(payload, SOURCE)
    await rig.handler(payload, SOURCE)

    assert rig.value("events_processed_total") == 1
    assert rig.value("duplicates_skipped_total", layer="redis") == 1
    assert rig.value("duplicates_skipped_total", layer="db") == 0
    assert rig.value("processing_seconds_count", outcome="duplicate") == 1


async def test_duplicate_caught_by_db_is_labelled_db(rig: Rig) -> None:
    payload = encode_event(_event("evt_1"))
    await rig.handler(payload, SOURCE)
    rig.store.expire("evt_1")  # Redis forgot (TTL, FLUSHALL): only UNIQUE can tell

    await rig.handler(payload, SOURCE)

    assert rig.value("events_processed_total") == 1
    assert rig.value("duplicates_skipped_total", layer="db") == 1
    assert rig.value("duplicates_skipped_total", layer="redis") == 0


async def test_dead_letter_is_counted_by_error_type(rig: Rig) -> None:
    await rig.handler(b"not json", SOURCE)
    await rig.handler(encode_event(_event("evt_pay_1")), SOURCE)
    await rig.handler(encode_event(_event("evt_pay_2")), SOURCE)  # 2nd payment, same order

    assert rig.value("dlq_total", error_type="EventDecodeError") == 1
    assert rig.value("dlq_total", error_type="BusinessRuleViolationError") == 1
    assert rig.value("processing_seconds_count", outcome="dead_lettered") == 2


async def test_redelivered_dead_event_counts_as_redis_duplicate_not_dlq(rig: Rig) -> None:
    await rig.handler(encode_event(_event("evt_pay_1")), SOURCE)
    payload = encode_event(_event("evt_pay_2"))
    await rig.handler(payload, SOURCE)
    await rig.handler(payload, SOURCE)  # redelivery of a dead event

    assert rig.value("dlq_total", error_type="BusinessRuleViolationError") == 1
    assert rig.value("duplicates_skipped_total", layer="redis") == 1


async def test_retries_are_counted_per_retry_not_per_event(rig: Rig) -> None:
    rig.db.fail_next_commits = [PersistenceUnavailableError("postgres down")] * 2

    await rig.handler(encode_event(_event("evt_1")), SOURCE)

    assert rig.value("retries_total", operation="process") == 2
    assert rig.value("events_processed_total") == 1


def test_known_label_values_exist_at_zero_from_startup() -> None:
    registry = CollectorRegistry()
    PrometheusMetrics(registry)
    for layer in ("redis", "db"):
        assert registry.get_sample_value("duplicates_skipped_total", {"layer": layer}) == 0


def test_metrics_endpoint_exposes_api_verdicts(
    client: TestClient, secret: bytes, valid_body: bytes
) -> None:
    url = "/webhooks/payments"
    client.post(url, content=valid_body, headers={SIGNATURE_HEADER: "sha256=00"})
    client.post(
        url, content=valid_body, headers={SIGNATURE_HEADER: compute_signature(secret, valid_body)}
    )

    resp = client.get("/metrics")

    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/plain")
    text = resp.text
    assert 'events_received_total{result="accepted"} 1.0' in text
    assert 'events_received_total{result="invalid_signature"} 1.0' in text
