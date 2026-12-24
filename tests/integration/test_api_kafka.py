"""The REAL API (create_app with its own KafkaQueue and /stats adapters) on Redpanda + Postgres.

unsigned / wrongly signed            -> 401, nothing published
signed but malformed or invalid JSON -> 422, nothing published
signed and valid                     -> 202, exactly this one event on the topic
GET /stats                           -> counts from Postgres, DLQ total from offsets;
                                        a missing DLQ topic counts 0 and is NOT created
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest
from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncEngine

from infrastructure.config import ApiSettings, DatabaseSettings, KafkaSettings
from interfaces.api.app import create_app
from interfaces.api.signature import SIGNATURE_HEADER, compute_signature

pytestmark = pytest.mark.integration

SECRET = "integration-secret-0123456789"
URL = "/webhooks/payments"


@pytest.fixture
async def topics(kafka_bootstrap: str) -> AsyncIterator[tuple[str, str]]:
    suffix = uuid.uuid4().hex[:8]
    main, dlq = f"api-{suffix}", f"api-{suffix}-dlq"  # the DLQ is deliberately NOT created
    admin = AIOKafkaAdminClient(bootstrap_servers=kafka_bootstrap)
    await admin.start()
    try:
        await admin.create_topics([NewTopic(main, 1, 1)], timeout_ms=10_000)
        yield main, dlq
    finally:
        await admin.close()


@pytest.fixture
def api(
    kafka_bootstrap: str, topics: tuple[str, str], postgres_url: str, engine: AsyncEngine
) -> Iterator[TestClient]:
    # `engine` (unused here) truncates the tables, so /stats starts from zero.
    main, dlq = topics
    settings = ApiSettings(
        _env_file=None,
        webhook_secret=SecretStr(SECRET),
        kafka=KafkaSettings(
            _env_file=None, bootstrap_servers=kafka_bootstrap, topic=main, dlq_topic=dlq
        ),
        database=DatabaseSettings(_env_file=None, url=postgres_url),
    )
    # `with`: runs the lifespan, i.e. starts the real Kafka producer and stats clients.
    with TestClient(create_app(settings, registry=CollectorRegistry())) as client:
        yield client


async def _topic_values(bootstrap: str, topic: str) -> list[dict[str, Any]]:
    consumer = AIOKafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False)
    await consumer.start()
    try:
        tp = TopicPartition(topic, 0)
        consumer.assign([tp])
        await consumer.seek_to_beginning(tp)
        end = (await consumer.end_offsets([tp]))[tp]
        values: list[dict[str, Any]] = []
        while await consumer.position(tp) < end:
            for records in (await consumer.getmany(tp, timeout_ms=1000)).values():
                values.extend(json.loads(r.value) for r in records if r.value is not None)
        return values
    finally:
        await consumer.stop()


async def _topic_names(bootstrap: str) -> set[str]:
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    await admin.start()
    try:
        return set(await admin.list_topics())
    finally:
        await admin.close()


def _post(client: TestClient, body: bytes, signature: str | None) -> int:
    headers = {SIGNATURE_HEADER: signature} if signature is not None else {}
    return client.post(URL, content=body, headers=headers).status_code


def _sign(body: bytes) -> str:
    return compute_signature(SECRET.encode(), body)


def test_rejected_webhooks_never_reach_kafka_and_stats_reads_real_sources(
    api: TestClient, kafka_bootstrap: str, topics: tuple[str, str], valid_body: bytes
) -> None:
    main, dlq = topics
    malformed = b'{"event_id": "evt_half", '
    invalid = json.dumps({"event_id": "evt_bad", "type": "payment.succeeded"}).encode()

    statuses = [
        _post(api, valid_body, None),  # unsigned
        _post(api, valid_body, compute_signature(b"wrong-secret-0123456789", valid_body)),
        _post(api, malformed, _sign(malformed)),  # signed, not JSON
        _post(api, invalid, _sign(invalid)),  # signed JSON, fields missing
        _post(api, valid_body, _sign(valid_body)),
    ]

    assert statuses == [401, 401, 422, 422, 202]
    published = asyncio.run(_topic_values(kafka_bootstrap, main))
    assert [v["event_id"] for v in published] == ["evt_123"]  # only the valid one

    stats = api.get("/stats")
    assert stats.status_code == 200
    assert stats.json() == {"orders": 0, "refunds": 0, "processed_events": 0, "dead_letters": 0}
    # Counting a DLQ that doesn't exist must not create it.
    assert dlq not in asyncio.run(_topic_names(kafka_bootstrap))
