"""RedisIdempotencyStore lease tokens and compare-and-delete, against real Redis."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator

import pytest
from redis.asyncio import Redis

from infrastructure.idempotency.redis_store import RedisIdempotencyStore
from waiting import wait_until

pytestmark = pytest.mark.integration


@pytest.fixture
async def client(redis_url: str) -> AsyncIterator[Redis]:
    redis = Redis.from_url(redis_url, decode_responses=True)
    yield redis
    await redis.aclose()


def _store(client: Redis, lease_ttl: int = 30) -> RedisIdempotencyStore:
    return RedisIdempotencyStore(client, lease_ttl_seconds=lease_ttl, done_ttl_seconds=3600)


def _event_id() -> str:
    return f"evt_{uuid.uuid4().hex[:8]}"


async def test_release_deletes_our_own_lease(client: Redis) -> None:
    store, event_id = _store(client), _event_id()
    lease = await store.try_acquire(event_id)
    assert lease is not None
    assert (await client.get(f"idem:{event_id}")) == f"processing:{lease.token}"

    assert await store.release(lease) is True
    assert await client.exists(f"idem:{event_id}") == 0
    assert await store.try_acquire(event_id) is not None  # immediately acquirable again


async def test_release_after_expiry_does_not_delete_the_new_owners_lease(client: Redis) -> None:
    worker_a, worker_b, event_id = _store(client, lease_ttl=1), _store(client), _event_id()
    lease_a = await worker_a.try_acquire(event_id)
    assert lease_a is not None

    async def lease_a_expired() -> bool:
        return await client.exists(f"idem:{event_id}") == 0

    # A's lease expires (A is slow, not dead). Poll Redis instead of sleeping a guess.
    await wait_until(lease_a_expired, timeout=10, what="the 1 s lease to expire")
    lease_b = await worker_b.try_acquire(event_id)
    assert lease_b is not None

    assert await worker_a.release(lease_a) is False  # token mismatch: refused
    assert (await client.get(f"idem:{event_id}")) == f"processing:{lease_b.token}"
    assert await worker_b.get_status(event_id) == "processing"


async def test_tokens_differ_per_acquisition(client: Redis) -> None:
    store, event_id = _store(client), _event_id()
    first = await store.try_acquire(event_id)
    assert first is not None
    await store.release(first)
    second = await store.try_acquire(event_id)

    assert second is not None
    assert second.token != first.token


async def test_dead_marker_blocks_acquisition_and_reports_dead(client: Redis) -> None:
    store, event_id = _store(client), _event_id()
    lease = await store.try_acquire(event_id)
    assert lease is not None

    await store.mark_dead(event_id)

    assert await store.get_status(event_id) == "dead"
    assert await store.try_acquire(event_id) is None
    assert await store.release(lease) is False  # the lease is gone; "dead" stays
    assert 3500 < await client.ttl(f"idem:{event_id}") <= 3600  # kept for the done TTL
