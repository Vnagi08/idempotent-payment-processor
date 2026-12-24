"""RedisDeliveryCounter: the DeliveryCounter port backed by Redis.

Key:  deliveries:{event_id}  integer, TTL = delivery_count_ttl_seconds (default 1 day)

The TTL is a safety net, not the mechanism: final outcomes DEL the key. Without it, an
event whose worker died between INCR and DEL would carry a stale count forever.
"""

from __future__ import annotations

from redis.asyncio import Redis
from redis.exceptions import RedisError

from application.ports import IdempotencyStoreError

KEY_PREFIX = "deliveries:"

# DECR, but never below zero and never creating a key that's already gone.
_DECR_IF_POSITIVE = """
local n = tonumber(redis.call('GET', KEYS[1]) or '0')
if n > 0 then
    return redis.call('DECR', KEYS[1])
end
return 0
"""


class RedisDeliveryCounter:
    def __init__(self, client: Redis, ttl_seconds: int) -> None:
        self._redis = client
        self._ttl = ttl_seconds
        self._decr_if_positive = client.register_script(_DECR_IF_POSITIVE)

    @staticmethod
    def _key(event_id: str) -> str:
        return f"{KEY_PREFIX}{event_id}"

    async def increment(self, event_id: str) -> int:
        try:
            # MULTI/EXEC: INCR and EXPIRE run together, so the key always has a TTL.
            async with self._redis.pipeline(transaction=True) as pipe:
                pipe.incr(self._key(event_id))
                pipe.expire(self._key(event_id), self._ttl)
                count, _ = await pipe.execute()
        except RedisError as exc:
            raise IdempotencyStoreError(f"count delivery ({event_id}) failed: {exc!r}") from exc
        return int(count)

    async def forgive(self, event_id: str) -> None:
        try:
            await self._decr_if_positive(keys=[self._key(event_id)])
        except RedisError as exc:
            raise IdempotencyStoreError(f"forgive delivery ({event_id}) failed: {exc!r}") from exc

    async def reset(self, event_id: str) -> None:
        try:
            await self._redis.delete(self._key(event_id))
        except RedisError as exc:
            raise IdempotencyStoreError(f"reset deliveries ({event_id}) failed: {exc!r}") from exc
