"""RedisIdempotencyStore: IdempotencyStore adapter backed by Redis.

Keys:  idem:{event_id}
  "processing"  with TTL = lease   (a worker is applying the event right now)
  "done"        with TTL = done    (the event's effect has been applied)
"""

from __future__ import annotations

from redis.asyncio import Redis
from redis.exceptions import RedisError

from application.ports import IdempotencyStatus, IdempotencyStoreError
from infrastructure.config import IdempotencySettings, RedisSettings

KEY_PREFIX = "idem:"
PROCESSING = "processing"
DONE = "done"


class RedisIdempotencyStore:
    def __init__(self, client: Redis, lease_ttl_seconds: int, done_ttl_seconds: int) -> None:
        self._redis = client
        self._lease_ttl = lease_ttl_seconds
        self._done_ttl = done_ttl_seconds

    @classmethod
    def from_settings(
        cls, redis: RedisSettings, idempotency: IdempotencySettings
    ) -> RedisIdempotencyStore:
        client = Redis.from_url(
            redis.url,
            decode_responses=True,
            socket_timeout=redis.socket_timeout_seconds,
            socket_connect_timeout=redis.socket_timeout_seconds,
        )
        return cls(client, idempotency.lease_ttl_seconds, idempotency.done_ttl_seconds)

    async def close(self) -> None:
        await self._redis.aclose()

    @staticmethod
    def _key(event_id: str) -> str:
        return f"{KEY_PREFIX}{event_id}"

    async def try_acquire(self, event_id: str) -> bool:
        # ONE command: Redis checks "key absent" and writes it with no gap in between,
        # so among any number of concurrent callers exactly one gets True.
        try:
            acquired = await self._redis.set(
                self._key(event_id), PROCESSING, nx=True, ex=self._lease_ttl
            )
        except RedisError as exc:
            raise IdempotencyStoreError(f"try_acquire({event_id}) failed: {exc!r}") from exc
        return acquired is True

    async def mark_done(self, event_id: str) -> None:
        try:
            await self._redis.set(self._key(event_id), DONE, ex=self._done_ttl)
        except RedisError as exc:
            raise IdempotencyStoreError(f"mark_done({event_id}) failed: {exc!r}") from exc

    async def get_status(self, event_id: str) -> IdempotencyStatus | None:
        try:
            value = await self._redis.get(self._key(event_id))
        except RedisError as exc:
            raise IdempotencyStoreError(f"get_status({event_id}) failed: {exc!r}") from exc
        if value == PROCESSING:
            return "processing"
        if value == DONE:
            return "done"
        if value is None:
            return None
        raise IdempotencyStoreError(f"unexpected value for {self._key(event_id)}: {value!r}")
