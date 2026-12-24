"""RedisIdempotencyStore: IdempotencyStore adapter backed by Redis.

Keys:  idem:{event_id}
  "processing:<token>"  TTL = lease  (a worker is applying the event right now;
                                      the random token identifies that acquisition)
  "done"                TTL = done   (the event's effect has been applied)
  "dead"                TTL = done   (the event was sent to the dead-letter queue)
"""

from __future__ import annotations

import secrets

from redis.asyncio import Redis
from redis.exceptions import RedisError

from application.ports import IdempotencyStatus, IdempotencyStoreError, Lease
from infrastructure.config import IdempotencySettings, RedisSettings

KEY_PREFIX = "idem:"
PROCESSING = "processing"
DONE = "done"
DEAD = "dead"

# Compare-and-delete in ONE atomic step (Redis runs a script without interleaving
# other commands). GET-then-DEL from Python would leave a gap in which our lease
# could expire and another worker acquire it — and we would delete *their* lease.
_RELEASE_IF_OWNER = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


def connect_redis(settings: RedisSettings) -> Redis:
    """A client with timeouts, so a dead Redis fails fast (-> degraded mode)."""
    return Redis.from_url(
        settings.url,
        decode_responses=True,
        socket_timeout=settings.socket_timeout_seconds,
        socket_connect_timeout=settings.socket_timeout_seconds,
    )


class RedisIdempotencyStore:
    def __init__(self, client: Redis, lease_ttl_seconds: int, done_ttl_seconds: int) -> None:
        self._redis = client
        self._lease_ttl = lease_ttl_seconds
        self._done_ttl = done_ttl_seconds
        self._release_if_owner = client.register_script(_RELEASE_IF_OWNER)

    @classmethod
    def from_settings(
        cls, redis: RedisSettings, idempotency: IdempotencySettings
    ) -> RedisIdempotencyStore:
        return cls(
            connect_redis(redis), idempotency.lease_ttl_seconds, idempotency.done_ttl_seconds
        )

    async def close(self) -> None:
        await self._redis.aclose()

    @staticmethod
    def _key(event_id: str) -> str:
        return f"{KEY_PREFIX}{event_id}"

    @staticmethod
    def _lease_value(token: str) -> str:
        return f"{PROCESSING}:{token}"

    async def try_acquire(self, event_id: str) -> Lease | None:
        token = secrets.token_hex(8)
        # ONE command: Redis checks "key absent" and writes it with no gap in between,
        # so among any number of concurrent callers exactly one gets a lease.
        try:
            acquired = await self._redis.set(
                self._key(event_id), self._lease_value(token), nx=True, ex=self._lease_ttl
            )
        except RedisError as exc:
            raise IdempotencyStoreError(f"try_acquire({event_id}) failed: {exc!r}") from exc
        return Lease(event_id, token) if acquired is True else None

    async def release(self, lease: Lease) -> bool:
        try:
            deleted = await self._release_if_owner(
                keys=[self._key(lease.event_id)], args=[self._lease_value(lease.token)]
            )
        except RedisError as exc:
            raise IdempotencyStoreError(f"release({lease.event_id}) failed: {exc!r}") from exc
        return bool(deleted == 1)

    async def mark_done(self, event_id: str) -> None:
        await self._set_marker(event_id, DONE)

    async def mark_dead(self, event_id: str) -> None:
        await self._set_marker(event_id, DEAD)

    async def _set_marker(self, event_id: str, value: str) -> None:
        try:
            await self._redis.set(self._key(event_id), value, ex=self._done_ttl)
        except RedisError as exc:
            raise IdempotencyStoreError(f"mark {value} ({event_id}) failed: {exc!r}") from exc

    async def get_status(self, event_id: str) -> IdempotencyStatus | None:
        try:
            value = await self._redis.get(self._key(event_id))
        except RedisError as exc:
            raise IdempotencyStoreError(f"get_status({event_id}) failed: {exc!r}") from exc
        if value is None:
            return None
        if isinstance(value, bytes):  # only without decode_responses=True
            value = value.decode()
        if value == DONE:
            return "done"
        if value == DEAD:
            return "dead"
        if value == PROCESSING or value.startswith(f"{PROCESSING}:"):
            return "processing"
        raise IdempotencyStoreError(f"unexpected value for {self._key(event_id)}: {value!r}")
