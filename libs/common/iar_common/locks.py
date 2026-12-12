"""Redis primitives: distributed locks (prevent conflicting actions on the same infra)."""

from __future__ import annotations

import uuid

from redis.asyncio import Redis

_RELEASE = """
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('del', KEYS[1])
end
return 0
"""


class DistributedLock:
    """SET NX PX lock with owner token; released only by its owner."""

    def __init__(self, redis: Redis, key: str, ttl_ms: int, owner: str | None = None):
        self.redis = redis
        self.key = key
        self.ttl_ms = ttl_ms
        self.owner = owner or uuid.uuid4().hex

    async def acquire(self) -> bool:
        return bool(await self.redis.set(self.key, self.owner, nx=True, px=self.ttl_ms))

    async def holder(self) -> str | None:
        v = await self.redis.get(self.key)
        return v.decode() if isinstance(v, bytes) else v

    async def release(self) -> None:
        await self.redis.eval(_RELEASE, 1, self.key, self.owner)


def target_lock_key(kind: str, namespace: str, name: str) -> str:
    return f"lock:target:{kind}:{namespace}:{name}"
