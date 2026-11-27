import json
from typing import Any

from redis.asyncio import Redis


class SessionRepository:
    KEY_PREFIX = "session:"

    def __init__(self, redis_client: Redis) -> None:
        self._redis = redis_client

    def _key(self, token: str) -> str:
        return f"{self.KEY_PREFIX}{token}"

    async def save_session(self, token: str, payload: dict[str, Any], ttl_seconds: int) -> None:
        await self._redis.set(self._key(token), json.dumps(payload), ex=ttl_seconds)

    async def get_session(self, token: str) -> dict[str, Any] | None:
        raw = await self._redis.get(self._key(token))
        if raw is None:
            return None
        return json.loads(raw)

    async def delete_session(self, token: str) -> bool:
        deleted = await self._redis.delete(self._key(token))
        return bool(deleted)
