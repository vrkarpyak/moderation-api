import json
import logging
import os
from contextlib import asynccontextmanager

from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError


logger = logging.getLogger(__name__)

# За 5 минут повторные запросы обычно успевают использовать одно предсказание.
# Короткий TTL для pending ограничивает время жизни промежуточного статуса.
result_ttl = 300
pending_ttl = 5


class PredictionCache:
    def __init__(self, client: Redis, prefix: str):
        self.client = client
        self.prefix = prefix

    def key(self, name: str) -> str:
        return f"{self.prefix}:{name}"

    async def get(self, name: str) -> dict | None:
        try:
            data = await self.client.get(self.key(name))
            if data is not None:
                return json.loads(data)
        except (RedisError, ValueError):
            logger.warning("cache read failed for %s", name, exc_info=True)
        return None

    async def set(self, name: str, data: dict, ttl: int = result_ttl) -> None:
        try:
            await self.client.set(self.key(name), json.dumps(data), ex=ttl)
        except RedisError:
            logger.warning("cache write failed for %s", name, exc_info=True)

    async def delete(self, *names: str) -> None:
        # Ошибка инвалидации должна откатить изменение в PostgreSQL.
        await self.client.delete(*(self.key(name) for name in names))


@asynccontextmanager
async def open_cache():
    url = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    async with Redis.from_url(
        url,
        socket_connect_timeout=1,
        socket_timeout=1,
        retry=Retry(NoBackoff(), 0),
    ) as client:
        yield PredictionCache(client, os.getenv("REDIS_PREFIX", "moderation:hw5"))
