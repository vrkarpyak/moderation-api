import asyncio
from hashlib import sha256

from asyncpg import Pool

import item_repository
import services
from prediction_cache import PredictionCache
from schemas import item_request


async def get_prediction(
    pool: Pool, cache: PredictionCache, item_id: int, item: item_request | None = None
) -> bool | None:
    if item is None:
        key = f"item:{item_id}"
        fingerprint = None
    else:
        key = f"input:{item_id}"
        fingerprint = sha256(item.model_dump_json().encode()).hexdigest()

    cached = await cache.get(key)
    if cached is not None and cached["fingerprint"] == fingerprint:
        return cached["is_violation"]

    async with pool.acquire(timeout=5) as connection:
        # Блокировка объявления до записи кэша исключает его заполнение после /close.
        async with connection.transaction():
            if item is None:
                item = await item_repository.get_item_for_prediction(connection, item_id)
                if item is None:
                    return None
            elif await item_repository.is_closed(connection, item_id):
                return None
            result = await asyncio.to_thread(services.predict, item)
            await cache.set(key, {"is_violation": result, "fingerprint": fingerprint})
            return result
