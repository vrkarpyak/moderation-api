from uuid import UUID

from asyncpg import Connection, Pool, Record

from prediction_cache import PredictionCache, pending_ttl, result_ttl
from schemas import moderation_event_ids, moderation_result


async def create_task(connection: Connection, item_id: int) -> Record | None:
    return await connection.fetchrow(
        """
        insert into moderation_results (item_id)
        select id
        from items
        where 1=1
            and id = $1
            and not is_closed
        for share
        returning id, created_at
        ;
        """,
        item_id,
    )


async def get_result(
    pool: Pool, cache: PredictionCache, task_id: int
) -> moderation_result | None:
    key = f"task:{task_id}"
    cached = await cache.get(key)
    if cached is not None:
        return moderation_result.model_validate(cached)

    query = """
        select
            id as task_id
            , status
            , is_violation
            , error_message
        from moderation_results
        where 1=1
            and id = $1
    """
    async with pool.acquire(timeout=5) as connection:
        async with connection.transaction():
            row = await connection.fetchrow(query + " for share skip locked", task_id)
            if row is None:
                # Воркер мог заблокировать строку на время предсказания.
                # Читаем последний зафиксированный статус без ожидания и кэширования.
                row = await connection.fetchrow(query, task_id)
                return moderation_result(**dict(row)) if row else None
            result = moderation_result(**dict(row))
            ttl = pending_ttl if result.status == "pending" else result_ttl
            await cache.set(key, result.model_dump(), ttl)
            return result


async def lock_task(connection: Connection, task_id: int) -> Record | None:
    return await connection.fetchrow(
        """
        select
            item_id
            , status
        from moderation_results
        where 1=1
            and id = $1
        for update
        ;
        """,
        task_id,
    )


async def claim_event(connection: Connection, event_id: UUID) -> bool:
    inserted = await connection.fetchval(
        """
        insert into processed_events (event_id)
        values ($1)
        on conflict (event_id) do nothing
        returning event_id
        ;
        """,
        event_id,
    )
    return inserted is not None


async def complete_task(
    connection: Connection, cache: PredictionCache, task_id: int, result: bool
) -> None:
    await connection.execute(
        """
        update moderation_results
        set status = 'completed'
            , is_violation = $2
            , processed_at = now()
        where 1=1
            and id = $1
        ;
        """,
        task_id,
        result,
    )
    await cache.delete(f"task:{task_id}")


async def fail_task(
    connection: Connection, cache: PredictionCache, event: moderation_event_ids, error_message: str
) -> None:
    await connection.execute(
        """
        update moderation_results
        set status = 'failed'
            , error_message = $3
            , processed_at = now()
        where 1=1
            and id = $1
            and item_id = $2
            and status = 'pending'
        ;
        """,
        event.task_id,
        event.item_id,
        error_message,
    )
    await cache.delete(f"task:{event.task_id}")
