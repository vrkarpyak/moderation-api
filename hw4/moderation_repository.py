from uuid import UUID

from asyncpg import Connection, Record

from schemas import moderation_event_ids


async def create_task(connection: Connection, item_id: int) -> Record | None:
    return await connection.fetchrow(
        """
        insert into moderation_results (item_id)
        select id
        from items
        where 1=1
            and id = $1
        returning id, created_at
        ;
        """,
        item_id,
    )


async def get_result(connection: Connection, task_id: int) -> Record | None:
    return await connection.fetchrow(
        """
        select
            id as task_id
            , status
            , is_violation
            , error_message
        from moderation_results
        where 1=1
            and id = $1
        ;
        """,
        task_id,
    )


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


async def complete_task(connection: Connection, task_id: int, result: bool) -> None:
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


async def fail_task(
    connection: Connection, event: moderation_event_ids, error_message: str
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
