from uuid import UUID

from asyncpg import Connection, Record

from schemas import moderation_event
from settings import moderation_topic


async def enqueue(connection: Connection, event: moderation_event) -> None:
    await connection.execute(
        """
        insert into outbox (event_id, topic, key, payload, created_at)
        values ($1, $2, $3, $4, $5)
        ;
        """,
        event.event_id,
        moderation_topic,
        str(event.item_id),
        event.model_dump_json(),
        event.created_at,
    )


async def lock_unpublished(connection: Connection, limit: int) -> list[Record]:
    return await connection.fetch(
        """
        select
            event_id
            , topic
            , key
            , payload
        from outbox
        where 1=1
            and published_at is null
        order by created_at, event_id
        limit $1
        for update skip locked
        ;
        """,
        limit,
    )


async def mark_published(connection: Connection, event_ids: list[UUID]) -> None:
    await connection.execute(
        """
        update outbox
        set published_at = now()
        where 1=1
            and event_id = any($1::uuid[])
        ;
        """,
        event_ids,
    )
