from asyncpg import Connection

from prediction_cache import PredictionCache
from schemas import item_request


async def create_item(
    connection: Connection,
    *,
    seller_id: int,
    name: str,
    description: str,
    category: int,
    images_qty: int,
) -> int:
    return await connection.fetchval(
        """
        insert into items (seller_id, name, description, category, images_qty)
        values ($1, $2, $3, $4, $5)
        returning id
        ;
        """,
        seller_id,
        name,
        description,
        category,
        images_qty,
    )


async def get_item_for_prediction(
    connection: Connection, item_id: int
) -> item_request | None:
    row = await connection.fetchrow(
        """
        select
            i.id as item_id
            , i.seller_id
            , u.is_verified as is_verified_seller
            , i.name
            , i.description
            , i.category
            , i.images_qty
        from items     i
            join users u on u.id = i.seller_id
        where 1=1
            and i.id = $1
            and not i.is_closed
        for share of i
        ;
        """,
        item_id,
    )
    if row is None:
        return None
    return item_request.model_validate(dict(row))


async def is_closed(connection: Connection, item_id: int) -> bool | None:
    return await connection.fetchval(
        "select is_closed from items where id = $1 for share", item_id
    )


async def close_item(connection: Connection, cache: PredictionCache, item_id: int) -> bool:
    async with connection.transaction():
        found = await connection.fetchval(
            "update items set is_closed = true where id = $1 returning id", item_id
        )
        if found is None:
            return False

        tasks = await connection.fetch(
            "delete from moderation_results where item_id = $1 returning id", item_id
        )
        await connection.execute(
            """
            delete from outbox
            where 1=1
                and topic = 'moderation.requests'
                and key = $1
                and published_at is null
            ;
            """,
            str(item_id),
        )
        task_keys = [f"task:{task['id']}" for task in tasks]
        await cache.delete(f"item:{item_id}", f"input:{item_id}", *task_keys)
    return True
