from asyncpg import Connection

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
        ;
        """,
        item_id,
    )
    if row is None:
        return None
    return item_request.model_validate(dict(row))
