from typing import Annotated
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Path, Request
from pydantic import BeforeValidator

import item_repository
import moderation_repository
import outbox_repository
from schemas import (
    max_id,
    moderation_accepted,
    moderation_event,
    moderation_request,
    moderation_result,
    validate_decimal_id,
)


router = APIRouter()


@router.post(
    "/async_predict",
    status_code=202,
    responses={400: {"description": "invalid item_id"}, 404: {"description": "item not found"}},
)
async def async_predict(body: moderation_request, request: Request) -> moderation_accepted:
    async with request.app.state.db_pool.acquire(timeout=5) as connection:
        async with connection.transaction():
            task = await moderation_repository.create_task(connection, body.item_id)
            if task is None:
                raise HTTPException(status_code=404, detail="item not found")
            event = moderation_event(
                event_id=uuid4(),
                task_id=task["id"],
                item_id=body.item_id,
                created_at=task["created_at"],
            )
            await outbox_repository.enqueue(connection, event)
    return moderation_accepted(task_id=task["id"])


@router.get(
    "/moderation_result/{task_id}",
    responses={400: {"description": "invalid task_id"}, 404: {"description": "task not found"}},
)
async def get_moderation_result(
    task_id: Annotated[int, Path(gt=0, le=max_id), BeforeValidator(validate_decimal_id)],
    request: Request,
) -> moderation_result:
    result = await moderation_repository.get_result(
        request.app.state.db_pool, request.app.state.cache, task_id
    )
    if result is None:
        raise HTTPException(status_code=404, detail="task not found")
    return result


@router.post(
    "/close",
    status_code=204,
    responses={
        400: {"description": "invalid item_id"},
        404: {"description": "item not found"},
        503: {"description": "cache unavailable"},
    },
)
async def close(body: moderation_request, request: Request):
    async with request.app.state.db_pool.acquire(timeout=5) as connection:
        found = await item_repository.close_item(
            connection, request.app.state.cache, body.item_id
        )
    if not found:
        raise HTTPException(status_code=404, detail="item not found")
