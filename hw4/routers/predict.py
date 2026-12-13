from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, HTTPException, Query, Request
from pydantic import BeforeValidator

import item_repository
import services
from audit import log_prediction
from schemas import item_request, max_id, validate_decimal_id


router = APIRouter()


@router.post(
    "/predict",
    response_model=bool,
    responses={
        400: {"description": "invalid request"},
        500: {"description": "internal server error"},
    },
)
def predict(item: item_request, background_tasks: BackgroundTasks) -> bool:
    result = services.predict(item)
    background_tasks.add_task(log_prediction, item.item_id, result, "/predict")
    return result


@router.get(
    "/simple_predict",
    response_model=bool,
    responses={
        400: {"description": "invalid item_id"},
        404: {"description": "item not found"},
        500: {"description": "internal server error"},
    },
)
async def simple_predict(
    item_id: Annotated[
        int, Query(gt=0, le=max_id), BeforeValidator(validate_decimal_id)
    ],
    request: Request,
    background_tasks: BackgroundTasks,
) -> bool:
    async with request.app.state.db_pool.acquire(timeout=5) as connection:
        item = await item_repository.get_item_for_prediction(connection, item_id)
    if item is None:
        raise HTTPException(status_code=404, detail="item not found")
    result = services.predict(item)
    background_tasks.add_task(log_prediction, item_id, result, "/simple_predict")
    return result
