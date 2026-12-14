from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, HTTPException, Query, Request
from pydantic import BeforeValidator

import repository
from audit import log_prediction
from schemas import item_request, max_id, validate_decimal_id


router = APIRouter()


@router.post(
    "/predict",
    response_model=bool,
    responses={
        400: {"description": "invalid request"},
        404: {"description": "item closed"},
        500: {"description": "internal server error"},
    },
)
async def predict(item: item_request, request: Request, background_tasks: BackgroundTasks) -> bool:
    result = await repository.get_prediction(
        request.app.state.db_pool, request.app.state.cache, item.item_id, item
    )
    if result is None:
        raise HTTPException(status_code=404, detail="item closed")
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
    result = await repository.get_prediction(
        request.app.state.db_pool, request.app.state.cache, item_id
    )
    if result is None:
        raise HTTPException(status_code=404, detail="item not found")
    background_tasks.add_task(log_prediction, item_id, result, "/simple_predict")
    return result
