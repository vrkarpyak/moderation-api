from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BeforeValidator

import item_repository
import services
from schemas import item_request


router = APIRouter()


@router.post(
    "/predict",
    response_model=bool,
    responses={
        400: {"description": "invalid request"},
        500: {"description": "internal server error"},
    },
)
def predict(item: item_request) -> bool:
    return services.predict(item)


def validate_item_id(value: str) -> str:
    if not value.isascii() or not value.isdecimal():
        raise ValueError("item_id must be a positive integer")
    return value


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
        int, Query(gt=0, le=2**63 - 1), BeforeValidator(validate_item_id)
    ],
    request: Request,
) -> bool:
    async with request.app.state.db_pool.acquire(timeout=5) as connection:
        item = await item_repository.get_item_for_prediction(connection, item_id)
    if item is None:
        raise HTTPException(status_code=404, detail="item not found")
    return services.predict(item)
