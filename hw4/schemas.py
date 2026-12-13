from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


max_id = 2**63 - 1
positive_id = Annotated[int, Field(strict=True, gt=0, le=max_id)]
moderation_status = Literal["pending", "completed", "failed"]


def validate_decimal_id(value: str) -> str:
    if not value.isascii() or not value.isdecimal():
        raise ValueError("id must be a positive integer")
    return value


class item_request(BaseModel):
    model_config = ConfigDict(
        strict=True,
        str_strip_whitespace=True,
        extra="forbid",
    )

    seller_id: int = Field(gt=0)
    is_verified_seller: bool
    item_id: int = Field(gt=0)
    name: str = Field(min_length=1)
    description: str = Field(min_length=1)
    category: int = Field(gt=0)
    images_qty: int = Field(ge=0)


class moderation_request(BaseModel):
    model_config = ConfigDict(extra="forbid")

    item_id: positive_id


class moderation_accepted(BaseModel):
    task_id: int
    status: Literal["pending"] = "pending"


class moderation_result(BaseModel):
    task_id: int
    status: moderation_status
    is_violation: bool | None
    error_message: str | None


class moderation_event_ids(BaseModel):
    event_id: UUID
    task_id: positive_id
    item_id: positive_id


class moderation_event(moderation_event_ids):
    created_at: AwareDatetime
