from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, BeforeValidator, ConfigDict, Field

PositiveId = Annotated[int, Field(strict=True, gt=0, le=2_147_483_647)]


def parse_url_id(value: object) -> int:
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        return int(value)
    raise ValueError("ID must be a positive integer")


UrlId = Annotated[PositiveId, BeforeValidator(parse_url_id)]


class AsyncPredictionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    item_id: PositiveId


class TaskCreated(BaseModel):
    task_id: PositiveId
    status: Literal["pending"] = "pending"


class ModerationResult(BaseModel):
    task_id: PositiveId
    status: Literal["pending", "completed", "failed"]
    is_violation: bool | None
    error_message: str | None


class ModerationEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID
    task_id: PositiveId
    item_id: PositiveId
    created_at: AwareDatetime
