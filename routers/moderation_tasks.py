from typing import Annotated

from asyncpg import Pool
from fastapi import APIRouter, Depends, HTTPException, Path, status

from db.pool import get_database_pool
from models.moderation import AsyncPredictionRequest, ModerationResult, TaskCreated, UrlId
from repositories.moderation_tasks import ModerationTasksRepository

router = APIRouter()
DatabasePool = Annotated[Pool, Depends(get_database_pool)]


@router.post(
    "/async_predict",
    status_code=status.HTTP_202_ACCEPTED,
    responses={404: {"description": "Объявление не найдено"}},
)
async def async_predict(data: AsyncPredictionRequest, pool: DatabasePool) -> TaskCreated:
    async with pool.acquire(timeout=5) as connection:
        task_id = await ModerationTasksRepository(connection).enqueue(data.item_id)

    if task_id is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Advertisement not found")
    return TaskCreated(task_id=task_id)


@router.get(
    "/moderation_result/{task_id}",
    responses={404: {"description": "Задача не найдена"}},
)
async def moderation_result(
    task_id: Annotated[UrlId, Path()], pool: DatabasePool
) -> ModerationResult:
    async with pool.acquire(timeout=5) as connection:
        result = await ModerationTasksRepository(connection).get_result(task_id)

    if result is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Moderation task not found")
    return result
