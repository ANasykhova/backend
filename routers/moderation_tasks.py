import logging
from typing import Annotated

from asyncpg import Pool
from fastapi import APIRouter, Depends, HTTPException, Path, Query, status
from redis.exceptions import RedisError

from db.pool import acquire_api, get_database_pool, get_prediction_cache
from db.prediction_cache import PredictionCache
from models.moderation import AsyncPredictionRequest, ModerationResult, TaskCreated, UrlId
from repositories.moderation import PredictionResultsRepository
from repositories.moderation_tasks import ModerationTasksRepository

router = APIRouter()
DatabasePool = Annotated[Pool, Depends(get_database_pool)]
Cache = Annotated[PredictionCache, Depends(get_prediction_cache)]


@router.post(
    "/async_predict",
    status_code=status.HTTP_202_ACCEPTED,
    responses={404: {"description": "Объявление не найдено"}},
)
async def async_predict(data: AsyncPredictionRequest, pool: DatabasePool) -> TaskCreated:
    async with acquire_api(pool) as connection:
        task_id = await ModerationTasksRepository(connection).enqueue(data.item_id)

    if task_id is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Advertisement not found")
    logging.getLogger(__name__).info("Queued task %s", task_id)
    return TaskCreated(task_id=task_id)


@router.get(
    "/moderation_result/{task_id}",
    responses={404: {"description": "Задача не найдена"}},
)
async def moderation_result(
    task_id: Annotated[UrlId, Path()], pool: DatabasePool, cache: Cache
) -> ModerationResult:
    result = await PredictionResultsRepository(pool, cache).get_task(task_id)

    if result is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Moderation task not found")
    return result


@router.post(
    "/close",
    status_code=status.HTTP_204_NO_CONTENT,
    responses={
        404: {"description": "Объявление не найдено"},
        503: {"description": "Кэш недоступен"},
    },
)
async def close_advertisement(
    item_id: Annotated[UrlId, Query()], pool: DatabasePool, cache: Cache
) -> None:
    try:
        closed = await PredictionResultsRepository(pool, cache).close_advertisement(item_id)
    except RedisError as exc:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "Prediction cache unavailable") from exc
    if not closed:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Advertisement not found")
