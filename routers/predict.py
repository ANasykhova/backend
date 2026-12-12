import logging
from typing import Annotated

from asyncpg import Pool
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, status

from db.pool import get_database_pool
from models.advertisement import AdvertisementRequest
from models.moderation import UrlId
from repositories.advertisements import AdvertisementsRepository
from repositories.moderation import moderation_repository
from services.audit import write_prediction
from services.moderation import ModerationService

logger = logging.getLogger(__name__)

router = APIRouter()


def get_moderation_service() -> ModerationService:
    return ModerationService(moderation_repository)


def run_prediction(ad: AdvertisementRequest, service: ModerationService) -> bool:
    try:
        return service.predict(ad)
    except Exception as exc:
        logger.exception("Prediction failed for item_id=%s", ad.item_id)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Prediction failed",
        ) from exc


@router.post(
    "/predict",
    response_model=bool,
    responses={
        400: {"description": "Невалидные входные данные"},
        500: {"description": "Ошибка при выполнении предсказания"},
    },
)
async def predict(
    ad: AdvertisementRequest,
    background_tasks: BackgroundTasks,
    service: ModerationService = Depends(get_moderation_service),
) -> bool:
    result = run_prediction(ad, service)
    background_tasks.add_task(write_prediction, ad.item_id, result, "/predict")
    return result


@router.post(
    "/simple_predict",
    response_model=bool,
    responses={
        400: {"description": "Невалидный идентификатор объявления"},
        404: {"description": "Объявление не найдено"},
        500: {"description": "Ошибка при выполнении предсказания"},
    },
)
async def simple_predict(
    item_id: Annotated[UrlId, Query()],
    background_tasks: BackgroundTasks,
    pool: Annotated[Pool, Depends(get_database_pool)],
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    try:
        async with pool.acquire(timeout=5) as connection:
            ad = await AdvertisementsRepository(connection).get_for_prediction(item_id)
    except Exception as exc:
        logger.exception("Could not load advertisement for item_id=%s", item_id)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Prediction failed",
        ) from exc

    if ad is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Advertisement not found",
        )

    result = run_prediction(ad, service)
    background_tasks.add_task(write_prediction, item_id, result, "/simple_predict")
    return result
