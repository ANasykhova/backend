import asyncio
import logging
from observability import metrics
from typing import Annotated

from asyncpg import Pool
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, status

from db.pool import acquire_api, get_database_pool, get_prediction_cache
from db.prediction_cache import PredictionCache
from models.advertisement import AdvertisementRequest
from models.moderation import UrlId
from repositories.advertisements import AdvertisementsRepository
from repositories.moderation import PredictionResultsRepository
from services.model_gate import ModelGate, get_model_gate
from services.audit import write_prediction
from services.moderation import ModerationService, prediction_delay, model_timeout

logger = logging.getLogger(__name__)

router = APIRouter()


def get_moderation_service() -> ModerationService:
    return ModerationService()


async def run_prediction(ad: AdvertisementRequest, service: ModerationService) -> bool:
    try:
        with metrics.model_time.time():
            async with asyncio.timeout(model_timeout()):
                await prediction_delay()
                approved = service.predict(ad)
        metrics.predictions.labels("ok" if approved else "violation").inc()
        return approved
    except TimeoutError as exc:
        metrics.predictions.labels("timeout").inc()
        raise HTTPException(503, "Model timed out; use /async_predict") from exc
    except Exception as exc:
        metrics.predictions.labels("error").inc()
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
        503: {"description": "Ресурс временно недоступен"},
        500: {"description": "Ошибка при выполнении предсказания"},
    },
)
async def predict(
    ad: AdvertisementRequest,
    background_tasks: BackgroundTasks,
    gate: Annotated[ModelGate, Depends(get_model_gate)],
    service: ModerationService = Depends(get_moderation_service),
) -> bool:
    async with gate.slot():
        result = await run_prediction(ad, service)
    background_tasks.add_task(write_prediction, ad.item_id, result, "/predict")
    return result


@router.post(
    "/simple_predict",
    response_model=bool,
    responses={
        400: {"description": "Невалидный идентификатор объявления"},
        404: {"description": "Объявление не найдено"},
        503: {"description": "Ресурс временно недоступен"},
        500: {"description": "Ошибка при выполнении предсказания"},
    },
)
async def simple_predict(
    item_id: Annotated[UrlId, Query()],
    background_tasks: BackgroundTasks,
    pool: Annotated[Pool, Depends(get_database_pool)],
    cache: Annotated[PredictionCache, Depends(get_prediction_cache)],
    gate: Annotated[ModelGate, Depends(get_model_gate)],
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    results = PredictionResultsRepository(pool, cache)
    try:
        result = await results.get_simple(item_id)
        if result is None:
            async with acquire_api(pool) as connection:
                ad = await AdvertisementsRepository(connection).get_for_prediction(item_id)
            if ad is not None:
                async with gate.slot():
                    predicted = await run_prediction(ad, service)
                if await results.save_simple(item_id, predicted):
                    result = await results.get_simple(item_id)
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Could not load or save prediction for item_id=%s", item_id)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Prediction failed",
        ) from exc

    if result is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Advertisement not found",
        )

    background_tasks.add_task(write_prediction, item_id, result, "/simple_predict")
    return result
