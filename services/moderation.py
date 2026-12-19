import os
from asyncio import sleep
from random import random, uniform

from models.advertisement import AdvertisementRequest


class ModelError(Exception):
    pass


def model_timeout() -> float:
    return float(os.getenv("MODEL_TIMEOUT_S", "3"))


async def prediction_delay() -> None:
    low = float(os.getenv("MODEL_DELAY_MIN_S", "0.1"))
    high = float(os.getenv("MODEL_DELAY_MAX_S", "6"))
    await sleep(uniform(low, high))
    if random() < float(os.getenv("MODEL_FAILURE_RATE", "0")):
        raise ModelError("Injected model failure")


class ModerationService:
    def predict(self, ad: AdvertisementRequest) -> bool:
        return self.evaluate(ad)

    @staticmethod
    def evaluate(ad: AdvertisementRequest) -> bool:
        return ad.is_verified_seller or ad.images_qty > 0
