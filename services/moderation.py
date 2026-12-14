from asyncio import sleep
from random import uniform

from models.advertisement import AdvertisementRequest


async def prediction_delay() -> None:
    await sleep(uniform(0.1, 6))


class ModerationService:
    def predict(self, ad: AdvertisementRequest) -> bool:
        return self.evaluate(ad)

    @staticmethod
    def evaluate(ad: AdvertisementRequest) -> bool:
        return ad.is_verified_seller or ad.images_qty > 0
