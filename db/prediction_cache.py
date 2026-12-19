import logging
import os

from pydantic import ValidationError
from redis.asyncio import Redis
from redis.exceptions import RedisError
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from observability.metrics import cache_requests

from models.moderation import ModerationResult

logger = logging.getLogger(__name__)
# Пять минут хватает для повторных запросов; TTL освобождает память от невостребованных результатов.
RESULT_TTL_SECONDS = 300


class PredictionCache:
    def __init__(self, client: Redis, prefix: str = "moderation:v1") -> None:
        self.client = client
        self.prefix = prefix

    @classmethod
    def from_env(cls) -> "PredictionCache":
        client = Redis.from_url(
            os.getenv("REDIS_URL", "redis://localhost:6379/0"),
            decode_responses=True,
            retry=Retry(NoBackoff(), 0),
            socket_connect_timeout=.15,
            socket_timeout=.15,
        )
        return cls(client, os.getenv("REDIS_CACHE_PREFIX", "moderation:v1"))

    def key(self, kind: str, identifier: int) -> str:
        return f"{self.prefix}:{kind}:{identifier}"

    async def get(self, kind: str, identifier: int) -> str | None:
        try:
            value = await self.client.get(self.key(kind, identifier))
            cache_requests.labels("miss" if value is None else "hit").inc()
            return value
        except RedisError:
            cache_requests.labels("error").inc()
            logger.warning("Could not read prediction cache", exc_info=True)
            return None

    async def set(self, kind: str, identifier: int, value: str) -> None:
        try:
            await self.client.set(self.key(kind, identifier), value, ex=RESULT_TTL_SECONDS)
        except RedisError:
            cache_requests.labels("error").inc()
            logger.warning("Could not write prediction cache", exc_info=True)

    async def get_simple(self, item_id: int) -> bool | None:
        value = await self.get("item", item_id)
        if value in ("true", "false"):
            return value == "true"
        return None

    async def set_simple(self, item_id: int, result: bool) -> None:
        await self.set("item", item_id, "true" if result else "false")

    async def get_task(self, task_id: int) -> ModerationResult | None:
        value = await self.get("task", task_id)
        if value is not None:
            try:
                result = ModerationResult.model_validate_json(value)
                if result.task_id == task_id:
                    return result
            except ValidationError:
                logger.warning("Invalid cached moderation result for task %s", task_id)
        return None

    async def set_task(self, result: ModerationResult) -> None:
        await self.set("task", result.task_id, result.model_dump_json())

    async def delete_task(self, task_id: int) -> None:
        await self.client.delete(self.key("task", task_id))

    async def delete_advertisement(self, item_id: int, task_ids: list[int]) -> None:
        await self.client.delete(
            self.key("item", item_id), *(self.key("task", task_id) for task_id in task_ids)
        )

    async def close(self) -> None:
        await self.client.aclose()
