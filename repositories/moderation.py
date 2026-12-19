from db.pool import acquire_api
from asyncpg import Pool

from db.prediction_cache import PredictionCache
from models.moderation import ModerationResult


class PredictionResultsRepository:
    def __init__(self, pool: Pool, cache: PredictionCache) -> None:
        self.pool = pool
        self.cache = cache

    async def get_simple(self, item_id: int) -> bool | None:
        cached = await self.cache.get_simple(item_id)
        if cached is not None:
            return cached

        async with acquire_api(self.pool) as conn, conn.transaction():
            result = await conn.fetchval(
                """
                SELECT p.is_approved
                FROM prediction_results AS p JOIN advertisements AS a ON a.id = p.item_id
                WHERE a.id = $1 AND NOT a.is_closed
                FOR SHARE OF a
                """,
                item_id,
            )
            if result is not None:
                await self.cache.set_simple(item_id, result)
            return result

    async def save_simple(self, item_id: int, result: bool) -> bool:
        async with acquire_api(self.pool) as conn, conn.transaction():
            active = await conn.fetchval(
                "SELECT id FROM advertisements WHERE id = $1 AND NOT is_closed FOR NO KEY UPDATE",
                item_id,
            )
            if active is None:
                return False
            await conn.execute(
                """
                INSERT INTO prediction_results (item_id, is_approved) VALUES ($1, $2)
                ON CONFLICT (item_id) DO NOTHING
                """,
                item_id, result,
            )
        return True

    async def get_task(self, task_id: int) -> ModerationResult | None:
        cached = await self.cache.get_task(task_id)
        if cached is not None:
            return cached

        async with acquire_api(self.pool) as conn, conn.transaction():
            row = await conn.fetchrow(
                """
                SELECT id AS task_id, status, is_violation, error_message
                FROM moderation_results WHERE id = $1 FOR SHARE
                """,
                task_id,
            )
            if row is None:
                return None
            result = ModerationResult.model_validate(dict(row))
            await self.cache.set_task(result)
            return result

    async def close_advertisement(self, item_id: int) -> bool:
        async with acquire_api(self.pool) as conn, conn.transaction():
            existing = await conn.fetchval(
                "UPDATE advertisements SET is_closed = true WHERE id = $1 RETURNING id",
                item_id,
            )
            if existing is None:
                return False
            await conn.execute("DELETE FROM prediction_results WHERE item_id = $1", item_id)
            tasks = await conn.fetch(
                "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id
            )
            await self.cache.delete_advertisement(item_id, [task["id"] for task in tasks])
            return True
