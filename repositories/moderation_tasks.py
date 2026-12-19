from uuid import UUID, uuid4

from asyncpg import Connection, Record

from db.prediction_cache import PredictionCache
from observability.tracing import trace_id
from messaging import REQUESTS_TOPIC
from models.moderation import ModerationEvent


class ModerationTasksRepository:
    def __init__(self, connection: Connection) -> None:
        self.connection = connection

    async def enqueue(self, item_id: int) -> int | None:
        async with self.connection.transaction():
            advertisement = await self.connection.fetchval(
                "SELECT id FROM advertisements WHERE id = $1 AND NOT is_closed FOR NO KEY UPDATE",
                item_id,
            )
            if advertisement is None:
                return None

            task = await self.connection.fetchrow(
                "INSERT INTO moderation_results (item_id) VALUES ($1) RETURNING id, created_at",
                item_id,
            )
            event = ModerationEvent(
                task_id=task["id"], item_id=item_id, created_at=task["created_at"],
                event_id=uuid4(),
            )
            await self.insert_event(event)
            return event.task_id

    async def insert_event(self, event: ModerationEvent) -> None:
        await self.connection.execute(
            """
            INSERT INTO outbox (event_id, topic, key, payload, created_at, trace_id)
            VALUES ($1, $2, $3, $4, $5, $6)
            """,
            event.event_id, REQUESTS_TOPIC, str(event.item_id),
            event.model_dump_json(), event.created_at, trace_id.get() or str(event.event_id),
        )

    async def claim_event(self, event_id: UUID) -> bool:
        claimed = await self.connection.fetchval(
            """
            INSERT INTO processed_events (event_id) VALUES ($1)
            ON CONFLICT DO NOTHING RETURNING event_id
            """,
            event_id,
        )
        return claimed is not None

    async def lock_task(self, task_id: int) -> Record | None:
        return await self.connection.fetchrow(
            "SELECT item_id, status FROM moderation_results WHERE id = $1 FOR UPDATE",
            task_id,
        )

    async def complete(self, task_id: int, is_violation: bool, cache: PredictionCache) -> None:
        async with self.connection.transaction():
            updated = await self.connection.fetchval(
                """
                UPDATE moderation_results
                SET status = 'completed', is_violation = $2, processed_at = now()
                WHERE id = $1 AND status = 'pending'
                RETURNING id
                """,
                task_id, is_violation,
            )
            if updated is not None:
                await cache.delete_task(task_id)

    async def fail(
        self, task_id: int, error_message: str, *, item_id: int | None, cache: PredictionCache
    ) -> None:
        async with self.connection.transaction():
            updated = await self.connection.fetchval(
                """
                UPDATE moderation_results
                SET status = 'failed', error_message = $2, processed_at = now()
                WHERE id = $1 AND status = 'pending'
                  AND ($3::integer IS NULL OR item_id IS NULL OR item_id = $3)
                RETURNING id
                """,
                task_id, error_message, item_id,
            )
            if updated is not None:
                await cache.delete_task(task_id)
