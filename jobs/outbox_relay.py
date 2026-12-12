import asyncio
import logging

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from asyncpg import InterfaceError, Pool, PostgresError

from db.pool import create_database_pool
from jobs.runtime import shutdown_event, wait_or_stop
from messaging import create_producer

logger = logging.getLogger(__name__)


async def publish_batch(pool: Pool, producer: AIOKafkaProducer, limit: int = 30) -> int:
    async with pool.acquire(timeout=5) as connection, connection.transaction():
        events = await connection.fetch(
            """
            SELECT event.id, event.topic, event.key, event.payload
            FROM outbox AS event
            WHERE event.published_at IS NULL
              AND NOT EXISTS (
                  SELECT 1 FROM outbox AS earlier
                  WHERE earlier.topic = event.topic AND earlier.key = event.key
                    AND earlier.published_at IS NULL AND earlier.id < event.id
              )
            ORDER BY event.id
            LIMIT $1
            FOR UPDATE OF event SKIP LOCKED
            """,
            limit,
        )
        for event in events:
            await producer.send_and_wait(
                event["topic"], key=event["key"].encode(), value=event["payload"].encode()
            )
            await connection.execute(
                "UPDATE outbox SET published_at = now() WHERE id = $1", event["id"]
            )
    return len(events)


async def run_relay(pool: Pool, stop: asyncio.Event) -> None:
    while not stop.is_set():
        producer = create_producer()
        try:
            await producer.start()
            while not stop.is_set():
                if await publish_batch(pool, producer) == 0:
                    await wait_or_stop(stop, 0.5)
        except (KafkaError, PostgresError, InterfaceError, OSError, TimeoutError) as exc:
            logger.warning("Outbox publication will be retried: %s", exc)
        finally:
            await producer.stop()
        await wait_or_stop(stop, 1)


async def main() -> None:
    stop = shutdown_event()
    async with create_database_pool() as pool:
        await run_relay(pool, stop)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
