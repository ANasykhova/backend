import asyncio
import logging

import asyncpg

from db.pool import database_url

logger = logging.getLogger(__name__)
CLEANUP_LOCK = 7_307_219_001


async def cleanup(connection: asyncpg.Connection) -> tuple[str, str] | None:
    if not await connection.fetchval("SELECT pg_try_advisory_lock($1)", CLEANUP_LOCK):
        return None
    try:
        async with connection.transaction():
            outbox = await connection.execute(
                "DELETE FROM outbox WHERE published_at < now() - INTERVAL '1 day'"
            )
            events = await connection.execute(
                "DELETE FROM processed_events WHERE processed_at < now() - INTERVAL '7 days'"
            )
        return outbox, events
    finally:
        await connection.fetchval("SELECT pg_advisory_unlock($1)", CLEANUP_LOCK)


async def main() -> None:
    connection = await asyncpg.connect(database_url(), timeout=5, command_timeout=30)
    try:
        result = await cleanup(connection)
        if result is not None:
            logger.info("Outbox: %s; processed events: %s", *result)
    finally:
        await connection.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
