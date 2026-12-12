import asyncio
import fcntl
from datetime import UTC, datetime
from pathlib import Path

import asyncpg

from db.pool import database_url
from services.audit import append_json_line

LOG_PATH = Path("logs/moderation_monitor.log")
LOCK_PATH = Path("logs/moderation_monitor.lock")


async def collect_metrics() -> dict:
    connection = await asyncpg.connect(database_url(), timeout=5, command_timeout=5)
    try:
        row = await connection.fetchrow(
            """
            SELECT pending_count, oldest_pending_seconds,
                   unpublished_count, oldest_unpublished_seconds,
                   failed_last_hour, COALESCE(oldest_pending_seconds > 600, false) AS alert
            FROM (
                SELECT count(*) AS pending_count,
                       extract(epoch FROM now() - min(created_at))::float8 AS oldest_pending_seconds
                FROM moderation_results WHERE status = 'pending'
            ) AS pending
            CROSS JOIN (
                SELECT count(*) AS unpublished_count,
                       extract(epoch FROM now() - min(created_at))::float8 AS oldest_unpublished_seconds
                FROM outbox WHERE published_at IS NULL
            ) AS unpublished
            CROSS JOIN (
                SELECT count(*) AS failed_last_hour
                FROM moderation_results
                WHERE status = 'failed' AND processed_at >= now() - INTERVAL '1 hour'
            ) AS failures
            """
        )
        return dict(row)
    finally:
        await connection.close()


def main() -> None:
    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    with LOCK_PATH.open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return

        try:
            result = {"ok": True, **asyncio.run(collect_metrics())}
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as exc:
            result = {"ok": False, "error": str(exc)}
        append_json_line(LOG_PATH, {"timestamp": datetime.now(UTC).isoformat(), **result})


if __name__ == "__main__":
    main()
