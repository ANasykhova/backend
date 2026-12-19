import asyncio
import base64
import json
import logging
import os
import random
from asyncio import sleep
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import NAMESPACE_URL, uuid4, uuid5

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord
from aiokafka.errors import KafkaError
from asyncpg import InterfaceError, Pool, PostgresError
from pydantic import TypeAdapter, ValidationError
from redis.exceptions import RedisError

from prometheus_client import start_http_server
from observability import metrics
from observability.tracing import HEADER, bind_trace, configure_logging, trace_id
from db.pool import create_database_pool
from db.prediction_cache import PredictionCache
from jobs.runtime import shutdown_event, wait_or_stop
from messaging import DLQ_TOPIC, REQUESTS_TOPIC, WORKER_GROUP, bootstrap_servers, create_producer
from models.moderation import ModerationEvent, PositiveId
from repositories.advertisements import AdvertisementsRepository
from repositories.moderation_tasks import ModerationTasksRepository
from services.moderation import ModerationService, prediction_delay, model_timeout, ModelError

logger = logging.getLogger("jobs.moderation_worker")
MAX_ATTEMPTS = 3
BACKOFF_BASE = 0.5
BACKOFF_MAX = 8.0
BACKOFF_JITTER = 0.25
STORAGE_ERRORS = (PostgresError, InterfaceError, OSError, TimeoutError, RedisError)
id_adapter = TypeAdapter(PositiveId)


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


@dataclass(frozen=True)
class ModerationFailure:
    error: TemporaryModerationError | PermanentModerationError
    attempts: int


def backoff_delay(attempt: int) -> float:
    return min(BACKOFF_BASE * 2 ** attempt, BACKOFF_MAX) + random.uniform(0, BACKOFF_JITTER)


async def process_event(pool: Pool, event: ModerationEvent, cache: PredictionCache) -> None:
    owner = uuid4()
    reserved = False
    try:
        while not reserved:
            async with pool.acquire(timeout=5) as conn, conn.transaction():
                tasks = ModerationTasksRepository(conn)
                task = await tasks.lock_task(event.task_id)
                if task is None:
                    if await conn.fetchval("SELECT is_closed FROM advertisements WHERE id=$1", event.item_id):
                        return
                    raise PermanentModerationError("Moderation task not found")
                if task["status"] != "pending" or await conn.fetchval(
                    "SELECT 1 FROM processed_events WHERE event_id=$1", event.event_id
                ):
                    metrics.messages.labels("duplicate").inc()
                    logger.info("Skipping duplicate event %s", event.event_id)
                    return
                if task["item_id"] is None:
                    raise PermanentModerationError("Advertisement not found")
                if task["item_id"] != event.item_id:
                    raise PermanentModerationError("Event item_id does not match moderation task")
                advertisement = await AdvertisementsRepository(conn).get_for_prediction(event.item_id)
                if advertisement is None:
                    raise PermanentModerationError("Advertisement not found")
                reserved = await conn.fetchval(
                    """UPDATE moderation_results SET model_owner=$2,
                       model_lease_until=clock_timestamp()+$3::float8 * interval '1 second'
                       WHERE id=$1 AND (model_lease_until IS NULL OR model_lease_until<=clock_timestamp())
                       RETURNING true""", event.task_id, owner, model_timeout()+30,
                )
            if not reserved:
                await asyncio.sleep(.2)

        try:
            async with asyncio.timeout(model_timeout()):
                await prediction_delay()
                approved = await asyncio.to_thread(ModerationService.evaluate, advertisement)
        except (TimeoutError, ModelError) as exc:
            raise TemporaryModerationError(str(exc) or "Prediction timed out") from exc
        except (TemporaryModerationError, PermanentModerationError):
            raise
        except Exception as exc:
            raise PermanentModerationError("Prediction failed") from exc

        async with pool.acquire(timeout=5) as conn, conn.transaction():
            tasks = ModerationTasksRepository(conn)
            current = await conn.fetchval(
                "SELECT model_owner FROM moderation_results WHERE id=$1 AND status='pending' FOR UPDATE",
                event.task_id,
            )
            if current != owner or not await tasks.claim_event(event.event_id):
                return
            await tasks.complete(event.task_id, is_violation=not approved, cache=cache)
        metrics.messages.labels("completed").inc()
        metrics.e2e.observe((datetime.now(UTC) - event.created_at).total_seconds())
        logger.info("Completed task %s", event.task_id)
    except STORAGE_ERRORS as exc:
        raise TemporaryModerationError("Moderation database operation failed") from exc
    finally:
        if reserved:
            try:
                async with pool.acquire(timeout=5) as conn:
                    await conn.execute(
                        "UPDATE moderation_results SET model_owner=NULL,model_lease_until=NULL WHERE id=$1 AND model_owner=$2",
                        event.task_id, owner,
                    )
            except STORAGE_ERRORS:
                logger.warning("Model lease will expire for task %s", event.task_id)


async def handle_with_retry(pool: Pool, event: ModerationEvent, cache: PredictionCache) -> ModerationFailure | None:
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            await process_event(pool, event, cache)
            return None
        except PermanentModerationError as exc:
            return ModerationFailure(exc, attempt)
        except TemporaryModerationError as exc:
            if attempt == MAX_ATTEMPTS:
                return ModerationFailure(exc, attempt)
            logger.warning("Retrying task %s after attempt %s: %s", event.task_id, attempt, exc)
            metrics.retries.inc()
            await sleep(backoff_delay(attempt - 1))


def recover_id(message: bytes | None, field: str) -> int | None:
    try:
        data = json.loads(message or b"null")
        return id_adapter.validate_python(data.get(field)) if isinstance(data, dict) else None
    except (ValueError, UnicodeError):
        return None


def dlq_body(record: ConsumerRecord, failure: ModerationFailure) -> bytes:
    encoding = "utf-8"
    source = None
    if record.value is not None:
        try:
            source = record.value.decode()
        except UnicodeDecodeError:
            source = base64.b64encode(record.value).decode("ascii")
            encoding = "base64"

    return json.dumps(
        {
            "original_message": source,
            "original_encoding": encoding,
            "error_type": type(failure.error).__name__,
            "error_message": str(failure.error),
            "attempts": failure.attempts,
            "timestamp": datetime.now(UTC).isoformat(),
            "topic": record.topic,
            "partition": record.partition,
            "offset": record.offset,
        },
        ensure_ascii=False,
    ).encode()


async def publish_failure(
    pool: Pool,
    producer: AIOKafkaProducer,
    record: ConsumerRecord,
    event: ModerationEvent | None,
    failure: ModerationFailure,
    cache: PredictionCache,
) -> None:
    if event is None:
        event_id = uuid5(NAMESPACE_URL, f"kafka:{record.topic}:{record.partition}:{record.offset}")
        task_id = recover_id(record.value, "task_id")
        item_id = recover_id(record.value, "item_id")
    else:
        event_id, task_id, item_id = event.event_id, event.task_id, event.item_id

    async with pool.acquire(timeout=5) as connection, connection.transaction():
        tasks = ModerationTasksRepository(connection)
        if not await tasks.claim_event(event_id):
            metrics.messages.labels("duplicate").inc()
            logger.info("Skipping duplicate failed event %s", event_id)
            return
        if task_id is not None:
            await tasks.fail(task_id, str(failure.error), item_id=item_id, cache=cache)
        await producer.send_and_wait(
            DLQ_TOPIC, key=record.key, value=dlq_body(record, failure),
            headers=[(HEADER, trace_id.get().encode())],
        )
    metrics.messages.labels("failed").inc()
    metrics.dlq.inc()
    if event is not None:
        metrics.e2e.observe((datetime.now(UTC) - event.created_at).total_seconds())
    logger.warning("Sent task %s to DLQ after %s attempts", task_id, failure.attempts)


async def handle_record(
    pool: Pool, producer: AIOKafkaProducer, record: ConsumerRecord, stop: asyncio.Event,
    cache: PredictionCache,
) -> bool:
    incoming = next((value for key, value in (record.headers or ())
                     if key.lower() == HEADER.lower()), None)
    with bind_trace(incoming):
        return await process_record(pool, producer, record, stop, cache)


async def process_record(
    pool: Pool, producer: AIOKafkaProducer, record: ConsumerRecord, stop: asyncio.Event,
    cache: PredictionCache,
) -> bool:
    try:
        event = ModerationEvent.model_validate_json(record.value or b"")
    except ValidationError:
        event = None
        failure = ModerationFailure(PermanentModerationError("Invalid moderation event"), 1)
    else:
        failure = await handle_with_retry(pool, event, cache)

    if failure is None:
        return True

    while True:
        try:
            await publish_failure(pool, producer, record, event, failure, cache)
            return True
        except (KafkaError, *STORAGE_ERRORS) as exc:
            logger.warning("Could not finalize failed message at offset %s: %s", record.offset, exc)
            if stop.is_set():
                return False
            await wait_or_stop(stop, 1)


async def consume(
    pool: Pool,
    consumer: AIOKafkaConsumer,
    producer: AIOKafkaProducer,
    stop: asyncio.Event,
    cache: PredictionCache,
) -> None:
    while not stop.is_set():
        batches = await consumer.getmany(timeout_ms=500, max_records=1)
        if stop.is_set():
            break
        for partition, records in batches.items():
            for record in records:
                if not await handle_record(pool, producer, record, stop, cache):
                    return
                await consumer.commit({partition: record.offset + 1})


async def run_worker(pool: Pool, stop: asyncio.Event, cache: PredictionCache) -> None:
    consumer = AIOKafkaConsumer(
        REQUESTS_TOPIC,
        bootstrap_servers=bootstrap_servers(),
        client_id=os.getenv("KAFKA_CLIENT_ID", WORKER_GROUP),
        group_id=WORKER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        max_poll_interval_ms=300_000,
    )
    producer = create_producer()
    try:
        await producer.start()
        await consumer.start()
        await consume(pool, consumer, producer, stop, cache)
    finally:
        try:
            await consumer.stop()
        finally:
            await producer.stop()


async def main() -> None:
    start_http_server(int(os.getenv("WORKER_METRICS_PORT", "8001")))
    stop = shutdown_event()
    cache = PredictionCache.from_env()
    try:
        async with create_database_pool() as pool:
            try:
                await run_worker(pool, stop, cache)
            except KafkaError:
                if not stop.is_set():
                    raise
                logger.warning("Kafka unavailable during shutdown; uncommitted messages can be replayed")
    finally:
        await cache.close()


if __name__ == "__main__":
    configure_logging()
    asyncio.run(main())
