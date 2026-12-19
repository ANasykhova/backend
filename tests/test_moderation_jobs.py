import asyncio
import fcntl
import json
from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock
from uuid import NAMESPACE_URL, uuid4, uuid5

import pytest
from prometheus_client import REGISTRY
from aiokafka import ConsumerRecord, TopicPartition
from aiokafka.errors import KafkaConnectionError

from jobs import moderation_monitor, moderation_worker
from jobs.moderation_worker import PermanentModerationError, TemporaryModerationError
from jobs.outbox_cleanup import CLEANUP_LOCK, cleanup
from jobs.outbox_relay import publish_batch
from main import app
from messaging import DLQ_TOPIC, REQUESTS_TOPIC
from models.moderation import ModerationEvent
from repositories.moderation import PredictionResultsRepository
from repositories.moderation_tasks import ModerationTasksRepository
from services.moderation import ModerationService


@pytest.fixture
def pool(database_client):
    return app.state.database_pool


@pytest.fixture
def producer():
    return AsyncMock()


@pytest.fixture
def backoff_sleep(monkeypatch):
    sleeper = AsyncMock()
    monkeypatch.setattr(moderation_worker, "sleep", sleeper)
    return sleeper


@pytest.fixture
def kafka_record():
    def make(event, *, value=None):
        value = event.model_dump_json().encode() if value is None else value
        key = str(event.item_id).encode()
        return ConsumerRecord(
            topic=REQUESTS_TOPIC, partition=1, offset=event.task_id, timestamp=0,
            timestamp_type=0, key=key, value=value, checksum=None,
            serialized_key_size=len(key), serialized_value_size=len(value), headers=(),
        )

    return make


@pytest.mark.integration
@pytest.mark.asyncio
async def test_relay_sends_only_unpublished(pool, connection, task_factory, producer):
    event = await task_factory()
    assert await publish_batch(pool, producer) == 1
    assert await publish_batch(pool, producer) == 0
    producer.send_and_wait.assert_awaited_once()
    topic, = producer.send_and_wait.await_args.args
    sent = producer.send_and_wait.await_args.kwargs
    assert topic == REQUESTS_TOPIC
    assert sent["key"] == str(event.item_id).encode()
    assert json.loads(sent["value"]) == event.model_dump(mode="json")
    assert await connection.fetchval("SELECT published_at FROM outbox WHERE event_id = $1", event.event_id)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_relay_kafka_error_leaves_event_unpublished(pool, connection, task_factory, producer):
    event = await task_factory()
    producer.send_and_wait.side_effect = KafkaConnectionError("offline")
    with pytest.raises(KafkaConnectionError):
        await publish_batch(pool, producer)
    assert await connection.fetchval(
        "SELECT published_at FROM outbox WHERE event_id = $1", event.event_id
    ) is None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_relay_concurrency_keeps_order_per_key(pool, task_factory, producer):
    first = await task_factory()
    second = await task_factory()
    sending = asyncio.Event()
    release = asyncio.Event()
    sent = []

    async def send(topic, *, key, value, headers):
        sent.append(json.loads(value)["task_id"])
        sending.set()
        await release.wait()

    producer.send_and_wait.side_effect = send
    running = asyncio.create_task(publish_batch(pool, producer))
    try:
        await asyncio.wait_for(sending.wait(), timeout=5)
        assert await publish_batch(pool, producer) == 0
    finally:
        release.set()
        await running
    assert await publish_batch(pool, producer) == 1
    assert sent == [first.task_id, second.task_id]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_worker_deduplicates_before_prediction(
    pool, connection, task_factory, producer, kafka_record, monkeypatch, cache
):
    evaluate = Mock(return_value=False)
    monkeypatch.setattr(ModerationService, "evaluate", evaluate)
    event = await task_factory()
    record = kafka_record(event)
    stop = asyncio.Event()
    assert await moderation_worker.handle_record(pool, producer, record, stop, cache)
    assert await moderation_worker.handle_record(pool, producer, record, stop, cache)
    evaluate.assert_called_once()
    producer.send_and_wait.assert_not_awaited()
    result = await PredictionResultsRepository(pool, cache).get_task(event.task_id)
    assert result.status == "completed" and result.is_violation is True


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "outcomes,status,attempts",
    [
        ([TimeoutError(), TemporaryModerationError("retry"), True], "completed", 3),
        ([PermanentModerationError("invalid")], "failed", 1),
        ([TemporaryModerationError("offline")] * 3, "failed", 3),
    ],
)
async def test_worker_retry_and_dlq(
    pool, connection, task_factory, producer, kafka_record, monkeypatch, cache, backoff_sleep,
    outcomes, status, attempts,
):
    retries = REGISTRY.get_sample_value("moderation_retries_total")
    dead_letters = REGISTRY.get_sample_value("moderation_dlq_total")
    evaluate = Mock(side_effect=outcomes)
    monkeypatch.setattr(ModerationService, "evaluate", evaluate)
    event = await task_factory()
    record = kafka_record(event)
    assert await moderation_worker.handle_record(pool, producer, record, asyncio.Event(), cache)
    assert REGISTRY.get_sample_value("moderation_retries_total") - retries == attempts - 1
    assert REGISTRY.get_sample_value("moderation_dlq_total") - dead_letters == int(status == "failed")
    assert evaluate.call_count == attempts
    assert backoff_sleep.await_count == attempts - 1
    result = await PredictionResultsRepository(pool, cache).get_task(event.task_id)
    assert result.status == status
    if status == "completed":
        assert result.is_violation is False
        producer.send_and_wait.assert_not_awaited()
    else:
        producer.send_and_wait.assert_awaited_once()
        topic, = producer.send_and_wait.await_args.args
        sent = producer.send_and_wait.await_args.kwargs
        data = json.loads(sent["value"])
        assert topic == DLQ_TOPIC and sent["key"] == record.key
        assert data["attempts"] == attempts and data["error_message"] == result.error_message
        assert data["error_type"] == type(outcomes[-1]).__name__
        assert json.loads(data["original_message"]) == event.model_dump(mode="json")
        assert datetime.fromisoformat(data["timestamp"]).tzinfo is not None
        assert (data["topic"], data["partition"], data["offset"]) == (
            record.topic, record.partition, record.offset
        )


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize("bad_payload", [False, True])
async def test_worker_deleted_ad_or_malformed_event(
    pool, connection, task_factory, producer, kafka_record, cache, backoff_sleep, bad_payload
):
    event = await task_factory()
    malformed_id = None
    if bad_payload:
        payload = json.dumps({"item_id": event.item_id, "task_id": event.task_id}).encode()
        record = kafka_record(event, value=payload)
        malformed_id = uuid5(NAMESPACE_URL, f"kafka:{record.topic}:{record.partition}:{record.offset}")
        expected = "Invalid moderation event"
    else:
        await connection.execute("DELETE FROM advertisements WHERE id = $1", event.item_id)
        record = kafka_record(event)
        expected = "Advertisement not found"
    try:
        assert await moderation_worker.handle_record(pool, producer, record, asyncio.Event(), cache)
        result = await PredictionResultsRepository(pool, cache).get_task(event.task_id)
        assert (result.status, result.error_message) == ("failed", expected)
        producer.send_and_wait.assert_awaited_once()
        backoff_sleep.assert_not_awaited()
    finally:
        if malformed_id:
            await connection.execute("DELETE FROM processed_events WHERE event_id = $1", malformed_id)


@pytest.mark.parametrize("attempt,base", [(0, 0.5), (1, 1.0), (2, 2.0), (4, 8.0), (9, 8.0)])
@pytest.mark.parametrize("jitter", [0.0, 0.125, 0.25])
def test_backoff_delay(monkeypatch, attempt, base, jitter):
    uniform = Mock(return_value=jitter)
    monkeypatch.setattr(moderation_worker.random, "uniform", uniform)
    assert moderation_worker.backoff_delay(attempt) == base + jitter
    uniform.assert_called_once_with(0, 0.25)


@pytest.mark.asyncio
async def test_worker_shutdown_commits_current_message_and_closes_clients(
    monkeypatch, producer, kafka_record
):
    event = ModerationEvent(event_id=uuid4(), task_id=1, item_id=1, created_at=datetime.now(UTC))
    record = kafka_record(event)
    partition = TopicPartition(record.topic, record.partition)
    stop = asyncio.Event()
    consumer = AsyncMock()
    consumer.getmany.return_value = {partition: [record]}
    consumer_factory = Mock(return_value=consumer)
    monkeypatch.setattr(moderation_worker, "AIOKafkaConsumer", consumer_factory)
    monkeypatch.setattr(moderation_worker, "create_producer", lambda: producer)

    async def process(current_pool, current_producer, current_record, current_stop, current_cache):
        assert current_record is record
        consumer.commit.assert_not_awaited()
        current_stop.set()
        await asyncio.sleep(0)
        return True

    monkeypatch.setattr(moderation_worker, "handle_record", process)
    await moderation_worker.run_worker(Mock(), stop, Mock())
    assert consumer_factory.call_args.kwargs["enable_auto_commit"] is False
    consumer.getmany.assert_awaited_once()
    consumer.commit.assert_awaited_once_with({partition: record.offset + 1})
    consumer.stop.assert_awaited_once()
    producer.stop.assert_awaited_once()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_worker_does_not_commit_when_dlq_is_unavailable(
    pool, connection, task_factory, producer, kafka_record, monkeypatch, cache
):
    event = await task_factory()
    record = kafka_record(event)
    partition = TopicPartition(record.topic, record.partition)
    stop = asyncio.Event()
    consumer = AsyncMock()
    consumer.getmany.return_value = {partition: [record]}
    monkeypatch.setattr(
        ModerationService, "evaluate", Mock(side_effect=PermanentModerationError("rejected"))
    )

    async def unavailable(*args, **kwargs):
        stop.set()
        raise KafkaConnectionError("offline")

    producer.send_and_wait.side_effect = unavailable
    await moderation_worker.consume(pool, consumer, producer, stop, cache)
    consumer.commit.assert_not_awaited()
    task = await PredictionResultsRepository(pool, cache).get_task(event.task_id)
    assert task.status == "pending"
    assert not await connection.fetchval(
        "SELECT 1 FROM processed_events WHERE event_id = $1", event.event_id
    )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_monitor_reports_backlog(connection, task_factory, cache):
    event = await task_factory()
    failed = await task_factory()
    await ModerationTasksRepository(connection).fail(failed.task_id, "failure", item_id=event.item_id, cache=cache)
    await connection.execute(
        "UPDATE moderation_results SET created_at = now() - interval '12 minutes' WHERE id = $1",
        event.task_id,
    )
    await connection.execute(
        "UPDATE outbox SET created_at = now() - interval '2 minutes' WHERE event_id = $1",
        event.event_id,
    )
    metrics = await moderation_monitor.collect_metrics()
    assert metrics["pending_count"] == 1 and metrics["oldest_pending_seconds"] >= 720
    assert metrics["unpublished_count"] == 2 and metrics["oldest_unpublished_seconds"] >= 120
    assert metrics["failed_last_hour"] == 1 and metrics["alert"] is True


def test_monitor_unavailable_database_and_lock(monkeypatch, tmp_path):
    log = tmp_path / "monitor.log"
    lock_path = tmp_path / "monitor.lock"
    collect = AsyncMock(side_effect=OSError("database unavailable"))
    monkeypatch.setattr(moderation_monitor, "LOG_PATH", log)
    monkeypatch.setattr(moderation_monitor, "LOCK_PATH", lock_path)
    monkeypatch.setattr(moderation_monitor, "collect_metrics", collect)

    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        moderation_monitor.main()
        collect.assert_not_awaited()
    moderation_monitor.main()
    entry, = map(json.loads, log.read_text().splitlines())
    assert entry["ok"] is False and entry["error"] == "database unavailable"


@pytest.mark.integration
@pytest.mark.asyncio
async def test_cleanup_respects_distributed_lock_and_retention(connection, pool, task_factory):
    old = await task_factory()
    fresh = await task_factory()
    unpublished = await task_factory()
    old_processed = uuid4()
    fresh_processed = uuid4()
    try:
        await connection.execute(
            "UPDATE outbox SET published_at = now() - interval '2 days' WHERE event_id = $1", old.event_id
        )
        await connection.execute("UPDATE outbox SET published_at = now() WHERE event_id = $1", fresh.event_id)
        await connection.execute(
            "UPDATE outbox SET created_at = now() - interval '2 days' WHERE event_id = $1",
            unpublished.event_id,
        )
        await connection.execute(
            "INSERT INTO processed_events VALUES ($1, now() - interval '8 days'), ($2, now())",
            old_processed, fresh_processed,
        )

        async with pool.acquire() as other:
            await other.execute("SELECT pg_advisory_lock($1)", CLEANUP_LOCK)
            try:
                assert await cleanup(connection) is None
            finally:
                await other.execute("SELECT pg_advisory_unlock($1)", CLEANUP_LOCK)
        assert await cleanup(connection) == ("DELETE 1", "DELETE 1")

        remaining = await connection.fetch("SELECT event_id FROM outbox WHERE key = $1", str(old.item_id))
        assert {row["event_id"] for row in remaining} == {fresh.event_id, unpublished.event_id}
        assert await connection.fetchval(
            "SELECT event_id FROM processed_events WHERE event_id = ANY($1::uuid[])",
            [old_processed, fresh_processed],
        ) == fresh_processed
    finally:
        await connection.execute(
            "DELETE FROM processed_events WHERE event_id = ANY($1::uuid[])", [old_processed, fresh_processed]
        )
