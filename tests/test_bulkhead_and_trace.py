import asyncio
from unittest.mock import AsyncMock

import pytest
from aiokafka import ConsumerRecord
from httpx import ASGITransport, AsyncClient
from prometheus_client import REGISTRY

from jobs import moderation_worker, outbox_relay
from main import app
from models.moderation import ModerationEvent
from observability.tracing import HEADER, trace_id
from repositories.moderation import PredictionResultsRepository
from services import moderation


@pytest.mark.asyncio
async def test_bulkhead_rejects_queue_and_keeps_cache_available(monkeypatch, payload):
    monkeypatch.setenv("MODEL_MAX_CONCURRENCY", "1")
    monkeypatch.setenv("MODEL_QUEUE_TIMEOUT_S", ".01")
    started, release = asyncio.Event(), asyncio.Event()

    async def hold(_):
        started.set()
        await release.wait()

    monkeypatch.setattr(moderation, "sleep", hold)
    monkeypatch.setattr(PredictionResultsRepository, "get_simple", AsyncMock(return_value=False))
    rejected = REGISTRY.get_sample_value("model_rejected_total")
    active = REGISTRY.get_sample_value("model_in_flight")
    async with app.router.lifespan_context(app), AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        first = asyncio.create_task(client.post("/predict", json=payload))
        try:
            await asyncio.wait_for(started.wait(), 2)
            assert REGISTRY.get_sample_value("model_in_flight") == active + 1
            response = await client.post("/predict", json=payload, headers={HEADER: "busy-test"})
            assert response.status_code == 503
            assert response.headers["Retry-After"] == "1"
            assert response.headers[HEADER] == "busy-test"
            cached = await client.post("/simple_predict", params={"item_id": 1})
            assert cached.status_code == 200 and cached.json() is False
            assert REGISTRY.get_sample_value("model_rejected_total") == rejected + 1
        finally:
            release.set()
            assert (await first).status_code == 200
        assert (await client.post("/predict", json=payload)).status_code == 200
        assert REGISTRY.get_sample_value("model_in_flight") == active


def test_generated_trace_and_validation_response(client):
    first, second = [client.get("/health/live").headers[HEADER] for _ in range(2)]
    assert first and second and first != second
    invalid = client.post("/async_predict", json={}, headers={HEADER: "test-validation"})
    assert invalid.status_code == 400
    assert invalid.headers[HEADER] == "test-validation"
    assert 'trace_id=' not in client.get("/metrics").text


@pytest.mark.integration
@pytest.mark.asyncio
async def test_request_trace_crosses_outbox_kafka_and_worker(
    database_client, connection, stored_advertisement, task_factory, monkeypatch, cache
):
    current = "request-async-123"
    response = await database_client.post("/async_predict", json={"item_id": stored_advertisement["item_id"]},
                                          headers={HEADER: current})
    assert response.status_code == 202 and response.headers[HEADER] == current
    task_id = response.json()["task_id"]
    row = await connection.fetchrow(
        "SELECT trace_id,payload FROM outbox WHERE (payload->>'task_id')::int=$1", task_id
    )
    assert row["trace_id"] == current
    producer = AsyncMock()
    pool = app.state.database_pool
    assert await outbox_relay.publish_batch(pool, producer) == 1
    sent = producer.send_and_wait.await_args.kwargs
    assert dict(sent["headers"])[HEADER] == current.encode()
    event = ModerationEvent.model_validate_json(sent["value"])
    assert event.task_id == task_id
    record = ConsumerRecord(topic="moderation.requests", partition=0, offset=1, key=sent["key"],
                            value=sent["value"], timestamp=0, timestamp_type=0, checksum=None,
                            serialized_key_size=len(sent["key"]), serialized_value_size=len(sent["value"]),
                            headers=sent["headers"])
    seen = []

    async def check_context(_):
        seen.append(trace_id.get())

    monkeypatch.setattr(moderation, "sleep", check_context)
    assert await moderation_worker.handle_record(pool, producer, record, asyncio.Event(), cache)
    assert seen == [current] and trace_id.get() is None
    assert (await database_client.get(f"/moderation_result/{task_id}")).json()["status"] == "completed"
