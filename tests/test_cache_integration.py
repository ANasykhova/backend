import asyncio
from unittest.mock import AsyncMock, Mock

import pytest
from redis.exceptions import ConnectionError

from db import prediction_cache
from db.pool import get_database_pool
from jobs.moderation_worker import process_event
from main import app
from models.moderation import ModerationResult
from repositories.moderation_tasks import ModerationTasksRepository
from services import moderation

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_redis_stores_values_sets_expiry_and_deletes(cache, monkeypatch):
    item_id = 17
    task = ModerationResult(task_id=23, status="completed", is_violation=False, error_message=None)
    await cache.set_simple(item_id, False)
    await cache.set_task(task)
    assert await cache.get_simple(item_id) is False
    assert await cache.get_task(task.task_id) == task
    ttl = await cache.client.ttl(cache.key("task", task.task_id))
    assert 0 < ttl <= prediction_cache.RESULT_TTL_SECONDS

    await cache.delete_task(task.task_id)
    assert await cache.get_task(task.task_id) is None
    await cache.set_task(task)
    await cache.delete_advertisement(item_id, [task.task_id])
    assert await cache.get_simple(item_id) is None
    assert await cache.get_task(task.task_id) is None

    monkeypatch.setattr(prediction_cache, "RESULT_TTL_SECONDS", 1)
    await cache.set_simple(item_id, True)
    async with asyncio.timeout(4):
        while await cache.get_simple(item_id) is not None:
            await asyncio.sleep(0.05)


async def test_simple_prediction_reuses_cache_and_persisted_result(
    database_client, connection, stored_advertisement, cache, model_sleep, monkeypatch
):
    item_id = stored_advertisement["item_id"]
    params = {"item_id": item_id}
    response = await database_client.post("/simple_predict", params=params)
    assert response.status_code == 200 and response.json() is True
    assert await cache.get_simple(item_id) is True
    assert await connection.fetchval(
        "SELECT is_approved FROM prediction_results WHERE item_id = $1", item_id
    ) is True

    with monkeypatch.context() as override:
        no_db = Mock(side_effect=AssertionError("cache hit must skip PostgreSQL"))
        override.setitem(app.dependency_overrides, get_database_pool, lambda: Mock(acquire=no_db))
        cached = await database_client.post("/simple_predict", params=params)
        assert cached.status_code == 200 and cached.json() is True
        no_db.assert_not_called()

    await cache.delete_advertisement(item_id, [])
    persisted = await database_client.post("/simple_predict", params=params)
    assert persisted.status_code == 200 and persisted.json() is True
    assert await cache.get_simple(item_id) is True
    model_sleep.assert_awaited_once()


@pytest.mark.parametrize("status", ["completed", "failed"])
async def test_task_transition_invalidates_cached_pending(
    database_client, connection, task_factory, cache, status
):
    event = await task_factory()
    url = f"/moderation_result/{event.task_id}"
    assert (await database_client.get(url)).json()["status"] == "pending"
    assert (await cache.get_task(event.task_id)).status == "pending"

    if status == "completed":
        await process_event(app.state.database_pool, event, cache)
    else:
        await ModerationTasksRepository(connection).fail(
            event.task_id, "failed to predict", item_id=event.item_id, cache=cache
        )
    assert await cache.get_task(event.task_id) is None
    assert (await database_client.get(url)).json()["status"] == status
    assert (await cache.get_task(event.task_id)).status == status


async def test_close_removes_predictions_and_skips_queued_work(
    database_client, connection, stored_advertisement, task_factory, cache, model_sleep
):
    event = await task_factory()
    completed = await task_factory()
    await process_event(app.state.database_pool, completed, cache)
    item_id = stored_advertisement["item_id"]
    params = {"item_id": item_id}
    assert (await database_client.post("/simple_predict", params=params)).status_code == 200
    for task in (event, completed):
        assert (await database_client.get(f"/moderation_result/{task.task_id}")).status_code == 200
        assert await cache.get_task(task.task_id) is not None
    assert await cache.get_simple(item_id) is not None

    assert (await database_client.post("/close", params=params)).status_code == 204
    assert (await database_client.post("/close", params=params)).status_code == 204
    assert await connection.fetchval("SELECT is_closed FROM advertisements WHERE id = $1", item_id)
    assert not await connection.fetchval("SELECT 1 FROM prediction_results WHERE item_id = $1", item_id)
    assert (await database_client.post("/simple_predict", params=params)).status_code == 404
    assert (await database_client.post("/async_predict", json=params)).status_code == 404

    await process_event(app.state.database_pool, event, cache)
    assert model_sleep.await_count == 2
    for task in (event, completed):
        assert not await connection.fetchval("SELECT 1 FROM moderation_results WHERE id = $1", task.task_id)
        assert await cache.get_task(task.task_id) is None
        assert (await database_client.get(f"/moderation_result/{task.task_id}")).status_code == 404
    assert await cache.get_simple(item_id) is None


async def test_close_returns_404_for_missing_ad(database_client, connection, stored_advertisement):
    item_id = stored_advertisement["item_id"]
    await connection.execute("DELETE FROM advertisements WHERE id = $1", item_id)
    assert (await database_client.post("/close", params={"item_id": item_id})).status_code == 404


async def test_close_rolls_back_if_redis_cannot_invalidate(
    database_client, connection, task_factory, cache, monkeypatch
):
    event = await task_factory()
    assert (await database_client.get(f"/moderation_result/{event.task_id}")).status_code == 200
    monkeypatch.setattr(
        cache, "delete_advertisement", AsyncMock(side_effect=ConnectionError("Redis unavailable"))
    )
    response = await database_client.post("/close", params={"item_id": event.item_id})

    assert response.status_code == 503
    assert await connection.fetchval(
        "SELECT is_closed FROM advertisements WHERE id = $1", event.item_id
    ) is False
    assert await connection.fetchval("SELECT 1 FROM moderation_results WHERE id = $1", event.task_id)
    assert (await cache.get_task(event.task_id)).status == "pending"


async def test_simple_prediction_in_flight_cannot_repopulate_after_close(
    database_client, connection, stored_advertisement, cache, monkeypatch
):
    started = asyncio.Event()
    release = asyncio.Event()

    async def pause(_delay):
        started.set()
        await release.wait()

    monkeypatch.setattr(moderation, "sleep", pause)
    item_id = stored_advertisement["item_id"]
    params = {"item_id": item_id}
    request = asyncio.create_task(database_client.post("/simple_predict", params=params))
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        assert (await database_client.post("/close", params=params)).status_code == 204
    finally:
        release.set()
        response = await request

    assert response.status_code == 404
    assert await cache.get_simple(item_id) is None
    assert not await connection.fetchval("SELECT 1 FROM prediction_results WHERE item_id = $1", item_id)


async def test_worker_in_flight_cannot_leave_result_after_close(
    database_client, connection, task_factory, cache, monkeypatch
):
    event = await task_factory()
    url = f"/moderation_result/{event.task_id}"
    assert (await database_client.get(url)).json()["status"] == "pending"
    started = asyncio.Event()
    release = asyncio.Event()

    async def pause(_delay):
        started.set()
        await release.wait()

    monkeypatch.setattr(moderation, "sleep", pause)
    worker = asyncio.create_task(process_event(app.state.database_pool, event, cache))
    close = None
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        close = asyncio.create_task(
            database_client.post("/close", params={"item_id": event.item_id})
        )
        async with asyncio.timeout(5):
            while not await connection.fetchval(
                """
                SELECT EXISTS (
                    SELECT 1 FROM pg_stat_activity
                    WHERE datname = current_database() AND wait_event_type = 'Lock'
                      AND query LIKE 'DELETE FROM moderation_results%RETURNING id'
                )
                """
            ):
                await asyncio.sleep(0.01)
    finally:
        release.set()
        await worker
        if close is not None:
            response = await close

    assert response.status_code == 204
    assert (await database_client.get(url)).status_code == 404
    assert await cache.get_task(event.task_id) is None
