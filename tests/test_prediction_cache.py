from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import pytest

from models.moderation import ModerationResult
from repositories.moderation import PredictionResultsRepository
from services import moderation

pytestmark = pytest.mark.asyncio


@asynccontextmanager
async def scope(value=None):
    yield value


@pytest.fixture
def repository():
    conn = Mock(fetchrow=AsyncMock(), fetchval=AsyncMock())
    conn.transaction.side_effect = scope
    pool = Mock()
    pool.acquire = AsyncMock(return_value=conn)
    pool.release = AsyncMock()
    cache = Mock(
        get_task=AsyncMock(return_value=None),
        get_simple=AsyncMock(return_value=None),
        set_task=AsyncMock(),
        set_simple=AsyncMock(),
    )
    return PredictionResultsRepository(pool, cache), conn


@pytest.mark.parametrize("value", [True, False])
async def test_simple_cache_hit_skips_postgres(repository, value):
    results, _ = repository
    results.cache.get_simple.return_value = value

    assert await results.get_simple(42) is value
    results.cache.get_simple.assert_awaited_once_with(42)
    results.cache.set_simple.assert_not_awaited()
    results.pool.acquire.assert_not_called()


@pytest.mark.parametrize("value", [False, None])
async def test_simple_cache_miss_reads_postgres(repository, value):
    results, connection = repository
    connection.fetchval.return_value = value

    assert await results.get_simple(42) is value
    results.cache.get_simple.assert_awaited_once_with(42)
    assert connection.fetchval.await_args.args[1:] == (42,)
    if value is None:
        results.cache.set_simple.assert_not_awaited()
    else:
        results.cache.set_simple.assert_awaited_once_with(42, value)


async def test_task_cache_hit_skips_postgres(repository):
    results, _ = repository
    value = ModerationResult(task_id=9, status="pending", is_violation=None, error_message=None)
    results.cache.get_task.return_value = value

    assert await results.get_task(9) == value
    results.cache.get_task.assert_awaited_once_with(9)
    results.pool.acquire.assert_not_called()


@pytest.mark.parametrize("exists", [True, False])
async def test_task_cache_miss_reads_postgres(repository, exists):
    results, connection = repository
    row = {"task_id": 9, "status": "completed", "is_violation": False, "error_message": None}
    connection.fetchrow.return_value = row if exists else None

    value = await results.get_task(9)
    results.cache.get_task.assert_awaited_once_with(9)
    assert connection.fetchrow.await_args.args[1:] == (9,)
    if exists:
        assert value == ModerationResult.model_validate(row)
        results.cache.set_task.assert_awaited_once_with(value)
    else:
        assert value is None
        results.cache.set_task.assert_not_awaited()


@pytest.mark.parametrize("delay", [0.1, 6])
async def test_model_delay_range(monkeypatch, model_sleep, delay):
    uniform = Mock(return_value=delay)
    monkeypatch.setattr(moderation, "uniform", uniform)

    await moderation.prediction_delay()

    uniform.assert_called_once_with(0.1, 6)
    model_sleep.assert_awaited_once_with(delay)
