import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

from db.pool import get_database_pool
from main import app
from observability.http import RequestMetrics, router
from services import moderation


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0


def test_http_metrics_group_routes_and_count_exceptions():
    service = FastAPI()
    service.add_middleware(RequestMetrics)

    @service.get("/moderation_result/{task_id}")
    async def result(task_id: int):
        return task_id

    @service.get("/broken")
    async def broken():
        raise ValueError("broken")

    def count(path, status):
        return sample("http_requests_total", method="GET", path=path, status=status)

    paths = [("/moderation_result/{task_id}", "200"), ("unmatched", "404"), ("/broken", "500")]
    initial = [count(*key) for key in paths]
    active = sample("http_in_flight_requests")
    with TestClient(service, raise_server_exceptions=False) as client:
        for path, code in [("/moderation_result/1", 200), ("/moderation_result/2", 200),
                           ("/unknown/123", 404), ("/broken", 500)]:
            assert client.get(path).status_code == code
    assert [count(*key) - first for key, first in zip(paths, initial)] == [2, 1, 1]
    assert sample("http_in_flight_requests") == active
    assert REGISTRY.get_sample_value("http_requests_total", {
        "method": "GET", "path": "/moderation_result/1", "status": "200"
    }) is None


@pytest.mark.parametrize("db_ok,redis_ok,code,state", [
    (True, True, 200, "ok"), (False, True, 503, "unavailable"),
    (True, False, 200, "degraded"), (False, False, 503, "unavailable"),
])
def test_health_checks(db_ok, redis_ok, code, state):
    service = FastAPI()
    service.include_router(router)
    service.add_middleware(RequestMetrics)
    db = AsyncMock(side_effect=None if db_ok else OSError())
    redis = AsyncMock(side_effect=None if redis_ok else ConnectionError())
    service.state.database_pool = SimpleNamespace(fetchval=db)
    service.state.prediction_cache = SimpleNamespace(client=SimpleNamespace(ping=redis))
    with TestClient(service) as client:
        assert client.get("/health/live").status_code == 200
        db.assert_not_awaited()
        redis.assert_not_awaited()
        response = client.get("/health/ready")
        assert response.status_code == code
        assert response.json() == {"status": state, "postgres": "up" if db_ok else "down",
                                    "redis": "up" if redis_ok else "down"}
        db.assert_awaited_once_with("SELECT 1")
        redis.assert_awaited_once_with()
        assert 'path="/health/' not in client.get("/metrics").text


def test_sync_model_timeout(client, payload, monkeypatch):
    monkeypatch.setenv("MODEL_TIMEOUT_S", ".005")
    monkeypatch.setenv("MODEL_DELAY_MIN_S", ".1")
    monkeypatch.setenv("MODEL_DELAY_MAX_S", ".1")
    monkeypatch.setattr(moderation, "sleep", asyncio.sleep)
    before = sample("model_predictions_total", result="timeout")
    response = client.post("/predict", json=payload)
    assert response.status_code == 503 and "/async_predict" in response.json()["detail"]
    assert sample("model_predictions_total", result="timeout") == before + 1


@pytest.mark.asyncio
@pytest.mark.integration
async def test_redis_offline_and_recovery(database_client, stored_advertisement, cache, monkeypatch):
    params = {"item_id": stored_advertisement["item_id"]}
    before = sample("cache_requests_total", result="error")
    with monkeypatch.context() as offline:
        for operation in ("get", "set"):
            offline.setattr(cache.client, operation, AsyncMock(side_effect=ConnectionError()))
        response = await database_client.post("/simple_predict", params=params)
        assert response.status_code == 200 and response.json() is True
        assert sample("cache_requests_total", result="error") > before
    for _ in range(2):
        assert (await database_client.post("/simple_predict", params=params)).status_code == 200
    assert await cache.get_simple(params["item_id"]) is True

def test_pool_acquire_timeout(client, monkeypatch):
    acquire = AsyncMock(side_effect=TimeoutError())
    monkeypatch.setitem(app.dependency_overrides, get_database_pool,
                        lambda: SimpleNamespace(acquire=acquire))
    monkeypatch.setenv("DB_POOL_TIMEOUT_S", ".015")
    assert client.post("/async_predict", json={"item_id": 1}).status_code == 503
    acquire.assert_awaited_once_with(timeout=.015)
