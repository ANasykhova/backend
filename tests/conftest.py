import os
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
import pytest_asyncio
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient

from db.pool import DEFAULT_DATABASE_URL
from main import app
from models.moderation import ModerationEvent
from repositories.advertisements import AdvertisementsRepository
from repositories.moderation_tasks import ModerationTasksRepository
from repositories.users import UsersRepository
from services import audit, moderation


@pytest.fixture
def client():
    with TestClient(app, raise_server_exceptions=False) as test_client:
        yield test_client
    app.dependency_overrides.clear()


@pytest.fixture
def payload():
    return {
        "seller_id": 1,
        "is_verified_seller": True,
        "item_id": 42,
        "name": "Велосипед",
        "description": "Горный, почти новый",
        "category": 3,
        "images_qty": 2,
    }


@pytest_asyncio.fixture
async def database_client(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", os.getenv("TEST_DATABASE_URL", DEFAULT_DATABASE_URL))
    prefix = f"test-moderation:{uuid4()}"
    monkeypatch.setenv("REDIS_CACHE_PREFIX", prefix)
    monkeypatch.setenv("REDIS_URL", os.getenv("TEST_REDIS_URL", "redis://localhost:6379/0"))
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app, raise_app_exceptions=False)
        try:
            async with AsyncClient(transport=transport, base_url="http://test") as test_client:
                yield test_client
        finally:
            redis = app.state.prediction_cache.client
            async for key in redis.scan_iter(match=f"{prefix}:*"):
                await redis.delete(key)


@pytest_asyncio.fixture
async def connection(database_client):
    async with app.state.database_pool.acquire() as conn:
        yield conn


@pytest.fixture
def seller_data():
    return {"first_name": "Анна", "last_name": "Иванова", "violations_qty": 2}


@pytest_asyncio.fixture
async def stored_advertisement(request, connection, payload, seller_data):
    is_verified, images_qty = getattr(request, "param", (True, 0))
    users = UsersRepository(connection)
    advertisements = AdvertisementsRepository(connection)
    async with connection.transaction():
        seller_id = await users.create(**seller_data, is_verified=is_verified)
        item_id = await advertisements.create(
            seller_id=seller_id,
            name=payload["name"],
            description=payload["description"],
            category=payload["category"],
            images_qty=images_qty,
        )

    payload.update(
        seller_id=seller_id,
        item_id=item_id,
        is_verified_seller=is_verified,
        images_qty=images_qty,
    )
    try:
        yield payload
    finally:
        async with connection.transaction():
            await connection.execute("DELETE FROM advertisements WHERE id = $1", item_id)
            await connection.execute("DELETE FROM users WHERE id = $1", seller_id)


@pytest_asyncio.fixture
async def task_factory(connection, stored_advertisement):
    item_id = stored_advertisement["item_id"]
    repository = ModerationTasksRepository(connection)

    async def create():
        task_id = await repository.enqueue(item_id)
        payload = await connection.fetchval(
            "SELECT payload FROM outbox WHERE key = $1 ORDER BY id DESC LIMIT 1",
            str(item_id),
        )
        event = ModerationEvent.model_validate_json(payload)
        assert event.task_id == task_id
        return event

    yield create

    async with connection.transaction():
        await connection.execute(
            "DELETE FROM processed_events WHERE event_id IN (SELECT event_id FROM outbox WHERE key = $1)",
            str(item_id),
        )
        await connection.execute(
            """
            DELETE FROM moderation_results
            WHERE item_id = $1
               OR id IN (SELECT (payload->>'task_id')::integer FROM outbox WHERE key = $2)
            """,
            item_id, str(item_id),
        )
        await connection.execute("DELETE FROM outbox WHERE key = $1", str(item_id))


@pytest.fixture(autouse=True)
def audit_log_path(tmp_path, monkeypatch):
    monkeypatch.setattr(audit, "AUDIT_PATH", tmp_path / "predictions.jsonl")


@pytest.fixture
def cache(database_client):
    return app.state.prediction_cache


@pytest.fixture(autouse=True)
def model_sleep(monkeypatch):
    sleeper = AsyncMock()
    monkeypatch.setattr(moderation, "sleep", sleeper)
    return sleeper
