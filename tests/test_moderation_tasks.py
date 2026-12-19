import json

import pytest

from messaging import REQUESTS_TOPIC
from models.moderation import ModerationEvent
from repositories.moderation_tasks import ModerationTasksRepository
from services import audit

@pytest.mark.integration
@pytest.mark.asyncio
async def test_async_predict_creates_task_and_event(
    database_client, connection, stored_advertisement, task_factory
):
    item_id = stored_advertisement["item_id"]
    response = await database_client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 202
    task_id = response.json()["task_id"]
    assert response.json() == {"task_id": task_id, "status": "pending"}

    task = await connection.fetchrow(
        "SELECT item_id, status FROM moderation_results WHERE id = $1", task_id
    )
    row = await connection.fetchrow(
        "SELECT event_id, topic, key, payload, published_at FROM outbox WHERE key = $1",
        str(item_id),
    )
    assert dict(task) == {"item_id": item_id, "status": "pending"}
    assert row["topic"] == REQUESTS_TOPIC and row["key"] == str(item_id)
    assert row["published_at"] is None
    event = ModerationEvent.model_validate_json(row["payload"])
    assert (event.task_id, event.item_id, event.event_id) == (task_id, item_id, row["event_id"])


@pytest.mark.integration
@pytest.mark.asyncio
async def test_async_predict_missing_advertisement(database_client, connection, stored_advertisement):
    item_id = stored_advertisement["item_id"]
    await connection.execute("DELETE FROM advertisements WHERE id = $1", item_id)
    response = await database_client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 404


@pytest.mark.parametrize(
    "body",
    [{}, None, [], *({"item_id": item} for item in (None, True, 0, -1, "1", 1.0, 2_147_483_648)),
     {"item_id": 1, "extra": True}],
)
def test_async_predict_invalid_id(client, body):
    response = client.post("/async_predict", json=body)
    assert response.status_code == 400


def test_async_predict_rejects_nonfinite_number(client):
    response = client.post(
        "/async_predict", content='{"item_id":1e9999}', headers={"Content-Type": "application/json"}
    )
    assert response.status_code == 400


@pytest.mark.parametrize("task_id", ["abc", "0", "-1", "1.0", "true", "2147483648"])
def test_result_invalid_id(client, task_id):
    response = client.get(f"/moderation_result/{task_id}")
    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["path", "task_id"]


@pytest.mark.parametrize(
    "status,is_violation,error",
    [("pending", None, None), ("completed", False, None), ("failed", None, "test failure")],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_moderation_result(database_client, connection, task_factory, cache, status, is_violation, error):
    event = await task_factory()
    repository = ModerationTasksRepository(connection)
    if status == "completed":
        await repository.complete(event.task_id, is_violation, cache)
    elif status == "failed":
        await repository.fail(event.task_id, error, item_id=event.item_id, cache=cache)

    response = await database_client.get(f"/moderation_result/{event.task_id}")
    assert response.status_code == 200
    assert response.json() == {
        "task_id": event.task_id, "status": status, "is_violation": is_violation,
        "error_message": error,
    }


@pytest.mark.integration
@pytest.mark.asyncio
async def test_moderation_result_not_found(database_client, connection, task_factory):
    event = await task_factory()
    await connection.execute("DELETE FROM moderation_results WHERE id = $1", event.task_id)
    response = await database_client.get(f"/moderation_result/{event.task_id}")
    assert response.status_code == 404


@pytest.mark.integration
@pytest.mark.asyncio
async def test_enqueue_rolls_back_on_outbox_write_error(
    database_client, connection, stored_advertisement, monkeypatch
):
    item_id = stored_advertisement["item_id"]

    async def insert_invalid_event(self, event):
        await self.connection.execute(
            "INSERT INTO outbox (event_id, topic, key, payload) VALUES ($1, NULL, $2, $3)",
            event.event_id, str(event.item_id), event.model_dump_json(),
        )

    monkeypatch.setattr(ModerationTasksRepository, "insert_event", insert_invalid_event)
    response = await database_client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 500
    assert not await connection.fetchval("SELECT 1 FROM moderation_results WHERE item_id = $1", item_id)
    assert not await connection.fetchval("SELECT 1 FROM outbox WHERE key = $1", str(item_id))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_simple_predict_openapi_and_audit(database_client, stored_advertisement, tmp_path, monkeypatch):
    path = tmp_path / "predictions.jsonl"
    monkeypatch.setattr(audit, "AUDIT_PATH", path)
    response = await database_client.get("/openapi.json")
    responses = response.json()["paths"]["/simple_predict"]["post"]["responses"]
    assert "422" not in responses
    assert responses["400"]["content"]["application/json"]["schema"]["$ref"].endswith("HTTPValidationError")

    item_id = stored_advertisement["item_id"]
    response = await database_client.post("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 200
    entry, = map(json.loads, path.read_text().splitlines())
    assert entry.pop("timestamp")
    assert entry.pop("trace_id") == response.headers["X-Request-ID"]
    assert entry == {"item_id": item_id, "result": response.json(), "endpoint": "/simple_predict"}


def test_audit_error_does_not_change_prediction(client, payload, monkeypatch):
    def fail(*args):
        raise OSError("test log write error")

    monkeypatch.setattr(audit, "append_json_line", fail)
    response = client.post("/predict", json=payload)
    assert response.status_code == 200 and response.json() is True
