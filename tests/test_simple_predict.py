from unittest.mock import AsyncMock, Mock

import pytest
from fastapi.testclient import TestClient

from main import app
from repositories.items import ItemRepository, get_item_repository
from schemas import PredictionRequest
from services.moderation import ModerationService, get_moderation_service


@pytest.fixture
def repository():
    return AsyncMock(spec=ItemRepository)


@pytest.fixture
def client(repository):
    from storages.prediction_cache import get_prediction_cache
    from types import SimpleNamespace
    app.dependency_overrides[get_prediction_cache] = lambda: SimpleNamespace(get_prediction_candidate=AsyncMock(return_value=None), validate_prediction=Mock(return_value=None), set_prediction=AsyncMock())
    app.dependency_overrides[get_item_repository] = lambda: repository
    try:
        with TestClient(app) as client:
            yield client
    finally:
        app.dependency_overrides.clear()


@pytest.fixture
def prediction_data():
    return PredictionRequest(
        seller_id=1, item_id=2, is_verified_seller=False,
        name="Chair", description="Wooden chair", category=3, images_qty=0,
    )


@pytest.mark.parametrize("verified,images,expected", [
    (False, 0, True), (False, 2, False), (True, 0, False), (True, 2, False),
])
def test_simple_predict(client, repository, prediction_data, verified, images, expected):
    repository.get_prediction_data.return_value = prediction_data.model_copy(
        update={"is_verified_seller": verified, "images_qty": images},
    )
    response = client.post("/simple_predict", json={"item_id": 2})
    assert response.status_code == 200
    assert response.json() is expected
    repository.get_prediction_data.assert_awaited_once_with(2)


@pytest.mark.parametrize("payload", [
    {}, {"item_id": None}, {"item_id": True}, {"item_id": False},
    {"item_id": "2"}, {"item_id": 2.0}, {"item_id": 0}, {"item_id": -1},
    {"item_id": 2147483648}, {"item_id": []}, {"item_id": {}},
    {"item_id": 2, "extra": 1}, [], "2",
])
def test_invalid_input(client, repository, payload):
    assert client.post("/simple_predict", json=payload).status_code == 400
    repository.get_prediction_data.assert_not_awaited()


def test_missing_body(client, repository):
    assert client.post("/simple_predict").status_code == 400
    repository.get_prediction_data.assert_not_awaited()


def test_malformed_json(client, repository):
    response = client.post("/simple_predict", content="{", headers={"Content-Type": "application/json"})
    assert response.status_code == 400
    repository.get_prediction_data.assert_not_awaited()


def test_not_found(client, repository):
    repository.get_prediction_data.return_value = None
    response = client.post("/simple_predict", json={"item_id": 2})
    assert response.status_code == 404
    assert response.json() == {"detail": "Advertisement not found"}


def test_database_failure(client, repository):
    repository.get_prediction_data.side_effect = RuntimeError("private DB credentials")
    response = client.post("/simple_predict", json={"item_id": 2})
    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}


def test_service_failure(client, repository, prediction_data):
    repository.get_prediction_data.return_value = prediction_data
    service = Mock(spec=ModerationService)
    service.predict.side_effect = RuntimeError("private information")
    app.dependency_overrides[get_moderation_service] = lambda: service
    response = client.post("/simple_predict", json={"item_id": 2})
    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}
    service.predict.assert_called_once_with(prediction_data)


@pytest.mark.asyncio
async def test_prediction_data_uses_one_join_query(prediction_data):
    pool = AsyncMock()
    pool.fetchrow.return_value = prediction_data.model_dump()
    result = await ItemRepository(pool).get_prediction_data(2)
    assert result == prediction_data
    pool.fetchrow.assert_awaited_once()
    query, item_id = pool.fetchrow.call_args.args
    assert "JOIN users" in query
    assert "WHERE i.id = $1" in query
    assert item_id == 2


def test_audit_log(client, repository, prediction_data, tmp_path, monkeypatch):
    import json
    import services.audit as audit

    monkeypatch.setattr(audit, 'AUDIT_PATH', tmp_path / 'predictions.jsonl')
    repository.get_prediction_data.return_value = prediction_data
    assert client.post('/simple_predict', json={'item_id': 2}).status_code == 200
    record = json.loads(audit.AUDIT_PATH.read_text())
    assert record['item_id'] == 2
    assert record['result'] is True
    assert record['endpoint'] == '/simple_predict'


def test_cache_checked_before_database_and_false_hit_is_used(client, repository, prediction_data):
    from types import SimpleNamespace
    from storages.prediction_cache import get_prediction_cache

    calls = []

    async def lookup(item_id):
        calls.append('cache')
        return {'result': False}

    async def fetch(item_id):
        calls.append('database')
        return prediction_data

    cache = SimpleNamespace(get_prediction_candidate=lookup, validate_prediction=Mock(return_value=False), set_prediction=AsyncMock())
    repository.get_prediction_data.side_effect = fetch
    app.dependency_overrides[get_prediction_cache] = lambda: cache
    response = client.post('/simple_predict', json={'item_id': 2})
    assert response.status_code == 200 and response.json() is False
    assert calls == ['cache', 'database']
    cache.set_prediction.assert_not_awaited()
