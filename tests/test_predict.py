from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from main import app
from repositories.moderation import ModerationRepository
from schemas import PredictionRequest
from services.moderation import ModerationService, get_moderation_service

PAYLOAD = dict(seller_id=1, is_verified_seller=False, item_id=2, name="Chair",
               description="Wooden chair", category=3, images_qty=0)


@pytest.fixture
def client():
    with TestClient(app) as client:
        yield client
    app.dependency_overrides.clear()


@pytest.mark.parametrize("verified,images,expected", [(True, 0, False), (True, 2, False),
                                                     (False, 0, True), (False, 2, False)])
def test_predict(client, verified, images, expected):
    response = client.post("/predict", json={**PAYLOAD, "is_verified_seller": verified, "images_qty": images})
    assert response.status_code == 200
    assert response.json() is expected


@pytest.mark.parametrize("field", list(PAYLOAD))
def test_required(client, field):
    payload = PAYLOAD.copy()
    del payload[field]
    assert client.post("/predict", json=payload).status_code == 400


@pytest.mark.parametrize("field,value", [
    ("seller_id", "1"), ("seller_id", True), ("seller_id", 0),
    ("item_id", -1), ("item_id", 1.5), ("category", 0), ("category", "3"),
    ("images_qty", -1), ("images_qty", "0"), ("images_qty", False),
    ("is_verified_seller", "false"), ("is_verified_seller", 1),
    ("name", " "), ("name", 5), ("description", ""), ("description", []),
    ("extra", 1),
] + [(field, None) for field in PAYLOAD])
def test_invalid(client, field, value):
    assert client.post("/predict", json={**PAYLOAD, field: value}).status_code == 400


def test_malformed_json(client):
    assert client.post("/predict", content="{", headers={"Content-Type": "application/json"}).status_code == 400


def test_business_error(client):
    service = Mock(spec=ModerationService)
    service.predict.side_effect = RuntimeError("private information")
    app.dependency_overrides[get_moderation_service] = lambda: service
    response = client.post("/predict", json=PAYLOAD)
    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}


@pytest.mark.parametrize("verified,images,expected", [(True, 0, False), (True, 1, False), (False, 0, True), (False, 1, False)])
def test_repository(verified, images, expected):
    item = PredictionRequest(**{**PAYLOAD, "is_verified_seller": verified, "images_qty": images})
    assert ModerationRepository().has_violation(item) is expected


@pytest.mark.asyncio
async def test_service_delegates():
    repository = Mock(spec=ModerationRepository)
    repository.has_violation.return_value = True
    item = PredictionRequest(**PAYLOAD)
    assert await ModerationService(repository).predict(item) is True
    repository.has_violation.assert_called_once_with(item)


def test_root(client):
    assert client.get("/").json() == {"message": "Hello World"}
