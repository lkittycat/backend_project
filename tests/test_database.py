from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import asyncpg
import httpx
import pytest
import pytest_asyncio

from main import app
from repositories.items import ItemRepository, get_item_repository
from repositories.users import UserRepository
from schemas import ItemCreate, UserCreate
from storages.prediction_cache import get_prediction_cache

pytestmark = [pytest.mark.asyncio, pytest.mark.integration]


@pytest.fixture
def user_data():
    return UserCreate(first_name="Anna", last_name="Ivanova", violations_qty=2)


@pytest_asyncio.fixture
async def seller(db_connection, user_data):
    return await UserRepository(db_connection).create(user_data)


@pytest.fixture
def item_data(seller):
    return ItemCreate(
        seller_id=seller.id, name="Chair", description="Wooden chair",
        category=3, images_qty=0,
    )


@pytest_asyncio.fixture
async def item(db_connection, item_data):
    return await ItemRepository(db_connection).create(item_data)


@pytest_asyncio.fixture
async def db_client(db_connection):
    app.dependency_overrides[get_item_repository] = lambda: ItemRepository(db_connection)
    app.dependency_overrides[get_prediction_cache] = lambda: SimpleNamespace(get_prediction_candidate=AsyncMock(return_value=None), validate_prediction=Mock(return_value=None), set_prediction=AsyncMock())
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test",
        ) as client:
            yield client
    finally:
        app.dependency_overrides.clear()


async def test_create_user(db_connection, user_data, seller):
    assert seller.id > 0
    row = await db_connection.fetchrow("SELECT * FROM users WHERE id = $1", seller.id)
    assert dict(row) == {"id": seller.id, **user_data.model_dump()}


async def test_create_item(db_connection, item_data, item):
    assert item.id > 0
    row = await db_connection.fetchrow("SELECT * FROM items WHERE id = $1", item.id)
    assert dict(row) == {"id": item.id, "is_closed": False, **item_data.model_dump()}


async def test_join_prediction_data(db_connection, seller, item):
    data = await ItemRepository(db_connection).get_prediction_data(item.id)
    assert data.model_dump() == {
        "item_id": item.id, "seller_id": seller.id,
        "is_verified_seller": seller.is_verified, "name": item.name,
        "description": item.description, "category": item.category,
        "images_qty": item.images_qty,
    }


async def test_missing_item(db_connection, item):
    await db_connection.execute("DELETE FROM items WHERE id = $1", item.id)
    assert await ItemRepository(db_connection).get_prediction_data(item.id) is None


@pytest.mark.parametrize("verified,images,expected", [
    (False, 0, True), (False, 1, False), (True, 0, False), (True, 1, False),
])
async def test_simple_predict_from_database(db_client, db_connection, item, verified, images, expected):
    await db_connection.execute("UPDATE users SET is_verified = $1 WHERE id = $2", verified, item.seller_id)
    await db_connection.execute("UPDATE items SET images_qty = $1 WHERE id = $2", images, item.id)
    response = await db_client.post("/simple_predict", json={"item_id": item.id})
    assert response.status_code == 200
    assert response.json() is expected


async def test_missing_item_returns_404(db_client, db_connection, item):
    await db_connection.execute("DELETE FROM items WHERE id = $1", item.id)
    response = await db_client.post("/simple_predict", json={"item_id": item.id})
    assert response.status_code == 404


async def test_foreign_key(db_connection, item_data):
    seller = await UserRepository(db_connection).create(UserCreate(first_name="A", last_name="B"))
    await db_connection.execute("DELETE FROM users WHERE id = $1", seller.id)
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        await ItemRepository(db_connection).create(item_data.model_copy(update={"seller_id": seller.id}))


@pytest.mark.parametrize("query", [
    "INSERT INTO users (first_name, last_name, violations_qty) VALUES ('A', 'B', -1)",
    "INSERT INTO users (first_name, last_name) VALUES (' ', 'B')",
])
async def test_database_constraints(db_connection, query):
    with pytest.raises(asyncpg.CheckViolationError):
        await db_connection.execute(query)


async def test_simple_prediction_uses_real_cache_and_checks_closed_item(db_connection, item, redis_cache):
    from services.moderation import get_moderation_service
    cache, _ = redis_cache
    repository = ItemRepository(db_connection)
    data = await repository.get_prediction_data(item.id)
    service = SimpleNamespace(predict=AsyncMock(return_value=False))
    app.dependency_overrides[get_item_repository] = lambda: repository
    app.dependency_overrides[get_prediction_cache] = lambda: cache
    app.dependency_overrides[get_moderation_service] = lambda: service
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            for _ in range(2):
                response = await client.post('/simple_predict', json={'item_id': item.id})
                assert response.status_code == 200
                assert response.json() is False
            service.predict.assert_awaited_once()
            await db_connection.execute('UPDATE items SET is_closed = TRUE WHERE id = $1', item.id)
            assert (await client.post('/simple_predict', json={'item_id': item.id})).status_code == 404
            service.predict.assert_awaited_once()
    finally:
        app.dependency_overrides.clear()
        await cache.redis.delete(cache.prediction_key(data))
