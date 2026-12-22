from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import pytest

from repositories.tasks import TaskRepository
from storages.prediction_cache import CACHE_TTL_SECONDS, PredictionCache
from schemas import PredictionRequest


class FakeCache:
    def __init__(self, value=None):
        self.get = AsyncMock(return_value=value)
        self.set = AsyncMock()
        self.delete = AsyncMock()

    @asynccontextmanager
    async def lock(self, task_id):
        yield


def test_prediction_candidate_must_match_current_data():
    cache = PredictionCache(None)
    item = PredictionRequest(seller_id=1, item_id=2, is_verified_seller=False,
                             name='Chair', description='Wooden', category=3, images_qty=0)
    candidate = {'fingerprint': cache.fingerprint(item), 'result': False}
    assert cache.validate_prediction(item, candidate) is False
    assert cache.validate_prediction(item.model_copy(update={'images_qty': 1}), candidate) is None
    assert cache.validate_prediction(item, {'fingerprint': candidate['fingerprint'], 'result': 'false'}) is None


@pytest.mark.asyncio
async def test_cache_hit_skips_database():
    result = {'task_id': 3, 'status': 'completed', 'is_violation': True, 'error_message': None}
    pool = AsyncMock()
    pool.fetchval.return_value = 1
    cache = FakeCache(result)
    assert await TaskRepository(pool, cache).get(3) == result
    cache.get.assert_awaited_once_with(3)
    pool.fetchrow.assert_not_awaited()
    cache.set.assert_not_awaited()


@pytest.mark.asyncio
async def test_cache_miss_reads_and_stores_completed_result():
    result = {'task_id': 3, 'status': 'completed', 'is_violation': False, 'error_message': None}
    pool = AsyncMock()
    pool.fetchrow.return_value = result
    cache = FakeCache()
    assert await TaskRepository(pool, cache).get(3) == result
    pool.fetchrow.assert_awaited_once()
    cache.set.assert_awaited_once_with(3, result)


@pytest.mark.asyncio
@pytest.mark.parametrize('result', [None, {'task_id': 3, 'status': 'pending', 'is_violation': None, 'error_message': None},
                                    {'task_id': 3, 'status': 'failed', 'is_violation': None, 'error_message': 'error'}])
async def test_cache_miss_does_not_store_mutable_or_missing_result(result):
    pool = AsyncMock()
    pool.fetchrow.return_value = result
    cache = FakeCache()
    assert await TaskRepository(pool, cache).get(3) == result
    cache.set.assert_not_awaited()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_redis_storage(redis_cache):
    cache, task_id = redis_cache
    result = {'task_id': 1, 'status': 'completed', 'is_violation': False, 'error_message': None}
    assert await cache.get(task_id) is None
    await cache.set(task_id, result)
    assert await cache.get(task_id) == result
    assert 0 < await cache.redis.ttl(cache.key(task_id)) <= CACHE_TTL_SECONDS
    await cache.delete(task_id)
    assert await cache.get(task_id) is None


@pytest.mark.asyncio
async def test_close_endpoint():
    import httpx
    from main import app
    from repositories.tasks import get_task_repository

    repository = AsyncMock()
    repository.close_item.return_value = True
    app.dependency_overrides[get_task_repository] = lambda: repository
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            response = await client.post('/close', json={'item_id': 3})
            assert response.status_code == 200
            assert response.json() == {'item_id': 3, 'is_closed': True}
            repository.close_item.assert_awaited_once_with(3)
            repository.close_item.return_value = False
            assert (await client.post('/close', json={'item_id': 4})).status_code == 404
            assert (await client.post('/close', json={'item_id': 0})).status_code == 400
    finally:
        app.dependency_overrides.clear()
