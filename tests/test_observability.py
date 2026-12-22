import json
from contextlib import asynccontextmanager
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

from database import BoundedPool
from jobs import moderation_worker as worker
from main import app
from metrics import MetricsMiddleware
from repositories.items import get_item_repository
from repositories.tasks import get_task_repository
from services.moderation import ModerationService, ModelError, predict_with_timeout
from settings import settings
from storages.prediction_cache import PredictionCache, get_prediction_cache
PAYLOAD = dict(seller_id=1, is_verified_seller=False, item_id=2, name="Chair", description="Wooden chair", category=3, images_qty=0)
from schemas import PredictionRequest


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0


@pytest.mark.asyncio
async def test_middleware_route_cardinality():
    app.dependency_overrides[get_task_repository] = lambda: SimpleNamespace(get=AsyncMock(return_value=None))
    labels = dict(method='GET', path='/moderation_result/{task_id}', status='404')
    before = sample('http_requests_total', **labels)
    unmatched = dict(method='GET', path='unmatched', status='404')
    missing_before = sample('http_requests_total', **unmatched)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            for task in (1, 2):
                assert (await client.get(f'/moderation_result/{task}')).status_code == 404
            assert (await client.get('/unknown-arbitrary-id')).status_code == 404
        assert sample('http_requests_total', **labels) - before == 2
        assert sample('http_requests_total', **unmatched) - missing_before == 1
    finally:
        app.dependency_overrides.clear()


@pytest.mark.asyncio
async def test_unhandled_exception_is_counted_and_gauge_restored():
    test_app = FastAPI()
    test_app.add_middleware(MetricsMiddleware)

    @test_app.get('/broken')
    async def broken():
        raise RuntimeError('broken')

    before = sample('http_requests_total', method='GET', path='/broken', status='500')
    active = sample('http_in_flight_requests')
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=test_app, raise_app_exceptions=False), base_url='http://test') as client:
        assert (await client.get('/broken')).status_code == 500
    assert sample('http_requests_total', method='GET', path='/broken', status='500') - before == 1
    assert sample('http_in_flight_requests') == active


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['/predict', '/simple_predict'])
async def test_model_timeout_returns_503(monkeypatch, path):
    monkeypatch.setattr('services.moderation.settings', replace(settings, model_delay_min_s=.02, model_delay_max_s=.02, model_timeout_s=.001))
    item = PredictionRequest(**PAYLOAD)
    app.dependency_overrides[get_item_repository] = lambda: SimpleNamespace(get_prediction_data=AsyncMock(return_value=item))
    app.dependency_overrides[get_prediction_cache] = lambda: SimpleNamespace(get_prediction_candidate=AsyncMock(return_value=None), validate_prediction=Mock(return_value=None), set_prediction=AsyncMock())
    before = sample('model_predictions_total', result='timeout')
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            response = await client.post(path, json=PAYLOAD if path == '/predict' else {'item_id': 2})
        assert response.status_code == 503
        assert '/async_predict' in response.json()['detail']
        assert sample('model_predictions_total', result='timeout') - before == 1
    finally:
        app.dependency_overrides.clear()


@pytest.mark.asyncio
async def test_redis_failure_falls_back_to_model():
    redis = SimpleNamespace(get=AsyncMock(side_effect=ConnectionError('offline')), set=AsyncMock(side_effect=ConnectionError('offline')))
    app.dependency_overrides[get_prediction_cache] = lambda: PredictionCache(redis)
    app.dependency_overrides[get_item_repository] = lambda: SimpleNamespace(get_prediction_data=AsyncMock(return_value=PredictionRequest(**PAYLOAD)))
    before = sample('cache_requests_total', result='error')
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            response = await client.post('/simple_predict', json={'item_id': 2})
        assert response.status_code == 200
        assert response.json() is True
        assert sample('cache_requests_total', result='error') - before == 2
    finally:
        app.dependency_overrides.clear()


@pytest.mark.asyncio
@pytest.mark.parametrize('db_ok,redis_ok,status,body', [(True, True, 200, 'ok'), (False, True, 503, 'unavailable'), (True, False, 200, 'degraded'), (False, False, 503, 'unavailable')])
async def test_health(monkeypatch, db_ok, redis_ok, status, body):
    query = AsyncMock(side_effect=None if db_ok else OSError('db offline'))
    ping = AsyncMock(side_effect=None if redis_ok else ConnectionError('redis offline'))
    monkeypatch.setattr(app.state, 'pool', SimpleNamespace(fetchval=query), raising=False)
    monkeypatch.setattr(app.state, 'prediction_cache', SimpleNamespace(redis=SimpleNamespace(ping=ping)), raising=False)
    before = sample('http_request_duration_seconds_count', method='GET', path='/health/ready')
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
        assert (await client.get('/health/live')).status_code == 200
        query.assert_not_awaited()
        ping.assert_not_awaited()
        response = await client.get('/health/ready')
        assert response.status_code == status
        assert response.json()['status'] == body
    assert sample('http_request_duration_seconds_count', method='GET', path='/health/ready') == before


@pytest.mark.asyncio
async def test_pool_exhaustion_is_503():
    @asynccontextmanager
    async def acquire(timeout):
        assert timeout == settings.db_acquire_timeout_s
        raise TimeoutError('busy')
        yield
    from repositories.items import ItemRepository
    app.dependency_overrides[get_item_repository] = lambda: ItemRepository(BoundedPool(SimpleNamespace(acquire=acquire)))
    app.dependency_overrides[get_prediction_cache] = lambda: None
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            assert (await client.post('/simple_predict', json={'item_id': 2})).status_code == 503
    finally:
        app.dependency_overrides.clear()


@pytest.mark.asyncio
@pytest.mark.parametrize('permanent', [False, True])
async def test_retry_and_dlq_metrics(monkeypatch, permanent):
    error = worker.PermanentModerationError('bad') if permanent else worker.TemporaryModerationError('busy')
    monkeypatch.setattr(worker, 'process_event', AsyncMock(side_effect=error))
    monkeypatch.setattr(worker.asyncio, 'sleep', AsyncMock())
    producer = SimpleNamespace(send_and_wait=AsyncMock())
    message = SimpleNamespace(value=b'{}', key=None, topic=worker.TOPIC, partition=0, offset=0)
    retries = sample('moderation_retries_total')
    dlq = sample('moderation_dlq_total')
    failed = sample('moderation_messages_total', status='failed')
    await worker.handle_with_retry(None, message, producer)
    assert sample('moderation_retries_total') - retries == (0 if permanent else 2)
    assert sample('moderation_dlq_total') - dlq == 1
    assert sample('moderation_messages_total', status='failed') - failed == 1


@pytest.mark.asyncio
async def test_worker_timeout_is_temporary(monkeypatch):
    connection = SimpleNamespace(fetchval=AsyncMock(return_value=None), fetchrow=AsyncMock(return_value={'item_id': 2, 'status': 'pending'}))
    @asynccontextmanager
    async def acquire():
        yield connection
    monkeypatch.setattr(worker.ItemRepository, 'get_prediction_data', AsyncMock(return_value=PredictionRequest(**PAYLOAD)))
    monkeypatch.setattr(worker, 'predict_with_timeout', AsyncMock(side_effect=TimeoutError()))
    event = json.dumps({'event_id': str(uuid4()), 'item_id': 2, 'task_id': 3}).encode()
    with pytest.raises(worker.TemporaryModerationError):
        await worker.process_event(SimpleNamespace(acquire=acquire), event)


@pytest.mark.asyncio
async def test_failure_injection(monkeypatch):
    monkeypatch.setattr('services.moderation.settings', replace(settings, model_delay_min_s=0, model_delay_max_s=0, model_failure_rate=1))
    from repositories.moderation import ModerationRepository
    before = sample('model_predictions_total', result='error')
    with pytest.raises(ModelError):
        await predict_with_timeout(ModerationService(ModerationRepository()), PredictionRequest(**PAYLOAD))
    assert sample('model_predictions_total', result='error') - before == 1


@pytest.mark.asyncio
async def test_worker_releases_connection_during_model():
    from datetime import datetime, timezone
    event_id = uuid4()
    connection = SimpleNamespace(
        fetchval=AsyncMock(side_effect=[None, event_id, 2, datetime.now(timezone.utc)]),
        fetchrow=AsyncMock(side_effect=[{'item_id': 2, 'status': 'pending'}, PAYLOAD]),
    )
    held = 0

    @asynccontextmanager
    async def acquire():
        nonlocal held
        held += 1
        try:
            yield connection
        finally:
            held -= 1

    @asynccontextmanager
    async def transaction():
        yield
    connection.transaction = transaction

    async def predict(item):
        assert held == 0
        return True

    before = sample('moderation_messages_total', status='completed')
    e2e = sample('moderation_task_e2e_seconds_count')
    await worker.process_event(SimpleNamespace(acquire=acquire),
        json.dumps({'event_id': str(event_id), 'task_id': 3, 'item_id': 2}).encode(),
        SimpleNamespace(predict=predict))
    assert sample('moderation_messages_total', status='completed') - before == 1
    assert sample('moderation_task_e2e_seconds_count') - e2e == 1
    assert held == 0


@pytest.mark.asyncio
async def test_redis_recovers_without_recreating_cache():
    redis = SimpleNamespace(get=AsyncMock())
    cache = PredictionCache(redis)
    redis.get.side_effect = [ConnectionError('offline'), json.dumps({'fingerprint': cache.fingerprint(PredictionRequest(**PAYLOAD)), 'result': False})]
    before = sample('cache_requests_total', result='hit')
    assert await cache.get_prediction(PredictionRequest(**PAYLOAD)) is None
    assert await cache.get_prediction(PredictionRequest(**PAYLOAD)) is False
    assert sample('cache_requests_total', result='hit') - before == 1


@pytest.mark.asyncio
async def test_outbox_metrics_reset_when_empty():
    from jobs.outbox_relay import update_outbox_metrics
    connection = SimpleNamespace(fetchrow=AsyncMock(side_effect=[{'count': 2, 'age': 123}, {'count': 0, 'age': 0}]))
    @asynccontextmanager
    async def acquire():
        yield connection
    pool = SimpleNamespace(acquire=acquire)
    await update_outbox_metrics(pool)
    assert sample('outbox_unpublished') == 2
    assert sample('outbox_oldest_unpublished_age_seconds') == 123
    await update_outbox_metrics(pool)
    assert sample('outbox_unpublished') == 0
    assert sample('outbox_oldest_unpublished_age_seconds') == 0
