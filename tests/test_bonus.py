import asyncio
import json
import logging
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from fastapi import FastAPI
from prometheus_client import REGISTRY

from jobs import moderation_worker as worker
from main import app
from repositories.items import get_item_repository
from schemas import PredictionRequest
from services.bulkhead import ModelBulkhead, ModelOverloaded, get_model_bulkhead
from services.moderation import get_moderation_service
from storages.prediction_cache import get_prediction_cache
from tracing import JsonFormatter, TraceMiddleware, trace_id

PAYLOAD = dict(seller_id=1, is_verified_seller=False, item_id=2, name='Chair',
               description='Wooden chair', category=3, images_qty=0)


def sample(name):
    return REGISTRY.get_sample_value(name) or 0


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['/predict', '/simple_predict'])
async def test_bulkhead_rejects_with_retry_after_and_recovers(path):
    gate = ModelBulkhead(1, .001)
    item = PredictionRequest(**PAYLOAD)
    app.dependency_overrides[get_model_bulkhead] = lambda: gate
    app.dependency_overrides[get_item_repository] = lambda: SimpleNamespace(get_prediction_data=AsyncMock(return_value=item))
    app.dependency_overrides[get_prediction_cache] = lambda: SimpleNamespace(get_prediction_candidate=AsyncMock(return_value=None), validate_prediction=Mock(return_value=None), set_prediction=AsyncMock())
    service = SimpleNamespace(predict=AsyncMock(return_value=True))
    app.dependency_overrides[get_moderation_service] = lambda: service
    rejected = sample('model_rejected_total')
    active = sample('model_in_flight')
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            async with gate.slot():
                response = await client.post(path, json=PAYLOAD if path == '/predict' else {'item_id': 2})
                assert response.status_code == 503
                assert response.headers['Retry-After'] == '1'
                service.predict.assert_not_awaited()
            assert (await client.post(path, json=PAYLOAD if path == '/predict' else {'item_id': 2})).status_code == 200
        assert sample('model_rejected_total') - rejected == 1
        assert sample('model_in_flight') == active
    finally:
        app.dependency_overrides.clear()


@pytest.mark.asyncio
async def test_slots_bound_concurrency_and_release_on_cancellation():
    gate = ModelBulkhead(2, .001)
    active = sample('model_in_flight')
    entered = asyncio.Event()
    count = 0

    async def hold():
        nonlocal count
        async with gate.slot():
            count += 1
            if count == 2:
                entered.set()
            await asyncio.Event().wait()

    tasks = [asyncio.create_task(hold()) for _ in range(2)]
    try:
        await asyncio.wait_for(entered.wait(), 1)
        assert sample('model_in_flight') - active == 2
        with pytest.raises(ModelOverloaded):
            async with gate.slot():
                pytest.fail('must reject')
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    assert sample('model_in_flight') == active
    async with gate.slot():
        pass


@pytest.mark.asyncio
async def test_exception_and_waiter_cancellation_do_not_leak_slots():
    gate = ModelBulkhead(1, 10)
    active = sample('model_in_flight')
    with pytest.raises(RuntimeError):
        async with gate.slot():
            raise RuntimeError('model failure')
    async with gate.slot():
        async def wait():
            async with gate.slot():
                pytest.fail('occupied')
        task = asyncio.create_task(wait())
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert sample('model_in_flight') == active
    async with gate.slot():
        pass


@pytest.mark.asyncio
async def test_trace_header_concurrency_generation_and_unhandled_error():
    test_app = FastAPI()
    test_app.add_middleware(TraceMiddleware)

    @test_app.get('/context')
    async def context():
        await asyncio.sleep(.001)
        return {'trace_id': trace_id.get()}

    @test_app.get('/broken')
    async def broken():
        raise RuntimeError('broken')

    before = trace_id.get()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=test_app, raise_app_exceptions=False), base_url='http://test') as client:
        responses = await asyncio.gather(*[client.get('/context', headers={'X-Request-ID': f'trace-{i}'}) for i in range(8)])
        for i, response in enumerate(responses):
            assert response.headers['X-Request-ID'] == response.json()['trace_id'] == f'trace-{i}'
        first, second = await client.get('/context'), await client.get('/context')
        assert first.headers['X-Request-ID'] != second.headers['X-Request-ID']
        error = await client.get('/broken', headers={'X-Request-ID': 'broken-trace'})
        assert error.status_code == 500
        assert error.headers['X-Request-ID'] == 'broken-trace'
    assert trace_id.get() == before


def test_json_logs_have_trace_and_escape_newlines():
    token = trace_id.set('test-log')
    try:
        record = logging.LogRecord('test', logging.INFO, '', 0, 'hello\nworld', (), None)
        line = JsonFormatter().format(record)
        assert len(line.splitlines()) == 1
        assert json.loads(line)['trace_id'] == 'test-log'
    finally:
        trace_id.reset(token)


@pytest.mark.asyncio
@pytest.mark.parametrize('from_header', [True, False])
async def test_worker_trace_is_restored_and_dlq_keeps_it(monkeypatch, from_header):
    seen = []
    async def fail(*args):
        seen.append(trace_id.get())
        raise worker.PermanentModerationError('invalid')
    monkeypatch.setattr(worker, 'process_event', fail)
    message = SimpleNamespace(value=json.dumps({'trace_id': 'payload-trace'}).encode(), key=None,
        headers=[('trace_id', b'header-trace')] if from_header else [], topic=worker.TOPIC, partition=0, offset=0)
    producer = SimpleNamespace(send_and_wait=AsyncMock())
    before = trace_id.get()
    await worker.handle_with_retry(None, message, producer)
    expected = 'header-trace' if from_header else 'payload-trace'
    assert seen == [expected]
    assert producer.send_and_wait.await_args.kwargs['headers'] == [('trace_id', expected.encode())]
    assert trace_id.get() == before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_trace_api_outbox_relay_worker(db_connection, monkeypatch):
    from repositories.tasks import TaskRepository, get_task_repository
    from jobs.outbox_relay import publish_batch
    # This transaction isolates the full chain and rolls it back after the test.
    @asynccontextmanager
    async def acquire():
        yield db_connection
    pool = SimpleNamespace(acquire=acquire)
    user = await db_connection.fetchval("INSERT INTO users (first_name, last_name) VALUES ('Trace', 'Test') RETURNING id")
    item = await db_connection.fetchval("INSERT INTO items (seller_id, name, description, category, images_qty) VALUES ($1,'Trace','Test',1,0) RETURNING id", user)
    app.dependency_overrides[get_task_repository] = lambda: TaskRepository(pool)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            response = await client.post('/async_predict', json={'item_id': item}, headers={'X-Request-ID': 'full-chain'})
        assert response.status_code == 200
        row = await db_connection.fetchrow('SELECT trace_id, payload FROM outbox WHERE key=$1', str(item))
        assert row['trace_id'] == json.loads(row['payload'])['trace_id'] == 'full-chain'
        producer = SimpleNamespace(send_and_wait=AsyncMock())
        await publish_batch(pool, producer)
        call = next(call for call in producer.send_and_wait.await_args_list if call.kwargs['key'] == str(item).encode())
        assert call.kwargs['headers'] == [('trace_id', b'full-chain')]
        seen = []
        async def process(*args):
            seen.append(trace_id.get())
        monkeypatch.setattr(worker, 'process_event', process)
        await worker.handle_with_retry(pool, SimpleNamespace(value=call.kwargs['value'], headers=call.kwargs['headers']), producer)
        assert seen == ['full-chain']
    finally:
        app.dependency_overrides.clear()
