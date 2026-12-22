import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import httpx
import pytest
import pytest_asyncio

from jobs import moderation_worker as worker
from jobs.outbox_relay import publish_batch
from main import app
from repositories.tasks import TaskRepository, get_task_repository


class ConnectionPool:
    def __init__(self, connection):
        self.connection = connection

    @asynccontextmanager
    async def acquire(self):
        yield self.connection

    async def fetchval(self, *args):
        return await self.connection.fetchval(*args)

    async def fetchrow(self, *args):
        return await self.connection.fetchrow(*args)


@pytest_asyncio.fixture
async def setup_data(db_connection):
    user = await db_connection.fetchval("INSERT INTO users (first_name, last_name) VALUES ('A', 'B') RETURNING id")
    item = await db_connection.fetchval("""INSERT INTO items (seller_id, name, description, category, images_qty)
        VALUES ($1, 'Chair', 'Wooden', 1, 0) RETURNING id""", user)
    return ConnectionPool(db_connection), item


@pytest_asyncio.fixture
async def client(setup_data):
    pool, _ = setup_data
    app.dependency_overrides[get_task_repository] = lambda: TaskRepository(pool)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            yield client
    finally:
        app.dependency_overrides.clear()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_create_and_result(client, setup_data, db_connection):
    _, item = setup_data
    response = await client.post('/async_predict', json={'item_id': item})
    assert response.status_code == 200
    task = response.json()['task_id']
    event = await db_connection.fetchrow('SELECT * FROM outbox WHERE key = $1', str(item))
    assert json.loads(event['payload'])['task_id'] == task
    for status in ('pending', 'completed', 'failed'):
        await db_connection.execute('UPDATE moderation_results SET status = $2 WHERE id = $1', task, status)
        assert (await client.get(f'/moderation_result/{task}')).json()['status'] == status
    assert (await client.get('/moderation_result/2147483647')).status_code == 404
    assert (await client.get('/moderation_result/0')).status_code == 400
    assert (await client.post('/async_predict', json={'item_id': 2147483647})).status_code == 404
    assert (await client.post('/async_predict', json={'item_id': '1'})).status_code == 400


@pytest.mark.integration
@pytest.mark.asyncio
async def test_transaction_rolls_back(setup_data, db_connection):
    pool, item = setup_data
    # A trigger fails the outbox insert without affecting other tests.
    await db_connection.execute("""CREATE FUNCTION pg_temp.fail_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'outbox failed'; END $$""")
    await db_connection.execute('CREATE TRIGGER fail_outbox BEFORE INSERT ON outbox FOR EACH ROW EXECUTE FUNCTION pg_temp.fail_outbox()')
    with pytest.raises(Exception):
        await TaskRepository(pool).create(item)
    assert await db_connection.fetchval('SELECT count(*) FROM moderation_results WHERE item_id = $1', item) == 0


@pytest.mark.integration
@pytest.mark.asyncio
async def test_relay_and_duplicate(setup_data, db_connection):
    pool, item = setup_data
    task = await TaskRepository(pool).create(item)
    producer = SimpleNamespace(send_and_wait=AsyncMock())
    assert await publish_batch(pool, producer) == 1
    assert await publish_batch(pool, producer) == 0
    assert await db_connection.fetchval('SELECT published_at IS NOT NULL FROM outbox WHERE key = $1', str(item))
    value = producer.send_and_wait.await_args.kwargs['value']
    service = SimpleNamespace(predict=Mock(return_value=True))
    await worker.process_event(pool, value, service)
    await worker.process_event(pool, value, service)
    assert service.predict.call_count == 1
    assert await db_connection.fetchval('SELECT status FROM moderation_results WHERE id = $1', task) == 'completed'


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('errors,attempts,failed', [
    ([worker.TemporaryModerationError('busy'), worker.TemporaryModerationError('busy')], 3, False),
    ([worker.PermanentModerationError('bad')], 1, True),
    ([worker.TemporaryModerationError('busy')] * 3, 3, True),
])
async def test_retry_and_dlq(setup_data, db_connection, monkeypatch, errors, attempts, failed):
    pool, item = setup_data
    task = await TaskRepository(pool).create(item)
    event = await db_connection.fetchval('SELECT payload FROM outbox WHERE key = $1', str(item))
    message = SimpleNamespace(value=event.encode(), key=str(item).encode(), topic=worker.TOPIC, partition=1, offset=4)
    producer = SimpleNamespace(send_and_wait=AsyncMock())
    original = worker.process_event
    calls = 0
    async def process(*args):
        nonlocal calls
        calls += 1
        if errors:
            raise errors.pop(0)
        await original(*args)
    monkeypatch.setattr(worker, 'process_event', process)
    monkeypatch.setattr(worker.asyncio, 'sleep', AsyncMock())
    await worker.handle_with_retry(pool, message, producer)
    assert calls == attempts
    assert await db_connection.fetchval('SELECT status FROM moderation_results WHERE id = $1', task) == ('failed' if failed else 'completed')
    assert producer.send_and_wait.await_count == int(failed)


@pytest.mark.parametrize('attempt,expected', [(0, 1), (1, 2), (2, 4), (10, 30)])
def test_backoff(monkeypatch, attempt, expected):
    monkeypatch.setattr(worker.random, 'uniform', lambda low, high: high)
    assert worker.backoff_delay(attempt) == expected + worker.JITTER


@pytest.mark.asyncio
async def test_worker_finishes_and_commits_current_message_on_shutdown(monkeypatch):
    import asyncio

    stop = asyncio.Event()
    message = object()
    consumer = SimpleNamespace(getone=AsyncMock(return_value=message), commit=AsyncMock())
    processed = []

    async def handle(pool, received, producer):
        stop.set()
        await asyncio.sleep(0)
        processed.append(received)

    monkeypatch.setattr(worker, 'handle_with_retry', handle)
    await worker.consume_until_stopped(consumer, None, None, stop)
    assert processed == [message]
    consumer.commit.assert_awaited_once()
    consumer.getone.assert_awaited_once()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_close_removes_results_and_invalidates_cache(setup_data, db_connection):
    from contextlib import asynccontextmanager

    class FakeCache:
        delete = AsyncMock()
        delete_prediction = AsyncMock()

        @asynccontextmanager
        async def lock(self, task_id):
            yield

    pool, item = setup_data
    cache = FakeCache()
    repository = TaskRepository(pool, cache)
    first = await repository.create(item)
    second = await repository.create(item)
    assert await repository.close_item(item)
    assert await db_connection.fetchval('SELECT is_closed FROM items WHERE id = $1', item)
    assert await db_connection.fetchval('SELECT count(*) FROM moderation_results WHERE item_id = $1', item) == 0
    assert {call.args[0] for call in cache.delete.await_args_list} == {first, second}
    assert await repository.create(item) is None
    assert not await repository.close_item(2147483647)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_close_invalidates_real_redis(setup_data, db_connection, redis_cache):
    pool, item = setup_data
    cache, _ = redis_cache
    repository = TaskRepository(pool, cache)
    task = await repository.create(item)
    await db_connection.execute("UPDATE moderation_results SET status = 'completed', is_violation = true WHERE id = $1", task)
    try:
        assert (await repository.get(task))['is_violation'] is True
        assert await cache.get(task) is not None
        assert await repository.close_item(item)
        assert await cache.get(task) is None
        assert await repository.get(task) is None
    finally:
        await cache.delete(task)
