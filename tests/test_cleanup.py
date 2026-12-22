from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from jobs.cleanup import cleanup


@pytest.mark.asyncio
async def test_cleanup_deletes_only_after_acquiring_lock():
    connection = MagicMock()
    connection.transaction.return_value.__aenter__ = AsyncMock()
    connection.transaction.return_value.__aexit__ = AsyncMock()
    connection.fetchval = AsyncMock(return_value=True)
    connection.execute = AsyncMock()
    assert await cleanup(connection, 30) is True
    assert connection.execute.await_count == 2
    assert 'published_at IS NOT NULL' in connection.execute.await_args_list[0].args[0]
    assert connection.execute.await_args_list[1].args[1] == 30


@pytest.mark.asyncio
async def test_cleanup_skips_when_locked():
    connection = MagicMock()
    connection.transaction.return_value.__aenter__ = AsyncMock()
    connection.transaction.return_value.__aexit__ = AsyncMock()
    connection.fetchval = AsyncMock(return_value=False)
    connection.execute = AsyncMock()
    assert await cleanup(connection) is False
    connection.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_cleanup_rejects_nonpositive_retention():
    with pytest.raises(ValueError):
        await cleanup(MagicMock(), 0)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_cleanup_keeps_unpublished_and_recent_rows(db_connection):
    old_sent, old_unsent, recent = uuid4(), uuid4(), uuid4()
    await db_connection.execute(
        """INSERT INTO outbox (event_id, topic, key, payload, created_at, published_at)
           VALUES ($1, 'test', 'key', '{}', now() - interval '40 days', now() - interval '40 days'),
                  ($2, 'test', 'key', '{}', now() - interval '40 days', NULL),
                  ($3, 'test', 'key', '{}', now(), now())""",
        old_sent, old_unsent, recent,
    )
    await db_connection.execute(
        "INSERT INTO processed_events (event_id, processed_at) VALUES ($1, now() - interval '40 days'), ($2, now())",
        old_sent, recent,
    )
    assert await cleanup(db_connection, 30)
    assert await db_connection.fetchval('SELECT count(*) FROM outbox WHERE event_id = ANY($1::uuid[])', [old_sent, old_unsent, recent]) == 2
    assert await db_connection.fetchval('SELECT count(*) FROM processed_events WHERE event_id = ANY($1::uuid[])', [old_sent, recent]) == 1
