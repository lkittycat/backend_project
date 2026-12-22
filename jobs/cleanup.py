"""Remove old delivered outbox entries and deduplication records."""

import asyncio
import logging
import os

import asyncpg

from database import DEFAULT_DATABASE_URL
from tracing import configure_logging

logger = logging.getLogger(__name__)
LOCK_ID = 772211004
RETENTION_DAYS = int(os.getenv('CLEANUP_RETENTION_DAYS', '30'))


async def cleanup(connection, retention_days=RETENTION_DAYS):
    if retention_days < 1:
        raise ValueError('CLEANUP_RETENTION_DAYS must be at least 1')
    async with connection.transaction():
        if not await connection.fetchval('SELECT pg_try_advisory_xact_lock($1)', LOCK_ID):
            logger.info('Cleanup skipped: another instance holds the lock')
            return False
        await connection.execute(
            "DELETE FROM outbox WHERE published_at IS NOT NULL AND published_at < now() - $1 * interval '1 day'",
            retention_days,
        )
        await connection.execute(
            "DELETE FROM processed_events WHERE processed_at < now() - $1 * interval '1 day'",
            retention_days,
        )
    logger.info('Cleanup completed')
    return True


async def main():
    connection = await asyncpg.connect(os.getenv('DATABASE_URL', DEFAULT_DATABASE_URL), timeout=5)
    try:
        await cleanup(connection)
    finally:
        await connection.close()


if __name__ == '__main__':
    configure_logging()
    asyncio.run(main())
