import os
from time import perf_counter
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from settings import settings
from metrics import db_pool_in_use, db_pool_acquire_duration, db_pool_timeouts
from storages.prediction_cache import PredictionCache

DEFAULT_DATABASE_URL = 'postgresql://postgres:postgres@localhost:5435/hw'


class DatabaseUnavailable(Exception):
    pass


class BoundedPool:
    """Apply an acquisition deadline to explicit and convenience queries alike."""
    def __init__(self, pool):
        self.pool = pool

    @asynccontextmanager
    async def acquire(self):
        acquired = False
        started = perf_counter()
        try:
            async with self.pool.acquire(timeout=settings.db_acquire_timeout_s) as connection:
                acquired = True
                db_pool_acquire_duration.observe(perf_counter() - started)
                db_pool_in_use.inc()
                try:
                    yield connection
                finally:
                    db_pool_in_use.dec()
        except (TimeoutError, asyncpg.PostgresConnectionError, asyncpg.InterfaceError, OSError) as exc:
            if not acquired:
                db_pool_acquire_duration.observe(perf_counter() - started)
                if isinstance(exc, TimeoutError):
                    db_pool_timeouts.inc()
            raise DatabaseUnavailable('PostgreSQL unavailable or pool exhausted') from exc

    async def fetchrow(self, *args):
        async with self.acquire() as connection:
            return await connection.fetchrow(*args)

    async def fetchval(self, *args):
        async with self.acquire() as connection:
            return await connection.fetchval(*args)

    async def close(self):
        await self.pool.close()


@asynccontextmanager
async def lifespan(app: FastAPI):
    from services.bulkhead import ModelBulkhead
    app.state.model_bulkhead = ModelBulkhead(settings.model_max_concurrency, settings.model_queue_timeout_s)
    pool = await asyncpg.create_pool(
        os.getenv('DATABASE_URL', DEFAULT_DATABASE_URL), min_size=0, max_size=10,
        timeout=1, command_timeout=1,
    )
    app.state.pool = BoundedPool(pool)
    redis = Redis.from_url(os.getenv('REDIS_URL', 'redis://localhost:6379/0'),
                           decode_responses=True, socket_connect_timeout=.15, socket_timeout=.15,
                           retry=Retry(NoBackoff(), 0))
    app.state.prediction_cache = PredictionCache(redis)
    try:
        yield
    finally:
        await redis.aclose()
        await pool.close()
