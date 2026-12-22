import os
from dataclasses import replace

from settings import settings
import subprocess
import sys
from pathlib import Path

import asyncpg
import pytest
import pytest_asyncio


@pytest.fixture(scope="session")
def migrated_database_url():
    url = os.getenv("TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set TEST_DATABASE_URL to run PostgreSQL integration tests")
    subprocess.run(
        [str(Path(sys.executable).with_name("pgmigrate")), "-d", "db",
         "-c", url, "-t", "latest", "migrate"],
        cwd=Path(__file__).resolve().parents[1],
        check=True,
    )
    return url


@pytest_asyncio.fixture
async def db_connection(migrated_database_url):
    connection = await asyncpg.connect(migrated_database_url)
    transaction = connection.transaction()
    await transaction.start()
    try:
        yield connection
    finally:
        await transaction.rollback()
        await connection.close()


@pytest.fixture(autouse=True)
def no_model_delay(monkeypatch):
    monkeypatch.setattr('services.moderation.settings', replace(settings, model_delay_min_s=0, model_delay_max_s=0))


@pytest_asyncio.fixture
async def redis_cache():
    from redis.asyncio import Redis
    from storages.prediction_cache import PredictionCache
    from uuid import uuid4

    url = os.getenv('TEST_REDIS_URL')
    if not url:
        pytest.skip('Set TEST_REDIS_URL to run Redis integration tests')
    redis = Redis.from_url(url, decode_responses=True)
    cache = PredictionCache(redis)
    task_id = str(uuid4())
    try:
        yield cache, task_id
    finally:
        await cache.delete(task_id)
        await redis.aclose()
