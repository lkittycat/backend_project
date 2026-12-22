import asyncio
import logging
import os
from contextlib import suppress

import asyncpg
from aiokafka import AIOKafkaProducer

from database import DEFAULT_DATABASE_URL, BoundedPool
from metrics import outbox_unpublished, outbox_oldest_age
from prometheus_client import start_http_server
from tracing import trace_id, normalize_trace_id, configure_logging

logger = logging.getLogger(__name__)


async def publish_batch(pool, producer):
    async with pool.acquire() as connection:
        async with connection.transaction():
            rows = await connection.fetch('''SELECT event_id, topic, key, payload, trace_id FROM outbox
                WHERE published_at IS NULL ORDER BY created_at, event_id
                LIMIT 100 FOR UPDATE SKIP LOCKED''')
            for row in rows:
                token = trace_id.set(normalize_trace_id(row['trace_id']))
                try:
                    await producer.send_and_wait(row['topic'], key=row['key'].encode(), value=row['payload'].encode(),
                                                headers=[('trace_id', trace_id.get().encode())])
                    await connection.execute('UPDATE outbox SET published_at = now() WHERE event_id = $1', row['event_id'])
                    logger.info('Outbox event published to Kafka', extra={'event_id': str(row['event_id'])})
                except Exception:
                    logger.exception('Outbox publication failed', extra={'event_id': str(row['event_id'])})
                    raise
                finally:
                    trace_id.reset(token)
            return len(rows)


async def update_outbox_metrics(pool):
    async with pool.acquire() as connection:
        row = await connection.fetchrow("""SELECT count(*) AS count,
            COALESCE(EXTRACT(EPOCH FROM (now() - min(created_at))), 0) AS age
            FROM outbox WHERE published_at IS NULL""")
    outbox_unpublished.set(row['count'])
    outbox_oldest_age.set(max(0, float(row['age'])))


async def monitor_outbox(pool):
    # Keep measuring backlog even while Kafka is down or publishing is blocked.
    while True:
        try:
            await update_outbox_metrics(pool)
        except Exception:
            outbox_unpublished.set(float('nan'))
            outbox_oldest_age.set(float('nan'))
            logger.exception('Could not measure outbox')
        await asyncio.sleep(1)


async def main():
    start_http_server(8002)
    while True:
        pool = producer = metrics_task = None
        try:
            pool = BoundedPool(await asyncpg.create_pool(os.getenv('DATABASE_URL', DEFAULT_DATABASE_URL), min_size=0, max_size=10, timeout=1, command_timeout=1))
            metrics_task = asyncio.create_task(monitor_outbox(pool))
            producer = AIOKafkaProducer(bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'))
            await producer.start()
            while True:
                if not await publish_batch(pool, producer):
                    await asyncio.sleep(1)
        except Exception:
            logger.exception('Relay failed; retrying')
            await asyncio.sleep(5)
        finally:
            if metrics_task:
                metrics_task.cancel()
                with suppress(asyncio.CancelledError):
                    await metrics_task
            if producer:
                await producer.stop()
            if pool:
                await pool.close()


if __name__ == '__main__':
    configure_logging()
    asyncio.run(main())
