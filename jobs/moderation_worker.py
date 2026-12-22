import asyncio
import json
import logging
import os
import random
import signal
from datetime import datetime, timezone
from uuid import UUID

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from database import DEFAULT_DATABASE_URL, BoundedPool, DatabaseUnavailable
from metrics import moderation_messages, moderation_retries, moderation_dlq, moderation_e2e
from prometheus_client import start_http_server
from repositories.items import ItemRepository
from repositories.moderation import ModerationRepository
from services.moderation import ModerationService, predict_with_timeout, ModelError
from tracing import trace_id, normalize_trace_id, configure_logging

logger = logging.getLogger(__name__)
TOPIC = 'moderation.requests'
DLQ = 'moderation.requests.dlq'
BASE_DELAY = 1.0
MAX_DELAY = 30.0
JITTER = 0.5


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


def backoff_delay(attempt: int) -> float:
    return min(BASE_DELAY * 2 ** attempt, MAX_DELAY) + random.uniform(0, JITTER)


def parse_event(value):
    try:
        event = json.loads(value)
        if not isinstance(event, dict):
            raise ValueError('Expected an object')
        event_id = UUID(event['event_id'])
        task_id, item_id = event['task_id'], event['item_id']
        if any(type(x) is not int or not 0 < x <= 2147483647 for x in (task_id, item_id)):
            raise ValueError('Invalid task_id or item_id')
        return event_id, task_id, item_id
    except (ValueError, TypeError, KeyError, UnicodeDecodeError) as exc:
        raise PermanentModerationError(f'Invalid message: {exc}') from exc


async def process_event(pool, value, service=None):
    event_id, task_id, item_id = parse_event(value)
    service = service or ModerationService(ModerationRepository())
    try:
        # Read and release the connection before waiting for the model. Recheck
        # deduplication and task state in the final atomic transaction.
        async with pool.acquire() as connection:
            if await connection.fetchval('SELECT 1 FROM processed_events WHERE event_id = $1', event_id):
                moderation_messages.labels('duplicate').inc()
                return
            task = await connection.fetchrow('SELECT item_id, status FROM moderation_results WHERE id = $1', task_id)
            if task is None or task['item_id'] != item_id:
                raise PermanentModerationError('Task not found or item does not match')
            if task['status'] != 'pending':
                moderation_messages.labels('duplicate').inc()
                return
            item = await ItemRepository(connection).get_prediction_data(item_id)
            if item is None:
                raise PermanentModerationError('Advertisement not found')
        result = await predict_with_timeout(service, item)
        async with pool.acquire() as connection:
            async with connection.transaction():
                inserted = await connection.fetchval('''INSERT INTO processed_events (event_id) VALUES ($1)
                    ON CONFLICT DO NOTHING RETURNING event_id''', event_id)
                if inserted is None:
                    moderation_messages.labels('duplicate').inc()
                    return
                # /close uses the same item lock: a result cannot reappear after closure.
                active = await connection.fetchval('SELECT id FROM items WHERE id = $1 AND NOT is_closed FOR UPDATE', item_id)
                if active is None:
                    raise PermanentModerationError('Advertisement closed')
                created_at = await connection.fetchval("""UPDATE moderation_results SET status = 'completed', is_violation = $2,
                    error_message = NULL, processed_at = now() WHERE id = $1 AND status = 'pending'
                    RETURNING created_at""", task_id, result)
            if created_at is not None:
                moderation_messages.labels('completed').inc()
                moderation_e2e.observe(max(0, (datetime.now(timezone.utc) - created_at).total_seconds()))
                logger.info('Moderation result saved', extra={'task_id': task_id, 'event_id': str(event_id)})
            else:
                moderation_messages.labels('duplicate').inc()
    except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError, ModelError, DatabaseUnavailable) as exc:
        raise TemporaryModerationError(str(exc)) from exc


async def handle_with_retry(pool, message, producer, service=None):
    headers = dict(getattr(message, 'headers', None) or [])
    incoming_trace = headers.get('trace_id')
    if not incoming_trace:
        try:
            payload = json.loads(message.value)
            incoming_trace = payload.get('trace_id') if isinstance(payload, dict) else None
        except (ValueError, UnicodeDecodeError):
            pass
    token = trace_id.set(normalize_trace_id(incoming_trace))
    try:
        logger.info('Kafka message received')
        await _handle_with_retry(pool, message, producer, service)
        logger.info('Kafka message handled')
    except Exception:
        logger.exception('Kafka message handling failed')
        raise
    finally:
        trace_id.reset(token)


async def _handle_with_retry(pool, message, producer, service=None):
    attempts = 0
    while True:
        attempts += 1
        try:
            await process_event(pool, message.value, service)
            return
        except TemporaryModerationError as exc:
            if attempts < 3:
                moderation_retries.inc()
                logger.warning('Temporary moderation error; retrying', extra={'attempt': attempts})
                await asyncio.sleep(backoff_delay(attempts - 1))
                continue
            error = exc
        except PermanentModerationError as exc:
            error = exc
        break

    # Do not commit the Kafka offset if either the database or DLQ is unavailable.
    try:
        _, task_id, item_id = parse_event(message.value)
    except PermanentModerationError:
        task_id = item_id = None
    try:
        original = json.loads(message.value)
    except (ValueError, UnicodeDecodeError):
        original = message.value.decode('utf-8', errors='replace')
    payload = {'original_message': original, 'error_type': type(error).__name__, 'error_message': str(error),
               'attempts': attempts, 'time': datetime.now(timezone.utc).isoformat(),
               'topic': message.topic, 'partition': message.partition, 'offset': message.offset}
    await producer.send_and_wait(DLQ, key=message.key, value=json.dumps(payload).encode(),
                                headers=[('trace_id', trace_id.get().encode())])
    logger.warning('Moderation message sent to DLQ', extra={'task_id': task_id})
    moderation_dlq.inc()
    if task_id is not None:
        async with pool.acquire() as connection:
            await connection.execute("""UPDATE moderation_results SET status = 'failed', error_message = $3,
                processed_at = now() WHERE id = $1 AND item_id = $2 AND status = 'pending'""", task_id, item_id, str(error))

    moderation_messages.labels('failed').inc()


async def consume_until_stopped(consumer, pool, producer, stop):
    while not stop.is_set():
        try:
            message = await asyncio.wait_for(consumer.getone(), timeout=1.0)
        except TimeoutError:
            continue
        # A shutdown request is observed after this message and its offset commit.
        await handle_with_retry(pool, message, producer)
        await consumer.commit()


async def main():
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    start_http_server(8001)
    while not stop.is_set():
        pool = consumer = producer = None
        try:
            pool = BoundedPool(await asyncpg.create_pool(os.getenv('DATABASE_URL', DEFAULT_DATABASE_URL), min_size=0, max_size=10, timeout=1, command_timeout=1))
            servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
            producer = AIOKafkaProducer(bootstrap_servers=servers)
            consumer = AIOKafkaConsumer(TOPIC, bootstrap_servers=servers, group_id='moderation-worker',
                                        enable_auto_commit=False, auto_offset_reset='earliest')
            await producer.start()
            await consumer.start()
            await consume_until_stopped(consumer, pool, producer, stop)
        except Exception:
            logger.exception('Worker failed; retrying')
            try:
                await asyncio.wait_for(stop.wait(), timeout=5)
            except TimeoutError:
                pass
        finally:
            if consumer:
                await consumer.stop()
            if producer:
                await producer.stop()
            if pool:
                await pool.close()


if __name__ == '__main__':
    configure_logging()
    asyncio.run(main())
