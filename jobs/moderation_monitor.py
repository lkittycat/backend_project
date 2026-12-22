import asyncio
import fcntl
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import asyncpg

from database import DEFAULT_DATABASE_URL

LOG_DIR = Path(__file__).resolve().parents[1] / 'logs'


async def collect_metrics():
    connection = await asyncpg.connect(os.getenv('DATABASE_URL', DEFAULT_DATABASE_URL), timeout=5)
    try:
        row = await connection.fetchrow('''SELECT
            (SELECT count(*) FROM moderation_results WHERE status = 'pending') AS pending_count,
            (SELECT extract(epoch FROM now() - min(created_at)) FROM moderation_results WHERE status = 'pending') AS oldest_pending_seconds,
            (SELECT count(*) FROM outbox WHERE published_at IS NULL) AS outbox_count,
            (SELECT extract(epoch FROM now() - min(created_at)) FROM outbox WHERE published_at IS NULL) AS oldest_outbox_seconds,
            (SELECT count(*) FROM moderation_results WHERE status = 'failed' AND processed_at >= now() - interval '1 hour') AS failed_last_hour''')
        metrics = dict(row)
        for key in ('oldest_pending_seconds', 'oldest_outbox_seconds'):
            if metrics[key] is not None:
                metrics[key] = float(metrics[key])
        metrics['alert'] = (metrics['oldest_pending_seconds'] or 0) > 600
        return metrics
    finally:
        await connection.close()


def main():
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    with (LOG_DIR / 'moderation_monitor.lock').open('w') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        record = {'time': datetime.now(timezone.utc).isoformat()}
        try:
            record.update(asyncio.run(collect_metrics()))
            record['ok'] = True
        except Exception as exc:
            record.update(ok=False, error=str(exc))
        with (LOG_DIR / 'moderation_monitor.log').open('a', encoding='utf-8') as file:
            file.write(json.dumps(record) + '\n')


if __name__ == '__main__':
    main()
