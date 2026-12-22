"""Create a dedicated load-test dataset and write actual IDs for k6."""
import asyncio
import json
import os
import sys
from pathlib import Path

import asyncpg

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from database import DEFAULT_DATABASE_URL


async def main():
    connection = await asyncpg.connect(os.getenv('DATABASE_URL', DEFAULT_DATABASE_URL))
    try:
        async with connection.transaction():
            seller = await connection.fetchval("INSERT INTO users (first_name, last_name) VALUES ('Load', 'Test') RETURNING id")
            rows = await connection.fetch("""INSERT INTO items (seller_id, name, description, category, images_qty)
                SELECT $1, 'Load item ' || n, 'Load test data', 1, n % 3
                FROM generate_series(1, 1000) n RETURNING id""", seller)
        target = Path(__file__).resolve().parents[1] / 'load/items.json'
        target.write_text(json.dumps([row['id'] for row in rows]) + '\n')
        print(f'Created {len(rows)} items; IDs: {target}')
    finally:
        await connection.close()


if __name__ == '__main__':
    asyncio.run(main())
