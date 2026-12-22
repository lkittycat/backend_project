import json
import logging
from datetime import datetime, timezone
from pathlib import Path

logger = logging.getLogger(__name__)
AUDIT_PATH = Path('logs/predictions.jsonl')


def write_prediction(item_id: int, result: bool, endpoint: str) -> None:
    try:
        AUDIT_PATH.parent.mkdir(parents=True, exist_ok=True)
        with AUDIT_PATH.open('a', encoding='utf-8') as file:
            file.write(json.dumps({'time': datetime.now(timezone.utc).isoformat(), 'item_id': item_id,
                                   'result': result, 'endpoint': endpoint}) + '\n')
    except Exception:
        logger.exception('Could not write prediction audit log')
