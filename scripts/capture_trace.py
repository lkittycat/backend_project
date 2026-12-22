"""Run one real async moderation request and collect its three process logs."""
import json
import time
from pathlib import Path
from uuid import uuid4

import httpx

ROOT = Path(__file__).resolve().parents[1]


def main():
    request_id = f'bonus-{uuid4().hex}'
    item_id = json.loads((ROOT / 'load/items.json').read_text())[0]
    with httpx.Client(base_url='http://localhost:8000', trust_env=False, timeout=5) as client:
        response = client.post('/async_predict', json={'item_id': item_id},
                               headers={'X-Request-ID': request_id})
        response.raise_for_status()
        assert response.headers['X-Request-ID'] == request_id
        task_id = response.json()['task_id']
        for _ in range(40):
            result = client.get(f'/moderation_result/{task_id}')
            result.raise_for_status()
            if result.json()['status'] == 'completed':
                break
            time.sleep(.25)
        else:
            raise RuntimeError(f'Task {task_id} did not complete')
    logs = {}
    for process in ('api', 'relay', 'worker'):
        logs[process] = [json.loads(line) for line in (ROOT / f'logs/{process}.jsonl').read_text().splitlines()
                         if json.loads(line).get('trace_id') == request_id]
        if not logs[process]:
            raise RuntimeError(f'Missing {process} logs for {request_id}')
    evidence = dict(trace_id=request_id, request={'item_id': item_id}, response=response.json(),
                    result=result.json(), logs=logs)
    target = ROOT / 'observability/evidence/trace.json'
    target.write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps(evidence, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
