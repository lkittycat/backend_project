"""Compare overload and recovery with and without the synchronous model limit."""
import argparse
import asyncio
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from urllib.request import ProxyHandler, build_opener

import httpx
from prometheus_client.parser import text_string_to_metric_families

ROOT = Path(__file__).resolve().parents[1]
OPENER = build_opener(ProxyHandler({}))
URL = 'http://localhost:8010'


def metrics():
    with OPENER.open(f'{URL}/metrics', timeout=2) as response:
        return {s.name: s.value for f in text_string_to_metric_families(response.read().decode())
                for s in f.samples if s.name in ('model_in_flight', 'model_rejected_total')}


async def recovery(item_id):
    windows = []
    started = time.monotonic()
    async with httpx.AsyncClient(base_url=URL, trust_env=False, timeout=2) as client:
        for index in range(5):
            await asyncio.sleep(max(0, started + index - time.monotonic()))
            async def probe():
                begin = time.monotonic()
                try:
                    response = await client.post('/simple_predict', json={'item_id': item_id})
                    return response.status_code, (time.monotonic() - begin) * 1000
                except httpx.HTTPError:
                    return 0, (time.monotonic() - begin) * 1000
            requests = await asyncio.gather(*(probe() for _ in range(20)))
            windows.append(dict(seconds_after_load=time.monotonic() - started,
                errors=sum(status != 200 for status, _ in requests),
                # With 20 probes this conservative empirical p99 is the maximum.
                p99_ms=max(duration for _, duration in requests), **metrics()))
    return windows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rate', type=int, default=750)
    parser.add_argument('--duration', default='30s')
    parser.add_argument('--capacity', type=int, default=32)
    args = parser.parse_args()
    results = ROOT / 'load/results'
    results.mkdir(exist_ok=True)
    item = json.loads((ROOT / 'load/items.json').read_text())[0]
    report = {}
    for mode, capacity in [('unlimited', 0), ('limited', args.capacity)]:
        name = f'bulkhead-{mode}'
        env = dict(os.environ, MODEL_MAX_CONCURRENCY=str(capacity), MODEL_QUEUE_TIMEOUT_S='.01',
                   MODEL_DELAY_MIN_S='.05', MODEL_DELAY_MAX_S='.3', MODEL_FAILURE_RATE='0',
                   PREDICTION_CACHE_ENABLED='false')
        with (results / f'{name}.api.log').open('w') as api_log:
            api = subprocess.Popen([sys.executable, '-m', 'uvicorn', 'main:app', '--host', '0.0.0.0',
                                    '--port', '8010', '--no-access-log'], cwd=ROOT, env=env,
                                   stdout=api_log, stderr=subprocess.STDOUT)
            try:
                for _ in range(50):
                    if api.poll() is not None:
                        raise RuntimeError(f'API exited; see {name}.api.log')
                    try:
                        with OPENER.open(f'{URL}/health/ready', timeout=1) as response:
                            if json.load(response)['status'] == 'ok':
                                break
                    except OSError:
                        time.sleep(.1)
                else:
                    raise RuntimeError('API did not become ready')
                started = time.time()
                samples = []
                with (results / f'{name}.log').open('w') as log:
                    load = subprocess.Popen(['docker', 'compose', 'run', '--rm', '-v', f'{results}:/results',
                        'k6', 'run', '--quiet', '-e', 'BASE_URL=http://host.docker.internal:8010',
                        '-e', f'RATE={args.rate}', '-e', f'DURATION={args.duration}',
                        '-e', 'MAX_VUS=1000', '-e', 'VUS=500', '-e', 'GRACEFUL_STOP=0s',
                        f'--summary-export=/results/{name}.json', '/scripts/k6.js'],
                        cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
                    while load.poll() is None:
                        samples.append(dict(time=time.time(), **metrics()))
                        time.sleep(.5)
                    if load.returncode not in (0, 99):
                        raise RuntimeError(f'k6 exited {load.returncode}; see {name}.log')
                windows = asyncio.run(recovery(item))
                report[mode] = dict(capacity=capacity, rate=args.rate, duration=args.duration,
                    start=started, end=time.time(), peak_model_in_flight=max(s['model_in_flight'] for s in samples),
                    recovery=windows, samples=samples)
                print(mode, 'peak:', report[mode]['peak_model_in_flight'], 'recovery:', windows[0], flush=True)
            finally:
                api.terminate()
                try:
                    api.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    api.kill()
                    api.wait()
    target = ROOT / 'observability/evidence/bulkhead.json'
    target.write_text(json.dumps(report, indent=2) + '\n')
    print(target)


if __name__ == '__main__':
    main()
