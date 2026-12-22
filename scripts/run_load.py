"""Run three cold/warm pairs against a dedicated experiment Redis database.
Start API with REDIS_URL=redis://localhost:6379/2 before running.
"""
import argparse
import json
import subprocess
import time
from pathlib import Path
from urllib.request import build_opener, ProxyHandler

from prometheus_client.parser import text_string_to_metric_families

ROOT = Path(__file__).resolve().parents[1]


def counters(base_url):
    with build_opener(ProxyHandler({})).open(f'{base_url}/metrics', timeout=5) as response:
        families = text_string_to_metric_families(response.read().decode())
    return {sample.labels['result']: sample.value for family in families for sample in family.samples
            if sample.name == 'cache_requests_total'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rates', nargs='+', type=int, default=[20, 100, 300])
    parser.add_argument('--duration', default='2m')
    parser.add_argument('--max-vus', type=int, default=300)
    parser.add_argument('--base-url', default='http://localhost:8000')
    args = parser.parse_args()
    results = ROOT / 'load/results'
    results.mkdir(exist_ok=True)
    for rate in args.rates:
        # DB 2 is reserved for these experiments; never flush other Redis data.
        subprocess.run(['docker', 'compose', 'exec', '-T', 'redis', 'redis-cli', '-n', '2', 'FLUSHDB'], cwd=ROOT, check=True, timeout=15)
        for mode in ('cold', 'warm'):
            name = f'{mode}-{rate}'
            before = counters(args.base_url)
            started = time.time()
            result = subprocess.run(['docker', 'compose', 'run', '--rm', '-v', f'{results}:/results',
                'k6', 'run', '--quiet', '-e', f'MAX_VUS={args.max_vus}', f'--log-output=file=/results/{name}.warnings.log', '-e', f'RATE={rate}', '-e', f'DURATION={args.duration}',
                f'--summary-export=/results/{name}.json', '/scripts/k6.js'], cwd=ROOT,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            (results / f'{name}.log').write_text(result.stdout)
            print(result.stdout)
            if result.returncode not in (0, 99):
                raise SystemExit(f'k6 failed: {result.returncode}; see {name}.log')
            (results / f'{name}.interval.json').write_text(json.dumps({'start': started, 'end': time.time()}))
            after = counters(args.base_url)
            (results / f'{name}.cache.json').write_text(json.dumps({key: value - before.get(key, 0) for key, value in after.items()}))
    reports = sorted(results.glob('*.json'))
    reports = [str(path) for path in reports if path.stem.startswith(('cold-', 'warm-')) and '.' not in path.stem]
    subprocess.run([__import__('sys').executable, str(ROOT / 'scripts/load_report.py'), *reports], check=True)


if __name__ == '__main__':
    main()
