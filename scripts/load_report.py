"""Summarize real k6 exports; never substitute estimated measurements."""
import argparse
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('reports', nargs='+', type=Path)
    args = parser.parse_args()
    print('| Run | RPS | p50 ms | p95 ms | p99 ms | Errors % | Cache hit % |')
    print('| --- | ---: | ---: | ---: | ---: | ---: | ---: |')
    for path in args.reports:
        metrics = json.loads(path.read_text())['metrics']
        def values(name):
            data = metrics[name]
            return data.get('values', data)
        latency = values('http_req_duration')
        cache_file = path.with_suffix('.cache.json')
        cache = json.loads(cache_file.read_text()) if cache_file.exists() else {}
        hits, misses = cache.get('hit', 0), cache.get('miss', 0)
        ratio = f'{100 * hits / (hits + misses):.2f}' if hits + misses else '—'
        print(f"| {path.stem} | {values('http_reqs')['rate']:.2f} | {latency['med']:.2f} | "
              f"{latency['p(95)']:.2f} | {latency['p(99)']:.2f} | "
              f"{100 * values('http_req_failed')['value']:.2f} | {ratio} |")


if __name__ == '__main__':
    main()
