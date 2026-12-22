"""Save the same PromQL time series used by the dashboard as reviewable evidence."""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler

QUERIES = {
    'rps': 'sum(rate(http_requests_total{job="api",path="/simple_predict"}[1m]))',
    'cpu_cores': 'rate(runtime_process_cpu_seconds_total{job="api"}[1m])',
    'pool_in_use': 'db_pool_in_use{job="api"}',
    'pool_wait_p99_s': 'histogram_quantile(.99, sum by(le)(rate(db_pool_acquire_duration_seconds_bucket{job="api"}[1m])))',
    'pool_timeouts_per_s': 'rate(db_pool_acquire_timeouts_total{job="api"}[1m])',
    'in_flight': 'http_in_flight_requests{job="api"}',
    'p99_s': 'histogram_quantile(.99, sum by(le)(rate(http_request_duration_seconds_bucket{job="api",path="/simple_predict"}[1m])))',
    'model_p99_s': 'histogram_quantile(.99, sum by(le)(rate(model_prediction_duration_seconds_bucket{job="api"}[1m])))',
    'errors_per_s': 'sum(rate(http_requests_total{job="api",path="/simple_predict",status=~"5.."}[1m]))',
}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--start', type=float, required=True)
    parser.add_argument('--end', type=float, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    opener = build_opener(ProxyHandler({}))
    result = {'start': args.start, 'end': args.end,
              'captured_at': datetime.now(timezone.utc).isoformat(), 'series': {}}
    for name, query in QUERIES.items():
        url = 'http://localhost:9090/api/v1/query_range?' + urlencode(dict(query=query, start=args.start, end=args.end, step=5))
        with opener.open(url, timeout=10) as response:
            data = json.loads(response.read())
        if data['status'] != 'success':
            raise RuntimeError(data)
        result['series'][name] = {'query': query, 'result': data['data']['result']}
    args.output.write_text(json.dumps(result, indent=2) + '\n')


if __name__ == '__main__':
    main()
