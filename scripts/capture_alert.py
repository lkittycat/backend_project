"""Capture a firing Prometheus alert and its real browser screenshot."""
import argparse
import json
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--wait', type=float, default=0)
    args = parser.parse_args()
    opener = build_opener(ProxyHandler({}))
    deadline = time.monotonic() + args.wait
    while True:
        with opener.open('http://localhost:9090/api/v1/alerts', timeout=5) as response:
            data = json.load(response)
        if any(alert['labels']['alertname'] == 'SimplePredictErrorBudgetBurn'
               and alert['state'] == 'firing' for alert in data['data']['alerts']):
            break
        if time.monotonic() >= deadline:
            raise SystemExit('Alert is not firing; run fault injection first')
        time.sleep(2)
    data['captured_at'] = datetime.now(timezone.utc).isoformat()
    evidence = ROOT / 'observability/evidence/alert.json'
    evidence.write_text(json.dumps(data, indent=2) + '\n')
    query = urlencode(dict(url='http://prometheus:9090/alerts', width=1600,
                           height=1000, timeout=60, encoding='png'))
    result = subprocess.run(
        ['docker', 'compose', 'exec', '-T', 'grafana', 'wget', '-qO-',
         '--header=X-Auth-Token: -', f'http://renderer:8081/render?{query}'],
        cwd=ROOT, capture_output=True, check=True, timeout=90)
    if not result.stdout.startswith(b'\x89PNG\r\n\x1a\n'):
        raise RuntimeError('Renderer did not return a PNG')
    target = ROOT / 'observability/screenshots/alert.png'
    target.write_bytes(result.stdout)
    print(target)


if __name__ == '__main__':
    main()
