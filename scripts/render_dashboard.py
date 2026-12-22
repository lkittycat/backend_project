"""Render the real provisioned Grafana dashboard through its official API."""
import argparse
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--start', default='now-15m')
    parser.add_argument('--end', default='now')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    query = urlencode({'orgId': 1, 'from': args.start, 'to': args.end,
                       'width': 1600, 'height': 3800, 'kiosk': ''})
    url = f'http://localhost:3000/render/d/moderation?{query}'
    with build_opener(ProxyHandler({})).open(url, timeout=120) as response:
        data = response.read()
    if not data.startswith(b'\x89PNG\r\n\x1a\n'):
        raise RuntimeError('Grafana did not return a PNG image')
    args.output.parent.mkdir(exist_ok=True, parents=True)
    args.output.write_bytes(data)
    print(args.output)


if __name__ == '__main__':
    main()
