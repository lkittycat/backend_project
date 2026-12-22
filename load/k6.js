import http from 'k6/http';
import { check } from 'k6';
import { SharedArray } from 'k6/data';
import { Rate, Trend } from 'k6/metrics';

const items = new SharedArray('items', () => JSON.parse(open('./items.json')));
const serverErrors = new Rate('server_errors');
const slowRequests = new Rate('slow_requests');
const successfulLatency = new Trend('successful_request_duration', true);
const rate = Number(__ENV.RATE || 20);
const maxVUs = Number(__ENV.MAX_VUS || Math.max(200, rate));
export const options = {
  scenarios: {
    predict: {
      executor: 'constant-arrival-rate',
      rate, timeUnit: '1s', duration: __ENV.DURATION || '2m',
      gracefulStop: __ENV.GRACEFUL_STOP || '30s',
      preAllocatedVUs: Math.min(maxVUs, Number(__ENV.VUS || Math.max(50, Math.ceil(rate * .5)))),
      maxVUs,
    },
  },
  thresholds: {
    server_errors: ['rate<0.005'],
    slow_requests: ['rate<0.01'],
    http_req_failed: ['rate<0.005'],
    dropped_iterations: ['count==0'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const item_id = items[Math.floor(Math.random() * items.length)];
  const response = http.post(`${__ENV.BASE_URL || 'http://localhost:8000'}/simple_predict`,
    JSON.stringify({ item_id }), { headers: { 'Content-Type': 'application/json' }, timeout: '5s' });
  serverErrors.add(response.status === 0 || response.status >= 500);
  slowRequests.add(response.status === 0 || response.timings.duration >= 500);
  check(response, { 'status 200': (r) => r.status === 200 });
  if (response.status === 200) successfulLatency.add(response.timings.duration);
}
